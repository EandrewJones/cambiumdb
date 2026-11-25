//! Write-behind flush worker and dead-letter queue (DLQ).
//!
//! When a write uses [`WriteMode::WriteBehind`](super::types::WriteMode::WriteBehind),
//! the entry is sent to the flush worker's channel instead of being written to
//! S3 immediately. The worker batches entries and flushes them on a timer or
//! when the batch is full — whichever comes first.
//!
//! ## Retry strategy
//!
//! Each S3 put is retried up to 3 times with linear backoff (100 ms × attempt).
//! After exhausting retries, the entry is pushed to a Redis-backed dead-letter
//! queue so it can be inspected and retried later via the `/admin/dlq/retry`
//! endpoint.
//!
//! ## DLQ safety net
//!
//! The DLQ is a Redis list capped at `dlq_max_size` entries (RPUSH + LTRIM).
//! Retry is conditional: before replaying, the DLQ admin checks if S3 already
//! has a newer version (via HEAD), skipping stale entries.

use super::l3::L3Store;
use super::types::ObjectMeta;
use bytes::Bytes;
use futures::StreamExt;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::interval;

/// Redis key for the dead-letter queue.
const DLQ_KEY: &str = "gfs:dlq";

/// A unit of work queued for asynchronous S3 writes in write-behind mode.
#[derive(Debug, Clone)]
pub struct FlushEntry {
    pub path: String,
    pub content: Bytes,
    pub meta: ObjectMeta,
}

/// Serialized form of a FlushEntry for the DLQ (stored in Redis).
///
/// Content bytes are base64-encoded because the DLQ is stored as JSON strings
/// in a Redis list, and JSON cannot represent arbitrary binary data.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct DlqEntry {
    path: String,
    #[serde(with = "base64_bytes")]
    content: Vec<u8>,
    meta: ObjectMeta,
}

/// Custom serde module for base64-encoding `Vec<u8>` fields in JSON.
/// Needed because the DLQ stores entries as JSON in Redis, and raw bytes
/// aren't valid JSON strings.
mod base64_bytes {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        serializer.serialize_str(&encoded)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        base64::engine::general_purpose::STANDARD
            .decode(&s)
            .map_err(serde::de::Error::custom)
    }
}

impl From<&FlushEntry> for DlqEntry {
    fn from(entry: &FlushEntry) -> Self {
        Self {
            path: entry.path.clone(),
            content: entry.content.to_vec(),
            meta: entry.meta.clone(),
        }
    }
}

impl From<DlqEntry> for FlushEntry {
    fn from(entry: DlqEntry) -> Self {
        Self {
            path: entry.path,
            content: Bytes::from(entry.content),
            meta: entry.meta,
        }
    }
}

/// Deduplicate flush entries by path, keeping the highest version for each path.
pub fn dedup_entries(entries: Vec<FlushEntry>) -> Vec<FlushEntry> {
    let mut best: HashMap<String, FlushEntry> = HashMap::with_capacity(entries.len());
    for entry in entries {
        match best.entry(entry.path.clone()) {
            std::collections::hash_map::Entry::Occupied(mut o) => {
                if entry.meta.version > o.get().meta.version {
                    *o.get_mut() = entry;
                }
            }
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(entry);
            }
        }
    }
    best.into_values().collect()
}

/// Background tokio task that batches write-behind entries and flushes them to S3.
///
/// Entries accumulate in a buffer and are flushed either when the batch size is reached
/// or when the flush interval timer fires — whichever comes first. When the channel is
/// closed (during shutdown), remaining entries are drained in a final flush.
///
/// Failed entries (after retries) are pushed to a Redis dead-letter queue rather than
/// being silently dropped.
pub struct FlushWorker {
    l3: Arc<L3Store>,
    redis_conn: Option<ConnectionManager>,
    rx: mpsc::Receiver<FlushEntry>,
    batch_size: usize,
    flush_interval: Duration,
    max_retries: u32,
    max_concurrent_puts: usize,
    dlq_max_size: usize,
}

impl FlushWorker {
    /// Create a new flush worker and the sender half of its channel.
    ///
    /// Channel capacity is `batch_size * 4` to absorb write bursts without
    /// back-pressuring the request path.
    pub fn new(
        l3: Arc<L3Store>,
        redis_conn: Option<ConnectionManager>,
        batch_size: usize,
        flush_interval: Duration,
        dlq_max_size: usize,
        max_concurrent_puts: usize,
    ) -> (Self, mpsc::Sender<FlushEntry>) {
        let (tx, rx) = mpsc::channel(batch_size * 4);
        let worker = Self {
            l3,
            redis_conn,
            rx,
            batch_size,
            flush_interval,
            max_retries: 3,
            max_concurrent_puts,
            dlq_max_size,
        };
        (worker, tx)
    }

    /// Main loop: `select!` between receiving entries and the flush timer.
    /// When the channel closes (sender dropped), performs a final drain of buffered entries.
    pub async fn run(mut self) {
        let mut buffer: Vec<FlushEntry> = Vec::new();
        let mut ticker = interval(self.flush_interval);
        ticker.tick().await; // consume the immediate first tick

        loop {
            tokio::select! {
                entry = self.rx.recv() => {
                    match entry {
                        Some(e) => {
                            buffer.push(e);
                            if buffer.len() >= self.batch_size {
                                let batch = std::mem::take(&mut buffer);
                                self.flush_batch(batch).await;
                            }
                        }
                        None => {
                            // Channel closed — drain remaining
                            if !buffer.is_empty() {
                                let batch = std::mem::take(&mut buffer);
                                self.flush_batch(batch).await;
                            }
                            tracing::info!("flush worker shutting down, channel closed");
                            return;
                        }
                    }
                }
                _ = ticker.tick() => {
                    if !buffer.is_empty() {
                        let batch = std::mem::take(&mut buffer);
                        self.flush_batch(batch).await;
                    }
                }
            }
        }
    }

    /// Drain all pending entries immediately (for graceful shutdown).
    pub async fn drain(mut self) {
        let mut buffer: Vec<FlushEntry> = Vec::new();

        // Drain remaining entries from channel
        self.rx.close();
        while let Ok(entry) = self.rx.try_recv() {
            buffer.push(entry);
        }

        if !buffer.is_empty() {
            self.flush_batch(buffer).await;
        }
    }

    /// Deduplicate entries by path (keeping the highest version) then flush to S3
    /// with bounded concurrency. Dedup avoids redundant S3 writes when the same
    /// path is written multiple times between flushes.
    async fn flush_batch(&self, entries: Vec<FlushEntry>) {
        let deduped = dedup_entries(entries);
        tracing::info!(
            count = deduped.len(),
            concurrency = self.max_concurrent_puts,
            "flushing batch to S3"
        );

        futures::stream::iter(deduped)
            .for_each_concurrent(self.max_concurrent_puts, |entry| async move {
                self.flush_with_retry(&entry).await;
            })
            .await;
    }

    /// Retry a single S3 put with exponential backoff (100ms × attempt number).
    /// After `max_retries` failures the entry is pushed to the DLQ in Redis.
    async fn flush_with_retry(&self, entry: &FlushEntry) {
        for attempt in 1..=self.max_retries {
            match self.l3.put(&entry.path, &entry.content, &entry.meta).await {
                Ok(()) => return,
                Err(e) => {
                    tracing::warn!(
                        path = %entry.path,
                        attempt,
                        error = %e,
                        "S3 flush failed"
                    );
                    if attempt < self.max_retries {
                        tokio::time::sleep(Duration::from_millis(100 * attempt as u64)).await;
                    }
                }
            }
        }

        tracing::error!(
            path = %entry.path,
            "S3 flush failed after {} retries, pushing to DLQ",
            self.max_retries
        );

        self.push_to_dlq(entry).await;
    }

    /// Push a failed entry to the Redis dead-letter queue.
    async fn push_to_dlq(&self, entry: &FlushEntry) {
        let Some(ref conn) = self.redis_conn else {
            tracing::error!(
                path = %entry.path,
                "no Redis connection for DLQ, entry dropped"
            );
            metrics::counter!("grovefs_dlq_dropped_total").increment(1);
            return;
        };

        let dlq_entry = DlqEntry::from(entry);
        let serialized = match serde_json::to_string(&dlq_entry) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(
                    path = %entry.path,
                    error = %e,
                    "failed to serialize DLQ entry, entry dropped"
                );
                metrics::counter!("grovefs_dlq_dropped_total").increment(1);
                return;
            }
        };

        let mut conn = conn.clone();
        let result: Result<(), redis::RedisError> = redis::pipe()
            .atomic()
            .cmd("RPUSH")
            .arg(DLQ_KEY)
            .arg(&serialized)
            .ignore()
            .cmd("LTRIM")
            .arg(DLQ_KEY)
            .arg(0i64)
            .arg((self.dlq_max_size - 1) as i64)
            .ignore()
            .query_async(&mut conn)
            .await;

        match result {
            Ok(()) => {
                tracing::warn!(
                    path = %entry.path,
                    version = entry.meta.version,
                    "entry pushed to DLQ"
                );
                metrics::gauge!("grovefs_dlq_size").increment(1.0);
            }
            Err(e) => {
                tracing::error!(
                    path = %entry.path,
                    error = %e,
                    "failed to push to DLQ, entry dropped"
                );
                metrics::counter!("grovefs_dlq_dropped_total").increment(1);
            }
        }
    }
}

/// DLQ admin operations — separate from FlushWorker so they can be called from HTTP handlers.
pub struct DlqAdmin {
    conn: ConnectionManager,
    l3: Arc<L3Store>,
}

impl DlqAdmin {
    pub fn new(conn: ConnectionManager, l3: Arc<L3Store>) -> Self {
        Self { conn, l3 }
    }

    /// Get the number of entries in the DLQ.
    #[allow(clippy::len_without_is_empty)]
    pub async fn len(&self) -> Result<usize, redis::RedisError> {
        let len: usize = self.conn.clone().llen(DLQ_KEY).await?;
        Ok(len)
    }

    /// Peek at the top N entries without removing them.
    pub async fn peek(&self, count: usize) -> Result<Vec<DlqInfo>, redis::RedisError> {
        let entries: Vec<String> = self
            .conn
            .clone()
            .lrange(DLQ_KEY, 0, (count as isize) - 1)
            .await?;

        Ok(entries
            .into_iter()
            .filter_map(|s| {
                serde_json::from_str::<DlqEntry>(&s).ok().map(|e| DlqInfo {
                    path: e.path,
                    version: e.meta.version,
                    size: e.meta.size,
                    content_type: e.meta.content_type,
                    updated_at: e.meta.updated_at,
                })
            })
            .collect())
    }

    /// Retry all DLQ entries: pop each, attempt S3 write, re-enqueue on failure.
    /// Uses conditional writes: HEAD first to check if a newer version already exists.
    pub async fn retry_all(&self) -> Result<DlqRetryResult, redis::RedisError> {
        let mut retried = 0u64;
        let mut failed = 0u64;
        let mut skipped = 0u64;

        loop {
            let entry_str: Option<String> = self.conn.clone().lpop(DLQ_KEY, None).await?;
            let Some(entry_str) = entry_str else {
                break;
            };

            let dlq_entry = match serde_json::from_str::<DlqEntry>(&entry_str) {
                Ok(e) => e,
                Err(e) => {
                    tracing::warn!(error = %e, "corrupt DLQ entry, discarding");
                    failed += 1;
                    continue;
                }
            };

            // Check if S3 already has a newer version
            match self.l3.exists(&dlq_entry.path).await {
                Ok(Some(existing)) if existing.version >= dlq_entry.meta.version => {
                    tracing::info!(
                        path = %dlq_entry.path,
                        dlq_version = dlq_entry.meta.version,
                        s3_version = existing.version,
                        "DLQ entry stale, discarding"
                    );
                    skipped += 1;
                    continue;
                }
                _ => {}
            }

            let flush_entry = FlushEntry::from(dlq_entry);
            match self
                .l3
                .put(&flush_entry.path, &flush_entry.content, &flush_entry.meta)
                .await
            {
                Ok(()) => {
                    retried += 1;
                }
                Err(e) => {
                    tracing::warn!(
                        path = %flush_entry.path,
                        error = %e,
                        "DLQ retry failed, re-enqueuing"
                    );
                    // Re-enqueue at the end
                    let re_serialized =
                        serde_json::to_string(&DlqEntry::from(&flush_entry)).unwrap_or_default();
                    let _: Result<(), _> = self
                        .conn
                        .clone()
                        .rpush::<_, _, ()>(DLQ_KEY, &re_serialized)
                        .await;
                    failed += 1;
                }
            }
        }

        // Update gauge
        let new_len: usize = self.conn.clone().llen(DLQ_KEY).await.unwrap_or(0);
        metrics::gauge!("grovefs_dlq_size").set(new_len as f64);

        Ok(DlqRetryResult {
            retried,
            failed,
            skipped,
        })
    }
}

/// Summary info about a DLQ entry (no content bytes).
#[derive(Debug, Clone, serde::Serialize, utoipa::ToSchema)]
pub struct DlqInfo {
    pub path: String,
    pub version: u64,
    pub size: u64,
    pub content_type: String,
    pub updated_at: i64,
}

/// Result of a DLQ retry operation.
#[derive(Debug, Clone, serde::Serialize, utoipa::ToSchema)]
pub struct DlqRetryResult {
    pub retried: u64,
    pub failed: u64,
    pub skipped: u64,
}
