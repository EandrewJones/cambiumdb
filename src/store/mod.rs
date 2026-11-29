//! Core storage orchestrator and cache tiers.
//!
//! [`Store`] is the single entry point for all reads, writes, and cache
//! management. It owns the three cache tiers and coordinates them:
//!
//! ## Read cascade (L1 → L2 → L3)
//!
//! On a read, tiers are checked in order. The first hit short-circuits and
//! back-fills all higher tiers so the next read is faster:
//!
//! 1. **L1 (moka)** — in-process, ~1 µs. Per-instance, not shared.
//! 2. **L2 (Redis)** — shared across instances, ~1 ms.
//! 3. **L3 (S3)** — durable source of truth, ~50 ms.
//!
//! ## Write modes
//!
//! Every write commits to S3 first through [`commit::commit`], a conditional
//! put that assigns the version; L1, L2, the metadata index and pub/sub are
//! updated only after the commit succeeds.
//!
//! - **Write-through** (default): the commit above.
//! - **Write-behind**: accepted, but currently synchronous — it commits exactly
//!   like write-through. The [`flush::FlushWorker`] is still constructed (and
//!   drained on shutdown), but nothing enqueues to it.
//!
//! ## Graceful degradation
//!
//! L2 (Redis) failures are **logged and skipped**, not propagated. Reads fall
//! through to L3; writes lose the L2 cache entry but still commit to S3, and
//! versions are unaffected because they live in S3. A
//! [`CircuitBreaker`](circuit_breaker::CircuitBreaker) prevents hammering a down Redis.
//!
//! ## Concurrency primitives (for non-Rust readers)
//!
//! - `Arc<T>` — a thread-safe reference-counted pointer, like `shared_ptr` in
//!   C++ or wrapping an object in an `AtomicReference` in Java. Lets multiple
//!   async tasks share ownership of the same value.
//! - `Mutex<T>` — an async-aware lock (from `tokio`). Only one task can hold it
//!   at a time.
//! - `Semaphore` — limits the number of concurrent L3 (S3) requests to avoid
//!   overwhelming the network.

pub mod backend_check;
pub mod cache_sync;
pub mod circuit_breaker;
pub mod commit;
pub mod flush;
pub mod frame;
pub mod l1;
pub mod l2;
pub mod l3;
pub mod metadata_index;
pub mod path_locks;
pub mod types;
pub mod write_tracker;

use crate::config::Config;
use crate::observability;
use bytes::Bytes;
use cache_sync::CacheSync;
use commit::{commit, Expect};
use flush::{DlqAdmin, FlushEntry, FlushWorker};
use l1::L1Cache;
use l2::L2Cache;
use l3::L3Store;
use metadata_index::MetadataIndex;
use path_locks::PathLocks;
use serde::Serialize;
use std::sync::{Arc, Once};
use tokio::sync::{mpsc, Mutex, Semaphore};
use types::{CacheEntry, CacheWrite, Object, ObjectMeta, ReadOpts, WriteMode, WriteOpts};
use write_tracker::{WriteFrequencyTracker, WriteProfile, WriteTrackerConfig};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("not found")]
    NotFound,
    #[error("payload too large: {size} bytes exceeds limit of {limit} bytes")]
    PayloadTooLarge { size: u64, limit: u32 },
    #[error("version conflict: expected {expected}, got {actual}")]
    VersionConflict { expected: u64, actual: u64 },
    #[error("forbidden: {0}")]
    Forbidden(String),
    /// An unconditional write lost the commit race too many times in a row.
    #[error("write contention on {path}, retry")]
    Contended { path: String },
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("s3 error: {0}")]
    S3(String),
    #[error("internal error: {0}")]
    Internal(String),
}

/// Response shape for the `/health` endpoint. Reports connectivity to Redis and S3
/// so load balancers and orchestrators can route traffic away from degraded instances.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct HealthStatus {
    pub status: &'static str,
    pub redis: &'static str,
    pub s3: &'static str,
}

/// Maximum number of concurrent L3 (S3) requests during batch fan-out.
const L3_CONCURRENCY_LIMIT: usize = 32;

/// Main orchestrator for the 3-tier cache (L1 moka → L2 Redis → L3 S3).
///
/// Owns the cache instances, the L3 store, and the write-behind flush worker.
/// All public methods on this struct are the "business logic" layer — transports
/// (HTTP, gRPC) are thin wrappers that delegate here.
pub struct Store {
    l1: L1Cache,
    l2: L2Cache,
    l3: Arc<L3Store>,
    metadata_index: MetadataIndex,
    cache_sync: Option<CacheSync>,
    config: Config,
    flush_sender: Mutex<Option<mpsc::Sender<FlushEntry>>>,
    flush_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    l3_semaphore: Arc<Semaphore>,
    dlq_admin: Option<DlqAdmin>,
    instance_id: String,
    _pubsub_handle: Option<tokio::task::JoinHandle<()>>,
    write_tracker: WriteFrequencyTracker,
    path_locks: PathLocks,
}

impl Store {
    /// Connect to Redis and S3, then spawn the background flush worker task.
    ///
    /// The flush worker runs for the lifetime of the store and is drained on shutdown
    /// via [`Store::drain()`].
    pub async fn new(config: Config) -> Result<Self, StoreError> {
        let l3 = Arc::new(
            L3Store::new(
                &config.s3_bucket,
                &config.s3_region,
                config.s3_endpoint.as_deref(),
                config.s3_force_path_style,
            )
            .await,
        );
        Self::new_with_l3(config, l3).await
    }

    /// Create a Store with an externally-constructed S3 client.
    ///
    /// Useful in tests where the S3 endpoint is known at setup time without relying
    /// on process-wide environment variables.
    pub async fn new_with_s3_client(
        config: Config,
        s3_client: aws_sdk_s3::Client,
    ) -> Result<Self, StoreError> {
        let l3 = Arc::new(L3Store::with_client(s3_client, config.s3_bucket.clone()));
        Self::new_with_l3(config, l3).await
    }

    async fn new_with_l3(config: Config, l3: Arc<L3Store>) -> Result<Self, StoreError> {
        // Writes are only safe if S3 enforces conditional puts; check before
        // connecting anything else or spawning workers.
        backend_check::verify_conditional_writes(&l3).await?;

        let l1 = L1Cache::new(config.l1_max_size_mb, config.l1_default_ttl_seconds);
        let l2 = L2Cache::new(&config.redis_url)
            .await
            .map_err(StoreError::Redis)?;

        let redis_conn = l2.connection();
        let metadata_index = MetadataIndex::new(redis_conn.clone());
        let (worker, flush_sender) = FlushWorker::new(
            l3.clone(),
            Some(redis_conn.clone()),
            config.flush_batch_size,
            std::time::Duration::from_secs(config.flush_interval_seconds),
            config.dlq_max_size,
            config.flush_max_concurrent_puts,
        );

        let handle = tokio::spawn(worker.run());

        let dlq_admin = Some(DlqAdmin::new(redis_conn.clone()));

        let instance_id = uuid::Uuid::new_v4().to_string();

        let write_tracker = WriteFrequencyTracker::new(
            redis_conn.clone(),
            WriteTrackerConfig {
                window_seconds: config.write_freq_window_seconds,
                hot_threshold: config.write_freq_hot_threshold,
                hot_ttl_seconds: config.write_freq_hot_ttl_seconds,
            },
        );

        let cache_sync = if config.pubsub_enabled {
            Some(CacheSync::new(redis_conn))
        } else {
            None
        };

        // Start pub/sub subscriber for cross-instance L1 invalidation
        let pubsub_handle = if config.pubsub_enabled {
            match CacheSync::subscribe(&config.redis_url).await {
                Ok(mut rx) => {
                    let l1_clone = l1.clone();
                    let my_id = instance_id.clone();
                    let handle = tokio::spawn(async move {
                        while let Some((sender_id, path)) = rx.recv().await {
                            if sender_id == my_id {
                                continue; // Skip self-invalidation
                            }
                            tracing::debug!(path = %path, from = %sender_id, "pub/sub L1 invalidation");
                            l1_clone.invalidate(&path).await;
                        }
                        tracing::info!("pub/sub subscriber task ended");
                    });
                    Some(handle)
                }
                Err(e) => {
                    tracing::warn!(error = %e, "failed to start pub/sub subscriber, cross-instance invalidation disabled");
                    None
                }
            }
        } else {
            None
        };

        Ok(Self {
            l1,
            l2,
            l3,
            metadata_index,
            cache_sync,
            config,
            flush_sender: Mutex::new(Some(flush_sender)),
            flush_handle: Mutex::new(Some(handle)),
            l3_semaphore: Arc::new(Semaphore::new(L3_CONCURRENCY_LIMIT)),
            dlq_admin,
            instance_id,
            _pubsub_handle: pubsub_handle,
            write_tracker,
            path_locks: PathLocks::default(),
        })
    }

    /// Get a reference to the DLQ admin (for HTTP handlers).
    pub fn dlq_admin(&self) -> Option<&DlqAdmin> {
        self.dlq_admin.as_ref()
    }

    /// Global max content size in bytes (from config).
    pub fn max_content_size_bytes(&self) -> u32 {
        self.config.max_content_size_bytes
    }

    /// Check health of backing stores (Redis + S3).
    pub async fn health(&self) -> HealthStatus {
        let redis_ok = self.l2.ping().await.is_ok();
        let s3_ok = self.l3.health_check().await.is_ok();

        HealthStatus {
            status: if redis_ok && s3_ok { "ok" } else { "degraded" },
            redis: if redis_ok {
                "connected"
            } else {
                "disconnected"
            },
            s3: if s3_ok { "reachable" } else { "unreachable" },
        }
    }

    /// Whether an entry is small enough to be admitted to L1.
    ///
    /// Large entries (> `l1_max_entry_size_bytes`) skip L1 to prevent
    /// ephemeral multi-MB content from evicting smaller stable entries
    /// via moka's weighted eviction.
    fn l1_admits(&self, entry: &CacheEntry) -> bool {
        entry.content.len() <= self.config.l1_max_entry_size_bytes as usize
    }

    /// Insert into L1. The insert is skipped when L1 already holds the same or
    /// a newer version, so a slow writer or stale backfill cannot regress it.
    async fn l1_insert(&self, path: &str, entry: CacheEntry) -> CacheWrite {
        let outcome = self
            .l1
            .insert(path, entry, self.config.l1_default_ttl_seconds)
            .await;
        if outcome != CacheWrite::Stored {
            tracing::debug!(path, ?outcome, "L1 entry not stored");
        }
        outcome
    }

    /// Write to L2. The write is skipped when L2 already holds the same or a
    /// newer version (or its circuit breaker is open).
    async fn l2_set(
        &self,
        path: &str,
        entry: &CacheEntry,
        ttl: u64,
    ) -> Result<CacheWrite, redis::RedisError> {
        let outcome = self.l2.set(path, entry, ttl).await?;
        if outcome != CacheWrite::Stored {
            tracing::debug!(path, ?outcome, "L2 entry not stored");
        }
        Ok(outcome)
    }

    /// Update the metadata index. The update is skipped when the index already
    /// holds the same or a newer version (or its circuit breaker is open).
    async fn index_set(
        &self,
        path: &str,
        meta: &ObjectMeta,
        ttl: u64,
    ) -> Result<CacheWrite, redis::RedisError> {
        let outcome = self.metadata_index.index_set(path, meta, ttl).await?;
        if outcome != CacheWrite::Stored {
            tracing::debug!(path, ?outcome, "metadata index entry not stored");
        }
        Ok(outcome)
    }

    /// Read content from the cache hierarchy: L1 → L2 → L3.
    #[tracing::instrument(skip(self, opts))]
    pub async fn read(&self, path: &str, opts: &ReadOpts) -> Result<Object, StoreError> {
        if !opts.no_cache {
            if let Some(entry) = self.l1.get(path).await {
                observability::record_read("l1", "hit");
                return Ok(entry.into_content_object());
            }
            observability::record_read("l1", "miss");

            match self.l2.get(path).await {
                Ok(Some(entry)) => {
                    observability::record_read("l2", "hit");
                    if self.l1_admits(&entry) {
                        self.l1_insert(path, entry.clone()).await;
                    }
                    return Ok(entry.into_content_object());
                }
                Ok(None) => {
                    observability::record_read("l2", "miss");
                }
                Err(e) => {
                    observability::record_read("l2", "miss");
                    tracing::warn!(path, error = %e, "L2 read failed, falling through to L3");
                }
            }
        }

        let obj = self
            .l3
            .get(path)
            .await
            .map_err(|e| StoreError::S3(e.to_string()))?;

        let obj = match obj {
            Some(obj) => {
                observability::record_read("l3", "hit");
                obj
            }
            None => {
                observability::record_read("l3", "miss");
                return Err(StoreError::NotFound);
            }
        };

        let entry = CacheEntry::new(obj.meta.clone(), obj.content.clone());

        let ttl = self.config.default_ttl_seconds;
        if let Err(e) = self.l2_set(path, &entry, ttl).await {
            tracing::warn!(path, error = %e, "L2 backfill failed");
        }

        if self.l1_admits(&entry) {
            self.l1_insert(path, entry).await;
        }

        Ok(obj)
    }

    /// Commit content to S3 (honouring `opts.if_version`), then update the
    /// caches. Returns the committed version.
    #[tracing::instrument(skip(self, content, opts))]
    pub async fn write(
        &self,
        path: &str,
        content: Bytes,
        opts: &WriteOpts,
    ) -> Result<u64, StoreError> {
        if let Some(max_size) = opts.max_size_bytes {
            if content.len() as u64 > max_size as u64 {
                return Err(StoreError::PayloadTooLarge {
                    size: content.len() as u64,
                    limit: max_size,
                });
            }
        }

        // S3 is the commit point: the version is assigned, and the write made
        // durable, by a conditional put. Nothing is cached until it succeeds.
        if opts.write_mode == WriteMode::WriteBehind {
            static WRITE_BEHIND_NOTICE: Once = Once::new();
            WRITE_BEHIND_NOTICE.call_once(|| {
                tracing::info!(
                    "write-behind is currently synchronous: writes commit to S3 before responding"
                );
            });
        }
        let expect = match opts.if_version {
            Some(v) => Expect::Version(v),
            None => Expect::Any,
        };
        // Serialise same-path commits in this process so racers do not each
        // pay for a rejected conditional put. Held across the commit only.
        let meta = {
            let _path_guard = self.path_locks.lock(path).await;
            commit(&self.l3, path, &content, &opts.content_type, expect).await?
        };

        self.cache_committed(path, &meta, content, opts).await;

        observability::record_write(match opts.write_mode {
            WriteMode::WriteThrough => "through",
            WriteMode::WriteBehind => "behind",
        });

        Ok(meta.version)
    }

    /// Update L1, L2, the metadata index and pub/sub after `meta` was
    /// committed to S3. Part of [`write`](Self::write); public only so tests
    /// can replay a late post-commit update.
    #[doc(hidden)]
    pub async fn cache_committed(
        &self,
        path: &str,
        meta: &ObjectMeta,
        content: Bytes,
        opts: &WriteOpts,
    ) {
        // Classify write frequency: Hot paths skip L1 insert + pubsub to
        // prevent noisy neighbors from evicting stable content and flooding
        // the invalidation channel. See docs/write-frequency-detection.md.
        let write_profile = self.write_tracker.record_write(path).await;
        observability::record_write_freq_profile(match write_profile {
            WriteProfile::Normal => "normal",
            WriteProfile::Hot => "hot",
        });

        // Apply compression for compressible content types
        let should_compress =
            self.config.auto_compress_text && types::is_compressible(&opts.content_type);

        let entry = if should_compress {
            CacheEntry::new_compressed(meta.clone(), content)
        } else {
            CacheEntry::new(meta.clone(), content)
        };

        // A tier that refuses this write because it holds a *newer* version
        // may be right (a later commit cached first) or stale (deleted
        // content: versions restart at 1 after a delete). `evict_and_recache`
        // asks S3, and evicts only if S3 still holds `meta.version`. Every
        // refusing tier issues its own HEAD, after its own refusal: a HEAD
        // shared across tiers could be out of date by the time a later tier
        // refuses (a newer commit may have moved S3 and cached in between),
        // and the stale answer would evict that legitimate entry. Tiers that
        // do not refuse issue none. Reads and warms keep the plain refusal:
        // they may be the stale party.
        let head_s3 = || async { self.l3.head(path).await.map(|h| h.map(|h| h.meta.version)) };
        //
        // L1 insert + pubsub + L2 TTL depend on write frequency profile.
        // Hot paths skip L1 and pubsub to prevent noisy neighbors from
        // evicting stable content and flooding the invalidation channel.
        match write_profile {
            WriteProfile::Normal if self.l1_admits(&entry) => {
                evict_and_recache(
                    "L1",
                    path,
                    meta.version,
                    || async {
                        Ok::<_, std::convert::Infallible>(self.l1_insert(path, entry.clone()).await)
                    },
                    head_s3,
                    |cached| async move { Ok(self.l1.invalidate_if_version(path, cached).await) },
                )
                .await;
            }
            WriteProfile::Normal => {
                // Entry too large for L1 — skip to avoid evicting smaller stable entries
            }
            WriteProfile::Hot => {
                observability::record_write_freq_l1_skip();
            }
        }

        let ttl = match write_profile {
            WriteProfile::Normal => opts
                .ttl_seconds
                .map(|t| t as u64)
                .unwrap_or(self.config.default_ttl_seconds),
            WriteProfile::Hot => self.write_tracker.hot_ttl_seconds(),
        };
        evict_and_recache(
            "L2",
            path,
            meta.version,
            || self.l2_set(path, &entry, ttl),
            head_s3,
            |cached| self.l2.delete_if_version(path, cached),
        )
        .await;

        // Update metadata index
        if self.config.metadata_index_enabled {
            evict_and_recache(
                "metadata index",
                path,
                meta.version,
                || self.index_set(path, meta, ttl),
                head_s3,
                |cached| self.metadata_index.index_delete_if_version(path, cached),
            )
            .await;
        }

        match write_profile {
            WriteProfile::Normal => {
                if let Some(sync) = &self.cache_sync {
                    sync.publish(&self.instance_id, path).await;
                }
            }
            WriteProfile::Hot => {
                observability::record_write_freq_pubsub_skip();
            }
        }
    }

    /// Delete content from all cache tiers (L1, L2, L3).
    ///
    /// S3 is deleted first, so a reader whose L3 GET races the delete is more
    /// likely to have finished its backfill before the caches are cleared (it
    /// can still lose the race; the next write evicts what it leaves). The
    /// caches are cleared even if the S3 delete fails, since its outcome may be
    /// unknown.
    #[tracing::instrument(skip(self))]
    pub async fn delete(&self, path: &str) -> Result<(), StoreError> {
        let l3_result = self
            .l3
            .delete(path)
            .await
            .map_err(|e| StoreError::S3(e.to_string()));

        self.l1.invalidate(path).await;

        if let Err(e) = self.l2.delete(path).await {
            tracing::warn!(path, error = %e, "L2 delete failed");
        }

        // Remove from metadata index
        if self.config.metadata_index_enabled {
            if let Err(e) = self.metadata_index.index_delete(path).await {
                tracing::warn!(path, error = %e, "metadata index delete failed");
            }
        }

        // Publish invalidation for cross-instance L1 coherence
        if let Some(sync) = &self.cache_sync {
            sync.publish(&self.instance_id, path).await;
        }

        l3_result
    }

    /// Check if content exists. Checks L1, then L2, then L3.
    /// Returns metadata if found.
    #[tracing::instrument(skip(self))]
    pub async fn exists(&self, path: &str) -> Result<Option<ObjectMeta>, StoreError> {
        // Check L1
        if let Some(entry) = self.l1.get(path).await {
            return Ok(Some(entry.meta));
        }

        // Check L2
        match self.l2.get(path).await {
            Ok(Some(entry)) => {
                if self.l1_admits(&entry) {
                    self.l1_insert(path, entry.clone()).await;
                }
                return Ok(Some(entry.meta));
            }
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(path, error = %e, "L2 exists check failed, falling through to L3");
            }
        }

        // Check L3
        match self
            .l3
            .exists(path)
            .await
            .map_err(|e| StoreError::S3(e.to_string()))?
        {
            Some(meta) => Ok(Some(meta)),
            None => Ok(None),
        }
    }

    /// List objects by prefix. Tries the Redis metadata index first, falls back to L3 (S3).
    #[tracing::instrument(skip(self))]
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        // Try metadata index first
        if self.config.metadata_index_enabled {
            match self.metadata_index.index_list(prefix).await {
                Ok(Some(metas)) => {
                    tracing::debug!(
                        prefix,
                        count = metas.len(),
                        "list served from metadata index"
                    );
                    return Ok(metas);
                }
                Ok(None) => {
                    tracing::debug!(prefix, "metadata index empty, falling back to S3");
                }
                Err(e) => {
                    tracing::warn!(prefix, error = %e, "metadata index list failed, falling back to S3");
                }
            }
        }

        self.l3
            .list(prefix)
            .await
            .map_err(|e| StoreError::S3(e.to_string()))
    }

    /// Invalidate paths from L1 and L2 concurrently (S3 is not touched).
    #[tracing::instrument(skip(self, paths))]
    pub async fn invalidate(&self, paths: &[String]) -> Result<(), StoreError> {
        let futs: Vec<_> = paths
            .iter()
            .map(|path| {
                let path = path.clone();
                async move {
                    self.l1.invalidate(&path).await;
                    if let Err(e) = self.l2.delete(&path).await {
                        tracing::warn!(path = %path, error = %e, "L2 invalidate failed");
                    }
                    // Remove from metadata index
                    if self.config.metadata_index_enabled {
                        if let Err(e) = self.metadata_index.index_delete(&path).await {
                            tracing::warn!(path = %path, error = %e, "metadata index invalidate failed");
                        }
                    }
                    // Publish invalidation for cross-instance L1 coherence
                    if let Some(sync) = &self.cache_sync {
                        sync.publish(&self.instance_id, &path).await;
                    }
                }
            })
            .collect();
        futures::future::join_all(futs).await;
        Ok(())
    }

    /// Warm paths by fetching from L3 concurrently and populating L1 + L2.
    /// Also updates the metadata index for warmed paths.
    #[tracing::instrument(skip(self, paths))]
    pub async fn warm(&self, paths: &[String]) -> Result<(), StoreError> {
        let futs: Vec<_> = paths
            .iter()
            .map(|path| {
                let semaphore = self.l3_semaphore.clone();
                let path = path.clone();
                async move {
                    let _permit = semaphore.acquire().await;
                    match self
                        .l3
                        .get(&path)
                        .await
                        .map_err(|e| StoreError::S3(e.to_string()))
                    {
                        Ok(Some(obj)) => {
                            let entry = CacheEntry::new(obj.meta.clone(), obj.content.clone());
                            let ttl = self.config.default_ttl_seconds;

                            if let Err(e) = self.l2_set(&path, &entry, ttl).await {
                                tracing::warn!(path = %path, error = %e, "L2 warm failed");
                            }

                            // Update metadata index on warm
                            if self.config.metadata_index_enabled {
                                if let Err(e) = self.index_set(&path, &obj.meta, ttl).await {
                                    tracing::warn!(path = %path, error = %e, "metadata index warm failed");
                                }
                            }

                            if self.l1_admits(&entry) {
                                self.l1_insert(&path, entry).await;
                            }
                        }
                        Ok(None) => {
                            tracing::warn!(path = %path, "warm: object not found in L3, skipping");
                        }
                        Err(e) => {
                            tracing::warn!(path = %path, error = %e, "warm: L3 fetch failed");
                        }
                    }
                }
            })
            .collect();
        futures::future::join_all(futs).await;
        Ok(())
    }

    /// Batch read content from the cache hierarchy.
    /// Returns (path, `Option<Object>`) for each requested path.
    #[tracing::instrument(skip(self, paths, opts), fields(path_count = paths.len()))]
    pub async fn read_batch(
        &self,
        paths: &[String],
        opts: &ReadOpts,
    ) -> Vec<(String, Option<Object>)> {
        if paths.is_empty() {
            return Vec::new();
        }

        let mut results: Vec<(String, Option<Object>)> = Vec::with_capacity(paths.len());
        // Track which indices still need resolution
        let mut pending_indices: Vec<usize> = Vec::with_capacity(paths.len());

        // Initialize results with None
        for path in paths {
            results.push((path.clone(), None));
        }

        // --- L1 check ---
        if !opts.no_cache {
            for (i, path) in paths.iter().enumerate() {
                if let Some(entry) = self.l1.get(path).await {
                    results[i].1 = Some(entry.into_content_object());
                } else {
                    pending_indices.push(i);
                }
            }
        } else {
            pending_indices.extend(0..paths.len());
        }

        if pending_indices.is_empty() {
            return results;
        }

        // --- L2 MGET for remaining ---
        if !opts.no_cache {
            let l2_paths: Vec<&str> = pending_indices.iter().map(|&i| paths[i].as_str()).collect();

            match self.l2.mget(&l2_paths).await {
                Ok(l2_results) => {
                    let mut still_pending = Vec::with_capacity(pending_indices.len());
                    for (idx_pos, &result_idx) in pending_indices.iter().enumerate() {
                        if let Some(entry) = l2_results[idx_pos].clone() {
                            if self.l1_admits(&entry) {
                                self.l1_insert(&paths[result_idx], entry.clone()).await;
                            }
                            results[result_idx].1 = Some(entry.into_content_object());
                        } else {
                            still_pending.push(result_idx);
                        }
                    }
                    pending_indices = still_pending;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "L2 mget failed, falling through to L3");
                }
            }
        }

        if pending_indices.is_empty() {
            return results;
        }

        // --- L3 fan-out for remaining misses (bounded by semaphore) ---
        let mut handles = Vec::with_capacity(pending_indices.len());
        for &idx in &pending_indices {
            let l3 = self.l3.clone();
            let path = paths[idx].clone();
            let semaphore = self.l3_semaphore.clone();
            handles.push(tokio::spawn(async move {
                let _permit = semaphore.acquire().await;
                let result = l3.get(&path).await;
                (idx, result)
            }));
        }

        for handle in handles {
            if let Ok((idx, l3_result)) = handle.await {
                match l3_result {
                    Ok(Some(obj)) => {
                        let entry = CacheEntry::new(obj.meta.clone(), obj.content.clone());

                        let ttl = self.config.default_ttl_seconds;
                        if let Err(e) = self.l2_set(&paths[idx], &entry, ttl).await {
                            tracing::warn!(path = %paths[idx], error = %e, "L2 backfill failed");
                        }
                        if self.l1_admits(&entry) {
                            self.l1_insert(&paths[idx], entry).await;
                        }

                        results[idx].1 = Some(obj);
                    }
                    Ok(None) => {
                        // Not found — leave as None
                    }
                    Err(e) => {
                        tracing::warn!(path = %paths[idx], error = %e, "L3 batch read failed");
                    }
                }
            }
        }

        results
    }

    /// Batch write content. Sequential writes, returns collected versions.
    #[tracing::instrument(skip(self, writes), fields(write_count = writes.len()))]
    pub async fn write_batch(
        &self,
        writes: Vec<(String, Bytes, WriteOpts)>,
    ) -> Result<Vec<u64>, StoreError> {
        let mut versions = Vec::with_capacity(writes.len());
        for (path, content, opts) in writes {
            let version = self.write(&path, content, &opts).await?;
            versions.push(version);
        }
        Ok(versions)
    }

    /// Drain the flush worker, flushing all pending writes to S3.
    /// Drops the sender to close the channel, then waits for the worker to finish.
    pub async fn drain(&self) {
        // Drop the sender to close the channel
        let _ = self.flush_sender.lock().await.take();

        // Wait for the worker to finish draining
        if let Some(handle) = self.flush_handle.lock().await.take() {
            let _ = handle.await;
        }
    }
}

/// Apply a post-commit cache write of `version` to one tier.
///
/// If the tier refuses it with [`CacheWrite::NewerCached`], the newer entry is
/// either legitimate (a later commit, or a backfill of one, cached first: the
/// updates arrived out of order) or stale (deleted content, since S3 restarts
/// at version 1 after a delete). `s3_version` (a HEAD) tells them apart:
///
/// - S3 no longer holds `version` (a later commit, or a delete), or the HEAD
///   fails: leave the tier alone. Whoever moved S3 on updates the caches.
/// - S3 still holds `version`: the cached entry is stale. Remove it with
///   `evict_if_version(cached)`, a compare-and-delete that only removes the
///   exact entry that refused us, then set once more. A second refusal means
///   another entry landed in between; it is left in place. Never loops.
///
/// Public only so its branches can be tested with stub tiers.
#[doc(hidden)]
pub async fn evict_and_recache<E, HE, SF, HF, EF>(
    tier: &'static str,
    path: &str,
    version: u64,
    set: impl Fn() -> SF,
    s3_version: impl FnOnce() -> HF,
    evict_if_version: impl FnOnce(u64) -> EF,
) where
    E: std::fmt::Display,
    HE: std::fmt::Display,
    SF: std::future::Future<Output = Result<CacheWrite, E>>,
    HF: std::future::Future<Output = Result<Option<u64>, HE>>,
    EF: std::future::Future<Output = Result<bool, E>>,
{
    let cached = match set().await {
        Ok(CacheWrite::NewerCached { cached }) => cached,
        Ok(_) => return,
        Err(e) => {
            tracing::warn!(path, tier, error = %e, "cache write failed");
            return;
        }
    };
    match s3_version().await {
        Ok(Some(current)) if current == version => {}
        Ok(current) => {
            tracing::debug!(
                path,
                tier,
                version,
                cached,
                s3_version = ?current,
                "tier holds a newer entry and S3 has moved on; leaving it"
            );
            return;
        }
        Err(e) => {
            tracing::warn!(
                path,
                tier,
                version,
                cached,
                error = %e,
                "could not check S3 for a tier holding a newer entry; leaving it"
            );
            return;
        }
    }
    tracing::info!(
        path,
        tier,
        version,
        cached,
        "evicting stale entry newer than the committed version"
    );
    if let Err(e) = evict_if_version(cached).await {
        tracing::warn!(path, tier, error = %e, "cache eviction failed");
        return;
    }
    match set().await {
        Ok(CacheWrite::NewerCached { cached }) => tracing::warn!(
            path,
            tier,
            version,
            cached,
            "tier refused the committed version again after eviction; leaving it"
        ),
        Ok(_) => {}
        Err(e) => tracing::warn!(path, tier, error = %e, "cache re-cache failed"),
    }
}
