//! Redis-backed metadata index for fast `list()` operations.
//!
//! S3's `ListObjectsV2` is slow and expensive at scale. This module maintains a
//! Redis sorted set per path prefix (scored by `updated_at`) alongside per-path
//! metadata hashes. When `metadata_index_enabled` is `true`, `Store::list()`
//! queries this index first and only falls back to S3 on a miss.
//!
//! The index is populated on writes and warm operations, and cleaned up on
//! deletes and invalidations. TTLs match the L2 cache so stale entries
//! eventually expire.

use super::circuit_breaker::CircuitBreaker;
use super::types::ObjectMeta;
use redis::aio::ConnectionManager;
use std::time::Duration;

/// Key prefix namespaces all GroveFS keys in Redis.
const KEY_PREFIX: &str = "gfs:";
/// Number of consecutive failures before the circuit breaker opens.
const CB_FAILURE_THRESHOLD: u64 = 5;
/// How long the circuit stays open before allowing a probe request through.
const CB_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Redis-backed filesystem structure index for fast `list()` operations.
///
/// Maintains sorted sets (by `updated_at`) per path prefix and per-path metadata
/// entries. This avoids hitting S3 `ListObjectsV2` on every list request.
pub struct MetadataIndex {
    conn: ConnectionManager,
    circuit_breaker: CircuitBreaker,
}

impl MetadataIndex {
    pub fn new(conn: ConnectionManager) -> Self {
        Self {
            conn,
            circuit_breaker: CircuitBreaker::new(CB_FAILURE_THRESHOLD, CB_RECOVERY_TIMEOUT),
        }
    }

    fn meta_key(path: &str) -> String {
        format!("{KEY_PREFIX}meta:{path}")
    }

    fn index_key(prefix: &str) -> String {
        format!("{KEY_PREFIX}idx:{prefix}")
    }

    /// Extract the prefix (first path segment) from a full path.
    /// e.g., "agents/memory/file.md" -> "agents/"
    fn extract_prefix(path: &str) -> &str {
        match path.find('/') {
            Some(pos) => &path[..=pos],
            None => path,
        }
    }

    /// Add/update a metadata entry in the Redis index.
    /// Uses sorted set (by updated_at) for prefix listing + hash for metadata lookup.
    pub async fn index_set(
        &self,
        path: &str,
        meta: &ObjectMeta,
        ttl_seconds: u64,
    ) -> Result<(), redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(());
        }

        let prefix = Self::extract_prefix(path);
        let idx_key = Self::index_key(prefix);
        let meta_key = Self::meta_key(path);

        let meta_json = serde_json::to_string(meta).unwrap_or_default();

        let mut pipe = redis::pipe();
        pipe.atomic()
            // Add to sorted set with updated_at as score
            .cmd("ZADD")
            .arg(&idx_key)
            .arg(meta.updated_at as f64)
            .arg(path)
            .ignore()
            .cmd("EXPIRE")
            .arg(&idx_key)
            .arg(ttl_seconds)
            .ignore()
            // Store metadata JSON
            .cmd("SET")
            .arg(&meta_key)
            .arg(&meta_json)
            .arg("EX")
            .arg(ttl_seconds)
            .ignore();

        let result: Result<(), redis::RedisError> = pipe.query_async(&mut self.conn.clone()).await;

        match &result {
            Ok(()) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        result
    }

    /// Remove a path from the metadata index.
    pub async fn index_delete(&self, path: &str) -> Result<(), redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(());
        }

        let prefix = Self::extract_prefix(path);
        let idx_key = Self::index_key(prefix);
        let meta_key = Self::meta_key(path);

        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("ZREM")
            .arg(&idx_key)
            .arg(path)
            .ignore()
            .cmd("DEL")
            .arg(&meta_key)
            .ignore();

        let result: Result<(), redis::RedisError> = pipe.query_async(&mut self.conn.clone()).await;

        match &result {
            Ok(()) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        result
    }

    /// List objects by prefix from the metadata index.
    /// Returns None if the index doesn't exist for this prefix (caller should fall back to S3).
    pub async fn index_list(
        &self,
        prefix: &str,
    ) -> Result<Option<Vec<ObjectMeta>>, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(None);
        }

        // Use the top-level prefix (first path segment) as the index key,
        // matching how index_set stores entries. The starts_with filter below
        // narrows results to the requested sub-prefix.
        let idx_key = Self::index_key(Self::extract_prefix(prefix));

        // Get all paths in the sorted set
        let paths: Vec<String> = match redis::cmd("ZRANGEBYSCORE")
            .arg(&idx_key)
            .arg("-inf")
            .arg("+inf")
            .query_async::<Vec<String>>(&mut self.conn.clone())
            .await
        {
            Ok(paths) => {
                self.circuit_breaker.record_success();
                if paths.is_empty() {
                    return Ok(None);
                }
                paths
            }
            Err(e) => {
                self.circuit_breaker.record_failure();
                return Err(e);
            }
        };

        // Filter to only paths that match the requested prefix
        let matching_paths: Vec<&String> = paths.iter().filter(|p| p.starts_with(prefix)).collect();
        if matching_paths.is_empty() {
            return Ok(None);
        }

        // Fetch metadata for each path
        let meta_keys: Vec<String> = matching_paths.iter().map(|p| Self::meta_key(p)).collect();
        let results: Vec<Option<String>> = redis::cmd("MGET")
            .arg(&meta_keys)
            .query_async(&mut self.conn.clone())
            .await?;

        let metas: Vec<ObjectMeta> = results
            .into_iter()
            .filter_map(|opt| opt.and_then(|json| serde_json::from_str::<ObjectMeta>(&json).ok()))
            .collect();

        if metas.is_empty() {
            return Ok(None);
        }

        Ok(Some(metas))
    }
}
