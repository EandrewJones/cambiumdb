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
use super::types::{CacheWrite, ObjectMeta};
use redis::aio::ConnectionManager;
use redis::Script;
use std::sync::LazyLock;
use std::time::Duration;

/// Key prefix namespaces all CambiumDB keys in Redis.
const KEY_PREFIX: &str = "gfs:";
/// Number of consecutive failures before the circuit breaker opens.
const CB_FAILURE_THRESHOLD: u64 = 5;
/// How long the circuit stays open before allowing a probe request through.
const CB_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Index an entry only if it is newer than the indexed version.
///
/// `KEYS[1]` = prefix sorted set, `KEYS[2]` = metadata key; `ARGV` = path,
/// `updated_at` score, metadata JSON, version, TTL seconds. Returns
/// `{code, cached}`: code -1 (not stored) if the indexed version is newer, with
/// `cached` that version as a decimal string; 0 (not stored) if it is the
/// same; otherwise stores and returns 1. The version guard applies only while the
/// path is still a member of the prefix set: that set can expire before the
/// metadata key, and a store must then be allowed to re-list the path.
/// Unparseable metadata is overwritten. The version is read from the stored
/// JSON, so it is compared as a Lua number (a double: exact up to 2^53).
static INDEX_SET_IF_NEWER: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local current = redis.call('GET', KEYS[2])
if current and redis.call('ZSCORE', KEYS[1], ARGV[1]) then
    local ok, meta = pcall(cjson.decode, current)
    if ok and type(meta) == 'table' and type(meta.version) == 'number' then
        local incoming = tonumber(ARGV[4])
        if meta.version > incoming then
            return {-1, string.format('%.0f', meta.version)}
        end
        if meta.version == incoming then
            return {0, ''}
        end
    end
end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[5])
redis.call('SET', KEYS[2], ARGV[3], 'EX', ARGV[5])
return {1, ''}
",
    )
});

/// Remove a path from the index only if it still holds the given version.
///
/// `KEYS[1]` = prefix sorted set, `KEYS[2]` = metadata key; `ARGV` = path,
/// version as a decimal string. If the stored metadata's version equals it,
/// removes the path from the set and deletes the metadata key, returning 1;
/// otherwise returns 0 and changes nothing.
static INDEX_DELETE_IF_VERSION: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local current = redis.call('GET', KEYS[2])
if not current then
    return 0
end
local ok, meta = pcall(cjson.decode, current)
if ok and type(meta) == 'table' and type(meta.version) == 'number'
    and string.format('%.0f', meta.version) == ARGV[2] then
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('DEL', KEYS[2])
    return 1
end
return 0
",
    )
});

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

    /// Add/update a metadata entry in the Redis index, unless the index already
    /// holds the same or a newer version of the path. Returns
    /// [`CacheWrite::Skipped`] when the circuit breaker is open.
    ///
    /// Uses sorted set (by updated_at) for prefix listing + a JSON string key
    /// for metadata lookup. The version compare and all writes run in one Lua
    /// script, so a slow writer or stale warm can never regress the index.
    pub async fn index_set(
        &self,
        path: &str,
        meta: &ObjectMeta,
        ttl_seconds: u64,
    ) -> Result<CacheWrite, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(CacheWrite::Skipped);
        }

        let prefix = Self::extract_prefix(path);
        let meta_json = serde_json::to_string(meta).unwrap_or_default();

        let result: Result<(i64, String), redis::RedisError> = INDEX_SET_IF_NEWER
            .key(Self::index_key(prefix))
            .key(Self::meta_key(path))
            .arg(path)
            .arg(meta.updated_at as f64)
            .arg(meta_json)
            .arg(meta.version)
            .arg(ttl_seconds)
            .invoke_async(&mut self.conn.clone())
            .await;

        match &result {
            Ok(_) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        CacheWrite::from_script_reply(result?)
    }

    /// Remove a path from the metadata index. Removing the metadata key lets
    /// the next [`index_set`](Self::index_set) store any version — including
    /// version 1 after a delete.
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

    /// Remove a path from the index only if the index still holds `version`
    /// for it (a compare-and-delete). Returns whether it removed the path;
    /// `false` when the circuit breaker is open.
    pub async fn index_delete_if_version(
        &self,
        path: &str,
        version: u64,
    ) -> Result<bool, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(false);
        }

        let result: Result<i64, redis::RedisError> = INDEX_DELETE_IF_VERSION
            .key(Self::index_key(Self::extract_prefix(path)))
            .key(Self::meta_key(path))
            .arg(path)
            .arg(version)
            .invoke_async(&mut self.conn.clone())
            .await;

        match &result {
            Ok(_) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        Ok(result? == 1)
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
