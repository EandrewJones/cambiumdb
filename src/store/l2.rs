//! **L2 — Redis shared cache**, protected by a circuit breaker.
//!
//! Shared across all service instances (~1 ms reads). L2 is the first tier that
//! provides cross-instance consistency — a write from instance A is immediately
//! visible to instance B.
//!
//! On failure: all L2 errors are **swallowed** (logged as warnings) so reads
//! fall through to L3 (S3) and writes still reach S3. The
//! [`CircuitBreaker`] prevents
//! hammering a down Redis with requests.

use super::circuit_breaker::CircuitBreaker;
use super::types::{CacheEntry, CacheWrite};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Script};
use std::sync::LazyLock;
use std::time::Duration;

/// Key prefix namespaces all CambiumDB keys in Redis to avoid collisions
/// with other services sharing the same instance.
const KEY_PREFIX: &str = "gfs:";
/// Number of consecutive failures before the circuit breaker opens.
const CB_FAILURE_THRESHOLD: u64 = 5;
/// How long the circuit stays open before allowing a probe request through.
const CB_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Store an entry only if it is newer than the cached version.
///
/// `KEYS[1]` = content key, `KEYS[2]` = version key; `ARGV` = entry bytes,
/// version, TTL seconds. Returns `{code, cached}`: code -1 (not stored) if the
/// cached version is newer, with `cached` that version; 0 (not stored) if it
/// is the same and its content is still present; otherwise stores both keys
/// and returns 1. Redis can evict the content key
/// on its own (e.g. `allkeys-lru`), so a surviving version key without content
/// allows a re-cache at the same version, but never an older one. Versions are
/// compared as decimal strings (longer is larger, then lexicographic) so the
/// full `u64` range compares exactly — Lua numbers are doubles.
static SET_IF_NEWER: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local current = redis.call('GET', KEYS[2])
local incoming = ARGV[2]
if current then
    if #current > #incoming or (#current == #incoming and current > incoming) then
        return {-1, current}
    end
    if current == incoming and redis.call('EXISTS', KEYS[1]) == 1 then
        return {0, ''}
    end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
redis.call('SET', KEYS[2], incoming, 'EX', ARGV[3])
return {1, ''}
",
    )
});

/// Delete an entry only if it still holds the given version.
///
/// `KEYS[1]` = content key, `KEYS[2]` = version key; `ARGV[1]` = version as a
/// decimal string. Deletes both keys and returns 1 if the version key equals
/// it, otherwise returns 0 and changes nothing.
static DELETE_IF_VERSION: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('GET', KEYS[2]) == ARGV[1] then
    redis.call('DEL', KEYS[1], KEYS[2])
    return 1
end
return 0
",
    )
});

/// Redis-backed shared cache, protected by a circuit breaker.
///
/// The circuit breaker prevents cascading failures when Redis is down — after
/// `CB_FAILURE_THRESHOLD` consecutive errors, requests are short-circuited for
/// `CB_RECOVERY_TIMEOUT` before probing again. This keeps latency predictable
/// even during Redis outages (reads fall through to L3, writes are best-effort).
pub struct L2Cache {
    conn: ConnectionManager,
    circuit_breaker: CircuitBreaker,
}

impl L2Cache {
    /// Connect to Redis. The [`ConnectionManager`] handles automatic reconnection
    /// on transient failures, so callers don't need retry logic around individual commands.
    pub async fn new(redis_url: &str) -> Result<Self, redis::RedisError> {
        let client = redis::Client::open(redis_url)?;
        let conn = tokio::time::timeout(Duration::from_secs(5), ConnectionManager::new(client))
            .await
            .map_err(|_| {
                redis::RedisError::from((
                    redis::ErrorKind::IoError,
                    "timed out connecting to Redis after 5s",
                ))
            })??;
        Ok(Self {
            conn,
            circuit_breaker: CircuitBreaker::new(CB_FAILURE_THRESHOLD, CB_RECOVERY_TIMEOUT),
        })
    }

    /// Get a clone of the underlying connection manager (for DLQ, metadata index, cache sync, etc.).
    pub fn connection(&self) -> ConnectionManager {
        self.conn.clone()
    }

    /// Build the Redis key for a content entry: `"gfs:<path>"`.
    fn key(path: &str) -> String {
        format!("{KEY_PREFIX}{path}")
    }

    /// Build the Redis key for the cached entry's version: `"gfs:v:<path>"`.
    /// A cache-side companion only; versions are assigned by the S3 commit.
    fn version_key(path: &str) -> String {
        format!("{KEY_PREFIX}v:{path}")
    }

    /// Fetch a cache entry from Redis. Corrupt entries (e.g. from a schema change or
    /// partial write) are treated as misses rather than errors for graceful degradation.
    pub async fn get(&self, path: &str) -> Result<Option<CacheEntry>, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            tracing::debug!(path, "L2 circuit breaker open, skipping get");
            return Ok(None);
        }

        let result: Result<Option<Vec<u8>>, redis::RedisError> =
            self.conn.clone().get(Self::key(path)).await;

        match result {
            Ok(data) => {
                self.circuit_breaker.record_success();
                match data {
                    Some(bytes) => match CacheEntry::from_bytes(&bytes) {
                        Ok(entry) => Ok(Some(entry)),
                        Err(e) => {
                            tracing::warn!(path, error = %e, "corrupt L2 cache entry, treating as miss");
                            Ok(None)
                        }
                    },
                    None => Ok(None),
                }
            }
            Err(e) => {
                self.circuit_breaker.record_failure();
                Err(e)
            }
        }
    }

    /// Write a cache entry to Redis with a TTL, plus its companion version key,
    /// unless Redis already holds the same or a newer version of the path.
    /// Returns [`CacheWrite::Skipped`] when the circuit breaker is open.
    ///
    /// The compare and both writes run in one Lua script, so a slow writer or
    /// a stale read-backfill can never replace a newer entry.
    pub async fn set(
        &self,
        path: &str,
        entry: &CacheEntry,
        ttl_seconds: u64,
    ) -> Result<CacheWrite, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            tracing::debug!(path, "L2 circuit breaker open, skipping set");
            return Ok(CacheWrite::Skipped);
        }

        let result: Result<(i64, String), redis::RedisError> = SET_IF_NEWER
            .key(Self::key(path))
            .key(Self::version_key(path))
            .arg(entry.to_bytes())
            .arg(entry.meta.version)
            .arg(ttl_seconds)
            .invoke_async(&mut self.conn.clone())
            .await;

        match &result {
            Ok(_) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        CacheWrite::from_script_reply(result?)
    }

    /// Delete a cache entry and its version key from Redis. Removing the
    /// version key lets the next [`set`](Self::set) store any version —
    /// including version 1 after a delete.
    pub async fn delete(&self, path: &str) -> Result<(), redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            tracing::debug!(path, "L2 circuit breaker open, skipping delete");
            return Ok(());
        }

        let result: Result<(), redis::RedisError> = self
            .conn
            .clone()
            .del(&[Self::key(path), Self::version_key(path)])
            .await;

        match &result {
            Ok(()) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        result
    }

    /// Delete the entry and its version key only if Redis still holds
    /// `version` for the path (a compare-and-delete). Returns whether it
    /// deleted; `false` when the circuit breaker is open.
    pub async fn delete_if_version(
        &self,
        path: &str,
        version: u64,
    ) -> Result<bool, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            tracing::debug!(path, "L2 circuit breaker open, skipping delete_if_version");
            return Ok(false);
        }

        let result: Result<i64, redis::RedisError> = DELETE_IF_VERSION
            .key(Self::key(path))
            .key(Self::version_key(path))
            .arg(version)
            .invoke_async(&mut self.conn.clone())
            .await;

        match &result {
            Ok(_) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        Ok(result? == 1)
    }

    /// Ping Redis to check connectivity.
    pub async fn ping(&self) -> Result<(), redis::RedisError> {
        redis::cmd("PING")
            .query_async::<String>(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    /// Multi-get for batch operations. Issues a single Redis MGET round-trip instead of
    /// N individual GETs, significantly reducing latency for batch reads.
    pub async fn mget(&self, paths: &[&str]) -> Result<Vec<Option<CacheEntry>>, redis::RedisError> {
        if paths.is_empty() {
            return Ok(vec![]);
        }

        if !self.circuit_breaker.allow_request() {
            tracing::debug!("L2 circuit breaker open, skipping mget");
            return Ok(vec![None; paths.len()]);
        }

        let keys: Vec<String> = paths.iter().map(|p| Self::key(p)).collect();
        let result: Result<Vec<Option<Vec<u8>>>, redis::RedisError> = redis::cmd("MGET")
            .arg(&keys)
            .query_async(&mut self.conn.clone())
            .await;

        match result {
            Ok(results) => {
                self.circuit_breaker.record_success();
                Ok(results
                    .into_iter()
                    .map(|opt| {
                        opt.and_then(|bytes| match CacheEntry::from_bytes(&bytes) {
                            Ok(entry) => Some(entry),
                            Err(e) => {
                                tracing::warn!(error = %e, "corrupt L2 cache entry in mget");
                                None
                            }
                        })
                    })
                    .collect())
            }
            Err(e) => {
                self.circuit_breaker.record_failure();
                Err(e)
            }
        }
    }
}
