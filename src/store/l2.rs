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
use super::types::CacheEntry;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use std::time::Duration;

/// Key prefix namespaces all GroveFS keys in Redis to avoid collisions
/// with other services sharing the same instance.
const KEY_PREFIX: &str = "gfs:";
/// Number of consecutive failures before the circuit breaker opens.
const CB_FAILURE_THRESHOLD: u64 = 5;
/// How long the circuit stays open before allowing a probe request through.
const CB_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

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

    /// Build the Redis key for a lightweight version counter: `"gfs:v:<path>"`.
    /// Stored separately so `get_version()` avoids deserializing the full entry.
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

    /// Write a cache entry to Redis with a TTL. Also writes a separate lightweight
    /// version key so `get_version()` doesn't need to deserialize the full entry.
    /// Both writes are pipelined for atomicity.
    pub async fn set(
        &self,
        path: &str,
        entry: &CacheEntry,
        ttl_seconds: u64,
    ) -> Result<(), redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            tracing::debug!(path, "L2 circuit breaker open, skipping set");
            return Ok(());
        }

        let bytes = entry.to_bytes();
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("SET")
            .arg(Self::key(path))
            .arg(bytes)
            .arg("EX")
            .arg(ttl_seconds)
            .ignore()
            .cmd("SET")
            .arg(Self::version_key(path))
            .arg(entry.meta.version)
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

    /// Delete a cache entry and its version key from Redis.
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

    /// Write only the content entry to Redis (no version key update).
    ///
    /// Used when the version key was already updated via [`incr_version`],
    /// avoiding a redundant SET on the version key.
    pub async fn set_content_only(
        &self,
        path: &str,
        entry: &CacheEntry,
        ttl_seconds: u64,
    ) -> Result<(), redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            tracing::debug!(path, "L2 circuit breaker open, skipping set_content_only");
            return Ok(());
        }

        let bytes = entry.to_bytes();
        let result: Result<(), redis::RedisError> = redis::cmd("SET")
            .arg(Self::key(path))
            .arg(bytes)
            .arg("EX")
            .arg(ttl_seconds)
            .query_async(&mut self.conn.clone())
            .await;

        match &result {
            Ok(()) => self.circuit_breaker.record_success(),
            Err(_) => self.circuit_breaker.record_failure(),
        }

        result
    }

    /// Atomically increment the version counter for a path and return the
    /// new value. Uses `INCR` + `EXPIRE` in a pipeline.
    ///
    /// Redis `INCR` on a non-existent key returns 1 (treats missing as 0),
    /// matching the existing behavior where `get_version` returns 0 and we
    /// compute `0 + 1 = 1`.
    pub async fn incr_version(
        &self,
        path: &str,
        ttl_seconds: u64,
    ) -> Result<u64, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(1);
        }

        let key = Self::version_key(path);
        let mut pipe = redis::pipe();
        pipe.atomic()
            .incr(&key, 1u64)
            .expire(&key, ttl_seconds as i64)
            .ignore();

        let result: Result<(u64,), redis::RedisError> =
            pipe.query_async(&mut self.conn.clone()).await;

        match result {
            Ok((version,)) => {
                self.circuit_breaker.record_success();
                Ok(version)
            }
            Err(e) => {
                self.circuit_breaker.record_failure();
                Err(e)
            }
        }
    }

    /// Get the current version for a path from the lightweight version key.
    /// Returns 0 if not found.
    pub async fn get_version(&self, path: &str) -> Result<u64, redis::RedisError> {
        if !self.circuit_breaker.allow_request() {
            return Ok(0);
        }

        let result: Result<Option<u64>, redis::RedisError> =
            self.conn.clone().get(Self::version_key(path)).await;

        match result {
            Ok(v) => {
                self.circuit_breaker.record_success();
                Ok(v.unwrap_or(0))
            }
            Err(e) => {
                self.circuit_breaker.record_failure();
                Err(e)
            }
        }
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
