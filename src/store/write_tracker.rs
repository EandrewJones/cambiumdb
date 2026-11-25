//! Adaptive write-frequency detection for cache isolation.
//!
//! # Problem
//!
//! The GroveFS cache treats all entries identically. When one client
//! writes to the same path every few seconds (e.g. a frequently rewritten scratch file), those
//! writes force-insert into L1 (bypassing moka's TinyLFU admission filter),
//! broadcast pubsub invalidation to all instances, and evict stable content
//! that every other client depends on.
//!
//! # Approach
//!
//! Inspired by Caffeine/moka's W-TinyLFU frequency sketch — but applied to
//! *writes* instead of reads, since moka's `insert()` bypasses the admission
//! filter.
//!
//! A shared Redis counter (`INCR wf:{path_hash}`) tracks cluster-wide write
//! frequency per path. Paths exceeding a configurable threshold within a
//! sliding window are classified as [`WriteProfile::Hot`] and receive
//! defensive treatment: L1 insert and pubsub invalidation are suppressed,
//! and L2 TTL is shortened.
//!
//! # Why Redis, not per-instance tracking
//!
//! With round-robin routing and no sticky sessions, each instance sees ~1/N
//! of writes for any path. Per-instance counters create false negatives that
//! scale with instance count. The Redis counter gives cluster-wide accuracy
//! at the cost of one `INCR` per write — which replaces the `GET` (version
//! check) we eliminate for writes without `if_version`.
//!
//! # Cooldown
//!
//! The counter key has a TTL equal to the detection window. No writes for one
//! full window = key expires = path automatically reverts to Normal. No
//! explicit cooldown logic or pubsub propagation needed.
//!
//! See `docs/write-frequency-detection.md` for full design rationale and
//! tuning guidance.

use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use std::hash::{Hash, Hasher};

/// Key prefix for write-frequency counters in Redis.
const WF_KEY_PREFIX: &str = "wf:";

/// Result of classifying a path's write frequency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteProfile {
    /// Write frequency below threshold — full cache treatment
    /// (L1 insert, pubsub broadcast, normal L2 TTL).
    Normal,
    /// Write frequency above threshold — defensive treatment
    /// (skip L1 insert, skip pubsub, short L2 TTL).
    Hot,
}

/// Configuration for write-frequency detection.
#[derive(Debug, Clone)]
pub struct WriteTrackerConfig {
    /// Sliding window duration in seconds.
    pub window_seconds: u64,
    /// Cluster-wide write count that triggers Hot classification.
    pub hot_threshold: u32,
    /// L2 TTL (seconds) for entries classified as Hot.
    pub hot_ttl_seconds: u64,
}

/// Tracks per-path write frequency using shared Redis counters.
///
/// Each call to [`record_write`] increments a counter key in Redis and
/// returns the resulting [`WriteProfile`]. The counter key auto-expires
/// after the configured window, providing automatic cooldown.
pub struct WriteFrequencyTracker {
    conn: ConnectionManager,
    config: WriteTrackerConfig,
}

impl WriteFrequencyTracker {
    pub fn new(conn: ConnectionManager, config: WriteTrackerConfig) -> Self {
        Self { conn, config }
    }

    /// Record a write to `path` and return the resulting profile.
    ///
    /// Internally runs `INCR` + conditional `EXPIRE` on the counter key.
    /// On Redis failure, returns [`WriteProfile::Normal`] for graceful
    /// degradation (the write proceeds with full cache treatment).
    pub async fn record_write(&self, path: &str) -> WriteProfile {
        let key = Self::counter_key(path);

        match self.incr_and_check(&key).await {
            Ok(profile) => profile,
            Err(e) => {
                tracing::warn!(path, error = %e, "write frequency tracker Redis error, defaulting to Normal");
                WriteProfile::Normal
            }
        }
    }

    /// Returns the hot L2 TTL from config.
    pub fn hot_ttl_seconds(&self) -> u64 {
        self.config.hot_ttl_seconds
    }

    async fn incr_and_check(&self, key: &str) -> Result<WriteProfile, redis::RedisError> {
        let count: u64 = self.conn.clone().incr(key, 1u64).await?;

        // Set TTL on first write in window (when counter is 1)
        if count == 1 {
            let _: () = self
                .conn
                .clone()
                .expire(key, self.config.window_seconds as i64)
                .await?;
        }

        if count > self.config.hot_threshold as u64 {
            Ok(WriteProfile::Hot)
        } else {
            Ok(WriteProfile::Normal)
        }
    }

    /// Build the Redis key for a path's write-frequency counter.
    fn counter_key(path: &str) -> String {
        let hash = Self::hash_path(path);
        format!("{WF_KEY_PREFIX}{hash}")
    }

    /// Hash a path to a u64 for use as a compact Redis key suffix.
    /// Uses SipHash (Rust's default hasher) — collision-safe at our scale
    /// (hundreds of paths).
    fn hash_path(path: &str) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        path.hash(&mut hasher);
        hasher.finish()
    }
}
