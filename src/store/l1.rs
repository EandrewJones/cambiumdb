//! **L1 — In-process cache** (backed by [moka](https://docs.rs/moka)).
//!
//! The fastest tier (~1 µs reads). Each service instance has its own L1 — it is
//! **not shared** across instances. Cross-instance coherence is handled by the
//! [`CacheSync`](super::cache_sync::CacheSync) pub/sub layer.
//!
//! ## Per-entry TTL with jitter
//!
//! Uses moka's [`Expiry`] trait to apply per-entry TTL with +/-20% random jitter.
//! This prevents thundering herd on synchronized mass expiry — entries inserted
//! around the same time expire at different moments, spreading L2 refill load.
//!
//! ## On failure
//!
//! L1 is in-process, so it effectively cannot fail. If moka panics
//! (extremely unlikely), the process crashes.

use super::types::{CacheEntry, CacheWrite};
use moka::future::Cache;
use moka::ops::compute::{CompResult, Op};
use moka::Expiry;
use rand::RngExt;
use std::time::{Duration, Instant};

/// In-process cache backed by [moka](https://docs.rs/moka).
///
/// Moka is chosen because it is concurrent (lock-free reads), async-friendly,
/// and supports weighted eviction — letting us cap memory usage by MB rather than
/// entry count. Per-entry TTL with jitter is handled via a custom [`Expiry`]
/// implementation.
#[derive(Clone)]
pub struct L1Cache {
    cache: Cache<String, CacheEntry>,
    default_ttl_seconds: u64,
}

/// Custom expiry that applies +/-20% jitter to the default TTL on every
/// insert and update. Reads do not modify the expiry.
struct L1Expiry {
    default_ttl: Duration,
}

impl L1Expiry {
    /// Return the default TTL with +/-20% random jitter.
    fn jittered_ttl(&self) -> Duration {
        let jitter = rand::rng().random_range(0.8..=1.2);
        self.default_ttl.mul_f64(jitter)
    }
}

impl Expiry<String, CacheEntry> for L1Expiry {
    fn expire_after_create(
        &self,
        _key: &String,
        _value: &CacheEntry,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(self.jittered_ttl())
    }

    fn expire_after_update(
        &self,
        _key: &String,
        _value: &CacheEntry,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(self.jittered_ttl())
    }

    // expire_after_read: default impl returns duration_until_expiry (no change)
}

impl L1Cache {
    /// Build a new L1 cache capped at `max_size_mb` megabytes.
    ///
    /// The weigher approximates each entry's memory footprint (content + metadata + overhead)
    /// so moka can enforce the MB cap via weighted eviction.
    pub fn new(max_size_mb: u64, default_ttl_seconds: u64) -> Self {
        let expiry = L1Expiry {
            default_ttl: Duration::from_secs(default_ttl_seconds),
        };

        let cache = Cache::builder()
            .weigher(|_key: &String, value: &CacheEntry| -> u32 {
                // Weight is the approximate memory size in bytes
                let size = value.content.len()
                    + value.meta.path.len()
                    + value.meta.content_type.len()
                    + 128;
                size.min(u32::MAX as usize) as u32
            })
            .max_capacity(max_size_mb * 1024 * 1024)
            .expire_after(expiry)
            .build();

        Self {
            cache,
            default_ttl_seconds,
        }
    }

    /// Look up a cache entry by path. Returns `None` on miss or TTL expiry.
    pub async fn get(&self, path: &str) -> Option<CacheEntry> {
        self.cache.get(path).await
    }

    /// Insert an entry unless the cache already holds the same or a newer
    /// version of the path, reporting which.
    ///
    /// The check and the put run under moka's per-key lock, so a slow writer
    /// or a stale read-backfill can never replace a newer entry.
    ///
    /// The `_ttl_seconds` parameter is accepted for interface consistency but
    /// not used — the [`L1Expiry`] controls per-entry TTL with jitter.
    pub async fn insert(&self, path: &str, entry: CacheEntry, _ttl_seconds: u64) -> CacheWrite {
        let new_version = entry.meta.version;
        let result = self
            .cache
            .entry(path.to_string())
            .and_compute_with(|existing| {
                let op = match existing {
                    Some(current) if current.value().meta.version >= new_version => Op::Nop,
                    _ => Op::Put(entry),
                };
                std::future::ready(op)
            })
            .await;
        match result {
            CompResult::Inserted(_) | CompResult::ReplacedWith(_) => CacheWrite::Stored,
            CompResult::Unchanged(current) if current.value().meta.version > new_version => {
                CacheWrite::NewerCached {
                    cached: current.value().meta.version,
                }
            }
            _ => CacheWrite::SameVersion,
        }
    }

    /// Remove a single entry from the cache (e.g. on write or cross-instance
    /// invalidation). With the entry gone, the next [`insert`](Self::insert)
    /// is accepted at any version — including version 1 after a delete.
    pub async fn invalidate(&self, path: &str) {
        self.cache.invalidate(path).await;
    }

    /// Remove the entry only if it still holds `version` (a compare-and-delete
    /// under moka's per-key lock). Returns whether it removed an entry.
    pub async fn invalidate_if_version(&self, path: &str, version: u64) -> bool {
        let result = self
            .cache
            .entry(path.to_string())
            .and_compute_with(|existing| {
                let op = match existing {
                    Some(current) if current.value().meta.version == version => Op::Remove,
                    _ => Op::Nop,
                };
                std::future::ready(op)
            })
            .await;
        matches!(result, CompResult::Removed(_))
    }

    pub fn default_ttl_seconds(&self) -> u64 {
        self.default_ttl_seconds
    }
}
