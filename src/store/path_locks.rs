//! Per-path in-process locks.
//!
//! Same-path commits within one process are serialised so that racers do not
//! each pay the latency of a rejected conditional put (1-5 s on SeaweedFS).
//! This is an efficiency measure only: correctness is still decided by the S3
//! conditional put, which also covers races between instances.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Entries = HashMap<String, Arc<tokio::sync::Mutex<()>>>;

/// A map of per-path async mutexes.
///
/// A path's entry exists only while a [`PathGuard`] or a waiter for that path
/// exists, including waiters whose future was dropped.
#[derive(Default)]
pub struct PathLocks {
    entries: Arc<Mutex<Entries>>,
}

/// Holds a path lock; releases it, and removes the map entry if nobody else
/// holds or awaits it, on drop.
///
/// Also created while still waiting, so that a cancelled `lock` future cleans
/// up through the same `Drop`.
pub struct PathGuard {
    entries: Arc<Mutex<Entries>>,
    path: String,
    // Declared before `mutex` so the lock is released before the Arc is dropped.
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    mutex: Option<Arc<tokio::sync::Mutex<()>>>,
}

fn lock_entries(entries: &Mutex<Entries>) -> std::sync::MutexGuard<'_, Entries> {
    entries.lock().unwrap_or_else(|e| e.into_inner())
}

impl PathLocks {
    /// Wait for exclusive access to `path`.
    pub async fn lock(&self, path: &str) -> PathGuard {
        // Every Arc clone is taken under the map lock, so the strong count
        // seen in `PathGuard::drop` (also under the map lock) is exact.
        let mutex = lock_entries(&self.entries)
            .entry(path.to_string())
            .or_default()
            .clone();
        let mut pending = PathGuard {
            entries: self.entries.clone(),
            path: path.to_string(),
            guard: None,
            mutex: Some(mutex.clone()),
        };
        // If this future is cancelled while waiting, the in-flight
        // `lock_owned` future (which holds its own Arc clone) is dropped
        // before the local `pending`. `PathGuard::drop` then sees the exact
        // strong count and removes the entry. Cleanup relies on that order.
        pending.guard = Some(mutex.lock_owned().await);
        pending
    }

    /// Number of paths currently locked or awaited.
    pub fn len(&self) -> usize {
        lock_entries(&self.entries).len()
    }

    /// True when no path is locked or awaited.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Drop for PathGuard {
    fn drop(&mut self) {
        let mut entries = lock_entries(&self.entries);
        drop(self.guard.take());
        drop(self.mutex.take());
        // Only the map's own Arc left means no guard or waiter remains.
        if entries
            .get(&self.path)
            .is_some_and(|m| Arc::strong_count(m) == 1)
        {
            entries.remove(&self.path);
        }
    }
}
