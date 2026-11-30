//! Branches of the write path's post-commit re-cache (`evict_and_recache`),
//! driven with stub tier and S3 operations.

use cambiumdb_server::store::evict_and_recache;
use cambiumdb_server::store::types::CacheWrite;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

const COMMITTED: u64 = 4;

/// Records every call the helper makes.
#[derive(Default)]
struct Calls {
    sets: AtomicUsize,
    heads: AtomicUsize,
    evicted: Mutex<Vec<u64>>,
}

/// Run the helper with `set` replies taken in order and the given S3 HEAD.
async fn run(set_replies: Vec<CacheWrite>, head: Result<Option<u64>, &'static str>) -> Calls {
    let calls = Calls::default();
    let replies = Mutex::new(set_replies.into_iter());
    evict_and_recache(
        "test",
        "p",
        COMMITTED,
        || {
            calls.sets.fetch_add(1, Ordering::SeqCst);
            let reply = replies.lock().unwrap().next().expect("unexpected set");
            async move { Ok::<_, &'static str>(reply) }
        },
        || {
            calls.heads.fetch_add(1, Ordering::SeqCst);
            async move { head }
        },
        |cached| {
            calls.evicted.lock().unwrap().push(cached);
            async move { Ok::<_, &'static str>(true) }
        },
    )
    .await;
    calls
}

#[tokio::test]
async fn stored_needs_no_head_or_evict() {
    let calls = run(vec![CacheWrite::Stored], Ok(Some(COMMITTED))).await;
    assert_eq!(calls.sets.load(Ordering::SeqCst), 1);
    assert_eq!(calls.heads.load(Ordering::SeqCst), 0);
    assert!(calls.evicted.lock().unwrap().is_empty());
}

/// S3 has moved past our commit: the cached newer entry is legitimate.
#[tokio::test]
async fn newer_in_s3_leaves_tier_alone() {
    let calls = run(
        vec![CacheWrite::NewerCached { cached: 5 }],
        Ok(Some(COMMITTED + 1)),
    )
    .await;
    assert_eq!(calls.sets.load(Ordering::SeqCst), 1);
    assert!(calls.evicted.lock().unwrap().is_empty());
}

/// The path was deleted after our commit: the deleter owns the caches.
#[tokio::test]
async fn deleted_in_s3_leaves_tier_alone() {
    let calls = run(vec![CacheWrite::NewerCached { cached: 5 }], Ok(None)).await;
    assert_eq!(calls.sets.load(Ordering::SeqCst), 1);
    assert!(calls.evicted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn head_failure_leaves_tier_alone() {
    let calls = run(vec![CacheWrite::NewerCached { cached: 5 }], Err("boom")).await;
    assert_eq!(calls.sets.load(Ordering::SeqCst), 1);
    assert!(calls.evicted.lock().unwrap().is_empty());
}

/// S3 still holds our version: the newer cached entry is stale, so it is
/// removed by compare-and-delete on exactly the refusing version, then re-set.
#[tokio::test]
async fn stale_newer_entry_is_evicted_by_version_and_recached() {
    let calls = run(
        vec![CacheWrite::NewerCached { cached: 5 }, CacheWrite::Stored],
        Ok(Some(COMMITTED)),
    )
    .await;
    assert_eq!(*calls.evicted.lock().unwrap(), vec![5]);
    assert_eq!(calls.sets.load(Ordering::SeqCst), 2);
}

/// A second refusal (another entry landed after the compare-and-delete) is
/// left in place: no second eviction, no further set.
#[tokio::test]
async fn second_refusal_leaves_the_newer_entry() {
    let calls = run(
        vec![
            CacheWrite::NewerCached { cached: 5 },
            CacheWrite::NewerCached { cached: 6 },
        ],
        Ok(Some(COMMITTED)),
    )
    .await;
    assert_eq!(*calls.evicted.lock().unwrap(), vec![5], "evicted once only");
    assert_eq!(calls.sets.load(Ordering::SeqCst), 2);
}
