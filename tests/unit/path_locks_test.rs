use cambiumdb_server::store::path_locks::PathLocks;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn same_path_serializes() {
    let locks = Arc::new(PathLocks::default());
    let guard = locks.lock("a").await;

    let l = locks.clone();
    let waiter = tokio::spawn(async move {
        let _g = l.lock("a").await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());

    drop(guard);
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter completes after release")
        .unwrap();
}

#[tokio::test]
async fn different_paths_do_not_block() {
    let locks = PathLocks::default();
    let _a = locks.lock("a").await;
    tokio::time::timeout(Duration::from_millis(100), locks.lock("b"))
        .await
        .expect("different path is not blocked");
}

#[tokio::test]
async fn entries_removed_after_release() {
    let locks = Arc::new(PathLocks::default());
    let mut tasks = Vec::new();
    for _ in 0..10 {
        let l = locks.clone();
        tasks.push(tokio::spawn(async move {
            let _g = l.lock("a").await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert!(locks.is_empty());
}

#[tokio::test]
async fn cancelled_waiter_does_not_leak() {
    let locks = Arc::new(PathLocks::default());
    let guard = locks.lock("a").await;

    let l = locks.clone();
    let waiter = tokio::spawn(async move {
        let _g = l.lock("a").await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    waiter.abort();
    let _ = waiter.await;

    drop(guard);
    assert!(locks.is_empty());
    assert_eq!(locks.len(), 0);
}

/// The holder releases (waking the waiter) and the waiter is then cancelled
/// before it runs again: its in-flight acquire must still clean up the entry.
/// The default current-thread runtime does not poll the waiter between the
/// `drop` and the `abort`, as no `.await` separates them.
#[tokio::test]
async fn release_then_abort_unpolled_waiter_does_not_leak() {
    let locks = Arc::new(PathLocks::default());
    let guard = locks.lock("a").await;

    let l = locks.clone();
    let waiter = tokio::spawn(async move {
        let _g = l.lock("a").await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "waiter is parked on the lock");

    drop(guard);
    waiter.abort();
    let _ = waiter.await;

    assert!(locks.is_empty());
}
