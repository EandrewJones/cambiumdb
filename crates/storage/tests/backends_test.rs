use bytes::Bytes;
use cambiumdb_core::conformance::check;
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use cambiumdb_storage::conformance::run_suite;
use cambiumdb_storage::{LocalFsStorage, MemoryStorage, Storage};
use std::collections::BTreeSet;
use std::sync::Arc;

fn k(s: &str) -> Key {
    Key::new(s.to_string()).unwrap()
}

async fn put(s: &dyn Storage, key: &str, b: &'static [u8]) -> PutOutcome {
    match s
        .execute(StorageRequest::PutIfAbsent {
            key: k(key),
            bytes: Bytes::from_static(b),
        })
        .await
    {
        StorageResponse::Put(Ok(o)) => o,
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_passes_suite() {
    let trace = run_suite(Arc::new(MemoryStorage::new()), "suite/mem/").await;
    assert!(!trace.is_empty());
    assert_eq!(check(&trace), Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn localfs_passes_suite() {
    let dir = tempfile::tempdir().unwrap();
    let s = LocalFsStorage::new(dir.path().to_path_buf()).unwrap();
    let trace = run_suite(Arc::new(s), "suite/fs/").await;
    assert!(!trace.is_empty());
    assert_eq!(check(&trace), Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn localfs_racing_creators_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(LocalFsStorage::new(dir.path().to_path_buf()).unwrap());
    for round in 0..100 {
        let key = k(&format!("race/{round}"));
        let mut tasks = Vec::new();
        for i in 0..8u8 {
            let s = s.clone();
            let key = key.clone();
            tasks.push(tokio::spawn(async move {
                s.execute(StorageRequest::PutIfAbsent {
                    key,
                    bytes: Bytes::from(vec![i; 4096]),
                })
                .await
            }));
        }
        let mut created = 0;
        let mut winner = None;
        for (i, t) in tasks.into_iter().enumerate() {
            match t.await.unwrap() {
                StorageResponse::Put(Ok(PutOutcome::Created)) => {
                    created += 1;
                    winner = Some(i as u8);
                }
                StorageResponse::Put(Ok(PutOutcome::AlreadyExists)) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(created, 1, "round {round}");
        match s.execute(StorageRequest::Get { key, range: None }).await {
            StorageResponse::Get(Ok(Some(b))) => {
                assert_eq!(b.as_ref(), &vec![winner.unwrap(); 4096][..])
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

async fn list_returns_all(s: &dyn Storage) {
    let names = ["l/a", "l/b/c", "l/b/d", "l/e", "other/x"];
    for n in names {
        assert_eq!(put(s, n, b"v").await, PutOutcome::Created);
    }
    let StorageResponse::List(Ok(keys)) = s.execute(StorageRequest::List { prefix: k("l/") }).await
    else {
        panic!("list failed")
    };
    let got: BTreeSet<String> = keys.iter().map(|x| x.as_str().to_string()).collect();
    assert_eq!(keys.len(), got.len(), "no duplicates");
    let want: BTreeSet<String> = ["l/a", "l/b/c", "l/b/d", "l/e"].map(String::from).into();
    assert_eq!(got, want);
    // A partial last segment is a plain string prefix.
    let StorageResponse::List(Ok(keys)) =
        s.execute(StorageRequest::List { prefix: k("l/b/") }).await
    else {
        panic!()
    };
    assert_eq!(keys.len(), 2);
    let StorageResponse::List(Ok(keys)) =
        s.execute(StorageRequest::List { prefix: k("l/e") }).await
    else {
        panic!()
    };
    assert_eq!(keys.len(), 1);
    let StorageResponse::List(Ok(keys)) =
        s.execute(StorageRequest::List { prefix: k("nope/") }).await
    else {
        panic!()
    };
    assert!(keys.is_empty());
}

#[tokio::test]
async fn list_returns_all_keys_unordered_ok() {
    list_returns_all(&MemoryStorage::new()).await;
    let dir = tempfile::tempdir().unwrap();
    list_returns_all(&LocalFsStorage::new(dir.path().to_path_buf()).unwrap()).await;
}

/// Every backend under test, fresh, with its temp dir kept alive.
fn backends() -> Vec<(&'static str, Arc<dyn Storage>, Option<tempfile::TempDir>)> {
    let dir = tempfile::tempdir().unwrap();
    let fs = LocalFsStorage::new(dir.path().to_path_buf()).unwrap();
    vec![
        ("memory", Arc::new(MemoryStorage::new()), None),
        ("localfs", Arc::new(fs), Some(dir)),
    ]
}

mod delete {
    use super::*;
    use cambiumdb_storage::conformance as c;
    macro_rules! scenario {
        ($name:ident) => {
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $name() {
                for (label, s, _dir) in backends() {
                    let trace = c::$name(s, "del/").await;
                    assert!(!trace.is_empty(), "{label}");
                    assert_eq!(check(&trace), Ok(()), "{label}");
                }
            }
        };
    }
    scenario!(delete_then_get_none);
    scenario!(delete_missing_ok);
    scenario!(recreate_after_delete_created);
    scenario!(delete_leaves_neighbours);
}
