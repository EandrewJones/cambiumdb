//! Commit protocol: S3 conditional writes as the single commit point.

use crate::common;
use bytes::Bytes;
use cambiumdb_server::store::commit::{commit, resolve_precondition_failure, Expect, PutOutcome};
use cambiumdb_server::store::l3::{L3Store, PutCondition};
use cambiumdb_server::store::types::ObjectMeta;
use cambiumdb_server::store::StoreError;
use std::collections::HashSet;
use std::sync::Arc;

async fn store() -> Arc<L3Store> {
    Arc::new(L3Store::with_client(
        common::shared_s3_client().await,
        common::TEST_BUCKET.to_string(),
    ))
}

fn unique_path() -> String {
    format!("commit/{}", uuid::Uuid::new_v4())
}

async fn commit_any(l3: &L3Store, path: &str, body: &str) -> Result<u64, StoreError> {
    commit(
        l3,
        path,
        &Bytes::from(body.to_string()),
        "text/plain",
        Expect::Any,
    )
    .await
    .map(|meta| meta.version)
}

#[tokio::test]
async fn sequential_unconditional_commits_increment_versions() {
    let l3 = store().await;
    let path = unique_path();

    let mut versions = Vec::new();
    for body in ["a", "bb", "ccc"] {
        let meta = commit(&l3, &path, &Bytes::from(body), "text/plain", Expect::Any)
            .await
            .expect("commit succeeds");
        assert_eq!(meta.size, body.len() as u64);
        assert_eq!(meta.content_type, "text/plain");
        assert_eq!(meta.path, path);
        versions.push(meta.version);
    }
    assert_eq!(versions, vec![1, 2, 3]);

    let head = l3.head(&path).await.unwrap().expect("object exists");
    assert_eq!(head.meta.version, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_unconditional_commits_get_distinct_versions() {
    let l3 = store().await;
    let path = unique_path();

    let mut handles = Vec::new();
    for i in 0..20 {
        let l3 = Arc::clone(&l3);
        let path = path.clone();
        handles.push(tokio::spawn(async move {
            commit_any(&l3, &path, &format!("writer-{i}")).await
        }));
    }

    let mut ok_versions = Vec::new();
    for handle in handles {
        match handle.await.unwrap() {
            Ok(v) => ok_versions.push(v),
            Err(StoreError::Contended { path: p }) => assert_eq!(p, path),
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }

    assert!(!ok_versions.is_empty(), "at least one writer must succeed");
    let distinct: HashSet<u64> = ok_versions.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        ok_versions.len(),
        "acknowledged versions must be distinct: {ok_versions:?}"
    );

    let head = l3.head(&path).await.unwrap().expect("object exists");
    assert_eq!(
        head.meta.version,
        ok_versions.len() as u64,
        "every acknowledged write must bump the version: {ok_versions:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_conditional_commits_have_one_winner() {
    let l3 = store().await;
    let path = unique_path();
    assert_eq!(commit_any(&l3, &path, "base").await.unwrap(), 1);

    let mut handles = Vec::new();
    for i in 0..10 {
        let l3 = Arc::clone(&l3);
        let path = path.clone();
        handles.push(tokio::spawn(async move {
            commit(
                &l3,
                &path,
                &Bytes::from(format!("writer-{i}")),
                "text/plain",
                Expect::Version(1),
            )
            .await
        }));
    }

    let mut winners = 0;
    let mut losers = 0;
    for handle in handles {
        match handle.await.unwrap() {
            Ok(meta) => {
                assert_eq!(meta.version, 2);
                winners += 1;
            }
            Err(StoreError::VersionConflict {
                expected: 1,
                actual: 2,
            }) => losers += 1,
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(losers, 9);
}

/// Same-content CAS: identical bodies used to share an ETag, so several writers
/// expecting v1 could all pass `If-Match` and all "win" v2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_content_cas_has_one_winner() {
    let l3 = store().await;
    let path = unique_path();
    let same_body = Bytes::from_static(b"same-body");
    commit(&l3, &path, &same_body, "text/plain", Expect::Any)
        .await
        .unwrap();

    let mut handles = Vec::new();
    for _ in 0..8 {
        let l3 = Arc::clone(&l3);
        let path = path.clone();
        let same_body = same_body.clone();
        handles.push(tokio::spawn(async move {
            commit(&l3, &path, &same_body, "text/plain", Expect::Version(1)).await
        }));
    }

    let mut winners = 0;
    for handle in handles {
        match handle.await.unwrap() {
            Ok(meta) => {
                assert_eq!(meta.version, 2);
                winners += 1;
            }
            Err(StoreError::VersionConflict {
                expected: 1,
                actual: 2,
            })
            | Err(StoreError::Contended { .. }) => {}
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(winners, 1, "exactly one same-content CAS may win");

    let head = l3.head(&path).await.unwrap().expect("object exists");
    assert_eq!(head.meta.version, 2);
}

#[tokio::test]
async fn create_only_on_existing_path_conflicts() {
    let l3 = store().await;
    let path = unique_path();
    for body in ["1", "2", "3"] {
        commit_any(&l3, &path, body).await.unwrap();
    }

    let result = commit(
        &l3,
        &path,
        &Bytes::from_static(b"new"),
        "text/plain",
        Expect::Version(0),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(StoreError::VersionConflict {
                expected: 0,
                actual: 3
            })
        ),
        "got {result:?}"
    );
}

#[tokio::test]
async fn conditional_on_missing_path_reports_actual_zero() {
    let l3 = store().await;
    let path = unique_path();

    let result = commit(
        &l3,
        &path,
        &Bytes::from_static(b"x"),
        "text/plain",
        Expect::Version(5),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(StoreError::VersionConflict {
                expected: 5,
                actual: 0
            })
        ),
        "got {result:?}"
    );
    assert!(l3.head(&path).await.unwrap().is_none());
}

/// Simulates an SDK resend after a lost response: the object already carries attempt
/// "A", so resolving a precondition failure for "A" is success; for "B" it is a loss.
#[tokio::test]
async fn precondition_failure_on_own_commit_resolves_as_committed() {
    let l3 = store().await;
    let path = unique_path();
    let meta = ObjectMeta {
        path: path.clone(),
        content_type: "text/plain".to_string(),
        version: 4,
        updated_at: 1_700_000_000,
        size: 3,
    };
    l3.put_conditional(
        &path,
        &Bytes::from_static(b"abc"),
        &meta,
        PutCondition::IfAbsent,
        "A",
    )
    .await
    .unwrap();

    match resolve_precondition_failure(&l3, &path, "A").await.unwrap() {
        PutOutcome::Committed(m) => {
            assert_eq!(m.version, 4);
            assert_eq!(m.size, 3);
            assert_eq!(m.path, path);
        }
        other => panic!("expected Committed, got {other:?}"),
    }
    assert!(matches!(
        resolve_precondition_failure(&l3, &path, "B").await.unwrap(),
        PutOutcome::Lost { actual: 4 }
    ));
    assert!(matches!(
        resolve_precondition_failure(&l3, &unique_path(), "A")
            .await
            .unwrap(),
        PutOutcome::Lost { actual: 0 }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_one_instance_all_commit() {
    let service = common::start_service().await;
    let client = common::client();
    let path = unique_path();

    let mut tasks = Vec::new();
    for i in 0..16 {
        let client = client.clone();
        let url = format!("{}/v1/objects/{path}", service.addr);
        tasks.push(tokio::spawn(async move {
            let resp = client
                .put(url)
                .header("content-type", "text/plain")
                .body(format!("body-{i}"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let json: serde_json::Value = resp.json().await.unwrap();
            json["version"].as_u64().expect("version")
        }));
    }
    let mut versions = HashSet::new();
    for t in tasks {
        versions.insert(t.await.unwrap());
    }
    assert_eq!(versions, (1..=16).collect::<HashSet<u64>>());
}

#[tokio::test]
async fn failed_conditional_write_releases_lock() {
    let service = common::start_service().await;
    let client = common::client();
    let url = format!("{}/v1/objects/{}", service.addr, unique_path());

    let resp = client.put(&url).body("one").send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let resp = client
        .put(&url)
        .header("X-If-Version", "7")
        .body("nope")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);

    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client.put(&url).body("two").send(),
    )
    .await
    .expect("lock was released after the conflict")
    .unwrap();
    assert_eq!(resp.status(), 200);
    let json: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(json["version"].as_u64(), Some(2));
}
