//! Startup probe: the store refuses to run on S3 backends that do not enforce
//! conditional writes, since the commit protocol would silently lose updates.

use crate::common;
use cambiumdb_server::store::backend_check::{
    check_concurrent_if_match, check_sequential, probe_conditional_writes,
    verify_conditional_writes,
};
use cambiumdb_server::store::l3::L3Store;
use cambiumdb_server::store::{Store, StoreError};

fn l3(client: aws_sdk_s3::Client) -> L3Store {
    L3Store::with_client(client, common::TEST_BUCKET.to_string())
}

fn assert_unsafe_backend(result: Result<(), StoreError>) {
    match result {
        Err(StoreError::Internal(msg)) => assert!(
            msg.contains("does not enforce conditional writes"),
            "unexpected message: {msg}"
        ),
        other => panic!("expected unsafe-backend error, got {other:?}"),
    }
}

#[tokio::test]
async fn probe_passes_on_seaweedfs() {
    // A bucket of its own: every Store constructed by other tests probes the
    // shared bucket, so a listing there could catch their in-flight probe keys.
    let client = common::shared_s3_client().await;
    let bucket = format!("probe-{}", uuid::Uuid::new_v4());
    client.create_bucket().bucket(&bucket).send().await.unwrap();

    probe_conditional_writes(&L3Store::with_client(client.clone(), bucket.clone()))
        .await
        .expect("SeaweedFS 4.55 enforces conditional writes");

    let leftovers = client
        .list_objects_v2()
        .bucket(&bucket)
        .prefix(".cambiumdb/probe/")
        .send()
        .await
        .unwrap();
    assert!(
        leftovers.contents().is_empty(),
        "probe objects left behind: {:?}",
        leftovers.contents()
    );
}

/// The sequential check runs its If-Match steps: the stale ETag is rejected and
/// the put on the real ETag lands, leaving the object at version 2.
#[tokio::test]
async fn sequential_check_updates_through_if_match() {
    let l3 = l3(common::shared_s3_client().await);
    let key = format!(".cambiumdb/probe-test/{}", uuid::Uuid::new_v4());

    check_sequential(&l3, &key)
        .await
        .expect("SeaweedFS 4.55 enforces If-None-Match and If-Match");

    let head = l3.head(&key).await.unwrap().expect("probe object exists");
    assert_eq!(head.meta.version, 2, "the If-Match update did not land");
    l3.delete(&key).await.unwrap();
}

/// SeaweedFS 3.97 lets several concurrent If-Match puts on one ETag win. The
/// race needs warm connections (see `CONCURRENT_ROUNDS` in the probe), which
/// the full probe gets from its create-only rounds; here a burst of HEADs
/// opens them, without the create-only race that would fail first.
#[ignore = "flaky: needs SeaweedFS 3.97 to lose a race or fail cleanly; on CI runners it often does neither"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn if_match_race_rejects_seaweedfs_3_97() {
    let seaweedfs = common::start_seaweedfs("3.97").await;
    let l3 = l3(seaweedfs.client().await);

    let mut last = Ok(());
    for _ in 0..3 {
        let warm: Vec<_> = (0..8)
            .map(|_| {
                let l3 = l3.clone();
                tokio::spawn(async move { l3.head("warm-up").await })
            })
            .collect();
        for task in warm {
            task.await.unwrap().unwrap();
        }
        let key = format!(".cambiumdb/probe-test/{}", uuid::Uuid::new_v4());
        last = check_concurrent_if_match(&l3, &key).await;
        if last.is_err() {
            break;
        }
    }
    assert_unsafe_backend(last);
}

#[tokio::test]
async fn probe_rejects_localstack_3_0() {
    let localstack = common::start_localstack_3_0().await;
    assert_unsafe_backend(probe_conditional_writes(&l3(localstack.client().await)).await);
}

/// Only a passed probe is cached: a failing backend is probed (and refused) every time.
#[tokio::test]
async fn failed_probe_is_not_cached() {
    let localstack = common::start_localstack_3_0().await;
    let store = l3(localstack.client().await);
    assert_unsafe_backend(verify_conditional_writes(&store).await);
    assert_unsafe_backend(verify_conditional_writes(&store).await);
}

#[ignore = "flaky: needs SeaweedFS 3.97 to lose a race or fail cleanly; on CI runners it often does neither"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_rejects_seaweedfs_3_97() {
    let seaweedfs = common::start_seaweedfs("3.97").await;
    assert_unsafe_backend(probe_conditional_writes(&l3(seaweedfs.client().await)).await);
}

#[tokio::test]
async fn store_new_fails_on_unsafe_backend() {
    let localstack = common::start_localstack_3_0().await;
    let result =
        Store::new_with_s3_client(common::base_config().await, localstack.client().await).await;
    assert!(result.is_err(), "Store must refuse an unsafe backend");
}
