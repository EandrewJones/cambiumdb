//! Startup probe: the store refuses to run on S3 backends that do not enforce
//! conditional writes, since the commit protocol would silently lose updates.

use crate::common;
use grovefs::store::backend_check::{probe_conditional_writes, verify_conditional_writes};
use grovefs::store::l3::L3Store;
use grovefs::store::{Store, StoreError};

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
        .prefix(".grovefs/probe/")
        .send()
        .await
        .unwrap();
    assert!(
        leftovers.contents().is_empty(),
        "probe objects left behind: {:?}",
        leftovers.contents()
    );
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
