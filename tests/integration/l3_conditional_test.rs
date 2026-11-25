//! L3 conditional primitives: `put_conditional` (If-None-Match / If-Match) and `head`.

use crate::common;
use bytes::Bytes;
use grovefs::store::l3::{L3Error, L3Store, PutCondition};
use grovefs::store::types::ObjectMeta;

async fn store() -> L3Store {
    L3Store::with_client(
        common::shared_s3_client().await,
        common::TEST_BUCKET.to_string(),
    )
}

fn unique_path() -> String {
    format!("l3cond/{}", uuid::Uuid::new_v4())
}

fn meta(path: &str, version: u64) -> ObjectMeta {
    ObjectMeta {
        path: path.to_string(),
        content_type: "text/plain".to_string(),
        version,
        updated_at: 1_700_000_000,
        size: 0,
    }
}

#[tokio::test]
async fn put_conditional_if_absent_creates_once() {
    let l3 = store().await;
    let path = unique_path();
    let body = Bytes::from_static(b"one");

    let etag = l3
        .put_conditional(
            &path,
            &body,
            &meta(&path, 1),
            PutCondition::IfAbsent,
            "test",
        )
        .await
        .expect("first create succeeds");
    assert!(!etag.is_empty());

    let second = l3
        .put_conditional(
            &path,
            &body,
            &meta(&path, 1),
            PutCondition::IfAbsent,
            "test",
        )
        .await;
    assert!(matches!(second, Err(L3Error::PreconditionFailed)));
}

#[tokio::test]
async fn put_conditional_if_match_rejects_stale_etag() {
    let l3 = store().await;
    let path = unique_path();
    let body = Bytes::from_static(b"one");
    l3.put_conditional(
        &path,
        &body,
        &meta(&path, 1),
        PutCondition::IfAbsent,
        "test",
    )
    .await
    .unwrap();

    let result = l3
        .put_conditional(
            &path,
            &Bytes::from_static(b"two"),
            &meta(&path, 2),
            PutCondition::IfMatch("\"deadbeefdeadbeefdeadbeefdeadbeef\"".to_string()),
            "test",
        )
        .await;
    assert!(matches!(result, Err(L3Error::PreconditionFailed)));
}

#[tokio::test]
async fn put_conditional_if_match_accepts_current_etag() {
    let l3 = store().await;
    let path = unique_path();
    l3.put_conditional(
        &path,
        &Bytes::from_static(b"one"),
        &meta(&path, 1),
        PutCondition::IfAbsent,
        "test",
    )
    .await
    .unwrap();

    let e1 = l3.head(&path).await.unwrap().expect("exists").etag;
    let e2 = l3
        .put_conditional(
            &path,
            &Bytes::from_static(b"two!"),
            &meta(&path, 2),
            PutCondition::IfMatch(e1.clone()),
            "test",
        )
        .await
        .expect("current etag accepted");
    assert_ne!(e1, e2);

    let head = l3.head(&path).await.unwrap().expect("exists");
    assert_eq!(head.meta.version, 2);
    assert_eq!(head.meta.size, 4);
    assert_eq!(head.etag, e2);
}

#[tokio::test]
async fn head_missing_returns_none() {
    let l3 = store().await;
    assert!(l3.head(&unique_path()).await.unwrap().is_none());
}

#[tokio::test]
async fn head_exposes_commit_id() {
    let l3 = store().await;
    let path = unique_path();
    l3.put_conditional(
        &path,
        &Bytes::from_static(b"one"),
        &meta(&path, 1),
        PutCondition::IfAbsent,
        "commit-abc",
    )
    .await
    .unwrap();

    let head = l3.head(&path).await.unwrap().expect("exists");
    assert_eq!(head.commit_id.as_deref(), Some("commit-abc"));
}
