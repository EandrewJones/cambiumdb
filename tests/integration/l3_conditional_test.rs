//! L3 conditional primitives: `put_conditional` (If-None-Match / If-Match) and `head`.

use crate::common;
use bytes::Bytes;
use cambiumdb_server::store::l3::{L3Error, L3Store, PutCondition};
use cambiumdb_server::store::types::ObjectMeta;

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

async fn put_if(
    l3: &L3Store,
    path: &str,
    body: &'static [u8],
    cond: PutCondition,
) -> Result<String, L3Error> {
    l3.put_conditional(
        path,
        &Bytes::from_static(body),
        &meta(path, 1),
        cond,
        "test",
    )
    .await
}

/// Identical bodies must not fence identically: a rewrite of the same content
/// gets a new ETag, so the old one goes stale.
#[tokio::test]
async fn same_content_rewrite_changes_etag() {
    let l3 = store().await;
    let path = unique_path();

    let e1 = put_if(&l3, &path, b"X", PutCondition::IfAbsent)
        .await
        .unwrap();
    let e2 = put_if(&l3, &path, b"X", PutCondition::IfMatch(e1.clone()))
        .await
        .unwrap();
    assert_ne!(e1, e2, "a same-content rewrite must change the ETag");

    let third = put_if(&l3, &path, b"X", PutCondition::IfMatch(e1)).await;
    assert!(
        matches!(third, Err(L3Error::PreconditionFailed)),
        "stale ETag must be rejected, got {third:?}"
    );
}

/// Content ABA (X -> Y -> X): the ETag from the first X must not match the second X.
#[tokio::test]
async fn content_aba_rejects_stale_etag() {
    let l3 = store().await;
    let path = unique_path();

    let e1 = put_if(&l3, &path, b"X", PutCondition::IfAbsent)
        .await
        .unwrap();
    let e2 = put_if(&l3, &path, b"Y", PutCondition::IfMatch(e1.clone()))
        .await
        .unwrap();
    put_if(&l3, &path, b"X", PutCondition::IfMatch(e2))
        .await
        .unwrap();

    let stale = put_if(&l3, &path, b"Z", PutCondition::IfMatch(e1)).await;
    assert!(
        matches!(stale, Err(L3Error::PreconditionFailed)),
        "ETag from before the ABA must be rejected, got {stale:?}"
    );
}

/// Framing is invisible to callers: content and sizes are the caller's bytes.
#[tokio::test]
async fn framed_object_round_trips() {
    let l3 = store().await;
    let path = unique_path();
    let body: &'static [u8] = b"hello world";
    assert_eq!(body.len(), 11);
    put_if(&l3, &path, body, PutCondition::IfAbsent)
        .await
        .unwrap();

    let obj = l3.get(&path).await.unwrap().expect("object exists");
    assert_eq!(obj.content, Bytes::from_static(body));
    assert_eq!(obj.meta.size, 11);

    let head = l3.head(&path).await.unwrap().expect("object exists");
    assert_eq!(head.meta.size, 11);

    let exists = l3.exists(&path).await.unwrap().expect("object exists");
    assert_eq!(exists.size, 11);

    let listed = l3.list(&path).await.unwrap();
    let entry = listed
        .iter()
        .find(|m| m.path == path)
        .expect("listed entry for key");
    assert_eq!(entry.size, 11);
}

/// An object without the `cambiumdb-format` marker is unframed and returned as-is,
/// even when its body happens to start with the frame magic.
#[tokio::test]
async fn unframed_object_with_magic_prefix_is_read_as_is() {
    let l3 = store().await;
    let path = unique_path();
    let body: &'static [u8] = b"CDB\x01legacy-body-bytes";
    common::shared_s3_client()
        .await
        .put_object()
        .bucket(common::TEST_BUCKET)
        .key(&path)
        .body(aws_sdk_s3::primitives::ByteStream::from_static(body))
        .send()
        .await
        .unwrap();

    let obj = l3.get(&path).await.unwrap().expect("object exists");
    assert_eq!(obj.content, Bytes::from_static(body));
    assert_eq!(obj.meta.size, body.len() as u64);
}

/// A body marked `cambiumdb-format: 1` that is not a valid frame is an error, never
/// silently truncated content.
#[tokio::test]
async fn malformed_frame_is_an_error() {
    let l3 = store().await;
    let path = unique_path();
    common::shared_s3_client()
        .await
        .put_object()
        .bucket(common::TEST_BUCKET)
        .key(&path)
        .body(aws_sdk_s3::primitives::ByteStream::from_static(b"short"))
        .metadata("cambiumdb-format", "1")
        .send()
        .await
        .unwrap();

    let result = l3.get(&path).await;
    assert!(
        matches!(result, Err(L3Error::CorruptFrame { .. })),
        "got {result:?}"
    );
}

/// A `cambiumdb-format` value this build does not know is an error on every read
/// path: guessing (as-is or as a v1 frame) could serve or size the wrong bytes.
#[tokio::test]
async fn unknown_format_is_an_error() {
    let l3 = store().await;
    let path = unique_path();
    common::shared_s3_client()
        .await
        .put_object()
        .bucket(common::TEST_BUCKET)
        .key(&path)
        .body(aws_sdk_s3::primitives::ByteStream::from_static(
            b"012345678901234567890123456789",
        ))
        .metadata("cambiumdb-format", "2")
        .send()
        .await
        .unwrap();

    let got = l3.get(&path).await;
    assert!(
        matches!(got, Err(L3Error::CorruptFrame { .. })),
        "get: {got:?}"
    );
    let head = l3.head(&path).await;
    assert!(
        matches!(head, Err(L3Error::CorruptFrame { .. })),
        "head: {head:?}"
    );
    let exists = l3.exists(&path).await;
    assert!(
        matches!(exists, Err(L3Error::CorruptFrame { .. })),
        "exists: {exists:?}"
    );
}
