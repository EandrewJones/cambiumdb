//! Caches only move forward: no cache tier replaces an entry with an older version.

use crate::common;
use bytes::Bytes;
use grovefs::store::metadata_index::MetadataIndex;
use grovefs::store::types::{CacheEntry, ObjectMeta};

const TTL: u64 = 300;

fn unique_path() -> String {
    format!("monotonic-{}/file.txt", uuid::Uuid::new_v4())
}

fn meta(path: &str, version: u64, size: u64) -> ObjectMeta {
    ObjectMeta {
        path: path.to_string(),
        content_type: "text/plain".to_string(),
        version,
        updated_at: 1_700_000_000_000 + version as i64,
        size,
    }
}

fn entry(path: &str, content: &str, version: u64) -> CacheEntry {
    CacheEntry::new(
        meta(path, version, content.len() as u64),
        Bytes::from(content.to_string()),
    )
}

#[tokio::test]
async fn l2_set_ignores_older_version() {
    let l2 = common::l2_cache().await;
    let path = unique_path();

    assert!(l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap());
    let stored = l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap();

    assert!(!stored, "an older version must not replace a newer one");
    let got = l2.get(&path).await.unwrap().expect("entry cached");
    assert_eq!(got.meta.version, 2);
    assert_eq!(got.content.as_ref(), b"v2");
}

#[tokio::test]
async fn l2_set_accepts_newer_version() {
    let l2 = common::l2_cache().await;
    let path = unique_path();

    assert!(l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap());
    assert!(l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap());

    let got = l2.get(&path).await.unwrap().expect("entry cached");
    assert_eq!(got.meta.version, 2);
    assert_eq!(got.content.as_ref(), b"v2");
}

#[tokio::test]
async fn l2_set_after_delete_accepts_version_1() {
    let l2 = common::l2_cache().await;
    let path = unique_path();

    l2.set(&path, &entry(&path, "v3", 3), TTL).await.unwrap();
    l2.delete(&path).await.unwrap();
    let stored = l2.set(&path, &entry(&path, "fresh", 1), TTL).await.unwrap();

    assert!(stored, "a delete resets the path; v1 must be accepted");
    let got = l2.get(&path).await.unwrap().expect("entry cached");
    assert_eq!(got.meta.version, 1);
    assert_eq!(got.content.as_ref(), b"fresh");
}

#[tokio::test]
async fn index_set_ignores_older_version() {
    let index = MetadataIndex::new(common::redis_connection().await);
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";

    assert!(index
        .index_set(&path, &meta(&path, 2, 2), TTL)
        .await
        .unwrap());
    let stored = index
        .index_set(&path, &meta(&path, 1, 2), TTL)
        .await
        .unwrap();

    assert!(!stored, "an older version must not replace a newer one");
    let listed = index.index_list(&prefix).await.unwrap().expect("indexed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].version, 2);
}

#[tokio::test]
async fn index_set_after_delete_accepts_version_1() {
    let index = MetadataIndex::new(common::redis_connection().await);
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";

    index
        .index_set(&path, &meta(&path, 3, 2), TTL)
        .await
        .unwrap();
    index.index_delete(&path).await.unwrap();
    let stored = index
        .index_set(&path, &meta(&path, 1, 2), TTL)
        .await
        .unwrap();

    assert!(stored, "a delete resets the path; v1 must be accepted");
    let listed = index.index_list(&prefix).await.unwrap().expect("indexed");
    assert_eq!(listed[0].version, 1);
}

/// A reader that fetched v1 from S3 before v2 committed backfills L2 after the
/// writer has cached v2. A second instance (empty L1) must still serve v2.
#[tokio::test]
async fn stale_read_backfill_does_not_regress_l2() {
    let writer = common::start_service().await;
    let reader = common::start_service().await;
    let client = common::client();
    let path = unique_path();

    for (body, version) in [("v1", 1), ("v2", 2)] {
        let resp = client
            .put(format!("{}/v1/objects/{path}", writer.addr))
            .header("content-type", "application/octet-stream")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let json: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(json["version"], version);
    }

    // The slow reader's backfill, exactly as `Store::read` performs it.
    let l2 = common::l2_cache().await;
    let stale = CacheEntry::new(
        ObjectMeta {
            content_type: "application/octet-stream".to_string(),
            ..meta(&path, 1, 2)
        },
        Bytes::from_static(b"v1"),
    );
    l2.set(&path, &stale, TTL).await.unwrap();

    let resp = client
        .get(format!("{}/v1/objects/{path}", reader.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-version"].to_str().unwrap(), "2");
    assert_eq!(resp.text().await.unwrap(), "v2");
}

/// Redis may evict the content key while its small version key survives
/// (e.g. `allkeys-lru`). A backfill at the same version must repair the hole.
#[tokio::test]
async fn l2_set_recaches_when_content_key_evicted() {
    let l2 = common::l2_cache().await;
    let path = unique_path();

    assert!(l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap());
    let mut conn = common::redis_connection().await;
    let _: () = redis::cmd("DEL")
        .arg(format!("gfs:{path}"))
        .query_async(&mut conn)
        .await
        .unwrap();

    let stored = l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap();

    assert!(stored, "a missing content key must not block re-caching");
    let got = l2.get(&path).await.unwrap().expect("entry cached");
    assert_eq!(got.meta.version, 2);
    assert_eq!(got.content.as_ref(), b"v2");
}

/// With the content key evicted, the surviving version key still records the
/// newest version; an older backfill must not land (or rewind that key).
#[tokio::test]
async fn l2_set_rejects_older_when_content_key_evicted() {
    let l2 = common::l2_cache().await;
    let path = unique_path();

    assert!(l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap());
    let mut conn = common::redis_connection().await;
    let _: () = redis::cmd("DEL")
        .arg(format!("gfs:{path}"))
        .query_async(&mut conn)
        .await
        .unwrap();

    let stored = l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap();

    assert!(!stored, "an older version must not fill an evicted entry");
    assert!(l2.get(&path).await.unwrap().is_none());
}
