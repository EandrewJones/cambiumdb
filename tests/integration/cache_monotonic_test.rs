//! Caches only move forward: no cache tier replaces an entry with an older version.

use crate::common;
use bytes::Bytes;
use cambiumdb_server::store::metadata_index::MetadataIndex;
use cambiumdb_server::store::types::{CacheEntry, CacheWrite, ObjectMeta};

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

    assert_eq!(
        l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap(),
        CacheWrite::Stored
    );
    let stored = l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap();

    assert_eq!(
        stored,
        CacheWrite::NewerCached { cached: 2 },
        "an older version must not replace a newer one"
    );
    let got = l2.get(&path).await.unwrap().expect("entry cached");
    assert_eq!(got.meta.version, 2);
    assert_eq!(got.content.as_ref(), b"v2");
}

#[tokio::test]
async fn l2_set_accepts_newer_version() {
    let l2 = common::l2_cache().await;
    let path = unique_path();

    assert_eq!(
        l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap(),
        CacheWrite::Stored
    );
    assert_eq!(
        l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap(),
        CacheWrite::Stored
    );
    assert_eq!(
        l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap(),
        CacheWrite::SameVersion
    );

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

    assert_eq!(
        stored,
        CacheWrite::Stored,
        "a delete resets the path; v1 must be accepted"
    );
    let got = l2.get(&path).await.unwrap().expect("entry cached");
    assert_eq!(got.meta.version, 1);
    assert_eq!(got.content.as_ref(), b"fresh");
}

#[tokio::test]
async fn index_set_ignores_older_version() {
    let index = MetadataIndex::new(common::redis_connection().await);
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";

    assert_eq!(
        index
            .index_set(&path, &meta(&path, 2, 2), TTL)
            .await
            .unwrap(),
        CacheWrite::Stored
    );
    assert_eq!(
        index
            .index_set(&path, &meta(&path, 2, 2), TTL)
            .await
            .unwrap(),
        CacheWrite::SameVersion
    );
    let stored = index
        .index_set(&path, &meta(&path, 1, 2), TTL)
        .await
        .unwrap();

    assert_eq!(
        stored,
        CacheWrite::NewerCached { cached: 2 },
        "an older version must not replace a newer one"
    );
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

    assert_eq!(
        stored,
        CacheWrite::Stored,
        "a delete resets the path; v1 must be accepted"
    );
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

    l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap();
    let mut conn = common::redis_connection().await;
    let _: () = redis::cmd("DEL")
        .arg(format!("gfs:{path}"))
        .query_async(&mut conn)
        .await
        .unwrap();

    let stored = l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap();

    assert_eq!(
        stored,
        CacheWrite::Stored,
        "a missing content key must not block re-caching"
    );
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

    l2.set(&path, &entry(&path, "v2", 2), TTL).await.unwrap();
    let mut conn = common::redis_connection().await;
    let _: () = redis::cmd("DEL")
        .arg(format!("gfs:{path}"))
        .query_async(&mut conn)
        .await
        .unwrap();

    let stored = l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap();

    assert_eq!(
        stored,
        CacheWrite::NewerCached { cached: 2 },
        "an older version must not fill an evicted entry"
    );
    assert!(l2.get(&path).await.unwrap().is_none());
}

/// The index refuses an older version only while the path is still listed in
/// its prefix set: once that set has expired, `warm` must be able to repair it.
#[tokio::test]
async fn index_set_repairs_expired_prefix_set() {
    let index = MetadataIndex::new(common::redis_connection().await);
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";

    index
        .index_set(&path, &meta(&path, 3, 2), TTL)
        .await
        .unwrap();
    let mut conn = common::redis_connection().await;
    let _: () = redis::cmd("DEL")
        .arg(format!("gfs:idx:{prefix}"))
        .query_async(&mut conn)
        .await
        .unwrap();

    let stored = index
        .index_set(&path, &meta(&path, 2, 2), TTL)
        .await
        .unwrap();

    assert_eq!(stored, CacheWrite::Stored);
    let listed = index.index_list(&prefix).await.unwrap().expect("indexed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].version, 2);
}

/// A path deleted while the caches could not be cleared (L2 breaker open, or a
/// reader backfilling after the delete) keeps a stale, higher version cached,
/// while S3 restarts at version 1. The next acknowledged write must evict it,
/// or reads keep serving the deleted content and compare-and-set clients
/// livelock on a version S3 no longer has.
#[tokio::test]
async fn write_evicts_cached_newer_version() {
    let writer = common::start_service().await;
    let reader = common::start_service().await;
    let client = common::client();
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";

    for version in 1..=3 {
        let resp = client
            .put(format!("{}/v1/objects/{path}", writer.addr))
            .header("content-type", "application/octet-stream")
            .body(format!("v{version}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // Leftovers of a deleted v5, as the stale caches would hold them.
    let stale_meta = ObjectMeta {
        content_type: "application/octet-stream".to_string(),
        ..meta(&path, 5, 7)
    };
    let stale = CacheEntry::new(stale_meta.clone(), Bytes::from_static(b"deleted"));
    let l2 = common::l2_cache().await;
    l2.delete(&path).await.unwrap();
    assert_eq!(
        l2.set(&path, &stale, TTL).await.unwrap(),
        CacheWrite::Stored
    );
    let index = MetadataIndex::new(common::redis_connection().await);
    index.index_delete(&path).await.unwrap();
    assert_eq!(
        index.index_set(&path, &stale_meta, TTL).await.unwrap(),
        CacheWrite::Stored
    );

    let resp = client
        .put(format!("{}/v1/objects/{path}", writer.addr))
        .header("content-type", "application/octet-stream")
        .body("v4")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let json: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(json["version"], 4);

    // The reader has an empty L1, so this read goes through L2.
    let resp = client
        .get(format!("{}/v1/objects/{path}", reader.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-version"].to_str().unwrap(), "4");
    assert_eq!(resp.text().await.unwrap(), "v4");

    let resp = client
        .get(format!("{}/v1/objects?prefix={prefix}", reader.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    let versions: Vec<u64> = body["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["version"].as_u64().unwrap())
        .collect();
    assert!(
        !versions.contains(&5),
        "the index still lists the deleted v5: {versions:?}"
    );
    let listed = body["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["path"] == path.as_str())
        .unwrap_or_else(|| panic!("the committed object is missing from the listing"));
    assert_eq!(listed["version"], 4);

    let cached = l2.get(&path).await.unwrap().expect("L2 holds the write");
    assert_eq!(cached.meta.version, 4);
}

async fn direct_store() -> cambiumdb_server::store::Store {
    cambiumdb_server::store::Store::new_with_s3_client(
        common::base_config().await,
        common::shared_s3_client().await,
    )
    .await
    .unwrap()
}

/// Out-of-order post-commit updates: writer A commits v1, writer B commits v2
/// and caches it, then A's late cache update for v1 arrives. The newer entry is
/// legitimate (S3 holds v2), so the tiers must keep it, not evict and re-cache v1.
#[tokio::test]
async fn write_does_not_clobber_legitimately_newer_cache() {
    let store = direct_store().await;
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";
    let opts = cambiumdb_server::store::types::WriteOpts::default();

    assert_eq!(
        store
            .write(&path, Bytes::from_static(b"v1"), &opts)
            .await
            .unwrap(),
        1
    );
    let v1_meta = store.exists(&path).await.unwrap().expect("v1 exists");
    assert_eq!(v1_meta.version, 1);
    assert_eq!(
        store
            .write(&path, Bytes::from_static(b"v2"), &opts)
            .await
            .unwrap(),
        2
    );

    // A's late post-commit update for v1, exactly as `Store::write` runs it.
    store
        .cache_committed(&path, &v1_meta, Bytes::from_static(b"v1"), &opts)
        .await;

    let l2 = common::l2_cache().await;
    let cached = l2.get(&path).await.unwrap().expect("L2 holds an entry");
    assert_eq!(cached.meta.version, 2, "L2 regressed to the late v1");
    assert_eq!(cached.content.as_ref(), b"v2");

    let index = MetadataIndex::new(common::redis_connection().await);
    let listed = index.index_list(&prefix).await.unwrap().expect("indexed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].version, 2, "the index regressed to the late v1");

    // L1 is checked first, so this read shows what L1 holds (or L2 if empty).
    let got = store
        .read(&path, &cambiumdb_server::store::types::ReadOpts::default())
        .await
        .unwrap();
    assert_eq!(got.meta.version, 2, "L1 regressed to the late v1");
    assert_eq!(got.content.as_ref(), b"v2");
}

#[tokio::test]
async fn l2_delete_if_version_deletes_only_matching_version() {
    let l2 = common::l2_cache().await;
    let path = unique_path();
    l2.set(&path, &entry(&path, "v5", 5), TTL).await.unwrap();

    assert!(!l2.delete_if_version(&path, 4).await.unwrap());
    let kept = l2
        .get(&path)
        .await
        .unwrap()
        .expect("different version kept");
    assert_eq!(kept.meta.version, 5);

    assert!(l2.delete_if_version(&path, 5).await.unwrap());
    assert!(l2.get(&path).await.unwrap().is_none());
    // The version key went too: any version may be stored again.
    assert_eq!(
        l2.set(&path, &entry(&path, "v1", 1), TTL).await.unwrap(),
        CacheWrite::Stored
    );
}

#[tokio::test]
async fn index_delete_if_version_deletes_only_matching_version() {
    let index = MetadataIndex::new(common::redis_connection().await);
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";
    index
        .index_set(&path, &meta(&path, 5, 2), TTL)
        .await
        .unwrap();

    assert!(!index.index_delete_if_version(&path, 4).await.unwrap());
    let listed = index.index_list(&prefix).await.unwrap().expect("kept");
    assert_eq!(listed[0].version, 5);

    assert!(index.index_delete_if_version(&path, 5).await.unwrap());
    assert!(index.index_list(&prefix).await.unwrap().is_none());
    assert_eq!(
        index
            .index_set(&path, &meta(&path, 1, 2), TTL)
            .await
            .unwrap(),
        CacheWrite::Stored
    );
}

#[tokio::test]
async fn refusals_report_the_cached_version() {
    let l2 = common::l2_cache().await;
    let index = MetadataIndex::new(common::redis_connection().await);
    let path = unique_path();
    l2.set(&path, &entry(&path, "v7", 7), TTL).await.unwrap();
    index
        .index_set(&path, &meta(&path, 7, 2), TTL)
        .await
        .unwrap();

    assert_eq!(
        l2.set(&path, &entry(&path, "v3", 3), TTL).await.unwrap(),
        CacheWrite::NewerCached { cached: 7 }
    );
    assert_eq!(
        index
            .index_set(&path, &meta(&path, 3, 2), TTL)
            .await
            .unwrap(),
        CacheWrite::NewerCached { cached: 7 }
    );
}

/// Stale leftovers of a deleted v5 in every tier of one store, L1 included
/// (planted through the post-commit seam). S3 is at v3, so the next write
/// commits v4: each tier refuses it, the HEAD shows S3 holds v4, and each tier
/// compare-and-deletes v5 and re-caches v4.
#[tokio::test]
async fn write_recaches_over_stale_newer_entry_in_every_tier() {
    let store = direct_store().await;
    let path = unique_path();
    let prefix = path.split('/').next().unwrap().to_string() + "/";
    let opts = cambiumdb_server::store::types::WriteOpts::default();

    for version in 1..=3u64 {
        let body = Bytes::from(format!("v{version}"));
        assert_eq!(store.write(&path, body, &opts).await.unwrap(), version);
    }
    let stale_meta = ObjectMeta {
        content_type: "application/octet-stream".to_string(),
        ..meta(&path, 5, 7)
    };
    store
        .cache_committed(&path, &stale_meta, Bytes::from_static(b"deleted"), &opts)
        .await;
    let read_opts = cambiumdb_server::store::types::ReadOpts::default();
    assert_eq!(
        store.read(&path, &read_opts).await.unwrap().meta.version,
        5,
        "stale v5 planted in L1"
    );

    assert_eq!(
        store
            .write(&path, Bytes::from_static(b"v4"), &opts)
            .await
            .unwrap(),
        4
    );

    let got = store.read(&path, &read_opts).await.unwrap();
    assert_eq!(got.meta.version, 4, "L1 still serves the stale v5");
    assert_eq!(got.content.as_ref(), b"v4");
    let l2 = common::l2_cache().await;
    assert_eq!(l2.get(&path).await.unwrap().unwrap().meta.version, 4);
    let index = MetadataIndex::new(common::redis_connection().await);
    let listed = index.index_list(&prefix).await.unwrap().expect("indexed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].version, 4);
}

/// Counts S3 `HeadObject` requests for one path.
#[derive(Debug)]
struct HeadCounter {
    path: String,
    heads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl aws_sdk_s3::config::Intercept for HeadCounter {
    fn name(&self) -> &'static str {
        "HeadCounter"
    }

    fn read_before_transmit(
        &self,
        context: &aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextRef<'_>,
        _rc: &aws_sdk_s3::config::RuntimeComponents,
        _cfg: &mut aws_sdk_s3::config::ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        let request = context.request();
        if request.method() == "HEAD" && request.uri().contains(self.path.as_str()) {
            self.heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Each refusing tier asks S3 itself, after its own refusal. A HEAD shared
/// across tiers can be out of date by the time a later tier refuses: if a
/// writer B commits v6 and caches it in L2 after A's first HEAD saw v5, A would
/// reuse "S3 holds v5" and compare-and-delete the legitimate v6.
///
/// This test cannot move S3 between two tiers' refusals, so it does not replay
/// that interleaving. It checks the property that prevents it: stale v7 sits in
/// L1, L2 and the index, so all three refuse the late v5 update, and the
/// number of HEADs must be one per refusing tier (3), not one shared (1).
#[tokio::test]
async fn each_refusing_tier_issues_its_own_head() {
    let path = unique_path();
    let heads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let base = common::shared_s3_client().await;
    let counted = aws_sdk_s3::Client::from_conf(
        base.config()
            .to_builder()
            .interceptor(HeadCounter {
                path: path.clone(),
                heads: heads.clone(),
            })
            .build(),
    );
    let store =
        cambiumdb_server::store::Store::new_with_s3_client(common::base_config().await, counted)
            .await
            .unwrap();
    let opts = cambiumdb_server::store::types::WriteOpts::default();

    for version in 1..=4u64 {
        let body = Bytes::from(format!("v{version}"));
        assert_eq!(store.write(&path, body, &opts).await.unwrap(), version);
    }
    // Stale v7 in every tier (a deleted object's leftovers).
    let stale_meta = ObjectMeta {
        content_type: "application/octet-stream".to_string(),
        ..meta(&path, 7, 7)
    };
    store
        .cache_committed(&path, &stale_meta, Bytes::from_static(b"deleted"), &opts)
        .await;

    // A's late post-commit update for the version S3 holds: every tier refuses.
    let s3_meta = ObjectMeta {
        content_type: "application/octet-stream".to_string(),
        ..meta(&path, 4, 2)
    };
    heads.store(0, std::sync::atomic::Ordering::SeqCst);
    store
        .cache_committed(&path, &s3_meta, Bytes::from_static(b"v4"), &opts)
        .await;
    assert_eq!(
        heads.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "one HEAD per refusing tier (L1, L2, index)"
    );
}
