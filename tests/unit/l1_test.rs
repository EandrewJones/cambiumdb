use bytes::Bytes;
use cambiumdb_server::store::l1::L1Cache;
use cambiumdb_server::store::types::{CacheEntry, CacheWrite, ObjectMeta};

fn make_entry(path: &str, content: &[u8], version: u64) -> CacheEntry {
    CacheEntry::new(
        ObjectMeta {
            path: path.to_string(),
            content_type: "text/plain".to_string(),
            version,
            updated_at: 1700000000000,
            size: content.len() as u64,
        },
        Bytes::copy_from_slice(content),
    )
}

#[tokio::test]
async fn insert_and_get() {
    let cache = L1Cache::new(10, 60);
    let entry = make_entry("test.txt", b"hello", 1);

    cache.insert("test.txt", entry.clone(), 60).await;
    let result = cache.get("test.txt").await;

    assert!(result.is_some());
    let got = result.unwrap();
    assert_eq!(got.content.as_ref(), b"hello");
    assert_eq!(got.meta.version, 1);
}

#[tokio::test]
async fn get_miss_returns_none() {
    let cache = L1Cache::new(10, 60);
    let result = cache.get("nonexistent").await;
    assert!(result.is_none());
}

#[tokio::test]
async fn invalidate_removes_entry() {
    let cache = L1Cache::new(10, 60);
    let entry = make_entry("test.txt", b"hello", 1);

    cache.insert("test.txt", entry, 60).await;
    cache.invalidate("test.txt").await;

    let result = cache.get("test.txt").await;
    assert!(result.is_none());
}

#[tokio::test]
async fn ttl_expiry() {
    // Create cache with 1-second TTL
    let cache = L1Cache::new(10, 1);
    let entry = make_entry("test.txt", b"hello", 1);

    cache.insert("test.txt", entry, 1).await;

    // Should exist immediately
    assert!(cache.get("test.txt").await.is_some());

    // Wait for TTL to expire
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // Should be gone
    assert!(cache.get("test.txt").await.is_none());
}

#[tokio::test]
async fn overwrites_existing_entry() {
    let cache = L1Cache::new(10, 60);

    cache
        .insert("test.txt", make_entry("test.txt", b"v1", 1), 60)
        .await;
    cache
        .insert("test.txt", make_entry("test.txt", b"v2", 2), 60)
        .await;

    let result = cache.get("test.txt").await.unwrap();
    assert_eq!(result.content.as_ref(), b"v2");
    assert_eq!(result.meta.version, 2);
}

#[tokio::test]
async fn l1_insert_ignores_older_version() {
    let cache = L1Cache::new(10, 60);

    assert_eq!(
        cache
            .insert("test.txt", make_entry("test.txt", b"v2", 2), 60)
            .await,
        CacheWrite::Stored
    );
    assert_eq!(
        cache
            .insert("test.txt", make_entry("test.txt", b"v2", 2), 60)
            .await,
        CacheWrite::SameVersion
    );
    let stored = cache
        .insert("test.txt", make_entry("test.txt", b"v1", 1), 60)
        .await;

    assert_eq!(
        stored,
        CacheWrite::NewerCached { cached: 2 },
        "an older version must not replace a newer one"
    );
    let result = cache.get("test.txt").await.unwrap();
    assert_eq!(result.content.as_ref(), b"v2");
    assert_eq!(result.meta.version, 2);
}

#[tokio::test]
async fn l1_insert_after_invalidate_accepts_version_1() {
    let cache = L1Cache::new(10, 60);

    cache
        .insert("test.txt", make_entry("test.txt", b"v3", 3), 60)
        .await;
    cache.invalidate("test.txt").await;
    let stored = cache
        .insert("test.txt", make_entry("test.txt", b"fresh", 1), 60)
        .await;

    assert_eq!(
        stored,
        CacheWrite::Stored,
        "a delete resets the path; v1 must be accepted"
    );
    let result = cache.get("test.txt").await.unwrap();
    assert_eq!(result.content.as_ref(), b"fresh");
    assert_eq!(result.meta.version, 1);
}

#[tokio::test]
async fn invalidate_if_version_removes_only_matching_version() {
    let cache = L1Cache::new(10, 60);
    cache.insert("p", make_entry("p", b"v5", 5), 60).await;

    assert!(!cache.invalidate_if_version("p", 4).await);
    assert_eq!(cache.get("p").await.unwrap().meta.version, 5);

    assert!(cache.invalidate_if_version("p", 5).await);
    assert!(cache.get("p").await.is_none());
    assert!(
        !cache.invalidate_if_version("p", 5).await,
        "absent: nothing removed"
    );
}
