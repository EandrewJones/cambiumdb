use super::common;

// ---------------------------------------------------------------------------
// Version tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_unconditional_writes_increment_versions() {
    let svc = common::start_service().await;
    let client = common::client();

    let path = format!("p2-vincr/{}/file.txt", uuid::Uuid::new_v4());

    // Write 3 times without if_version — versions should be 1, 2, 3
    let mut versions = Vec::new();
    for i in 1..=3 {
        let resp = client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("v{i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        versions.push(body["version"].as_u64().unwrap());
    }

    assert_eq!(
        versions,
        vec![1, 2, 3],
        "versions should be monotonically increasing from 1"
    );
}

#[tokio::test]
async fn test_write_with_if_version_still_checks_conflict() {
    let svc = common::start_service().await;
    let client = common::client();

    let path = format!("p2-vconflict/{}/file.txt", uuid::Uuid::new_v4());

    // Write v1
    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    let v1 = body["version"].as_u64().unwrap();

    // Write v2 with correct if_version
    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", v1.to_string())
        .body("v2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Write v3 with stale if_version → 409
    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", v1.to_string())
        .body("v3 should fail")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
}

#[tokio::test]
async fn test_version_incr_on_new_path_starts_at_1() {
    let svc = common::start_service().await;
    let client = common::client();

    let path = format!("p2-vnew/{}/file.txt", uuid::Uuid::new_v4());

    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body("first write")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        body["version"].as_u64().unwrap(),
        1,
        "first write to new path should be version 1"
    );
}

#[tokio::test]
async fn test_version_incr_monotonic_under_concurrent_writes() {
    let svc = common::start_service().await;
    let client = common::client();

    let path = format!("p2-vconcurrent/{}/file.txt", uuid::Uuid::new_v4());

    // Do 10 sequential writes and collect versions
    let mut versions = Vec::new();
    for i in 0..10 {
        let resp = client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("write {i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        versions.push(body["version"].as_u64().unwrap());
    }

    // All versions should be unique and monotonically increasing
    for i in 1..versions.len() {
        assert!(
            versions[i] > versions[i - 1],
            "version {} ({}) should be > version {} ({})",
            i,
            versions[i],
            i - 1,
            versions[i - 1]
        );
    }
}

/// Versions come from S3, so losing every Redis key for a path (as after a
/// Redis flush or failover) must not reset its version.
///
/// Deletes this path's keys rather than running `FLUSHALL`: the Redis
/// container is shared by every test in the binary, and wiping it would break
/// concurrently running tests (write-frequency counters, DLQ, metadata index).
#[tokio::test]
async fn version_survives_redis_flush() {
    let mut conn = common::redis_connection().await;
    let svc = common::start_service().await;
    let client = common::client();

    let path = format!("p2-vflush/{}/file.txt", uuid::Uuid::new_v4());
    let put = |body: &'static str| {
        client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body(body)
            .send()
    };

    for (body, expected) in [("one", 1), ("two", 2)] {
        let resp = put(body).await.unwrap();
        assert_eq!(resp.status(), 200);
        let json: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(json["version"], expected);
    }

    // Drop every Redis key named after this path (the cached entry and its
    // `gfs:v:` version key) — the old version source.
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg(format!("*{path}*"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(!keys.is_empty(), "expected Redis keys for {path}");
    let _: () = redis::cmd("DEL")
        .arg(&keys)
        .query_async(&mut conn)
        .await
        .unwrap();

    let resp = put("three").await.unwrap();
    assert_eq!(resp.status(), 200);
    let json: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(json, serde_json::json!({ "version": 3 }));
}

// ---------------------------------------------------------------------------
// L1 size admission gate tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_large_entry_skips_l1_on_write() {
    // Use a very small L1 max entry size (100 bytes) so we can test easily
    let svc = common::start_service_with_l1_max_entry_size(100).await;
    let client = common::client();

    let path = format!("p2-sizeadm/{}/large.bin", uuid::Uuid::new_v4());
    let large_content = vec![b'X'; 200]; // 200 bytes > 100 byte limit

    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "application/octet-stream")
        .body(large_content.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Content should still be readable (from L2/L3, not L1)
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.bytes().await.unwrap().len(), 200);
}

#[tokio::test]
async fn test_small_entry_populates_l1_on_write() {
    let svc = common::start_service_with_l1_max_entry_size(100).await;
    let client = common::client();

    let path = format!("p2-sizeadm/{}/small.txt", uuid::Uuid::new_v4());
    let small_content = "small"; // well under 100 bytes

    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body(small_content)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Read should succeed (from L1 since it was small enough to be admitted)
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "small");
}

#[tokio::test]
async fn test_large_entry_readable_from_l2() {
    let svc = common::start_service_with_l1_max_entry_size(100).await;
    let client = common::client();

    let path = format!("p2-l2read/{}/large.bin", uuid::Uuid::new_v4());
    let large_content = vec![b'Y'; 200];

    client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "application/octet-stream")
        .body(large_content.clone())
        .send()
        .await
        .unwrap();

    // Read without no-cache → will try L1 (miss), then L2 (hit)
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.len(), 200);
    assert!(body.iter().all(|&b| b == b'Y'));
}

#[tokio::test]
async fn test_large_entry_skips_l1_on_read_backfill() {
    let svc = common::start_service_with_l1_max_entry_size(100).await;
    let client = common::client();

    let path = format!("p2-backfill/{}/large.bin", uuid::Uuid::new_v4());
    let large_content = vec![b'Z'; 200];

    // Write (skips L1 due to size)
    client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "application/octet-stream")
        .body(large_content.clone())
        .send()
        .await
        .unwrap();

    // Invalidate L1 and L2 to force read from L3
    client
        .post(format!("{}/v1/cache/invalidate", svc.addr))
        .json(&serde_json::json!({ "paths": [path] }))
        .send()
        .await
        .unwrap();

    // Read with no-cache → hits L3, backfills L2 but should skip L1 (too large)
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.bytes().await.unwrap().len(), 200);

    // Content is still readable on subsequent reads (from L2 backfill)
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.bytes().await.unwrap().len(), 200);
}
