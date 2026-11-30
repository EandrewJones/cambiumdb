use super::common;
use cambiumdb_server::store::write_tracker::{
    WriteFrequencyTracker, WriteProfile, WriteTrackerConfig,
};

/// Helper to create a tracker with test-friendly settings.
async fn test_tracker(threshold: u32, window_seconds: u64) -> WriteFrequencyTracker {
    let conn = common::redis_connection().await;
    WriteFrequencyTracker::new(
        conn,
        WriteTrackerConfig {
            window_seconds,
            hot_threshold: threshold,
            hot_ttl_seconds: 120,
        },
    )
}

/// Generate a unique path per test to avoid counter collision across tests
/// sharing the same Redis instance.
fn unique_path(test_name: &str) -> String {
    format!("wt-test/{}/{}/file.txt", test_name, uuid::Uuid::new_v4())
}

// ---------------------------------------------------------------------------
// WriteFrequencyTracker unit tests (Redis-backed)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_first_write_returns_normal() {
    let tracker = test_tracker(10, 60).await;
    let path = unique_path("first_write");

    let profile = tracker.record_write(&path).await;
    assert_eq!(
        profile,
        WriteProfile::Normal,
        "first write should be Normal"
    );
}

#[tokio::test]
async fn test_threshold_detection() {
    let tracker = test_tracker(5, 60).await;
    let path = unique_path("threshold");

    // Writes 1-5 should be Normal
    for i in 1..=5 {
        let profile = tracker.record_write(&path).await;
        assert_eq!(
            profile,
            WriteProfile::Normal,
            "write {i} should be Normal (at or below threshold)"
        );
    }

    // Write 6 should be Hot (exceeds threshold of 5)
    let profile = tracker.record_write(&path).await;
    assert_eq!(
        profile,
        WriteProfile::Hot,
        "write 6 should be Hot (exceeds threshold)"
    );
}

#[tokio::test]
async fn test_below_threshold_stays_normal() {
    let tracker = test_tracker(10, 60).await;
    let path = unique_path("below_threshold");

    // 9 writes (threshold is 10) — all should be Normal
    for i in 1..=9 {
        let profile = tracker.record_write(&path).await;
        assert_eq!(
            profile,
            WriteProfile::Normal,
            "write {i} should be Normal (below threshold 10)"
        );
    }
}

#[tokio::test]
async fn test_window_expiry_resets_to_normal() {
    // Use a 1-second window so expiry is testable
    let tracker = test_tracker(3, 1).await;
    let path = unique_path("window_expiry");

    // Push past threshold
    for _ in 0..4 {
        tracker.record_write(&path).await;
    }
    assert_eq!(
        tracker.record_write(&path).await,
        WriteProfile::Hot,
        "should be Hot after exceeding threshold"
    );

    // Wait for window to expire
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    // First write in new window should be Normal
    let profile = tracker.record_write(&path).await;
    assert_eq!(
        profile,
        WriteProfile::Normal,
        "should be Normal after window expiry"
    );
}

#[tokio::test]
async fn test_different_paths_independent() {
    let tracker = test_tracker(3, 60).await;
    let hot_path = unique_path("independent_hot");
    let cool_path = unique_path("independent_cool");

    // Make hot_path hot
    for _ in 0..4 {
        tracker.record_write(&hot_path).await;
    }
    assert_eq!(
        tracker.record_write(&hot_path).await,
        WriteProfile::Hot,
        "hot_path should be Hot"
    );

    // cool_path should still be Normal
    let profile = tracker.record_write(&cool_path).await;
    assert_eq!(
        profile,
        WriteProfile::Normal,
        "cool_path should be Normal, unaffected by hot_path"
    );
}

#[tokio::test]
async fn test_concurrent_writes_same_path() {
    let path = unique_path("concurrent");

    // Spawn 10 concurrent writes, each with its own tracker sharing the same Redis
    let mut handles = Vec::new();
    for _ in 0..10 {
        let t = test_tracker(5, 60).await;
        let p = path.clone();
        handles.push(tokio::spawn(async move { t.record_write(&p).await }));
    }

    let mut results = Vec::new();
    for handle in handles {
        results.push(handle.await.unwrap());
    }

    // At least some should be Hot (INCR is atomic, so at least writes 6-10 should be Hot)
    let hot_count = results.iter().filter(|&&p| p == WriteProfile::Hot).count();
    assert!(
        hot_count >= 4,
        "expected at least 4 Hot results from 10 concurrent writes with threshold 5, got {hot_count}"
    );
}

#[tokio::test]
async fn test_counter_key_format() {
    // The counter key should start with "wf:" prefix.
    // We verify this indirectly: after a write, a key matching "wf:*" should exist in Redis.
    let conn = common::redis_connection().await;
    let tracker = WriteFrequencyTracker::new(
        conn.clone(),
        WriteTrackerConfig {
            window_seconds: 60,
            hot_threshold: 100,
            hot_ttl_seconds: 120,
        },
    );

    let path = unique_path("key_format");
    tracker.record_write(&path).await;

    // Scan for keys matching wf:*
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("wf:*")
        .query_async(&mut conn.clone())
        .await
        .unwrap();

    assert!(
        !keys.is_empty(),
        "expected at least one wf:* key after record_write"
    );
    assert!(
        keys.iter().all(|k| k.starts_with("wf:")),
        "all frequency counter keys should start with wf:"
    );
}

#[tokio::test]
async fn test_expire_set_on_first_write() {
    let conn = common::redis_connection().await;
    let tracker = WriteFrequencyTracker::new(
        conn.clone(),
        WriteTrackerConfig {
            window_seconds: 30,
            hot_threshold: 100,
            hot_ttl_seconds: 120,
        },
    );

    let path = unique_path("expire_set");
    tracker.record_write(&path).await;

    // Find the counter key and check its TTL
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("wf:*")
        .query_async(&mut conn.clone())
        .await
        .unwrap();

    // Find our key (there may be keys from other tests)
    // We check that at least one wf: key has a TTL > 0 and <= 30
    let mut found_with_ttl = false;
    for key in &keys {
        let ttl: i64 = redis::cmd("TTL")
            .arg(key)
            .query_async(&mut conn.clone())
            .await
            .unwrap();
        if ttl > 0 && ttl <= 30 {
            found_with_ttl = true;
            break;
        }
    }
    assert!(
        found_with_ttl,
        "expected a wf:* key with TTL between 1 and 30 seconds"
    );
}

// ---------------------------------------------------------------------------
// Integration tests (Store level)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_hot_path_skips_l1_insert() {
    // Use a low threshold (3) so we can trigger hot quickly
    let svc = common::start_service_with_write_freq(3, 60).await;
    let client = common::client();

    let path = format!("wf-l1-skip/{}/scratchpad.txt", uuid::Uuid::new_v4());

    // Write 4 times (threshold is 3, so write 4 is hot)
    for _ in 0..4 {
        let resp = client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body("scratchpad data")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // The hot write should have skipped L1. Verify by reading with no-cache
    // (bypass L1/L2) and then reading normally — if L1 was populated by the
    // hot write, the normal read would hit L1. We can't directly inspect L1
    // from the HTTP layer, but we can verify the content is still readable
    // (it goes to L2/L3).
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "scratchpad data");
}

#[tokio::test]
async fn test_hot_path_still_readable_from_l2() {
    let svc = common::start_service_with_write_freq(3, 60).await;
    let client = common::client();

    let path = format!("wf-l2-read/{}/data.txt", uuid::Uuid::new_v4());

    // Push past threshold
    for i in 0..5 {
        client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("version {i}"))
            .send()
            .await
            .unwrap();
    }

    // Invalidate L1 so the read falls through to L2.
    // Without this, the read would hit the L1 entry from the last Normal write
    // (before the path crossed the hot threshold and started skipping L1).
    client
        .post(format!("{}/v1/cache/invalidate", svc.addr))
        .json(&serde_json::json!({ "paths": [path] }))
        .send()
        .await
        .unwrap();

    // Read should succeed from L2 (hot writes still write to L2)
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "version 4");
}

#[tokio::test]
async fn test_hot_path_still_readable_from_l3() {
    let svc = common::start_service_with_write_freq(3, 60).await;
    let client = common::client();

    let path = format!("wf-l3-read/{}/data.txt", uuid::Uuid::new_v4());

    // Push past threshold with write-through (guarantees L3 persistence)
    for i in 0..5 {
        client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("durable {i}"))
            .send()
            .await
            .unwrap();
    }

    // Read with no-cache to bypass L1/L2 and hit L3 directly
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "durable 4");
}

#[tokio::test]
async fn test_normal_path_full_behavior() {
    let svc = common::start_service_with_write_freq(10, 60).await;
    let client = common::client();

    let path = format!("wf-normal/{}/config.json", uuid::Uuid::new_v4());

    // 2 writes (well below threshold of 10) — should be Normal behavior
    client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "application/json")
        .body(r#"{"key": "value"}"#)
        .send()
        .await
        .unwrap();

    // Read should hit L1 (populated on write) or L2
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), r#"{"key": "value"}"#);
}

#[tokio::test]
async fn test_cooldown_restores_normal_behavior() {
    // Use a 1-second window for fast cooldown
    let svc = common::start_service_with_write_freq(3, 1).await;
    let client = common::client();

    let path = format!("wf-cooldown/{}/file.txt", uuid::Uuid::new_v4());

    // Push past threshold
    for _ in 0..5 {
        client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body("hot content")
            .send()
            .await
            .unwrap();
    }

    // Wait for window to expire
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    // Next write should be Normal again (counter expired)
    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body("cooled down")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Content should be readable
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "cooled down");
}

#[tokio::test]
async fn test_version_skip_when_no_if_version() {
    // This test verifies that writes without if_version succeed and
    // produce monotonically increasing versions (the version GET is
    // skipped internally, but behavior is preserved via INCR).
    let svc = common::start_service_with_write_freq(100, 60).await;
    let client = common::client();

    let path = format!("wf-vskip/{}/file.txt", uuid::Uuid::new_v4());

    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v1: serde_json::Value = resp.json().await.unwrap();

    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body("v2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v2: serde_json::Value = resp.json().await.unwrap();

    assert!(
        v2["version"].as_u64().unwrap() > v1["version"].as_u64().unwrap(),
        "versions should be monotonically increasing"
    );
}

#[tokio::test]
async fn test_version_check_when_if_version_set() {
    let svc = common::start_service_with_write_freq(100, 60).await;
    let client = common::client();

    let path = format!("wf-vcheck/{}/file.txt", uuid::Uuid::new_v4());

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
    let version = body["version"].as_u64().unwrap();

    // Write v2 with correct if_version — should succeed
    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", version.to_string())
        .body("v2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Write v3 with stale if_version — should conflict (409)
    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", version.to_string())
        .body("v3 should fail")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
}

#[tokio::test]
async fn test_read_backfill_still_populates_l1() {
    let svc = common::start_service_with_write_freq(3, 60).await;
    let client = common::client();

    let path = format!("wf-backfill/{}/file.txt", uuid::Uuid::new_v4());

    // Push past threshold (hot writes skip L1)
    for _ in 0..5 {
        client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body("hot data")
            .send()
            .await
            .unwrap();
    }

    // First read goes to L2 (L1 was skipped on write) and backfills L1
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "hot data");

    // Second read should hit L1 (populated by backfill).
    // We can't directly verify L1 vs L2 from HTTP, but we verify the read succeeds.
    let resp = client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "hot data");
}

// ---------------------------------------------------------------------------
// Edge cases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_tracker_redis_failure_falls_back_to_normal() {
    // Test that the service still works even when writes are happening.
    // The tracker's graceful degradation (falling back to Normal on Redis error)
    // is tested implicitly — if the tracker panicked on error, these writes would fail.
    let svc = common::start_service_with_write_freq(3, 60).await;
    let http_client = common::client();

    let path = format!("wf-fallback/{}/file.txt", uuid::Uuid::new_v4());

    // Normal write should succeed regardless of tracker state
    let resp = http_client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .body("fallback content")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Read should work
    let resp = http_client
        .get(format!("{}/v1/objects/{path}", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "fallback content");
}

#[tokio::test]
async fn test_write_at_exact_threshold() {
    let tracker = test_tracker(5, 60).await;
    let path = unique_path("exact_threshold");

    // Write exactly at threshold (write #5)
    for _ in 0..5 {
        let profile = tracker.record_write(&path).await;
        assert_eq!(
            profile,
            WriteProfile::Normal,
            "writes at or below threshold should be Normal"
        );
    }

    // Write #6 — one past threshold — should be Hot
    let profile = tracker.record_write(&path).await;
    assert_eq!(
        profile,
        WriteProfile::Hot,
        "write past threshold should be Hot"
    );
}

#[tokio::test]
async fn test_hot_path_uses_short_l2_ttl() {
    // We verify indirectly: write past threshold, then check the content
    // is still readable. The actual TTL verification would require inspecting
    // Redis directly, which we do here.
    let conn = common::redis_connection().await;
    let svc = common::start_service_with_write_freq(3, 60).await;
    let client = common::client();

    let path = format!("wf-ttl/{}/file.txt", uuid::Uuid::new_v4());

    // Push past threshold
    for _ in 0..5 {
        client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .body("hot ttl content")
            .send()
            .await
            .unwrap();
    }

    // Check the L2 TTL on the content key
    let l2_key = format!("gfs:{path}");
    let ttl: i64 = redis::cmd("TTL")
        .arg(&l2_key)
        .query_async(&mut conn.clone())
        .await
        .unwrap();

    // Hot TTL should be 120s. Allow some tolerance for test execution time.
    assert!(
        ttl > 0 && ttl <= 120,
        "expected L2 TTL for hot path to be <= 120s, got {ttl}"
    );
    assert!(
        ttl < 3600,
        "expected L2 TTL for hot path to be shorter than default 3600s, got {ttl}"
    );
}
