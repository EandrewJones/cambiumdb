use super::common;

#[tokio::test]
async fn write_behind_returns_immediately_from_cache() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write with write-behind mode
    let resp = client
        .put(format!("{}/v1/objects/test/behind.md", svc.addr))
        .header("content-type", "text/markdown")
        .header("x-write-mode", "write-behind")
        .body("write-behind content")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 1);

    // Should be readable immediately from cache (L1/L2)
    let resp = client
        .get(format!("{}/v1/objects/test/behind.md", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, "write-behind content");
}

#[tokio::test]
async fn write_behind_populates_s3_after_flush() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write with write-behind
    client
        .put(format!("{}/v1/objects/test/flush.md", svc.addr))
        .header("content-type", "text/markdown")
        .header("x-write-mode", "write-behind")
        .body("flush me to s3")
        .send()
        .await
        .unwrap();

    // Wait for flush interval (test config uses 5s interval, wait a bit longer)
    tokio::time::sleep(std::time::Duration::from_secs(7)).await;

    // Read with no-cache to verify S3 has the data
    let resp = client
        .get(format!("{}/v1/objects/test/flush.md", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, "flush me to s3");
}

#[tokio::test]
async fn write_behind_dedup_during_flush() {
    let svc = common::start_service().await;
    let client = common::client();

    // Rapid writes to same path — only latest should end up in S3
    for i in 1..=5 {
        client
            .put(format!("{}/v1/objects/test/dedup.md", svc.addr))
            .header("content-type", "text/markdown")
            .header("x-write-mode", "write-behind")
            .body(format!("version {i}"))
            .send()
            .await
            .unwrap();
    }

    // Wait for flush
    tokio::time::sleep(std::time::Duration::from_secs(7)).await;

    // Read from S3 directly (no-cache) — should have latest content
    let resp = client
        .get(format!("{}/v1/objects/test/dedup.md", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let version = resp.headers()["x-version"].to_str().unwrap().to_string();
    let body = resp.text().await.unwrap();
    assert_eq!(body, "version 5");
    assert_eq!(version, "5");
}

#[tokio::test]
async fn write_behind_graceful_shutdown_flushes_pending() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write with write-behind
    client
        .put(format!("{}/v1/objects/test/shutdown.md", svc.addr))
        .header("content-type", "text/markdown")
        .header("x-write-mode", "write-behind")
        .body("must survive shutdown")
        .send()
        .await
        .unwrap();

    // Trigger graceful shutdown via the drain endpoint
    let resp = client
        .post(format!("{}/admin/drain", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // After drain, S3 should have the data even without waiting for flush interval
    let resp = client
        .get(format!("{}/v1/objects/test/shutdown.md", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, "must survive shutdown");
}

#[tokio::test]
async fn write_behind_multiple_paths_flushed() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write multiple different files with write-behind
    for i in 1..=3 {
        client
            .put(format!("{}/v1/objects/test/multi_{i}.md", svc.addr))
            .header("content-type", "text/markdown")
            .header("x-write-mode", "write-behind")
            .body(format!("content for file {i}"))
            .send()
            .await
            .unwrap();
    }

    // Wait for flush
    tokio::time::sleep(std::time::Duration::from_secs(7)).await;

    // All files should be in S3
    for i in 1..=3 {
        let resp = client
            .get(format!("{}/v1/objects/test/multi_{i}.md", svc.addr))
            .header("x-no-cache", "true")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        assert_eq!(body, format!("content for file {i}"));
    }
}

#[tokio::test]
async fn write_behind_batch_triggers_on_size() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write enough entries to trigger batch flush by size (config batch_size = 50).
    // Write 51 distinct files — should trigger at least one batch flush before the
    // timer interval.
    for i in 0..51 {
        client
            .put(format!("{}/v1/objects/test/batch_{i:04}.txt", svc.addr))
            .header("content-type", "text/plain")
            .header("x-write-mode", "write-behind")
            .body(format!("batch entry {i}"))
            .send()
            .await
            .unwrap();
    }

    // Give a short window for the batch flush (much less than the 5s interval)
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // The first 50 entries should have been flushed by batch trigger.
    // Check a few from the first batch.
    for i in [0, 25, 49] {
        let resp = client
            .get(format!("{}/v1/objects/test/batch_{i:04}.txt", svc.addr))
            .header("x-no-cache", "true")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            200,
            "batch entry {i} should have been flushed"
        );
        let body = resp.text().await.unwrap();
        assert_eq!(body, format!("batch entry {i}"));
    }
}

#[tokio::test]
async fn write_behind_conditional_write_checks_version() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write v1 (write-through so version exists)
    client
        .put(format!("{}/v1/objects/wb/cond.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();

    // Write-behind with wrong if_version → 409
    let resp = client
        .put(format!("{}/v1/objects/wb/cond.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-write-mode", "write-behind")
        .header("x-if-version", "99")
        .body("should fail")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
}

#[tokio::test]
async fn write_behind_not_in_s3_before_flush() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write-behind
    client
        .put(format!("{}/v1/objects/wb/nots3yet.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-write-mode", "write-behind")
        .body("not in s3 yet")
        .send()
        .await
        .unwrap();

    // Immediately read with x-no-cache (bypass L1/L2, go straight to S3) → should 404
    let resp = client
        .get(format!("{}/v1/objects/wb/nots3yet.txt", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}
