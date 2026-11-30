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
async fn write_behind_readable_from_s3_immediately() {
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

    // No flush wait: write-behind commits to S3 before responding.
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
async fn write_behind_rapid_writes_each_commit() {
    let svc = common::start_service().await;
    let client = common::client();

    // Rapid writes to the same path: each commits its own version.
    for i in 1..=5 {
        let resp = client
            .put(format!("{}/v1/objects/test/dedup.md", svc.addr))
            .header("content-type", "text/markdown")
            .header("x-write-mode", "write-behind")
            .body(format!("version {i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["version"], i);
    }

    // Read from S3 directly (no-cache), no flush wait — latest content is there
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
async fn write_behind_in_s3_before_drain() {
    let svc = common::start_service().await;
    let client = common::client();
    let url = format!("{}/v1/objects/test/shutdown.md", svc.addr);

    let resp = client
        .put(&url)
        .header("content-type", "text/markdown")
        .header("x-write-mode", "write-behind")
        .body("must survive shutdown")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Already in S3 before any drain: there is nothing pending to flush.
    let resp = client
        .get(&url)
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "must survive shutdown");

    // Drain still succeeds (it only stops the idle flush worker).
    let resp = client
        .post(format!("{}/admin/drain", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn write_behind_multiple_paths_in_s3_immediately() {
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

    // All files should be in S3, with no flush wait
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
async fn write_behind_is_committed_synchronously() {
    let svc = common::start_service().await;
    let client = common::client();
    let path = format!("wb/{}/sync.txt", uuid::Uuid::new_v4());

    let resp = client
        .put(format!("{}/v1/objects/{path}", svc.addr))
        .header("content-type", "text/plain")
        .header("x-write-mode", "write-behind")
        .body("committed before the response")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    let version = body["version"].as_u64().unwrap();

    // Straight to S3, no wait: the object is already committed.
    let head = common::shared_s3_client()
        .await
        .head_object()
        .bucket(common::TEST_BUCKET)
        .key(&path)
        .send()
        .await
        .expect("write-behind object should already be in S3");
    let stored = head
        .metadata()
        .and_then(|m| m.get("cambiumdb-version"))
        .expect("cambiumdb-version metadata");
    assert_eq!(stored, &version.to_string());
}
