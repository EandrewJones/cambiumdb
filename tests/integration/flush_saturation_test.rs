use super::common;

// ---------------------------------------------------------------------------
// Concurrent flush tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_concurrent_flush_completes_batch() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write 10 entries with write-behind
    for i in 0..10 {
        let path = format!("flush-concurrent/{}/file-{i}.txt", uuid::Uuid::new_v4());
        let resp = client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .header("x-write-mode", "write-behind")
            .body(format!("concurrent content {i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // Drain to force flush
    let resp = client
        .post(format!("{}/admin/drain", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // DLQ should be empty (all writes should succeed)
    let resp = client
        .get(format!("{}/admin/dlq", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        body["count"], 0,
        "DLQ should be empty after concurrent flush"
    );
}

// ---------------------------------------------------------------------------
// try_send fallback tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_write_behind_does_not_block_on_full_channel() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write many entries with write-behind rapidly. Even if the channel fills,
    // the writes should complete without blocking (fallback to write-through).
    let start = std::time::Instant::now();

    for i in 0..300 {
        let path = format!("flush-nonblock/{}/file-{i}.txt", uuid::Uuid::new_v4());
        let resp = client
            .put(format!("{}/v1/objects/{path}", svc.addr))
            .header("content-type", "text/plain")
            .header("x-write-mode", "write-behind")
            .body(format!("burst content {i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    let elapsed = start.elapsed();
    // With try_send, writes should not block waiting for channel capacity.
    // Allow generous time for S3 write-through fallbacks but ensure no
    // indefinite blocking. If the old send().await blocked, 300 writes
    // with a full channel would take much longer.
    assert!(
        elapsed < std::time::Duration::from_secs(60),
        "300 write-behind writes should complete without indefinite blocking, took {:?}",
        elapsed
    );
}

#[tokio::test]
async fn test_flush_channel_full_falls_back_to_write_through() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write enough entries to potentially overflow the channel
    let path_prefix = format!("flush-fallback/{}", uuid::Uuid::new_v4());
    for i in 0..250 {
        let resp = client
            .put(format!(
                "{}/v1/objects/{path_prefix}/file-{i}.txt",
                svc.addr
            ))
            .header("content-type", "text/plain")
            .header("x-write-mode", "write-behind")
            .body(format!("overflow content {i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // Drain to flush any remaining write-behind entries to S3
    let resp = client
        .post(format!("{}/admin/drain", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // All entries should now be readable from S3
    let last_path = format!("{path_prefix}/file-249.txt");
    let resp = client
        .get(format!("{}/v1/objects/{last_path}", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "overflow content 249");
}
