use super::common;

#[tokio::test]
async fn health_check() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!("{}/health", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "ok");
}

#[tokio::test]
async fn write_then_read() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write
    let resp = client
        .put(format!("{}/v1/objects/test/hello.md", svc.addr))
        .header("content-type", "text/markdown")
        .body("# Hello World")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 1);

    // Read
    let resp = client
        .get(format!("{}/v1/objects/test/hello.md", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-version"].to_str().unwrap(), "1");
    assert_eq!(
        resp.headers()["content-type"].to_str().unwrap(),
        "text/markdown"
    );
    let body = resp.text().await.unwrap();
    assert_eq!(body, "# Hello World");
}

#[tokio::test]
async fn read_not_found_returns_404() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!("{}/v1/objects/nonexistent/file.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn version_increments_on_each_write() {
    let svc = common::start_service().await;
    let client = common::client();

    // First write
    let resp = client
        .put(format!("{}/v1/objects/test/versioned.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 1);

    // Second write
    let resp = client
        .put(format!("{}/v1/objects/test/versioned.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v2")
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 2);

    // Third write
    let resp = client
        .put(format!("{}/v1/objects/test/versioned.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v3")
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 3);
}

#[tokio::test]
async fn no_cache_bypasses_l1_and_l2() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write a file
    client
        .put(format!("{}/v1/objects/test/nocache.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("cached content")
        .send()
        .await
        .unwrap();

    // Read with no-cache should still work (falls through to S3)
    let resp = client
        .get(format!("{}/v1/objects/test/nocache.txt", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, "cached content");
}

#[tokio::test]
async fn read_response_headers_complete() {
    let svc = common::start_service().await;
    let client = common::client();

    client
        .put(format!("{}/v1/objects/rw/headers.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();

    let resp = client
        .get(format!("{}/v1/objects/rw/headers.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-version"].to_str().unwrap(), "1");
    let updated_at: i64 = resp.headers()["x-updated-at"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(updated_at > 0);
    assert_eq!(
        resp.headers()["content-type"].to_str().unwrap(),
        "text/plain"
    );
}

#[tokio::test]
async fn write_default_is_write_through() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write without x-write-mode header
    client
        .put(format!("{}/v1/objects/rw/default-mode.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("sync to s3")
        .send()
        .await
        .unwrap();

    // Read with x-no-cache to prove it reached S3 synchronously
    let resp = client
        .get(format!("{}/v1/objects/rw/default-mode.txt", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "sync to s3");
}

#[tokio::test]
async fn write_invalid_mode_defaults_to_write_through() {
    let svc = common::start_service().await;
    let client = common::client();

    client
        .put(format!("{}/v1/objects/rw/invalid-mode.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-write-mode", "invalid")
        .body("should be write-through")
        .send()
        .await
        .unwrap();

    let resp = client
        .get(format!("{}/v1/objects/rw/invalid-mode.txt", svc.addr))
        .header("x-no-cache", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "should be write-through");
}

#[tokio::test]
async fn head_response_header_values() {
    let svc = common::start_service().await;
    let client = common::client();

    client
        .put(format!("{}/v1/objects/rw/head-vals.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();

    let resp = client
        .head(format!("{}/v1/objects/rw/head-vals.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-version"].to_str().unwrap(), "1");
    assert_eq!(resp.headers()["content-length"].to_str().unwrap(), "5");
    assert_eq!(
        resp.headers()["content-type"].to_str().unwrap(),
        "text/plain"
    );
    let updated_at: i64 = resp.headers()["x-updated-at"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(updated_at > 0);
}

#[tokio::test]
async fn put_response_body_shape() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/rw/put-shape.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("data")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body, serde_json::json!({"version": 1}));
}

#[tokio::test]
async fn read_empty_content_roundtrip() {
    let svc = common::start_service().await;
    let client = common::client();

    client
        .put(format!("{}/v1/objects/rw/empty.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("")
        .send()
        .await
        .unwrap();

    let resp = client
        .get(format!("{}/v1/objects/rw/empty.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp.bytes().await.unwrap().is_empty());

    let resp = client
        .head(format!("{}/v1/objects/rw/empty.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.headers()["content-length"].to_str().unwrap(), "0");
}

#[tokio::test]
async fn overwrite_updates_content_type() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write as text/plain
    client
        .put(format!("{}/v1/objects/rw/overwrite-ct.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();

    // Overwrite as application/json
    let resp = client
        .put(format!("{}/v1/objects/rw/overwrite-ct.txt", svc.addr))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 2);

    // Read back — content-type should be updated
    let resp = client
        .get(format!("{}/v1/objects/rw/overwrite-ct.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.headers()["content-type"].to_str().unwrap(),
        "application/json"
    );
}

#[tokio::test]
async fn concurrent_http_conditional_writes_one_winner() {
    let svc = common::start_service().await;
    let client = common::client();
    let url = format!(
        "{}/v1/objects/rw-cas/{}/file.txt",
        svc.addr,
        uuid::Uuid::new_v4()
    );

    let resp = client
        .put(&url)
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 1);

    let handles: Vec<_> = (0..10)
        .map(|i| {
            let client = client.clone();
            let url = url.clone();
            tokio::spawn(async move {
                let resp = client
                    .put(&url)
                    .header("content-type", "text/plain")
                    .header("x-if-version", "1")
                    .body(format!("writer {i}"))
                    .send()
                    .await
                    .unwrap();
                let status = resp.status().as_u16();
                let body: serde_json::Value = resp.json().await.unwrap();
                (status, body)
            })
        })
        .collect();

    let mut winners = Vec::new();
    let mut conflicts = 0;
    for handle in handles {
        match handle.await.unwrap() {
            (200, body) => winners.push(body),
            (409, _) => conflicts += 1,
            (status, body) => panic!("unexpected status {status}: {body}"),
        }
    }
    assert_eq!(winners, vec![serde_json::json!({ "version": 2 })]);
    assert_eq!(conflicts, 9);
}
