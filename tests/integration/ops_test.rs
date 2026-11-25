use super::common;
use serde_json::json;

#[tokio::test]
async fn conditional_write_success() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write v1
    let resp = client
        .put(format!("{}/v1/objects/ops/cond.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 1);

    // Conditional write with matching version → 200
    let resp = client
        .put(format!("{}/v1/objects/ops/cond.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", "1")
        .body("v2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], 2);
}

#[tokio::test]
async fn conditional_write_conflict() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write v1
    client
        .put(format!("{}/v1/objects/ops/conflict.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();

    // Conditional write with wrong version → 409
    let resp = client
        .put(format!("{}/v1/objects/ops/conflict.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", "99")
        .body("v2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
}

#[tokio::test]
async fn max_size_rejection() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write with max-size smaller than body → 413
    let resp = client
        .put(format!("{}/v1/objects/ops/big.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-max-size", "5")
        .body("this body is way too large")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);
}

#[tokio::test]
async fn delete_then_read_returns_404() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write
    client
        .put(format!("{}/v1/objects/ops/del.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("delete me")
        .send()
        .await
        .unwrap();

    // Verify it exists
    let resp = client
        .get(format!("{}/v1/objects/ops/del.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Delete
    let resp = client
        .delete(format!("{}/v1/objects/ops/del.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    // Read should 404
    let resp = client
        .get(format!("{}/v1/objects/ops/del.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn delete_is_idempotent() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write
    client
        .put(format!("{}/v1/objects/ops/idempotent-del.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("delete me")
        .send()
        .await
        .unwrap();

    // Delete twice — both should succeed
    let resp = client
        .delete(format!("{}/v1/objects/ops/idempotent-del.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    let resp = client
        .delete(format!("{}/v1/objects/ops/idempotent-del.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
}

#[tokio::test]
async fn head_exists() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write
    client
        .put(format!("{}/v1/objects/ops/head.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("head me")
        .send()
        .await
        .unwrap();

    // HEAD
    let resp = client
        .head(format!("{}/v1/objects/ops/head.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp.headers().get("x-version").is_some());
    assert!(resp.headers().get("content-type").is_some());
    assert!(resp.headers().get("content-length").is_some());
    assert!(resp.headers().get("x-updated-at").is_some());
}

#[tokio::test]
async fn head_not_found() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .head(format!("{}/v1/objects/ops/nonexistent-head.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn list_by_prefix() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write a few files under the same prefix
    for name in &["a.txt", "b.txt", "c.txt"] {
        client
            .put(format!("{}/v1/objects/ops/list-prefix/{name}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("content of {name}"))
            .send()
            .await
            .unwrap();
    }

    // List by prefix
    let resp = client
        .get(format!("{}/v1/objects?prefix=ops/list-prefix/", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 3);
}

#[tokio::test]
async fn list_empty_prefix() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!(
            "{}/v1/objects?prefix=ops/no-such-prefix/",
            svc.addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 0);
}

#[tokio::test]
async fn invalidate_evicts_cache_s3_still_works() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write (populates caches)
    client
        .put(format!("{}/v1/objects/ops/invalidate.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("cached data")
        .send()
        .await
        .unwrap();

    // Verify it's readable
    let resp = client
        .get(format!("{}/v1/objects/ops/invalidate.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Invalidate
    let resp = client
        .post(format!("{}/v1/cache/invalidate", svc.addr))
        .json(&json!({"paths": ["ops/invalidate.txt"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Read again — should still work (falls through to S3)
    let resp = client
        .get(format!("{}/v1/objects/ops/invalidate.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, "cached data");
}

#[tokio::test]
async fn warm_populates_cache_from_s3() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write a file (write-through to S3)
    client
        .put(format!("{}/v1/objects/ops/warm.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("warm me")
        .send()
        .await
        .unwrap();

    // Invalidate caches
    client
        .post(format!("{}/v1/cache/invalidate", svc.addr))
        .json(&json!({"paths": ["ops/warm.txt"]}))
        .send()
        .await
        .unwrap();

    // Warm — should fetch from S3 and populate caches
    let resp = client
        .post(format!("{}/v1/cache/warm", svc.addr))
        .json(&json!({"paths": ["ops/warm.txt"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Read — should be served from cache now
    let resp = client
        .get(format!("{}/v1/objects/ops/warm.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, "warm me");
}

#[tokio::test]
async fn error_body_409_json_shape() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write v1
    client
        .put(format!("{}/v1/objects/ops/err409.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();

    // Conditional write with wrong version
    let resp = client
        .put(format!("{}/v1/objects/ops/err409.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-if-version", "99")
        .body("v2")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);

    let body: serde_json::Value = resp.json().await.unwrap();
    let error_msg = body["error"].as_str().unwrap();
    assert!(
        error_msg.contains("version conflict"),
        "expected 'version conflict' in error: {error_msg}"
    );
}

#[tokio::test]
async fn error_body_413_json_shape() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/ops/err413.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-max-size", "5")
        .body("this body is way too large")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);

    let body: serde_json::Value = resp.json().await.unwrap();
    let error_msg = body["error"].as_str().unwrap();
    assert!(
        error_msg.contains("exceeds limit"),
        "expected 'exceeds limit' in error: {error_msg}"
    );
}

#[tokio::test]
async fn error_body_404_json_shape() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!(
            "{}/v1/objects/ops/err404-nonexistent.txt",
            svc.addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    let body: serde_json::Value = resp.json().await.unwrap();
    let error_msg = body["error"].as_str().unwrap();
    assert!(
        error_msg.contains("not found"),
        "expected 'not found' in error: {error_msg}"
    );
}

#[tokio::test]
async fn delete_removes_from_list() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write 3 files
    for name in &["x.txt", "y.txt", "z.txt"] {
        client
            .put(format!("{}/v1/objects/ops/del-list/{name}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("content of {name}"))
            .send()
            .await
            .unwrap();
    }

    // Delete one
    client
        .delete(format!("{}/v1/objects/ops/del-list/y.txt", svc.addr))
        .send()
        .await
        .unwrap();

    // List should show 2
    let resp = client
        .get(format!("{}/v1/objects?prefix=ops/del-list/", svc.addr))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 2);

    let paths: Vec<&str> = objects
        .iter()
        .map(|o| o["path"].as_str().unwrap())
        .collect();
    assert!(!paths.contains(&"ops/del-list/y.txt"));
}

#[tokio::test]
async fn list_returns_all_written_objects() {
    let svc = common::start_service().await;
    let client = common::client();

    for name in &["a.txt", "b.txt", "c.txt"] {
        client
            .put(format!("{}/v1/objects/ops/list-all/{name}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("content of {name}"))
            .send()
            .await
            .unwrap();
    }

    let resp = client
        .get(format!("{}/v1/objects?prefix=ops/list-all/", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 3);
}

#[tokio::test]
async fn global_max_size_rejects_oversized_write() {
    // Start service with a tiny global limit (100 bytes)
    let svc = common::start_service_with_max_content_size(100).await;
    let client = common::client();

    // Write without x-max-size header, body > 100 bytes → 413
    let body = "x".repeat(200);
    let resp = client
        .put(format!("{}/v1/objects/ops/global-limit.txt", svc.addr))
        .header("content-type", "text/plain")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);

    let json: serde_json::Value = resp.json().await.unwrap();
    let error_msg = json["error"].as_str().unwrap();
    assert!(
        error_msg.contains("exceeds limit"),
        "expected 'exceeds limit' in error: {error_msg}"
    );
}
