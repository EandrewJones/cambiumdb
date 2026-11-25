use super::common;

// --- DLQ admin endpoints ---

#[tokio::test]
async fn dlq_status_empty_on_fresh_service() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!("{}/admin/dlq", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["count"], 0);
    assert_eq!(body["entries"].as_array().unwrap().len(), 0);
}

/// DLQ retry is disabled: replaying an entry would be an unconditional put of a
/// version that cannot be compared with S3's, so it could overwrite an
/// acknowledged write. Listing the DLQ keeps working.
#[tokio::test]
async fn dlq_retry_is_disabled() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .post(format!("{}/admin/dlq/retry", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 501);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        body["error"],
        "DLQ retry disabled until the write-behind redesign; entries are preserved (see /admin/dlq)"
    );

    let resp = client
        .get(format!("{}/admin/dlq", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(body["count"].is_u64());
}

#[tokio::test]
async fn write_behind_drain_keeps_dlq_empty() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write-behind
    let resp = client
        .put(format!("{}/v1/objects/dlq/healthy.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("x-write-mode", "write-behind")
        .body("write-behind content")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Drain (write-behind is synchronous, so nothing is pending)
    let resp = client
        .post(format!("{}/admin/drain", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // DLQ should still be empty (S3 is healthy)
    let resp = client
        .get(format!("{}/admin/dlq", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["count"], 0);
}

// --- Compression transparency ---

#[tokio::test]
async fn compression_transparent_text() {
    let svc = common::start_service().await;
    let client = common::client();

    let content = "Hello, this is markdown content.\n\n# Title\n\nSome text here.";

    // Write text/markdown
    let resp = client
        .put(format!("{}/v1/objects/compress/text.md", svc.addr))
        .header("content-type", "text/markdown")
        .body(content)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Read back — decompression should be transparent
    let resp = client
        .get(format!("{}/v1/objects/compress/text.md", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert_eq!(body, content);
}

#[tokio::test]
async fn compression_transparent_binary() {
    let svc = common::start_service().await;
    let client = common::client();

    // Binary content (random-ish bytes)
    let content: Vec<u8> = (0..256).map(|i| (i % 256) as u8).collect();

    let resp = client
        .put(format!("{}/v1/objects/compress/binary.bin", svc.addr))
        .header("content-type", "application/octet-stream")
        .body(content.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .get(format!("{}/v1/objects/compress/binary.bin", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.as_ref(), content.as_slice());
}

#[tokio::test]
async fn compression_preserves_content_type() {
    let svc = common::start_service().await;
    let client = common::client();

    let json_content = r#"{"key": "value", "number": 42}"#;

    let resp = client
        .put(format!("{}/v1/objects/compress/data.json", svc.addr))
        .header("content-type", "application/json")
        .body(json_content)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .get(format!("{}/v1/objects/compress/data.json", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap(),
        "application/json"
    );
    let body = resp.text().await.unwrap();
    assert_eq!(body, json_content);
}

// --- Metadata index listing ---

#[tokio::test]
async fn metadata_index_list_returns_complete_metadata() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write 3 files under idx/prefix/
    for name in &["one.txt", "two.txt", "three.txt"] {
        client
            .put(format!("{}/v1/objects/idx/prefix/{name}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("content of {name}"))
            .send()
            .await
            .unwrap();
    }

    // List with prefix
    let resp = client
        .get(format!("{}/v1/objects?prefix=idx/prefix/", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 3);

    // Verify metadata completeness
    for obj in objects {
        assert!(
            obj["version"].as_u64().unwrap() > 0,
            "version should be > 0"
        );
        assert!(
            !obj["content_type"].as_str().unwrap().is_empty(),
            "content_type should be non-empty"
        );
        assert!(
            obj["updated_at"].as_i64().unwrap() > 0,
            "updated_at should be > 0"
        );
        assert!(obj["size"].as_u64().unwrap() > 0, "size should be > 0");
        assert!(
            !obj["path"].as_str().unwrap().is_empty(),
            "path should be non-empty"
        );
    }
}

#[tokio::test]
async fn metadata_index_list_reflects_deletes() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write 3 files
    for name in &["a.txt", "b.txt", "c.txt"] {
        client
            .put(format!("{}/v1/objects/idx/del/{name}", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("content of {name}"))
            .send()
            .await
            .unwrap();
    }

    // Verify 3 results
    let resp = client
        .get(format!("{}/v1/objects?prefix=idx/del/", svc.addr))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["objects"].as_array().unwrap().len(), 3);

    // Delete one
    let resp = client
        .delete(format!("{}/v1/objects/idx/del/b.txt", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);

    // Verify 2 results
    let resp = client
        .get(format!("{}/v1/objects?prefix=idx/del/", svc.addr))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["objects"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn metadata_index_version_updates_on_overwrite() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write v1
    client
        .put(format!("{}/v1/objects/idx/overwrite/file.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v1")
        .send()
        .await
        .unwrap();

    // Overwrite → v2
    client
        .put(format!("{}/v1/objects/idx/overwrite/file.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("v2")
        .send()
        .await
        .unwrap();

    // List should show 1 object with version=2
    let resp = client
        .get(format!("{}/v1/objects?prefix=idx/overwrite/", svc.addr))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0]["version"], 2);
}

#[tokio::test]
async fn openapi_spec_returns_valid_json() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!("{}/api-docs/openapi.json", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body.get("openapi").is_some(),
        "missing 'openapi' key in spec"
    );
    assert!(body.get("paths").is_some(), "missing 'paths' key in spec");
}
