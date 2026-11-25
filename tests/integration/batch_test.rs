use super::common;
use base64::Engine;
use serde_json::json;

#[tokio::test]
async fn batch_read_all_found() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write 3 files
    for i in 1..=3 {
        client
            .put(format!("{}/v1/objects/batch/file{i}.txt", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("content {i}"))
            .send()
            .await
            .unwrap();
    }

    // Batch read all 3
    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .json(&json!({
            "paths": ["batch/file1.txt", "batch/file2.txt", "batch/file3.txt"],
            "no_cache": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 3);

    for (i, obj) in objects.iter().enumerate() {
        let idx = i + 1;
        assert_eq!(obj["path"], format!("batch/file{idx}.txt"));
        assert!(obj["found"].as_bool().unwrap());
        assert_eq!(obj["version"], 1);
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(obj["content"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            String::from_utf8(decoded).unwrap(),
            format!("content {idx}")
        );
    }
}

#[tokio::test]
async fn batch_read_mixed_hits() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write only 1 file
    client
        .put(format!("{}/v1/objects/mixed/exists.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("found me")
        .send()
        .await
        .unwrap();

    // Batch read mix of existing and non-existing
    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .json(&json!({
            "paths": ["mixed/exists.txt", "mixed/nope.txt", "mixed/also-nope.txt"],
            "no_cache": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 3);

    // First should be found
    assert!(objects[0]["found"].as_bool().unwrap());
    assert_eq!(objects[0]["path"], "mixed/exists.txt");

    // Others should not be found
    assert!(!objects[1]["found"].as_bool().unwrap());
    assert_eq!(objects[1]["path"], "mixed/nope.txt");
    assert!(!objects[2]["found"].as_bool().unwrap());
    assert_eq!(objects[2]["path"], "mixed/also-nope.txt");
}

#[tokio::test]
async fn batch_read_with_no_cache() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write a file
    client
        .put(format!("{}/v1/objects/nocache/file.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("s3 content")
        .send()
        .await
        .unwrap();

    // Batch read with no_cache=true should still return results from S3
    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .json(&json!({
            "paths": ["nocache/file.txt"],
            "no_cache": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 1);
    assert!(objects[0]["found"].as_bool().unwrap());

    let decoded = base64::engine::general_purpose::STANDARD
        .decode(objects[0]["content"].as_str().unwrap())
        .unwrap();
    assert_eq!(String::from_utf8(decoded).unwrap(), "s3 content");
}

#[tokio::test]
async fn batch_write_three_objects() {
    let svc = common::start_service().await;
    let client = common::client();
    let engine = base64::engine::general_purpose::STANDARD;

    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .json(&json!({
            "writes": [
                {
                    "path": "bwrite/a.txt",
                    "content": engine.encode(b"alpha"),
                    "content_type": "text/plain"
                },
                {
                    "path": "bwrite/b.txt",
                    "content": engine.encode(b"bravo"),
                    "content_type": "text/plain"
                },
                {
                    "path": "bwrite/c.txt",
                    "content": engine.encode(b"charlie"),
                    "content_type": "text/plain"
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);

    // Each should have version 1 (first write)
    for result in results {
        assert_eq!(result["version"], 1);
    }

    // Verify we can read them back
    for (path, expected) in [
        ("bwrite/a.txt", "alpha"),
        ("bwrite/b.txt", "bravo"),
        ("bwrite/c.txt", "charlie"),
    ] {
        let resp = client
            .get(format!("{}/v1/objects/{path}", svc.addr))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.text().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn batch_read_empty_paths_returns_empty() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .json(&json!({
            "paths": [],
            "no_cache": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert!(objects.is_empty());
}

#[tokio::test]
async fn batch_write_empty_writes_returns_empty() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .json(&json!({ "writes": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let results = body["results"].as_array().unwrap();
    assert!(results.is_empty());
}

#[tokio::test]
async fn batch_write_versions_in_order() {
    let svc = common::start_service().await;
    let client = common::client();
    let engine = base64::engine::general_purpose::STANDARD;

    // Write 2 new paths + 1 overwrite of first path
    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .json(&json!({
            "writes": [
                {
                    "path": "bworder/a.txt",
                    "content": engine.encode(b"alpha"),
                    "content_type": "text/plain"
                },
                {
                    "path": "bworder/b.txt",
                    "content": engine.encode(b"bravo"),
                    "content_type": "text/plain"
                },
                {
                    "path": "bworder/a.txt",
                    "content": engine.encode(b"alpha v2"),
                    "content_type": "text/plain"
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0]["version"], 1); // a.txt v1
    assert_eq!(results[1]["version"], 1); // b.txt v1
    assert_eq!(results[2]["version"], 2); // a.txt v2
}

#[tokio::test]
async fn batch_read_duplicate_paths() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write 1 file
    client
        .put(format!("{}/v1/objects/bdup/file.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("dupe content")
        .send()
        .await
        .unwrap();

    // Batch read same path 2x
    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .json(&json!({
            "paths": ["bdup/file.txt", "bdup/file.txt"],
            "no_cache": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 2);
    assert!(objects[0]["found"].as_bool().unwrap());
    assert!(objects[1]["found"].as_bool().unwrap());

    let decoded_0 = base64::engine::general_purpose::STANDARD
        .decode(objects[0]["content"].as_str().unwrap())
        .unwrap();
    let decoded_1 = base64::engine::general_purpose::STANDARD
        .decode(objects[1]["content"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded_0, decoded_1);
}

#[tokio::test]
async fn batch_write_invalid_base64_returns_error() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .json(&json!({
            "writes": [
                {
                    "path": "bbad/file.txt",
                    "content": "not valid base64!!!@@@",
                    "content_type": "text/plain"
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 500);

    let body: serde_json::Value = resp.json().await.unwrap();
    let error_msg = body["error"].as_str().unwrap();
    assert!(
        error_msg.contains("invalid base64"),
        "expected 'invalid base64' in error: {error_msg}"
    );
}

#[tokio::test]
async fn batch_write_same_path_twice_increments() {
    let svc = common::start_service().await;
    let client = common::client();
    let engine = base64::engine::general_purpose::STANDARD;

    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .json(&json!({
            "writes": [
                {
                    "path": "bsame/file.txt",
                    "content": engine.encode(b"v1"),
                    "content_type": "text/plain"
                },
                {
                    "path": "bsame/file.txt",
                    "content": engine.encode(b"v2"),
                    "content_type": "text/plain"
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = resp.json().await.unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results[0]["version"], 1);
    assert_eq!(results[1]["version"], 2);
}
