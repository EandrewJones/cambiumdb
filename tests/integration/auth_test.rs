use cambiumdb_server::auth::policy::ClientPolicy;

use super::common;

const TEST_AUTH_KEY: &str = "test-api-key-for-auth";

// --- Cycle 5: Tower auth layer (shared HTTP + gRPC) ---

#[tokio::test]
async fn valid_key_succeeds() {
    let svc = common::start_service_with_auth(TEST_AUTH_KEY, "test").await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/auth/test.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", format!("Bearer {TEST_AUTH_KEY}"))
        .body("hello with auth")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn invalid_key_returns_401() {
    let svc = common::start_service_with_auth(TEST_AUTH_KEY, "test").await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/auth/test.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer wrong-key")
        .body("should fail")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn missing_key_returns_401() {
    let svc = common::start_service_with_auth(TEST_AUTH_KEY, "test").await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/auth/test.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("should fail")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn health_endpoint_skips_auth() {
    let svc = common::start_service_with_auth(TEST_AUTH_KEY, "test").await;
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
async fn dev_mode_skips_auth() {
    // start_service() creates no auth keys → dev mode
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/dev/test.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("no auth needed")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn middleware_rejects_wrong_prefix() {
    let policy = ClientPolicy {
        name: "agent".to_string(),
        key_env: "AUTH_KEY_AGENT".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_AGENT", "agent-secret")]).await;
    let client = common::client();

    // Write to wrong prefix → 403
    let resp = client
        .put(format!("{}/v1/objects/reports/foo.json", svc.addr))
        .header("content-type", "application/json")
        .header("authorization", "Bearer agent-secret")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn middleware_allows_matching_prefix() {
    let policy = ClientPolicy {
        name: "agent".to_string(),
        key_env: "AUTH_KEY_AGENT".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_AGENT", "agent-secret")]).await;
    let client = common::client();

    let resp = client
        .put(format!("{}/v1/objects/agents/memory.md", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer agent-secret")
        .body("hello agent")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn middleware_rejects_disallowed_operation() {
    let policy = ClientPolicy {
        name: "reader".to_string(),
        key_env: "AUTH_KEY_READER".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec!["read".to_string()],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_READER", "reader-key")]).await;
    let client = common::client();

    // DELETE is not in allowed_operations → 403
    let resp = client
        .delete(format!("{}/v1/objects/some/file.txt", svc.addr))
        .header("authorization", "Bearer reader-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn middleware_allows_all_ops_when_empty() {
    let policy = ClientPolicy {
        name: "admin".to_string(),
        key_env: "AUTH_KEY_ADMIN".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![], // empty = all ops allowed
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_ADMIN", "admin-key")]).await;
    let client = common::client();

    // Write
    let resp = client
        .put(format!("{}/v1/objects/test/allops.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer admin-key")
        .body("data")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Read
    let resp = client
        .get(format!("{}/v1/objects/test/allops.txt", svc.addr))
        .header("authorization", "Bearer admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Delete
    let resp = client
        .delete(format!("{}/v1/objects/test/allops.txt", svc.addr))
        .header("authorization", "Bearer admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
}

#[tokio::test]
async fn batch_read_rejects_path_traversal() {
    // HTTP clients normalize `../` in URLs, so we test path traversal via
    // batch endpoints where paths are in the JSON body (not subject to URL normalization).
    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["data/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;
    let client = common::client();

    let body = serde_json::json!({
        "paths": ["data/../etc/passwd"]
    });

    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .header("content-type", "application/json")
        .header("authorization", "Bearer scoped-key")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

// --- Cycle 6: Per-client write size enforcement ---

#[tokio::test]
async fn write_rejected_exceeds_policy_max_size() {
    let policy = ClientPolicy {
        name: "small".to_string(),
        key_env: "AUTH_KEY_SMALL".to_string(),
        allowed_prefixes: vec![],
        max_write_size: Some(100),
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SMALL", "small-key")]).await;
    let client = common::client();

    let big_body = "x".repeat(200);
    let resp = client
        .put(format!("{}/v1/objects/test/big.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer small-key")
        .body(big_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);
}

#[tokio::test]
async fn write_allowed_within_policy_max_size() {
    let policy = ClientPolicy {
        name: "medium".to_string(),
        key_env: "AUTH_KEY_MEDIUM".to_string(),
        allowed_prefixes: vec![],
        max_write_size: Some(1000),
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_MEDIUM", "medium-key")]).await;
    let client = common::client();

    let body = "x".repeat(500);
    let resp = client
        .put(format!("{}/v1/objects/test/medium.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer medium-key")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn request_limit_can_lower_policy_limit() {
    let policy = ClientPolicy {
        name: "flexi".to_string(),
        key_env: "AUTH_KEY_FLEXI".to_string(),
        allowed_prefixes: vec![],
        max_write_size: Some(1000),
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_FLEXI", "flexi-key")]).await;
    let client = common::client();

    // Policy limit 1000, request limit 500, body 800 → effective limit 500 → 413
    let body = "x".repeat(800);
    let resp = client
        .put(format!("{}/v1/objects/test/flexi.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer flexi-key")
        .header("x-max-size", "500")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);
}

#[tokio::test]
async fn no_policy_limit_uses_request_only() {
    let policy = ClientPolicy {
        name: "nolimit".to_string(),
        key_env: "AUTH_KEY_NOLIMIT".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None, // no policy limit
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_NOLIMIT", "nolimit-key")]).await;
    let client = common::client();

    // No policy limit, request limit 100, body 200 → 413
    let body = "x".repeat(200);
    let resp = client
        .put(format!("{}/v1/objects/test/nolimit.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer nolimit-key")
        .header("x-max-size", "100")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);
}

// --- Cycle 7: Batch endpoint path-prefix enforcement ---

#[tokio::test]
async fn batch_write_rejects_path_outside_prefix() {
    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["allowed/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;
    let client = common::client();

    let body = serde_json::json!({
        "writes": [
            {
                "path": "allowed/ok.txt",
                "content": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, "ok"),
                "content_type": "text/plain"
            },
            {
                "path": "forbidden/bad.txt",
                "content": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, "bad"),
                "content_type": "text/plain"
            }
        ]
    });

    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .header("content-type", "application/json")
        .header("authorization", "Bearer scoped-key")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn batch_read_rejects_path_outside_prefix() {
    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["allowed/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;
    let client = common::client();

    let body = serde_json::json!({
        "paths": ["allowed/ok.txt", "forbidden/bad.txt"]
    });

    let resp = client
        .post(format!("{}/v1/batch/read", svc.addr))
        .header("content-type", "application/json")
        .header("authorization", "Bearer scoped-key")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn batch_all_paths_allowed() {
    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["allowed/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;
    let client = common::client();

    let body = serde_json::json!({
        "writes": [
            {
                "path": "allowed/one.txt",
                "content": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, "one"),
                "content_type": "text/plain"
            },
            {
                "path": "allowed/two.txt",
                "content": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, "two"),
                "content_type": "text/plain"
            }
        ]
    });

    let resp = client
        .post(format!("{}/v1/batch/write", svc.addr))
        .header("content-type", "application/json")
        .header("authorization", "Bearer scoped-key")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

// --- gRPC auth tests ---

#[tokio::test]
async fn grpc_auth_rejects_invalid_key() {
    use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
    use cambiumdb_server::transport::grpc::proto::ReadRequest;

    let svc = common::start_service_with_auth(TEST_AUTH_KEY, "test").await;

    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let mut request = tonic::Request::new(ReadRequest {
        path: "test/hello.txt".to_string(),
        no_cache: false,
        max_stale_seconds: None,
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer wrong-key".parse().unwrap());

    let result = client.read(request).await;
    assert!(result.is_err());
    // The middleware returns HTTP 401, which tonic interprets as an error
    let status = result.unwrap_err();
    // Could be UNAUTHENTICATED or INTERNAL depending on how tonic handles non-200 HTTP
    assert_ne!(status.code(), tonic::Code::Ok);
}

#[tokio::test]
async fn grpc_auth_allows_valid_key() {
    use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
    use cambiumdb_server::transport::grpc::proto::WriteRequest;

    let svc = common::start_service_with_auth(TEST_AUTH_KEY, "test").await;

    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let mut request = tonic::Request::new(WriteRequest {
        path: "test/grpc-auth.txt".to_string(),
        content: bytes::Bytes::from("grpc content"),
        content_type: "text/plain".to_string(),
        ttl_seconds: None,
        max_size_bytes: None,
        if_version: None,
        write_mode: 0,
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TEST_AUTH_KEY}").parse().unwrap(),
    );

    let result = client.write(request).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn grpc_prefix_enforcement() {
    use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
    use cambiumdb_server::transport::grpc::proto::WriteRequest;

    let policy = ClientPolicy {
        name: "grpc_agent".to_string(),
        key_env: "AUTH_KEY_GRPC".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };

    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_GRPC", "grpc-secret")]).await;

    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write to wrong prefix → PERMISSION_DENIED
    let mut request = tonic::Request::new(WriteRequest {
        path: "reports/not-allowed.txt".to_string(),
        content: bytes::Bytes::from("bad"),
        content_type: "text/plain".to_string(),
        ttl_seconds: None,
        max_size_bytes: None,
        if_version: None,
        write_mode: 0,
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer grpc-secret".parse().unwrap());

    let result = client.write(request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::PermissionDenied);
}

// --- List prefix enforcement ---

#[tokio::test]
async fn list_with_allowed_prefix_succeeds() {
    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["scoped/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;
    let client = common::client();

    // Write a file under the allowed prefix
    let resp = client
        .put(format!("{}/v1/objects/scoped/list-test.txt", svc.addr))
        .header("content-type", "text/plain")
        .header("authorization", "Bearer scoped-key")
        .body("hello")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // List with allowed prefix → 200
    let resp = client
        .get(format!("{}/v1/objects?prefix=scoped/", svc.addr))
        .header("authorization", "Bearer scoped-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn list_with_disallowed_prefix_returns_403() {
    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["scoped/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;
    let client = common::client();

    // List with disallowed prefix → 403
    let resp = client
        .get(format!("{}/v1/objects?prefix=other/", svc.addr))
        .header("authorization", "Bearer scoped-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn list_with_no_prefix_restriction_succeeds() {
    let policy = ClientPolicy {
        name: "admin".to_string(),
        key_env: "AUTH_KEY_ADMIN".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_ADMIN", "admin-key")]).await;
    let client = common::client();

    // List any prefix → 200 (no restrictions)
    let resp = client
        .get(format!("{}/v1/objects?prefix=anything/", svc.addr))
        .header("authorization", "Bearer admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn grpc_list_with_allowed_prefix_succeeds() {
    use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
    use cambiumdb_server::transport::grpc::proto::ListRequest;

    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["scoped/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;

    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let mut request = tonic::Request::new(ListRequest {
        prefix: "scoped/".to_string(),
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer scoped-key".parse().unwrap());

    let result = client.list(request).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn grpc_list_with_disallowed_prefix_returns_permission_denied() {
    use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
    use cambiumdb_server::transport::grpc::proto::ListRequest;

    let policy = ClientPolicy {
        name: "scoped".to_string(),
        key_env: "AUTH_KEY_SCOPED".to_string(),
        allowed_prefixes: vec!["scoped/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    let svc =
        common::start_service_with_policy(&[policy], &[("AUTH_KEY_SCOPED", "scoped-key")]).await;

    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let mut request = tonic::Request::new(ListRequest {
        prefix: "other/".to_string(),
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer scoped-key".parse().unwrap());

    let result = client.list(request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::PermissionDenied);
}
