use cambiumdb_server::config::{AuthKeySource, Config, TransportMode};

/// The three required config env vars — everything else has defaults.
fn required_vars() -> Vec<(String, String)> {
    vec![
        (
            "CAMBIUMDB_REDIS_URL".to_string(),
            "redis://127.0.0.1:6379".to_string(),
        ),
        ("CAMBIUMDB_S3_BUCKET".to_string(), "cambiumdb".to_string()),
        ("CAMBIUMDB_S3_REGION".to_string(), "us-east-1".to_string()),
    ]
}

#[test]
fn config_missing_redis_url_fails() {
    let result = Config::from_vars(std::iter::empty::<(String, String)>());
    assert!(result.is_err());
}

#[test]
fn config_defaults() {
    let config: Config = Config::from_vars(required_vars()).unwrap();

    assert_eq!(config.redis_url, "redis://127.0.0.1:6379");
    assert_eq!(config.s3_bucket, "cambiumdb");
    assert_eq!(config.s3_region, "us-east-1");
    assert_eq!(config.http_port, 8080);
    assert_eq!(config.grpc_port, 50051);
    assert_eq!(config.l1_max_size_mb, 256);
    assert_eq!(config.l1_default_ttl_seconds, 10);
    assert_eq!(config.default_ttl_seconds, 3600);
    assert_eq!(config.flush_interval_seconds, 5);
    assert_eq!(config.flush_batch_size, 50);
    assert_eq!(config.transport, TransportMode::Both);
    assert_eq!(config.s3_endpoint, None);
    assert!(!config.s3_force_path_style);
    assert_eq!(config.auth_key_source, AuthKeySource::Env);
    assert_eq!(config.auth_ssm_prefix, "/cambiumdb/");
    assert!(config.metadata_index_enabled);
    assert!(config.auto_compress_text);
    assert!(config.pubsub_enabled);
    assert_eq!(config.dlq_max_size, 1000);
    assert_eq!(config.max_content_size_bytes, 9 * 1024 * 1024);
}

#[test]
fn config_custom_values() {
    let vars = vec![
        (
            "CAMBIUMDB_REDIS_URL".to_string(),
            "redis://custom:6380".to_string(),
        ),
        ("CAMBIUMDB_S3_BUCKET".to_string(), "my-bucket".to_string()),
        ("CAMBIUMDB_S3_REGION".to_string(), "eu-west-1".to_string()),
        ("CAMBIUMDB_HTTP_PORT".to_string(), "9090".to_string()),
        ("CAMBIUMDB_GRPC_PORT".to_string(), "50052".to_string()),
        ("CAMBIUMDB_L1_MAX_SIZE_MB".to_string(), "512".to_string()),
        (
            "CAMBIUMDB_L1_DEFAULT_TTL_SECONDS".to_string(),
            "30".to_string(),
        ),
        (
            "CAMBIUMDB_DEFAULT_TTL_SECONDS".to_string(),
            "7200".to_string(),
        ),
        (
            "CAMBIUMDB_FLUSH_INTERVAL_SECONDS".to_string(),
            "10".to_string(),
        ),
        ("CAMBIUMDB_FLUSH_BATCH_SIZE".to_string(), "100".to_string()),
        ("CAMBIUMDB_TRANSPORT".to_string(), "grpc".to_string()),
        (
            "CAMBIUMDB_S3_ENDPOINT".to_string(),
            "http://minio:9000".to_string(),
        ),
        (
            "CAMBIUMDB_S3_FORCE_PATH_STYLE".to_string(),
            "true".to_string(),
        ),
        (
            "CAMBIUMDB_AUTH_KEY_SOURCE".to_string(),
            "aws-ssm".to_string(),
        ),
        (
            "CAMBIUMDB_AUTH_SSM_PREFIX".to_string(),
            "/acme/prod/".to_string(),
        ),
    ];

    let config: Config = Config::from_vars(vars).unwrap();

    assert_eq!(config.redis_url, "redis://custom:6380");
    assert_eq!(config.s3_bucket, "my-bucket");
    assert_eq!(config.s3_region, "eu-west-1");
    assert_eq!(config.http_port, 9090);
    assert_eq!(config.grpc_port, 50052);
    assert_eq!(config.l1_max_size_mb, 512);
    assert_eq!(config.l1_default_ttl_seconds, 30);
    assert_eq!(config.default_ttl_seconds, 7200);
    assert_eq!(config.flush_interval_seconds, 10);
    assert_eq!(config.flush_batch_size, 100);
    assert_eq!(config.transport, TransportMode::Grpc);
    assert_eq!(config.s3_endpoint.as_deref(), Some("http://minio:9000"));
    assert!(config.s3_force_path_style);
    assert_eq!(config.auth_key_source, AuthKeySource::AwsSsm);
    assert_eq!(config.auth_ssm_prefix, "/acme/prod/");
}

#[test]
fn config_invalid_port_fails() {
    let mut vars = required_vars();
    vars.push((
        "CAMBIUMDB_HTTP_PORT".to_string(),
        "not_a_number".to_string(),
    ));

    let result = Config::from_vars(vars);
    assert!(result.is_err());
}

#[test]
fn config_transport_http() {
    let mut vars = required_vars();
    vars.push(("CAMBIUMDB_TRANSPORT".to_string(), "http".to_string()));
    let config: Config = Config::from_vars(vars).unwrap();
    assert_eq!(config.transport, TransportMode::Http);
}

#[test]
fn config_transport_both() {
    let mut vars = required_vars();
    vars.push(("CAMBIUMDB_TRANSPORT".to_string(), "both".to_string()));
    let config: Config = Config::from_vars(vars).unwrap();
    assert_eq!(config.transport, TransportMode::Both);
}

#[test]
fn config_transport_invalid_fails() {
    let mut vars = required_vars();
    vars.push(("CAMBIUMDB_TRANSPORT".to_string(), "websocket".to_string()));
    let result = Config::from_vars(vars);
    assert!(result.is_err());
}
