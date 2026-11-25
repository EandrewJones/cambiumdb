//! `L3Store::backend_id` reads the endpoint from the client config. The SDK has
//! no getter, so this pins the workaround against real clients.

use grovefs::store::l3::L3Store;

async fn store(endpoint: Option<&str>) -> L3Store {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new("us-east-1"));
    if let Some(endpoint) = endpoint {
        loader = loader.endpoint_url(endpoint);
    }
    let config = aws_sdk_s3::config::Builder::from(&loader.load().await)
        .force_path_style(true)
        .build();
    L3Store::with_client(aws_sdk_s3::Client::from_conf(config), "b".to_string())
}

#[tokio::test]
async fn backend_id_uses_custom_endpoint() {
    assert_eq!(
        store(Some("http://127.0.0.1:8333")).await.backend_id(),
        ("http://127.0.0.1:8333".to_string(), "b".to_string())
    );
}

#[tokio::test]
async fn backend_id_defaults_without_endpoint() {
    assert_eq!(
        store(None).await.backend_id(),
        ("aws-default".to_string(), "b".to_string())
    );
}

#[tokio::test]
async fn backend_id_from_builder_endpoint() {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new("us-east-1"))
        .endpoint_url("http://s3:8333")
        .build();
    let l3 = L3Store::with_client(aws_sdk_s3::Client::from_conf(config), "b".to_string());
    assert_eq!(l3.backend_id().0, "http://s3:8333");
}
