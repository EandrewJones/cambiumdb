use aws_sdk_s3::Client as S3Client;
use cambiumdb_server::auth::policy::{AuthConfig, ClientPolicy};
use cambiumdb_server::auth::AuthLayer;
use cambiumdb_server::config::Config;
use cambiumdb_server::store::Store;
use cambiumdb_server::transport;
use std::sync::Arc;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use testcontainers_modules::localstack::LocalStack;
use testcontainers_modules::redis::Redis;
use tokio::sync::OnceCell;

// ---------------------------------------------------------------------------
// Container cleanup on process exit
// ---------------------------------------------------------------------------

/// Container IDs registered for cleanup. Accessed from an `atexit` handler,
/// so we use a `std::sync::Mutex` (not tokio) to be safe outside async context.
static CONTAINER_IDS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Register a container ID for cleanup when the process exits.
fn register_container(id: &str) {
    CONTAINER_IDS.lock().unwrap().push(id.to_string());
}

/// Force-remove all registered containers. Called via `atexit`.
extern "C" fn cleanup_containers() {
    let ids = CONTAINER_IDS.lock().unwrap();
    if ids.is_empty() {
        return;
    }
    let _ = std::process::Command::new("docker")
        .arg("rm")
        .arg("-f")
        .args(ids.iter().map(|s| s.as_str()))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
}

/// One-time registration of the `atexit` handler.
static ATEXIT_REGISTERED: std::sync::Once = std::sync::Once::new();

fn ensure_atexit_hook() {
    ATEXIT_REGISTERED.call_once(|| unsafe {
        libc::atexit(cleanup_containers);
    });
}

// ---------------------------------------------------------------------------
// Container handles (kept alive for the process lifetime)
// ---------------------------------------------------------------------------

struct TestRedis {
    #[allow(dead_code)]
    container: ContainerAsync<Redis>,
    url: String,
}

/// An S3 backend container. Dropping it stops the container.
pub struct TestS3<I: testcontainers::Image = GenericImage> {
    #[allow(dead_code)]
    container: ContainerAsync<I>,
    endpoint_url: String,
}

impl<I: testcontainers::Image> TestS3<I> {
    /// A fresh path-style client for this backend (see [`shared_s3_client`] for
    /// why clients are never cached).
    pub async fn client(&self) -> S3Client {
        build_s3_client(&self.endpoint_url).await
    }
}

pub const TEST_BUCKET: &str = "test-content-store";

/// Shared infrastructure singleton — one Redis + one SeaweedFS per test binary.
struct SharedInfra {
    #[allow(dead_code)]
    redis: TestRedis,
    #[allow(dead_code)]
    s3: TestS3,
    /// Base config pointing at the shared containers.
    config: Config,
}

static SHARED: OnceCell<SharedInfra> = OnceCell::const_new();

async fn start_redis() -> TestRedis {
    ensure_atexit_hook();
    let container = Redis::default().start().await.unwrap();
    register_container(container.id());
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let url = format!("redis://127.0.0.1:{port}");
    TestRedis { container, url }
}

/// Build a path-style S3 client for the test endpoint.
async fn build_s3_client(endpoint_url: &str) -> S3Client {
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new("us-east-1"))
        .endpoint_url(endpoint_url)
        .credentials_provider(aws_sdk_s3::config::Credentials::new(
            "test", "test", None, None, "test",
        ))
        .load()
        .await;

    let s3_config = aws_sdk_s3::config::Builder::from(&config)
        .force_path_style(true)
        .build();
    S3Client::from_conf(s3_config)
}

/// SeaweedFS tag for the shared backend: enforces S3 conditional writes, unlike
/// LocalStack 3.0; 4.55+ because 3.97 let concurrent conditional puts all succeed.
const SEAWEEDFS_TAG: &str = "4.55";

/// Create the test bucket, retrying every 500ms for up to 30s while the backend starts.
async fn create_test_bucket(endpoint_url: &str, backend: &str) {
    let s3_client = build_s3_client(endpoint_url).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match s3_client.create_bucket().bucket(TEST_BUCKET).send().await {
            Ok(_) => break,
            Err(e) if std::time::Instant::now() >= deadline => {
                panic!("{backend} not ready within 30s: {e:?}")
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(500)).await,
        }
    }
}

/// Start SeaweedFS at image `tag` with up to 3 retries to handle transient
/// container failures, then create the test bucket.
pub async fn start_seaweedfs(tag: &str) -> TestS3 {
    ensure_atexit_hook();
    let mut last_err = None;
    for attempt in 1..=3 {
        let result = GenericImage::new("chrislusf/seaweedfs", tag)
            .with_exposed_port(8333.tcp())
            .with_wait_for(WaitFor::Nothing)
            .with_cmd(["server", "-s3", "-dir=/data", "-ip.bind=0.0.0.0"])
            .start()
            .await;

        match result {
            Ok(container) => {
                register_container(container.id());
                let port = container.get_host_port_ipv4(8333).await.unwrap();
                let endpoint_url = format!("http://127.0.0.1:{port}");
                create_test_bucket(&endpoint_url, "SeaweedFS").await;
                return TestS3 {
                    container,
                    endpoint_url,
                };
            }
            Err(e) => {
                eprintln!("SeaweedFS attempt {attempt}/3 failed: {e}");
                last_err = Some(e);
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
    }
    panic!(
        "Failed to start SeaweedFS after 3 attempts: {}",
        last_err.unwrap()
    );
}

/// Start LocalStack 3.0 (S3 only) with the test bucket. It silently ignores
/// conditional writes, so it is only a negative case for the backend probe.
/// Retries like `start_seaweedfs`: on CI runners the container sometimes exits
/// during startup, before printing its ready line.
pub async fn start_localstack_3_0() -> TestS3<LocalStack> {
    ensure_atexit_hook();
    let mut attempt = 1;
    let container = loop {
        match LocalStack::default()
            .with_tag("3.0")
            .with_env_var("SERVICES", "s3")
            .start()
            .await
        {
            Ok(container) => break container,
            Err(e) if attempt < 3 => {
                eprintln!("LocalStack attempt {attempt}/3 failed: {e}");
                attempt += 1;
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
            Err(e) => panic!("Failed to start LocalStack after 3 attempts: {e}"),
        }
    };
    register_container(container.id());
    let port = container.get_host_port_ipv4(4566).await.unwrap();
    let endpoint_url = format!("http://127.0.0.1:{port}");
    create_test_bucket(&endpoint_url, "LocalStack").await;
    TestS3 {
        container,
        endpoint_url,
    }
}

/// Get (or initialise) the shared containers. First caller wins; all others wait.
async fn shared_infra() -> &'static SharedInfra {
    SHARED
        .get_or_init(|| async {
            let redis = start_redis().await;
            let s3 = start_seaweedfs(SEAWEEDFS_TAG).await;

            let config = Config {
                redis_url: redis.url.clone(),
                s3_bucket: TEST_BUCKET.to_string(),
                s3_region: "us-east-1".to_string(),
                s3_endpoint: None,
                s3_force_path_style: false,
                auth_key_source: cambiumdb_server::config::AuthKeySource::Env,
                auth_ssm_prefix: "/cambiumdb/".to_string(),
                http_port: 0,
                grpc_port: 0,
                l1_max_size_mb: 10,
                l1_default_ttl_seconds: 10,
                default_ttl_seconds: 3600,
                flush_interval_seconds: 5,
                flush_batch_size: 50,
                flush_max_concurrent_puts: 8,
                transport: cambiumdb_server::config::TransportMode::Both,
                metadata_index_enabled: true,
                auto_compress_text: true,
                pubsub_enabled: true,
                dlq_max_size: 1000,
                max_content_size_bytes: 9 * 1024 * 1024,
                write_freq_window_seconds: 60,
                write_freq_hot_threshold: 10,
                write_freq_hot_ttl_seconds: 120,
                l1_max_entry_size_bytes: 512 * 1024,
            };

            SharedInfra { redis, s3, config }
        })
        .await
}

// ---------------------------------------------------------------------------
// Per-test service (own Store + HTTP/gRPC servers, shared containers)
// ---------------------------------------------------------------------------

/// Create a [`Store`] from the shared infra with an optional config override.
async fn create_store(config: Config, s3_client: &S3Client) -> Arc<Store> {
    let store = Store::new_with_s3_client(config, s3_client.clone())
        .await
        .unwrap();
    Arc::new(store)
}

/// Holds server addresses for an integration test.
pub struct TestService {
    pub addr: String,
    pub grpc_addr: String,
}

/// Start both HTTP and gRPC servers with the given store and auth layer.
async fn start_http_and_grpc(store: Arc<Store>, auth_layer: AuthLayer) -> (String, String) {
    // Start HTTP server
    let app = transport::http::router(store.clone(), auth_layer.clone());
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let addr_str = format!("http://{http_addr}");

    tokio::spawn(async move {
        axum::serve(http_listener, app).await.unwrap();
    });

    // Start gRPC server
    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_sock_addr = grpc_listener.local_addr().unwrap();
    let grpc_addr_str = format!("http://{grpc_sock_addr}");

    let grpc_service = transport::grpc::GrpcService::new(store).into_server();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(grpc_listener);

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<transport::grpc::proto::cambium_db_server::CambiumDbServer<
            transport::grpc::GrpcService,
        >>()
        .await;

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(auth_layer)
            .add_service(health_service)
            .add_service(grpc_service)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    (addr_str, grpc_addr_str)
}

/// Spin up HTTP and gRPC servers on random ports (no auth), reusing shared containers.
pub async fn start_service() -> TestService {
    let infra = shared_infra().await;
    let store = create_store(infra.config.clone(), &shared_s3_client().await).await;

    let auth = Arc::new(AuthConfig::from_vars(Vec::<(String, String)>::new()));
    let auth_layer = AuthLayer::new(auth);

    let (addr, grpc_addr) = start_http_and_grpc(store, auth_layer).await;
    TestService { addr, grpc_addr }
}

/// Same as [`start_service()`] but configures API key authentication.
pub async fn start_service_with_auth(api_key: &str, client_name: &str) -> TestService {
    let infra = shared_infra().await;
    let store = create_store(infra.config.clone(), &shared_s3_client().await).await;

    let env_key = format!("AUTH_KEY_{}", client_name.to_uppercase());
    let auth = AuthConfig::from_vars(vec![(env_key, api_key.to_string())]);
    let auth_layer = AuthLayer::new(Arc::new(auth));

    let (addr, grpc_addr) = start_http_and_grpc(store, auth_layer).await;
    TestService { addr, grpc_addr }
}

/// Start a service with a specific set of [`ClientPolicy`] entries.
///
/// `keys` is a list of `(env_var_name, raw_key_value)` pairs that the policies reference
/// via their `key_env` field.
pub async fn start_service_with_policy(
    policies: &[ClientPolicy],
    keys: &[(&str, &str)],
) -> TestService {
    let infra = shared_infra().await;
    let store = create_store(infra.config.clone(), &shared_s3_client().await).await;

    let key_map: std::collections::HashMap<String, String> = keys
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let auth =
        AuthConfig::from_client_policies_with_env(policies, |name| key_map.get(name).cloned());
    let auth_layer = AuthLayer::new(Arc::new(auth));

    let (addr, grpc_addr) = start_http_and_grpc(store, auth_layer).await;
    TestService { addr, grpc_addr }
}

/// Spin up a service with a custom max_content_size_bytes for global size limit testing.
pub async fn start_service_with_max_content_size(max_content_size_bytes: u32) -> TestService {
    let infra = shared_infra().await;
    let mut config = infra.config.clone();
    config.max_content_size_bytes = max_content_size_bytes;
    let store = create_store(config, &shared_s3_client().await).await;

    let auth = Arc::new(AuthConfig::from_vars(Vec::<(String, String)>::new()));
    let auth_layer = AuthLayer::new(auth);

    let (addr, grpc_addr) = start_http_and_grpc(store, auth_layer).await;
    TestService { addr, grpc_addr }
}

/// Start a service with custom write frequency tracker settings (low thresholds for testing).
pub async fn start_service_with_write_freq(hot_threshold: u32, window_seconds: u64) -> TestService {
    let infra = shared_infra().await;
    let mut config = infra.config.clone();
    config.write_freq_hot_threshold = hot_threshold;
    config.write_freq_window_seconds = window_seconds;
    let store = create_store(config, &shared_s3_client().await).await;

    let auth = Arc::new(AuthConfig::from_vars(Vec::<(String, String)>::new()));
    let auth_layer = AuthLayer::new(auth);

    let (addr, grpc_addr) = start_http_and_grpc(store, auth_layer).await;
    TestService { addr, grpc_addr }
}

/// Start a service with a custom L1 max entry size (for size admission gate testing).
pub async fn start_service_with_l1_max_entry_size(max_entry_size_bytes: u32) -> TestService {
    let infra = shared_infra().await;
    let mut config = infra.config.clone();
    config.l1_max_entry_size_bytes = max_entry_size_bytes;
    let store = create_store(config, &shared_s3_client().await).await;

    let auth = Arc::new(AuthConfig::from_vars(Vec::<(String, String)>::new()));
    let auth_layer = AuthLayer::new(auth);

    let (addr, grpc_addr) = start_http_and_grpc(store, auth_layer).await;
    TestService { addr, grpc_addr }
}

/// Base [`Config`] pointing at the shared containers.
pub async fn base_config() -> Config {
    shared_infra().await.config.clone()
}

/// S3 client for the shared test backend.
///
/// Each call builds a fresh client: `#[tokio::test]` gives every test its own
/// runtime, and a client's pooled connections are driven by tasks on the runtime
/// that created them, so a client shared across tests fails with "dispatch task
/// is gone" once the first test's runtime shuts down.
pub async fn shared_s3_client() -> S3Client {
    build_s3_client(&shared_infra().await.s3.endpoint_url).await
}

/// Get a Redis connection manager for direct tracker testing.
pub async fn redis_connection() -> redis::aio::ConnectionManager {
    let infra = shared_infra().await;
    let client = redis::Client::open(infra.redis.url.as_str()).unwrap();
    redis::aio::ConnectionManager::new(client).await.unwrap()
}

/// Build an [`L2Cache`](cambiumdb_server::store::l2::L2Cache) on the shared Redis, for
/// driving the cache tier directly.
pub async fn l2_cache() -> cambiumdb_server::store::l2::L2Cache {
    cambiumdb_server::store::l2::L2Cache::new(&shared_infra().await.redis.url)
        .await
        .unwrap()
}

pub fn client() -> reqwest::Client {
    reqwest::Client::new()
}

// ---------------------------------------------------------------------------
// Prometheus text exposition format parser
// ---------------------------------------------------------------------------

/// A parsed Prometheus metric line: `name{label="value",...} 123.45`
#[derive(Debug)]
pub struct MetricSample {
    pub name: String,
    pub labels: std::collections::HashMap<String, String>,
    pub value: f64,
}

/// Parse Prometheus text exposition format into metric samples.
/// Skips comment lines (`#`) and blank lines.
pub fn parse_prometheus_text(text: &str) -> Vec<MetricSample> {
    let mut samples = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(sample) = parse_metric_line(line) {
            samples.push(sample);
        }
    }
    samples
}

fn parse_metric_line(line: &str) -> Option<MetricSample> {
    let (name_and_labels, value_str) = line.rsplit_once(' ')?;
    let value: f64 = value_str.parse().ok()?;

    if let Some(brace_start) = name_and_labels.find('{') {
        let name = name_and_labels[..brace_start].to_string();
        let labels_str = name_and_labels[brace_start + 1..].strip_suffix('}')?;
        let labels = parse_labels(labels_str);
        Some(MetricSample {
            name,
            labels,
            value,
        })
    } else {
        Some(MetricSample {
            name: name_and_labels.to_string(),
            labels: std::collections::HashMap::new(),
            value,
        })
    }
}

fn parse_labels(s: &str) -> std::collections::HashMap<String, String> {
    let mut labels = std::collections::HashMap::new();
    if s.is_empty() {
        return labels;
    }
    // Simple state-machine parser for key="value" pairs
    let mut rest = s;
    while !rest.is_empty() {
        let eq = match rest.find('=') {
            Some(i) => i,
            None => break,
        };
        let key = rest[..eq].trim().to_string();
        rest = &rest[eq + 1..];
        // Expect opening quote
        if !rest.starts_with('"') {
            break;
        }
        rest = &rest[1..];
        // Find closing quote (handle escaped quotes)
        let mut value = String::new();
        let mut chars = rest.chars();
        loop {
            match chars.next() {
                Some('\\') => {
                    if let Some(c) = chars.next() {
                        value.push(c);
                    }
                }
                Some('"') => break,
                Some(c) => value.push(c),
                None => break,
            }
        }
        rest = chars.as_str();
        labels.insert(key, value);
        // Skip comma separator
        rest = rest.trim_start_matches(',');
    }
    labels
}

/// Extract samples matching a metric name prefix.
pub fn find_metrics<'a>(samples: &'a [MetricSample], name: &str) -> Vec<&'a MetricSample> {
    samples.iter().filter(|s| s.name == name).collect()
}
