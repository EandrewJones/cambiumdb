//! CambiumDB server entry point.
//!
//! `main()` is intentionally **synchronous**: optional integrations (e.g.
//! Sentry) hold guards that must outlive the Tokio runtime so in-flight events
//! are flushed on shutdown. We therefore build the runtime manually and call
//! `block_on` rather than using `#[tokio::main]`.
//!
//! ## Startup sequence
//!
//! 1. Initialize structured logging (`RUST_LOG` controls the filter).
//! 2. Load [`Config`](cambiumdb_server::config::Config) from `CAMBIUMDB_*` env vars.
//! 3. With the `sentry` feature, initialize Sentry if `SENTRY_DSN` is set.
//! 4. Build the Tokio runtime and enter the async entry point.
//! 5. Create the [`Store`](cambiumdb_server::store::Store) (connects to Redis and S3,
//!    spawns the flush worker).
//! 6. Resolve client API keys and start HTTP and/or gRPC transports.

use cambiumdb_server::auth::policy::{AuthConfig, EnvSecretResolver, SecretResolver};
use cambiumdb_server::auth::AuthLayer;
use cambiumdb_server::config::{self, AuthKeySource, Config, TransportMode};
use cambiumdb_server::store::Store;
use cambiumdb_server::transport;
use std::sync::Arc;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install the rustls crypto provider before anything uses TLS (Redis, S3).
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("failed to install rustls crypto provider");

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let registry = tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_target(false));
    #[cfg(feature = "sentry")]
    let registry = registry.with(sentry::integrations::tracing::layer());
    registry.init();

    // Validate required env vars upfront — report *all* missing vars at once.
    if let Err(missing) = config::validate_env() {
        for var in &missing {
            tracing::error!(var, "required environment variable is not set");
        }
        std::process::exit(1);
    }

    let config = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "failed to load config from environment");
            std::process::exit(1);
        }
    };

    #[cfg(feature = "sentry")]
    let _sentry_guard = init_sentry();

    let result = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async_main(config));

    if let Err(ref e) = result {
        tracing::error!(error = %e, "cambiumdb exited with error");
    }

    result
}

/// Initialize Sentry from the standard `SENTRY_DSN`, `SENTRY_ENVIRONMENT` and
/// `SENTRY_RELEASE` env vars, plus `SENTRY_TRACES_SAMPLE_RATE` (default 0.2).
/// Returns `None` (Sentry disabled) when `SENTRY_DSN` is unset.
#[cfg(feature = "sentry")]
fn init_sentry() -> Option<sentry::ClientInitGuard> {
    let dsn = std::env::var("SENTRY_DSN").ok().filter(|d| !d.is_empty())?;
    let traces_sample_rate = std::env::var("SENTRY_TRACES_SAMPLE_RATE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.2);
    Some(sentry::init((
        dsn,
        sentry::ClientOptions {
            release: sentry::release_name!(),
            traces_sample_rate,
            enable_logs: true,
            ..Default::default()
        },
    )))
}

/// Build the resolver that turns each policy's `key_env` into a raw API key.
async fn secret_resolver(
    config: &Config,
) -> Result<Box<dyn SecretResolver>, Box<dyn std::error::Error>> {
    match config.auth_key_source {
        AuthKeySource::Env => Ok(Box::new(EnvSecretResolver)),
        #[cfg(feature = "aws-ssm")]
        AuthKeySource::AwsSsm => {
            let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
            let client = aws_sdk_ssm::Client::new(&aws_config);
            Ok(Box::new(
                cambiumdb_server::auth::policy::AwsSsmResolver::new(
                    client,
                    config.auth_ssm_prefix.clone(),
                ),
            ))
        }
        #[cfg(not(feature = "aws-ssm"))]
        AuthKeySource::AwsSsm => Err(
            "CAMBIUMDB_AUTH_KEY_SOURCE=aws-ssm requires building with the `aws-ssm` feature".into(),
        ),
    }
}

async fn async_main(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let auth_json = std::env::var("CAMBIUMDB_AUTH_CLIENTS")
        .map_err(|_| "CAMBIUMDB_AUTH_CLIENTS env var is required")?;
    let policies = cambiumdb_server::auth::policy::parse_client_policies(&auth_json)?;
    let resolver = secret_resolver(&config).await?;
    let auth = Arc::new(AuthConfig::from_resolver(&policies, resolver.as_ref()).await);
    if auth.is_empty() {
        tracing::warn!("no client API keys resolved; every authenticated request will be rejected");
    }
    let auth_layer = AuthLayer::new(auth);

    let store = Arc::new(Store::new(config.clone()).await?);

    tracing::info!(
        transport = ?config.transport,
        http_port = config.http_port,
        grpc_port = config.grpc_port,
        s3_bucket = %config.s3_bucket,
        s3_region = %config.s3_region,
        s3_endpoint = config.s3_endpoint.as_deref().unwrap_or("default"),
        l1_max_size_mb = config.l1_max_size_mb,
        l1_ttl_seconds = config.l1_default_ttl_seconds,
        l2_ttl_seconds = config.default_ttl_seconds,
        auto_compress = config.auto_compress_text,
        pubsub_enabled = config.pubsub_enabled,
        metadata_index = config.metadata_index_enabled,
        "cambiumdb started"
    );

    match config.transport {
        TransportMode::Http => {
            start_http(store, config.http_port, auth_layer).await?;
        }
        TransportMode::Grpc => {
            start_grpc(store, config.grpc_port, auth_layer).await?;
        }
        TransportMode::Both => {
            let grpc_store = store.clone();
            let grpc_port = config.grpc_port;
            let grpc_auth_layer = auth_layer.clone();
            tokio::spawn(async move {
                if let Err(e) = start_grpc(grpc_store, grpc_port, grpc_auth_layer).await {
                    tracing::error!(error = %e, "gRPC server failed");
                }
            });
            start_http(store, config.http_port, auth_layer).await?;
        }
    }

    Ok(())
}

async fn start_http(
    store: Arc<Store>,
    port: u16,
    auth_layer: AuthLayer,
) -> Result<(), Box<dyn std::error::Error>> {
    let app = transport::http::router(store, auth_layer);
    let addr = format!("0.0.0.0:{port}");
    tracing::info!("HTTP listening on port {port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn start_grpc(
    store: Arc<Store>,
    port: u16,
    auth_layer: AuthLayer,
) -> Result<(), Box<dyn std::error::Error>> {
    let addr = format!("0.0.0.0:{port}").parse()?;
    tracing::info!("gRPC listening on port {port}");
    let service = transport::grpc::GrpcService::new(store).into_server();

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<transport::grpc::proto::cambium_db_server::CambiumDbServer<
            transport::grpc::GrpcService,
        >>()
        .await;

    tonic::transport::Server::builder()
        .layer(transport::grpc::GrpcLogLayer)
        .layer(auth_layer)
        .add_service(health_service)
        .add_service(service)
        .serve(addr)
        .await?;
    Ok(())
}
