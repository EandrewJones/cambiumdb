//! Service configuration, loaded from `CAMBIUMDB_`-prefixed environment
//! variables via [`envy`].
//!
//! Every field maps to `CAMBIUMDB_<FIELD_NAME>`, e.g. `redis_url` ←
//! `CAMBIUMDB_REDIS_URL`. Required env vars (service exits immediately if any
//! are missing): `CAMBIUMDB_REDIS_URL`, `CAMBIUMDB_S3_BUCKET`, `CAMBIUMDB_S3_REGION`,
//! `CAMBIUMDB_AUTH_CLIENTS`.

use serde::Deserialize;

/// Prefix shared by every CambiumDB environment variable.
pub const ENV_PREFIX: &str = "CAMBIUMDB_";

/// Env vars that must be set — the service refuses to start without them.
const REQUIRED_ENV_VARS: &[&str] = &[
    "CAMBIUMDB_REDIS_URL",
    "CAMBIUMDB_S3_BUCKET",
    "CAMBIUMDB_S3_REGION",
    "CAMBIUMDB_AUTH_CLIENTS",
];

/// Check that all required env vars are present. Returns the names of any that
/// are missing so the operator can fix them all in one pass.
pub fn validate_env() -> Result<(), Vec<&'static str>> {
    let missing: Vec<&str> = REQUIRED_ENV_VARS
        .iter()
        .filter(|v| std::env::var(v).is_err())
        .copied()
        .collect();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing)
    }
}

impl Config {
    /// Load configuration from the process environment (`CAMBIUMDB_*` vars).
    pub fn from_env() -> Result<Self, envy::Error> {
        envy::prefixed(ENV_PREFIX).from_env()
    }

    /// Load configuration from an explicit set of `(name, value)` pairs.
    /// Names must include the `CAMBIUMDB_` prefix. Useful in tests.
    pub fn from_vars<I>(vars: I) -> Result<Self, envy::Error>
    where
        I: IntoIterator<Item = (String, String)>,
    {
        envy::prefixed(ENV_PREFIX).from_iter(vars)
    }
}

/// Transport mode for the server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TransportMode {
    Http,
    Grpc,
    #[default]
    Both,
}

/// Where client API keys named by each policy's `key_env` are resolved from.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthKeySource {
    /// Read each key from the process environment (default).
    #[default]
    Env,
    /// Read each key from AWS SSM Parameter Store at
    /// `{auth_ssm_prefix}{key_env}`. Requires the `aws-ssm` cargo feature.
    AwsSsm,
}

/// Service configuration loaded from `CAMBIUMDB_`-prefixed environment variables.
///
/// `envy` maps `CAMBIUMDB_SCREAMING_SNAKE_CASE` env vars to these `snake_case`
/// fields — e.g. `CAMBIUMDB_REDIS_URL` → `redis_url`. Use [`Config::from_env`]
/// rather than calling `envy` directly so the prefix is applied.
///
/// Required env vars (no defaults — service fails fast if missing):
/// - `CAMBIUMDB_REDIS_URL`
/// - `CAMBIUMDB_S3_BUCKET`
/// - `CAMBIUMDB_S3_REGION`
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub redis_url: String,
    pub s3_bucket: String,
    pub s3_region: String,
    /// Custom S3 endpoint for S3-compatible stores (MinIO, Garage, R2, ...).
    /// When unset, the AWS SDK default (including `AWS_ENDPOINT_URL`) applies.
    #[serde(default)]
    pub s3_endpoint: Option<String>,
    /// Use path-style addressing (`endpoint/bucket/key`). Most self-hosted
    /// S3-compatible stores (MinIO, Garage) need this.
    #[serde(default)]
    pub s3_force_path_style: bool,
    /// Where client API keys are resolved from. See [`AuthKeySource`].
    #[serde(default)]
    pub auth_key_source: AuthKeySource,
    /// SSM path prefix used when `auth_key_source = aws-ssm`.
    #[serde(default = "default_auth_ssm_prefix")]
    pub auth_ssm_prefix: String,
    #[serde(default = "default_http_port")]
    pub http_port: u16,
    #[serde(default = "default_grpc_port")]
    pub grpc_port: u16,
    /// Maximum in-process (L1) cache size in megabytes. Moka evicts by weight
    /// when this cap is reached.
    #[serde(default = "default_l1_max_size_mb")]
    pub l1_max_size_mb: u64,
    /// TTL for L1 (in-process moka) entries. Kept short (default 10 s) because
    /// L1 is per-instance and cannot be invalidated externally except via pub/sub.
    #[serde(default = "default_l1_default_ttl_seconds")]
    pub l1_default_ttl_seconds: u64,
    /// TTL for L2 (Redis) entries. This is the "global" cache TTL shared across
    /// all instances. Defaults to 1 hour.
    #[serde(default = "default_ttl_seconds")]
    pub default_ttl_seconds: u64,
    /// How often the write-behind flush worker wakes up to push buffered writes
    /// to S3.
    #[serde(default = "default_flush_interval_seconds")]
    pub flush_interval_seconds: u64,
    /// Maximum number of entries per flush batch sent to S3.
    #[serde(default = "default_flush_batch_size")]
    pub flush_batch_size: usize,
    /// Maximum number of concurrent S3 PUT operations within a single flush
    /// batch. Higher values improve flush throughput at the cost of more
    /// concurrent S3 connections.
    #[serde(default = "default_flush_max_concurrent_puts")]
    pub flush_max_concurrent_puts: usize,
    #[serde(default)]
    pub transport: TransportMode,
    /// When enabled, `list()` queries a Redis sorted-set index instead of S3
    /// `ListObjectsV2`, which is significantly faster.
    #[serde(default = "default_true")]
    pub metadata_index_enabled: bool,
    /// Automatically LZ4-compress text and JSON content before storing in L2.
    #[serde(default = "default_true")]
    pub auto_compress_text: bool,
    /// Enable Redis pub/sub for cross-instance L1 cache invalidation.
    #[serde(default = "default_true")]
    pub pubsub_enabled: bool,
    /// Maximum number of entries the dead-letter queue (DLQ) will retain.
    /// Oldest entries are trimmed when this limit is exceeded.
    #[serde(default = "default_dlq_max_size")]
    pub dlq_max_size: usize,
    /// Hard cap on write payload size. Keep it below your Redis provider's
    /// maximum request size; many managed Redis offerings cap requests at 10 MB.
    #[serde(default = "default_max_content_size_bytes")]
    pub max_content_size_bytes: u32,

    // --- Write frequency detection ---
    /// Sliding window duration (seconds) for write frequency tracking.
    /// A Redis counter per path accumulates writes within this window;
    /// after it expires (no writes), the path reverts to Normal profile.
    #[serde(default = "default_write_freq_window_seconds")]
    pub write_freq_window_seconds: u64,
    /// Cluster-wide write count within the window that triggers Hot
    /// classification.
    #[serde(default = "default_write_freq_hot_threshold")]
    pub write_freq_hot_threshold: u32,
    /// L2 (Redis) TTL applied to entries classified as Hot. Shorter than
    /// the default to reduce Redis memory usage for high-churn content.
    #[serde(default = "default_write_freq_hot_ttl_seconds")]
    pub write_freq_hot_ttl_seconds: u64,

    // --- L1 size admission ---
    /// Maximum entry size (bytes) admitted to L1. Entries larger than this
    /// skip L1 on both write and read-backfill to prevent large ephemeral
    /// content from evicting smaller stable entries.
    #[serde(default = "default_l1_max_entry_size_bytes")]
    pub l1_max_entry_size_bytes: u32,
}

fn default_http_port() -> u16 {
    8080
}
fn default_grpc_port() -> u16 {
    50051
}
fn default_l1_max_size_mb() -> u64 {
    256
}
fn default_l1_default_ttl_seconds() -> u64 {
    10
}
fn default_ttl_seconds() -> u64 {
    3600
}
fn default_flush_interval_seconds() -> u64 {
    5
}
fn default_flush_batch_size() -> usize {
    50
}
fn default_flush_max_concurrent_puts() -> usize {
    8
}
fn default_auth_ssm_prefix() -> String {
    "/cambiumdb/".to_string()
}
fn default_true() -> bool {
    true
}
fn default_dlq_max_size() -> usize {
    1000
}
fn default_max_content_size_bytes() -> u32 {
    9 * 1024 * 1024 // 9 MB — headroom under common 10 MB managed-Redis request limits
}
fn default_write_freq_window_seconds() -> u64 {
    60
}
fn default_write_freq_hot_threshold() -> u32 {
    10
}
fn default_write_freq_hot_ttl_seconds() -> u64 {
    120
}
fn default_l1_max_entry_size_bytes() -> u32 {
    512 * 1024 // 512 KB
}
