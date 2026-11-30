//! Client policy model and API key authentication.
//!
//! Policies are defined in the `CAMBIUMDB_AUTH_CLIENTS` environment variable as
//! a JSON array. Each entry names an env var holding the raw API key, plus
//! optional path prefixes and operation restrictions. At startup, raw keys are
//! SHA-256 hashed for constant-time lookup and never stored in plaintext.

use async_trait::async_trait;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

/// Per-client authorization policy parsed from `CAMBIUMDB_AUTH_CLIENTS` JSON.
#[derive(Debug, Clone, Deserialize)]
pub struct ClientPolicy {
    pub name: String,
    /// Name of the env var holding the raw API key (e.g. `"AUTH_KEY_AGENT"`).
    pub key_env: String,
    /// Path prefixes this client may access. Empty = all prefixes allowed.
    #[serde(default)]
    pub allowed_prefixes: Vec<String>,
    /// Maximum write payload size in bytes. `None` = no policy limit.
    pub max_write_size: Option<u64>,
    /// Operations this client may perform. Empty = all operations allowed.
    #[serde(default)]
    pub allowed_operations: Vec<String>,
    /// Reserved for future rate limiting. Not enforced yet.
    pub rate_limit_rps: Option<u32>,
}

impl ClientPolicy {
    /// Check whether `path` is allowed by this client's prefix list.
    ///
    /// Returns `true` if `allowed_prefixes` is empty (superuser) or if
    /// `path` starts with at least one of the allowed prefixes.
    pub fn is_path_allowed(&self, path: &str) -> bool {
        if self.allowed_prefixes.is_empty() {
            return true;
        }
        self.allowed_prefixes.iter().any(|p| path.starts_with(p))
    }

    /// Reject paths containing `..` to prevent traversal attacks.
    pub fn is_path_safe(path: &str) -> bool {
        !path.contains("..")
    }

    /// Check whether `operation` is allowed by this client's operation list.
    ///
    /// Returns `true` if `allowed_operations` is empty (all ops allowed) or
    /// if the operation appears in the list.
    pub fn is_operation_allowed(&self, operation: &str) -> bool {
        if self.allowed_operations.is_empty() {
            return true;
        }
        self.allowed_operations.iter().any(|o| o == operation)
    }
}

/// Subset of [`ClientPolicy`] inserted into request extensions after authentication.
///
/// Does not contain the key or key_env — only authorization-relevant fields.
#[derive(Debug, Clone)]
pub struct ClientContext {
    pub name: String,
    pub allowed_prefixes: Vec<String>,
    pub max_write_size: Option<u64>,
    pub allowed_operations: Vec<String>,
}

impl From<&ClientPolicy> for ClientContext {
    fn from(p: &ClientPolicy) -> Self {
        Self {
            name: p.name.clone(),
            allowed_prefixes: p.allowed_prefixes.clone(),
            max_write_size: p.max_write_size,
            allowed_operations: p.allowed_operations.clone(),
        }
    }
}

/// Parse `ClientPolicy` entries from a JSON string (the `CAMBIUMDB_AUTH_CLIENTS` env var).
pub fn parse_client_policies(json: &str) -> Result<Vec<ClientPolicy>, serde_json::Error> {
    serde_json::from_str(json)
}

/// Client authentication configuration.
///
/// Stores a map from SHA-256 key hashes to [`ClientPolicy`] for O(1) lookup.
pub struct AuthConfig {
    key_map: HashMap<String, ClientPolicy>,
}

impl AuthConfig {
    /// Load client config from environment.
    ///
    /// Reads `CAMBIUMDB_AUTH_CLIENTS` JSON env var. Each entry's `key_env` field
    /// names the env var holding the raw API key. The raw key is hashed for storage.
    ///
    /// # Errors
    ///
    /// Returns an error if `CAMBIUMDB_AUTH_CLIENTS` is not set or contains invalid JSON.
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let json = std::env::var("CAMBIUMDB_AUTH_CLIENTS")
            .map_err(|_| "CAMBIUMDB_AUTH_CLIENTS env var is required")?;
        let policies = parse_client_policies(&json)?;
        Ok(Self::from_client_policies(&policies))
    }

    /// Build from a slice of [`ClientPolicy`] entries, resolving each `key_env`
    /// from the process environment.
    pub fn from_client_policies(policies: &[ClientPolicy]) -> Self {
        Self::from_client_policies_with_env(policies, |name| std::env::var(name).ok())
    }

    /// Build from policies with a custom env var resolver (for testing).
    pub fn from_client_policies_with_env<F>(policies: &[ClientPolicy], env_fn: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut key_map = HashMap::new();
        for policy in policies {
            if let Some(raw_key) = env_fn(&policy.key_env) {
                let hash = hash_key(&raw_key);
                key_map.insert(hash, policy.clone());
            } else {
                tracing::warn!(
                    key_env = %policy.key_env,
                    client = %policy.name,
                    "env var not found for client key, skipping"
                );
            }
        }
        Self { key_map }
    }

    /// Build from policies by resolving each `key_env` through a [`SecretResolver`].
    ///
    /// Clients whose key is missing or fails to resolve are logged and skipped
    /// (the service still starts, but those clients can't authenticate).
    pub async fn from_resolver(policies: &[ClientPolicy], resolver: &dyn SecretResolver) -> Self {
        let mut key_map = HashMap::new();
        for policy in policies {
            match resolver.resolve(&policy.key_env).await {
                Ok(Some(raw_key)) => {
                    let hash = hash_key(&raw_key);
                    key_map.insert(hash, policy.clone());
                }
                Ok(None) => {
                    tracing::warn!(
                        key_env = %policy.key_env,
                        client = %policy.name,
                        "client key not found, skipping"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        key_env = %policy.key_env,
                        client = %policy.name,
                        error = %e,
                        "client key lookup failed, skipping"
                    );
                }
            }
        }
        Self { key_map }
    }

    /// Build an `AuthConfig` from an iterator of `(env_var_name, env_var_value)` pairs.
    ///
    /// Only entries whose key starts with `AUTH_KEY_` are considered. The client name
    /// is derived from the suffix (lowercased). This creates a default `ClientPolicy`
    /// with no prefix/operation restrictions (superuser).
    pub fn from_vars<I>(vars: I) -> Self
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut key_map = HashMap::new();
        for (key, value) in vars {
            if let Some(client_name) = key.strip_prefix("AUTH_KEY_") {
                let client_name = client_name.to_lowercase();
                let hash = hash_key(&value);
                key_map.insert(
                    hash,
                    ClientPolicy {
                        name: client_name,
                        key_env: key,
                        allowed_prefixes: vec![],
                        max_write_size: None,
                        allowed_operations: vec![],
                        rate_limit_rps: None,
                    },
                );
            }
        }
        Self { key_map }
    }

    /// Authenticate a raw API key. Returns the [`ClientPolicy`] if the key is valid.
    pub fn authenticate(&self, raw_key: &str) -> Option<&ClientPolicy> {
        let hash = hash_key(raw_key);
        self.key_map.get(&hash)
    }

    /// Returns `true` if no client keys are configured.
    pub fn is_empty(&self) -> bool {
        self.key_map.is_empty()
    }
}

/// Resolves the raw API key named by a policy's `key_env`.
///
/// Implement this to load keys from a secret manager. Built-in resolvers:
/// [`EnvSecretResolver`] (default) and, with the `aws-ssm` feature,
/// [`AwsSsmResolver`].
#[async_trait]
pub trait SecretResolver: Send + Sync {
    /// Return the raw key for `name`, `Ok(None)` if it does not exist, or
    /// `Err` if the lookup itself failed.
    async fn resolve(&self, name: &str) -> Result<Option<String>, String>;
}

/// Resolves keys from the process environment: `key_env` is the env var name.
pub struct EnvSecretResolver;

#[async_trait]
impl SecretResolver for EnvSecretResolver {
    async fn resolve(&self, name: &str) -> Result<Option<String>, String> {
        Ok(std::env::var(name).ok())
    }
}

/// Resolves keys from AWS SSM Parameter Store at `{prefix}{key_env}`, with
/// decryption enabled.
#[cfg(feature = "aws-ssm")]
pub struct AwsSsmResolver {
    client: aws_sdk_ssm::Client,
    prefix: String,
}

#[cfg(feature = "aws-ssm")]
impl AwsSsmResolver {
    pub fn new(client: aws_sdk_ssm::Client, prefix: impl Into<String>) -> Self {
        Self {
            client,
            prefix: prefix.into(),
        }
    }
}

#[cfg(feature = "aws-ssm")]
#[async_trait]
impl SecretResolver for AwsSsmResolver {
    async fn resolve(&self, name: &str) -> Result<Option<String>, String> {
        let param = format!("{}{}", self.prefix, name);
        match self
            .client
            .get_parameter()
            .name(&param)
            .with_decryption(true)
            .send()
            .await
        {
            Ok(output) => Ok(output.parameter().and_then(|p| p.value().map(String::from))),
            Err(e) => {
                // ParameterNotFound is not an error — just means the param doesn't exist
                if e.to_string().contains("ParameterNotFound") {
                    Ok(None)
                } else {
                    Err(format!("{param}: {e}"))
                }
            }
        }
    }
}

fn hash_key(key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    hex::encode(hasher.finalize())
}

/// Extract a bearer token from an `Authorization` header value.
///
/// Returns `Some(token)` if the header starts with `"Bearer "`, otherwise `None`.
pub fn extract_bearer_token(auth_header: &str) -> Option<&str> {
    auth_header.strip_prefix("Bearer ")
}
