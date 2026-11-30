//! **L3 — S3 durable store** (source of truth).
//!
//! The slowest tier (~50 ms), but the only one that survives restarts. All other
//! tiers (L1, L2) are caches that can be fully rebuilt from L3.
//!
//! On failure: S3 errors are propagated as `StoreError::S3` and surfaced to the
//! caller. There is no fallback beyond L3.

use super::frame::{self, FrameError, FORMAT_KEY, FORMAT_V1};
use super::types::{Object, ObjectMeta};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client;
use bytes::Bytes;
use std::collections::HashMap;

#[derive(Debug, thiserror::Error)]
pub enum L3Error {
    #[error("S3 SDK error: {0}")]
    Sdk(#[from] aws_sdk_s3::Error),
    #[error("byte stream error: {0}")]
    ByteStream(String),
    /// A conditional write lost: the object already exists (`IfAbsent`) or its ETag
    /// no longer matches (`IfMatch`).
    #[error("S3 precondition failed")]
    PreconditionFailed,
    /// The object is marked framed (`cambiumdb-format: 1`) but its body is not a
    /// valid frame, or its `cambiumdb-format` value is unknown.
    #[error("stored object {path} has a malformed CambiumDB frame: {reason}")]
    CorruptFrame { path: String, reason: FrameError },
}

/// Precondition for [`L3Store::put_conditional`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutCondition {
    /// `If-None-Match: *` — succeed only if the key does not exist.
    IfAbsent,
    /// `If-Match: <etag>` — succeed only if the current ETag equals this value.
    IfMatch(String),
}

/// Result of [`L3Store::head`]: object metadata plus the ETag used for `IfMatch`.
#[derive(Debug, Clone)]
pub struct L3Head {
    pub meta: ObjectMeta,
    pub etag: String,
    /// The `cambiumdb-commit-id` of the put that wrote this object, if any.
    pub commit_id: Option<String>,
}

/// S3 metadata key holding the id of the commit attempt that wrote the object.
const COMMIT_ID_KEY: &str = "cambiumdb-commit-id";

/// S3-backed durable store — the source of truth for all content.
///
/// All other tiers (L1, L2) are caches that can be rebuilt from L3. Metadata such as
/// version counters and content-type are stored as S3 custom metadata headers because
/// S3 doesn't natively track version counters or preserve content-type across get/put.
/// Cloning is cheap: the SDK client is reference-counted.
#[derive(Clone)]
pub struct L3Store {
    client: Client,
    bucket: String,
}

/// Parse version, content-type, and updated_at from S3 custom metadata headers.
/// Falls back to `fallback_content_type` (e.g. from the S3 response content-type header)
/// when the custom header is absent.
fn parse_s3_metadata(
    metadata: &HashMap<String, String>,
    fallback_content_type: Option<&str>,
) -> (u64, String, i64) {
    let version: u64 = metadata
        .get("cambiumdb-version")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let content_type = metadata
        .get("cambiumdb-content-type")
        .cloned()
        .or_else(|| fallback_content_type.map(|s| s.to_string()))
        .unwrap_or_else(|| "application/octet-stream".to_string());
    let updated_at: i64 = metadata
        .get("cambiumdb-updated-at")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    (version, content_type, updated_at)
}

/// Whether the object's body is framed (see [`frame`]): no marker means
/// unframed, [`FORMAT_V1`] means framed, and any other value is an error — a
/// format this build cannot decode must fail closed rather than be guessed at.
fn is_framed(metadata: &HashMap<String, String>) -> Result<bool, FrameError> {
    match metadata.get(FORMAT_KEY).map(String::as_str) {
        None => Ok(false),
        Some(FORMAT_V1) => Ok(true),
        Some(other) => Err(FrameError::UnknownFormat(other.to_string())),
    }
}

/// Map a frame error on `path` to [`L3Error::CorruptFrame`].
fn corrupt(path: &str) -> impl FnOnce(FrameError) -> L3Error + '_ {
    move |reason| L3Error::CorruptFrame {
        path: path.to_string(),
        reason,
    }
}

/// Content size of an object stored as `stored_size` bytes.
fn reported_size(metadata: &HashMap<String, String>, stored_size: u64) -> Result<u64, FrameError> {
    Ok(if is_framed(metadata)? {
        frame::content_size(stored_size)
    } else {
        stored_size
    })
}

/// Custom metadata headers written with every object, including the
/// `cambiumdb-format` marker: every body this store writes is framed.
fn build_put_metadata(meta: &ObjectMeta) -> HashMap<String, String> {
    let mut metadata = HashMap::with_capacity(4);
    metadata.insert(FORMAT_KEY.to_string(), FORMAT_V1.to_string());
    metadata.insert("cambiumdb-version".to_string(), meta.version.to_string());
    metadata.insert(
        "cambiumdb-content-type".to_string(),
        meta.content_type.clone(),
    );
    metadata.insert(
        "cambiumdb-updated-at".to_string(),
        meta.updated_at.to_string(),
    );
    metadata
}

/// True for the two ways S3 reports a lost conditional write: HTTP 412, or HTTP 409
/// `ConditionalRequestConflict` (concurrent conditional writes to one key).
pub fn is_precondition_failure(status: u16, code: Option<&str>) -> bool {
    status == 412 || (status == 409 && code == Some("ConditionalRequestConflict"))
}

/// A client's endpoint, as read from its config's `Debug` output by
/// [`configured_endpoint`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfiguredEndpoint {
    /// No custom endpoint: the SDK resolves AWS's own.
    Default,
    /// A custom endpoint URL.
    Custom(String),
    /// The output mentions an endpoint URL in a form this parser does not know
    /// (an SDK change), so the endpoint is unknown.
    Unrecognised,
}

/// Read the custom endpoint URL from an S3 client config's `Debug` output.
///
/// The SDK has no getter for it (it lives in a crate-private config layer). A
/// set endpoint appears as `Set(EndpointUrl("<url>"))` and an unset one as
/// `ExplicitlyUnset("aws_types::endpoint_config::EndpointUrl")`; any other
/// mention of `EndpointUrl` is [`ConfiguredEndpoint::Unrecognised`] rather than
/// a guess. Unit tests pin this format against real clients.
pub fn configured_endpoint(config_debug: &str) -> ConfiguredEndpoint {
    const SET: &str = "Set(EndpointUrl(\"";
    const UNSET: &str = "ExplicitlyUnset(\"aws_types::endpoint_config::EndpointUrl\")";
    if let Some(found) = config_debug.find(SET) {
        let start = found + SET.len();
        return match config_debug[start..].find("\")") {
            Some(len) => ConfiguredEndpoint::Custom(config_debug[start..start + len].to_string()),
            None => ConfiguredEndpoint::Unrecognised,
        };
    }
    if config_debug.replace(UNSET, "").contains("EndpointUrl") {
        ConfiguredEndpoint::Unrecognised
    } else {
        ConfiguredEndpoint::Default
    }
}

impl L3Store {
    /// Build an S3 client from the default AWS credential chain (env vars, instance
    /// profile, etc.). `endpoint` points at an S3-compatible store (MinIO, Garage,
    /// R2, ...); `force_path_style` is needed by most self-hosted ones.
    pub async fn new(
        bucket: &str,
        region: &str,
        endpoint: Option<&str>,
        force_path_style: bool,
    ) -> Self {
        let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new(region.to_string()))
            .load()
            .await;
        let mut builder = aws_sdk_s3::config::Builder::from(&sdk_config);
        if let Some(endpoint) = endpoint {
            builder = builder.endpoint_url(endpoint);
        }
        builder = builder.force_path_style(force_path_style);
        let client = Client::from_conf(builder.build());
        Self {
            client,
            bucket: bucket.to_string(),
        }
    }

    /// Create with an existing S3 client (e.g. tests pointing at a container).
    pub fn with_client(client: Client, bucket: String) -> Self {
        Self { client, bucket }
    }

    /// Identifies the backend this store writes to: `(endpoint, bucket)`, with
    /// `"aws-default"` as the endpoint when the client has no custom endpoint URL.
    /// `None` when the endpoint cannot be read (see [`configured_endpoint`]).
    pub fn backend_id(&self) -> Option<(String, String)> {
        let endpoint = match configured_endpoint(&format!("{:?}", self.client.config())) {
            ConfiguredEndpoint::Default => "aws-default".to_string(),
            ConfiguredEndpoint::Custom(url) => url,
            ConfiguredEndpoint::Unrecognised => return None,
        };
        Some((endpoint, self.bucket.clone()))
    }

    /// Fetch an object and its custom metadata (`cambiumdb-version`, `cambiumdb-content-type`,
    /// `cambiumdb-updated-at`). These headers are the only reliable way to recover version
    /// and content-type since S3 doesn't track them natively.
    /// A framed body (`cambiumdb-format: 1`) is returned without its frame; an
    /// unframed one is returned as-is. A malformed frame or an unknown format is
    /// [`L3Error::CorruptFrame`].
    pub async fn get(&self, path: &str) -> Result<Option<Object>, L3Error> {
        let result = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(path)
            .send()
            .await;

        match result {
            Ok(output) => {
                let empty = HashMap::new();
                let metadata = output.metadata().unwrap_or(&empty);
                let (version, content_type, updated_at) =
                    parse_s3_metadata(metadata, output.content_type());

                let framed = is_framed(metadata).map_err(corrupt(path))?;
                let stored = output
                    .body
                    .collect()
                    .await
                    .map_err(|e| L3Error::ByteStream(e.to_string()))?
                    .into_bytes();
                let body = if framed {
                    frame::decode(stored).map_err(corrupt(path))?
                } else {
                    stored
                };
                let size = body.len() as u64;

                Ok(Some(Object {
                    content: body,
                    meta: ObjectMeta {
                        path: path.to_string(),
                        content_type,
                        version,
                        updated_at,
                        size,
                    },
                }))
            }
            Err(sdk_err) => {
                // Check if it's a NoSuchKey error
                if let aws_sdk_s3::error::SdkError::ServiceError(ref service_err) = sdk_err {
                    if service_err.err().is_no_such_key() {
                        return Ok(None);
                    }
                }
                Err(L3Error::Sdk(sdk_err.into()))
            }
        }
    }

    /// Store an object with custom metadata headers (`cambiumdb-version`, `cambiumdb-content-type`,
    /// `cambiumdb-updated-at`) so they can be recovered on subsequent reads.
    /// The body is stored framed with a fresh nonce (see [`frame`]).
    pub async fn put(&self, path: &str, content: &Bytes, meta: &ObjectMeta) -> Result<(), L3Error> {
        let metadata = build_put_metadata(meta);

        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(path)
            .body(ByteStream::from(frame::encode(content)))
            .content_type(&meta.content_type)
            .set_metadata(Some(metadata))
            .send()
            .await
            .map_err(|e| -> aws_sdk_s3::Error { e.into() })?;

        Ok(())
    }

    /// Write an object only if `cond` holds, returning the new ETag (unique per
    /// call, because the body is framed with a fresh nonce; see [`frame`]). A lost race
    /// surfaces as [`L3Error::PreconditionFailed`]. This is the commit point for writes.
    /// `commit_id` is stored as `cambiumdb-commit-id` so a writer can recognise its own
    /// write after an ambiguous outcome (see [`L3Head::commit_id`]).
    pub async fn put_conditional(
        &self,
        path: &str,
        content: &Bytes,
        meta: &ObjectMeta,
        cond: PutCondition,
        commit_id: &str,
    ) -> Result<String, L3Error> {
        let mut metadata = build_put_metadata(meta);
        metadata.insert(COMMIT_ID_KEY.to_string(), commit_id.to_string());
        let mut req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(path)
            .body(ByteStream::from(frame::encode(content)))
            .content_type(&meta.content_type)
            .set_metadata(Some(metadata));
        req = match cond {
            PutCondition::IfAbsent => req.if_none_match("*"),
            PutCondition::IfMatch(etag) => req.if_match(etag),
        };

        match req.send().await {
            Ok(output) => Ok(output.e_tag().unwrap_or_default().to_string()),
            Err(sdk_err) => {
                if let aws_sdk_s3::error::SdkError::ServiceError(ref service_err) = sdk_err {
                    let status = service_err.raw().status().as_u16();
                    let code = aws_sdk_s3::error::ProvideErrorMetadata::code(service_err.err());
                    if is_precondition_failure(status, code) {
                        return Err(L3Error::PreconditionFailed);
                    }
                }
                Err(L3Error::Sdk(sdk_err.into()))
            }
        }
    }

    /// HeadObject returning metadata plus the ETag, or `None` if the key is absent.
    pub async fn head(&self, path: &str) -> Result<Option<L3Head>, L3Error> {
        let result = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(path)
            .send()
            .await;

        match result {
            Ok(output) => {
                let empty = HashMap::new();
                let metadata = output.metadata().unwrap_or(&empty);
                let (version, content_type, updated_at) =
                    parse_s3_metadata(metadata, output.content_type());
                let size = reported_size(metadata, output.content_length().unwrap_or(0) as u64)
                    .map_err(corrupt(path))?;
                Ok(Some(L3Head {
                    meta: ObjectMeta {
                        path: path.to_string(),
                        content_type,
                        version,
                        updated_at,
                        size,
                    },
                    etag: output.e_tag().unwrap_or_default().to_string(),
                    commit_id: metadata.get(COMMIT_ID_KEY).cloned(),
                }))
            }
            Err(sdk_err) => {
                if let aws_sdk_s3::error::SdkError::ServiceError(ref service_err) = sdk_err {
                    if service_err.err().is_not_found() {
                        return Ok(None);
                    }
                }
                Err(L3Error::Sdk(sdk_err.into()))
            }
        }
    }

    /// Check S3 bucket reachability via HeadBucket.
    pub async fn health_check(&self) -> Result<(), L3Error> {
        self.client
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|e| -> aws_sdk_s3::Error { e.into() })?;
        Ok(())
    }

    pub async fn delete(&self, path: &str) -> Result<(), L3Error> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(path)
            .send()
            .await
            .map_err(|e| -> aws_sdk_s3::Error { e.into() })?;

        Ok(())
    }

    /// Check if an object exists via S3 HeadObject. Returns metadata if found.
    pub async fn exists(&self, path: &str) -> Result<Option<ObjectMeta>, L3Error> {
        let result = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(path)
            .send()
            .await;

        match result {
            Ok(output) => {
                let empty = HashMap::new();
                let metadata = output.metadata().unwrap_or(&empty);
                let (version, content_type, updated_at) =
                    parse_s3_metadata(metadata, output.content_type());
                let size = reported_size(metadata, output.content_length().unwrap_or(0) as u64)
                    .map_err(corrupt(path))?;

                Ok(Some(ObjectMeta {
                    path: path.to_string(),
                    content_type,
                    version,
                    updated_at,
                    size,
                }))
            }
            Err(sdk_err) => {
                // Check if it's a NotFound error
                if let aws_sdk_s3::error::SdkError::ServiceError(ref service_err) = sdk_err {
                    if service_err.err().is_not_found() {
                        return Ok(None);
                    }
                }
                Err(L3Error::Sdk(sdk_err.into()))
            }
        }
    }

    /// List objects by prefix via S3 ListObjectsV2.
    ///
    /// `content_type`, `version`, and `updated_at` are zeroed in the returned metadata
    /// because ListObjectsV2 only returns key + size — not custom metadata. Callers that
    /// need full metadata must issue individual `get()` or `exists()` calls.
    ///
    /// Without metadata the frame marker is invisible too, so every size is reported
    /// as a framed content size: an unframed (legacy) object shows up to
    /// [`frame::FRAME_LEN`] bytes short here until its next write frames it.
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, L3Error> {
        let mut objects = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix);

            if let Some(token) = continuation_token.take() {
                req = req.continuation_token(token);
            }

            let output = req
                .send()
                .await
                .map_err(|e| -> aws_sdk_s3::Error { e.into() })?;

            for obj in output.contents() {
                let key = obj.key().unwrap_or_default().to_string();
                let size = frame::content_size(obj.size().unwrap_or(0) as u64);

                objects.push(ObjectMeta {
                    path: key,
                    content_type: String::new(),
                    version: 0,
                    updated_at: 0,
                    size,
                });
            }

            if output.is_truncated() == Some(true) {
                continuation_token = output.next_continuation_token().map(|s| s.to_string());
            } else {
                break;
            }
        }

        Ok(objects)
    }
}
