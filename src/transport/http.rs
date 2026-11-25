//! HTTP transport layer (Axum).
//!
//! Provides a RESTful API over [`Store`]. Each handler extracts
//! parameters from headers/path/body, delegates to the store, and maps the
//! result to an HTTP response.
//!
//! ## Error handling — the `AppError` pattern
//!
//! Axum handlers return `Result<T, AppError>` where [`AppError`] wraps a
//! [`StoreError`]. Axum calls `IntoResponse` on the error variant, which maps
//! domain errors to HTTP status codes (404, 409, 413, etc.). This avoids
//! repeating status-code logic in every handler.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Extension, Json, Router,
};
use base64::Engine;
use metrics_exporter_prometheus::PrometheusHandle;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use utoipa::{IntoParams, OpenApi, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};

use tower_http::trace::TraceLayer;

use crate::auth::policy::{ClientContext, ClientPolicy};
use crate::auth::AuthLayer;
use crate::observability;
use crate::store::flush::DlqInfo;
use crate::store::types::{ReadOpts, WriteMode, WriteOpts};
use crate::store::{HealthStatus, Store, StoreError};

pub type SharedStore = Arc<Store>;

/// Application state shared across all handlers.
#[derive(Clone)]
pub struct AppState {
    pub store: SharedStore,
    pub metrics_handle: PrometheusHandle,
    pub max_content_size_bytes: u32,
}

// --- Typed response/request structs ---

#[derive(Serialize, ToSchema)]
struct VersionResponse {
    version: u64,
}

#[derive(Serialize, ToSchema)]
struct StatusResponse {
    status: String,
}

#[derive(Serialize, ToSchema)]
struct ErrorResponse {
    error: String,
}

#[derive(Serialize, ToSchema)]
struct ListContentResponse {
    objects: Vec<ListContentObject>,
}

#[derive(Serialize, ToSchema)]
struct ListContentObject {
    path: String,
    size: u64,
    content_type: String,
    version: u64,
    updated_at: i64,
}

#[derive(Serialize, ToSchema)]
struct BatchReadResponse {
    objects: Vec<BatchReadObject>,
}

#[derive(Serialize, ToSchema)]
struct BatchWriteResponse {
    results: Vec<BatchWriteResult>,
}

#[derive(Deserialize, IntoParams)]
struct ListQuery {
    prefix: String,
}

#[derive(Deserialize, ToSchema)]
struct PathsRequest {
    paths: Vec<String>,
}

#[derive(Deserialize, ToSchema)]
struct BatchReadRequest {
    paths: Vec<String>,
    #[serde(default)]
    no_cache: bool,
}

#[derive(Serialize, ToSchema)]
struct BatchReadObject {
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_at: Option<i64>,
    found: bool,
}

#[derive(Deserialize, ToSchema)]
struct BatchWriteRequest {
    writes: Vec<BatchWriteEntry>,
}

#[derive(Deserialize, ToSchema)]
struct BatchWriteEntry {
    path: String,
    /// Base64-encoded content
    content: String,
    content_type: String,
    /// Cache TTL in seconds (optional, falls back to global default)
    #[serde(default)]
    ttl_seconds: Option<u32>,
    /// Expected version for optimistic concurrency (optional)
    #[serde(default)]
    if_version: Option<u64>,
    /// Write mode: "write-through" (default) or "write-behind"
    #[serde(default)]
    write_mode: Option<String>,
}

#[derive(Serialize, ToSchema)]
struct BatchWriteResult {
    version: u64,
}

#[derive(Serialize, ToSchema)]
struct DlqStatusResponse {
    count: usize,
    entries: Vec<DlqInfo>,
}

#[derive(Serialize, ToSchema)]
struct DlqRetryResponse {
    retried: u64,
    failed: u64,
    skipped: u64,
}

// --- OpenAPI definition ---

#[derive(OpenApi)]
#[openapi(
    info(
        title = "GroveFS",
        version = "0.1.0",
        description = "Path-addressed object store with a tiered cache (in-process → Redis → S3)"
    ),
    tags(
        (name = "objects", description = "Object CRUD operations"),
        (name = "batch", description = "Batch read/write operations"),
        (name = "cache", description = "Cache management"),
        (name = "admin", description = "Admin operations"),
        (name = "ops", description = "Health and metrics"),
        (name = "debug", description = "Debug endpoints"),
    )
)]
struct ApiDoc;

/// Build the Axum router with auth applied as a Tower layer.
///
/// **Layer ordering matters**: Axum layers wrap bottom-up. With the `sentry`
/// feature, `SentryHttpLayer` (added last) executes *first* on each inbound
/// request, so every request gets a Sentry transaction before auth or handler
/// code runs.
pub fn router(store: SharedStore, auth_layer: AuthLayer) -> Router {
    let metrics_handle = observability::init_metrics();
    let max_content_size_bytes = store.max_content_size_bytes();
    let state = AppState {
        store,
        metrics_handle,
        max_content_size_bytes,
    };

    let api = OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(health))
        .routes(routes!(metrics))
        .routes(routes!(list_content))
        .routes(routes!(batch_read))
        .routes(routes!(batch_write))
        .routes(routes!(invalidate_content))
        .routes(routes!(warm_content))
        .routes(routes!(
            read_content,
            write_content,
            delete_content,
            head_content
        ))
        .routes(routes!(drain))
        .routes(routes!(dlq_status))
        .routes(routes!(dlq_retry));
    #[cfg(feature = "sentry")]
    let api = api.routes(routes!(sentry_test));
    let (router, spec) = api.split_for_parts();

    let router = router
        .route(
            "/api-docs/openapi.json",
            axum::routing::get(move || async move { Json(spec) }),
        )
        .layer(TraceLayer::new_for_http())
        .layer(auth_layer);
    #[cfg(feature = "sentry")]
    let router = router
        .layer(sentry::integrations::tower::SentryHttpLayer::new().enable_transaction())
        .layer(sentry::integrations::tower::NewSentryLayer::<
            axum::http::Request<axum::body::Body>,
        >::new_from_top());
    router.with_state(state)
}

// --- Handlers ---

#[utoipa::path(
    get,
    path = "/health",
    tag = "ops",
    responses(
        (status = 200, description = "Health check", body = HealthStatus),
    )
)]
async fn health(State(state): State<AppState>) -> Json<HealthStatus> {
    Json(state.store.health().await)
}

#[utoipa::path(
    get,
    path = "/metrics",
    tag = "ops",
    responses(
        (status = 200, description = "Prometheus metrics", content_type = "text/plain"),
    )
)]
async fn metrics(State(state): State<AppState>) -> String {
    state.metrics_handle.render()
}

#[utoipa::path(
    get,
    path = "/v1/objects/{*path}",
    tag = "objects",
    params(
        ("path" = String, Path, description = "Object path"),
        ("x-no-cache" = Option<String>, Header, description = "Set to \"true\" to bypass cache"),
        ("x-max-stale" = Option<u64>, Header, description = "Max stale age in seconds"),
    ),
    responses(
        (status = 200, description = "Content bytes", content_type = "application/octet-stream",
            headers(
                ("x-version" = u64, description = "Object version"),
                ("x-updated-at" = i64, description = "Last update timestamp (ms)"),
            )
        ),
        (status = 404, description = "Not found", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn read_content(
    State(state): State<AppState>,
    Path(path): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let opts = ReadOpts {
        no_cache: headers
            .get("x-no-cache")
            .and_then(|v| v.to_str().ok())
            .map(|v| v == "true")
            .unwrap_or(false),
        max_stale_seconds: headers
            .get("x-max-stale")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok()),
    };

    let start = Instant::now();
    let result = state.store.read(&path, &opts).await;
    let duration = start.elapsed().as_secs_f64();
    let status_label = if result.is_ok() { "200" } else { "404" };
    observability::record_request("http", "GET", status_label);
    observability::record_request_duration("http", "GET", status_label, duration);

    let obj = result?;

    let mut response_headers = HeaderMap::new();
    if let Ok(ct) = obj.meta.content_type.parse() {
        response_headers.insert("content-type", ct);
    }
    if let Ok(v) = obj.meta.version.to_string().parse() {
        response_headers.insert("x-version", v);
    }
    if let Ok(v) = obj.meta.updated_at.to_string().parse() {
        response_headers.insert("x-updated-at", v);
    }

    Ok((StatusCode::OK, response_headers, obj.content))
}

/// Write content by path. If a [`ClientContext`] is present (authenticated request),
/// the effective write size limit is `min(policy.max_write_size, request.x-max-size)`.
#[utoipa::path(
    put,
    path = "/v1/objects/{*path}",
    tag = "objects",
    params(
        ("path" = String, Path, description = "Object path"),
        ("x-ttl" = Option<u32>, Header, description = "Cache TTL in seconds"),
        ("x-max-size" = Option<u32>, Header, description = "Max payload size in bytes"),
        ("x-if-version" = Option<u64>, Header, description = "Expected version for optimistic concurrency"),
        ("x-write-mode" = Option<String>, Header, description = "Write mode: \"write-through\" (default) or \"write-behind\""),
    ),
    request_body(content_type = "application/octet-stream", content = Vec<u8>, description = "Raw content bytes"),
    responses(
        (status = 200, description = "Written successfully", body = VersionResponse),
        (status = 409, description = "Version conflict", body = ErrorResponse),
        (status = 413, description = "Payload too large", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn write_content(
    State(state): State<AppState>,
    Path(path): Path<String>,
    client_ctx: Option<Extension<ClientContext>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<VersionResponse>), AppError> {
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    let ttl_seconds = headers
        .get("x-ttl")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());

    let request_max_size: Option<u32> = headers
        .get("x-max-size")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());

    let if_version = headers
        .get("x-if-version")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());

    let write_mode = headers
        .get("x-write-mode")
        .and_then(|v| v.to_str().ok())
        .map(|v| match v {
            "write-behind" => WriteMode::WriteBehind,
            _ => WriteMode::WriteThrough,
        })
        .unwrap_or(WriteMode::WriteThrough);

    // Effective limit = min(global, policy max_write_size, request x-max-size)
    let max_size_bytes = effective_max_size(
        state.max_content_size_bytes,
        client_ctx.as_ref().and_then(|c| c.max_write_size),
        request_max_size,
    );

    let opts = WriteOpts {
        content_type,
        ttl_seconds,
        max_size_bytes,
        if_version,
        write_mode,
    };

    let mode_label = match opts.write_mode {
        WriteMode::WriteBehind => "behind",
        WriteMode::WriteThrough => "through",
    };
    let start = Instant::now();
    let result = state.store.write(&path, body, &opts).await;
    let duration = start.elapsed().as_secs_f64();
    let status_label = if result.is_ok() { "200" } else { "500" };
    observability::record_request("http", "PUT", status_label);
    observability::record_write_duration("http", mode_label, status_label, duration);

    let version = result?;
    Ok((StatusCode::OK, Json(VersionResponse { version })))
}

#[utoipa::path(
    delete,
    path = "/v1/objects/{*path}",
    tag = "objects",
    params(("path" = String, Path, description = "Object path")),
    responses(
        (status = 204, description = "Deleted"),
        (status = 404, description = "Not found", body = ErrorResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn delete_content(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    state.store.delete(&path).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    head,
    path = "/v1/objects/{*path}",
    tag = "objects",
    params(("path" = String, Path, description = "Object path")),
    responses(
        (status = 200, description = "Object metadata in headers",
            headers(
                ("content-type" = String, description = "Content MIME type"),
                ("x-version" = u64, description = "Object version"),
                ("content-length" = u64, description = "Content size in bytes"),
                ("x-updated-at" = i64, description = "Last update timestamp (ms)"),
            )
        ),
        (status = 404, description = "Not found", body = ErrorResponse),
    )
)]
async fn head_content(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let meta = state
        .store
        .exists(&path)
        .await?
        .ok_or(AppError(StoreError::NotFound))?;

    let mut response_headers = HeaderMap::new();
    if let Ok(ct) = meta.content_type.parse() {
        response_headers.insert("content-type", ct);
    }
    if let Ok(v) = meta.version.to_string().parse() {
        response_headers.insert("x-version", v);
    }
    if let Ok(v) = meta.size.to_string().parse() {
        response_headers.insert("content-length", v);
    }
    if let Ok(v) = meta.updated_at.to_string().parse() {
        response_headers.insert("x-updated-at", v);
    }

    Ok((StatusCode::OK, response_headers))
}

#[utoipa::path(
    get,
    path = "/v1/objects",
    tag = "objects",
    params(ListQuery),
    responses(
        (status = 200, description = "List of content objects", body = ListContentResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn list_content(
    State(state): State<AppState>,
    client_ctx: Option<Extension<ClientContext>>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ListContentResponse>, AppError> {
    if let Some(Extension(ctx)) = &client_ctx {
        check_paths_allowed(ctx, std::slice::from_ref(&query.prefix))?;
    }
    let objects = state.store.list(&query.prefix).await?;

    let list: Vec<ListContentObject> = objects
        .into_iter()
        .map(|m| ListContentObject {
            path: m.path,
            size: m.size,
            content_type: m.content_type,
            version: m.version,
            updated_at: m.updated_at,
        })
        .collect();

    Ok(Json(ListContentResponse { objects: list }))
}

#[utoipa::path(
    post,
    path = "/v1/cache/invalidate",
    tag = "cache",
    request_body = PathsRequest,
    responses(
        (status = 200, description = "Invalidation complete", body = StatusResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn invalidate_content(
    State(state): State<AppState>,
    client_ctx: Option<Extension<ClientContext>>,
    Json(req): Json<PathsRequest>,
) -> Result<Json<StatusResponse>, AppError> {
    if let Some(Extension(ctx)) = &client_ctx {
        check_paths_allowed(ctx, &req.paths)?;
    }
    state.store.invalidate(&req.paths).await?;
    Ok(Json(StatusResponse {
        status: "ok".to_string(),
    }))
}

#[utoipa::path(
    post,
    path = "/v1/cache/warm",
    tag = "cache",
    request_body = PathsRequest,
    responses(
        (status = 200, description = "Warm complete", body = StatusResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn warm_content(
    State(state): State<AppState>,
    client_ctx: Option<Extension<ClientContext>>,
    Json(req): Json<PathsRequest>,
) -> Result<Json<StatusResponse>, AppError> {
    if let Some(Extension(ctx)) = &client_ctx {
        check_paths_allowed(ctx, &req.paths)?;
    }
    state.store.warm(&req.paths).await?;
    Ok(Json(StatusResponse {
        status: "ok".to_string(),
    }))
}

#[utoipa::path(
    post,
    path = "/v1/batch/read",
    tag = "batch",
    request_body = BatchReadRequest,
    responses(
        (status = 200, description = "Batch read results", body = BatchReadResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn batch_read(
    State(state): State<AppState>,
    client_ctx: Option<Extension<ClientContext>>,
    Json(req): Json<BatchReadRequest>,
) -> Result<Json<BatchReadResponse>, AppError> {
    if let Some(Extension(ctx)) = &client_ctx {
        check_paths_allowed(ctx, &req.paths)?;
    }

    let opts = ReadOpts {
        no_cache: req.no_cache,
        max_stale_seconds: None,
    };

    let start = Instant::now();
    let results = state.store.read_batch(&req.paths, &opts).await;
    let duration = start.elapsed().as_secs_f64();
    observability::record_request("http", "POST_batch_read", "200");
    observability::record_request_duration("http", "POST_batch_read", "200", duration);
    let engine = base64::engine::general_purpose::STANDARD;

    let objects: Vec<BatchReadObject> = results
        .into_iter()
        .map(|(path, maybe_obj)| match maybe_obj {
            Some(obj) => BatchReadObject {
                path,
                content: Some(engine.encode(&obj.content)),
                content_type: Some(obj.meta.content_type),
                version: Some(obj.meta.version),
                updated_at: Some(obj.meta.updated_at),
                found: true,
            },
            None => BatchReadObject {
                path,
                content: None,
                content_type: None,
                version: None,
                updated_at: None,
                found: false,
            },
        })
        .collect();

    Ok(Json(BatchReadResponse { objects }))
}

#[utoipa::path(
    post,
    path = "/v1/batch/write",
    tag = "batch",
    request_body = BatchWriteRequest,
    responses(
        (status = 200, description = "Batch write results", body = BatchWriteResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn batch_write(
    State(state): State<AppState>,
    client_ctx: Option<Extension<ClientContext>>,
    Json(req): Json<BatchWriteRequest>,
) -> Result<Json<BatchWriteResponse>, AppError> {
    if let Some(Extension(ctx)) = &client_ctx {
        let paths: Vec<String> = req.writes.iter().map(|w| w.path.clone()).collect();
        check_paths_allowed(ctx, &paths)?;
    }

    let engine = base64::engine::general_purpose::STANDARD;
    let policy_max = client_ctx.as_ref().and_then(|c| c.max_write_size);

    let mut writes = Vec::with_capacity(req.writes.len());
    for entry in req.writes {
        let content = engine.decode(&entry.content).map_err(|e| {
            AppError(StoreError::Internal(format!(
                "invalid base64 for path {}: {e}",
                entry.path
            )))
        })?;
        let max_size_bytes = effective_max_size(state.max_content_size_bytes, policy_max, None);
        let write_mode = entry
            .write_mode
            .as_deref()
            .map(|v| match v {
                "write-behind" => WriteMode::WriteBehind,
                _ => WriteMode::WriteThrough,
            })
            .unwrap_or(WriteMode::WriteThrough);
        let opts = WriteOpts {
            content_type: entry.content_type,
            ttl_seconds: entry.ttl_seconds,
            max_size_bytes,
            if_version: entry.if_version,
            write_mode,
        };
        writes.push((entry.path, Bytes::from(content), opts));
    }

    let start = Instant::now();
    let versions = state.store.write_batch(writes).await?;
    let duration = start.elapsed().as_secs_f64();
    observability::record_request("http", "POST_batch_write", "200");
    observability::record_write_duration("http", "batch", "200", duration);

    let results: Vec<BatchWriteResult> = versions
        .into_iter()
        .map(|version| BatchWriteResult { version })
        .collect();

    Ok(Json(BatchWriteResponse { results }))
}

#[utoipa::path(
    post,
    path = "/admin/drain",
    tag = "admin",
    responses((status = 200, description = "Flush worker drained", body = StatusResponse))
)]
async fn drain(State(state): State<AppState>) -> Json<StatusResponse> {
    state.store.drain().await;
    Json(StatusResponse {
        status: "drained".to_string(),
    })
}

#[utoipa::path(
    get,
    path = "/admin/dlq",
    tag = "admin",
    responses(
        (status = 200, description = "DLQ status", body = DlqStatusResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn dlq_status(State(state): State<AppState>) -> Result<Json<DlqStatusResponse>, AppError> {
    let dlq = state
        .store
        .dlq_admin()
        .ok_or_else(|| AppError(StoreError::Internal("DLQ not available".to_string())))?;

    let count = dlq
        .len()
        .await
        .map_err(|e| AppError(StoreError::Internal(format!("DLQ len error: {e}"))))?;

    let entries = dlq
        .peek(10)
        .await
        .map_err(|e| AppError(StoreError::Internal(format!("DLQ peek error: {e}"))))?;

    Ok(Json(DlqStatusResponse { count, entries }))
}

#[utoipa::path(
    post,
    path = "/admin/dlq/retry",
    tag = "admin",
    responses(
        (status = 200, description = "DLQ retry result", body = DlqRetryResponse),
        (status = 500, description = "Internal error", body = ErrorResponse),
    )
)]
async fn dlq_retry(State(state): State<AppState>) -> Result<Json<DlqRetryResponse>, AppError> {
    let dlq = state
        .store
        .dlq_admin()
        .ok_or_else(|| AppError(StoreError::Internal("DLQ not available".to_string())))?;

    let result = dlq
        .retry_all()
        .await
        .map_err(|e| AppError(StoreError::Internal(format!("DLQ retry error: {e}"))))?;

    Ok(Json(DlqRetryResponse {
        retried: result.retried,
        failed: result.failed,
        skipped: result.skipped,
    }))
}

#[cfg(feature = "sentry")]
#[utoipa::path(
    get,
    path = "/debug/sentry-test",
    tag = "debug",
    responses((status = 500, description = "Sentry test event sent", body = ErrorResponse))
)]
#[cfg(feature = "sentry")]
async fn sentry_test() -> (StatusCode, Json<ErrorResponse>) {
    tracing::error!("sentry test error: this is a validation event");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorResponse {
            error: "sentry test event sent".to_string(),
        }),
    )
}

// --- Helpers ---

/// Compute the effective max write size from a global limit, policy limit, and per-request limit.
/// Returns `min(global, policy, request)` — always `Some` because the global limit is always set.
pub fn effective_max_size(
    global_limit: u32,
    policy_limit: Option<u64>,
    request_limit: Option<u32>,
) -> Option<u32> {
    let mut limit = global_limit;
    if let Some(p) = policy_limit {
        limit = std::cmp::min(limit, p as u32);
    }
    if let Some(r) = request_limit {
        limit = std::cmp::min(limit, r);
    }
    Some(limit)
}

/// Validate that all paths are allowed by the client's prefix policy.
fn check_paths_allowed(ctx: &ClientContext, paths: &[String]) -> Result<(), AppError> {
    if ctx.allowed_prefixes.is_empty() {
        return Ok(());
    }
    for path in paths {
        if !ClientPolicy::is_path_safe(path) {
            return Err(AppError(StoreError::Forbidden(
                "path traversal not allowed".to_string(),
            )));
        }
        let allowed = ctx
            .allowed_prefixes
            .iter()
            .any(|prefix| path.starts_with(prefix));
        if !allowed {
            return Err(AppError(StoreError::Forbidden(format!(
                "path '{}' not allowed for this client",
                path
            ))));
        }
    }
    Ok(())
}

/// Application error type that converts StoreError to HTTP responses.
pub struct AppError(StoreError);

impl From<StoreError> for AppError {
    fn from(err: StoreError) -> Self {
        AppError(err)
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> axum::response::Response {
        let (status, message) = match &self.0 {
            StoreError::NotFound => (StatusCode::NOT_FOUND, "not found".to_string()),
            StoreError::PayloadTooLarge { size, limit } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("payload {size} bytes exceeds limit of {limit} bytes"),
            ),
            StoreError::VersionConflict { expected, actual } => (
                StatusCode::CONFLICT,
                format!("version conflict: expected {expected}, got {actual}"),
            ),
            StoreError::Forbidden(msg) => (StatusCode::FORBIDDEN, msg.clone()),
            StoreError::Contended { .. } => (StatusCode::SERVICE_UNAVAILABLE, self.0.to_string()),
            _ => (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("internal error: {}", self.0),
            ),
        };

        (status, Json(ErrorResponse { error: message })).into_response()
    }
}
