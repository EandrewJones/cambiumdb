//! gRPC transport layer (Tonic).
//!
//! Provides the same operations as the HTTP layer but over gRPC, using types
//! generated from `cambiumdb/v1/cambiumdb.proto`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use crate::auth::policy::{ClientContext, ClientPolicy};
use crate::observability;
use crate::store::types::{ReadOpts, WriteMode, WriteOpts};
use crate::store::{Store, StoreError};

// ---------------------------------------------------------------------------
// gRPC request logging layer
// ---------------------------------------------------------------------------

/// Tower layer that logs every gRPC request with method, status, and duration.
#[derive(Clone)]
pub struct GrpcLogLayer;

impl<S> tower::Layer<S> for GrpcLogLayer {
    type Service = GrpcLogService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        GrpcLogService { inner }
    }
}

/// Tower service that wraps a gRPC service and logs each request.
#[derive(Clone)]
pub struct GrpcLogService<S> {
    inner: S,
}

impl<S, B> tower::Service<axum::http::Request<B>> for GrpcLogService<S>
where
    S: tower::Service<
            axum::http::Request<B>,
            Response = axum::http::Response<tonic::body::BoxBody>,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: axum::http::Request<B>) -> Self::Future {
        // Extract the gRPC method from the URI path (e.g. "/cambiumdb.v1.CambiumDb/Read")
        let method = req
            .uri()
            .path()
            .rsplit('/')
            .next()
            .unwrap_or("unknown")
            .to_string();

        let mut inner = self.inner.clone();
        Box::pin(async move {
            let start = Instant::now();
            let response = inner.call(req).await?;
            let duration = start.elapsed();
            let status = response
                .headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("0");
            // Skip logging for health check probes to avoid log noise
            if method == "Check" || method == "Watch" {
                return Ok(response);
            }

            let status_label = match status {
                "0" => "OK",
                "5" => "NOT_FOUND",
                "10" => "ABORTED",
                "7" => "PERMISSION_DENIED",
                "3" => "INVALID_ARGUMENT",
                other => other,
            };
            tracing::info!("gRPC {method} {status_label} {duration:.0?}");
            Ok(response)
        })
    }
}

/// Include generated protobuf code.
///
/// `tonic::include_proto!` pulls in the Rust types that `tonic-build` generated
/// from `cambiumdb/v1/cambiumdb.proto` at compile time. The generated module contains
/// request/response structs (e.g. `ReadRequest`, `WriteResponse`) and a
/// `CambiumDbServer` trait that we implement below.
pub mod proto {
    tonic::include_proto!("cambiumdb.v1");
}

use proto::cambium_db_server::{CambiumDb as CambiumDbService, CambiumDbServer};
use proto::{
    DeleteRequest, DeleteResponse, ExistsRequest, ExistsResponse, InvalidateRequest,
    InvalidateResponse, ListRequest, ListResponse, ReadBatchItem, ReadBatchRequest, ReadRequest,
    ReadResponse, WarmRequest, WarmResponse, WriteBatchRequest, WriteBatchResponse, WriteRequest,
    WriteResponse,
};

/// Adapts [`Store`] to the tonic gRPC interface generated from `cambiumdb/v1/cambiumdb.proto`.
///
/// Each RPC method is a thin wrapper that converts proto types to domain types,
/// delegates to `Store`, and maps errors to gRPC status codes.
pub struct GrpcService {
    store: Arc<Store>,
    max_content_size_bytes: u32,
}

impl GrpcService {
    pub fn new(store: Arc<Store>) -> Self {
        let max_content_size_bytes = store.max_content_size_bytes();
        Self {
            store,
            max_content_size_bytes,
        }
    }

    /// Wrap this adapter in the generated [`CambiumDbServer`] for use with tonic's
    /// `Server::builder().add_service(...)`.
    pub fn into_server(self) -> CambiumDbServer<Self> {
        CambiumDbServer::new(self)
    }
}

/// Extract `ClientContext` from gRPC request extensions (inserted by `AuthLayer`).
fn client_context<T>(request: &Request<T>) -> Option<ClientContext> {
    request.extensions().get::<ClientContext>().cloned()
}

/// Validate a single path against client policy. Returns PERMISSION_DENIED on failure.
#[allow(clippy::result_large_err)]
fn check_path(ctx: &Option<ClientContext>, path: &str) -> Result<(), Status> {
    if let Some(ctx) = ctx {
        if !ClientPolicy::is_path_safe(path) {
            return Err(Status::permission_denied("path traversal not allowed"));
        }
        if !ctx.allowed_prefixes.is_empty()
            && !ctx.allowed_prefixes.iter().any(|p| path.starts_with(p))
        {
            return Err(Status::permission_denied(
                "path not allowed for this client",
            ));
        }
    }
    Ok(())
}

/// Validate that an operation is allowed by client policy.
#[allow(clippy::result_large_err)]
fn check_operation(ctx: &Option<ClientContext>, op: &str) -> Result<(), Status> {
    if let Some(ctx) = ctx {
        if !ctx.allowed_operations.is_empty() && !ctx.allowed_operations.iter().any(|o| o == op) {
            return Err(Status::permission_denied(
                "operation not allowed for this client",
            ));
        }
    }
    Ok(())
}

/// Validate multiple paths against client policy.
#[allow(clippy::result_large_err)]
fn check_paths(ctx: &Option<ClientContext>, paths: &[String]) -> Result<(), Status> {
    for path in paths {
        check_path(ctx, path)?;
    }
    Ok(())
}

/// Compute effective max_size_bytes from global limit, policy, and request.
/// Returns `min(global, policy, request)` — always `Some` because the global limit is always set.
fn effective_max_size(
    global_limit: u32,
    ctx: &Option<ClientContext>,
    request_limit: Option<u32>,
) -> Option<u32> {
    let mut limit = global_limit;
    if let Some(p) = ctx.as_ref().and_then(|c| c.max_write_size) {
        limit = std::cmp::min(limit, p as u32);
    }
    if let Some(r) = request_limit {
        limit = std::cmp::min(limit, r);
    }
    Some(limit)
}

#[tonic::async_trait]
impl CambiumDbService for GrpcService {
    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<ReadResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_path(&ctx, &req.path)?;
        check_operation(&ctx, "read")?;

        let opts = ReadOpts {
            no_cache: req.no_cache,
            max_stale_seconds: req.max_stale_seconds,
        };

        let start = Instant::now();
        let result = self.store.read(&req.path, &opts).await;
        let duration = start.elapsed().as_secs_f64();
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "Read", status_label);
        observability::record_request_duration("grpc", "Read", status_label, duration);
        let obj = result.map_err(store_err_to_status)?;

        Ok(Response::new(ReadResponse {
            content: obj.content,
            content_type: obj.meta.content_type,
            version: obj.meta.version,
            updated_at: obj.meta.updated_at,
            size: obj.meta.size,
        }))
    }

    async fn write(
        &self,
        request: Request<WriteRequest>,
    ) -> Result<Response<WriteResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_path(&ctx, &req.path)?;
        check_operation(&ctx, "write")?;

        let write_mode = match req.write_mode() {
            proto::WriteMode::WriteBehind => WriteMode::WriteBehind,
            proto::WriteMode::WriteThrough => WriteMode::WriteThrough,
        };
        let mode_label = match write_mode {
            WriteMode::WriteBehind => "behind",
            WriteMode::WriteThrough => "through",
        };
        let opts = WriteOpts {
            content_type: req.content_type,
            ttl_seconds: req.ttl_seconds,
            max_size_bytes: effective_max_size(
                self.max_content_size_bytes,
                &ctx,
                req.max_size_bytes,
            ),
            if_version: req.if_version,
            write_mode,
        };

        let start = Instant::now();
        let result = self.store.write(&req.path, req.content, &opts).await;
        let duration = start.elapsed().as_secs_f64();
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "Write", status_label);
        observability::record_write_duration("grpc", mode_label, status_label, duration);
        let version = result.map_err(store_err_to_status)?;

        Ok(Response::new(WriteResponse { version }))
    }

    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_path(&ctx, &req.path)?;
        check_operation(&ctx, "delete")?;

        let start = Instant::now();
        let result = self.store.delete(&req.path).await;
        let duration = start.elapsed().as_secs_f64();
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "Delete", status_label);
        observability::record_request_duration("grpc", "Delete", status_label, duration);
        result.map_err(store_err_to_status)?;
        Ok(Response::new(DeleteResponse {}))
    }

    async fn exists(
        &self,
        request: Request<ExistsRequest>,
    ) -> Result<Response<ExistsResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_path(&ctx, &req.path)?;
        check_operation(&ctx, "read")?;

        let start = Instant::now();
        let result = self.store.exists(&req.path).await;
        let duration = start.elapsed().as_secs_f64();
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "Exists", status_label);
        observability::record_request_duration("grpc", "Exists", status_label, duration);
        let meta = result.map_err(store_err_to_status)?;

        match meta {
            Some(m) => Ok(Response::new(ExistsResponse {
                exists: true,
                version: Some(m.version),
                size: Some(m.size),
                content_type: Some(m.content_type),
                updated_at: Some(m.updated_at),
            })),
            None => Ok(Response::new(ExistsResponse {
                exists: false,
                version: None,
                size: None,
                content_type: None,
                updated_at: None,
            })),
        }
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_operation(&ctx, "read")?;
        check_path(&ctx, &req.prefix)?;

        let start = Instant::now();
        let result = self.store.list(&req.prefix).await;
        let duration = start.elapsed().as_secs_f64();
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "List", status_label);
        observability::record_request_duration("grpc", "List", status_label, duration);
        let objects = result.map_err(store_err_to_status)?;

        let proto_objects = objects
            .into_iter()
            .map(|m| proto::ObjectMeta {
                path: m.path,
                size: m.size,
                content_type: m.content_type,
                version: m.version,
                updated_at: m.updated_at,
            })
            .collect();

        Ok(Response::new(ListResponse {
            objects: proto_objects,
        }))
    }

    type ReadBatchStream = Pin<Box<dyn Stream<Item = Result<ReadBatchItem, Status>> + Send>>;

    #[allow(clippy::result_large_err)]
    async fn read_batch(
        &self,
        request: Request<ReadBatchRequest>,
    ) -> Result<Response<Self::ReadBatchStream>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_paths(&ctx, &req.paths)?;
        check_operation(&ctx, "read")?;

        let opts = ReadOpts {
            no_cache: req.no_cache,
            max_stale_seconds: None,
        };

        let start = Instant::now();
        let results = self.store.read_batch(&req.paths, &opts).await;
        let duration = start.elapsed().as_secs_f64();
        observability::record_request("grpc", "ReadBatch", "ok");
        observability::record_request_duration("grpc", "ReadBatch", "ok", duration);

        let items: Vec<Result<ReadBatchItem, Status>> = results
            .into_iter()
            .map(|(path, maybe_obj)| match maybe_obj {
                Some(obj) => Ok(ReadBatchItem {
                    path,
                    content: obj.content,
                    content_type: obj.meta.content_type,
                    version: obj.meta.version,
                    updated_at: obj.meta.updated_at,
                    found: true,
                }),
                None => Ok(ReadBatchItem {
                    path,
                    content: Bytes::new(),
                    content_type: String::new(),
                    version: 0,
                    updated_at: 0,
                    found: false,
                }),
            })
            .collect();

        let stream = tokio_stream::iter(items);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn write_batch(
        &self,
        request: Request<WriteBatchRequest>,
    ) -> Result<Response<WriteBatchResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();

        let paths: Vec<String> = req.writes.iter().map(|w| w.path.clone()).collect();
        check_paths(&ctx, &paths)?;
        check_operation(&ctx, "write")?;

        let writes: Vec<(String, Bytes, WriteOpts)> = req
            .writes
            .into_iter()
            .map(|w| {
                let write_mode = match w.write_mode() {
                    proto::WriteMode::WriteBehind => WriteMode::WriteBehind,
                    proto::WriteMode::WriteThrough => WriteMode::WriteThrough,
                };
                let opts = WriteOpts {
                    content_type: w.content_type,
                    ttl_seconds: w.ttl_seconds,
                    max_size_bytes: effective_max_size(
                        self.max_content_size_bytes,
                        &ctx,
                        w.max_size_bytes,
                    ),
                    if_version: w.if_version,
                    write_mode,
                };
                (w.path, w.content, opts)
            })
            .collect();

        let start = Instant::now();
        let result = self.store.write_batch(writes).await;
        let duration = start.elapsed().as_secs_f64();
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "WriteBatch", status_label);
        observability::record_write_duration("grpc", "through", status_label, duration);
        let versions = result.map_err(store_err_to_status)?;

        let results = versions
            .into_iter()
            .map(|v| WriteResponse { version: v })
            .collect();

        Ok(Response::new(WriteBatchResponse { results }))
    }

    async fn invalidate(
        &self,
        request: Request<InvalidateRequest>,
    ) -> Result<Response<InvalidateResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_paths(&ctx, &req.paths)?;
        check_operation(&ctx, "invalidate")?;

        let result = self.store.invalidate(&req.paths).await;
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "Invalidate", status_label);
        result.map_err(store_err_to_status)?;
        Ok(Response::new(InvalidateResponse {}))
    }

    async fn warm(&self, request: Request<WarmRequest>) -> Result<Response<WarmResponse>, Status> {
        let ctx = client_context(&request);
        let req = request.into_inner();
        check_paths(&ctx, &req.paths)?;
        check_operation(&ctx, "warm")?;

        let result = self.store.warm(&req.paths).await;
        let status_label = if result.is_ok() { "ok" } else { "error" };
        observability::record_request("grpc", "Warm", status_label);
        result.map_err(store_err_to_status)?;
        Ok(Response::new(WarmResponse {}))
    }
}

/// Map domain errors to gRPC status codes.
fn store_err_to_status(err: StoreError) -> Status {
    match err {
        StoreError::NotFound => Status::not_found("not found"),
        StoreError::PayloadTooLarge { size, limit } => Status::invalid_argument(format!(
            "payload {size} bytes exceeds limit of {limit} bytes"
        )),
        StoreError::VersionConflict { expected, actual } => Status::aborted(format!(
            "version conflict: expected {expected}, got {actual}"
        )),
        StoreError::Forbidden(msg) => Status::permission_denied(msg),
        StoreError::Contended { .. } => Status::unavailable(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}
