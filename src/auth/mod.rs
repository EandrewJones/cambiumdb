//! Tower-based authentication and authorization middleware.
//!
//! This module implements a [`Layer`]/[`Service`] pair that intercepts every
//! inbound request (HTTP *and* gRPC) before it reaches a handler.
//!
//! ## Tower concepts (for non-Rust readers)
//!
//! Tower is Rust's standard middleware framework — similar to Express middleware
//! in Node.js or Django middleware in Python. Two key traits:
//!
//! - **`Layer`** — a factory that wraps an inner service with new behavior.
//!   Think of it as "I take a handler and return a new handler that does auth
//!   first, then calls the original."
//! - **`Service`** — the actual request handler trait. It has two methods:
//!   - `poll_ready` — back-pressure signal ("am I ready to accept another
//!     request?"). We just delegate to the inner service.
//!   - `call` — process a request and return a future that resolves to a
//!     response.
//!
//! ### Why `BoxFuture`?
//!
//! Rust's async blocks produce anonymous types. `BoxFuture` erases that type
//! behind a heap-allocated trait object so the compiler can work with it across
//! generic boundaries. It's a one-time allocation per request — negligible cost.
//!
//! ### Why the generic bounds (`S: Service + Clone + Send + 'static`)?
//!
//! These tell the compiler "the inner service can be any type, as long as it
//! handles requests, can be cloned (for concurrent use), and can be sent across
//! threads." This is what makes the auth layer composable with any Tower stack.

pub mod policy;

use axum::http::{Request, Response, StatusCode};
use futures::future::BoxFuture;
use policy::{extract_bearer_token, AuthConfig, ClientContext, ClientPolicy};
use std::sync::Arc;
use std::task::{Context, Poll};
use tower::{Layer, Service};

/// Tower [`Layer`] that wraps any inner service with API key authentication
/// and client policy authorization.
///
/// Works with both Axum (HTTP) and Tonic (gRPC) since both are Tower-based.
#[derive(Clone)]
pub struct AuthLayer {
    auth: Arc<AuthConfig>,
}

impl AuthLayer {
    pub fn new(auth: Arc<AuthConfig>) -> Self {
        Self { auth }
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        AuthService {
            inner,
            auth: self.auth.clone(),
        }
    }
}

/// Tower [`Service`] that enforces authentication and path/operation authorization.
///
/// For HTTP requests, path and operation are derived from the URI and method.
/// For gRPC requests, only authentication is done here — path/operation checks
/// happen in the gRPC handler methods (since paths are in protobuf bodies).
#[derive(Clone)]
pub struct AuthService<S> {
    inner: S,
    auth: Arc<AuthConfig>,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for AuthService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default + Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<ReqBody>) -> Self::Future {
        let auth = self.auth.clone();
        let mut inner = self.inner.clone();

        Box::pin(async move {
            let method = request.method().to_string();
            let path = request.uri().path();

            if is_unauthenticated_route(path) {
                return inner.call(request).await;
            }

            // If no keys configured, skip auth (development mode)
            if auth.is_empty() {
                return inner.call(request).await;
            }

            // Extract bearer token
            let token = request
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(extract_bearer_token);

            let token = match token {
                Some(t) => t,
                None => {
                    tracing::warn!(
                        path,
                        method,
                        reason = "missing or malformed authorization header",
                        "auth rejected"
                    );
                    return Ok(make_response(StatusCode::UNAUTHORIZED));
                }
            };

            // Authenticate
            let policy = match auth.authenticate(token) {
                Some(p) => p,
                None => {
                    tracing::warn!(path, method, reason = "invalid API key", "auth rejected");
                    return Ok(make_response(StatusCode::UNAUTHORIZED));
                }
            };

            // For gRPC requests (path starts with a service method like /cambiumdb.v1.CambiumDb/),
            // skip path/operation checks — those happen in handlers.
            let is_grpc = path.starts_with("/cambiumdb.");

            if !is_grpc {
                // Extract content path from URI (strip `/v1/objects/` prefix)
                let content_path = extract_content_path(path);

                if let Some(cp) = content_path {
                    // Path safety check (reject `..`)
                    if !ClientPolicy::is_path_safe(cp) {
                        tracing::warn!(path, method, client = %policy.name, reason = "path traversal attempt", "auth rejected");
                        return Ok(make_response(StatusCode::FORBIDDEN));
                    }

                    // Path prefix authorization
                    if !policy.is_path_allowed(cp) {
                        tracing::warn!(path, method, client = %policy.name, reason = "prefix not allowed", "auth rejected");
                        return Ok(make_response(StatusCode::FORBIDDEN));
                    }
                }

                // Operation authorization
                let operation = detect_operation(request.method(), path);
                if let Some(op) = operation {
                    if !policy.is_operation_allowed(op) {
                        tracing::warn!(path, method, client = %policy.name, operation = op, reason = "operation not allowed", "auth rejected");
                        return Ok(make_response(StatusCode::FORBIDDEN));
                    }
                }
            }

            // Insert ClientContext into request extensions for downstream handlers
            request.extensions_mut().insert(ClientContext::from(policy));

            inner.call(request).await
        })
    }
}

/// Routes that bypass authentication entirely (health checks, metrics, etc.).
const UNAUTHENTICATED_ROUTES: &[&str] = &["/health", "/metrics", "/grpc.health.v1.Health/"];

/// Returns `true` if the path matches an unauthenticated route.
/// Exact paths are matched exactly; paths ending with `/` are matched as prefixes.
fn is_unauthenticated_route(path: &str) -> bool {
    UNAUTHENTICATED_ROUTES.iter().any(|route| {
        if route.ends_with('/') {
            path.starts_with(route)
        } else {
            path == *route
        }
    })
}

/// Extract the object path from an HTTP URI path by stripping the `/v1/objects/` prefix.
///
/// Returns `None` for non-object routes (list, batch, cache, admin); batch and
/// cache endpoints check each path in their handlers.
fn extract_content_path(uri_path: &str) -> Option<&str> {
    uri_path.strip_prefix("/v1/objects/")
}

/// Map HTTP method + path to a logical operation name.
fn detect_operation(method: &axum::http::Method, path: &str) -> Option<&'static str> {
    use axum::http::Method;
    match *method {
        Method::GET => Some("read"),
        Method::HEAD => Some("read"),
        Method::PUT => Some("write"),
        Method::DELETE => Some("delete"),
        Method::POST => match path {
            "/v1/cache/invalidate" => Some("invalidate"),
            "/v1/cache/warm" => Some("warm"),
            "/v1/batch/read" => Some("read"),
            "/v1/batch/write" => Some("write"),
            _ => None,
        },
        _ => None,
    }
}

/// Build a response with a status code and default (empty) body.
///
/// The body type is `Default` so this works for both `axum::body::Body` (HTTP)
/// and `UnsyncBoxBody` (gRPC). For gRPC, tonic sees a non-200 status and converts
/// it to a gRPC error status.
fn make_response<B: Default>(status: StatusCode) -> Response<B> {
    Response::builder()
        .status(status)
        .body(B::default())
        .unwrap()
}
