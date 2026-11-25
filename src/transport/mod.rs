//! HTTP and gRPC transport layers.
//!
//! Both transports are thin wrappers over [`Store`](crate::store::Store).
//! They convert protocol-specific types (Axum extractors, tonic proto messages)
//! into domain types, delegate to the store, and map errors back to the
//! appropriate protocol response (HTTP status codes, gRPC status codes).

pub mod grpc;
pub mod http;
