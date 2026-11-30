//! Async `Storage` trait and backends.
pub mod conformance;
pub mod localfs;
pub mod memory;
pub mod s3;

use grovefs_core::storage::{StorageRequest, StorageResponse};

/// One attempt per request; backends never retry or resolve ambiguity.
#[async_trait::async_trait]
pub trait Storage: Send + Sync {
    async fn execute(&self, req: StorageRequest) -> StorageResponse;
}
