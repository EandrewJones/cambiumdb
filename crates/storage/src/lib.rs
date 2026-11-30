#![doc = include_str!("../README.md")]
pub mod conformance;
pub mod localfs;
pub mod memory;
pub mod s3;

pub use localfs::LocalFsStorage;
pub use memory::MemoryStorage;

use cambiumdb_core::storage::{StorageRequest, StorageResponse};

/// One attempt per request; backends never retry or resolve ambiguity.
#[async_trait::async_trait]
pub trait Storage: Send + Sync {
    async fn execute(&self, req: StorageRequest) -> StorageResponse;
}
