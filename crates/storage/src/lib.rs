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

    /// A client for the same objects with its own connections, for use from another tokio
    /// runtime: a pooled HTTP connection is driven by the runtime that opened it, so one
    /// shared across runtimes stalls whenever that runtime is busy. The engine gives its
    /// compaction workers this client. `Ok(None)` (the default) means this client may be
    /// shared: it holds no connections tied to a runtime. `Err` means one is needed but could
    /// not be built; the caller reports it and falls back to sharing this client.
    fn independent_client(&self) -> Result<Option<std::sync::Arc<dyn Storage>>, String> {
        Ok(None)
    }
}
