//! Conformance trace types; Task 4 implements the checks.
use crate::storage::{StorageRequest, StorageResponse};
use crate::types::Instant;

/// One observed storage call with its start and end time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceEvent {
    pub req: StorageRequest,
    pub resp: StorageResponse,
    pub start: Instant,
    pub end: Instant,
}
