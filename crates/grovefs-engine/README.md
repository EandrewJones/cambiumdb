# grovefs-engine

Tokio driver and Rust API for the log engine. Each open namespace runs one `Owner` (from `grovefs-core`) in its own task. The driver is mechanical: it executes each storage request once, feeds the response back and sleeps until the owner's next wake-up. It also owns the shared content cache.

A namespace is the unit of ownership and ordering. An op carries requirements on several paths and either commits atomically at one sequence number or yields a conflict record. You can read current state and load state as of an earlier sequence number.

This crate is not wired into the GroveFS service, which still runs Design A. See the [design](../../docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md).

## Example

```rust
use bytes::Bytes;
use grovefs_core::types::{Metadata, Outcome, OwnerConfig, Requirement};
use grovefs_engine::api::{Engine, OpBuilder};
use grovefs_storage::MemoryStorage;
use std::sync::Arc;

#[tokio::main]
async fn main() {
let engine = Engine::new(Arc::new(MemoryStorage::new()), OwnerConfig::default());
let ns = engine.open("workspace-a").await.unwrap();

// One op, two paths, committed atomically.
let op = OpBuilder::new("alice")
    .put("notes/a.txt", Bytes::from("a"), Metadata::new())
    .put("notes/b.txt", Bytes::from("b"), Metadata::new());
let outcome = ns.submit(op).await.unwrap();

// A stale requirement yields an `Outcome::Conflict` record.
let stale = OpBuilder::new("bob")
    .require("notes/a.txt", Requirement::Absent)
    .put("notes/a.txt", Bytes::from("x"), Metadata::new());
let conflict = ns.submit(stale.clone()).await.unwrap();
// A conflict consumes the op id: retry with `stale.with_new_id()` after fixing the
// requirements. After `Unknown` or `SubmitError::Closed`, resubmit with the same id instead.
assert!(matches!(outcome, Outcome::Committed { .. }));
assert!(matches!(conflict, Outcome::Conflict { .. }));
}
```

## Demo

```sh
cargo run -p grovefs-engine --bin grovefs-demo -- walkthrough --backend memory
cargo run -p grovefs-engine --bin grovefs-demo -- bench --backend memory --rate 1000 --secs 10 --window-ms 10
cargo run -p grovefs-engine --bin grovefs-demo -- cold-start --backend memory --paths 100000
```

`--backend` is `memory`, `localfs:<dir>` or `s3:<bucket>`. The S3 backend reads `GROVEFS_S3_ENDPOINT`, `GROVEFS_S3_REGION`, `GROVEFS_S3_ACCESS_KEY` and `GROVEFS_S3_SECRET_KEY` (see `src/demo.rs`). To try it against SeaweedFS, use the endpoint of the local compose service.
