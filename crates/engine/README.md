# cambiumdb-engine

Tokio driver and Rust API for the log engine. Each open namespace runs one `Owner` (from `cambiumdb-core`) in its own task, and one `Compactor` that writes its checkpoints on the engine's compaction workers (`compactor_workers` threads, round-robin grants, an LRU budget for resident indexes). The drivers are mechanical: they execute each storage request once, feed the response back and sleep until the machine's next wake-up. The engine also owns the shared content cache.

A namespace is the unit of ownership and ordering. An op carries requirements on several paths and either commits atomically at one sequence number or yields a conflict record. You can read current state and load state as of an earlier sequence number.

This crate is not wired into the CambiumDB service, which still runs Design A. See the [design](../../docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md).

## Example

```rust
use bytes::Bytes;
use cambiumdb_core::types::{Metadata, Outcome, Requirement};
use cambiumdb_engine::api::{Engine, OpBuilder};
use cambiumdb_storage::MemoryStorage;
use std::sync::Arc;

#[tokio::main]
async fn main() {
let engine = Engine::new(Arc::new(MemoryStorage::new()));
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
// `Outcome::Expired` means the id is older than the namespace remembers (`op_retention_ms`,
// default 1 h): the op may have committed, so read state instead of resubmitting.
assert!(matches!(outcome, Outcome::Committed { .. }));
assert!(matches!(conflict, Outcome::Conflict { .. }));
}
```

## Demo

```sh
cargo run -p cambiumdb-engine --bin cambiumdb-demo -- walkthrough --backend memory
cargo run -p cambiumdb-engine --bin cambiumdb-demo -- bench --backend memory --rate 1000 --secs 10 --window-ms 10
cargo run -p cambiumdb-engine --bin cambiumdb-demo -- cold-start --backend memory --paths 100000
```

`--preset <latency|balanced|cost>` (default `balanced`) picks the base owner configuration for `bench` and `cold-start`; the bucket kind comes from the backend. `bench --window-ms` replaces the preset's window (it overrides the preset), and `--checkpoint-ratio` / `--checkpoint-max-segments` its checkpoint trigger. `--backend` is `memory`, `localfs:<dir>` or `s3:<bucket>`. The S3 backend reads `CAMBIUMDB_S3_ENDPOINT`, `CAMBIUMDB_S3_REGION`, `CAMBIUMDB_S3_ACCESS_KEY`, `CAMBIUMDB_S3_SECRET_KEY` and optionally `CAMBIUMDB_S3_SESSION_TOKEN`, with `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` as fallbacks (the session token follows whichever access key is used; see `S3Config::from_env`). A bucket named `*--x-s3` is detected as S3 Express. `cold-start` also takes `--tail-segments`, `--tail-bytes`, `--repeats`, `--batch` and `--confirm-secs`. To try it against SeaweedFS, use the endpoint of the local compose service.
