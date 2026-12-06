# cambiumdb-engine

Tokio driver and Rust API for the log engine. Each open namespace runs one `Owner` (from `cambiumdb-core`) in its own task, and one `Compactor` that writes its checkpoints on the engine's compaction workers (`compactor_workers` threads, round-robin grants, an LRU budget for resident indexes). The drivers are mechanical: they execute each storage request once, feed the response back and sleep until the machine's next wake-up. The engine also owns the shared content cache.

Checkpoints are written off the commit path. `EngineConfig::compactor` (default `Some`) sets each namespace's checkpoint policy, and `None` writes no checkpoints. `compactor_workers` (default 1) sets the worker threads; `0` runs the compactors on the caller's runtime and is for tests and embedding only. `compactor_memory_bytes` (default 0) is the budget for resident indexes. `idle_close_after` closes an idle namespace, and the next call reopens it. `Engine::compaction_stats()` reports the pool's queue, grants and evictions. See [docs/operations.md](../../docs/operations.md) for the knobs.

Log retention is off by default. `CompactorConfig::log_retention` turns it on: the compactor then deletes log segments, blobs and checkpoints below a floor, a read below it returns `ReadError::Trimmed`, and an open whose recovery keeps meeting trimmed history fails `OpenError::HistoryTrimmed`. Whether a namespace runs log retention is fixed by its first open; an engine whose compactor has the other setting gets `OpenError::InvalidConfig` (an engine with no compactor deletes nothing and opens either kind). See [docs/operations.md](../../docs/operations.md#log-retention).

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
