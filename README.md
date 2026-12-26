# CambiumDB

Shared storage that can recover from a compromised writer.

CambiumDB is for writers you can't fully trust: field nodes on degraded, intermittent networks (DDIL) and AI agents writing to a common memory. It does not try to stop a Byzantine writer at the door, which is impossible without a quorum. It aims to recover instead. Every operation records what it read, so when a writer turns out to be compromised, CambiumDB can trace everything that depended on its data, quarantine it, and replay the clean history.

> **Status: early.** The foundation, a log engine on object storage, is built and tested under a deterministic simulator. Operations already record what they read; the recovery built on that (taint tracing, quarantine and replay) is not built yet; see the [roadmap](#roadmap).

## How it works

Each namespace is an append-only, hash-chained log stored in an S3-compatible bucket, with one owner process per namespace.

- **Operations, not writes.** An operation states what it expects on one or more paths and either commits atomically at one sequence number or produces a durable conflict record. Operations are exactly-once: retrying with the same id never applies twice.
- **History is the data.** Current state is a replay of the log, and you can load state as of any earlier sequence number. That history is what makes audit, rollback and, later, taint tracing possible.
- **The bucket is the commit point.** Segments are written with conditional puts, so a stale owner is fenced out rather than corrupting the log.
- **Sans-IO core.** The owner is a pure state machine. A Tokio driver runs it for real, and a seeded simulator runs it under injected storage faults, checking invariants after every step against an independent oracle.

| Crate | Purpose |
|---|---|
| [`cambiumdb-core`](crates/core) | Sans-IO core: data model, encoding, index, owner state machine |
| [`cambiumdb-storage`](crates/storage) | `Storage` trait; memory, local filesystem and S3 backends; conformance suite |
| [`cambiumdb-engine`](crates/engine) | Tokio driver and Rust API; demo binary |
| [`cambiumdb-sim`](crates/sim) | Seeded simulator with fault injection and invariant checks; steppable API and scenarios |
| [`cambiumdb-check`](crates/check) | Exhaustive Stateright model checking of the real owner and compactor |
| [`cambiumdb-wasm`](crates/wasm) | The simulator's stepping API for the browser, released as `wasm-vX.Y.Z` |

Architecture: [ARCHITECTURE.md](ARCHITECTURE.md). Design: the [log engine spec](docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md) and the [storage architecture comparison](docs/design/2026-11-29-storage-architecture-comparison.md) that chose it.

```bash
# a multi-path op, a conflict record, an op-id lookup and reading history, on an in-memory bucket
cargo run -p cambiumdb-engine --bin cambiumdb-demo -- walkthrough --backend memory

# 1,000 simulated histories with fault injection
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000
```

## Roadmap

**Done**

- Log engine slice 1: one owner per namespace, multi-path operations with preconditions, conflict records, exactly-once op ids, read sets recorded with every operation, checkpoints, reading history, and the deterministic simulator.

- Cost controls ([#9](https://github.com/EandrewJones/cambiumdb/issues/9), PR 1): op ids that embed time with a bounded exactly-once window, a ratio checkpoint trigger, checkpoint thinning, knobs and presets (`latency`, `balanced`, `cost`), a pure `cost_estimate`, an operator guide ([docs/operations.md](docs/operations.md)) and a per-preset request budget in CI.

- Compaction ([#9](https://github.com/EandrewJones/cambiumdb/issues/9), PR 2): a separate compactor, off the commit path, that writes the checkpoints and their summaries and thins old ones, on a pool of worker threads with round-robin grants and a memory budget; modelled in the simulator and the model checker.

- Log retention ([#9](https://github.com/EandrewJones/cambiumdb/issues/9), PR 3; #9 is done): opt-in deletion of history below a retention floor, fixed per namespace when it is created. The compactor garbage-collects log segments and slot-keyed blobs that no retained checkpoint pins, each pass only after it writes a trim marker; kept fences stop stale owners from resurrecting deleted history, and readers and recovery classify every failure by the markers: `Trimmed` and `HistoryTrimmed` only for deliberate deletion, `Corrupt` only for damage, `Busy` for contention. Gated by a 10,000-seed `--faults trim` sweep with racing compactors, faulted deletes, readers and a damage phase, and a Stateright model of a deleting compactor, two owners, a damage and a read.

- Verification ([#7](https://github.com/EandrewJones/cambiumdb/issues/7)): property tests, transition coverage, mutation testing in CI, and exhaustive model checking of the real owner with Stateright, per PR at split bounds and weekly at the combined ones.

- A steppable simulator with scenarios, compiled to WebAssembly for interactive write-ups and released as a browser package ([crates/wasm](crates/wasm)).

**Next**

- Failover ([#15](https://github.com/EandrewJones/cambiumdb/issues/15)): first end the fence chase, so a takeover always finishes while the old owner is still writing; then leases, so a new owner can take over a dead or hung one.
- Bound the growth of epoch records and kept fences ([#20](https://github.com/EandrewJones/cambiumdb/issues/20)), and switch log retention on an existing namespace ([#21](https://github.com/EandrewJones/cambiumdb/issues/21)).
- An optional local-disk content cache for the log engine ([#8](https://github.com/EandrewJones/cambiumdb/issues/8)).

**The research part**

- Trace taint from a compromised writer through everything that depended on its data, then quarantine it and replay the clean history.
- Simulate DDIL networks and adversarial actors, and score consistency, robustness and how well recovery works.

## The cache-over-S3 service

`src/` holds the service CambiumDB started as: an HTTP and gRPC object store with in-process and Redis caches in front of S3. It works, and it is what `docker compose up` and the Docker image run, but it is not part of the direction above; the log engine replaces its storage design. It is documented in [docs/cache-service.md](docs/cache-service.md) and [docs/cache-service-architecture.md](docs/cache-service-architecture.md).

## Development

```bash
cargo test --workspace --exclude cambiumdb-server   # engine crates; the S3 tests need Docker
cargo clippy --workspace --all-targets -- -D warnings
make test-unit test-integration            # the cache service; integration tests need Docker
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
