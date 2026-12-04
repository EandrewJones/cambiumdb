# CambiumDB architecture

How the log engine in `crates/` works. It is the foundation the project builds on (see the [README](README.md) for the direction and roadmap). The full design, with every rule and default, is the [log engine spec](docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md). The older cache-over-S3 service in `src/` is described separately in [docs/cache-service-architecture.md](docs/cache-service-architecture.md).

## Overview

```
  your code ──► Engine / NamespaceHandle          cambiumdb-engine
                   │  one Tokio task per open namespace
                   ▼
                 Owner  (sans-IO state machine)   cambiumdb-core
                   │  emits StorageRequests, consumes StorageResponses,
                   │  and a Committed notice per landed segment ──► Compactor (checkpoints)
                   ▼
                Storage trait                     cambiumdb-storage
         Memory │ LocalFs │ S3 (object_store)
                   ▼
   bucket:  ns/<name>/epoch/…  log/…  blob/…  ckpt/…

  cambiumdb-sim runs the same Owner against a fault-injecting storage model
```

| Crate | Responsibility |
|---|---|
| `cambiumdb-core` | Data model, segment and checkpoint encoding, the pure `Index` and `replay`, the `Owner` and `Compactor` state machines, and the storage conformance properties. No I/O and no clock: it builds for `wasm32`. |
| `cambiumdb-storage` | The async `Storage` trait and its backends (memory, local filesystem, S3), plus the conformance suite every backend must pass. |
| `cambiumdb-engine` | The Tokio driver, the compaction pool, the shared content cache and the Rust API (`Engine`, `NamespaceHandle`, `OpBuilder`, `Txn`). |
| `cambiumdb-sim` | A seeded, deterministic simulator: fault injection, random workloads, per-step invariants and an independent oracle. |
| `cambiumdb-wasm` | Browser bindings (`wasm-bindgen`) over the simulator's stepping API: a `SimSession` that takes a scenario and returns JSON steps and snapshots. Released as an npm tarball by a `wasm-v*` tag. |
| `cambiumdb-check` | Exhaustive bounded model checking (Stateright) of the real `Owner` against create-only storage, with ambiguous and transient faults and crashes. Not part of the wasm build. |

## Data model

- **Namespace:** the unit of ownership, ordering and atomicity. All of its objects live under `ns/<name>/`.
- **Seq:** a `u64` assigned to each committed operation, contiguous per namespace. A path's version is the `Seq` of the operation that last wrote it, so versions never rewind, even across deletes.
- **Op:** an `op_id` (128 bits, whose high 48 bits are the client's wall-clock milliseconds, so an id says how old it is), an `origin` (the writer, for provenance), **requirements** on paths (`Absent`, `Exists`, `VersionIs(v)`), **updates** (`Put` or `Delete`), and **reads**: the versions the writer observed. `Txn` records reads automatically. They are stored in the log for lineage and are not validated.
- **Outcome:** `Committed { seq }`; `Conflict { record }`, naming the failed requirements and the actual versions; `NotCommitted`, which is safe to resubmit; or `Unknown`, meaning look it up with `outcome(op_id)`.
- **Exactly-once, bounded:** every `op_id` that committed or conflicted is remembered for `op_retention_ms` (1 h by default) and at most `max_outcomes` of them (1,000,000). Resubmitting an id within that bound returns the stored outcome and never applies twice. Each segment records the cutoff time below which outcomes were forgotten, so replay forgets the same ids the owner did. An op older than the cutoff, and a lookup of such an id, answers `Expired`: it may have committed, so inspect state rather than resubmit. After a conflict, retry with a new id.

## Storage contract

Backends speak four requests: `PutIfAbsent`, `Get` (optionally a byte range), `List` (complete, unordered) and `Delete`. Every object is written once; there is no overwrite. `Delete` removes a key and succeeds on a missing one; today only the compactor issues it, to thin checkpoints and their summaries. Errors are `Transient` (did not take effect), `Ambiguous` (a put that may or may not have landed) or `Permanent`.

Backends are deliberately dumb. They make one attempt per request and never resolve ambiguity themselves, so every retry and ambiguity decision lives in the core, where the simulator can exercise it. Ten conformance properties are written once in core as checks over a request and response trace. They are run against every backend, including S3 on SeaweedFS in CI, and against the simulator's storage model. Examples: exactly one of N racing `PutIfAbsent`s wins, and an ambiguous put either landed completely or not at all. Properties 8 to 10 cover `Delete`: deleting a missing key returns `Ok`; after a delete returns, reads do not see the key until a later create; and a delete changes no other key. An ambiguous delete may or may not have taken effect, and the checker accepts either reading.

## Layout in the bucket

| Key | Written | Contents |
|---|---|---|
| `ns/<n>/epoch/<epoch>` | once per owner start | the owner instance that claimed this epoch |
| `ns/<n>/log/<segment no>` | once per commit | header and the batch's committed and rejected ops |
| `ns/<n>/blob/<sha256>` | before the segment that references it | content too large to inline (over 16 KiB by default) |
| `ns/<n>/ckpt/<segment no>-<last_seq>` | periodically, by the compactor | the full index and op-id set as of that segment |
| `ns/<n>/sum/<segment no>-<last seq>` | after its checkpoint is verified, by the compactor | a small summary of the checkpoint: its SHA-256 and the segments and blobs it pins |

Each segment header carries the writer's epoch, a writer token, its `Seq` range, the SHA-256 of the previous segment (a hash chain) and a CRC32C of the body. Inline content also carries its own CRC32C, checked on every read (format v2). The log is dense, segment 1, 2, 3 and so on, so the tail can be found without ordered listing.

## The owner

The `Owner` is a pure state machine. The driver feeds it `Submit`, `Tick` and storage responses, each with the current time, and it returns storage requests, acknowledgements, wake-up times and, finally, `Closed`.

**Recovery:**
1. Claim the next epoch with `PutIfAbsent`.
2. Load the newest intact checkpoint, falling back to older ones or a full replay from `log/1` and logging each skip, then read the log tail with a window of parallel Gets, replaying in order and verifying every CRC and the hash chain.
3. If the log holds a higher epoch, close as fenced.
4. Write an empty **fence segment** at the next slot. A previous owner can no longer commit after it.

**Group commit:**
- Ops are validated as they arrive, against committed state plus everything already batched. Conflicts are decided immediately but acknowledged only once the segment recording them is durable.
- A batch closes after a 10 ms window or at a size cap. Its blobs are written first, then one segment put at slot `last + 1`. Only one segment put is ever in flight.

**The slot rule.** Any result other than `Created` at slot `s` (`AlreadyExists`, `Ambiguous` or `Transient`) triggers a `Get` of `s`. The bytes found there decide what happens:

| Found at `s` | Meaning | Action |
|---|---|---|
| our writer token | our batch committed | acknowledge it |
| nothing | nothing landed | re-put the identical bytes, with backoff |
| a higher epoch | a newer owner took over | close as fenced |
| a lower epoch, while writing our fence segment | the old owner committed first | replay it as history and fence at `s + 1` |
| anything else | impossible under honest storage | close as corrupt |

The owner does not write checkpoints and deletes nothing. After each segment lands (the fence, a batch, or a predecessor's segment it absorbs) it emits `Output::Committed { segment, bytes }`, which the engine forwards to that namespace's compactor.

## The compactor

The `Compactor` is a second sans-IO state machine in core, one per open namespace, with its own inputs and outputs. It follows the log through the owner's `Committed` notices and writes the namespace's checkpoints, which bound the recovery tail. Nothing it does affects the owner: if it stalls or closes, commits continue and only recovery gets slower.

- **Trigger.** A checkpoint is due when the uncheckpointed tail's bytes reach `ratio` (0.5 by default) times the last checkpoint's size and the tail has at least `min_segments` (100) segments, or when it reaches `max_segments` (10,000) whatever the ratio says. The ratio keeps checkpoint write amplification at most 1/ratio, where a fixed interval makes total checkpoint bytes grow quadratically. Notices only count segments and bytes, so an idle compactor makes no requests. If no notice arrives for `fallback_poll_us` (5 min), it GETs the next slot to catch up after a lost notice; this affects liveness only.
- **Transient builds.** By default (`compactor_memory_bytes` 0) the compactor keeps no index. When a checkpoint is due it asks the pool for a grant, loads the newest eligible checkpoint, reads the tail, builds the index, encodes the checkpoint and releases the memory. With a memory budget it can keep the index resident between builds and apply notices to it directly, the bytes coming with each notice.
- **Writing.** Encode, decode the bytes again to check them, list `ckpt/` (if a checkpoint at or above ours is listed, skip and reload instead), `PutIfAbsent`, read the object back and compare, and only then put the **summary** at `sum/<segment>-<last seq>`. A checkpoint is eligible to be kept by thinning only once its summary exists and matches its SHA-256, so a crash between the two puts leaves a checkpoint that is never counted. Storage errors retry with backoff. Thinning then deletes checkpoints (and their summaries) beyond the newest `keep_checkpoints` (2) eligible ones. The newest checkpoint is never deleted.
- **Notices.** A segment that fails its CRC, does not decode, breaks the hash chain or is missing makes the compactor drop its index and emit `Notice::CompactorReloaded`; the next build reloads from storage. A `Permanent` storage error, or a checkpoint that does not decode back to the index it was built from, closes the compactor, and the engine logs it. That namespace then writes no checkpoints until it is reopened.
- **Seeded start.** The engine starts a compactor once its owner serves, seeded with what recovery already learned (the newest checkpoint, the tail length and its bytes), so an open does not recover a second time.
- **The pool** (`cambiumdb-engine`). `compactor_workers` OS threads (1 by default; 0 runs the compactors on the caller's runtime and is for tests and embedding only), each running a current-thread runtime; each compactor lives on one worker, chosen round-robin. At most one grant per worker is outstanding, which caps CPU and transient memory at workers times (twice the largest index plus one checkpoint). Requests for grants queue first in, first out, and a compactor that asks again queues behind the others, so one large namespace cannot starve the rest. After each release the pool evicts the least recently granted resident indexes until the total is within `compactor_memory_bytes`; with the default 0 every release evicts. The workers use their own storage client (an S3 connection pool of their own), so a long checkpoint transfer does not queue behind commit traffic. `idle_close_after` closes a namespace's owner and compactor after no calls for that long; the next call reopens it.
- **Summaries** let a later slice decide what may be deleted. Each lists the segments and blobs its checkpoint still points at and the first segment of each epoch, so deletion needs no scan of the log.

The simulator and the model checker run the same `Compactor`, so its writes are exercised under the same faults as the owner's. The simulator's request budget (`crates/sim/budgets/requests.txt`) pins the PUTs per 1,000 ops each preset makes.

## Driver and API

The driver runs one Tokio task per open namespace. It is mechanical: it executes each storage request once, feeds the response back and sleeps until the owner's next wake-up. It makes no retry decisions. Reads go through a bounded in-memory content cache shared by all handles of an `Engine`. `state_at(seq)` loads the nearest checkpoint at or before `seq` and replays to it, which is how you read history. Beside each owner task, the engine forwards the owner's `Committed` notices to the namespace's compactor, which runs on the compaction pool (see above).

See the [`cambiumdb-engine` README](crates/engine/README.md) for an example.

## Simulator

`cambiumdb-sim` runs real owners, one or two to model a zombie, against a storage model with measured latency profiles (SeaweedFS, S3 Standard, S3 Express). It injects puts that land but report `Ambiguous`, puts that report `Ambiguous` without landing, `Transient` errors, and owner crashes and restarts at any step. The `checkpoint-damage` fault profile (`--faults checkpoint-damage`) additionally corrupts stored checkpoints to exercise recovery fallback. After every step it checks ten invariants against an independent oracle. Examples:
- every `Committed` ack is in the log exactly once, at its `Seq`;
- the hash chain verifies;
- replaying from scratch shows every committed op's requirements held;
- recovery after a crash reproduces the committed state exactly;
- no `op_id` commits twice.

Every run is reproducible from its seed (`cambiumdb-sim replay --seed S --trace`). The `mutation-testing` feature plants known bugs to check that the invariants catch them. With core's `coverage` feature on, `run` also counts every owner transition (T1-T26), slot-rule case and ack outcome over the sweep, and fails a sweep of 10000 or more seeds that never reaches an item its configuration can reach.

A coverage-guided search (`cambiumdb-sim search`) draws and mutates genomes. A genome is every knob of one run: seed, latency and fault profiles, fault, crash and pause rates, workload size and the zombie. The search keeps each genome that reaches a new pair of consecutive owner transitions. Its bounds are chosen so every run ends. The genomes it kept are committed in `crates/sim/corpus/`, and a test replays each one against the invariants. In its first 30-minute run, the guidance found its pairs about 3 times faster than unguided random genomes but no more of them ([measurements](docs/design/measurements/2026-12-03-guided-search.md)).

## Known limitations

1. **One owner per namespace, and no automatic failover yet.** A new owner fences out the old one, but nothing detects a dead owner or hands over a namespace. Two live owners can repeatedly fence each other. Leases come in the failover slice.
2. **The log only grows.** The op-id set is bounded and checkpoints are thinned, but segments and blobs are never deleted: a retention floor and garbage collection are the rest of [#9](https://github.com/EandrewJones/cambiumdb/issues/9).
3. **The owner is trusted.** Requirements are checked by the owner, so a compromised owner can commit anything. The hash chain makes the log tamper-evident, not tamper-proof. Recovering from a compromised writer is the research part of the [roadmap](README.md#roadmap).
4. **The engine is not wired into the service.** The HTTP and gRPC service in `src/` still runs the cache-over-S3 design.

## Testing

- Unit and integration tests per crate (`cargo test --workspace --exclude cambiumdb-server --exclude cambiumdb-check`). This normal debug run also replays the committed search corpus (`crates/sim/corpus/`) against the invariants.
- Model checking: `cargo test -p cambiumdb-check --profile sweep` explores every interleaving of two owners, a crash and a faulty answer at small bounds and checks five safety properties in every state ([README](crates/check/README.md)).
- The storage conformance suite against memory, the local filesystem and S3 (SeaweedFS via testcontainers).
- Simulator sweeps: `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000`. The `sweep` profile is release speed with debug assertions on, so core's `debug_assert!`s are checked; the model check and the genome-bound corners use it too, rather than `--release`.
- The genome-bound corners (ignored in debug): `cargo test -p cambiumdb-sim --profile sweep --test genome_test -- --ignored`.
- Mutation testing of `cambiumdb-core` with cargo-mutants ([config](.cargo/mutants.toml)).
- CI on every PR and push to main: fmt and clippy (default and all features) on the whole workspace; the server's unit and integration tests and the log engine crates' tests (corpus replay included); the genome-bound corners and three gated sweeps (standard, `--zombie`, `--faults checkpoint-damage`, 10000 seeds each) in the `sweep` profile; the model check in its own job, also in the `sweep` profile; a wasm32 build of `cambiumdb-core`, the simulator library and `cambiumdb-wasm`; a `wasm-determinism` job that runs the golden fingerprint and event-stream tests on `wasm32-wasip1` under wasmtime; and a Docker build. Pushing a `wasm-v*` tag runs a separate release workflow (`.github/workflows/wasm-release.yml`): it checks the tag against `crates/wasm/Cargo.toml`'s version, builds with `wasm-pack` and attaches the packed npm tarball to a GitHub release. On PRs, cargo-mutants runs over the diff's mutants of `cambiumdb-core`, and a weekly workflow runs it over the whole crate. A surviving mutant fails either job; timeouts pass and are listed in the job log and summary.
