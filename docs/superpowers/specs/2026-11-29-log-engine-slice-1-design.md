# Log engine, slice 1: design

**Date:** 2026-11-29 · **Status:** approved by the user 2026-11-29 (revision 5: corrections from the build, see changelog) · **Builds on:** `docs/design/2026-11-29-storage-architecture-comparison.md` (Design B, approved by the user 2026-11-29)

**Revision 5** (after the build; the code is the ground truth): the lower-epoch slot rule is absorbed only while writing the fence, `Unknown` also covers an owner closing, `NotCommitted` is defined as "safe to resubmit", the fence-chase liveness limitation is documented (§6, non-goals), the probe byte budget is approximate, and the defaults table matches `OwnerConfig::default()`.

**Revision 2** folds in a builder check and a *Philosophy of Software Design* review. §9 lists what changed and why.

## 1. Intent

GroveFS is moving from cache tiers over per-object S3 compare-and-swap (Design A) to a **log on object storage with one owner per namespace** (Design B). This first slice builds the engine as a library plus a deterministic simulator. It does not wire the engine into the existing HTTP/gRPC service.

Why this slice first:
- **It is the core both project tracks need.** The product needs multi-writer agent memory with multi-path preconditions, conflict records, and an op log for audit and rollback. The learning track needs a deterministic simulator, later compiled to WASM for blog posts.
- **The public API should wait.** Designing it after the engine's semantics settle (namespaces, multi-path ops, conflict records) avoids carrying Design A's shape forward.

Success means:
1. A Rust API user can open a namespace on a backend and submit ops with requirements on several paths. Each op either commits atomically or produces a typed conflict record. The user can read current state and rebuild state as of any committed sequence number.
2. The same core runs unchanged under the simulator. Thousands of seeded runs, with injected storage faults, crashes and a zombie owner, produce no invariant violations, and any failure replays exactly from its seed.
3. **The delicate logic is the simulated logic.** Ambiguous writes, fencing, retries and recovery all live in the core, so the simulator exercises the real code, not a model of it.

## 2. Goals, non-goals, anti-goals

**Goals**
- A storage vocabulary and a three-operation storage contract. Three backends: in-memory, local filesystem, S3 (S3 Standard, S3 Express, SeaweedFS).
- A conformance suite that every backend passes. Its properties are also checked against the simulator's storage model.
- A sans-IO core: the owner state machine (group commit, requirement validation, conflict records, epoch fencing, ambiguity resolution, retry and deadlines, checkpointing) and a pure `Index` with `replay`.
- A thin tokio driver that runs owners for many namespaces in one process, plus a Rust API.
- A simulator crate with fault injection and invariant checking.
- An example or CLI showing a multi-path op, a conflict record, an `outcome(op_id)` lookup, and a read at an earlier sequence number.
- A benchmark mode that reproduces the spike's group-commit and cold-start measurements through the real engine.

**Non-goals for this slice** (each has a later slice)
- **Service integration:** wiring into HTTP/gRPC, auth, removing Redis.
- **Edge sync:** field-node sync, signatures, inbox ingest, quarantine.
- **Ownership management:** owner leases, failover, standby replicas, cross-process routing. Ownership here is static: the process that opens a namespace owns it. Two processes opening the same namespace is a misconfiguration. It is safe, but slow.
- **Storage reclamation:** compaction, retention, trimming, blob GC. Storage `delete` is not part of this slice.
- **Migration** from the current per-object format. There is no deployed data.
- **Other backends:** GCS and Azure.
- **Fence chase (liveness):** without leases, a new owner may fail to fence an old owner that writes continuously, because each fence attempt can lose the slot race. Safety holds (no double-commit, no fork). Deferred to the failover slice, which adds leases.
- **Linearizable reads.** A fenced zombie may serve stale reads until it next writes.

**Anti-goals** (a failure even if everything else works)
- Correctness that depends on wall-clock time, lease timing, or cache coherence. Safety comes only from create-only writes and the total order of segments.
- The core doing I/O or reading a clock. If the simulator can't drive it deterministically, the slice has failed.
- An acknowledged write missing from the log after a crash, or any op applied twice. This holds unconditionally in this slice; there is no time window.
- Backend detail (ETags, HTTP status codes, SDK types, pagination) reaching the core.

## 3. Constraints

- **Workspace.** Rust, edition 2021. The repo becomes a Cargo workspace, and the existing `grovefs` crate keeps building and passing its tests unchanged.
- **Pure core.** `grovefs-core` has no tokio, no `std::time`, no `rand`, and no filesystem or network access. It must compile for `wasm32-unknown-unknown`.
- **On-disk format.** The bucket is private storage that nothing bypasses, so the format is ours. It must be versioned and checksummed.
- **Backends must enforce create-only writes.** SeaweedFS ≥ 4.55 and AWS S3 (Standard and Express) do. The conformance suite generalizes today's `backend_check` probe.
- **S3 Express listing.** On directory buckets, `ListObjectsV2` returns keys out of lexicographic order and does not support `StartAfter` (AWS ListObjectsV2 reference, checked 2026-11-29). The design therefore never depends on list order or on `after`.
- **Field nodes, when they come,** are Linux-class machines with local disk. Microcontrollers talk to such a node rather than running the engine.
- **Never push to the remote.** Commits go on a feature branch.

## 4. Approaches considered

1. **Sans-IO core + thin async driver (chosen by the user).** The owner is a pure state machine: inputs in, outputs out. The driver connects it to tokio and a real backend. The simulator connects it to a seeded RNG, a simulated clock and a fault-injecting storage model. Determinism and WASM come for free. The cost is that every effect must be spelled out as a value. FoundationDB and TigerBeetle test this way.
2. **Ordinary async code + a deterministic runtime (madsim or turmoil).** Faster to write. But determinism depends on a third-party runtime patching tokio, faults are coarser, and WASM is awkward.
3. **SlateDB underneath, our log on top.** Rejected in the comparison doc. SlateDB GCs its WAL, but our log is the product. It would also hide exactly what the learning track exists to teach.

## 5. Decided design

### 5.1 Crates

| Crate | Contents | Depends on |
|---|---|---|
| `grovefs-core` | Storage vocabulary (§5.2), data model, segment and checkpoint encoding, pure `Index` and `replay`, the `Owner` state machine, conformance properties as trace checks | `bytes`, `serde`, an encoding crate, `sha2`, `crc32c` (no I/O) |
| `grovefs-storage` | Async `Storage` trait over core's vocabulary; `Memory`, `LocalFs` and `S3` backends; the conformance test suite | core, tokio, object_store |
| `grovefs-engine` | Tokio driver: one task per open namespace, executes storage requests, owns the content cache; the Rust API | core, storage |
| `grovefs-sim` | Seeded scheduler, fault-injecting storage model, workload generator, invariant checker, run/replay CLI | core only |

The storage vocabulary lives in core, so the driver's dispatch is a trivial `match` with no translation layer. The simulator's storage model implements the same vocabulary, and its traces are checked against the same conformance properties as the real backends.

### 5.2 Storage contract

In `grovefs-core` (types only):

```rust
pub struct Key(String);                        // validated: no "..", UTF-8, ≤ 1024 bytes
pub enum StorageRequest {
    PutIfAbsent { key: Key, bytes: Bytes },
    Get { key: Key, range: Option<Range<u64>> },
    List { prefix: Key },
}
pub enum StorageResponse {
    Put(Result<PutOutcome, StorageError>),     // PutOutcome = Created | AlreadyExists
    Get(Result<Option<Bytes>, StorageError>),
    List(Result<Vec<Key>, StorageError>),      // complete, UNORDERED
}
pub enum StorageError {
    Transient,    // safe to retry, the request did not take effect
    Ambiguous,    // a put whose effect is unknown (lost response, timeout)
    Permanent(String),
}
```

In `grovefs-storage`: `trait Storage { async fn execute(&self, req: StorageRequest) -> StorageResponse; }`. Typed convenience methods are fine as sugar over it.

- **Backends are honest and dumb.** A backend makes one attempt per request. It reports `Ambiguous` when a put's effect is unknown and never resolves it itself. It drains list pagination internally and returns every key under the prefix. ETags, status codes and SDK errors stay inside the backend.
- **Backends:**
  - `Memory`: a map behind a mutex.
  - `LocalFs`: `O_CREAT|O_EXCL`, write, fsync the file and its directory.
  - `S3`: the `object_store` crate (Apache Arrow; MIT/Apache-2.0, same as GroveFS), using `PutMode::Create` (`If-None-Match: *`) with `S3ConditionalPut::ETagMatch`. Its internal retries are disabled (`max_retries = 0`), and a timed-out or interrupted put is mapped to `Ambiguous`. That keeps ambiguity resolution in core, where the simulator exercises it. It works with general-purpose buckets, directory buckets (`s3_express`) and SeaweedFS.
  - **Verify first.** The plan's first storage task runs the conformance suite against SeaweedFS and checks that a timed-out put surfaces as `Ambiguous`. If either fails, the S3 backend falls back to `aws-sdk-s3`. Nothing above the `Storage` trait changes either way.
- **No mutable manifest and no `delete`.** All objects are written once.
- **Conformance properties.** Written once in core as checks over a request/response trace, run by the test suite against every backend (S3 via SeaweedFS testcontainers in CI) and by the simulator against its model:
  1. With N writers racing `PutIfAbsent` on one key, exactly one gets `Created`.
  2. A key is visible to `Get` and `List` once its put returns `Created`.
  3. `List` returns every key under the prefix (order not required).
  4. A range `Get` returns the right bytes.
  5. A `Get` of a missing key returns `None`.
  6. An `Ambiguous` put either took effect completely or not at all.

### 5.3 Data model

- **Namespace.** A user-chosen name (`[a-z0-9._-]`, ≤ 128 bytes): the unit of ownership, ordering and atomicity. Its objects live under `ns/<name>/`.
- **Seq (u64).** Assigned by the owner to each *committed* op. Contiguous per namespace and never reused. **A path's version is the `Seq` of the op that last wrote it.** Versions never rewind.
- **Op**
  - `op_id: OpId`, 128 bits. Generated by `submit` by default; a caller may supply one to resubmit safely across processes.
  - `origin: String`, the writer id, recorded for provenance.
  - `requirements: BTreeMap<Path, Requirement>`. The map makes duplicate paths unrepresentable.
  - `updates: BTreeMap<Path, Update>`, where `Update = Put { content: Bytes, metadata: Metadata } | Delete`.
  - `reads: BTreeMap<Path, Seq>`, versions the client observed. Recorded for lineage, never validated.
- **Metadata.** A small opaque string map (≤ 4 KiB). `content-type` is just a conventional key. The core does not interpret it.
- **Requirement semantics** (confirmed by the user 2026-11-29):
  - **A path has one of three states:** never written (version 0), live (version = last Put's Seq), or deleted (a tombstone; version = the Delete's Seq).
  - `Absent` holds for never-written or deleted paths.
  - `Exists` holds only for live paths.
  - `VersionIs(v)` holds when the path's version equals `v`, including `v = 0` for never-written and the Seq of a tombstone. That lets a client require "still deleted, as of the delete I saw", which prevents ABA on re-create.
- **Outcome**, op semantics only:
  - `Committed { seq }`.
  - `Conflict { record }`: the failed requirements and the actual versions.
  - `NotCommitted`: this submission was not committed by this owner, for example because it was fenced. It is safe to resubmit to a live owner, since exactly-once dedup makes resubmission harmless. It does not mean the `op_id` is absent from the log.
  - `Unknown`: emitted when the per-op deadline passes, or when the owner closes (fenced or shut down) after the op's batch put was issued. Use `outcome(op_id)` to find out. `op_deadline_us == u64::MAX` disables the deadline.
- **Conflict records are durable.** A rejected op is written to its batch's segment, marked rejected, together with the failed requirements.
- **Exactly-once is unconditional in this slice.** The owner keeps every committed or rejected `op_id` and persists the set in checkpoints. A resubmitted `op_id` returns the stored outcome, whether it was found in the log, in the current batch, or in the batch in flight. The retention slice will bound this by `Seq`, never by time.
- **Read dependencies are on by default.** The `Txn` helper records every read into `reads` automatically. Capture is not configurable in this slice, but it sits behind one internal flag. A later `txn.require_unchanged()` can turn reads into `VersionIs` requirements.

### 5.4 Storage layout per namespace

| Key | Written | Contents |
|---|---|---|
| `ns/<n>/epoch/<20-digit epoch>` | once per owner start | owner instance id |
| `ns/<n>/log/<20-digit segment no>` | once per commit | header + committed and rejected ops |
| `ns/<n>/blob/<sha256 hex>` | before the segment that references it | raw content of updates over the inline threshold (16 KiB, configurable) |
| `ns/<n>/ckpt/<20-digit segment no>` | periodically | checkpoint as of the end of that segment |

- **Segment header:**
  - magic and format version;
  - namespace, segment number, writer epoch;
  - writer token (owner instance id + a random batch nonce);
  - first and last `Seq` (equal-and-empty for a fence segment);
  - SHA-256 of the previous segment (a hash chain);
  - CRC32C of the body.
- **Checkpoint contents:**
  - the full index: `path → { version, location: Inline(segment, offset, len) | Blob(hash), metadata, size, tombstone }`;
  - the last segment number, last `Seq`, and last segment hash, which continue the chain;
  - the epoch;
  - the `op_id → outcome` set;
  - a CRC32C.
- **Finding state without ordered listing.** `List ckpt/` and `List epoch/` return few keys, which the core sorts. The log tail is found by **windowed parallel probing**:
  - The owner keeps up to `probe_window` Gets in flight (default 32), and keeps buffered segment data within `probe_bytes` (default 64 MiB). The byte budget is approximate: it is checked between windows, not per byte.
  - Segments that arrive out of order wait in a reorder buffer, and are replayed strictly in slot order.
  - The tail ends at the first slot that returns `None` once every slot before it has been read.

  The log is dense, so this needs no list order and works on S3 Express. The work is O(tail), and the tail is bounded by the checkpoint interval. Latency is about tail ÷ window round trips: roughly 0.8 s on S3 Standard for a full 1,000-segment tail. CPU cost is the same as sequential reads. Memory is bounded by `probe_bytes`, and small field nodes can lower both settings.
- **No manifest, not even a hint, in this slice.** A Delta-style `_last_checkpoint` hint could be added later to skip listing `ckpt/`. It would be non-authoritative and would not change the format.

### 5.5 Core: `Index`, `replay`, and `Owner`

**Pure functions** (used by the owner, by `state_at`, and by simulator invariants 3 and 5):

```rust
fn replay(checkpoint: Option<Checkpoint>, segments: impl Iterator<Item = Segment>) -> Result<Index, CorruptError>;
impl Index {
    fn get(&self, path) -> Option<&Entry>;
    fn validate(&self, &Requirement) -> bool;
}
fn fetch_for(ns: &Namespace, entry: &Entry) -> (Key, Option<Range<u64>>); // the only place layout→key mapping lives
```

**The owner** is a sans-IO state machine. The full contract:

```rust
pub enum Input {
    Submit { op: Op, tag: ClientTag },
    Tick,
    Storage { req: ReqId, resp: StorageResponse },
}
pub enum Output {
    Storage { req: ReqId, request: StorageRequest },
    Ack { tag: ClientTag, outcome: Outcome },
    Closed { reason: CloseReason },        // terminal: Fenced | Corrupt | StoragePermanent
    WakeAt(Instant),                       // core-defined monotonic instant
}

let (owner, initial_outputs) = Owner::new(config, namespace, instance_id, now);  // starts recovery
owner.handle(input, now);
while let Some(out) = owner.poll() { … }
owner.index() -> &Index;                  // current committed state, pure
owner.outcome(op_id) -> Option<Outcome>;
```

`Owner::new` returns its first outputs, so there is no "must call Start first" ordering rule. `now` is passed in on every call. The core never reads a clock.

**Recovery:**
1. List `epoch/` and claim `max + 1` with `PutIfAbsent`. On `AlreadyExists`, re-list and try again.
2. List `ckpt/`, load the latest checkpoint, probe the log tail with windowed parallel Gets (§5.4), and `replay` in slot order. Verify each segment's CRC and the hash chain.
3. If any replayed segment carries an epoch higher than ours, close with `Fenced`.
4. Write a **fence segment** (empty, with our epoch) at the next slot, then accept submissions.

**Group commit:**
- Each op is validated on arrival against the committed index *plus* the in-flight batch *plus* earlier ops in the building batch. Conflicts are decided immediately but acknowledged only after the segment that records them is durable.
- A batch closes when the window `W` expires (default 10 ms, via `WakeAt`) or at a cap (8 MiB or 10,000 ops).
- Blobs are written first. For a blob, `AlreadyExists` counts as success, since it is content-addressed.
- **Exactly one segment put is in flight at a time,** at slot `last + 1`. Acks are emitted only once that slot is known to hold our bytes.

**Slot rule: one rule for every non-`Created` result.** A batch's bytes are frozen once its first put is issued, and retries re-send the identical bytes. On `AlreadyExists`, `Ambiguous` or `Transient` at slot `s`, the owner GETs `s`:

| GET result | Meaning | Action |
|---|---|---|
| our writer token | our batch committed | ack the batch, move on |
| `None` | nothing landed | re-put the identical bytes, with backoff via `WakeAt` |
| same epoch, different nonce | impossible by construction | close `Corrupt` |
| higher epoch | we are fenced | close `Fenced`: the in-flight batch and the building batch both ack `NotCommitted` |
| lower epoch, while writing our fence segment (recovery) | a zombie predecessor committed first | absorb it: replay it as history and retry the fence at `s + 1` |
| lower epoch, while serving (batch put) | impossible under honest storage: the fence at a lower slot already fenced the predecessor | close `Corrupt` (the sim found none in 10,000 seeds) |
| GET itself fails | still unknown | retry the GET with backoff |

**Deadlines.** If an op's deadline passes (default 30 s) while its slot is still unresolved, the client is acked `Unknown`. The owner keeps resolving, and `outcome(op_id)` reports the truth once it is known. If the owner closes after the op's batch put was issued, the op is acked `Unknown` as well; after close, `outcome` may stay empty and the client resubmits to a new owner. The owner never writes slot `s + 1` until slot `s` is resolved.

**Checkpoints** are written every K segments or M bytes of log (defaults 1,000 and 256 MiB), off the commit path.

### 5.6 Driver and Rust API (`grovefs-engine`)

- One tokio task per open namespace runs its owner. Idle namespaces cost no timers.
- **The driver is mechanical.** For each `Output::Storage` it calls `storage.execute(request)` once and feeds the response back. It sleeps until `WakeAt`. It makes no retry, backoff or ambiguity decisions.
- **The driver owns the single content cache.** It is a bounded memory cache of segment and blob bytes, with an optional local-disk directory if simple; otherwise that is deferred. It uses `fetch_for` to turn index entries into keys.

```rust
let engine = Engine::new(storage, config);
let ns = engine.open("workspace-a").await?;             // Result<Namespace, OpenError { Corrupt, Fenced, Storage }>
let out = ns.submit(op).await?;                          // Result<Outcome, Closed>
let out = ns.outcome(op_id).await?;                      // Option<Outcome>, exact lookup
let v   = ns.read("a/b").await?;                         // Option<(Entry, Bytes)>
let mut tx = ns.txn();                                   // records reads; tx.require(..); tx.put(..); tx.commit().await
let snapshot = ns.state_at(seq).await?;                  // checkpoint ≤ seq + replay, via core::replay
```

`Closed` is terminal. A closed namespace handle stays closed, and the driver never reopens it automatically.

### 5.7 Simulator (`grovefs-sim`)

- **Setup:** a seeded RNG and a simulated clock. One owner, or two to model a zombie (both start, and the RNG chooses interleavings). N clients generate random multi-path ops with requirements, some of them deliberately stale, and some resubmit `op_id`s.
- **Storage model:** implements core's storage vocabulary and the conformance properties. Fault injection includes:
  - latency drawn from a profile (SeaweedFS-local, S3 Standard and S3 Express profiles, using measured numbers);
  - a put that lands but returns `Ambiguous`;
  - a put that returns `Ambiguous` without landing;
  - `Transient` errors on any request;
  - an owner crash at any step, followed by restart.
- **Invariants,** checked after every step and at the end:
  1. Every `Committed` ack appears in the log exactly once, at its `Seq`.
  2. Segment numbers and `Seq` are contiguous, and the hash chain verifies.
  3. `replay` from scratch shows every committed op's requirements held at its position.
  4. Every `Conflict` names a requirement that was false at that position.
  5. Recovery after a crash reproduces the pre-crash committed state exactly.
  6. Versions never decrease.
  7. No `op_id` commits twice, ever.
  8. After a fence segment for epoch e, no segment from an epoch below e follows it.
  9. Every `Unknown` eventually resolves via `outcome(op_id)` to the log's truth.
  10. Storage traces satisfy the conformance properties.
- **CLI:** `grovefs-sim run --seeds 0..10000`, `grovefs-sim replay --seed S --trace`. CI runs a fixed seed range.

## 6. Measurements

From the spike: branch `spike/storage-measurements`, reports `docs/design/measurements/2026-11-29-seaweedfs-local.md` and `docs/design/measurements/2026-11-29-aws-us-west-2.md`. AWS was measured from a c7i.large in the same availability zone (usw2-az1) as the S3 Express bucket, one run each, against empty buckets. SeaweedFS ran in local docker with no network hop.

| | SeaweedFS (local) | S3 Standard | S3 Express |
|---|---|---|---|
| 4 KiB put p50 / p99, create-only | 1.6 / – ms | 26.5 / 40.5 ms | 7.4 / 8.3 ms |
| Racing create-only on one key: winner / loser p50 | 1.5–8 ms / 2 ms–6 s (stalls) | ~21 / ~80 ms | ~7 / ~9 ms |
| Atomicity violations (racing creators) | 0 | 0 in 600 keys | 0 in 600 keys |
| Ack p50 / p99 at 1,000 ops/s, W = 10 ms | 10 / 18.5 ms | 44 / 83 ms | 17 / 27 ms |
| Ack p50 / p99 at 1,000 ops/s, W = 50 ms | – | 65 / 108 ms | 37 / 66 ms |
| Serial owner, W = 0: segments/s | ~610 | ~40 | ~138 |
| Cold start, 1M paths (66 MB checkpoint) | 288 ms | 1.09 s | 0.72 s |

What this changes:
- **The comparison doc's numbers were too pessimistic for small objects in the same AZ.** S3 Standard puts are ~25 ms, not 50–100 ms. 50–100 ms holds only for MB-sized objects, and probably across AZs, which was not measured. Serial commits reach ~40/s, not ~15/s.
- **Create-only is atomic on all three backends.** Only SeaweedFS stalls losers, for seconds. The design does not make fence collisions rare for an actively-writing zombie: without leases a new owner can chase such a writer indefinitely (see non-goals, "fence chase"). Safety is unaffected.
- **Batching needs a window on S3 Standard.** At 5,000 ops/s, W = 0 gave p99 232 ms; W = 10 ms brought it to 70 ms.
- **Cold start is about 1 s at 1M paths** on Standard. That is acceptable, and it sets the checkpoint size budget.

Defaults confirmed from these numbers (the full table is below):
- **W = 10 ms.** A per-backend override is expected: 0–5 ms suits Express and SeaweedFS.
- **Op deadline 30 s.** It comfortably covers SeaweedFS's 6 s loser stalls.
- **Checkpoint every 1,000 segments or 256 MiB.**
- **Simulator latency profiles** use the p50/p99 rows above.

`OwnerConfig::default()`:

| Field | Default |
|---|---|
| `window_us` | 10,000 (10 ms) |
| `max_batch_bytes` | 8 MiB |
| `max_batch_ops` | 10,000 |
| `inline_threshold` | 16 KiB |
| `op_deadline_us` | 30,000,000 (30 s; `u64::MAX` disables) |
| `checkpoint_every_segments` | 1,000 |
| `checkpoint_every_bytes` | 256 MiB |
| `probe_window` | 32 |
| `probe_bytes` | 64 MiB |
| `backoff_initial_us` | 10,000 (10 ms) |
| `backoff_max_us` | 1,000,000 (1 s) |

Not measured: cross-AZ clients, contended `If-Match` (irrelevant to this design), large or full buckets, and repeated runs.

## 7. Left to the builder

- Binary encodings, as long as they are versioned and checksummed as above.
- Internal module layout inside each crate.
- The cache eviction policy, and whether to include the local-disk cache (include it if small, otherwise defer it and say so).
- Whether `LocalFs` keys are nested directories or escaped flat names.
- Backoff constants.
- How the conformance trace checks are wired into tests (a macro or generic functions).

## 8. Calls made by Claude, to check while reading

- No mutable manifest. Find state by listing `ckpt/` and `epoch/` and probing the log tail. This replaces the comparison doc's "small manifest" and makes S3 Express work.
- Fencing by epoch claims, fence segments, and the slot rule, with no leases in this slice.
- One segment put in flight at a time.
- Rejected ops are recorded durably as conflict records.
- Exactly-once is unconditional, with `op_id`s persisted in checkpoints until a retention slice bounds them by `Seq`.
- `content_type` becomes opaque metadata.
- Defaults, confirmed against the measurements in §6: W = 10 ms (with a per-backend override), 16 KiB inline threshold, 30 s op deadline, a checkpoint every 1,000 segments or 256 MiB.
- The S3 backend uses `object_store`, with retries off and timeouts mapped to `Ambiguous`. If the first storage task's verification fails, it falls back to aws-sdk-s3.
- Recovery probes the log tail in parallel, capped by both count and bytes.
- Segments are hash-chained now; signatures come in a later slice.

## 9. Changes in revision 2

**From the builder check:**
- **Equal-epoch case.** A slot's bytes are frozen once its first put is issued, and the slot rule covers the equal-epoch case.
- **Exactly-once.** It is unconditional, deduplicating against the log, the in-flight batch and the building batch, not inside a time window.
- **Checkpoint contents.** A checkpoint carries chain state and `op_id`s, not just the index.
- **S3 Express.** It can't list in order, so the log tail is found by probing.
- **`Closed` is terminal,** with no automatic reopen.
- **Replay edge cases.** A higher epoch seen during replay closes the owner. A lower epoch after our fence closes it as `Corrupt`. A collision revalidates both batches.

**From the POSD review:**
- **Ambiguity and retries move into the core.** Ambiguity resolution and retry policy now live in core, not split across backend, driver and owner. Backends are honest and the driver is mechanical, so the delicate logic is the simulated logic.
- **`NotCommitted` and `outcome(op_id)`.** Added so callers can always resolve an outcome. `submit` generates `op_id`s.
- **Error channel.** The API now has one: `OpenError` and `Closed`.
- **Pure `Index` and `replay`** in core. `state_at` uses them, `fetch_for` is the single layout-to-key mapping, and there is one cache.
- **Storage vocabulary** lives in core. The simulator's model is checked against the same conformance properties.
- **Narrower interfaces.** `list` drains pagination and returns everything. `delete` is dropped. Maps make duplicate paths unrepresentable. Metadata is opaque. The `Input`/`Output` contract is pinned in the spec.
