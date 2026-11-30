# Log Engine Slice 1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the log-on-object-storage engine as a library: a sans-IO owner core, a three-request storage contract with Memory/LocalFs/S3 backends, a tokio driver with a Rust API, and a deterministic simulator that exercises the real core.

**Architecture:** `grovefs-core` holds every decision: the data model, encoding, `Index`/`replay`, the `Owner` state machine, and conformance checks. It does no I/O and reads no clock. `grovefs-storage` executes storage requests. `grovefs-engine` pumps owners on tokio. `grovefs-sim` pumps the same owners with a seeded scheduler and fault-injecting storage. Tasks are grouped into **waves**: tasks in one wave touch disjoint files and may run concurrently, each in its own git worktree, merged in task order at the end of the wave.

**Tech Stack:** Rust 1.94 (edition 2021), tokio, object_store 0.14 (S3), async-trait, bytes, serde, sha2, crc32c, rand + rand_chacha (sim and engine only), testcontainers 0.27 with SeaweedFS 4.55.

**Spec:** `docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md` (rev 4, approved). Read §5 before any task; the state machine is §5.5. The walkthrough artifact's S1–S11 and T1–T25 names are used below.

## Global Constraints

- The repo becomes a Cargo workspace; the existing `grovefs` crate at the root keeps building and its tests keep passing unchanged.
- `grovefs-core` has no tokio, no `std::time`, no `rand`, no filesystem or network access. It must build with `cargo build -p grovefs-core --target wasm32-unknown-unknown`.
- Time enters the core only as `Instant(u64)` (microseconds) passed into `Owner::new` / `Owner::handle`.
- Keys: `ns/<n>/epoch/<20-digit>`, `ns/<n>/log/<20-digit>`, `ns/<n>/blob/<sha256 hex>`, `ns/<n>/ckpt/<20-digit>`; numbers are zero-padded to 20 digits.
- Namespace names: `[a-z0-9._-]`, 1–128 bytes. Metadata: at most 4 KiB encoded.
- Defaults (`OwnerConfig::default()`): window 10 ms, batch cap 8 MiB or 10,000 ops, inline threshold 16 KiB, op deadline 30 s, checkpoint every 1,000 segments or 256 MiB, probe window 32 Gets, probe budget 64 MiB, backoff 10 ms doubling to 1 s.
- Segment header: magic `b"GFSL"`, format version `1`, namespace, segment number, epoch, writer token `(instance_id: [u8;16], batch_counter: u64)`, first and last `Seq`, the previous segment's SHA-256, and a CRC32C of the body. A checkpoint carries a CRC32C.
- Exactly-once is unconditional. Every committed or rejected `op_id` is remembered and stored in checkpoints.
- Backends make one attempt per request. The S3 backend sets `object_store` retries to 0 and maps a timed-out or interrupted put to `StorageError::Ambiguous`.
- Never push. Commit on the feature branch only. Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Verification gate for every task: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p <crate(s) touched>`. Run the root crate's tests too (`cargo test -p grovefs --test unit`) when `Cargo.toml` at the root changes.

## Review Focus

1. **Out-of-order probe results.** Recovery Gets for slots k+1..k+32 complete in any order, and replay must still apply segments strictly in slot order. Pinned by `probe_replays_in_slot_order_when_gets_complete_reversed` (Task 7).
2. **A duplicate `op_id` while the original is still in flight or building.** It must return the original's outcome and must not appear twice in the log. Pinned by `duplicate_op_id_in_building_batch_is_not_logged_twice` (Task 8).
3. **A crash between the blob write and the segment write.** It leaves an orphan blob. Recovery must still succeed, and a resubmitted op must reuse the blob (`AlreadyExists` counts as stored). Pinned by `orphan_blob_then_resubmit_commits` (Task 8).
4. **Empty and boundary content.** A 0-byte put, exactly 16 KiB (inline), and 16 KiB + 1 (blob) all read back byte-identical. Pinned by `inline_threshold_boundaries_round_trip` (Task 13).
5. **Two owners started on one namespace (misconfiguration).** One ends `Closed(Fenced)`, the other keeps serving, and no acknowledged op is lost. Pinned by sim invariant 8 under `two_owner_seeds` (Task 14).

---

## Waves and dependencies

| Wave | Tasks (run concurrently within a wave) | Needs |
|---|---|---|
| 0 | T1 workspace + shared types + interface stubs | — |
| 1 | T2 encoding · T3 Index/replay · T4 Memory/LocalFs + conformance · T6 driver (mock machine) · T11 sim harness (mock machine); then T5 S3 backend once T4 is merged | T1 (T5 also needs T4) |
| 2 | T7 owner recovery → T8 owner serving → T9 owner slot rule + deadlines → T10 checkpointer (sequential: same module) | T2, T3 |
| 3 | T12 Rust API and T14 simulator on the real owner, in parallel; then T13 engine integration + demo + bench once T12 is merged | T4–T11 |
| 4 | T15 docs (README section, ARCHITECTURE note, crate READMEs) | T12–T14 |

T1 creates every module file as an empty stub and declares it in each crate's `lib.rs`, so parallel tasks never edit the same `lib.rs` line. A task adds dependencies only to its own crate's `Cargo.toml`. If two tasks in one wave add a dependency to the same crate (T4 and T5 both touch `grovefs-storage`), the merge keeps both lines.

---

### Task 1: Workspace, shared types, interface stubs

**Files:**
- Modify: `Cargo.toml` (add `[workspace]` with members `".", "crates/grovefs-core", "crates/grovefs-storage", "crates/grovefs-engine", "crates/grovefs-sim"`; `resolver = "2"`)
- Create: `crates/grovefs-core/{Cargo.toml, src/lib.rs, src/types.rs, src/storage.rs, src/owner/mod.rs, src/encoding.rs, src/index.rs, src/keys.rs, src/conformance.rs}`
- Create: `crates/grovefs-storage/{Cargo.toml, src/lib.rs, src/memory.rs, src/localfs.rs, src/s3.rs, src/conformance.rs}`
- Create: `crates/grovefs-engine/{Cargo.toml, src/lib.rs, src/driver.rs, src/api.rs}`
- Create: `crates/grovefs-sim/{Cargo.toml, src/lib.rs, src/main.rs}`
- Test: `crates/grovefs-core/tests/types_test.rs`

**Interfaces (Produces; every later task codes against these exact names):**

```rust
// grovefs-core::types
pub struct Instant(pub u64);            // µs, monotonic, from the caller
pub struct Seq(pub u64);                // 0 = never written
pub struct SegNo(pub u64);
pub struct Epoch(pub u64);
pub struct OpId(pub [u8; 16]);
pub struct InstanceId(pub [u8; 16]);
pub struct ReqId(pub u64);
pub struct ClientTag(pub u64);
pub struct Namespace(String);           // Namespace::new(&str) -> Result<Self, NameError>
pub struct Path(String);                // Path::new(&str) -> Result<Self, NameError>: 1..=1024 bytes, no "..", no leading '/'
pub type Metadata = BTreeMap<String, String>;   // ≤ 4 KiB encoded, checked by Op::validate
pub enum Requirement { VersionIs(Seq), Absent, Exists }
pub enum Update { Put { content: Bytes, metadata: Metadata }, Delete }
pub struct Op { pub op_id: OpId, pub origin: String,
  pub requirements: BTreeMap<Path, Requirement>, pub updates: BTreeMap<Path, Update>, pub reads: BTreeMap<Path, Seq> }
pub struct FailedRequirement { pub path: Path, pub required: Requirement, pub actual: Seq, pub actual_live: bool }
pub struct ConflictRecord { pub failed: Vec<FailedRequirement> }
pub enum Outcome { Committed { seq: Seq }, Conflict { record: ConflictRecord }, NotCommitted, Unknown }
pub enum Location { Inline { segment: SegNo, range: Range<u32> }, Blob { hash: [u8; 32] }, Tombstone }
pub struct Entry { pub version: Seq, pub location: Location, pub metadata: Metadata, pub size: u64 }
pub struct WriterToken { pub instance: InstanceId, pub batch: u64 }
pub enum Content { Inline { bytes: Bytes, range: Range<u32> }, Blob { hash: [u8; 32], size: u64 } }
pub enum LoggedUpdate { Put { content: Content, metadata: Metadata }, Delete }
pub enum LogStatus { Committed { seq: Seq }, Rejected { record: ConflictRecord } }
pub struct LogEntry { pub op_id: OpId, pub origin: String, pub status: LogStatus,
  pub updates: BTreeMap<Path, LoggedUpdate>, pub reads: BTreeMap<Path, Seq> }
pub struct SegmentHeader { pub namespace: Namespace, pub segment: SegNo, pub epoch: Epoch, pub writer: WriterToken,
  pub first_seq: Seq, pub last_seq: Seq, pub prev_hash: [u8; 32] }
pub struct Segment { pub header: SegmentHeader, pub entries: Vec<LogEntry> }   // a fence segment has no entries
pub struct Checkpoint { pub namespace: Namespace, pub segment: SegNo, pub last_seq: Seq, pub last_hash: [u8; 32],
  pub epoch: Epoch, pub entries: BTreeMap<Path, Entry>, pub outcomes: BTreeMap<OpId, Outcome> }
pub struct OwnerConfig { pub window_us: u64, pub max_batch_bytes: u64, pub max_batch_ops: u32, pub inline_threshold: u32,
  pub op_deadline_us: u64, pub checkpoint_every_segments: u64, pub checkpoint_every_bytes: u64,
  pub probe_window: u32, pub probe_bytes: u64, pub backoff_initial_us: u64, pub backoff_max_us: u64 }  // Default = Global Constraints values

pub struct CorruptError { pub reason: String }   // used by encoding (T2), index/replay (T3), owner

// grovefs-core::storage
pub struct Key(String);   // Key::new(String) -> Result<Key, NameError>: UTF-8, ≤1024 bytes, no ".."
pub enum StorageRequest { PutIfAbsent { key: Key, bytes: Bytes }, Get { key: Key, range: Option<Range<u64>> }, List { prefix: Key } }
pub enum PutOutcome { Created, AlreadyExists }
pub enum StorageError { Transient, Ambiguous, Permanent(String) }
pub enum StorageResponse { Put(Result<PutOutcome, StorageError>), Get(Result<Option<Bytes>, StorageError>), List(Result<Vec<Key>, StorageError>) }

// grovefs-core::conformance (type only; Task 4 implements check)
pub struct TraceEvent { pub req: StorageRequest, pub resp: StorageResponse, pub start: Instant, pub end: Instant }

// grovefs-core::owner (stubs with todo!() bodies; Task 7 fills them)
pub enum Input { Submit { op: Op, tag: ClientTag }, Tick, Storage { req: ReqId, resp: StorageResponse } }
pub enum CloseReason { Fenced, Corrupt(String), StoragePermanent(String) }
pub enum Output { Storage { req: ReqId, request: StorageRequest }, Ack { tag: ClientTag, outcome: Outcome },
  Closed { reason: CloseReason }, WakeAt(Instant) }
pub trait StateMachine { fn handle(&mut self, input: Input, now: Instant); fn poll(&mut self) -> Option<Output>; }
pub struct Owner { /* private */ }
impl Owner {
  pub fn new(config: OwnerConfig, namespace: Namespace, instance: InstanceId, now: Instant) -> (Owner, Vec<Output>);
  pub fn index(&self) -> &Index;
  pub fn outcome(&self, op_id: &OpId) -> Option<Outcome>;
}
impl StateMachine for Owner { .. }

// grovefs-core::index (stub; Task 3 fills)
pub struct Index { /* private */ }

// grovefs-storage
#[async_trait::async_trait]
pub trait Storage: Send + Sync { async fn execute(&self, req: StorageRequest) -> StorageResponse; }
```

All types derive `Debug, Clone, PartialEq, Eq` (plus `Ord, Hash` on ids, `Path` and `Key`), and `serde::{Serialize, Deserialize}` where they appear in a segment or checkpoint.

- [ ] **Step 1: Write the failing tests** in `crates/grovefs-core/tests/types_test.rs`

```rust
#[test] fn namespace_rejects_uppercase_slash_and_empty() {
    assert!(Namespace::new("workspace-a.v2_1").is_ok());
    for bad in ["", "A", "a/b", &"x".repeat(129)] { assert!(Namespace::new(bad).is_err(), "{bad}"); }
}
#[test] fn path_rejects_dotdot_leading_slash_and_overlong() {
    assert!(Path::new("a/b.txt").is_ok());
    for bad in ["", "/a", "a/../b", &"p".repeat(1025)] { assert!(Path::new(bad).is_err(), "{bad}"); }
}
#[test] fn key_rejects_dotdot() { assert!(Key::new("ns/a/log/1".into()).is_ok()); assert!(Key::new("ns/../x".into()).is_err()); }
#[test] fn owner_config_defaults_match_spec() {
    let c = OwnerConfig::default();
    assert_eq!((c.window_us, c.max_batch_bytes, c.max_batch_ops, c.inline_threshold), (10_000, 8 << 20, 10_000, 16 << 10));
    assert_eq!((c.op_deadline_us, c.checkpoint_every_segments, c.checkpoint_every_bytes), (30_000_000, 1_000, 256 << 20));
    assert_eq!((c.probe_window, c.probe_bytes, c.backoff_initial_us, c.backoff_max_us), (32, 64 << 20, 10_000, 1_000_000));
}
#[test] fn op_validate_rejects_metadata_over_4kib() { /* Op with one Put whose metadata value is 4097 bytes → Op::validate() is Err */ }
```

Also add `pub fn validate(&self) -> Result<(), NameError>` on `Op` (metadata size, non-empty `updates`).

- [ ] **Step 2: Run and see it fail.** `cargo test -p grovefs-core --test types_test` → compile errors (types don't exist).
- [ ] **Step 3: Implement** the workspace, the four crates, the types above, the empty module stubs, and `todo!()` bodies for `Owner`. Run `rustup target add wasm32-unknown-unknown`.
- [ ] **Step 4: Verify.**
  - `cargo test -p grovefs-core --test types_test` → 5 passed.
  - `cargo build -p grovefs-core --target wasm32-unknown-unknown` → ok.
  - `cargo build --workspace` → ok.
  - `cargo test -p grovefs --test unit` → 113 passed.
- [ ] **Step 5: Commit** with message `feat(core): workspace, shared types and interface stubs for the log engine`.

---

### Task 2: Segment and checkpoint encoding, key naming (wave 1)

**Files:** Modify `crates/grovefs-core/src/encoding.rs`, `src/keys.rs`. Test `crates/grovefs-core/tests/encoding_test.rs`.

**Interfaces:**
- Consumes: the T1 types.
- Produces:
  - `encode_segment(&Segment) -> Bytes`, which fills each `Content::Inline.range` with the byte range of that content inside the returned buffer. The caller passes inline bytes in `Content::Inline.bytes`, and the input `range` is ignored.
  - `decode_segment(&[u8]) -> Result<Segment, CorruptError>`.
  - `segment_hash(&[u8]) -> [u8; 32]` (SHA-256 of the full encoded segment).
  - `encode_checkpoint(&Checkpoint) -> Bytes` and `decode_checkpoint(&[u8]) -> Result<Checkpoint, CorruptError>`.
  - `CorruptError` is defined in Task 1; use it, don't redefine it.
  - `keys::{epoch(&Namespace, Epoch) -> Key, log(&Namespace, SegNo) -> Key, blob(&Namespace, &[u8;32]) -> Key, ckpt(&Namespace, SegNo) -> Key, parse_number(&Key) -> Option<u64>}` plus prefix helpers `epoch_prefix`, `log_prefix`, `ckpt_prefix`.

Encoding is the builder's choice: postcard, bincode, or hand-rolled are all fine. It must be versioned (magic `GFSL` + version 1) and checksummed (CRC32C over everything after the header CRC field).

- [ ] **Step 1: Write the failing tests:**
  - `segment_round_trips_with_inline_ranges`: an inline Put's bytes equal `encoded[range]`.
  - `fence_segment_round_trips_with_no_entries`.
  - `flipped_body_byte_fails_crc`: decode returns Err.
  - `wrong_magic_or_version_is_corrupt`.
  - `checkpoint_round_trips_including_outcomes`.
  - `keys_are_zero_padded_to_20_digits`: `keys::log(&ns, SegNo(7))` is `"ns/<n>/log/00000000000000000007"`, and `parse_number` returns 7.
  - `blob_key_is_lowercase_hex`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test encoding_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify** that test plus the wasm32 build.
- [ ] **Step 5: Commit** with message `feat(core): versioned, checksummed segment and checkpoint encoding`.

---

### Task 3: Index, validation, replay, fetch_for (wave 1)

**Files:** Modify `crates/grovefs-core/src/index.rs`. Test `crates/grovefs-core/tests/index_test.rs`.

**Interfaces:**
- Consumes: the T1 types. Works on decoded `Segment`/`Checkpoint` values only, never on bytes.
- Produces:
  - `Index::empty() -> Index`, `Index::from_checkpoint(&Checkpoint) -> Index`.
  - `Index::get(&self, &Path) -> Option<&Entry>`.
  - `Index::version(&self, &Path) -> Seq`, which returns 0 when the path was never written.
  - `Index::check(&self, &Path, &Requirement) -> Result<(), FailedRequirement>`.
  - `Index::apply_segment(&mut self, &Segment) -> Result<(), CorruptError>`, which applies only `Committed` entries and checks continuity: first_seq is last_seq + 1, and the segment number is last + 1.
  - Accessors `last_seq()`, `last_segment()`, `last_hash()`, `epoch_seen_max()`.
  - `Index::set_last_hash(&mut self, [u8; 32])`.
  - `Index::outcomes(&self) -> &BTreeMap<OpId, Outcome>`, recording both committed and rejected entries.
  - `Index::to_checkpoint(&self, &Namespace) -> Checkpoint`.
  - `replay(Option<Checkpoint>, impl IntoIterator<Item = (Segment, [u8; 32])>) -> Result<Index, CorruptError>`. Each item carries its `segment_hash`, and replay checks `prev_hash` linkage.
  - `fetch_for(&Namespace, &Entry) -> Option<(Key, Option<Range<u64>>)>`, which returns `None` for a tombstone.

Requirement semantics (spec §5.3, confirmed):
- `Absent` holds for a path that was never written or is tombstoned.
- `Exists` holds only for a live path.
- `VersionIs(v)` holds when the version equals v, including v = 0 and a tombstone's version.

- [ ] **Step 1: Write the failing tests:**
  - `absent_holds_for_never_written_and_tombstone`.
  - `exists_only_for_live`.
  - `version_is_matches_tombstone_seq_and_zero`.
  - `rejected_entries_do_not_change_state_but_record_outcome`.
  - `apply_rejects_seq_gap` and `apply_rejects_segment_gap`.
  - `replay_checks_hash_chain`: tampering with `prev_hash` gives Err.
  - `replay_from_checkpoint_equals_replay_from_scratch`.
  - `fetch_for_inline_gives_segment_key_and_range`.
  - `fetch_for_tombstone_is_none`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test index_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify** that test plus the wasm32 build.
- [ ] **Step 5: Commit** with message `feat(core): Index with requirement checks, replay and fetch_for`.

---

### Task 4: Conformance checker, Memory and LocalFs backends (wave 1)

**Files:**
- Modify `crates/grovefs-core/src/conformance.rs`.
- Modify `crates/grovefs-storage/src/{memory.rs, localfs.rs, conformance.rs}`.
- Tests: `crates/grovefs-core/tests/conformance_test.rs` and `crates/grovefs-storage/tests/backends_test.rs`.

**Interfaces:**
- Consumes: the T1 storage vocabulary and the `Storage` trait.
- Produces:
  - `grovefs_core::conformance::{check(&[TraceEvent]) -> Result<(), Violation>, Violation { property: u8, detail: String }}` (`TraceEvent` is defined in Task 1).
  - `grovefs_storage::{MemoryStorage::new(), LocalFsStorage::new(root: PathBuf) -> io::Result<Self>}`.
  - `grovefs_storage::conformance::run_suite(storage: Arc<dyn Storage>, prefix: &str) -> Vec<TraceEvent>`. It runs the spec §5.2 scenarios and returns the trace. Callers then assert that `check(&trace)` is Ok.
  - `grovefs_storage::conformance::RecordingStorage<S>`: a wrapper that records a trace from any `Storage`.

The `check` properties (numbering from spec §5.2):
1. At most one `Created` per key.
2. After a `Created` ends at t, every Get starting after t returns those bytes, and every List starting after t contains the key.
3. List includes every key whose put completed before the List started.
4. A range Get returns the matching byte slice of the stored object.
5. A Get of a key never put returns None.
6. After an `Ambiguous` put, later Gets either all return None or all return exactly the put's bytes, until some other put to that key is `Created`.

`LocalFs` creates with `O_CREAT|O_EXCL`, writes to a temp file then `link`s it into place, or writes and fsyncs the file and then its directory. Keys map to nested directories (builder's choice, stated in a code comment). List walks the prefix directory.

- [ ] **Step 1: Write the failing tests.**
  - Core tests, from hand-built traces:
    - `two_created_for_one_key_violates_property_1`;
    - `stale_get_after_created_violates_property_2`;
    - `ambiguous_then_flipflop_gets_violates_property_6`;
    - `clean_trace_passes`.
  - Storage tests:
    - `memory_passes_suite`;
    - `localfs_passes_suite` (tempdir);
    - `localfs_racing_creators_one_winner`, with 8 tokio tasks racing one key 100 times;
    - `list_returns_all_keys_unordered_ok`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test conformance_test` and `cargo test -p grovefs-storage --test backends_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify** both commands, and confirm the core still builds for wasm32.
- [ ] **Step 5: Commit** with message `feat(storage): conformance checker, Memory and LocalFs backends`.

---

### Task 5: S3 backend on object_store, with verification (wave 1)

**Files:**
- Modify `crates/grovefs-storage/src/s3.rs` and `crates/grovefs-storage/Cargo.toml`, adding `object_store = { version = "0.14", features = ["aws"] }`.
- Test `crates/grovefs-storage/tests/s3_test.rs`. It starts its own SeaweedFS `chrislusf/seaweedfs:4.55` via testcontainers; copy the startup pattern from `tests/common/mod.rs:136-170`.

**Interfaces:**
- Consumes: the `Storage` trait, and `run_suite`/`check` from T4. If T4 has not merged yet, write the test against those names; it compiles after the wave merge.
- Produces: `S3Storage::new(cfg: S3Config) -> Result<Self, StorageError>` with `S3Config { bucket, region, endpoint: Option<String>, allow_http: bool, access_key: Option<String>, secret_key: Option<String>, express: bool, request_timeout: Duration }`.

Required behaviour:
- **Puts:** `PutMode::Create` with `S3ConditionalPut::ETagMatch`. Map `AlreadyExists` to `PutOutcome::AlreadyExists`.
- **No retries:** `RetryConfig { max_retries: 0, .. }`.
- **Put error mapping:** timeout, interrupted connection, or a 5xx on a put → `Ambiguous`. 429/503 SlowDown on a put also → `Ambiguous`, because the server may have applied it. Auth or other 4xx → `Permanent`.
- **Get and List error mapping:** a network error or 5xx → `Transient`.
- **List** drains all pages.
- **Express:** set `S3Config.express` through `with_s3_express`.

- [ ] **Step 1: Write the failing tests:**
  - `seaweedfs_passes_conformance_suite`.
  - `seaweedfs_racing_creators_one_winner`: 4 clients, 50 keys.
  - `put_timeout_maps_to_ambiguous`: point the client at a local TCP listener that accepts and never responds, with `request_timeout` 200 ms. A put must return `Err(Ambiguous)`.
  - `get_timeout_maps_to_transient`.
  - `wrong_credentials_are_permanent`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-storage --test s3_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify.** If `seaweedfs_passes_conformance_suite` or `put_timeout_maps_to_ambiguous` cannot pass with object_store, stop and report `DONE_WITH_CONCERNS` with the failing evidence. The fallback to `aws-sdk-s3` is a controller ruling (spec §5.2), not an implementer choice.
- [ ] **Step 5: Commit** with message `feat(storage): S3 backend on object_store with create-only puts and honest errors`.

---

### Task 6: Tokio driver against a mock machine (wave 1)

**Files:** Modify `crates/grovefs-engine/src/driver.rs`. Test `crates/grovefs-engine/tests/driver_test.rs`.

**Interfaces:**
- Consumes: `StateMachine`, `Input`, `Output`, `Storage`, `Instant`.
- Produces:
  - `Driver::spawn<M: StateMachine + Send + 'static>(machine: M, initial: Vec<Output>, storage: Arc<dyn Storage>, clock: Arc<dyn Clock>) -> DriverHandle<M>`.
  - `trait Clock: Send + Sync { fn now(&self) -> Instant; }` and `SystemClock` (monotonic µs since process start).
  - `DriverHandle::submit(&self, op: Op) -> impl Future<Output = Result<Outcome, Closed>>`.
  - `DriverHandle::query<R: Send + 'static>(&self, f: impl FnOnce(&M) -> R + Send + 'static) -> impl Future<Output = Result<R, Closed>>`.
  - `DriverHandle::closed(&self) -> Option<CloseReason>`.
  - `Closed { reason: CloseReason }`.

Mechanics (spec §5.6):
- Run each `Output::Storage` once via `storage.execute`, concurrently, and feed back `Input::Storage { req, resp }`.
- `WakeAt(t)` → sleep until the clock reaches t, then `Input::Tick`. Only the latest `WakeAt` is kept.
- `Ack` resolves the matching submit (`ClientTag` is allocated by the handle).
- `Closed` fails every pending and future submit or query with `Closed`, and the task ends.
- No retries and no backoff in the driver.

- [ ] **Step 1: Write the failing tests** with a hand-written `MockMachine` that records inputs and emits scripted outputs:
  - `each_storage_output_executes_exactly_once` (counts calls on an in-test `CountingStorage` stub; do not depend on Task 4's backends);
  - `storage_response_is_fed_back_with_same_req_id`;
  - `ack_resolves_the_matching_submit`;
  - `wake_at_produces_one_tick_after_deadline` (tokio paused time);
  - `closed_fails_pending_and_future_submits`;
  - `query_sees_machine_state`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-engine --test driver_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify.**
- [ ] **Step 5: Commit** with message `feat(engine): mechanical tokio driver for core state machines`.

---

### Task 11: Simulator harness against a mock machine (wave 1)

**Files:**
- Modify `crates/grovefs-sim/src/lib.rs` and add `src/{scheduler.rs, storage_model.rs, faults.rs, workload.rs}`; declare them only in `grovefs-sim/src/lib.rs`, which this task owns.
- Test `crates/grovefs-sim/tests/harness_test.rs`.

**Interfaces:**
- Consumes: `StateMachine`, the storage vocabulary, `conformance::TraceEvent` (from T4; same merge note as T5).
- Produces:
  - `SimConfig { seed: u64, latency: LatencyProfile, faults: FaultRates, clients: u32, ops: u32, paths: u32, zombie: bool, crash_rate: f64 }`.
  - `LatencyProfile::{seaweedfs_local(), s3_standard(), s3_express()}`, with p50/p99 put and get latencies taken from spec §6.
  - `FaultRates { put_lands_but_ambiguous: f64, put_ambiguous_not_landed: f64, transient: f64 }`.
  - `StorageModel`, an in-memory object map with fault injection that records a `Vec<TraceEvent>`.
  - `Sim<M: StateMachine>`, with:
    - `Sim::new(cfg, make_machine: impl FnMut(Instant) -> (M, Vec<Output>))`;
    - `step(&mut self) -> bool`;
    - `run(&mut self) -> SimReport`;
    - accessors `storage()`, `acks() -> &[(ClientTag, Outcome, Instant)]`, `trace()`.
  - `SimReport { steps, acks, closed: Vec<CloseReason>, trace_len }`.

Determinism:
- All randomness comes from `rand_chacha::ChaCha8Rng::seed_from_u64(seed)`.
- The event queue is a `BinaryHeap` ordered by (time, sequence number).
- There are no `HashMap` iteration-order dependencies; use `BTreeMap`.

- [ ] **Step 1: Write the failing tests:**
  - `same_seed_same_trace`: two runs produce equal traces.
  - `different_seed_different_trace`.
  - `injected_ambiguous_put_still_lands_when_configured`: the storage model state shows the object.
  - `model_trace_passes_conformance_check`: 500 random requests, then `conformance::check` is Ok.
  - `mock_machine_wakeups_fire_in_time_order`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-sim --test harness_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify.**
- [ ] **Step 5: Commit** with message `feat(sim): deterministic scheduler, fault-injecting storage model`.

---

### Task 7: Owner recovery, S1–S4 (wave 2)

**Files:**
- Modify `crates/grovefs-core/src/owner/mod.rs`.
- Create `src/owner/{recovery.rs, state.rs}`.
- Test `crates/grovefs-core/tests/owner_recovery_test.rs`.
- Add a test helper `crates/grovefs-core/tests/support/mod.rs` containing `ScriptedStorage`. It answers the owner's requests from an in-memory map (with optional per-request overrides), and drives `handle`/`poll` to quiescence.

**Interfaces:**
- Consumes: T2 encoding and keys, T3 `Index`/`replay`.
- Produces:
  - A working `Owner::new` and `handle`/`poll` for recovery.
  - Internal `enum Phase { ClaimEpoch, LoadCheckpoint, ProbeTail, WriteFence, Serving(ServingState), Closed }`.
  - `Owner::phase_name(&self) -> &'static str`, used by tests and the sim.
  - Test-only `Owner::new_serving(config, ns, instance, index: Index, epoch: Epoch, now) -> Owner` behind `#[cfg(any(test, feature = "test-support"))]`, for Task 8 tests.

Behaviour, per spec §5.5 recovery and the state machine (T1–T8):
- **ClaimEpoch:** List `epoch/`, then PutIfAbsent at max+1. On `AlreadyExists`, re-list and retry. On `Ambiguous`, Get the epoch key and accept it if it holds our instance id.
- **LoadCheckpoint:** List `ckpt/`, Get the highest checkpoint, decode it. A decode failure → `Closed(Corrupt)`.
- **ProbeTail:** keep up to `probe_window` Gets in flight and at most `probe_bytes` buffered (count each buffered segment's encoded length). Replay strictly in slot order. Stop at the first `None` once all lower slots are replayed.
- **Closing during replay:**
  - A replayed epoch higher than ours → `Closed(Fenced)`.
  - A CRC or chain failure → `Closed(Corrupt)`.
- **WriteFence:** write the fence segment at the next slot. A non-`Created` result goes through the slot rule (Task 9 completes the general case). For this task, handle these results:
  - `Created` → Serving.
  - `AlreadyExists` holding our token → Serving.
  - `AlreadyExists` holding a lower epoch → replay that segment and retry the fence at the next slot.
  - `AlreadyExists` holding a higher epoch → `Closed(Fenced)`.
- **Permanent errors:** any `Permanent` storage error → `Closed(StoragePermanent)`.

- [ ] **Step 1: Write the failing tests:**
  - `fresh_namespace_claims_epoch_1_and_writes_fence_at_slot_1`.
  - `lost_epoch_race_claims_next`.
  - `recovers_index_from_checkpoint_plus_tail`.
  - `probe_replays_in_slot_order_when_gets_complete_reversed`: Review Focus 1. `ScriptedStorage` delays answers in reverse order.
  - `probe_never_exceeds_window_or_byte_budget`: assert the maximum outstanding Gets is ≤ 32. With 8 MiB segments and a 64 MiB budget, the maximum buffered is ≤ 64 MiB.
  - `higher_epoch_in_tail_closes_fenced`.
  - `corrupt_segment_closes_corrupt`.
  - `fence_collision_with_lower_epoch_absorbs_and_retries_next_slot`.
  - `permanent_error_closes`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test owner_recovery_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify,** plus the wasm32 build.
- [ ] **Step 5: Commit** with message `feat(core): owner recovery with epoch claim, parallel tail probe and fence`.

---

### Task 8: Owner serving: batching, blobs, commit, acks, idempotency (wave 2)

**Files:**
- Modify `crates/grovefs-core/src/owner/{mod.rs, state.rs}`.
- Create `src/owner/commit.rs`.
- Test `crates/grovefs-core/tests/owner_commit_test.rs`.

**Interfaces:**
- Consumes: T7 (`new_serving`, `ScriptedStorage`).
- Produces: the serving behaviour for S5–S8 (T9–T16, T25), and `Owner::outcome`.

Behaviour (spec §5.5, group commit):
- **Validating an op:** `Op::validate`, then check for a duplicate `op_id` across the log outcomes, the in-flight batch and the building batch. A duplicate gets the stored or pending outcome, attached to the original's ack.
- **Requirements** are checked against index + in-flight + building. The verdict is final for that batch, but acked only when durable.
- **Window:** the first op sets `WakeAt(now + window)`.
- **Closing a batch:** on the window, or when 8 MiB / 10,000 ops would be exceeded, freeze it.
  - Put each update larger than `inline_threshold` as `blob/<sha256>`; `AlreadyExists` counts as stored.
  - Then put the segment at `last + 1`.
  - Exactly one segment put is in flight at a time.
  - Ops arriving meanwhile go into the next building batch.
- **On `Created`:** apply to the index, update `last_hash`, and ack every op in the batch with `Committed { seq }` or `Conflict { record }`.
- **Seq** is assigned only to committed entries, contiguously.

- [ ] **Step 1: Write the failing tests:**
  - `single_op_commits_after_window_with_seq_1`.
  - `three_ops_in_window_share_one_segment`.
  - `cap_closes_batch_early_at_10000_ops`.
  - `multi_path_op_is_atomic`: two updates, one seq, both visible.
  - `stale_version_requirement_conflicts_and_is_logged_as_rejected`.
  - `requirement_sees_earlier_op_in_same_batch`.
  - `ops_during_inflight_go_to_next_segment`.
  - `large_update_writes_blob_before_segment`.
  - `duplicate_op_id_in_building_batch_is_not_logged_twice`: Review Focus 2.
  - `duplicate_op_id_after_commit_returns_stored_outcome`.
  - `orphan_blob_then_resubmit_commits`: Review Focus 3.
  - `outcome_lookup_returns_committed_seq`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test owner_commit_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify,** plus the T7 tests and the wasm32 build.
- [ ] **Step 5: Commit** with message `feat(core): group commit with immediate validation, blobs and exactly-once acks`.

---

### Task 9: Owner slot rule, backoff and deadlines, S9–S10 (wave 2)

**Files:**
- Create `crates/grovefs-core/src/owner/resolve.rs`.
- Modify `owner/{mod.rs, commit.rs, recovery.rs}`.
- Test `crates/grovefs-core/tests/owner_resolve_test.rs`.

**Interfaces:**
- Consumes: T7 and T8.
- Produces: the full slot rule (spec §5.5 table, T17–T23), shared by WriteFence and SegmentInFlight; backoff via `WakeAt`; deadlines; `Outcome::Unknown`; `NotCommitted` on fencing.

Behaviour:
- **When the slot rule runs:** on `AlreadyExists`, `Ambiguous` or `Transient` for slot s, Get s and act on the header:

| Get result | Action |
|---|---|
| Our token | Treat as `Created`. |
| `None` | Re-put the identical frozen bytes after backoff. |
| Our epoch, other nonce | `Closed(Corrupt)`. |
| Higher epoch | `Closed(Fenced)`; ack both batches `NotCommitted`. |
| Lower epoch, slot before our fence | Replay it, revalidate both batches (verdicts may flip), re-encode, put at s+1. |
| Lower epoch, slot after our fence | `Closed(Corrupt)`. |
| Get fails | Retry the Get after backoff. |

- **Backoff** starts at `backoff_initial_us` and doubles up to `backoff_max_us`, using `WakeAt`.
- **Deadline:** an op unresolved at `received + op_deadline_us` is acked `Unknown`. `outcome(op_id)` later returns its real outcome.
- **Slot s+1** is never put while s is unresolved.

- [ ] **Step 1: Write the failing tests,** one per table row:
  - `lost_response_with_our_token_acks_committed`.
  - `nothing_landed_reputs_identical_bytes_after_backoff`: assert the re-put body is byte-equal.
  - `same_epoch_other_nonce_closes_corrupt`.
  - `higher_epoch_closes_fenced_and_acks_not_committed`.
  - `zombie_segment_absorbed_and_batch_revalidated`: a batch op whose requirement the zombie broke flips to Conflict, and one it satisfied flips to Committed.
  - `lower_epoch_after_fence_closes_corrupt`.
  - `failing_get_retries_with_doubling_backoff_capped_at_1s`.
  - `deadline_acks_unknown_then_outcome_resolves`.
  - `next_slot_not_written_while_unresolved`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test owner_resolve_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify,** plus all owner tests and the wasm32 build.
- [ ] **Step 5: Commit** with message `feat(core): slot rule, backoff and op deadlines`.

---

### Task 10: Checkpointer side machine (wave 2)

**Files:**
- Create `crates/grovefs-core/src/owner/checkpoint.rs`.
- Modify `owner/mod.rs`.
- Test `crates/grovefs-core/tests/owner_checkpoint_test.rs`.

**Interfaces:**
- Consumes: T8 and T9.
- Produces: periodic `PutIfAbsent ckpt/<s>`. It is triggered once `checkpoint_every_segments` segments or `checkpoint_every_bytes` bytes have accumulated since the last checkpoint, and it never delays a segment put.
- Result handling:
  - `Created` → reset the counters.
  - `Ambiguous` → Get the checkpoint, and treat it as done if the bytes match ours.
  - Any other failure → retry on the next trigger.

- [ ] **Step 1: Write the failing tests:**
  - `checkpoint_written_after_1000_segments` (config override 3, to keep the test small).
  - `checkpoint_does_not_block_commit_in_flight`.
  - `recovery_after_checkpoint_probes_only_tail`: count the Gets.
  - `failed_checkpoint_retries_later`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-core --test owner_checkpoint_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify,** plus all core tests and the wasm32 build.
- [ ] **Step 5: Commit** with message `feat(core): periodic checkpoints off the commit path`.

---

### Task 12: Rust API (wave 3)

**Files:** Modify `crates/grovefs-engine/src/api.rs`. Test `crates/grovefs-engine/tests/api_test.rs`.

**Interfaces:**
- Consumes: T6 `Driver`, the real `Owner`, T3 `fetch_for`/`replay`, `Storage`.
- Produces (spec §5.6):
  - `Engine::new(storage: Arc<dyn Storage>, config: OwnerConfig) -> Engine`.
  - `Engine::open(&self, name: &str) -> Result<NamespaceHandle, OpenError>`. Open is async and waits for Serving or Closed. `OpenError::{InvalidName, Corrupt(String), Fenced, Storage(String)}`.
  - `OpBuilder::new(origin: &str)` with `.op_id(OpId)`, `.require(&str, Requirement)`, `.put(&str, Bytes, Metadata)`, `.delete(&str)` and `.read(&str, Seq)`. Paths are validated at `submit`.
  - `NamespaceHandle::submit(&self, op: OpBuilder) -> Result<Outcome, SubmitError>`, where `SubmitError::{Invalid(NameError), Closed(Closed)}`. It generates the `op_id` with `rand` unless one is set.
  - `NamespaceHandle::outcome(&self, OpId) -> Result<Option<Outcome>, Closed>`.
  - `NamespaceHandle::read(&self, &str) -> Result<Option<(Entry, Bytes)>, ReadError>`.
  - `NamespaceHandle::txn(&self) -> Txn`, with `Txn::read(&mut self, &str)` (records `reads`), `require`, `put`, `delete`, and `commit(self) -> Result<Outcome, Closed>`.
  - `NamespaceHandle::state_at(&self, Seq) -> Result<Snapshot, ReadError>`, which loads the newest checkpoint ≤ seq, replays to seq, and returns a `Snapshot` with `get(&str) -> Option<Entry>` and `read(&str)` for content.
  - Read capture in `Txn` sits behind one internal constant, `CAPTURE_READS: bool = true`, so a config switch is easy to add later (spec §5.3).
  - A bounded content cache in the engine (an LRU by bytes; default 256 MiB).
  - `InstanceId` comes from `rand` on each open.

- [ ] **Step 1: Write the failing tests** (`MemoryStorage`):
  - `open_submit_read_round_trip`.
  - `txn_records_reads_into_op`: inspect the logged segment via `decode_segment`.
  - `conflict_outcome_names_failed_path`.
  - `state_at_returns_past_value_after_overwrite`.
  - `reopen_after_drop_recovers_state`.
  - `invalid_namespace_name_is_open_error`.
  - `closed_namespace_rejects_submit`: two engines open the same namespace; after the second fences the first, the first returns `Closed`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-engine --test api_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify.**
- [ ] **Step 5: Commit** with message `feat(engine): Rust API with txn read tracking, outcome lookup and state_at`.

---

### Task 13: Engine integration, demo CLI, bench mode (wave 3)

**Files:**
- Create `crates/grovefs-engine/src/bin/grovefs-demo.rs`.
- Test `crates/grovefs-engine/tests/integration_test.rs`, with SeaweedFS via testcontainers using the T5 helper pattern.

**Interfaces:**
- Consumes: T12, T5.
- Produces:
  - `grovefs-demo walkthrough --backend memory|localfs:<dir>|s3:<bucket>`, which prints a multi-path commit, a conflict record, an `outcome(op_id)` lookup and a `state_at` read.
  - `grovefs-demo bench --backend ... --rate <ops/s> --secs <n> --window-ms <w>`, which prints p50/p99 ack latency, ops/s and segments/s. Its output is shaped like the spike's M3 so the numbers can be compared.
  - `grovefs-demo cold-start --backend ... --paths <n>`, which prints the open time (M4 equivalent).

- [ ] **Step 1: Write the failing tests:**
  - `seaweedfs_end_to_end_commit_and_recover`.
  - `localfs_end_to_end_commit_and_recover`.
  - `inline_threshold_boundaries_round_trip`: Review Focus 4, with sizes 0, 16384 and 16385 on all three backends.
  - `demo_walkthrough_runs_on_memory`: run the binary via `assert_cmd`, or call its `run()` fn.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-engine --test integration_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify.** Also run `cargo run -p grovefs-engine --bin grovefs-demo -- bench --backend memory --rate 1000 --secs 5 --window-ms 10` and paste the output into the report.
- [ ] **Step 5: Commit** with message `feat(engine): end-to-end tests, demo walkthrough and bench`.

---

### Task 14: Simulator on the real owner, with invariants (wave 3)

**Files:**
- Create `crates/grovefs-sim/src/{invariants.rs, real.rs}`.
- Modify `src/main.rs`.
- Test `crates/grovefs-sim/tests/sim_test.rs`.

**Interfaces:**
- Consumes: the T11 `Sim`, the real `Owner`, T2 decode, T3 `replay`, T4 `conformance::check`.
- Produces:
  - `check_invariants(storage: &StorageModel, acks: &[...], closed: &[...], trace: &[TraceEvent]) -> Result<(), InvariantViolation { id: u8, detail: String }>`, covering spec §5.7 invariants 1–10.
  - `run_seed(seed, profile, zombie: bool) -> Result<SimReport, InvariantViolation>`.
  - The CLI: `grovefs-sim run --seeds A..B [--profile s3-standard] [--zombie]` and `grovefs-sim replay --seed S --trace`.
- **Crash modelling:** with probability `crash_rate` per step, drop the owner and start a new one with a fresh `InstanceId`. A zombie run starts a second owner while the first keeps running.
- **Retries:** clients resubmit `Unknown` and `NotCommitted` ops with the same `op_id`.

- [ ] **Step 1: Write the failing tests:**
  - `seeds_0_to_200_pass_all_invariants`.
  - `two_owner_seeds_0_to_100_pass_invariant_8`: Review Focus 5.
  - `crash_heavy_seeds_pass_invariant_5`, with `crash_rate` 0.01.
  - `injected_bug_is_caught`: wrap the owner so it drops one Ack's op from the log by mutating the storage model. Invariant 1 must fire, proving the checker isn't vacuous.
  - `replay_reproduces_identical_trace`.
- [ ] **Step 2: Run and see it fail:** `cargo test -p grovefs-sim --test sim_test`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Verify.** Also run `cargo run -p grovefs-sim --release -- run --seeds 0..10000` and `-- run --seeds 0..2000 --zombie`; both must exit 0. Report the counts and wall time.
- [ ] **Step 5: Commit** with message `feat(sim): invariant-checked simulation of the real owner, with crashes and zombies`.

---

### Task 15: Docs (wave 4)

**Files:**
- Modify `README.md` (a short "Log engine (in development)" section).
- Modify `ARCHITECTURE.md` (a paragraph saying the engine lives in `crates/` and the service still runs Design A).
- Create `crates/*/README.md` (purpose, one usage example).

- [ ] **Step 1: Write the docs.** Point to the spec and to the demo commands. Do not claim service integration.
- [ ] **Step 2: Verify.**
  - `cargo test --workspace`, with all suites passing; this needs docker for the S3 tests.
  - `cargo build -p grovefs-core --target wasm32-unknown-unknown`.
  - `cargo test -p grovefs --test unit` passes.
- [ ] **Step 3: Commit** with message `docs: log engine crates overview`.
