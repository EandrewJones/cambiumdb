# Slice 1 hardening: checkpoint fallback, inline checksums, API view, S3 Express

Date: 2026-11-30. Issues: #1, #2, #3, #5. Builds on the [log engine slice 1 spec](2026-11-29-log-engine-slice-1-design.md) (cited below as "slice 1 spec").

## Why

The whole-branch review of slice 1 left five follow-ups. Four of them are cheap now and get more expensive once other work builds on the engine:

- #1 is a real bug: one corrupt checkpoint object makes a namespace permanently unopenable.
- #2 and #3 change the on-disk format and the public API. The verification slice (#7) will write property tests and model checks against both, so they should settle first.
- #5 makes the engine's S3 Express path real and measured, so the latency claims in the README rest on engine numbers, not raw-storage numbers.

Order: this wave, then verification (#7), then compaction and retention (#9). #8 (local-disk cache) is out of scope.

There is no production and there are no users. Format versions, API signatures and stored data change freely; nothing here migrates or stays compatible.

## Goals

1. A bad checkpoint object never closes the owner or fails a snapshot load. Recovery falls back to an older checkpoint, then to a full replay, and says so.
2. Every content read is integrity-checked: blobs by SHA-256 (as now), inline content by a per-entry CRC32C.
3. No engine API signature mentions `Location`, segment numbers, byte ranges or blob hashes.
4. The engine runs against S3 Express One Zone directory buckets, passes the conformance suite and walkthrough against a real one, and has measured `bench` and `cold-start` numbers on S3 Standard and Express, comparable with the spike's M3 and M4.

## Non-goals

- Metrics. The engine crates have no metrics layer; skipped checkpoints are logged with `tracing`. A counter comes with whatever adds metrics.
- Repairing or deleting bad checkpoints. They stay in place (slice 1 never deletes); the GC in #9 can remove them.
- Falling back when a checkpoint is well-formed but wrong (see #1, "What is not a bad checkpoint").
- Tamper resistance for inline content. The bucket is trusted private storage; CRC32C is against bit rot and truncation, not an adversary with write access.
- The local-disk cache (#8), new latency profiles in the simulator.

## Approaches considered

**#1.** (A, chosen) walk older checkpoints newest-first, then full replay; or (B) skip straight to full replay. B is simpler but turns one bit flip into a whole-log replay, which grows without bound until #9 lands. A keeps cold start O(checkpoint interval) after a single bad object.

**#2.** (A, chosen) a CRC32C per inline entry in a v2 segment and checkpoint format, checked on every ranged read; or (B) no format change, fetch whole segments and check the segment CRC. B downloads up to 8 MiB (the batch cap) to read 1 KiB, which is the wrong trade on S3 and worse on field links. CRC32C over SHA-256: the threat is bit rot (non-goal above), CRC32C is already a dependency and matches the segment frame, and it is 4 bytes per entry instead of 32 in every checkpoint.

**#3.** One sensible way: engine-level value types, core `Entry` stays out of engine signatures.

**#5.** The ticket proposed an `s3express:<bucket>` spec. Directory bucket names always end in `--x-s3`, so the backend detects Express from the name instead; no new syntax.

## Design

### #1: checkpoint fallback

**Owner recovery** (`crates/core/src/owner/recovery.rs`, S2).

- On the `ckpt/` listing, keep every parsed checkpoint number, sorted descending, as the candidate list (held in `Phase::LoadCheckpoint`, which gains state). Empty list: start the probe from an empty index, as now.
- Get the first candidate. If it is **bad** (defined below), emit a notice, drop it, and Get the next. When the list runs out, start the probe from `Index::empty()`: a full replay from `log/1`.
- A good checkpoint starts the probe exactly as now. The checkpointer's tail bookkeeping (`start_tail`) already takes the loaded checkpoint's segment as its base, so a fallback to an older checkpoint (or none) makes the replayed tail longer and the next checkpoint trigger sooner. No change needed there; a test pins it.
- Storage errors on these Gets keep today's handling (`take_read`: retry `Transient`/`Ambiguous` with backoff, close on `Permanent`). Only the object's *content* triggers fallback.

**Bad checkpoint**: any of
- listed but missing (Get returns `None`);
- `decode_checkpoint` fails (truncated, bad magic, unsupported version, CRC mismatch, undecodable body);
- its `namespace` or `segment` does not match the key it was read from, or its `last_seq` does not match the key's.

**What is not a bad checkpoint**, and keeps today's outcome:
- checkpoint `epoch` above ours: `Fenced`. A newer owner exists; that is not damage.
- checkpoint `epoch` equal to ours: `Corrupt`. Impossible without a bug.
- a checkpoint that decodes and matches its key but whose contents disagree with the log (its `last_hash` fails the chain check on the first tail segment): `Corrupt`, unless a summary stands at or above the broken slot (retention spec §3.2, ruling R39): then recovery restarts. A CRC-valid checkpoint with wrong content is a writer bug, and hiding it behind a silent fallback would make that bug invisible. This is the slice 1 behaviour, kept on purpose.

**Notice output.** `Output` gains a variant:

```rust
Output::Notice(Notice)

pub enum Notice {
    /// Recovery skipped `ckpt/<segment>` and will try an older one or replay from `log/1`.
    CheckpointSkipped { segment: SegNo, reason: String },
}
```

`Notice` is an enum so later slices can add variants without another `Output` change. The engine driver logs it with `tracing::warn!` (new dependency for `cambiumdb-engine`: `tracing`; the binary installs a `tracing-subscriber` fmt subscriber). The simulator records notices in its trace and counts them per run.

**Snapshots** (`Fetcher::checkpoint_at`, `crates/engine/src/api.rs`). The binary search picks the newest qualifying checkpoint number by reading segment headers; it doesn't read checkpoints. After it picks one, fetching it applies the same bad-checkpoint test. On a bad one, try the next-lower qualifying number, down to none (replay from `log/1`). Log each skip with `tracing::warn!`. Namespace or segment mismatch and decode errors fall back; a storage error still fails the call.

**Tests.**
- `owner_recovery_test`: newest checkpoint CRC-corrupt → falls back to the older one; all checkpoints bad → full replay; listed-but-missing → fallback; wrong segment number in body → fallback; newer epoch in checkpoint → `Fenced` (no fallback); one `Notice` per skipped checkpoint; final index equals a clean recovery's.
- `api_test`: `snapshot_at` with the chosen checkpoint corrupted returns the same state as with it intact.
- Simulator: a new fault, `FaultRates::corrupt_checkpoint`, applied when a put to a `ckpt/` key lands: the stored bytes get one flipped byte (drawn from the seeded RNG), so every later Get sees a bad CRC.
  - **Honest trace.** The storage model records the corruption as its own trace event (`TraceEvent::Corrupted { key }`, or equivalent) at the moment it happens. The conformance checker (`crates/core/src/conformance.rs`, properties 2, 4, 5) treats bytes read from a key after its `Corrupted` event as expected damage, not a backend bug. Every other key is checked exactly as now.
  - **Invariant 5** (`recovery_targets` in `crates/sim/src/invariants.rs`) exempts only keys the fault model corrupted. Any *other* `ckpt/` object that fails to decode is still a violation, so an encoder bug is never hidden by the fault.
  - No new invariant is needed for "never closes `Corrupt`": invariant 2 already fails any `Corrupt` close, so with the fault on it proves that fallback works. A new check confirms each corrupted checkpoint that recovery reached produced a `CheckpointSkipped` notice.
  - **Profiles.** `standard_faults` is unchanged (rate 0 for the new fault), so existing seeds replay identically and the mutation-test calibration holds. A new profile, `checkpoint_damage_faults()` in `crates/sim/src/real.rs`, is `standard_faults` plus `corrupt_checkpoint`, with a checkpoint interval small enough that checkpoints are written often. The sim CLI gets `--faults <standard|checkpoint-damage>` (default `standard`). `run_mutated` takes the fault profile as a parameter.
  - A mutation-test entry plants the old behaviour (close on bad checkpoint), and the `checkpoint-damage` sweep must catch it.

### #2: inline content checksums (format v2)

**Data model** (`crates/core/src/types.rs`):

```rust
pub enum Content {
    Inline { bytes: Bytes, range: Range<u32>, crc32c: u32 },
    Blob { hash: [u8; 32], size: u64 },
}
pub enum Location {
    Inline { segment: SegNo, range: Range<u32>, crc32c: u32 },
    Blob { hash: [u8; 32] },
    Tombstone,
}
```

**Encoding** (`crates/core/src/encoding.rs`): `VERSION` goes to 2 for both segments and checkpoints, and v1 is no longer read.

- `encode_segment_filled` computes each inline payload's CRC32C and stores it in the meta, as it fills `range` today. Callers never supply it; the input value is ignored, like `range`.
- `decode_segment` checks each payload's CRC32C against the meta, so a decode of a whole segment is self-consistent even if a future change separates the frame CRC from the data.
- Checkpoints carry it through `Location::Inline`.

**Index** (`crates/core/src/index.rs`): applying a segment copies `crc32c` from `Content::Inline` into `Location::Inline`. `fetch_for` is unchanged (key and range).

**Reads** (`Fetcher::content`): after the length check, inline bytes must match `crc32c`; a mismatch is `ReadError::Corrupt`, naming the segment. Bytes enter the content cache only after they verify, as blobs do now.

**Tests.** Encoding round trip keeps CRCs; `decode_segment` rejects a payload whose bytes were changed and the frame CRC recomputed; `api_test` flips a byte inside an inline range on the memory or local-disk backend and gets `ReadError::Corrupt` (and nothing cached). Sim invariants that build expected `Entry` values (`crates/sim/src/invariants.rs`) compute the CRC too.

### #3: engine API view

New types in `crates/engine/src/api.rs`:

```rust
/// A live value: what `read` returns.
pub struct Value { pub version: Seq, pub metadata: Metadata, pub content: Bytes }

/// What a snapshot knows about a path without fetching content.
pub struct ValueInfo { pub version: Seq, pub metadata: Metadata, pub size: u64, pub deleted: bool }
```

| Method | Before | After |
|---|---|---|
| `NamespaceHandle::read` | `Option<(Entry, Bytes)>` | `Option<Value>` |
| `Txn::read` | `Option<(Entry, Bytes)>` | `Option<Value>` |
| `Snapshot::read` | `Option<(Entry, Bytes)>` | `Option<Value>` |
| `Snapshot::get` | `Option<Entry>` (tombstones included) | `Option<ValueInfo>` (tombstones as `deleted: true`, `size` 0, empty metadata) |

`Txn::read` still records the read's version into the op's `reads`. Core `Entry` stays `pub` in `cambiumdb-core` (the engine and sim use it), but no engine signature mentions it. Callers in the demo, engine tests and READMEs move to the new types.

### #5: S3 Express

**Code.**
- `cambiumdb-storage`: `S3Config::express` is set from the bucket name: a bucket ending in `--x-s3` is a directory bucket. A small public helper (`s3::is_directory_bucket`) does the test so the demo and tests share it; `S3Config` keeps the field so callers can still force it.
- `cambiumdb-demo`: `s3:<bucket>` uses the helper instead of `express: false`. Usage text and the module docs say so.
- Opt-in integration tests, split by crate because `cambiumdb-engine` depends on `cambiumdb-storage` (a dev-dependency the other way would build two copies of the storage types):
  - `crates/storage/tests/s3_aws_test.rs`: `run_suite` against each bucket.
  - `crates/engine/tests/s3_aws_test.rs`: the walkthrough against each bucket.
  
  Both run only when `CAMBIUMDB_AWS_TEST_BUCKETS` is set (comma-separated bucket names) and otherwise pass with a "skipped" message. Bucket names come only from the environment, never from the repo.
- `cold-start` is reworked to reproduce the spike's M4 shape (spike report, M4 section):
  - `--tail-segments <n>` and `--tail-bytes <b>` (spike: 100 segments of 64 KiB). The command writes P paths, waits until the checkpoint covering them is confirmed in storage (listing `ckpt/` and checking it is the newest), then writes the tail. No fixed sleep: if the checkpoint is not confirmed in time, the run fails rather than silently measuring an older checkpoint.
  - Seeding may use large batches (many paths per op) so 1M paths is not 10,000 sequential commits; the seeding cost is not part of the measurement.
  - `--repeats <n>`: seed once, then open the namespace n times with a fresh engine (cold content cache), reporting each and the median.
  - The report splits open time by owner phase: epoch claim, checkpoint load, tail probe/replay, fence. The driver records when `Owner::phase_name()` changes, so core gains no timing code. Within checkpoint load, the driver also separates time waiting on the checkpoint Get from time inside `Owner::handle` (decode and index build), which gives the spike's Get-vs-decode split.

**Measurement run.** Reproduce the spike's setup (spike report `docs/design/measurements/2026-11-29-aws-us-west-2.md`, on the `spike/storage-measurements` branch):
- a `c7i.large` in us-west-2, AZ `usw2-az1`, Amazon Linux 2023; an S3 Standard bucket in us-west-2 and an Express directory bucket in `usw2-az1`; an instance role scoped to the two buckets; the project's dedicated experiment AWS account and profile only.
- Build `cambiumdb-demo` for AL2023 and run, per bucket:
  - `walkthrough` and the opt-in test (correctness);
  - `bench` at the spike's M3 grid: offered rates 100, 1,000, 5,000 ops/s × windows 0, 10, 50, 100 ms, 20 s each;
  - `cold-start` at the spike's M4 sizes: 10k, 100k, 1M paths, a 100 × 64 KiB tail, 3 repeats, median reported per phase.
- The spike's EC2 scripts (`spikes/storage-bench/aws/userdata.sh`, `build-al2023.sh`) are adapted into `bench/aws/` on main with every bucket name, account ID and ARN replaced by variables. Run it with a watchdog shutdown, as the spike did.
- Results: `docs/design/measurements/<date>-engine-aws-us-west-2.md`, with the same "read this first" caveats as the spike report, the engine numbers next to the spike's raw-storage M3/M4 numbers, and no bucket names, account IDs or ARNs. If the numbers contradict the README's latency statements, the README changes.
- Launching AWS resources needs the user's go-ahead at that step; the cost and the account are theirs.

## Build order

| Wave | Work | Why this order |
|---|---|---|
| 1 | #1 (core recovery, sim fault, driver notice) and #2 (core types/encoding/index, sim invariants) in parallel | Disjoint core modules. Both touch `api.rs` lightly (`checkpoint_at` vs `Fetcher::content`) and `invariants.rs`; merges are mechanical. |
| 2 | #3 (engine API) | Edits every read signature in `api.rs`; easiest after wave 1 has settled the file. |
| 3 | #5 code (Express detection, opt-in tests, `cold-start` rework), then the AWS run | The run should measure the final v2 format and API. The code half can start alongside wave 2: it touches `demo.rs`, `driver.rs` and the storage crate, not the read API. |

## Constraints

- Sans-IO core: `cambiumdb-core` still does no I/O and reads no clock. Notices are outputs, not logging calls.
- The repo is public: no bucket names, account IDs, ARNs or credentials in commits, test output or docs.
- Existing simulator seeds sweep clean before and after (`cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000`), with the new fault enabled in a separate sweep.

## Left to the builder

- Exact field names inside `Phase::LoadCheckpoint`'s new state, and whether the candidate list is a `Vec` or a `BTreeSet`.
- The rate of `corrupt_checkpoint` and the checkpoint interval in `checkpoint_damage_faults()` (high enough that a 1,000-seed sweep hits fallback many times, including all-checkpoints-bad).
- The exact shape of the `Corrupted` trace event.
- The `cold-start` output table layout, as long as it carries the phase split and the median.
- Error-message wording.
