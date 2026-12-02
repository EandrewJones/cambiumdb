# Slice 1 Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close slice 1's follow-ups #1, #2, #3 and #5: recovery and snapshots survive bad checkpoints, every inline read is CRC-checked (format v2), the engine API stops exposing the on-disk layout, and the engine runs and is measured on S3 Standard and S3 Express.

**Architecture:** Core changes stay sans-IO: checkpoint fallback is new state in `Phase::LoadCheckpoint` plus an `Output::Notice`, and format v2 adds a `crc32c` to `Content::Inline`/`Location::Inline`. The engine logs notices with `tracing`, verifies inline CRCs in `Fetcher::content`, wraps `Entry` in `Value`/`ValueInfo`, and the driver records per-phase recovery timings for `cold-start`. The simulator gains a checkpoint-corruption fault in its own profile, so existing seeds replay identically.

**Tech Stack:** Rust 1.94 (edition 2021), tokio, object_store 0.14.2, crc32c 0.6.9, tracing 0.1, tracing-subscriber 0.3, rand_chacha 0.9.

**Spec:** `docs/superpowers/specs/2026-11-30-slice-1-hardening-design.md` (approved 2026-12-02). Read the section for your issue before starting a task.

## Global Constraints

- No production and no users. Change formats and signatures freely; no migration, compat shims or v1 reader.
- `cambiumdb-core` does no I/O and reads no clock. Notices are outputs, not logging calls. It must still build with `cargo build -p cambiumdb-core --target wasm32-unknown-unknown`.
- Format `VERSION` is `2` for segments (`b"CDBL"`) and checkpoints (`b"CDBC"`); version 1 is rejected as "unsupported version".
- CRC32C (crate `crc32c`) for inline content, never SHA-256. Blobs keep their SHA-256 check.
- `standard_faults()` is unchanged (`corrupt_checkpoint: 0.0`), and the RNG draw sequence under it is unchanged: `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000` passes before and after every task.
- The repo is public. No bucket names, account IDs, ARNs or credentials in commits, test output, scripts or docs. Bucket names come only from environment variables. The spike's bench-bucket prefix (old project name + "-bench") must not appear anywhere on `main`.
- AWS resources are launched only after the user says go, in the project's dedicated experiment account and profile.
- Commit on branch `slice-1-hardening` only; never push unless asked. Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Verification gate for every task: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p <crates touched>`.

## Review Focus

1. **A checkpoint that is bad *and* newer than every good one, written by an owner that then crashed.** The next owner must skip it, load the older one and replay a longer tail. The next checkpoint must then trigger sooner, because the uncheckpointed tail is longer. Pinned by `fallback_lengthens_tail_so_next_checkpoint_triggers_sooner` (Task 3).
2. **A good checkpoint whose contents disagree with the log** (CRC-valid, wrong `last_hash`). It must still close the owner `Corrupt`, not fall back. Pinned by `valid_checkpoint_with_wrong_chain_still_closes_corrupt` (Task 3).
3. **A corrupted inline read is never cached.** A later read after the store heals must go back to storage and succeed. Pinned by `inline_read_with_flipped_byte_is_corrupt_and_not_cached` (Task 2).
4. **A zero-byte inline value.** Its CRC32C is `0` and must round-trip and verify; it must not be mistaken for a missing CRC. Pinned by `empty_inline_payload_round_trips_with_crc` (Task 1).
5. **`state_at` when every qualifying checkpoint is bad.** It must replay from `log/1` and return the right state, not an error. Pinned by `state_at_with_every_checkpoint_bad_replays_from_log_1` (Task 4).

---

## Waves and order

| Wave | Tasks | Notes |
|---|---|---|
| 1 | Track #2: T1 → T2. Track #1: T3 → T4 → T5 → T6. | The tracks touch disjoint core modules. Shared files: `crates/engine/src/api.rs` and `crates/engine/tests/api_test.rs` (T2, T4), and `crates/sim/src/invariants.rs` (T1, T5, T6). Run T4 after T2 because it reuses T2's `TestStorage::corrupt` hook. Merges are mechanical. |
| 2 | T7 (#3 API view) | After wave 1, since it rewrites every read signature in `api.rs`. |
| 3 | T8 → T9 → T10 → T11, then T12 | T8–T11 may start alongside T7: they touch the storage crate, `driver.rs` and `demo.rs`, not the read API. T12 (the AWS run) runs last, after the user's go-ahead. |

---

### Task 1: Format v2, a CRC32C per inline payload

**Files:**
- Modify: `crates/core/src/types.rs` (`Content::Inline`, `Location::Inline`)
- Modify: `crates/core/src/encoding.rs` (`VERSION`, `encode_segment_filled`, `decode_segment`, module doc)
- Modify: `crates/core/src/index.rs` (`entry_for`, `fetch_for` pattern)
- Modify: every constructor or pattern of the two variants: `crates/core/src/owner/commit.rs`, `crates/core/tests/{encoding_test,index_test,owner_commit_test}.rs`, `crates/core/tests/support/mod.rs`, `crates/engine/tests/api_test.rs`, `crates/sim/src/invariants.rs`
- Modify: `crates/sim/Cargo.toml` (add `crc32c = "0.6.9"`)
- Test: `crates/core/tests/encoding_test.rs`, `crates/core/tests/index_test.rs`

**Interfaces:**
- Produces:
  - `Content::Inline { bytes: Bytes, range: Range<u32>, crc32c: u32 }`
  - `Location::Inline { segment: SegNo, range: Range<u32>, crc32c: u32 }`
  - Callers building a `Content::Inline` pass `crc32c: 0`; the encoder fills it, as it fills `range`.

- [ ] **Step 1: Write the failing tests** in `crates/core/tests/encoding_test.rs`:
  - `encode_fills_inline_crc32c`: a segment with an inline put of `b"hello"` and an input `crc32c: 0`. The filled copy returned by `encode_segment_filled` has `crc32c == crc32c::crc32c(b"hello")`, and `decode_segment` of the bytes returns the same value.
  - `empty_inline_payload_round_trips_with_crc`: an inline payload of `b""` decodes with `crc32c == 0` and `range.start == range.end`.
  - `decode_rejects_inline_payload_changed_with_frame_crc_recomputed`: encode, flip the last byte of the object (inside the data region), recompute the frame CRC into `buf[5..9]` (`crc32c::crc32c(&buf[9..])`, little-endian), then `decode_segment(&buf).unwrap_err().reason` contains `"inline crc"`.
  - `version_1_is_rejected`: encode, set `buf[4] = 1`, recompute the frame CRC, and decode errors with reason `"unsupported version"`, for both `decode_segment` and `decode_checkpoint`.

  In `index_test.rs`, `apply_copies_inline_crc_into_location`: apply a decoded segment, and `index.get(path).location` is `Location::Inline { crc32c, .. }` with the payload's CRC.

- [ ] **Step 2: Run them to verify they fail.** Run: `cargo test -p cambiumdb-core --test encoding_test --test index_test`. Expected: compile errors (no `crc32c` field).

- [ ] **Step 3: Implement.**
  - **Types:** add the fields in `types.rs`.
  - **Encoding:** set `VERSION` to `2` in `encoding.rs`.
    - In `encode_segment_filled`'s meta pass, set `*crc32c = crc32c::crc32c(bytes)` before clearing `bytes`. The filled copy gets the same value.
    - In `decode_segment`, after slicing a payload, compare `crc32c::crc32c(&data[off..end])` with the meta's value; on a mismatch, `corrupt("inline crc mismatch")`.
    - Update the module doc: meta keeps each payload's length and CRC32C.
  - **Index:** in `index.rs`, `entry_for` copies `crc32c` into `Location::Inline`, and `fetch_for` matches `Location::Inline { segment, range, .. }`.
  - **Callers:** fix the rest. In `crates/sim/src/invariants.rs` `modelled_entries`, require the logged `crc32c` to equal `crc32c::crc32c(content)` (otherwise invariant 3: "inline crc of {path} is wrong") and build `Location::Inline { segment, range, crc32c }`.

- [ ] **Step 4: Run the tests.** Run: `cargo test -p cambiumdb-core -p cambiumdb-sim -p cambiumdb-engine`. Expected: PASS. Then `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000`: 1000 passed.

- [ ] **Step 5: Commit.** `git commit -m "core: format v2, a CRC32C per inline payload"` (with the co-author line).

### Task 2: Verify inline CRCs on read

**Files:**
- Modify: `crates/engine/src/api.rs` (`Fetcher::content`)
- Modify: `crates/engine/Cargo.toml` (add `crc32c = "0.6.9"`)
- Test: `crates/engine/tests/api_test.rs`

**Interfaces:**
- Consumes: `Location::Inline { segment, range, crc32c }` (Task 1).
- Produces: a test hook on `api_test`'s `TestStorage`, `fn corrupt(&self, key: &str)` and `fn heal(&self, key: &str)`. While a key is corrupt, every `Get` of it that returns `Ok(Some(b))` returns `b` with its last byte XOR `0x01`. Implemented as `corrupt_keys: Mutex<BTreeSet<String>>`. Task 4 uses this hook.

- [ ] **Step 1: Write the failing test** `inline_read_with_flipped_byte_is_corrupt_and_not_cached`:
  - Commit `put("a", b"hello")`.
  - Find the log key whose Get serves `a` (the only `log/` key with entries), then `storage.corrupt(key)`.
  - `ns.read("a")` is `Err(ReadError::Corrupt(m))`, and `m` contains `"CRC32C"`.
  - `storage.heal(key)` and `storage.clear_gets()`; `ns.read("a")` returns `b"hello"`, and `storage.gets_containing("/log/") == 1`. The healed read went to storage, so nothing was cached.

- [ ] **Step 2: Run it.** Run: `cargo test -p cambiumdb-engine --test api_test inline_read_with_flipped_byte`. Expected: FAIL (the read returns the wrong bytes as `Ok`).

- [ ] **Step 3: Implement.** In `Fetcher::content`, after the length check and before the cache insert:
  - For `Location::Inline { segment, range, crc32c }`, if `crc32c::crc32c(&bytes) != crc32c`, return `ReadError::Corrupt(format!("log segment {} inline range {range:?} fails its CRC32C", segment.0))`.
  - Keep blobs on their SHA-256 check.

- [ ] **Step 4: Run.** Run: `cargo test -p cambiumdb-engine`. Expected: PASS.

- [ ] **Step 5: Commit.** `git commit -m "engine: verify inline content CRC32C on every read"`.

### Task 3: Recovery falls back past bad checkpoints

**Files:**
- Modify: `crates/core/src/owner/mod.rs` (`Output::Notice`, `Notice`)
- Modify: `crates/core/src/owner/state.rs` (`Phase::LoadCheckpoint(LoadState)`)
- Modify: `crates/core/src/owner/recovery.rs` (`claimed`, the `ListCheckpoints` and `GetCheckpoint` arms, `load_checkpoint`)
- Modify: `crates/core/tests/support/mod.rs` (`ScriptedStorage` collects notices)
- Modify: `crates/engine/src/driver.rs` (log notices), `crates/engine/Cargo.toml` (`tracing = "0.1"`, `tracing-subscriber = { version = "0.3", features = ["env-filter", "fmt"] }`), `crates/engine/src/bin/cambiumdb-demo.rs` (install the subscriber)
- Modify: `crates/sim/src/scheduler.rs` (record notices in `SimReport`)
- Test: `crates/core/tests/owner_recovery_test.rs`

**Interfaces:**
- Produces:
  ```rust
  // crates/core/src/owner/mod.rs
  pub enum Output { /* existing */ Notice(Notice) }
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub enum Notice {
      /// Recovery skipped `ckpt/<segment>` and will try an older one or replay from `log/1`.
      CheckpointSkipped { segment: SegNo, reason: String },
  }
  ```
  - `reason` starts with the checkpoint's full key (`ns/<n>/ckpt/<20 digits>: `), so a log line names the namespace.
  - `ScriptedStorage::notices: Vec<Notice>`.
  - `SimReport::notices: Vec<(usize, Notice)>`: the owner slot and the notice, in emission order.

- [ ] **Step 1: Write the failing tests** in `owner_recovery_test.rs`. Replace `corrupt_checkpoint_closes_corrupt` and `listed_checkpoint_missing_is_corrupt`. Each test builds the 5-segment log from `recovers_index_from_checkpoint_plus_tail`, with good checkpoints at 1 and 3 unless it says otherwise, and asserts `assert_serving` and `assert_same_entries` against `replay_all(&log)`.
  - `corrupt_newest_checkpoint_falls_back_to_older`: `ckpt/3` holds `encode_checkpoint(&ck3)` with its last byte flipped. Assertions:
    - `s.notices == [CheckpointSkipped { segment: SegNo(3), .. }]`;
    - `ckpt/1` was fetched once;
    - log slots 2–5 were each fetched once.
  - `all_checkpoints_bad_replays_from_log_1`: both checkpoints are garbage (`b"CDBC garbage"`). Two notices, for 3 then 1, newest first. Log slot 1 was fetched.
  - `listed_checkpoint_missing_falls_back`: the list returns `ckpt/5`, `ckpt/3` and `ckpt/1`, and `ckpt/5` is absent. One notice, for 5. Recovery loads 3.
  - `checkpoint_with_wrong_segment_falls_back`: `ckpt/3`'s bytes are `ck1` encoded (body says segment 1). One notice, for 3, whose reason mentions segment 1.
  - `checkpoint_from_higher_epoch_closes_fenced`: the existing test plus `s.notices.is_empty()`.
  - `checkpoint_with_our_epoch_closes_corrupt`: `epoch/1` exists, so we claim 2. The checkpoint's `epoch` is 2. Closes `Corrupt` with no notice.
  - `valid_checkpoint_with_wrong_chain_still_closes_corrupt`: `ckpt/3` is a validly encoded checkpoint with `segment: SegNo(3)` but `last_hash: [7; 32]`. Closes `Corrupt` with no notice.
  - `fallback_lengthens_tail_so_next_checkpoint_triggers_sooner`: config `checkpoint_every_segments: 5`, with good `ckpt/1` and corrupt `ckpt/3`. After recovery, submit one op and `run`; a put to `ckpt/7` is issued. The fence is slot 6 and the commit is slot 7, so the tail since `ckpt/1` is 6 segments, at least 5. Control in the same test: with `ckpt/3` intact, the tail since `ckpt/3` is 4, below 5, and the same op issues no `ckpt/` put.

- [ ] **Step 2: Run them.** Run: `cargo test -p cambiumdb-core --test owner_recovery_test`. Expected: compile errors (no `notices` and no `Notice`).

- [ ] **Step 3: Implement.**
  - **State:** `Phase::LoadCheckpoint(LoadState)`, where `pub(crate) struct LoadState { remaining: Vec<SegNo> }` is ascending, so `pop()` yields the newest. `Phase::name` is unchanged.
  - **Listing:** `claimed` enters it with an empty `remaining`. The `ListCheckpoints` arm stores every parsed number, sorted ascending and deduplicated, then calls a new `fn try_next_checkpoint(&mut self)`. That pops and sends `GetCheckpoint`; when the list is empty, it calls `start_probe(Index::empty())`.
  - **Loading:** `load_checkpoint` returns `Result<Index, CkptError>`, with `enum CkptError { Bad(String), Close(CloseReason) }`.
    - `Bad`: missing, a decode error, or a namespace or segment mismatch.
    - `Close`: from `check_epoch`.
  - **On `Bad(reason)`:** push `Output::Notice(Notice::CheckpointSkipped { segment, reason })`, then `try_next_checkpoint()`.
  - **Storage errors** still go through `take_read`.
  - **Engine driver:** `Output::Notice(Notice::CheckpointSkipped { segment, reason }) => tracing::warn!(segment = segment.0, %reason, "skipped a bad checkpoint")`.
  - **Binary:** first line of `main`, `tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"))).init()`.
  - **Sim scheduler:** `Output::Notice(n) => self.notices.push((owner, n))`, copied into `SimReport::notices`.
  - **Support:** `ScriptedStorage` pushes notices.

- [ ] **Step 4: Run.** Run: `cargo test -p cambiumdb-core -p cambiumdb-engine -p cambiumdb-sim`. Expected: PASS. The 1000-seed standard sweep passes.

- [ ] **Step 5: Commit.** `git commit -m "core: fall back past bad checkpoints during recovery"`.

### Task 4: Snapshots fall back past bad checkpoints

**Files:**
- Modify: `crates/engine/src/api.rs` (`Fetcher::checkpoint_at`)
- Test: `crates/engine/tests/api_test.rs`

**Interfaces:**
- Consumes: `TestStorage::corrupt` (Task 2).
- `checkpoint_at(&self, seq: Seq) -> Result<Option<Checkpoint>, ReadError>` keeps its signature.

- [ ] **Step 1: Write the failing tests.** Both reuse the setup of `state_at_fetches_only_the_chosen_checkpoint`; factor it into `async fn ckpt_fixture() -> (Engine, Arc<TestStorage>, NamespaceHandle, Vec<Seq>, Vec<(u64, Seq)>)`, which returns the checkpoint numbers with their `last_seq`.
  - `state_at_falls_back_past_a_corrupt_checkpoint`:
    - Take `target = seqs[4]`. The chosen checkpoint is the largest number whose `last_seq <= target`; require at least one qualifying checkpoint below it.
    - `storage.corrupt(<chosen ckpt key>)`.
    - `state_at(target)` reads `a` as `[4u8]`, and `storage.gets_containing("/ckpt/") == 2`.
  - `state_at_with_every_checkpoint_bad_replays_from_log_1`: corrupt every `ckpt/` key. `state_at(target)` still reads `a` as `[4u8]`, and `log/…01` was fetched.

- [ ] **Step 2: Run them.** Run: `cargo test -p cambiumdb-engine --test api_test state_at_`. Expected: the two new tests FAIL with `ReadError::Corrupt`.

- [ ] **Step 3: Implement.** After the binary search picks index `i = lo - 1`, walk `i, i-1, …, 0`:
  - Get `ckpt/numbers[i]` with `get` (not `get_present`).
  - `None`, a decode error, or a namespace or segment mismatch: `tracing::warn!(checkpoint = numbers[i], %reason, "snapshot skipped a bad checkpoint")` and continue.
  - A decodable checkpoint whose `last_seq` differs from its segment's header `last_seq`: still `ReadError::Corrupt`. That is the content-disagrees case, so it never falls back.
  - Return the first good one; `Ok(None)` when all are bad.
  - Storage errors propagate.
  - Each step below the binary search's pick reads `log/numbers[i]` for its expected `last_seq`.

- [ ] **Step 4: Run.** Run: `cargo test -p cambiumdb-engine`. Expected: PASS.

- [ ] **Step 5: Commit.** `git commit -m "engine: snapshots fall back past bad checkpoints"`.

### Task 5: Simulator checkpoint-damage fault and profile

**Files:**
- Modify: `crates/sim/src/faults.rs` (rate, `Fault::CorruptCheckpoint`, `roll`)
- Modify: `crates/sim/src/storage_model.rs` (apply corruption, record the corrupted keys, count)
- Modify: `crates/core/src/conformance.rs` (`check_except`)
- Modify: `crates/sim/src/invariants.rs` (exempt corrupted keys from 10 and 5)
- Modify: `crates/sim/src/real.rs` (`FaultProfile`, `checkpoint_damage_faults`, signatures)
- Modify: `crates/sim/src/scheduler.rs` (`SimReport::fault_counts`)
- Modify: `crates/sim/src/main.rs` (`--faults`, totals)
- Modify: callers of `sim_config`, `simulate` and `run_seed` in `crates/sim/tests/*.rs`
- Test: `crates/sim/tests/sim_test.rs`, `crates/sim/tests/harness_test.rs`

**Interfaces:**
- Produces:
  ```rust
  // faults.rs
  pub struct FaultRates { /* existing */ pub corrupt_checkpoint: f64 }   // 0.0 in none() and standard_faults()
  pub enum Fault { /* existing */ CorruptCheckpoint { pick: u64 } }      // Fault stays Copy
  pub fn roll(rates: &FaultRates, rng: &mut ChaCha8Rng, is_put: bool, is_ckpt_put: bool) -> Fault
  // storage_model.rs
  pub struct FaultCounts { /* existing */ pub corrupt_checkpoint: u64 }
  impl StorageModel { pub fn corrupted(&self) -> &BTreeSet<Key> }
  // conformance.rs
  pub fn check_except(trace: &[TraceEvent], exempt: &BTreeSet<Key>) -> Result<(), Violation>  // check(t) == check_except(t, &empty)
  // real.rs
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  pub enum FaultProfile { Standard, CheckpointDamage }
  impl FaultProfile {
      pub fn parse(s: &str) -> Option<FaultProfile>;   // "standard" | "checkpoint-damage"
      pub fn faults(self) -> FaultRates;
      pub fn owner_config(self) -> OwnerConfig;
  }
  pub fn checkpoint_damage_faults() -> FaultRates;
  pub fn sim_config(seed: u64, latency: LatencyProfile, zombie: bool, profile: FaultProfile) -> SimConfig;
  pub fn simulate(cfg: SimConfig, owner: OwnerConfig) -> RealRun;
  pub fn run_seed(seed: u64, latency: LatencyProfile, zombie: bool, profile: FaultProfile) -> Result<SimReport, InvariantViolation>;
  // scheduler.rs
  pub struct SimReport { /* existing */ pub fault_counts: FaultCounts }
  ```
- Values (my call; the spec leaves them to the builder):
  - `checkpoint_damage_faults()` is `standard_faults()` plus `corrupt_checkpoint: 0.3`.
  - `FaultProfile::CheckpointDamage.owner_config()` is `owner_config()` with `checkpoint_every_segments: 2`.
  - Raise the rate if Step 4's sweep shows fewer than 20 all-checkpoints-bad final recoveries (counted in Task 6).

- [ ] **Step 1: Write the failing tests.**
  - `harness_test.rs`, `corrupt_checkpoint_never_fires_under_standard_faults`: for seeds 0..20, `simulate(sim_config(s, s3_standard(), false, Standard), Standard.owner_config())` has `fault_counts.corrupt_checkpoint == 0` and `storage().corrupted().is_empty()`.
  - `harness_test.rs`, `standard_trace_is_unchanged_by_the_new_fault`: pin seed 7's `report.steps` and `trace_len` to the values printed by running it on the parent commit. Record them in the test with a comment saying so.
  - `sim_test.rs`, `checkpoint_damage_runs_pass_and_corrupt_checkpoints`: seeds 0..50 under `CheckpointDamage` all pass `check()`, the summed `fault_counts.corrupt_checkpoint > 0`, and the summed `CheckpointSkipped` notices are `> 0`.
  - A `conformance_test.rs` unit test in core, `check_except_ignores_exempt_keys_only`: a trace where a Get of key `k` returns bytes that differ from the put. It fails `check`, passes `check_except(&{k})`, and still fails `check_except(&{other})`.

- [ ] **Step 2: Run them.** Run: `cargo test -p cambiumdb-sim -p cambiumdb-core --test conformance_test`. Expected: compile errors.

- [ ] **Step 3: Implement.**
  - **`roll`:** still consumes exactly one draw. When `is_ckpt_put`, test `u < corrupt_checkpoint` first. With rate `0.0` this branch never fires, so the existing draw sequence is unchanged.
  - **`StorageModel::issue`:** `is_ckpt_put` is a put whose key contains `/ckpt/`. When the fault is `CorruptCheckpoint`, draw one more `u64` for `pick`, as `Stall` draws its duration.
  - **`complete`:**
    - `CorruptCheckpoint` applies the put with `bytes[pick % len] ^= 0xFF`, and only if the put creates the object.
    - It records the key in `corrupted`, increments the count, and responds `Created`.
    - The trace event records the request as issued: the original bytes, with `Created`. Since the key is in `corrupted`, `check_except` ignores every event on that key, which is the "honest trace".
  - **`check_except`:** skips every event whose request is a `PutIfAbsent` or `Get` on an exempt key. Lists are checked as before.
  - **Invariants:**
    - `check_invariants` calls `check_except(trace, storage.corrupted())`.
    - `recovery_targets` skips keys in `storage.corrupted()`. Any other undecodable `ckpt/` object is still invariant 5.
  - **CLI:** `main.rs` parses `--faults <standard|checkpoint-damage>` (default `standard`) for `run` and `replay`, and passes it to `run_seed`. `Totals` adds `corrupted checkpoints` and `skipped checkpoints` (notices) to the summary line, and the usage text lists the flag.

- [ ] **Step 4: Run.**
  - `cargo test -p cambiumdb-sim -p cambiumdb-core`: PASS.
  - `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000`: 1000 passed, with the same totals line as before this task.
  - `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000 --faults checkpoint-damage`: 1000 passed, with corrupted and skipped checkpoints both in the hundreds or more.

- [ ] **Step 5: Commit.** `git commit -m "sim: checkpoint-damage fault profile"`.

### Task 6: Notice invariant and the close-on-bad-checkpoint mutation

**Files:**
- Modify: `crates/sim/src/invariants.rs` (`RunContext` fields, `check_skip_notices`)
- Modify: `crates/sim/src/real.rs` (`RealRun::final_start`, `RealRun::final_skips`)
- Modify: `crates/core/src/mutation.rs` (`Mutation::CloseOnBadCheckpoint`), `crates/core/src/owner/recovery.rs` (mutation point)
- Test: `crates/sim/tests/mutation_test.rs`, `crates/sim/tests/sim_test.rs`

**Interfaces:**
- Consumes: `SimReport::notices` (Task 3), `StorageModel::corrupted()` and `FaultProfile` (Task 5).
- Produces:
  - `RunContext` gains `notices: &'a [(usize, Notice)]`, `final_slot: usize` and `final_start: Instant`.
  - `RealRun` gains `pub final_start: Instant`, plus `pub fn final_skips(&self) -> (usize, usize)`, returning the final owner's skip count and the number of checkpoints that existed when it started.
  - `run_mutated(m, seeds, zombie, profile: FaultProfile, eligible)`.

- [ ] **Step 1: Write the failing tests.**
  - `sim_test.rs`, `checkpoint_damage_reaches_full_replay`: over seeds 0..300 under `CheckpointDamage`, some run has `final_skips() == (n, n)` with `n >= 1`. That is, every checkpoint was bad and the final owner replayed from `log/1`.
  - `mutation_test.rs`, `close_on_bad_checkpoint_is_caught`:
    - `run_mutated(CloseOnBadCheckpoint, 0..100, false, CheckpointDamage, |r| r.report.notices.iter().any(|(_, n)| matches!(n, Notice::CheckpointSkipped { .. })))`;
    - assert `eligible >= 10` and `caught * 10 >= eligible * 9`;
    - assert `ids` contains `2`.
  - Existing `run_mutated` calls pass `FaultProfile::Standard`, and their thresholds are unchanged.
  - `invariants` unit test, `a_skip_of_a_healthy_checkpoint_is_invariant_5`: call `check_skip_notices` directly with a hand-built `RunContext` whose notices name a key not in `corrupted`. It fails with id 5.

- [ ] **Step 2: Run them.** Run: `cargo test -p cambiumdb-sim`. Expected: compile errors.

- [ ] **Step 3: Implement.**
  - **`check_skip_notices`:** runs from `check_invariants` just before invariant 5's result. It reports id 5 when:
    - (a) any notice from any owner names a `ckpt/` segment that is not in `storage.corrupted()`; or
    - (b) the final owner's notices, in order, differ from the expected list.

    The expected list is the `ckpt/` keys that existed at `final_start`, newest first, cut at the first one not in `corrupted`. The keys that existed at `final_start` are every stored `ckpt/` key except those whose put event in the trace has `start >= final_start`. The run is quiescent at `final_start`, so later events belong to the final owner.
  - **`simulate`:** records `final_start = sim.now()` before `start_owner`.
  - **Mutation:** add `Mutation::CloseOnBadCheckpoint`, documented as "closes Corrupt on a bad checkpoint instead of falling back". On `CkptError::Bad`, when it is on, `close(corrupt(reason))`.

- [ ] **Step 4: Run.**
  - `cargo test -p cambiumdb-sim`: PASS.
  - Both 1000-seed sweeps (standard, and `--faults checkpoint-damage`) pass.

- [ ] **Step 5: Commit.** `git commit -m "sim: check skip notices; mutation test for close-on-bad-checkpoint"`.

### Task 7: Engine API view, `Value` and `ValueInfo`

**Files:**
- Modify: `crates/engine/src/api.rs` (types, `read`/`get` signatures; `entry_content` becomes `value`)
- Modify: `crates/engine/src/demo.rs`, `crates/engine/tests/{api_test,integration_test}.rs`, `crates/engine/README.md`, `README.md` (any `(Entry, Bytes)` example)
- Test: `crates/engine/tests/api_test.rs`

**Interfaces:**
- Produces (`cambiumdb_engine::api`):
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct Value { pub version: Seq, pub metadata: Metadata, pub content: Bytes }
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct ValueInfo { pub version: Seq, pub metadata: Metadata, pub size: u64, pub deleted: bool }
  NamespaceHandle::read(&self, path: &str) -> Result<Option<Value>, ReadError>
  Txn::read(&mut self, path: &str) -> Result<Option<Value>, ReadError>
  Snapshot::read(&self, path: &str) -> Result<Option<Value>, ReadError>
  Snapshot::get(&self, path: &str) -> Option<ValueInfo>   // tombstone: deleted true, size 0, empty metadata
  ```

- [ ] **Step 1: Write the failing tests.**
  - `read_returns_value_with_version_and_metadata`: put `a` with `meta()`. `read("a")` is `Value { version: seq, metadata: meta(), content: b"v" }`.
  - `snapshot_get_reports_tombstone_as_deleted`: put `a`, then delete `a`. `state_at(delete_seq)?.get("a") == Some(ValueInfo { version: delete_seq, metadata: Metadata::new(), size: 0, deleted: true })`. At `put_seq`: `deleted: false` and `size == 1`.
  - Update every existing `.1`/`.0` tuple access to `.content`/`.version`.

- [ ] **Step 2: Run them.** Run: `cargo test -p cambiumdb-engine`. Expected: compile errors (no `Value`).

- [ ] **Step 3: Implement.**
  - Replace `Fetcher::entry_content` with `async fn value(&self, entry: Option<Entry>) -> Result<Option<Value>, ReadError>`.
  - Add `impl From<&Entry> for ValueInfo` (private helper is fine).
  - `Txn::read` still records `entry.version` (or `Seq(0)`) before converting.
  - Update the demo's and the READMEs' read examples.

- [ ] **Step 4: Run.**
  - `cargo test -p cambiumdb-engine`: PASS.
  - `grep -nE "pub (async )?fn .*(Entry|Location|SegNo|Range<)" crates/engine/src/api.rs` prints nothing.
  - `cargo doc -p cambiumdb-engine --no-deps` builds without warnings.

- [ ] **Step 5: Commit.** `git commit -m "engine: Value and ValueInfo; no layout types in the API"`.

### Task 8: S3 Express detection, env config, opt-in AWS tests

**Files:**
- Modify: `crates/storage/src/s3.rs` (`is_directory_bucket`, `S3Config::from_env`, `session_token`, Express flag)
- Modify: `crates/engine/src/demo.rs` (`backend()` uses `S3Config::from_env`; usage and module doc mention `--x-s3`)
- Modify: `crates/storage/tests/s3_test.rs` (`session_token: None` in `cfg`)
- Create: `crates/storage/tests/s3_aws_test.rs`, `crates/engine/tests/s3_aws_test.rs`
- Test: unit tests in `crates/storage/src/s3.rs`

**Interfaces:**
- Produces:
  ```rust
  pub fn is_directory_bucket(bucket: &str) -> bool;            // bucket.ends_with("--x-s3")
  pub struct S3Config { /* existing */ pub session_token: Option<String> }
  impl S3Config {
      /// Region: CAMBIUMDB_S3_REGION, then AWS_REGION, else "us-east-1". Endpoint: CAMBIUMDB_S3_ENDPOINT.
      /// allow_http: CAMBIUMDB_S3_ALLOW_HTTP=1 or an http:// endpoint. Keys: CAMBIUMDB_S3_ACCESS_KEY /
      /// AWS_ACCESS_KEY_ID, CAMBIUMDB_S3_SECRET_KEY / AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN.
      /// express: is_directory_bucket(bucket). request_timeout: 10 s.
      pub fn from_env(bucket: &str) -> S3Config;
  }
  ```
  - `S3Storage::new` uses `with_s3_express(cfg.express || is_directory_bucket(&cfg.bucket))` and `with_token` when `session_token` is set.
  - `session_token` is my call. Without it, temporary (SSO or role) keys can't sign requests outside EC2.

- [ ] **Step 1: Write the failing tests.**
  - Unit test `directory_bucket_names`: `"b--usw2-az1--x-s3"` is true; `"b"`, `"x-s3"` and `"b--x-s3-old"` are false.
  - `s3_aws_test.rs` (storage), `conformance_suite_on_aws_buckets`:
    - Read `CAMBIUMDB_AWS_TEST_BUCKETS`. If it's unset or empty, `eprintln!("skipped: CAMBIUMDB_AWS_TEST_BUCKETS not set")` and return.
    - Otherwise, for each comma-separated bucket, `run_suite(Arc::new(S3Storage::new(S3Config::from_env(b))?), &format!("cambiumdb-aws-test/{nanos}/"))`, then `check(&trace)` is `Ok`.
    - Failure messages say "bucket #<i>", never the bucket name.
  - `s3_aws_test.rs` (engine), `walkthrough_on_aws_buckets`: the same gate. For each bucket, `demo::run(&["walkthrough", "--backend", &format!("s3:{b}")], &mut Vec::new())` is `Ok`.

- [ ] **Step 2: Run them.** Run: `cargo test -p cambiumdb-storage -p cambiumdb-engine`. Expected: compile errors. Once it compiles, the AWS tests print "skipped" and pass.

- [ ] **Step 3: Implement** to the interfaces above. `demo::backend` becomes `S3Storage::new(S3Config::from_env(bucket))`.

- [ ] **Step 4: Run.**
  - `cargo test -p cambiumdb-storage -p cambiumdb-engine`: PASS.
  - The SeaweedFS-backed `s3_test` still passes.

- [ ] **Step 5: Commit.** `git commit -m "storage: detect S3 Express directory buckets; opt-in AWS tests"`.

### Task 9: Recovery phase timings in the driver

**Files:**
- Modify: `crates/engine/src/driver.rs` (`spawn_with_phases`, `RecoveryTimings`)
- Modify: `crates/engine/src/api.rs` (`Engine::start` uses it; `NamespaceHandle::recovery_timings`)
- Test: `crates/engine/tests/api_test.rs`

**Interfaces:**
- Produces:
  ```rust
  // driver.rs
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct PhaseSpan { pub phase: &'static str, pub wall: Duration, pub in_handle: Duration }
  #[derive(Debug, Clone, Default, PartialEq, Eq)]
  pub struct RecoveryTimings { pub phases: Vec<PhaseSpan> }
  impl RecoveryTimings { pub fn total(&self) -> Duration; pub fn get(&self, phase: &str) -> Option<&PhaseSpan>; }
  impl Driver {
      pub fn spawn_with_phases<M: StateMachine + Send + 'static>(
          machine: M, initial: Vec<Output>, storage: Arc<dyn Storage>, clock: Arc<dyn Clock>,
          phase_of: fn(&M) -> &'static str,
      ) -> DriverHandle<M>;
  }
  impl<M> DriverHandle<M> { pub fn recovery_timings(&self) -> Option<RecoveryTimings>; }
  // api.rs
  impl NamespaceHandle { pub fn recovery_timings(&self) -> Option<RecoveryTimings>; }
  ```
- Semantics:
  - Wall time uses `std::time::Instant`, measured from `spawn_with_phases` until `phase_of` first returns `"serving"` or `"closed"`.
  - Each `feed` measures its `handle` call and adds it to the phase that was current when the call started. Decoding the checkpoint and building the index therefore count as `load_checkpoint`'s `in_handle`, and `wall - in_handle` is mostly time spent waiting on storage.
  - Timings are published to the shared state before any later command is processed, so they are `Some` by the time `Engine::open` returns.
  - `Driver::spawn` keeps its signature and records nothing (`None`).
  - Core gains no timing code.

- [ ] **Step 1: Write the failing test** `recovery_timings_cover_each_recovery_phase`:
  - Open a fresh namespace.
  - The phase names in `recovery_timings().unwrap().phases` equal `["claim_epoch", "load_checkpoint", "probe_tail", "write_fence"]`.
  - Every span has `in_handle <= wall`.
  - `total()` equals the sum of the walls.

- [ ] **Step 2: Run it.** Run: `cargo test -p cambiumdb-engine --test api_test recovery_timings`. Expected: compile error.

- [ ] **Step 3: Implement** to the interfaces above. `Engine::start` calls `Driver::spawn_with_phases(owner, …, Owner::phase_name)`.

- [ ] **Step 4: Run.** Run: `cargo test -p cambiumdb-engine`. Expected: PASS, including the existing `driver_test`.

- [ ] **Step 5: Commit.** `git commit -m "engine: per-phase recovery timings"`.

### Task 10: `cold-start` reproduces the spike's M4

**Files:**
- Modify: `crates/engine/src/demo.rs` (`cold_start`, options, usage)
- Test: `crates/engine/tests/integration_test.rs`

**Interfaces:**
- Consumes: `NamespaceHandle::recovery_timings` (Task 9).
- CLI: `cold-start --backend <B> --paths <n> [--tail-segments 100] [--tail-bytes 65536] [--repeats 3] [--batch 1000] [--confirm-secs 120]`. `--ckpt-every` is removed.

- [ ] **Step 1: Write the failing test** `cold_start_reports_phase_split_and_median`:
  - Run `demo::run(&["cold-start", "--backend", "memory", "--paths", "3000", "--tail-segments", "5", "--tail-bytes", "65536", "--repeats", "2", "--batch", "500"], &mut out)`.
  - It returns `Ok`, and the output contains `"median"`, `"ckpt get"`, `"ckpt decode"`, `"probe_tail"`, `"checkpoint gets: 1"` and `"tail segments read: "`.

- [ ] **Step 2: Run it.** Run: `cargo test -p cambiumdb-engine --test integration_test cold_start`. Expected: FAIL (unknown option).

- [ ] **Step 3: Implement.** The sequence:
  1. **Seed.** Engine A, with checkpoints off (`checkpoint_every_segments` and `checkpoint_every_bytes` at `u64::MAX`), writes `--paths` paths `p/{i:09}`, `--batch` puts per op.
  2. **Checkpoint.** Drop A. Engine B (`checkpoint_every_segments: 1`) opens and commits one marker op. The tail now spans every seed segment, so this triggers a checkpoint.
     - Poll `List ckpt/` every 100 ms until its highest number equals the highest `log/` number at the marker's commit.
     - If that doesn't happen within `--confirm-secs`, fail with `"checkpoint covering the seed was not confirmed in N s"`.
  3. **Tail.** Drop B. Engine C (checkpoints off) writes `--tail-segments` ops, one at a time. Each is `ceil(tail_bytes / 16384)` inline puts of at most 16 KiB (`t/{k}/{j}`), so each lands in its own segment of about `--tail-bytes`.
  4. **Timed opens.** Drop C. For each repeat, a fresh `Engine` (cold cache, checkpoints off) over a `CountingStorage` wrapper (Gets counted by `ckpt/` and `log/`) times `open`, then reads the last seed path and the last tail path.
  5. **Report.** A markdown table with one row per repeat plus a `median` row. Columns: claim_epoch, ckpt get (`wall - in_handle`), ckpt decode (`in_handle`), probe_tail, write_fence, open total.
     - Above the table: paths, the checkpoint object's size in bytes, and seeding time.
     - Per repeat: `checkpoint gets: <n>` and `tail segments read: <n>`.
     - If any repeat's checkpoint gets is not 1, or a read is missing, return `Err`.
     - Each repeat adds one empty fence segment to the tail. Say so in a one-line note under the table.

- [ ] **Step 4: Run.**
  - `cargo test -p cambiumdb-engine`: PASS.
  - `cargo run -p cambiumdb-engine --bin cambiumdb-demo -- cold-start --backend localfs:$(mktemp -d) --paths 100000` prints the table.

- [ ] **Step 5: Commit.** `git commit -m "demo: cold-start reproduces M4 with a per-phase split"`.

### Task 11: Parameterised EC2 scripts under `bench/aws/`

**Files:**
- Create: `bench/aws/build-al2023.sh`, `bench/aws/userdata.sh`, `bench/aws/render-userdata.sh`, `bench/aws/check-public.sh`, `bench/aws/README.md`

**Interfaces:**
- Consumes: the spike scripts on the local branch `spike/storage-measurements` (`spikes/storage-bench/aws/`), read with `git show`. Never merge or cherry-pick that branch.
- `render-userdata.sh` takes the environment variables `STD_BUCKET`, `EXP_BUCKET`, `REGION` (default `us-west-2`) and `WATCHDOG_SECS` (default `5400`). It writes a rendered userdata to stdout, or to a path given as `$1`, for the launch step. The rendered file is never committed; `.gitignore` gets `bench/aws/*.rendered.sh`.

- [ ] **Step 1: Write the check first.** `check-public.sh` exits non-zero when tracked files match any of:
  - the spike's bench-bucket prefix, built in the script from two pieces (`"grove""fs-bench"`) so the script never matches itself;
  - a 12-digit number;
  - `arn:aws`;
  - a literal bucket name ending in `--x-s3` (outside `is_directory_bucket` and its tests and docs).

  Run it: `bash bench/aws/check-public.sh`. Expected: exit 0 on the current tree. Then it must fail on a scratch file containing that prefix followed by `-x`; delete that file afterwards.

- [ ] **Step 2: Write the scripts.**
  - **`build-al2023.sh`** (run in an `amazonlinux:2023` container with the repo at `/src` and output at `/out`) builds:
    - `cambiumdb-demo` (`cargo build --release --locked -p cambiumdb-engine --bin cambiumdb-demo`);
    - the two opt-in test binaries (`cargo test --release --locked -p cambiumdb-storage --test s3_aws_test --no-run` and the same for `-p cambiumdb-engine`), copied to `/out` under fixed names.
  - **`userdata.sh`** is the spike's structure with variables:
    - the watchdog;
    - `lscpu` and AZ-id capture;
    - for each `std:$STD_BUCKET` and `exp:$EXP_BUCKET`:
      - `walkthrough`;
      - both test binaries with `CAMBIUMDB_AWS_TEST_BUCKETS=$b`;
      - `bench` for every rate in `100 1000 5000` × window in `0 10 50 100`, `--secs 20`;
      - `cold-start` for paths in `10000 100000 1000000`, `--tail-segments 100 --tail-bytes 65536 --repeats 3`.
    - Each command's output goes to `res/<n>-<name>.txt`, uploaded to `s3://$STD_BUCKET/results/` after each step.
    - It shuts down at the end.
  - **`README.md`**: prerequisites (two buckets, the instance role's policy with placeholders `<STD_BUCKET>` and `<EXP_BUCKET>` only), the build, render, launch, fetch and teardown steps, and the note that launching needs the owner's go-ahead and the experiment account.

- [ ] **Step 3: Verify.**
  - `bash -n bench/aws/*.sh`: no syntax errors.
  - `STD_BUCKET=s EXP_BUCKET=e bash bench/aws/render-userdata.sh | grep -c 'STD_BUCKET\|EXP_BUCKET'` prints `0`, because every placeholder is substituted.
  - `bash bench/aws/check-public.sh`: exit 0.

- [ ] **Step 4: Commit.** `git commit -m "bench: parameterised AWS scripts for the engine measurement run"`.

### Task 12: The AWS run and the results report (needs the user's go-ahead)

**Files:**
- Create: `docs/design/measurements/<run-date>-engine-aws-us-west-2.md`
- Modify: `README.md` (only if the numbers contradict its latency statements)

**Interfaces:**
- Consumes: Task 11's scripts; the spike report `docs/design/measurements/2026-11-29-aws-us-west-2.md` on `spike/storage-measurements` (read with `git show`).

- [ ] **Step 1: Ask the user for the go-ahead.** State what will be launched before launching anything:
  - one `c7i.large` in `usw2-az1` with a 90-minute watchdog;
  - an S3 Standard bucket and an Express directory bucket;
  - an instance role scoped to the two buckets.

  Also confirm the account and profile. Wait for an explicit yes.

- [ ] **Step 2: Run.** In this order:
  1. Build with `build-al2023.sh`.
  2. Create the buckets and role.
  3. Upload the artifacts.
  4. Render the userdata and launch.
  5. Wait for `results/DONE` (or the watchdog).
  6. Fetch the results into the scratchpad, outside the repo.
  7. Tear down the instance, role and buckets.
  8. Confirm the teardown by listing.

- [ ] **Step 3: Write the report.** It mirrors the spike report's "read this first" caveats, the instance and AZ, and the dates. Then:
  - **Correctness:** walkthrough and opt-in test results per bucket type.
  - **M3:** the engine's `bench` table per bucket type, next to the spike's raw M3 rows (Standard 44.0/83.2 ms and Express 16.8/26.8 ms at 1000 ops/s, W=10).
  - **M4:** the median per-phase `cold-start` split at 10k, 100k and 1M paths, next to the spike's M4 (1M paths: Standard 1090 ms, Express 721 ms).

  Use no bucket names, account IDs or ARNs. Raw outputs are summarised, not committed verbatim, if they contain any of those.

- [ ] **Step 4: Check the README's latency statements** against the measured numbers, and change any that the numbers contradict.

- [ ] **Step 5: Verify and commit.** `bash bench/aws/check-public.sh` exits 0. `git commit -m "docs: engine measurements on S3 Standard and Express"`.
