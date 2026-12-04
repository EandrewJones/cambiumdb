# Compaction and Retention Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move checkpointing out of the owner into a compactor, bound the exactly-once `op_id` set by time recorded in the log, and add storage `delete` with a retention floor and GC that stays safe against stale writers without any timing assumption.

**Architecture:**
- A new sans-IO `Compactor` state machine in `cambiumdb-core` follows the log with its own index copy and writes checkpoints. The engine runs all compactors on one dedicated thread.
- `OpId` embeds a 48-bit millisecond timestamp. The owner records a monotone expiry cutoff in every segment header, and the index prunes outcomes below it.
- In PR C the compactor alone deletes, below a floor witnessed by a retained checkpoint. It never deletes epoch-start fences or pinned segments. Recovery lists `ckpt/` once after its fence to detect a stale view (T27).

**Tech Stack:** Rust 2021; bytes, postcard, crc32c, sha2 (core); tokio, object_store (storage/engine); proptest; Stateright (check); cargo-mutants.

**Spec:** `docs/superpowers/specs/2026-12-03-compaction-retention-design.md`

## Global Constraints

- Three PRs, built in order: **A** (Tasks 1–7), **B** (Tasks 8–12), **C** (Tasks 13–23). Each PR ends green on its own: `cargo test --workspace --exclude cambiumdb-server`, clippy with `-D warnings` (default and all features), the three CI sweeps, the model check, and the wasm32 build of core and the sim library.
- `cambiumdb-core` has no tokio, no `std::time`, no `rand`, and no I/O. It builds for `wasm32-unknown-unknown`, and so does the `cambiumdb-sim` library.
- Safety must never depend on wall-clock time or lease timing. Time enters only as `Input::WallClock`, and its effect is recorded in the log.
- Only the compactor issues `StorageRequest::Delete`. The owner never does.
- Never delete: `epoch/` objects, epoch-start segments (`Index::epoch_starts`), the newest checkpoint, or a segment or blob that the floor checkpoint pins.
- Defaults:
  - `CompactorConfig`: `checkpoint_every_segments` 1,000; `checkpoint_every_bytes` 256 MiB; `poll_us` 1,000,000; `probe_window` 32; `probe_bytes` 64 MiB; `backoff_initial_us` 10,000; `backoff_max_us` 1,000,000; `retention: None`.
  - `OwnerConfig`: `op_retention_ms` 604,800,000 (7 days; `u64::MAX` disables expiry); `max_future_ms` 300,000; `max_recovery_restarts` 3.
- Encoding `VERSION` goes to 3 in PR B. Nothing reads older versions, and there is no migration or compatibility code.
- The repo is public: no account IDs, ARNs, bucket names, credentials or absolute local paths in code, docs, test output or commit messages.
- CPU: at most 4 cores for anything run (`--jobs 4`, `--test-threads=4`, mutants `-j 2` with `--jobs 2`).
- Sweeps use `--profile sweep`, never `--release`.
- Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A recovering owner whose loaded checkpoint and tail were deleted mid-recovery, so the probe ends in a hole.** Expected: it never serves from that view; it restarts (T27) and then serves correctly. Pinned in Task 19 (`stale_probe_hole_restarts`) and by sim invariant 12.
2. **Two compactors with different `keep_checkpoints` racing on one namespace.** Expected: no checkpoint that is the newest ever written gets deleted, and no pinned data disappears. Pinned in Task 21 (`two_compactors_race`, the second compactor in `--faults trim`).
3. **A client clock hours fast or slow relative to the owner.** Expected: fast means accepted up to `max_future_ms`, then `NotCommitted` / `SubmitError::Invalid`; slow means spurious `Expired`; never a double apply. Pinned in Task 9 (`far_future_id_not_committed`, `slow_client_clock_expires_never_reapplies`).
4. **`state_at` or a held `Snapshot` while the floor moves past it.** Expected: `ReadError::Trimmed`, never wrong bytes and never `Corrupt`. Pinned in Task 20 (`snapshot_overtaken_by_floor_is_trimmed`).
5. **Every retained checkpoint is corrupt after trimming.** Expected: recovery closes `Corrupt` after `max_recovery_restarts`, instead of replaying a trimmed log from `log/1` and forking it. Pinned in Task 19 (`all_retained_bad_after_trim_closes`).

---

# PR A: the compactor (Tasks 1–7)

### Task 1: Extract the windowed tail reader

**Files:**
- Create: `crates/core/src/tail.rs`
- Modify: `crates/core/src/lib.rs` (add `pub mod tail;`), `crates/core/src/owner/recovery.rs` (the probe uses `TailReader`), `crates/core/src/owner/state.rs` (`ProbeState` becomes a wrapper around `TailReader`, or is replaced by it)
- Test: `crates/core/tests/tail_test.rs`

**Interfaces:**
- Produces:
  ```rust
  pub struct TailReader { /* next_issue, outstanding, refetch, buffer, buffered_bytes, largest_seen, first_none */ }
  impl TailReader {
      pub fn new(first_slot: u64) -> TailReader;
      /// Slots to Get now, given the next slot to replay, the window and the byte budget.
      pub fn issue(&mut self, next_replay: u64, window: u32, budget: u64) -> Vec<u64>;
      /// A Get of `slot` answered. Returns nothing; the caller then drains.
      pub fn arrived(&mut self, slot: u64, next_replay: u64, budget: u64, got: Option<Bytes>);
      /// The next slot's bytes, if they arrived (removed from the buffer).
      pub fn take(&mut self, next_replay: u64) -> Option<Bytes>;
      /// `Some(slot)` once `slot` is the end of the log (`first_none == next_replay`).
      pub fn ended_at(&self, next_replay: u64) -> Option<u64>;
      /// A Get of `slot` failed and will be retried by timer: still outstanding.
      pub fn is_outstanding(&self, slot: u64) -> bool;
  }
  ```
  It derives `Clone, PartialEq, Eq, Hash`, as `ProbeState` does.

- [ ] **Step 1: Write the failing tests** in `tail_test.rs`:
  - `issues_only_next_until_first_arrival`: `TailReader::new(5).issue(5, 32, 1<<20) == vec![5]`.
  - `window_caps_outstanding`: after `arrived(5, 5, ..., Some(100 bytes))`, `issue(6, 3, 1<<20).len() == 3`.
  - `out_of_order_buffered_and_taken_in_order`: arrivals 7, then 6 (next_replay 6) → `take(6)` is Some, then `take(7)` is Some.
  - `none_ends_log`: arrival `None` at 6 with next_replay 6 → `ended_at(6) == Some(6)`.
  - `budget_forces_refetch`: budget 150, two 100-byte arrivals ahead of next_replay → one is dropped and re-issued later (`issue` returns it again after `take`).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test tail_test`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** `TailReader` by moving the logic of `pump_probe`, `on_probe` and `drain_probe_buffer` unchanged (same budget and reservation rules, same `debug_assert!`). `Owner` keeps only the replay/close decisions and the `Purpose::Probe` sends.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` (all existing `owner_recovery_test` probe tests must still pass unchanged), then `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000`. Expected: PASS, and the same coverage counts as before the change for T4/T5/T6.
- [ ] **Step 5: Commit** `refactor(core): extract the windowed tail reader shared by recovery and the compactor`.

### Task 2: `CompactorConfig` and the compactor's Load and Follow phases

**Files:**
- Create: `crates/core/src/compactor/mod.rs`, `crates/core/src/compactor/state.rs`
- Modify: `crates/core/src/lib.rs`, `crates/core/src/owner/mod.rs` (add `Notice::CompactorReloaded { reason: String }`), `crates/core/src/owner/recovery.rs` (make `load_checkpoint`'s bad/close classification a free function `classify_checkpoint(ns, s, got, epoch_limit: Option<Epoch>) -> Result<Checkpoint, CkptError>` in `crates/core/src/encoding.rs` or a new `crates/core/src/checkpoint.rs`; the compactor passes `None` and never closes on an epoch)
- Test: `crates/core/tests/compactor_test.rs`

**Interfaces:**
- Consumes: `TailReader` (Task 1), `Index::apply_chained`, `decode_checkpoint`, `keys::ckpt_prefix`.
- Produces:
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq, Hash)]
  pub struct CompactorConfig { pub checkpoint_every_segments: u64, pub checkpoint_every_bytes: u64,
      pub poll_us: u64, pub probe_window: u32, pub probe_bytes: u64,
      pub backoff_initial_us: u64, pub backoff_max_us: u64 }   // `retention` added in Task 21
  impl Default for CompactorConfig  // values from Global Constraints
  #[derive(Clone, PartialEq, Eq, Hash)]
  pub struct Compactor { .. }
  impl Compactor {
      pub fn new(config: CompactorConfig, ns: Namespace, now: Instant) -> (Compactor, Vec<Output>);
      pub fn index(&self) -> &Index;
      pub fn phase_name(&self) -> &'static str; // "load", "follow", "checkpoint", "closed" ("gc" in Task 21)
      pub fn coverage(&self) -> &Coverage;
  }
  impl StateMachine for Compactor // Input::Submit: debug_assert!(false) and ignore
  ```

- [ ] **Step 1: Write the failing tests** (a helper drives the compactor against a `BTreeMap<Key, Bytes>` store, answering every request honestly and delivering `Tick` at each `WakeAt`):
  - `loads_newest_good_checkpoint_then_follows`: store holds ckpt at segment 3 and log 1..=5 → after running, `index().last_segment() == SegNo(5)` and the index equals `replay` over log 1..=5.
  - `falls_back_on_bad_checkpoint`: newest ckpt bytes corrupted → one `Notice::CheckpointSkipped`, same final index.
  - `none_at_next_slot_polls_after_poll_us`: after catching up, the last output is `WakeAt(now + poll_us)`, and after `Tick` it re-Gets that slot.
  - `chain_break_reloads`: log slot 4 holds a segment whose `prev_hash` is wrong → `Notice::CompactorReloaded`, and the phase goes back to `"load"` after a backoff `WakeAt`.
  - `transient_errors_retry_with_backoff`: a `Transient` on the ckpt List → the same List is re-sent after a `WakeAt`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test compactor_test`. Expected: FAIL.
- [ ] **Step 3: Implement.** Phases: `Load(LoadState)` and `Follow(TailReader)`. Follow replays strictly in slot order with `Index::apply_chained`. Unlike the owner, a higher epoch is not an error. Errors use the owner's `Backoff` (move `Backoff` to `crates/core/src/backoff.rs` so both can use it). `Permanent` closes with `Output::Closed { reason: StoragePermanent }`.
- [ ] **Step 4: Run** the tests. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): compactor load and follow phases`.

### Task 3: The compactor writes checkpoints; the owner stops

**Files:**
- Modify: `crates/core/src/compactor/mod.rs`; delete `crates/core/src/owner/checkpoint.rs`; `crates/core/src/owner/{mod.rs,state.rs,recovery.rs}` (remove `Checkpointer`, `Purpose::PutCkpt/VerifyCkpt`, `start_tail`/`replayed`/`seed_from_tail`, `checkpoint_after_commit`); `crates/core/src/owner/commit.rs` (remove the call); `crates/core/src/types.rs` (remove `checkpoint_every_*` from `OwnerConfig`); `crates/core/src/mutation.rs` (`CheckpointOmitsOutcomes` doc now says "compactor"; add `CompactorSkipsListBeforeCheckpoint`)
- Delete: `crates/core/tests/owner_checkpoint_test.rs`; move its still-meaningful cases (trigger on segments, trigger on bytes, counters count down by what was covered, one in flight, `AlreadyExists`+same bytes is done) into `compactor_test.rs`.
- Modify: `crates/core/tests/types_test.rs`, `crates/core/tests/owner_recovery_test.rs:960` (drop the field)

**Interfaces:**
- Produces: phase `"checkpoint"`. The sequence is List `ckpt/` → `PutIfAbsent ckpt/<s>` → optional verifying Get. It writes `ckpt/<s>` (key format unchanged until Task 20).

- [ ] **Step 1: Write the failing tests** in `compactor_test.rs`:
  - `checkpoint_after_every_segments`: `checkpoint_every_segments: 2`, log 1..=4 → `ckpt/…02` and `ckpt/…04` exist, and each decodes to `replay(log 1..=s).to_checkpoint(ns)`.
  - `checkpoint_after_every_bytes`: `checkpoint_every_bytes: 1` → a checkpoint after the first segment.
  - `lists_before_put_and_skips_if_ahead`: a `ckpt/…04` exists while the compactor is at 2 → no put of `ckpt/…02`, phase returns to `"load"`, and it ends with index at 4.
  - `already_exists_same_bytes_is_done`, `already_exists_other_decodable_is_done`, `already_exists_garbage_gives_up_until_next_trigger`.
  - `ambiguous_put_verifies_with_get`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement** the checkpoint phase: counters count down by what the written checkpoint covered (the old `Checkpointer` rule). One checkpoint is in flight at a time. While it is in flight the compactor keeps following (reads continue, and a new trigger waits). `CheckpointOmitsOutcomes` clears `outcomes` before encoding. `CompactorSkipsListBeforeCheckpoint` skips the List and puts directly. Then delete the owner's checkpointer.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core && cargo test -p cambiumdb-core --features coverage --test owner_coverage_test`. Expected: PASS; `grep -rn "encode_checkpoint\|to_checkpoint" crates/core/src/owner` prints nothing.
- [ ] **Step 5: Commit** `feat(core)!: compactor writes checkpoints; the owner no longer checkpoints`.

### Task 4: Compactor coverage

**Files:**
- Modify: `crates/core/src/coverage.rs`, `crates/core/src/compactor/*.rs`
- Test: `crates/core/tests/owner_coverage_test.rs` (add compactor cases; already `required-features = ["coverage"]`)

**Interfaces:**
- Produces: `pub enum CompactorTransition { C1, …, C9 }` with `ALL` and `describe()`, `Item::Compactor(CompactorTransition)`, and `Coverage::record_compactor(CompactorTransition)`. The table goes in the module docs:

| C | From → to | Trigger |
|---|---|---|
| C1 | Load → Follow | a checkpoint loaded, or none listed |
| C2 | Load → Load | a listed checkpoint is bad; try older (`CheckpointSkipped`) |
| C3 | Follow → Follow | a segment replayed |
| C4 | Follow → Follow (idle) | next slot `None`; poll after `poll_us` |
| C5 | Follow → Checkpoint | the interval is reached; List `ckpt/` |
| C6 | Checkpoint → Follow | checkpoint `Created`, or verified as present |
| C7 | Checkpoint → Load | a listed checkpoint is at or above ours (another compactor ahead, or trimmed) |
| C8 | Follow → Load | chain or decode failure (`CompactorReloaded`) |
| C9 | any → Closed | `Permanent` storage error |

  Task 21 adds C10–C12 for GC.

- [ ] **Step 1: Write the failing test** `compactor_transitions_recorded`: drive the scenarios from Tasks 2–3 and assert `coverage().count(Item::Compactor(Ck)) >= 1` for C1–C8, and C9 with a `Permanent` answer.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --features coverage --test owner_coverage_test`. Expected: FAIL.
- [ ] **Step 3: Implement** the recording at each site (one per occurrence, at the commit point, as in the owner's rules).
- [ ] **Step 4: Run** it. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): compactor transition coverage C1-C9`.

### Task 5: The simulator runs a compactor

**Files:**
- Modify: `crates/sim/src/scheduler.rs` (actors: owners plus `compactors: Vec<Option<Compactor>>`; `pub fn start_compactor(&mut self, config: CompactorConfig, now: Instant) -> usize`; compactors crash and restart at `crash_rate` like owners, and are never paused), `crates/sim/src/real.rs` (`compactor_config(profile) -> CompactorConfig` with `checkpoint_every_segments` 8 standard / 2 checkpoint-damage, `probe_window` as the owners'; `simulate` starts one compactor at time 0), `crates/sim/src/coverage.rs` (expected compactor items; C9 is unreachable because the sim injects no `Permanent` errors), `crates/sim/src/invariants.rs` (invariant 5 and `check_skip_notices` read checkpoints written by the compactor, with no change in logic), `crates/sim/src/main.rs` (the table prints compactor rows)
- Modify: `crates/sim/tests/mutation_test.rs` (`CheckpointOmitsOutcomes` is still caught; add `CompactorSkipsListBeforeCheckpoint`: with two compactors under `--faults checkpoint-damage` the sweep must catch it as an invariant-5 violation or a sim check `checkpoint_matches_log`, defined below)
- Modify: `crates/sim/corpus/*` only if a corpus entry no longer reproduces its pair. Regenerate with `cambiumdb-sim search` and say so in the commit.

**Interfaces:**
- Consumes: `Compactor`, `CompactorConfig` (Tasks 2–3).
- Produces: a new per-step sim check `checkpoint_matches_log` (inside invariant 5): every `ckpt/<s>` that decodes and is not in `corrupted()` equals `replay(history log 1..=s).to_checkpoint(ns)`.

- [ ] **Step 1: Write the failing tests:**
  - `sim_test.rs::compactor_writes_checkpoints`: seed 0 standard → at least one `ckpt/` key in `storage().objects()`.
  - `mutation_test.rs::catches_compactor_skips_list` (as above).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement** as listed. `RealRun::coverage()` sums compactor coverage too.
- [ ] **Step 4: Run:**
  ```
  cargo test -p cambiumdb-sim
  cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000
  cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --zombie
  cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --faults checkpoint-damage
  ```
  Expected: all exit 0 with no unexpected zero in the coverage table. If T24's rare trigger (a checkpoint from a newer epoch) changed rate, re-measure it and update the `GATE_MIN_SEEDS` doc comment.
- [ ] **Step 5: Commit** `feat(sim): run a compactor beside the owners`.

### Task 6: The model checker writes checkpoints as an atomic action

**Files:**
- Modify: `crates/check/src/model.rs` (`Action::WriteCheckpoint`; `Bounds::checkpoints: u8`, 1 in `ci()`; `owner_config()` loses `checkpoint_every_segments`), `crates/check/src/properties.rs` (the "a checkpoint written" reachability is kept), `crates/check/README.md` (new state counts)
- Test: `crates/check/tests/check_test.rs` (existing tests)

**Interfaces:**
- Produces: `WriteCheckpoint` is enabled while `checkpoints_written < bounds.checkpoints` and the log has at least one segment. It decodes `log/1..=n` from model storage, calls `index::replay(None, …)`, encodes `to_checkpoint`, and `PutIfAbsent`s `ckpt/<n>`.

- [ ] **Step 1:** Change `owner_config()` and run `cargo test -p cambiumdb-check --profile sweep -- --test-threads=1`. Expected: FAIL (the "a checkpoint written" reachability has no example).
- [ ] **Step 2: Implement** the action.
- [ ] **Step 3: Run** the same command. Expected: PASS for `exhaustive_at_ci_bounds` and `catches_planted_bug` in under 5 minutes. Record unique and total states, depth and wall time in the README table.
- [ ] **Step 4: Commit** `test(check): model checkpoints as an atomic compactor action`.

### Task 7: Engine wiring, demo, docs, and the latency check (closes PR A)

**Files:**
- Modify: `crates/engine/src/api.rs` (`Engine::with_compaction(self, Option<CompactorConfig>) -> Engine`; `Engine` owns a `CompactorThread`: one `std::thread` running a current-thread tokio runtime, and `open` sends it a request to `Driver::spawn` the namespace's compactor there. Dropping the handle or closing the namespace stops its compactor), `crates/engine/src/driver.rs` (no change in behaviour; `spawn` must accept a `Handle` to the target runtime, `spawn_on(handle, …)`), `crates/engine/src/demo.rs` (`cold-start` seeding uses `CompactorConfig { checkpoint_every_segments: 1, .. }` where it used owner fields; `bench` takes `--checkpoint-every <n>`), `crates/engine/tests/api_test.rs:296,560,779` (the configs move to `with_compaction`)
- Docs: `ARCHITECTURE.md` (the owner section loses "Checkpoints are written every…"; a new "Compactor" section; limitation 2 removed; limitation 3 still stands until PR C), `crates/core/README.md` and `crates/engine/README.md` where they mention owner checkpoints
- Test: `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `compactor_writes_checkpoints_off_the_owner`: memory backend, `with_compaction(Some(CompactorConfig { checkpoint_every_segments: 2, poll_us: 1_000, ..Default::default() }))`, commit 4 ops, then poll storage (bounded 5 s) until a `ckpt/` key exists. Reopening the namespace loads it (`recovery_timings` shows `load_checkpoint`).
  - `no_compaction_writes_no_checkpoints`: `with_compaction(None)` → no `ckpt/` key after 10 commits.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-engine --test api_test`. Expected: FAIL.
- [ ] **Step 3: Implement** as listed.
- [ ] **Step 4: Run** `cargo test --workspace --exclude cambiumdb-server --exclude cambiumdb-check` and `cargo clippy --workspace --all-targets --all-features -- -D warnings`. Expected: PASS.
- [ ] **Step 5: Latency check.** Run `cargo run --release -p cambiumdb-engine --bin cambiumdb-demo -- bench --backend localfs:<tmpdir> --rate 1000 --window-ms 10 --secs 20 --checkpoint-every 50` on `main` (owner checkpointing, using the equivalent owner config) and on this branch. Put both p50/p99/max tables in the PR description. Expected: on this branch, no p99 or max step at checkpoint boundaries.
- [ ] **Step 6: Commit** `feat(engine): run compactors on a dedicated thread; document the compactor`. **PR A ends here.**

---

# PR B: a bounded `op_id` set (Tasks 8–12)

### Task 8: Time-embedded `OpId`, the cutoff field, and pruning in `Index`

**Files:**
- Modify: `crates/core/src/types.rs` (`OpId` methods; `SegmentHeader::expiry_cutoff_ms: u64`; `Checkpoint::expiry_cutoff_ms: u64`), `crates/core/src/encoding.rs` (`VERSION = 3`), `crates/core/src/index.rs`
- Test: `crates/core/tests/prop_encoding_test.rs`, `crates/core/tests/index_test.rs`, `crates/core/tests/prop_model_test.rs`, `crates/core/tests/support/arb.rs` (generators produce cutoffs and time-embedded ids)

**Interfaces:**
- Produces:
  ```rust
  impl OpId {
      pub fn new(unix_ms: u64, random: [u8; 10]) -> OpId;   // panics in debug if unix_ms >= 1 << 48
      pub fn unix_ms(&self) -> u64;
      pub fn min_at(unix_ms: u64) -> OpId;                  // OpId::new(unix_ms, [0; 10])
  }
  impl Index { pub fn expiry_cutoff_ms(&self) -> u64; }
  ```
  `apply_segment` raises the cutoff to `max(self, header.expiry_cutoff_ms)` and then drops `outcomes` below `OpId::min_at(cutoff)` (`split_off`). It first rejects any entry whose `op_id.unix_ms() < self.expiry_cutoff_ms` (the cutoff before this segment) with `CorruptError("expired op_id in log")`.

- [ ] **Step 1: Write the failing tests:**
  - prop `op_id_time_round_trips`: for `t < 2^48`, `OpId::new(t, r).unix_ms() == t`.
  - prop `op_id_order_is_time_order`: `t1 < t2 ⇒ OpId::new(t1, a) < OpId::new(t2, b)`.
  - prop `segment_and_checkpoint_round_trip_with_cutoff`: existing round trips with arbitrary cutoffs.
  - `index_test::cutoff_never_decreases`: apply headers with cutoffs 10, 5 → `expiry_cutoff_ms() == 10`.
  - `index_test::prunes_outcomes_below_cutoff`: outcomes for ids at t = 1, 5, 9; a segment with cutoff 6 → only t = 9 remains.
  - `index_test::rejects_expired_id_in_log`: cutoff 6 in force; a next segment containing an id at t = 3 → `Err` with reason `"expired op_id in log"`, and the index is unchanged.
  - `index_test::same_segment_old_id_allowed`: the segment raising the cutoff to 6 contains an id at t = 3 → Ok, and that outcome is pruned.
  - prop `replay_with_cutoffs_agrees_with_model`: extend the naive model in `prop_model_test.rs` with the cutoff rule.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core`. Expected: FAIL.
- [ ] **Step 3: Implement.** `Index::to_checkpoint`/`from_checkpoint` carry the cutoff.
- [ ] **Step 4: Run** it. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core)!: time-embedded op ids and a monotone expiry cutoff in the log (format v3)`.

### Task 9: The owner admits against the cutoff and records it

**Files:**
- Modify: `crates/core/src/owner/mod.rs` (`Input::WallClock { unix_ms: u64 }`; field `wall_ms: Option<u64>` as `max(seen)`), `crates/core/src/owner/commit.rs` (`admit` order per spec; `freeze` sets `expiry_cutoff_ms`; `InFlight` keeps its cutoff), `crates/core/src/owner/recovery.rs` (the fence header carries `max(index cutoff, wall-derived cutoff)`), `crates/core/src/types.rs` (`Outcome::Expired`; `OwnerConfig::op_retention_ms`, `max_future_ms`), `crates/core/src/coverage.rs` (`OutcomeKind::Expired`), `crates/core/src/mutation.rs` (`ExpiryCutoffNotMonotone`: freeze uses the wall-derived cutoff without `max`; `ExpiryIgnoredOnAdmit`: skip admission step 3)
- Docs: the soundness argument (spec, PR B) goes into the `commit.rs` module docs.
- Test: `crates/core/tests/owner_commit_test.rs`

**Interfaces:**
- Produces: `fn frozen_cutoff(&self) -> u64` (in-flight's if any, else the index's). Cutoff at freeze: `max(frozen_cutoff, wall_ms.saturating_sub(op_retention_ms))`, unchanged when `wall_ms` is `None` or `op_retention_ms == u64::MAX`.

- [ ] **Step 1: Write the failing tests** (`Owner::new_serving` with `op_retention_ms: 1_000`, `max_future_ms: 100`):
  - `wall_clock_sets_cutoff_in_next_segment`: `WallClock 10_000`, submit, freeze → the header's `expiry_cutoff_ms == 9_000`.
  - `old_id_acked_expired_and_not_logged`: frozen cutoff 9_000, an op with id t = 8_999 → `Ack Expired`, and no segment put contains it.
  - `known_outcome_wins_over_expiry`: an id in `outcomes` → its stored outcome even if t < cutoff (pruning makes this rare; build the index by hand).
  - `far_future_id_not_committed`: wall 10_000, id t = 10_101 → `NotCommitted`.
  - `inflight_cutoff_governs_admission`: an in-flight batch froze with cutoff 9_000 while the index has 0 → an op at t = 8_000 is `Expired`.
  - `slow_client_clock_expires_never_reapplies`: commit op t = 9_500, advance wall to 20_000, commit another op (prunes) → resubmitting the first op gives `Expired`, and the log holds it once.
  - `no_wall_clock_never_expires`: without `WallClock` the cutoff stays 0 and an id at t = 0 commits.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test owner_commit_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` and `--features coverage`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): expire op ids below the recorded cutoff (Outcome::Expired)`.

### Task 10: Engine: id generation, wall clock, `Expired`

**Files:**
- Modify: `crates/engine/src/driver.rs` (`Clock::unix_ms(&self) -> u64`; `SystemClock` uses `SystemTime` once at construction plus the monotonic elapsed time; the driver sends `Input::WallClock` before each `Submit` and `Tick` — for a compactor the input is ignored), `crates/engine/src/api.rs` (`random_op_id(unix_ms)` uses `OpId::new(unix_ms, rand::random())`; `OpBuilder::new` and `with_new_id` take the time from a process-wide `fn now_unix_ms() -> u64`; a public `cambiumdb_engine::new_op_id() -> OpId` (now plus random) for callers who supply their own id; `submit` returns `SubmitError::Invalid` when `id.unix_ms() > now + max_future_ms`; docs for `Outcome::Expired` and the retry rule), `crates/engine/README.md`
- Test: `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `builder_ids_carry_now`: `OpBuilder::new("a").id().unix_ms()` and `new_op_id().unix_ms()` are each within 1,000 of `SystemTime::now()` in ms.
  - `old_supplied_id_is_expired`: owner config `op_retention_ms: 1_000`; submit with `.op_id(OpId::new(now - 10_000, [1; 10]))` after one commit → `Outcome::Expired`.
  - `far_future_supplied_id_invalid`: `.op_id(OpId::new(now + 3_600_000, [1; 10]))` → `Err(SubmitError::Invalid(_))`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-engine --test api_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-engine`. Expected: PASS. The demo walkthrough still runs (`cargo run -p cambiumdb-engine --bin cambiumdb-demo -- walkthrough --backend memory`).
- [ ] **Step 5: Commit** `feat(engine): time-embedded op ids, wall clock input, Outcome::Expired`.

### Task 11: Simulator: wall clock, skew, expiry invariant

**Files:**
- Modify: `crates/sim/src/scheduler.rs` (deliver `Input::WallClock { unix_ms: base + now/1000 + skew_ms(owner) }` before each `Submit`/`Tick`; per-owner skew drawn from `FaultRates::clock_skew_ms` as uniform in ±that), `crates/sim/src/faults.rs` (`clock_skew_ms: u64`, 0 in `none()`), `crates/sim/src/workload.rs` (op ids: `OpId::new(client clock ms, rng bytes)`, where the client clock has its own skew within ±`clock_skew_ms`), `crates/sim/src/real.rs` (standard: `clock_skew_ms` 2_000, `op_retention_ms` 20_000 so ops expire within a run; the oracle allows `Expired` as a valid answer for a resubmit), `crates/sim/src/invariants.rs` (invariant 11), `crates/sim/src/coverage.rs` (`OutcomeKind::Expired` expected in every configuration)
- Modify: `crates/sim/tests/mutation_test.rs` (`ExpiryCutoffNotMonotone` and `ExpiryIgnoredOnAdmit` are caught by the standard sweep)
- Regenerate `crates/sim/corpus/` if needed (say so in the commit)

**Interfaces:**
- Produces: **invariant 11**: an `Expired` ack is emitted only for an op id whose time is below the acking owner's frozen cutoff at that step, and no op id is ever logged `Committed` twice (invariant 7, unchanged).

- [ ] **Step 1: Write the failing tests** `mutation_test.rs::catches_expiry_cutoff_not_monotone`, `catches_expiry_ignored_on_admit`, and `sim_test.rs::expired_reached_in_standard_profile` (seed sweep 0..200 has at least one `Expired` ack).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.** For `ExpiryIgnoredOnAdmit`, the observable violation is invariant 7 or the core log check (the owner closing `Corrupt`, which invariant 2 flags). Confirm which, and assert it in the test.
- [ ] **Step 4: Run** the three 10,000-seed sweeps (Task 5's commands). Expected: exit 0.
- [ ] **Step 5: Commit** `feat(sim): wall clock with skew, op-id expiry and invariant 11`.

### Task 12: Model checker op ids and docs (closes PR B)

**Files:**
- Modify: `crates/check/src/model.rs` (`tag_op_id` builds `OpId::new(0, …)` so the ids are valid; no `WallClock` in the model, so the cutoff stays 0 and the state space is unchanged), `crates/check/README.md` (re-run counts if changed)
- Docs: `ARCHITECTURE.md` (data model: op ids embed time; outcome `Expired`; exactly-once bounded by the recorded cutoff; limitation 3 now names only storage growth), README roadmap (PR A and B done)

- [ ] **Step 1: Run** `cargo test -p cambiumdb-check --profile sweep -- --test-threads=1`. Expected: PASS once ids are built with `OpId::new`.
- [ ] **Step 2: Run** the full PR gate (Global Constraints). Expected: green.
- [ ] **Step 3: Commit** `docs: bounded exactly-once in architecture and roadmap`. **PR B ends here.**

---

# PR C: delete, retention and GC (Tasks 13–23)

### Task 13: `Delete` in the storage vocabulary and conformance 8–10

**Files:**
- Modify: `crates/core/src/storage.rs` (`StorageRequest::Delete { key: Key }`, `StorageResponse::Delete(Result<(), StorageError>)`), `crates/core/src/conformance.rs` (properties 1 and 7 reworded; new 8, 9, 10), the owner's `mismatched()` paths compile (the owner never sends a Delete)
- Test: `crates/core/tests/conformance_test.rs`, `crates/core/tests/prop_conformance_test.rs` (the reference checker learns `Delete`)

- [ ] **Step 1: Write the failing tests:**
  - `delete_missing_ok_required` (property 8): a trace with `Delete` of a missing key answered `Err(Permanent)` → `Violation { property: 8 }`.
  - `get_after_delete_sees_none` (property 9): Put Created, Delete Ok, a later Get returns bytes → property 9.
  - `recreate_after_delete_allowed`: Put Created, Delete Ok, Put Created on the same key → Ok (property 1 holds across a delete).
  - `visibility_until_delete` (property 7): Get bytes, Delete Ok, Get None → Ok.
  - `delete_touches_other_key` (property 10): after deleting `a`, a Get of `b` returns None while `b` was Created before and never deleted → property 10.
  - prop: the checker agrees with the reference checker on random traces that include deletes.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test conformance_test --test prop_conformance_test`. Expected: FAIL.
- [ ] **Step 3: Implement** in `check_events`: keep, per key, the intervals between deletes. Properties 1, 2, 5 and 7 are evaluated within an interval; an `Ambiguous` delete may or may not split one.
- [ ] **Step 4: Run** them. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): Delete in the storage contract; conformance properties 8-10`.

### Task 14: Backends implement `Delete`

**Files:**
- Modify: `crates/storage/src/memory.rs`, `crates/storage/src/localfs.rs` (`remove_file`; `NotFound` → `Ok`; fsync the parent directory), `crates/storage/src/s3.rs` (`object_store::ObjectStore::delete`; a timeout or interrupted request → `Ambiguous`; `NotFound` → `Ok`), `crates/storage/src/conformance.rs` (the suite exercises 8–10)
- Test: `crates/storage/tests/backends_test.rs`, `crates/storage/tests/s3_test.rs` (SeaweedFS via testcontainers)

- [ ] **Step 1: Write the failing tests** in the shared suite: `delete_then_get_none`, `delete_missing_ok`, `recreate_after_delete_created`, `delete_leaves_neighbours`, each run per backend and checked with `conformance::check`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-storage`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-storage` (Docker needed for SeaweedFS). Expected: PASS. Note in the PR that the opt-in AWS test (`CAMBIUMDB_AWS_TEST_BUCKETS`) also runs the new cases, but is not run here.
- [ ] **Step 5: Commit** `feat(storage): Delete on memory, local fs and S3`.

### Task 15: The simulator's storage model deletes, with faults and history

**Files:**
- Modify: `crates/sim/src/storage_model.rs` (`Delete` applied; `history: BTreeMap<Key, Vec<Bytes>>` records every landed object in order; `deleted: BTreeSet<Key>` of keys ever deleted; `pub fn history(&self) -> &BTreeMap<Key, Vec<Bytes>>`), `crates/sim/src/faults.rs` (a `Delete` can be `Transient`, or `Ambiguous` landed or not, at the same rates as gets and puts)
- Modify: `crates/sim/src/invariants.rs`: `log_objects`/`read_log` read the **first** version of each `log/` key from `history` (the true history), not current storage. Invariant 10 passes deletes to the core checker.
- Test: `crates/sim/tests/harness_test.rs`

- [ ] **Step 1: Write the failing tests:** `model_delete_then_get_none`, `history_keeps_first_version_after_recreate`, `ambiguous_delete_landed_and_not` (with fixed RNG seeds, both variants happen).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim --test harness_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim` and `run --seeds 0..1000`. Expected: PASS, with no behaviour change (nothing deletes yet).
- [ ] **Step 5: Commit** `feat(sim): storage model deletes, keeps history`.

### Task 16: Slot-keyed blobs

**Files:**
- Modify: `crates/core/src/keys.rs` (`pub fn blob(ns: &Namespace, slot: SegNo, hash: &[u8; 32]) -> Key` = `ns/<n>/blob/<20-digit slot>/<hex>`; `pub fn parse_blob(key: &Key) -> Option<(SegNo, [u8; 32])>`), `crates/core/src/types.rs` (`Location::Blob { segment: SegNo, hash: [u8; 32] }`), `crates/core/src/index.rs` (`entry_for` fills `segment`; `fetch_for` builds the slot-keyed key), `crates/core/src/owner/commit.rs` (blob puts use the in-flight slot; `Purpose::PutBlob` stays keyed by hash), `crates/engine/src/api.rs` (blob fetch), `crates/sim/src/invariants.rs` (`blob_prefix` and the expected entries)
- Test: `crates/core/tests/index_test.rs`, `crates/core/tests/owner_commit_test.rs`, `crates/core/tests/prop_encoding_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `blob_key_round_trips` (prop): `parse_blob(&keys::blob(ns, s, h)) == Some((s, h))`.
  - `owner_puts_blob_under_inflight_slot`: a large op in a batch frozen at slot 7 → the blob put key starts `ns/<n>/blob/00000000000000000007/`.
  - `same_content_two_batches_two_blobs`: the same bytes in batches at slots 7 and 8 → two distinct blob keys.
  - `fetch_for_blob_uses_segment`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test --workspace --exclude cambiumdb-server --exclude cambiumdb-check` and `run --seeds 0..1000`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core)!: blobs keyed by the slot they were written for`.

### Task 17: Checkpoint keys carry `last_seq`; the index records epoch starts

**Files:**
- Modify: `crates/core/src/keys.rs` (`pub fn ckpt(ns, s: SegNo, last_seq: Seq) -> Key` = `ns/<n>/ckpt/<20-digit seg>-<20-digit seq>`; `pub fn parse_ckpt(key: &Key) -> Option<(SegNo, Seq)>`; `parse_number` no longer used for checkpoints), `crates/core/src/index.rs` (`epoch_starts: Vec<SegNo>`: `apply_segment` pushes `h.segment` when `h.epoch > epoch_seen_max` or the segment is 1; `pub fn epoch_starts(&self) -> &[SegNo]`), `crates/core/src/types.rs` (`Checkpoint::epoch_starts: Vec<SegNo>`), `crates/core/src/owner/recovery.rs` and `crates/core/src/compactor/*` (list and parse with `parse_ckpt`; the bad-checkpoint test also rejects a body whose `last_seq` disagrees with the key), `crates/engine/src/api.rs` (`checkpoint_at` picks from parsed `(seg, seq)` pairs without reading segment headers), `crates/sim/src/invariants.rs`, `crates/check/src/model.rs`
- Test: `crates/core/tests/index_test.rs`, `crates/core/tests/owner_recovery_test.rs`, `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - prop `ckpt_key_round_trips`.
  - `epoch_starts_records_fences`: log with epochs 1, 1, 2, 2, 3 at slots 1..=5 → `epoch_starts() == [1, 3, 5]`, and the list survives `to_checkpoint`/`from_checkpoint`.
  - `checkpoint_with_wrong_seq_in_key_is_bad`: recovery skips it with `CheckpointSkipped`.
  - `state_at_reads_no_segment_headers`: a counting storage wrapper in `api_test` → a `state_at(seq)` that lands exactly on a checkpoint issues no Get of `log/<ckpt seg>`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the workspace tests and `run --seeds 0..1000 --faults checkpoint-damage`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core)!: checkpoint keys carry last_seq; index records epoch starts`.

### Task 18: Pure GC planning (`retention.rs`)

**Files:**
- Create: `crates/core/src/retention.rs`
- Modify: `crates/core/src/lib.rs`, `crates/core/src/mutation.rs` (`GcDeletesFences`: the plan omits the fence filter; `GcIgnoresPins`: the plan omits the pin filter)
- Test: `crates/core/tests/retention_test.rs`, `crates/core/tests/prop_retention_test.rs`

**Interfaces:**
- Produces:
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  pub struct RetentionPolicy { pub keep_checkpoints: u32 }      // >= 1; 0 is treated as 1
  /// The retained checkpoints, newest first, from decoded candidates; `None` until more than
  /// `keep` good checkpoints exist (nothing to trim).
  pub fn choose_floor(policy: RetentionPolicy, good_newest_first: &[(SegNo, Seq)]) -> Option<(SegNo, Seq)>;
  pub struct GcPlan { pub delete_log: Vec<Key>, pub delete_blobs: Vec<Key>, pub delete_ckpts: Vec<Key>,
                      pub pinned_segments: u64, pub pinned_bytes: u64 }
  /// Everything deletable below `floor` given the floor checkpoint and the listings. Checkpoints
  /// last in execution order. Never includes: a segment > floor, an epoch start, a pinned
  /// segment or blob, the floor checkpoint or anything newer, any `epoch/` key.
  pub fn plan_gc(ns: &Namespace, floor: &Checkpoint, listed_log: &[Key], listed_blobs: &[Key],
                 listed_ckpts: &[Key]) -> GcPlan;
  ```
  `pinned_bytes` sums the inline ranges and blob sizes the floor references at or below the floor.

- [ ] **Step 1: Write the failing tests:**
  - `choose_floor_keeps_n`: keep 2 with good `[(9,..),(6,..),(3,..)]` → `Some((6,..))`; with 2 good → `None`.
  - `plan_keeps_fences_and_pins`: floor at 6 with an inline entry in segment 2, `epoch_starts [1, 4]`, listed log 1..=8 → `delete_log` is exactly slots {3, 5, 6}.
  - `plan_sweeps_strays`: a listed `log/3` that is not in history (any bytes) and is unpinned → deleted.
  - `plan_blobs_by_slot_and_reference`: blobs at slots 2 (referenced), 3 (unreferenced) and 7 (above the floor) → only slot 3 is deleted.
  - `plan_ckpts_older_than_floor_only`: listed ckpts 3, 6, 9 with floor 6 → only 3.
  - prop `plan_never_deletes_needed`: for random logs, floors and listings, no deleted key is ≥ floor, an epoch start, pinned, or an `epoch/` key.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test retention_test --test prop_retention_test`. Expected: FAIL.
- [ ] **Step 3: Implement** (pure, `BTreeSet`s only).
- [ ] **Step 4: Run** them. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): pure retention floor and GC planning`.

### Task 19: Owner recovery: the fence witness (T27) and bounded restarts

**Files:**
- Modify: `crates/core/src/owner/state.rs` (new `Phase::CheckFence(FenceState)`, name `"check_fence"`; `Purpose::ListWitness`), `crates/core/src/owner/recovery.rs` (after the fence lands with `Created`, or the slot rule finds ours: List `ckpt/`; if any `parse_ckpt` segment ≥ fence slot → if `restarts < max_recovery_restarts`, then `restarts += 1`, re-enter `LoadCheckpoint` with a fresh List (T27); else close `Corrupt("history trimmed below every readable checkpoint")` (T24); otherwise apply the fence and serve (T7)), `crates/core/src/types.rs` (`OwnerConfig::max_recovery_restarts: u32`), `crates/core/src/coverage.rs` (T27 row: "CheckFence → LoadCheckpoint | a listed checkpoint is at or above our fence slot: the view was stale; restart recovery"; T7's trigger text now says "and the witness List shows no checkpoint at or above it"), `crates/core/src/mutation.rs` (`SkipFenceWitness`: go straight to serving)
- Test: `crates/core/tests/owner_recovery_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `fence_created_lists_ckpt_before_serving`: after the fence's `Created` the next output is `List ns/<n>/ckpt/`, and a submit is not batched until the List is answered.
  - `stale_probe_hole_restarts`: the store holds ckpt `(6, …)`, log 1 and 4 only (the others deleted); recovery loads nothing (`remaining` exhausted by "listed but missing"), probes, the fence at 2 is `Created`, and the witness shows 6 ≥ 2 → T27, re-listing `ckpt/`. Then put a good ckpt 6 and log 7 into the store → it ends serving with fence at 8.
  - `all_retained_bad_after_trim_closes`: every retry sees the same hole → after 3 restarts, `Closed { Corrupt("history trimmed below every readable checkpoint") }`.
  - `witness_transient_retries`: a `Transient` on the witness List → retried after backoff, still in `"check_fence"`.
  - `absorbed_then_created_also_checked`: the fence absorbs a lower-epoch segment at 2 and lands at 3 → witness List issued.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test owner_recovery_test`. Expected: FAIL.
- [ ] **Step 3: Implement.** The restart counter lives on `Owner`, not on the phase, so `enter` does not reset it.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` and `--features coverage` (the coverage test asserts T27 is reachable via `stale_probe_hole_restarts`'s setup). Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): fence witness after recovery (T27); bounded restarts`.

### Task 20: Engine readers return `Trimmed`

**Files:**
- Modify: `crates/engine/src/api.rs` (`ReadError::Trimmed { oldest: Seq }`; `checkpoint_at` returns `Trimmed` when `seq` is below the oldest listed `last_seq`; on a missing object or failed check during `state_at` or `Snapshot::read`, re-list `ckpt/` and return `Trimmed` when the oldest listed `last_seq` > the target or snapshot seq; otherwise return the original error)
- Test: `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests** (memory backend; trim by hand with `Delete` requests through the storage handle):
  - `state_at_below_floor_trimmed`: ckpts at seq 4 and 8, delete ckpt 4 and log 1..=4 → `state_at(Seq(2))` is `Err(Trimmed { oldest: Seq(8) })`.
  - `snapshot_overtaken_by_floor_is_trimmed`: take a snapshot at seq 5, then delete everything below a new ckpt at seq 10 (including the segment holding the snapshot's inline value) → `snapshot.read(path)` is `Err(Trimmed { .. })`.
  - `live_read_unaffected_by_trim`: a pinned value is still readable through `ns.read` after the trim.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-engine --test api_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it. Expected: PASS.
- [ ] **Step 5: Commit** `feat(engine): ReadError::Trimmed for reads below the retention floor`.

### Task 21: The compactor runs GC

**Files:**
- Modify: `crates/core/src/compactor/*` (`CompactorConfig::retention: Option<RetentionPolicy>`; after each checkpoint is confirmed, when `retention` is set: phase `"gc"` → List `ckpt/` → Get and classify candidates newest-first until `keep + 1` good ones → `choose_floor` → Get and decode the floor → List `log/` and `blob/` → `plan_gc` → issue `Delete`s (window `probe_window`; `Transient`/`Ambiguous` retry with backoff; `Ok` done) for log, then blobs, then checkpoints → `Notice::GcPass { floor: SegNo, deleted: u64, pinned_segments: u64, pinned_bytes: u64 }` → back to Follow; any storage error other than on a Delete ends the pass, which is retried at the next checkpoint), `crates/core/src/owner/mod.rs` (the `Notice::GcPass` variant), `crates/core/src/coverage.rs` (C10 Checkpoint → Gc "retention set; plan a pass"; C11 Gc → Follow "pass complete"; C12 Gc → Follow "nothing to trim, or the pass aborted")
- Test: `crates/core/tests/compactor_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `gc_trims_below_floor_keeps_fences_and_pins`: keep 1, `checkpoint_every_segments` 2, a log with epochs starting at 1 and 4 and a value written at 2 never overwritten → after the compactor reaches ckpt 8: `log/1`, `log/2`, `log/4` and ckpt 8 present; `log/3`, `log/5`, `log/6` and ckpts 2, 4, 6 absent; one `Notice::GcPass` with `pinned_segments == 1`.
  - `gc_sweeps_stray_below_floor`: a stray `log/5` re-created after the pass → deleted at the next pass.
  - `gc_ignores_bad_checkpoints_for_floor`: the newest ckpt is corrupt → the floor is chosen among good ones, and the corrupt one is never the floor.
  - `two_compactors_race`: two compactors (keep 1 and keep 2) interleaved on one store → the newest checkpoint ever written is present, and every live entry of `replay(history)` resolves to a present object.
  - `no_retention_no_deletes`: `retention: None` → no `Delete` ever emitted.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test compactor_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` and `--features coverage`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): compactor garbage collection below the retention floor`.

### Task 22: Simulator: the `trim` profile and invariants 12–15

**Files:**
- Modify: `crates/sim/src/real.rs` (`FaultProfile::Trim`, parsed from `"trim"`; `trim_faults()` = standard plus delete faults; the compactor config has `retention: Some(RetentionPolicy { keep_checkpoints: 1 })` and `checkpoint_every_segments: 2`; a second compactor with `keep_checkpoints: 2` starts at a random time), `crates/sim/src/invariants.rs` (invariants 12–15 per the spec, checked every step), `crates/sim/src/coverage.rs` (under `Trim` expect T27 and C10–C12; T26 stays unreachable there), `crates/sim/src/main.rs` (`--faults trim`), `crates/sim/src/genome.rs` (a genome can pick `Trim`)
- Modify: `crates/sim/tests/mutation_test.rs` (`GcDeletesFences` → invariant 12 or 13; `GcIgnoresPins` → invariant 14; `SkipFenceWitness` → invariant 12, each under `Trim` within 2,000 seeds), `crates/sim/tests/mutants_sweep_test.rs` (the 500-seed sweep includes `Trim`), `.github/workflows/ci.yml` (a fourth gated sweep: `--faults trim`, 10,000 seeds, `sweep` profile)
- Regenerate `crates/sim/corpus/` with a short `search` run that includes `Trim` genomes, and commit the new entries.

- [ ] **Step 1: Write the failing tests:** the three mutation tests, plus `sim_test.rs::trim_profile_deletes_and_restarts` (seeds 0..500 under `Trim` reach at least one delete and at least one T27).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.** Invariant 14 resolves entries through `fetch_for` against current storage and checks the inline CRC32C or blob SHA-256.
- [ ] **Step 4: Run** the four 10,000-seed sweeps (standard, `--zombie`, `--faults checkpoint-damage`, `--faults trim`). Expected: exit 0, with no unexpected zero. If T27 is too rare to gate at 10,000 seeds (fewer than about 7 per sweep), raise the pause rate in `Trim` rather than marking it unreachable.
- [ ] **Step 5: Commit** `feat(sim): trim profile, delete faults and invariants 12-15`.

### Task 23: Stateright trim model, mutants, docs (closes PR C)

**Files:**
- Modify: `crates/check/src/model.rs` (`Bounds::trim: bool` and `Bounds::trim_ci()`: 2 owners, 4 slots, 2 ops + 1 resubmit, 1 crash, 0 faults, 2 checkpoints, keep 1; actions `WriteCheckpoint` (Task 6), `PlanGc` (calls `retention::choose_floor` and `plan_gc` on the model's storage and records the plan's keys in `State::pending_deletes`), and `Delete(Key)` (applies one pending delete at any later step, in any order); the model keeps `history: BTreeMap<Key, Vec<Bytes>>` and `ever_deleted: BTreeSet<Key>`), `crates/check/src/properties.rs`, `crates/check/tests/check_test.rs` (`trim_model_holds`, `trim_catches_skip_fence_witness`, `trim_catches_gc_deletes_fences`), `crates/check/README.md`
- Modify: `.cargo/mutants.toml` (only add exclusions that have a written reason)
- Docs: `ARCHITECTURE.md` (storage contract: four requests, with delete limited to the compactor; layout: slot-keyed blobs, ckpt keys with seq; "Compactor and retention" section; limitation 3 replaced by the remaining limits: pinned segments, kept fences, epoch objects; Testing: the trim sweep and model), `README.md` (roadmap: #9 done; failover next), `crates/check/README.md`

**Interfaces:**
- Produces properties (`Property::always`):
  - `committed acks are in history once, at their seq`: as before, but over the first version per key from `history`.
  - `a Created put at a previously occupied log key is an empty fence, and its owner acks no Committed until it restarts recovery`.
  - `kept fences are never deleted`: no key in `ever_deleted` is the first slot of an epoch in history.
  - The existing five, re-read from `history`.
- Produces reachability checks (`Property::sometimes`): `a delete happened`; `a lower-epoch owner's segment put was answered AlreadyExists at a kept fence after a delete below it`; `an owner reached T27`.

- [ ] **Step 1: Write the failing tests** `trim_model_holds` (`assert_properties` under `Bounds::trim_ci()`) and the two `trim_catches_*` tests (each requires a counterexample under its mutation).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-check --profile sweep -- --test-threads=1`. Expected: FAIL.
- [ ] **Step 3: Implement.** If `trim_model_holds` exceeds 5 minutes on 4 threads, lower `slots` to 3 before lowering anything else, and record the reason in the README.
- [ ] **Step 4: Run** it. Expected: PASS. Record unique and total states, depth, wall time and peak memory in the README table.
- [ ] **Step 5: Mutants.** Run `cargo mutants -p cambiumdb-core --file crates/core/src/retention.rs --file 'crates/core/src/compactor/*' --file crates/core/src/owner/recovery.rs -j 2 -- --jobs 2`. Every survivor gets a test or an exclusion with a reason in `.cargo/mutants.toml`.
- [ ] **Step 6: Run** the full PR gate (Global Constraints). Expected: green.
- [ ] **Step 7: Commit** `test(check): trim model; docs for compaction and retention`. **PR C ends here.**
