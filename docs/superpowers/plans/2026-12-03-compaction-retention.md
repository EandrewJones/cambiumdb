# Compaction and Retention Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Bound every storage cost driver of the log engine (op-outcome set, checkpoints, compactor polling, log and blobs) behind documented knobs, without letting safety depend on time.

**Architecture:**
- **PR 1** adds time-embedded op ids with a log-recorded expiry cutoff, a ratio checkpoint trigger, storage `Delete` with checkpoint thinning, adaptive group commit, presets, a pure `cost_estimate`, and a simulator request budget.
- **PR 2** moves checkpointing to a sans-IO `Compactor`. It is driven by owner commit notices, built transiently under a worker pool with an LRU memory budget, verified on write, and it writes a summary per checkpoint.
- **PR 3** adds log and blob GC below a summary-witnessed floor, with kept fences, a fence witness in recovery (T27), slot-keyed blobs and a periodic stray sweep.

**Tech Stack:** Rust 2021; bytes, postcard, crc32c, sha2 (core); tokio, object_store (storage/engine); proptest; Stateright (check); cargo-mutants.

**Spec:** `docs/superpowers/specs/2026-12-03-compaction-retention-design.md` (revision 2; revision 3's trim markers, §3.6, are Tasks 30–34). Cost model: `docs/design/2026-12-03-cost-model.md`.

## Global Constraints

- **Three PRs, in order:** **PR 1** (Tasks 1–12), **PR 2** (Tasks 13–21), **PR 3** (Tasks 22–29). Each ends green on its own: `cargo test --workspace --exclude cambiumdb-server`; clippy `-D warnings` (default and all features); every CI sweep; the model check; the wasm32 build of core and the sim library; and (from Task 12) the request budget test.
- `cambiumdb-core` has no tokio, `std::time`, `rand` or I/O, and builds for `wasm32-unknown-unknown`. So does the `cambiumdb-sim` library. `cost_estimate` lives in core.
- Safety never depends on wall-clock time or lease timing. Time enters only as `Input::WallClock` and the `now` instant, and its safety-relevant effect (the cutoff) is recorded in the log.
- Up to PR 1 the owner's checkpointer may delete **checkpoints only**. From PR 2 only the compactor issues `Delete`.
- Never delete: `epoch/` objects, the newest checkpoint, and (PR 3) epoch-start segments, segments or blobs pinned by the floor's summary, or a checkpoint that is the floor or newer.
- **Balanced defaults** (spec §4):
  - `window_us` 50,000; `window_max_us` 1,000,000; `max_put_rate` None; `target_ops_per_segment` None;
  - `op_retention_ms` 3,600,000; `max_outcomes` 1,000,000; `max_future_ms` 300,000; `max_recovery_restarts` 3;
  - `checkpoint_ratio` 0.5; `checkpoint_max_segments` 10,000; `checkpoint_min_segments` 100; `keep_checkpoints` 2;
  - `compactor_workers` 1; `compactor_memory_bytes` 0; `fallback_poll_us` 300,000,000; `gc_sweep_every` 100; `log_retention` None;
  - `idle_close_after` None; `probe_window` 32; `probe_bytes` 64 MiB; `cache_bytes` 256 MiB.
- The simulator and the model checker pin `window_us: 10_000` (sim) and `window_us: 0` (check) explicitly, so default changes do not move seeds or state counts.
- Encoding `VERSION = 3` from Task 1. No migration or compatibility code.
- The repo is public: no account IDs, ARNs, bucket names, credentials or absolute local paths anywhere.
- CPU: at most 4 cores (`--jobs 4`, `--test-threads=4`, mutants `-j 2 -- --jobs 2`). Sweeps use `--profile sweep`.
- Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A recovering owner whose loaded checkpoint and tail were deleted mid-recovery.** Expected: it never serves from that view; T27 restart, then it serves correctly. Pinned in Task 25 (`stale_probe_hole_restarts`) and sim invariant 12.
2. **A compactor crash between the checkpoint put and the summary put, with GC running in another compactor.** Expected: that checkpoint is never chosen as a floor, and nothing it would pin is deleted. Pinned in Task 24 (`unsummarised_checkpoint_not_eligible`) and the trim model's reachability check.
3. **Client clocks hours off.** Expected: fast means `SubmitError::Invalid` or `NotCommitted`; slow means spurious `Expired`; never a double apply. Pinned in Task 2 (`slow_client_clock_expires_never_reapplies`, `far_future_id_not_committed`).
4. **One huge namespace and many small ones sharing one compactor worker.** Expected: small namespaces still checkpoint (round-robin), and peak memory stays near one transient build. Pinned in Task 20 (`round_robin_does_not_starve`, `lru_evicts_to_budget`).
5. **A small, rarely written namespace under the ratio trigger.** Expected: no more than one checkpoint per `checkpoint_min_segments` segments, so checkpoint PUTs stay ≤ 1% of segment PUTs. Pinned in Task 7 (`small_namespace_respects_min_segments`) and the request budget (Task 12).

---

# PR 1: cost controls (Tasks 1–12)

### Task 1: Time-embedded `OpId`, the cutoff field, and pruning in `Index`

**Files:**
- Modify: `crates/core/src/types.rs` (`OpId` methods; `SegmentHeader::expiry_cutoff_ms: u64`; `Checkpoint::expiry_cutoff_ms: u64`), `crates/core/src/encoding.rs` (`VERSION = 3`), `crates/core/src/index.rs`
- Test: `crates/core/tests/prop_encoding_test.rs`, `crates/core/tests/index_test.rs`, `crates/core/tests/prop_model_test.rs`, `crates/core/tests/support/arb.rs`

**Interfaces:**
- Produces:
  ```rust
  impl OpId {
      pub fn new(unix_ms: u64, random: [u8; 10]) -> OpId;   // debug_assert!(unix_ms < 1 << 48)
      pub fn unix_ms(&self) -> u64;
      pub fn min_at(unix_ms: u64) -> OpId;                  // new(unix_ms, [0; 10])
  }
  impl Index { pub fn expiry_cutoff_ms(&self) -> u64; }
  ```
- `apply_segment` behaviour:
  1. Reject any entry whose `op_id.unix_ms()` is below the cutoff before this segment, with `CorruptError` reason `"expired op_id in log"`; the index stays unchanged.
  2. Apply the segment.
  3. Set `cutoff = max(cutoff, header.expiry_cutoff_ms)`.
  4. `split_off` the outcomes at `OpId::min_at(cutoff)`, keeping the upper part.

- [ ] **Step 1: Write the failing tests:**
  - props: `op_id_time_round_trips`, `op_id_order_is_time_order`, `segment_and_checkpoint_round_trip_with_cutoff`, `replay_with_cutoffs_agrees_with_model` (the naive model learns the cutoff rule);
  - `index_test`:
    - `cutoff_never_decreases` (headers 10 then 5 → 10);
    - `prunes_outcomes_below_cutoff` (ids at t = 1, 5, 9 and cutoff 6 → only 9);
    - `rejects_expired_id_in_log` (cutoff 6, then an entry at t = 3 → Err);
    - `same_segment_old_id_allowed` (the raising segment contains t = 3 → Ok, then pruned).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core`. Expected: FAIL.
- [ ] **Step 3: Implement.** `to_checkpoint`/`from_checkpoint` carry the cutoff. Existing tests that build `OpId([..; 16])` by hand use `OpId::new(0, ..)` so their time is 0.
- [ ] **Step 4: Run** it. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core)!: time-embedded op ids and a monotone expiry cutoff in the log (format v3)`.

### Task 2: Owner admission against the cutoff, `max_outcomes`, `Expired`

**Files:**
- Modify:
  - `crates/core/src/owner/mod.rs`: `Input::WallClock { unix_ms: u64 }`; `wall_ms: Option<u64>` holding the max seen.
  - `crates/core/src/owner/commit.rs`: `admit` order per spec §1.1; `freeze` computes the cutoff; `InFlight::expiry_cutoff_ms`; the soundness argument in the module docs.
  - `crates/core/src/owner/recovery.rs`: the fence header carries the computed cutoff.
  - `crates/core/src/types.rs`: `Outcome::Expired`; `OwnerConfig::{op_retention_ms, max_outcomes, max_future_ms}`.
  - `crates/core/src/coverage.rs`: `OutcomeKind::Expired`.
  - `crates/core/src/mutation.rs`: `ExpiryCutoffNotMonotone` (freeze drops the `max` with the frozen cutoff); `ExpiryIgnoredOnAdmit` (skip admission step 3).
- Test: `crates/core/tests/owner_commit_test.rs`

**Interfaces:**
- Produces `fn frozen_cutoff(&self) -> u64`, and at freeze:
  ```
  max(frozen_cutoff,
      wall_ms − op_retention_ms   (if wall known and op_retention_ms != u64::MAX),
      count_cutoff)
  ```
  where `count_cutoff = index.outcomes().keys().nth(len − max_outcomes).unix_ms()` when `len > max_outcomes`, else 0.

- [ ] **Step 1: Write the failing tests** (`new_serving` with `op_retention_ms: 1_000`, `max_future_ms: 100`, `max_outcomes: 3`):
  - `wall_clock_sets_cutoff_in_next_segment`: `WallClock 10_000` → the header cutoff is 9_000.
  - `old_id_acked_expired_and_not_logged`: an id at t = 8_999 gives `Expired`, and no put contains it.
  - `known_outcome_wins_over_expiry`.
  - `far_future_id_not_committed`: an id at t = 10_101 gives `NotCommitted`.
  - `inflight_cutoff_governs_admission`.
  - `slow_client_clock_expires_never_reapplies`.
  - `no_wall_clock_never_expires`.
  - `max_outcomes_caps_set`: 5 commits with ids at t = 1..5 and no wall clock → after the next segment, `outcomes().len() <= 3`, and resubmitting the t = 1 id gives `Expired`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test owner_commit_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` and `--features coverage`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): expire op ids below a recorded cutoff; max_outcomes; Outcome::Expired`.

### Task 3: Engine ids, wall clock, `Expired`

**Files:**
- Modify:
  - `crates/engine/src/driver.rs`: `Clock::unix_ms(&self) -> u64`. `SystemClock` reads `SystemTime` once at construction and adds the monotonic elapsed time. The driver sends `Input::WallClock` before each `Submit` and `Tick`.
  - `crates/engine/src/api.rs`: `fn now_unix_ms() -> u64`; `OpBuilder::new`/`with_new_id` use `OpId::new(now_unix_ms(), rand::random())`; `pub fn new_op_id() -> OpId`; `submit` returns `SubmitError::Invalid` when `id.unix_ms() > now + max_future_ms`; docs for `Expired` and the retry rule.
  - `crates/engine/README.md`
- Test: `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `builder_ids_carry_now`: both `OpBuilder::new("a").id().unix_ms()` and `new_op_id().unix_ms()` are within 1,000 of `SystemTime::now()` in ms.
  - `old_supplied_id_is_expired`: `op_retention_ms: 1_000`; after one commit, `.op_id(OpId::new(now − 10_000, [1; 10]))` gives `Outcome::Expired`.
  - `far_future_supplied_id_invalid`: `now + 3_600_000` gives `Err(SubmitError::Invalid(_))`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-engine --test api_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-engine`, plus the demo walkthrough on the memory backend. Expected: PASS.
- [ ] **Step 5: Commit** `feat(engine): time-embedded op ids, wall clock input, Outcome::Expired`.

### Task 4: Simulator and model checker: wall clock, skew, invariant 11

**Files:**
- Modify:
  - `crates/sim/src/scheduler.rs`: `Input::WallClock { unix_ms: base + now/1000 + skew(owner) }` before each `Submit` and `Tick`.
  - `crates/sim/src/faults.rs`: `clock_skew_ms: u64`, 0 in `none()`.
  - `crates/sim/src/workload.rs`: ids are `OpId::new(client clock ms, rng bytes)`, where each client has its own skew.
  - `crates/sim/src/real.rs`: standard `clock_skew_ms` 2_000; `op_retention_ms` 20_000; `max_outcomes` 200; `window_us: 10_000` pinned. The oracle accepts `Expired` for a resubmit.
  - `crates/sim/src/invariants.rs`: invariant 11.
  - `crates/sim/src/coverage.rs`: `Expired` is expected in every configuration.
  - `crates/check/src/model.rs`: `tag_op_id` uses `OpId::new(0, ..)`; `owner_config()` pins `window_us: 0`.
  - `crates/check/README.md`
- Modify: `crates/sim/tests/mutation_test.rs`: `catches_expiry_cutoff_not_monotone`, `catches_expiry_ignored_on_admit`.
- Regenerate `crates/sim/corpus/` if an entry stops reproducing its pair (say so in the commit).

**Interfaces:**
- Produces **invariant 11:** an `Expired` ack is emitted only when the op id's time is below the acking owner's frozen cutoff at that step.

- [ ] **Step 1: Write the failing tests:** the two mutation tests, plus `sim_test.rs::expired_reached_in_standard_profile` (seeds 0..200 contain at least one `Expired`).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.** Confirm which invariant catches `ExpiryIgnoredOnAdmit` (7, or 2 via the core log check), and assert exactly that.
- [ ] **Step 4: Run** the three 10,000-seed sweeps (`run --seeds 0..10000`, with `--zombie`, and with `--faults checkpoint-damage`) and `cargo test -p cambiumdb-check --profile sweep -- --test-threads=1`. Expected: exit 0 and PASS. Record the model's state counts in its README.
- [ ] **Step 5: Commit** `feat(sim): wall clock with skew, op-id expiry and invariant 11`.

### Task 5: `Delete` in the storage vocabulary; conformance 8–10

**Files:**
- Modify: `crates/core/src/storage.rs` (`StorageRequest::Delete { key: Key }`, `StorageResponse::Delete(Result<(), StorageError>)`), `crates/core/src/conformance.rs` (properties 1 and 7 reworded; 8, 9, 10 new)
- Test: `crates/core/tests/conformance_test.rs`, `crates/core/tests/prop_conformance_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `delete_missing_ok_required` (property 8);
  - `get_after_delete_sees_none` (9);
  - `recreate_after_delete_allowed` (1 holds across a delete);
  - `visibility_until_delete` (7);
  - `delete_touches_other_key` (10);
  - prop: the checker agrees with the reference checker on random traces with deletes.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.** Keep per-key intervals between deletes. Properties 1, 2, 5 and 7 are evaluated within an interval, and an `Ambiguous` delete may or may not split it.
- [ ] **Step 4: Run** them. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): Delete in the storage contract; conformance properties 8-10`.

### Task 6: Backends and the simulator's storage model delete

**Files:**
- Modify: `crates/storage/src/memory.rs`, `crates/storage/src/localfs.rs` (`remove_file`; `NotFound` → `Ok`; fsync the parent), `crates/storage/src/s3.rs` (`delete`; a timeout → `Ambiguous`; `NotFound` → `Ok`), `crates/storage/src/conformance.rs`
- Modify: `crates/sim/src/storage_model.rs`:
  - applies `Delete`;
  - `history: BTreeMap<Key, Vec<Bytes>>` keeps every landed object in order;
  - `ever_deleted: BTreeSet<Key>`;
  - `pub fn history(&self)`;
  - `counts: BTreeMap<(RequestKind, String /* prefix kind: epoch|log|ckpt|blob|sum|other */), u64>` with `pub fn request_counts(&self)`.
- Modify: `crates/sim/src/faults.rs` (`Delete` gets `Transient`, or `Ambiguous` landed or not, at the existing rates), `crates/sim/src/invariants.rs` (`log_objects`/`read_log` read the **first** version per key from `history`)
- Test: `crates/storage/tests/backends_test.rs`, `crates/storage/tests/s3_test.rs`, `crates/sim/tests/harness_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - per backend: `delete_then_get_none`, `delete_missing_ok`, `recreate_after_delete_created`, `delete_leaves_neighbours`, each checked with `conformance::check`;
  - sim: `model_delete_then_get_none`, `history_keeps_first_version_after_recreate`, `ambiguous_delete_landed_and_not`, `counts_by_kind_and_prefix`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-storage -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** them (Docker for SeaweedFS), and `run --seeds 0..1000`. Expected: PASS with no behaviour change, since nothing deletes yet.
- [ ] **Step 5: Commit** `feat(storage): Delete on every backend and the sim model; request counts`.

### Task 7: The ratio checkpoint trigger

**Files:**
- Create: `crates/core/src/checkpoint_policy.rs`
- Modify:
  - `crates/core/src/lib.rs`
  - `crates/core/src/types.rs`: `OwnerConfig` loses `checkpoint_every_segments`/`checkpoint_every_bytes` and gains `checkpoint: CheckpointPolicy`.
  - `crates/core/src/owner/checkpoint.rs`: uses `checkpoint_due`; tracks C as the encoded size of the last checkpoint written, or loaded in recovery.
  - `crates/core/src/owner/recovery.rs`: seeds C from the loaded checkpoint's byte length.
  - Every `checkpoint_every_*` user: `crates/sim/src/real.rs:25,82`, `crates/check/src/model.rs:183`, `crates/core/tests/types_test.rs:40`, `crates/core/tests/owner_checkpoint_test.rs`, `crates/core/tests/owner_recovery_test.rs:960`, `crates/engine/tests/api_test.rs:296,560,779`, `crates/engine/src/demo.rs:426,482`.
- Test: `crates/core/tests/checkpoint_policy_test.rs`, `crates/core/tests/owner_checkpoint_test.rs`

**Interfaces:**
- Produces:
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Hash)]  // ratio stored as per-mille u32 so Hash/Eq derive
  pub struct CheckpointPolicy { pub ratio_permille: u32, pub max_segments: u64, pub min_segments: u64,
                                pub keep_checkpoints: u32 }
  impl Default for CheckpointPolicy  // 500, 10_000, 100, 2
  #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
  pub struct TriggerState { pub tail_segments: u64, pub tail_bytes: u64, pub last_checkpoint_bytes: u64 }
  pub fn checkpoint_due(t: &TriggerState, p: &CheckpointPolicy) -> bool;
  ```
  `checkpoint_due` is `(tail_bytes * 1000 >= ratio_permille * last_checkpoint_bytes && tail_segments >= min_segments) || tail_segments >= max_segments`.

- [ ] **Step 1: Write the failing tests:**
  - prop `due_matches_formula`;
  - `first_checkpoint_after_min_segments` (C = 0 → due at exactly `min_segments`);
  - owner tests in `owner_checkpoint_test.rs` rewritten for the policy: `ratio_binds`, `max_segments_binds`, `small_namespace_respects_min_segments` (1-op segments, C = 1 KB → a checkpoint every 100 segments, never sooner);
  - `recovery_seeds_last_checkpoint_bytes`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.** The sim keeps checkpoints frequent: `CheckpointPolicy { min_segments: 4, max_segments: 8, .. }` standard and `{ min_segments: 1, max_segments: 2, .. }` checkpoint-damage. The model uses `{ min_segments: 1, max_segments: 2, .. }`.
- [ ] **Step 4: Run** `cargo test --workspace --exclude cambiumdb-server --exclude cambiumdb-check` and the three sweeps. Expected: PASS. If T24's rate moved, re-measure it and update the `GATE_MIN_SEEDS` doc comment.
- [ ] **Step 5: Commit** `feat(core)!: ratio checkpoint trigger with min and max segments`.

### Task 8: Checkpoint thinning

**Files:**
- Modify:
  - `crates/core/src/owner/checkpoint.rs`: after `checkpoint_done`, `List ckpt/`, then `Delete` every listed checkpoint older than the newest `keep_checkpoints`; never the newest listed; at most one thinning pass in flight; errors give up until the next checkpoint; `Purpose::ListThin`, `Purpose::DeleteCkpt(SegNo)`.
  - `crates/core/src/mutation.rs`: `ThinningDeletesNewest`.
  - `crates/sim/src/invariants.rs`: **invariant 13a**, "the newest checkpoint ever landed is present".
  - `crates/sim/src/coverage.rs`
  - `crates/check/src/model.rs`: the model storage applies `Delete`, and the owner's thinning runs with `keep_checkpoints: 1`.
  - `crates/check/README.md`
- Test: `crates/core/tests/owner_checkpoint_test.rs`, `crates/sim/tests/mutation_test.rs`, `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `thinning_keeps_newest_n`: keep 2, checkpoints at 2, 4, 6 → after 6, `ckpt/…02` is deleted.
  - `thinning_never_deletes_newest_even_with_keep_zero`: keep 0 is treated as 1.
  - `recovery_after_thinning_replays_log`: delete every checkpoint by hand → a new owner recovers by full replay to the same index.
  - `api_test::state_at_below_oldest_kept_replays_from_log_1`.
  - `mutation_test::catches_thinning_deletes_newest`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the three sweeps and the model check. Expected: PASS, with state counts recorded.
- [ ] **Step 5: Commit** `feat(core): checkpoint thinning, on by default (keep 2)`.

### Task 9: Adaptive group commit

**Files:**
- Modify:
  - `crates/core/src/types.rs`: `OwnerConfig::{max_put_rate: Option<u32>, target_ops_per_segment: Option<u32>, window_max_us: u64}`; `window_us` default 50,000.
  - `crates/core/src/owner/commit.rs`: `fn effective_window_us(&self) -> u64` and the freeze gate `last_freeze + 1_000_000 / max_put_rate`.
  - `crates/core/src/owner/state.rs`: `last_freeze: Option<Instant>`, and an arrival-rate EWMA `rate_milli_per_s: u64` updated on each `Submit` from `now`.
- Test: `crates/core/tests/owner_commit_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `max_put_rate_spaces_freezes`: rate 10 → two consecutive segment puts are ≥ 100,000 µs apart even with `window_us: 0`.
  - `target_ops_waits_while_ops_arrive`: target 10 at a steady 1 op/ms → about 10 ops per segment.
  - `target_ops_bounded_by_window_max`: 1 op per 10 s with target 10 → freezes at `window_max_us`.
  - `defaults_unchanged_behaviour_when_none`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.** The EWMA uses integer arithmetic only (no floats in the state, so `Hash`/`Eq` derive).
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` and `run --seeds 0..1000`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): max_put_rate and target_ops_per_segment`.

### Task 10: `cost_estimate`

**Files:**
- Create: `crates/core/src/cost.rs`
- Modify: `crates/core/src/lib.rs`
- Test: `crates/core/tests/cost_test.rs`

**Interfaces:**
- Produces:
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum BucketKind { Standard, Express }
  #[derive(Debug, Clone, PartialEq)] pub struct Prices { pub storage_gb_month: f64, pub put_per_1000: f64,
      pub get_per_1000: f64, pub upload_per_gb: f64, pub retrieval_per_gb: f64 }
  impl Prices { pub fn us_list_2026_12(b: BucketKind) -> Prices; }  // values from cost model §2
  #[derive(Debug, Clone, PartialEq)] pub struct CostInputs {
      pub ops_per_s: f64, pub live_paths: u64, pub value_bytes: u64, pub namespaces: u64,
      pub idle_fraction: f64, pub opens_per_month: f64, pub put_latency_s: f64, pub get_latency_s: f64,
      pub bucket: BucketKind, pub prices: Prices, pub owner: OwnerConfig,
      pub fallback_poll_us: Option<u64>, pub compactor_memory_bytes: u64, pub log_retention: bool }
  #[derive(Debug, Clone, PartialEq)] pub struct CostBreakdown {
      pub ops_per_segment: f64, pub segments_per_s: f64, pub commit_puts: f64, pub blob_puts: f64,
      pub upload_bytes: f64, pub checkpoint_puts: f64, pub checkpoint_storage: f64, pub compactor_gets: f64,
      pub opens: f64, pub log_storage: f64, pub total: f64,    // all $/month
      pub ack_p50_s: f64, pub worst_recovery_tail_s: f64 }
  pub fn cost_estimate(i: &CostInputs) -> CostBreakdown;
  ```
  Formulas: cost model §3 (k, s, ceiling `1/max(W, L)`), §4 (ratio trigger f and C), §5.1 (polls), §6 (storage, pinned ≈ H_k × live when retention is on), §8 (opens).

- [ ] **Step 1: Write the failing tests:** each row of cost model §10's preset table (Standard and Express × three presets × λ ∈ {1, 100, 1000}, P = 100,000, 200 B values) within 5% of the published dollars; `ceiling_is_one_over_max_w_l`; `lambda_to_zero_costs_one_put_per_op`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test cost_test`. Expected: FAIL.
- [ ] **Step 3: Implement** (f64 is fine here; it is not owner state).
- [ ] **Step 4: Run** it, plus `cargo build -p cambiumdb-core --target wasm32-unknown-unknown`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): pure cost_estimate implementing the cost model`.

### Task 11: Presets, the knob table, operator docs

**Files:**
- Modify: `crates/engine/src/api.rs` (`pub struct EngineConfig { pub owner: OwnerConfig, pub cache_bytes: u64 }`, which PR 2 extends; `pub enum Preset { LatencyFirst, Balanced, CostFirst }`; `EngineConfig::preset(Preset, BucketKind) -> EngineConfig`; `Engine::with_config(storage, EngineConfig)`; `Engine::new` = Balanced), `crates/engine/src/demo.rs` (`--preset <latency|balanced|cost>` on `bench` and `cold-start`)
- Create: `docs/operations.md`: knob table (spec §4), presets, deployment traps (cost model §11), "keep namespaces open", and a pointer to `cost_estimate`.
- Modify: rustdoc on every knob field: unit, default, safe range and one "Trades:" line, copied from spec §4.
- Test: `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `balanced_is_default`: `EngineConfig::preset(Balanced, Standard).owner == OwnerConfig::default()`.
  - `latency_first_express_caps_rate`: W = 0 and `max_put_rate == Some(140)`.
  - `cost_first_values`: W = 500,000, `ratio_permille` 1,000, `max_segments` 50,000, `op_retention_ms` 600,000, `keep_checkpoints` 1.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-engine` and `cargo doc -p cambiumdb-core -p cambiumdb-engine --no-deps`. Expected: PASS, no warnings.
- [ ] **Step 5: Commit** `feat(engine): presets and documented knobs; operator guide`.

### Task 12: The simulator request budget, CI, docs (closes PR 1)

**Files:**
- Create: `crates/sim/tests/request_budget_test.rs`, `crates/sim/budgets/requests.txt` (a golden file: one line per preset and request kind/prefix, with the counted value per 1,000 ops and the budget)
- Modify: `crates/sim/src/real.rs` (`pub fn budget_run(preset: Preset /* sim-local mirror enum */, seed: u64) -> RequestCounts`: fault-free, S3 Standard latency, 10,000 ops at λ = 1,000), `.github/workflows/ci.yml` (the budget test runs in the normal test job), `ARCHITECTURE.md` (data model: op ids embed time, `Expired`, bounded exactly-once; checkpoints: ratio trigger and thinning; storage contract: four requests; limitation 3 updated), `README.md` (roadmap)

**Interfaces:**
- Budget rules (from the spec):
  - PUT `log/` ≤ 1.1 × 1000/k_model, with k_model from `cost_estimate`;
  - PUT `ckpt/` ≤ 1.1 × the trigger's prediction.
  - The test prints the table, and fails naming the kind, prefix, count and budget.

- [ ] **Step 1: Write the failing test** `requests_within_budget_per_preset` (golden values are written by `UPDATE_BUDGETS=1`, and the test compares against the file otherwise).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim --test request_budget_test`. Expected: FAIL (the file is missing).
- [ ] **Step 3: Implement.** Generate the golden file and check by hand that each value is within its formula budget.
- [ ] **Step 4: Run** the full PR gate. Expected: green.
- [ ] **Step 5: Commit** `test(sim): request budget per preset in CI; docs for PR 1`. **PR 1 ends here.**

---

# PR 2: the compactor (Tasks 13–21)

### Task 13: `StateMachine` associated types; the tail reader extracted

**Files:**
- Modify: `crates/core/src/owner/mod.rs` (`pub trait StateMachine { type Input; type Output; fn handle(&mut self, input: Self::Input, now: Instant); fn poll(&mut self) -> Option<Self::Output>; }`; `Owner` uses `Input`/`Output`), `crates/engine/src/driver.rs`, `crates/sim/src/scheduler.rs` (bounds become `M: StateMachine<Input = Input, Output = Output>` where owners are meant)
- Create: `crates/core/src/tail.rs` (`TailReader`, moved from `owner/recovery.rs` and `ProbeState`; same rules)
- Test: `crates/core/tests/tail_test.rs`

**Interfaces:**
- Produces:
  ```rust
  impl TailReader {
      pub fn new(first_slot: u64) -> TailReader;
      pub fn issue(&mut self, next_replay: u64, window: u32, budget: u64) -> Vec<u64>;
      pub fn arrived(&mut self, slot: u64, next_replay: u64, budget: u64, got: Option<Bytes>);
      pub fn take(&mut self, next_replay: u64) -> Option<Bytes>;
      pub fn ended_at(&self, next_replay: u64) -> Option<u64>;
  }
  ```

- [ ] **Step 1: Write the failing tests:** `issues_only_next_until_first_arrival`, `window_caps_outstanding`, `out_of_order_buffered_and_taken_in_order`, `none_ends_log`, `budget_forces_refetch`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test tail_test`. Expected: FAIL.
- [ ] **Step 3: Implement.** Behaviour is unchanged; every `owner_recovery_test` passes untouched.
- [ ] **Step 4: Run** the workspace tests and `run --seeds 0..1000`. Expected: PASS, with T4/T5/T6 counts unchanged.
- [ ] **Step 5: Commit** `refactor(core): StateMachine associated types; shared tail reader`.

### Task 14: Index refcounts, epoch starts, the summary encoding

**Files:**
- Modify: `crates/core/src/index.rs` (`inline_refs: BTreeMap<SegNo, u32>`, maintained on write, overwrite and delete and rebuilt in `from_checkpoint`; `epoch_starts: Vec<SegNo>`, pushed when `h.epoch > epoch_seen_max` or `h.segment == 1`; accessors `pinned_segments()`, `epoch_starts()`), `crates/core/src/types.rs` (`Checkpoint::epoch_starts`; `CheckpointSummary` as in spec §2.3), `crates/core/src/encoding.rs` (`encode_summary`/`decode_summary`, magic `"CDBS"`, framed like checkpoints), `crates/core/src/keys.rs` (`sum(ns, s, last_seq)`, `parse_sum`)
- Test: `crates/core/tests/index_test.rs`, `crates/core/tests/prop_encoding_test.rs`, `crates/core/tests/prop_model_test.rs`

**Interfaces:**
- Produces:
  ```rust
  impl Index {
      pub fn pinned_segments(&self) -> impl Iterator<Item = SegNo> + '_;
      pub fn epoch_starts(&self) -> &[SegNo];
      pub fn summary(&self, checkpoint_sha256: [u8; 32], covers_from: SegNo,
                     blobs_written: Vec<(SegNo, [u8; 32])>) -> CheckpointSummary;
  }
  ```

- [ ] **Step 1: Write the failing tests:**
  - prop `inline_refs_match_scan`: after random ops, `pinned_segments()` equals the set of segments referenced by live inline entries, both after replay and after `from_checkpoint`.
  - `epoch_starts_records_fences`: epochs 1, 1, 2, 2, 3 → [1, 3, 5].
  - prop `summary_round_trips`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): inline refcounts, epoch starts and checkpoint summaries`.

### Task 15: Compactor: types, follow by notices, transient build

**Files:**
- Create: `crates/core/src/compactor/mod.rs`, `crates/core/src/compactor/state.rs`
- Modify: `crates/core/src/lib.rs`; move `Backoff` to `crates/core/src/backoff.rs`; move the bad-checkpoint classification to a shared free function `classify_checkpoint(ns, s, got) -> Result<Checkpoint, String>`; `Notice::CompactorReloaded { reason }`
- Test: `crates/core/tests/compactor_test.rs`

**Interfaces:**
- Produces: `CompactorInput`/`CompactorOutput` exactly as spec §2.1, and:
  ```rust
  pub struct CompactorConfig { pub checkpoint: CheckpointPolicy, pub fallback_poll_us: u64,
      pub probe_window: u32, pub probe_bytes: u64, pub backoff_initial_us: u64, pub backoff_max_us: u64,
      pub gc_sweep_every: u32 /* used from Task 26 */, pub log_retention: Option<LogRetention> /* Task 26 */ }
  impl Compactor {
      pub fn new(config: CompactorConfig, ns: Namespace, now: Instant) -> (Compactor, Vec<CompactorOutput>);
      pub fn resident_bytes(&self) -> u64;   // 0 without an index; else an estimate: 207·paths + 78·outcomes
      pub fn phase_name(&self) -> &'static str; // "idle","waiting","load","follow","write","closed" ("gc" later)
      pub fn coverage(&self) -> &Coverage;
  }
  impl StateMachine for Compactor { type Input = CompactorInput; type Output = CompactorOutput; .. }
  ```
  On `new` it emits `WantGrant`, so the first build learns C and the tail.

- [ ] **Step 1: Write the failing tests** (a helper answers storage honestly, delivers `Tick` at `WakeAt`, and grants at once on `WantGrant`):
  - `first_grant_loads_newest_good_checkpoint_and_tail`;
  - `falls_back_on_bad_checkpoint`;
  - `notices_without_index_count_only` (no Get issued for 5 notices);
  - `notice_bytes_applied_when_resident`, checking the CRC and chain (a bad `prev_hash` gives `CompactorReloaded` and drops the index);
  - `fallback_poll_after_silence` (no notice for `fallback_poll_us` → `Get log/<tail+1>`);
  - `evict_drops_index`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test compactor_test`. Expected: FAIL.
- [ ] **Step 3: Implement.** Without a grant the compactor issues only fallback-poll Gets and never decodes or encodes.
- [ ] **Step 4: Run** them. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): compactor following by notices with transient builds`.

### Task 16: Compactor writes checkpoints and summaries; thinning moves; the owner stops

**Files:**
- Modify:
  - `crates/core/src/compactor/*`: the write sequence of spec §2.1 steps 1–8, and thinning.
  - Delete `crates/core/src/owner/checkpoint.rs`. In the owner, remove the checkpointer, `Purpose::{PutCkpt, VerifyCkpt, ListThin, DeleteCkpt}` and the trigger state. Add `Output::Committed { segment: SegNo, bytes: Bytes }` after each landed segment (fence, batch, absorbed).
  - `OwnerConfig` loses `checkpoint`.
  - `crates/core/src/mutation.rs`: `CheckpointOmitsOutcomes` now acts in the compactor; new `CompactorSkipsListBeforeCheckpoint` and `SummaryBeforeReadBack` (put the summary before the read-back).
- Move the meaningful cases of `crates/core/tests/owner_checkpoint_test.rs` to `compactor_test.rs`, then delete the file.
- Test: `crates/core/tests/compactor_test.rs`, `crates/core/tests/owner_commit_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `writes_checkpoint_then_readback_then_summary` (the exact request order);
  - `checkpoint_equals_replay` (decoded `ckpt/<s>` == `replay(log 1..=s).to_checkpoint(ns)`);
  - `readback_mismatch_writes_no_summary`;
  - `lists_before_put_and_reloads_if_ahead`;
  - `already_exists_same_or_decodable_is_present`;
  - `thinning_in_compactor_keeps_newest_eligible`;
  - `owner_emits_committed_notices` (one per landed segment, bytes equal to the put bytes);
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` (and with `--features coverage`). Expected: PASS, and `grep -rn "encode_checkpoint\|to_checkpoint\|Delete" crates/core/src/owner` prints nothing.
- [ ] **Step 5: Commit** `feat(core)!: compactor writes verified checkpoints and summaries; the owner stops checkpointing`.

### Task 17: Compactor coverage

**Files:**
- Modify: `crates/core/src/coverage.rs` (`CompactorTransition C1–C11`, `Item::Compactor`, `Coverage::record_compactor`; table in the module docs), `crates/core/src/compactor/*`
- Test: `crates/core/tests/owner_coverage_test.rs`

| C | From → to | Trigger |
|---|---|---|
| C1 | Idle → Waiting | trigger due (or first start); `WantGrant` |
| C2 | Waiting → Load | `Grant` without a resident index |
| C3 | Waiting → Follow | `Grant` with a resident index |
| C4 | Load → Load | a listed checkpoint is bad; try older |
| C5 | Load → Follow | checkpoint loaded or none |
| C6 | Follow → Write | tail applied; encode, verify, List |
| C7 | Write → Idle | checkpoint, read-back and summary done; `Released` |
| C8 | Write → Load | a listed checkpoint at or above ours; reload |
| C9 | any → Idle | chain or decode failure; `CompactorReloaded`; index dropped |
| C10 | Idle → Idle | fallback poll found new slots |
| C11 | any → Closed | `Permanent` storage error |

  Task 26 adds C12–C14 for GC.

- [ ] **Step 1: Write the failing test** `compactor_transitions_recorded` (C1–C11 each ≥ 1, driving the scenarios of Tasks 15–16).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --features coverage --test owner_coverage_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): compactor transition coverage`.

### Task 18: The simulator runs compactors

**Files:**
- Modify:
  - `crates/sim/src/scheduler.rs`: compactors are actors beside owners. A modelled pool with 1 worker grants `WantGrant` requests FIFO and round-robin. The owner's `Output::Committed` is delivered to the compactor with latency, and with a `notice_loss` fault rate that drops it. Compactors crash and restart at `crash_rate`.
  - `crates/sim/src/faults.rs`: `notice_loss`.
  - `crates/sim/src/real.rs`: `compactor_config(profile)`, using the Task 7 policies; `fallback_poll_us` 2,000,000 so lost notices recover within a run.
  - `crates/sim/src/invariants.rs`: invariant 5 and the skip-notice check read compactor checkpoints; new check `checkpoint_matches_log` (every intact checkpoint equals the replay of history up to it, and every summary matches its checkpoint's sha256, pins and epoch starts).
  - `crates/sim/src/coverage.rs`: expected C items; C11 is unreachable because the sim injects no `Permanent`.
  - `crates/sim/src/main.rs`: compactor rows in the table.
  - `crates/sim/tests/mutation_test.rs`: `CheckpointOmitsOutcomes`, `CompactorSkipsListBeforeCheckpoint` (two compactors, checkpoint-damage) and `SummaryBeforeReadBack` (checkpoint-damage) are each caught.
  - `crates/sim/budgets/requests.txt`: add "GET `log/` while idle = 0" (the budget run ends with 60 s idle).
- Regenerate the corpus if needed.

- [ ] **Step 1: Write the failing tests:** `sim_test.rs::compactor_writes_checkpoints`, the three mutation tests, and the idle-GET budget line.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the three 10,000-seed sweeps and the budget test. Expected: exit 0 and PASS. Re-check the T24 rate.
- [ ] **Step 5: Commit** `feat(sim): compactors with a modelled pool, notice loss and checkpoint checks`.

### Task 19: Model checker: compactor actions

**Files:**
- Modify: `crates/check/src/model.rs` (owners no longer checkpoint. `Action::WriteCheckpoint` decodes `log/1..=n` from model storage, replays, encodes and puts `ckpt/<n>-<seq>` when absent. `Action::WriteSummary(n)` puts its summary later, as a separate action. `Bounds::checkpoints: u8`, 1 in `ci()`. Thinning is modelled as `Action::Thin` deleting non-newest checkpoints), `crates/check/src/properties.rs` (reachability: a checkpoint written; a checkpoint present without its summary), `crates/check/README.md`
- Test: `crates/check/tests/check_test.rs`

- [ ] **Step 1: Run** `cargo test -p cambiumdb-check --profile sweep -- --test-threads=1` after removing the owner's checkpointing. Expected: FAIL (reachability).
- [ ] **Step 2: Implement** the actions.
- [ ] **Step 3: Run** it. Expected: PASS in under 5 minutes; record the counts.
- [ ] **Step 4: Commit** `test(check): model the compactor as atomic checkpoint and summary actions`.

### Task 20: Engine: worker pool, LRU, notices, idle close

**Files:**
- Modify:
  - `crates/engine/src/api.rs`: `EngineConfig` gains `compactor: Option<CompactorConfig>` (default Some), `compactor_workers: usize`, `compactor_memory_bytes: u64` and `idle_close_after: Option<Duration>`; presets extended per spec §4; `OpenError::HistoryTrimmed` reserved for Task 25 (not added here).
  - `crates/engine/src/driver.rs`: forwards the owner's `Output::Committed` to the namespace's compactor over a channel.
  - Create `crates/engine/src/compaction.rs`: `CompactionPool` with `compactor_workers` OS threads, each with a current-thread runtime; a FIFO round-robin grant queue; at most `workers` outstanding grants; on `Released`, evict least-recently-granted resident compactors until within `compactor_memory_bytes`; stop on namespace close.
  - `crates/engine/src/demo.rs`: `bench --checkpoint-ratio/--checkpoint-max-segments`.
- Test: `crates/engine/tests/compaction_test.rs`

**Interfaces:**
- Produces:
  ```rust
  pub(crate) struct CompactionPool { .. }
  impl CompactionPool {
      pub(crate) fn new(workers: usize, memory_bytes: u64, storage: Arc<dyn Storage>) -> CompactionPool;
      pub(crate) fn start(&self, ns: Namespace, config: CompactorConfig) -> CompactorHandle;
  }
  pub(crate) struct CompactorHandle { /* notify(segment, bytes); stop() */ }
  ```

- [ ] **Step 1: Write the failing tests** (memory backend, tokio paused time where possible):
  - `compactor_writes_checkpoints_off_the_owner`;
  - `no_compaction_writes_no_checkpoints`;
  - `round_robin_does_not_starve` (1 worker, one namespace with 200k paths and five small ones, all due → every small namespace checkpoints before the big one's second build);
  - `lru_evicts_to_budget` (budget fits one index, 3 namespaces → `resident_bytes` total ≤ budget after each release);
  - `idle_namespace_issues_no_requests` (a counting storage wrapper; after catching up, 0 requests in 60 s with `fallback_poll_us` 300 s);
  - `idle_close_after_closes_and_reopens`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-engine --test compaction_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-engine`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(engine): compaction pool with round-robin grants, LRU budget, notices, idle close`.

### Task 21: Latency check and docs (closes PR 2)

**Files:**
- Modify: `ARCHITECTURE.md` (a Compactor section: notices, transient builds, pool, summaries; the owner section loses checkpoints; limitation 2 removed), `crates/core/README.md`, `crates/engine/README.md`, `docs/operations.md` (compactor knobs), `README.md` (roadmap)

- [ ] **Step 1: Latency check.** Run `cambiumdb-demo bench --backend localfs:<tmpdir> --rate 1000 --window-ms 10 --secs 20 --checkpoint-max-segments 50` on the PR 1 tip and on this branch. Put both p50/p99/max tables in the PR description. Expected: on this branch, no p99 or max step at checkpoint boundaries.
- [ ] **Step 2: Run** the full PR gate. Expected: green.
- [ ] **Step 3: Commit** `docs: compactor architecture and operator knobs`. **PR 2 ends here.**

---

# PR 3: deletion and GC (Tasks 22–29)

### Task 22: Slot-keyed blobs

**Files:**
- Modify: `crates/core/src/keys.rs` (`blob(ns, slot: SegNo, hash)` = `ns/<n>/blob/<20-digit slot>/<hex>`; `parse_blob`), `crates/core/src/types.rs` (`Location::Blob { segment, hash }`), `crates/core/src/index.rs` (`entry_for`, `fetch_for`, `summary` fills `pinned_blobs`), `crates/core/src/owner/commit.rs` (blob puts under the in-flight slot), `crates/core/src/compactor/*` (`blobs_written` filled while applying), `crates/engine/src/api.rs`, `crates/sim/src/invariants.rs`
- Test: `crates/core/tests/index_test.rs`, `crates/core/tests/owner_commit_test.rs`, `crates/core/tests/prop_encoding_test.rs`

- [ ] **Step 1: Write the failing tests:** prop `blob_key_round_trips`; `owner_puts_blob_under_inflight_slot` (the key starts `ns/<n>/blob/00000000000000000007/`); `same_content_two_batches_two_blobs`; `fetch_for_blob_uses_segment`; `summary_lists_pinned_and_written_blobs`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the workspace tests and `run --seeds 0..1000`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core)!: blobs keyed by the slot they were written for`.

### Task 23: Checkpoint keys carry `last_seq`

**Files:**
- Modify: `crates/core/src/keys.rs` (`ckpt(ns, s, last_seq)` = `…/ckpt/<seg>-<seq>`; `parse_ckpt`), recovery and the compactor (parse with `parse_ckpt`; a body whose `last_seq` disagrees with its key is bad), `crates/engine/src/api.rs` (`checkpoint_at` picks from parsed pairs and reads no segment header), `crates/sim/src/invariants.rs`, `crates/check/src/model.rs`
- Test: `crates/core/tests/owner_recovery_test.rs`, `crates/engine/tests/api_test.rs`, `crates/core/tests/prop_encoding_test.rs`

- [ ] **Step 1: Write the failing tests:** prop `ckpt_key_round_trips`; `checkpoint_with_wrong_seq_in_key_is_bad`; `state_at_reads_no_segment_headers` (a counting wrapper sees no Get of `log/<ckpt seg>`).
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement**, reusing Task 14's `parse_sum` parser (same `<seg>-<seq>` shape) for `parse_ckpt`.
- [ ] **Step 4: Run** the workspace tests and `run --seeds 0..1000 --faults checkpoint-damage`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core)!: checkpoint keys carry last_seq`.

### Task 24: Pure GC planning from summaries

**Files:**
- Create: `crates/core/src/retention.rs`
- Modify: `crates/core/src/lib.rs`, `crates/core/src/mutation.rs` (`GcDeletesFences`, `GcIgnoresPins`, `GcUsesUnsummarisedFloor`)
- Test: `crates/core/tests/retention_test.rs`, `crates/core/tests/prop_retention_test.rs`

**Interfaces:**
- Produces:
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)] pub struct LogRetention { pub keep_checkpoints: u32 }
  /// Eligible = a checkpoint key with a summary whose sha matches (the caller checked the sha).
  pub fn choose_floor(keep: u32, eligible_newest_first: &[(SegNo, Seq)]) -> Option<(SegNo, Seq)>;
  pub struct GcPlan { pub delete: Vec<Key>, pub pinned_segments: u64, pub pinned_bytes: u64 }
  /// Steady state: slots in (prev_floor, floor] by number, blobs from summaries' `blobs_written`
  /// in that range, then checkpoints and summaries below the floor (checkpoint before its summary).
  pub fn plan_range(ns: &Namespace, prev_floor: SegNo, floor: &CheckpointSummary,
                    written: &[CheckpointSummary], listed_ckpts: &[Key], listed_sums: &[Key]) -> GcPlan;
  /// Sweep: everything listed at or below the floor that is neither pinned nor an epoch start.
  pub fn plan_sweep(ns: &Namespace, floor: &CheckpointSummary, listed_log: &[Key],
                    listed_blobs: &[Key]) -> GcPlan;
  /// Digit prefixes of 20-digit slot keys that cover exactly 1..=floor, for Lists below the floor.
  pub fn prefixes_at_or_below(base: &Key, floor: SegNo) -> Vec<Key>;
  ```

- [ ] **Step 1: Write the failing tests:**
  - `choose_floor_keeps_n`;
  - `unsummarised_checkpoint_not_eligible` (a newer checkpoint without a summary never becomes the floor, and the floor stays at the older eligible one);
  - `range_keeps_fences_and_pins`;
  - `range_deletes_written_blobs_not_pinned`;
  - `sweep_deletes_strays`;
  - `prefixes_cover_exactly` (prop: the union of the prefixes matches exactly the keys 1..=floor);
  - prop `plans_never_delete_needed` (no deleted key ≥ floor, is an epoch start, pinned, an `epoch/` key, or the newest checkpoint).
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement** (pure, `BTreeSet`s).
- [ ] **Step 4: Run** them. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): pure GC planning from checkpoint summaries`.

### Task 25: Owner fence witness (T27) and `HistoryTrimmed`

**Files:**
- Modify:
  - `crates/core/src/owner/state.rs`: `Phase::CheckFence(FenceState)`, named `"check_fence"`; `Purpose::ListWitness`.
  - `crates/core/src/owner/recovery.rs`: after the fence lands (`Created` or the slot rule finds ours) → `List ckpt/`. Any parsed segment ≥ the fence slot means restart (T27) while `restarts < max_recovery_restarts`, and otherwise close `CloseReason::HistoryTrimmed`. Else apply the fence and serve (T7).
  - `crates/core/src/owner/mod.rs`: `CloseReason::HistoryTrimmed`; the restart counter on `Owner`.
  - `crates/core/src/types.rs`: `max_recovery_restarts`.
  - `crates/core/src/coverage.rs`: the T27 row "CheckFence → LoadCheckpoint | a listed checkpoint is at or above our fence slot; restart"; T7's text gains "and the witness shows none"; the `HistoryTrimmed` close counts as T24.
  - `crates/core/src/mutation.rs`: `SkipFenceWitness`.
  - `crates/engine/src/api.rs`: `OpenError::HistoryTrimmed`.
- Test: `crates/core/tests/owner_recovery_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `fence_created_lists_ckpt_before_serving`;
  - `stale_probe_hole_restarts`;
  - `all_retained_bad_after_trim_closes_history_trimmed` (`Closed { HistoryTrimmed }` after 3 restarts);
  - `witness_transient_retries`;
  - `absorbed_then_created_also_checked`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test owner_recovery_test`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core` (and with coverage). Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): fence witness after recovery (T27); HistoryTrimmed`.

### Task 26: Compactor GC and readers' `Trimmed`

**Files:**
- Modify:
  - `crates/core/src/compactor/*`: after `Write` with `log_retention` set, phase `"gc"`:
    - `List ckpt/` and `sum/`;
    - load the summaries it lacks (small Gets) and keep them in memory;
    - `choose_floor`;
    - the first pass after start, or every `gc_sweep_every` passes, is a sweep (Lists of `prefixes_at_or_below` for `log/` and `blob/`, then `plan_sweep`);
    - otherwise `plan_range`;
    - `Delete`s in windows of `probe_window`, retrying `Transient`/`Ambiguous`;
    - `Notice::GcPass { floor, deleted, pinned_segments, pinned_bytes, live_bytes }`;
    - back to Idle;
    - thinning keeps ≥ `log_retention.keep_checkpoints`;
    - coverage C12 Write → Gc, C13 Gc → Idle (pass done), C14 Gc → Idle (nothing to trim or aborted).
  - `crates/engine/src/api.rs`: `ReadError::Trimmed { oldest }` per spec §3.5.
- Test: `crates/core/tests/compactor_test.rs`, `crates/engine/tests/api_test.rs`

- [ ] **Step 1: Write the failing tests:**
  - `gc_trims_below_floor_keeps_fences_and_pins` (the exact set of present and absent keys after a pass; `pinned_segments == 1`);
  - `gc_steady_state_issues_no_log_list` (a second pass issues no `List log/`);
  - `gc_sweep_every_n` (with `gc_sweep_every: 2` the sweep happens on passes 1, 3, 5);
  - `gc_sweeps_stray_below_floor`;
  - `two_compactors_race` (keep 1 and keep 2 interleaved: the newest checkpoint ever written is present, and every live entry of `replay(history)` resolves to a present object);
  - `no_log_retention_no_log_deletes`;
  - `api_test::state_at_below_floor_trimmed`;
  - `api_test::snapshot_overtaken_by_floor_is_trimmed`;
  - `api_test::live_read_unaffected_by_trim`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-core -p cambiumdb-engine` (and core with coverage). Expected: PASS.
- [ ] **Step 5: Commit** `feat: compactor garbage collection below a summary-witnessed floor; Trimmed reads`.

### Task 27: Simulator `trim` profile and invariants 12–15

**Files:**
- Modify:
  - `crates/sim/src/real.rs`: `FaultProfile::Trim` (`"trim"`); `trim_faults()` = standard plus delete faults plus `notice_loss`; the compactor has `log_retention: Some(LogRetention { keep_checkpoints: 1 })`, `gc_sweep_every: 3` and the frequent trigger; a second compactor with keep 2 starts at a random time.
  - `crates/sim/src/invariants.rs`: invariants 12, 13, 14 and 15 per spec "Verification per PR".
  - `crates/sim/src/coverage.rs`: `Trim` expects T27 and C12–C14.
  - `crates/sim/src/main.rs`, `crates/sim/src/genome.rs`
  - `crates/sim/tests/mutation_test.rs`: `GcDeletesFences` (12 or 13), `GcIgnoresPins` (14), `SkipFenceWitness` (12) and `GcUsesUnsummarisedFloor` (14), each caught under `Trim` within 2,000 seeds.
  - `crates/sim/tests/mutants_sweep_test.rs`: includes `Trim`.
  - `crates/sim/budgets/requests.txt`: a trim budget run, LIST per non-sweep pass ≤ 2.
  - `.github/workflows/ci.yml`: a fourth gated sweep, `--faults trim`, 10,000 seeds.
- Regenerate the corpus with `Trim` genomes.

- [ ] **Step 1: Write the failing tests:** the four mutation tests, plus `trim_profile_deletes_and_restarts` (seeds 0..500 reach a delete and a T27).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the four 10,000-seed sweeps and the budget test. Expected: exit 0 and PASS. If T27 averages fewer than about 7 per 10,000 seeds, raise `Trim`'s pause rate rather than marking it unreachable.
- [ ] **Step 5: Commit** `feat(sim): trim profile, delete faults and invariants 12-15`.

### Task 28: Stateright trim model

**Files:**
- Modify:
  - `crates/check/src/model.rs`: `Bounds::trim_ci()` (2 owners, 4 slots, 2 ops + 1 resubmit, 1 crash, 0 faults, 2 checkpoints, keep 1).
    - Actions: `WriteCheckpoint`, `WriteSummary` (Task 19), `PlanGc` (calls `choose_floor` and `plan_range`/`plan_sweep` with the model storage's listings, and stores the keys in `State::pending_deletes`), and `Delete(Key)` (one pending delete at any later step).
    - State gains `history` and `ever_deleted`.
  - `crates/check/src/properties.rs`
  - `crates/check/tests/check_test.rs`: `trim_model_holds`, `trim_catches_skip_fence_witness`, `trim_catches_gc_deletes_fences`, `trim_catches_unsummarised_floor`.
  - `crates/check/README.md`

**Interfaces:**
- `Property::always`:
  - committed acks are in history once, at their seq;
  - a `Created` put at a previously occupied log key is an empty fence whose owner acks no `Committed` before restarting recovery;
  - kept fences are never deleted;
  - the existing five, read from `history`.
- `Property::sometimes`:
  - a delete happened;
  - a lower-epoch owner's segment put was answered `AlreadyExists` at a kept fence after a delete below it;
  - T27 reached;
  - a checkpoint present without its summary.

- [ ] **Step 1: Write the failing tests** (as listed).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-check --profile sweep -- --test-threads=1`. Expected: FAIL.
- [ ] **Step 3: Implement.** If `trim_model_holds` exceeds 5 minutes on 4 threads, lower `slots` to 3 first and record why.
- [ ] **Step 4: Run** it. Expected: PASS. Record the states, depth, wall time and memory.
- [ ] **Step 5: Commit** `test(check): trim model with a deleting compactor and two owners`.

### Task 29: Mutants and docs (closes PR 3)

**Files:**
- Modify: `.cargo/mutants.toml` (exclusions only with a reason), `ARCHITECTURE.md` (storage contract; layout: slot-keyed blobs, `ckpt/<seg>-<seq>`, `sum/`; "Compaction and retention"; limitations: pinned segments, kept fences and epoch objects per open; testing: the trim sweep, the trim model and the request budget), `README.md` (roadmap: #9 done), `docs/operations.md` (log retention: what it deletes, `Trimmed`, `HistoryTrimmed`, `pinned_bytes / live_bytes`)

- [ ] **Step 1: Run** `cargo mutants -p cambiumdb-core --file crates/core/src/retention.rs --file 'crates/core/src/compactor/*' --file crates/core/src/owner/recovery.rs --file crates/core/src/checkpoint_policy.rs -j 2 -- --jobs 2`. Every survivor gets a test or a reasoned exclusion.
- [ ] **Step 2: Run** the full PR gate. Expected: green.
- [ ] **Step 3: Commit** `docs: compaction and retention; mutants clean`. **PR 3 ends here.**

---

# PR 3 amendment: trim markers (Tasks 30–34)

Spec revision 3, §3.6. These tasks land on the PR 3 branch after Task 29 and keep PR 3's gate. They replace inferred `Trimmed`-against-`Corrupt` classification with create-only trim markers.

**Run rules for every step below** (they override the Global Constraints' `--jobs 4` where they differ):
- every `cargo test`, sim sweep, model check and `cargo mutants` runs under `prlimit --as=4000000000`, with `cargo -j 4`, sweeps `--jobs 2`, mutants `-j 2 -- --jobs 2`;
- workspace debug runs exclude `cambiumdb-server` and `cambiumdb-check`: `cargo test -j 4 --workspace --exclude cambiumdb-server --exclude cambiumdb-check`; the check crate runs only in the `sweep` profile;
- never run the weekly full model bounds (`exhaustive_at_full_bounds`, `trim_model_holds_full`) locally;
- engine and storage integration tests that hang under `prlimit` in parallel (seen in Task 25) are rerun with `-- --test-threads=1`, still under `prlimit`;
- goldens are re-blessed only with a recorded control experiment (rulings R13, R20, R26, R31, R32, R38): a temporary local patch that turns the new behaviour off must reproduce the pre-task goldens byte for byte, and the patch text goes into the task report.

### Task 30: Core: trim keys, markers before GC deletes, thinning, recovery by marker

**Files:**
- Modify:
  - `crates/core/src/keys.rs`: `trim`, `trim_ckpt`, `trim_prefix`, `parse_trim`, `MarkerKind::{History, Checkpoint}`.
  - `crates/core/src/retention.rs`: `largest_markers(listed: &[Key]) -> Markers { history: Option<(SegNo, Seq)>, checkpoint: Option<(SegNo, Seq)> }` (max of parsed pairs, order-independent); `plan_range` and `plan_sweep` add, after the summaries, `trim/<s>-<q>` and `trim/<s>-<q>-ckpt` for every checkpoint they delete; `plan_sweep` takes the listed `trim/` keys and deletes every marker below the floor.
  - `crates/core/src/compactor/gc.rs`, `state.rs`: after the floor is chosen, `Purpose::GcPutMarker` (`PutIfAbsent trim/F-q`, empty body); `Created` or `AlreadyExists` confirms; `Transient`/`Ambiguous` re-put with backoff; no delete is queued before confirmation. A sweep also lists `trim/`. Module doc rewritten for the new step.
  - `crates/core/src/compactor/write.rs`: with `log_retention` set, step 7 is skipped (GC deletes those checkpoints); with it off, `Purpose::ThinPutMarker` puts `trim/<cut>-ckpt` and is confirmed before the first delete; each deleted checkpoint's `trim/<s>-<q>-ckpt` is deleted after it.
  - `crates/core/src/owner/recovery.rs`, `owner/state.rs`, `owner/resolve.rs` (the absorb path): the fence witness lists `trim/` (T27 iff the fence slot `< F_g`); every replay failure that would close `Corrupt` enters `Phase::CheckTrim { suspect, reason, close_as }` and lists `trim/` (T28 iff `suspect < F_g`; the suspect of a `prev_hash` break between `t − 1` and `t` is `t − 1`); after a restart only checkpoints `≥` the proving marker's `F`; none of them loads: list `trim/`, a larger history marker restarts (T29), the same closes `Corrupt`. `Notice::RecoveryRestarted { cause: Transition, suspect: SegNo, marker: (SegNo, Seq) }` on every restart.
  - `crates/core/src/owner/mod.rs`: `CloseReason::HistoryTrimmed` doc.
  - `crates/core/src/coverage.rs`: T27, T28 rows rewritten; new T29 row "LoadCheckpoint -> LoadCheckpoint | no checkpoint at or above the restart floor loads, and a larger trim marker is listed; restart".
  - `crates/core/src/mutation.rs`: `SkipTrimMarker`, `DeleteBeforeMarker`, `ThinningSkipsMarker`.
- **Removes:** `Purpose::ListWitnessSummaries` and `on_witness_summaries` (R35); `Purpose::ListBreakWitness`'s `sum/` prefix and `on_break_witness` (R39, replaced by `CheckTrim`); `Owner::abandoned`, `Owner::refunds`, `MAX_REFUNDS`, `refund_restart` and `load_checkpoint`'s own-epoch `ours` path (R47); `Phase::CheckBreak`/`BreakState` (folded into `CheckTrim`); thinning's run with log retention on; the tests that pinned them, in `owner_recovery_test`: `benign_restarts_are_refunded`, `refunds_stop_at_the_backstop`, `unsummarised_checkpoint_of_our_fence_is_not_evidence` and its helper `checkpoint_our_fence_before_the_witness`, `all_retained_bad_after_trim_closes_history_trimmed` (replaced below), and the `sum/`-scripted `hash_break_below_a_witnessed_floor_restarts`, `hash_break_in_the_slot_rules_absorb_restarts`, `break_restarts_use_up_the_restarts_and_close_history_trimmed`, `hash_break_with_no_witnessed_floor_closes_corrupt`, `no_restarts_left_closes_history_trimmed_at_the_witness` and `witness_transient_retries` (each rewritten against `trim/` listings, keeping its name where the behaviour survives); `owner_coverage_test::witness_restart_counts_t27` is re-scripted; the `.cargo/mutants.toml` exclusions that name removed functions.
- Test: `crates/core/tests/retention_test.rs`, `prop_retention_test.rs`, `compactor_gc_test.rs`, `compactor_test.rs`, `owner_recovery_test.rs`, `keys` unit tests.

**Interfaces:**
```rust
pub enum MarkerKind { History, Checkpoint }
pub fn trim(ns: &Namespace, s: SegNo, last_seq: Seq) -> Key;        // ns/<n>/trim/<20>-<20>
pub fn trim_ckpt(ns: &Namespace, s: SegNo, last_seq: Seq) -> Key;   // ns/<n>/trim/<20>-<20>-ckpt
pub fn trim_prefix(ns: &Namespace) -> Key;
pub fn parse_trim(key: &Key) -> Option<(SegNo, Seq, MarkerKind)>;
pub struct Markers { pub history: Option<(SegNo, Seq)>, pub checkpoint: Option<(SegNo, Seq)> }
pub fn largest_markers(listed: &[Key]) -> Markers;
```

- [ ] **Step 1: Write the failing tests:**
  - `keys::trim_round_trips` and prop `largest_marker_ignores_order` (any permutation of listed markers, with foreign keys mixed in, gives the same `Markers`);
  - `gc_puts_marker_before_any_delete` (the first request after the floor is chosen is `PutIfAbsent trim/F-q`; no `Delete` is emitted until it is answered);
  - `gc_marker_ambiguous_retries_then_deletes`, `gc_marker_already_exists_counts_as_confirmed`, `gc_marker_transient_never_deletes_meanwhile`;
  - `gc_deletes_old_markers_last` (after the summaries; the previous floor's `trim/` and `trim/…-ckpt` keys) and `sweep_deletes_markers_below_floor` (never the pass's own or a higher one);
  - `lower_floor_pass_never_deletes_higher_marker`;
  - `thinning_skipped_with_log_retention` (no `Delete` from step 7; the GC pass deletes the same checkpoints);
  - `thinning_puts_checkpoint_marker_first` (retention off; `trim/<cut>-ckpt` confirmed before the first delete);
  - `witness_lists_trim_and_restarts_below_marker` (fence at P, marker `F > P`: T27), `witness_serves_at_or_above_marker` (marker `F ≤ P`, including a compactor that checkpointed our fence: no restart);
  - `break_below_marker_restarts` (junk at `F − 1`, break noticed at `log/F`: suspect `F − 1`, T28) and `break_at_or_above_marker_closes_corrupt`;
  - `bad_slot_below_marker_restarts`, `bad_slot_above_marker_closes_corrupt` (CRC failure);
  - `absorbed_junk_break_restarts` (the slot rule absorbs a junk fence while fencing);
  - `restart_tries_only_checkpoints_at_or_above_marker`;
  - `no_checkpoint_above_marker_loads_closes_corrupt` (same marker) and `no_checkpoint_above_marker_loads_restarts_when_marker_moved` (T29);
  - `restarts_need_rising_markers` (a second restart with the same marker is impossible: the filtered load cannot fall below it);
  - `all_retained_bad_after_trim_closes_corrupt_not_history_trimmed` (replaces `all_retained_bad_after_trim_closes_history_trimmed`: damage costs one restart, then `Corrupt`);
  - `history_trimmed_after_cap_of_proven_restarts`;
  - `restart_emits_recovery_restarted_notice`;
  - mutations: `skip_trim_marker_deletes_without_marker`, `delete_before_marker_sends_deletes_first`, `thinning_skips_marker` (each a white-box check that the mutation changes the request order, so the sim catches in Task 32 are not vacuous).
- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-core --features coverage,mutation-testing`. Expected: FAIL (the new tests).
- [ ] **Step 3: Implement.** Delete the removed code; grep for `refund`, `abandoned`, `MAX_REFUNDS`, `ListWitnessSummaries`, `ListBreakWitness`, `sum_prefix` in `crates/core/src/owner` and expect only doc mentions of history, which are reworded.
- [ ] **Step 4: Run** the core command of step 2 and `prlimit --as=4000000000 cargo test -j 4 --workspace --exclude cambiumdb-server --exclude cambiumdb-check`. Expected: core PASS. The sim's golden, fingerprint, harness-trace, request-budget and corpus tests and the check crate may be red (every run's witness now lists `trim/`, thinning puts a marker); Tasks 32 and 33 restore them (as ruling R7). List what is red in the commit message body.
- [ ] **Step 5: Commit** `feat(core): trim markers before every delete; recovery restarts only on a marker`.

### Task 31: Core reader; engine reads by marker; `ReadError::Busy`

**Files:**
- Create: `crates/core/src/reader.rs`: a sans-IO `StateReader` (the `state_at` algorithm of spec §3.6.6: list `ckpt/`, walk down past missing or bad checkpoints, replay to `seq`, re-list on failure, retry while the qualifying checkpoints changed, then one `List trim/` and classify) and `ValueRead` (a snapshot or live value read: Get, check, and on failure one `List trim/`). Both expose `poll() -> ReaderStep { Request(StorageRequest) | Done(Result<_, ReadFailure>) }` and `answer(StorageResponse)`. `ReadFailure::{Trimmed { oldest }, Busy { seq, attempts }, Corrupt(String), Storage(StorageError), BeyondLastSeq}`. Pure `classify(seq, markers, last_listing) -> Classification` is public and property-tested.
- Modify:
  - `crates/core/src/lib.rs`; `crates/core/src/mutation.rs`: `ReaderIgnoresMarker`, `ReaderTrimmedAbove`; `crates/core/src/coverage.rs`: reader items (retry after a re-list, `Trimmed` by clause 1, `Trimmed` by clause 2, `Busy`, `Corrupt`).
  - `crates/engine/src/api.rs`: `Fetcher` drives `StateReader`/`ValueRead` against `Storage` (it keeps the content cache, ranged Gets and `READ_ATTEMPTS` retries of `Transient`); `ReadError::Busy { seq: Seq, attempts: u32 }` (Display "state at seq {seq} changed under {attempts} attempts; retry"); `NamespaceHandle::read` and `Txn::read` classify by the owner's index `last_seq`; rustdoc of `Trimmed`, `Busy`, `Corrupt` and `state_at` per spec §3.6.6.
- **Removes:** `Fetcher::retention_keep` and its wiring in `Opener::fetcher` (R48); `Fetcher::trimmed_or`; `Fetcher::index_at`/`replay_to`/`checkpoint_at`/`list_checkpoints` (moved to core); the `Corrupt("… kept moving under … attempts")` error; api_test `gc_between_reader_lists_still_trimmed` (its race, two Lists, no longer exists; replaced below); docs that say a reader uses its own `keep_checkpoints`.
- Test: `crates/core/tests/reader_test.rs`, `crates/core/tests/prop_reader_test.rs`, `crates/engine/tests/api_test.rs`.

- [ ] **Step 1: Write the failing tests:**
  - core `reader_test`: `below_history_marker_is_trimmed`, `at_or_above_marker_missing_slot_is_corrupt`, `thinned_checkpoint_walks_down_not_corrupt` (listed, Get answers nothing, an older one loads), `changed_listing_retries`, `listing_changing_every_attempt_is_busy`, `busy_below_marker_is_trimmed`, `floor_checkpoint_thinned_under_checkpoint_marker_is_trimmed` (clause 2), `floor_checkpoint_missing_without_checkpoint_marker_is_corrupt`, `no_history_marker_never_trimmed` (retention off everywhere: damage is `Corrupt`), `value_below_marker_trimmed_above_corrupt`, `one_trim_list_per_failure` (request count), `no_trim_list_on_success`;
  - core prop `classify_matches_spec` (random markers, seqs and listings against a direct transcription of §3.6.6's four clauses) and prop `reader_never_corrupt_on_honest_store` (a random history, a random sequence of GC passes and thinning, each with its marker first, a reader interleaved with them step by step: never `Corrupt`);
  - engine `api_test`: `state_at_below_floor_trimmed` (kept), `snapshot_overtaken_by_floor_is_trimmed` (kept), `live_read_unaffected_by_trim` (kept), `missing_slot_at_floor_is_corrupt_not_trimmed` (kept), new `reader_without_retention_classifies_by_marker` (an engine with `log_retention: None` reading a namespace another engine trims: `Trimmed`, not `Corrupt`), `reader_with_other_keep_classifies_by_marker` (keep 5 reader, keep 1 trimmer: the band reads `Trimmed`), `stale_live_read_below_floor_is_trimmed`, `state_at_busy_under_checkpoint_churn` (a test storage that inserts and deletes a qualifying checkpoint between every List: `Busy`, never `Corrupt`).
- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-core --test reader_test --test prop_reader_test` and `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-engine --test api_test`. Expected: FAIL.
- [ ] **Step 3: Implement.** The engine keeps no classification logic of its own: grep `crates/engine/src` for `Trimmed {` and expect only the `From<ReadFailure>` mapping and docs.
- [ ] **Step 4: Run** `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-core --features coverage,mutation-testing` and `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-engine` (rerun hanging integration tests with `-- --test-threads=1`). Expected: PASS. `cargo build -p cambiumdb-core --target wasm32-unknown-unknown`: PASS.
- [ ] **Step 5: Commit** `feat: reader classification in core by trim markers; ReadError::Busy`.

### Task 32: Simulator: invariants 16 and 17, readers, the damage phase, mixed compactors

**Files:**
- Modify:
  - `crates/sim/src/scheduler.rs`, `scheduler/compactors.rs`, new `scheduler/readers.rs`: reader actors in the `trim` profile (core's `StateReader`/`ValueRead` through the faulty scheduler, at random times, at random committed seqs, some below the floor); a third compactor with `log_retention: None` starting at a random time in a quarter of `trim` runs; the **damage phase** (spec §3.6.10) in half the `trim` runs: after quiescence stop the compactors, flip one byte of or remove one object of `Needed(G)` chosen from the store (log slots only flipped), then reader probes at and above `q_g` and a fresh owner open.
  - `crates/sim/src/storage_model.rs`: `damage(key, kind)` recorded as injected damage, kept apart from `corrupted()` (checkpoint damage on landing).
  - `crates/sim/src/invariants/trim.rs` (or new `invariants/markers.rs` if `trim.rs` passes ~1,000 lines): **16** and **17** per spec §3.6.10, reading markers' landing times from the store's history; `Needed(G)` computed from the store's floor summary.
  - `crates/sim/src/invariants.rs`: inv 2's `HistoryTrimmed` excuse ("some log slot was deleted") replaced by 17's proven-restart check; inv 2 allows an owner `Corrupt` only in the damage phase; invariants 5, 10, 14 and the log checker skip keys the damage phase touched, as 10 already skips `corrupted()`.
  - `crates/sim/src/coverage.rs`: `Trim` expects T27, T29 is listed rare (corpus), T28 stays corpus-only; reader items and "damage surfaced `Corrupt` (reader)", "(open)" expected under `Trim`.
  - `crates/sim/src/main.rs`, `genome.rs`: the damage and mixed-compactor draws are genome knobs; `--trace` prints `PUT trim`, `LIST trim`.
  - `crates/sim/tests/mutation_test.rs`: `SkipTrimMarker` (16 or 17), `DeleteBeforeMarker` (16), `ThinningSkipsMarker` (16), `ReaderIgnoresMarker` (17), `ReaderTrimmedAbove` (17), each caught under `Trim` within 2,000 seeds; `BreakClosesCorrupt` re-pointed at the marker witness (17 or 2).
  - `crates/sim/tests/mutants_sweep_test.rs`, `crates/sim/budgets/requests.txt` (`PUT trim`, `DELETE trim`, `LIST trim` rows; the witness's `LIST ckpt` per open becomes `LIST trim`; `per-gc-pass-max` stays 2), `crates/sim/README.md` (invariants 16, 17, the damage phase).
  - Goldens (`crates/sim/tests/golden/*`), scenario seeds, the corpus (`crates/sim/corpus/`, regenerated with `Trim` genomes that reach T28, T29 and the damage items).
- **Removes:** the R39 `sum/`-listing expectations in sim scenario tests and the `corpus/0015` genome's T28-by-summary purpose (replaced by a marker-witness genome); the inv-2 "no log slot deleted" `HistoryTrimmed` rule; budget rows `LIST sum` on the open path, if present.

- [ ] **Step 1: Write the failing tests:** the five mutation tests; `trim_profile_reads_and_damages` (seeds 0..500 reach a reader `Trimmed`, a `Busy` or a retry, a damage surfaced `Corrupt` by a reader and by an open, and a T27); `no_corrupt_without_damage_in_trim` (seeds 0..2,000, damage phase off: no reader or owner `Corrupt`); invariant unit tests in the style of `planted_overwrites_are_seen_by_the_log_reader`: a planted delete before its marker fails 16, a planted `Trimmed` above the floor fails 17, a planted restart without a marker fails 17.
- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-sim`. Expected: FAIL.
- [ ] **Step 3: Implement.** Split before growing a file past ~2,000 lines (the Task 18 and 27 rule).
- [ ] **Step 4: Run** the five gated sweeps, each `prlimit --as=4000000000 cargo run -j 4 --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --jobs 2` with no flag, `--zombie`, `--faults checkpoint-damage`, `--faults trim` and `--faults trim --zombie`; the budget test; `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-sim`. Expected: exit 0 and PASS. Record per-sweep wall time and the reader and damage coverage counts. If a damage-phase or no-`Corrupt` failure appears, it is a design finding: stop and report it, do not weaken 16 or 17.
- [ ] **Step 5: Goldens, with controls.** Re-bless fingerprints, event streams, scenario seeds and the budget only after: (a) a temporary patch that restores revision 2 behaviour (no marker puts, witness listing `ckpt/` then `sum/`, thinning with retention on, no readers or damage phase) reproduces the pre-task goldens byte for byte; (b) with the new behaviour, filtering `trim/` requests, reader actors and the damage phase out of the traces leaves every golden equal, or each remaining difference is traced in the report. Record both patches in the task report.
- [ ] **Step 6: Commit** `feat(sim): trim markers checked by invariants 16 and 17; readers and damage phase`.

### Task 33: Stateright trim model: markers, a damage and a read

**Files:**
- Modify:
  - `crates/check/src/model.rs`: `PlanGc` stores the plan and the floor; a separate `WriteMarker` action puts `trim/F-q` (create-only in the model store); `Delete(key)` is enabled only once the pass's marker is stored (`DeleteBeforeMarker` enables it at once, `SkipTrimMarker` skips `WriteMarker`). `Bounds` gains `damage: u8` and `reads: u8` (both 0 or 1): `Damage(key)` flips an object of `Needed(G)` once; `Read(seq)` drives core's `StateReader` to completion against the model store in one action, at the last committed seq or at a seq below the floor.
  - `crates/check/src/properties.rs`: `always` `DELETES_COVERED` (every delete ran with a covering marker stored), `NO_CORRUPT_WITHOUT_DAMAGE` (no owner closed `Corrupt`, no read returned `Corrupt`, unless `Damage` ran), `RESTARTS_PROVEN` (each `RecoveryRestarted` notice names a marker stored at that moment and above its suspect), `READ_EXACT` (a `Read` at or above `q_g` is `Ok` and equal to the history's state, or `Corrupt` after damage; `Trimmed` only below `q_g`), `DAMAGE_NEVER_HISTORY_TRIMMED`; `sometimes` reach items: a marker written, a delete after it, T28 by marker, a read `Trimmed`, damage closes an owner `Corrupt`.
  - `crates/check/tests/check_test.rs`: `trim_model_holds` and `trim_model_holds_at_two_checkpoints` with the new actions; `trim_catches_skip_trim_marker`, `trim_catches_delete_before_marker` (each with the mutation-off control of `catch_control_follows_an_unmutated_path`); the weekly-only full bound gains the actions too.
  - `crates/check/README.md`: state counts, depth, wall time and peak memory for each per-PR search, measured under `prlimit`; the weekly bounds marked unmeasured since this task (as R37).
- **Removes:** the model's T28-by-`sum/` reach (it becomes T28 by marker); the witness's `ckpt/`+`sum/` listings in the model's owner stepping (core does it; nothing model-side should list `sum/` for recovery).

- [ ] **Step 1: Write the failing tests** (as listed).
- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-check --profile sweep --test check_test -- --test-threads=1 trim_`. Expected: FAIL.
- [ ] **Step 3: Implement.** `damage` and `reads` are on only in `trim_ci_two_checkpoints` and the catches at first. If `trim_ci` grows more than 50% in states (now 25,693,942) or its wall time passes 10 minutes locally, keep `WriteMarker` atomic with `PlanGc` in `trim_ci` and leave the separate action, the damage and the read to `trim_ci_two_checkpoints` and the catches; record the measurement and the choice in the README.
- [ ] **Step 4: Run** the per-PR model jobs as CI does: `prlimit --as=4000000000 cargo test -j 4 -p cambiumdb-check --profile sweep -- --test-threads=1 --skip trim_` and the `trim_` filter. Expected: PASS. Record states, depth, time and memory. Do not run the weekly bounds.
- [ ] **Step 5: Commit** `test(check): trim markers, a damage and a read in the trim model`.

### Task 34: Docs, cost, mutants, gate

**Files:**
- Modify:
  - `docs/operations.md` "What readers see": remove the "every engine … same `log_retention`" bullet and the "`HistoryTrimmed` is not proof …" paragraph; state the marker rule: `Trimmed` and `HistoryTrimmed` mean deliberately deleted, `Corrupt` means damage, `Busy` means retry; what an operator sees under `trim/` and why markers are tiny; damage below the floor reads `Trimmed`; mixed `log_retention` across engines is safe.
  - `ARCHITECTURE.md`: the storage layout (`trim/`), the fence witness and the failure witness by marker (lines on T27/T28), "Readers", "Racing compactors", the sim invariants (16, 17, the damage phase) and the trim model's new properties; thinning with retention on folded into GC.
  - `docs/design/2026-12-03-cost-model.md`: §5.4 gains the marker PUT and the marker DELETEs per pass and the sweep's `List trim/`; §4/§5 thinning gains one PUT per thinning; §8 the witness lists `trim/` (same count) and the break witness line becomes the failure witness's `List trim/`; §9 the failed read lists `trim/` once (not `sum/`), with a `Busy` sentence; the §10 note adds the marker PUT to the "checkpoint PUT + LIST" term (cells move by under 0.2%, so no cell changes; say so).
  - `crates/core/src/cost.rs`: the marker PUT per checkpoint in the checkpoint term, if `cost_estimate` counts per-checkpoint PUTs; its tests updated within 5%.
  - `README.md` (roadmap line for #9 mentions trim markers), `crates/core/README.md` or module docs if they list key prefixes.
  - `.cargo/mutants.toml`: exclusions only with a reason; remove any naming deleted functions.
- [ ] **Step 1: Run** `prlimit --as=4000000000 cargo mutants -p cambiumdb-core --file crates/core/src/reader.rs --file crates/core/src/retention.rs --file 'crates/core/src/compactor/*' --file crates/core/src/owner/recovery.rs --file crates/core/src/keys.rs -j 2 -- --jobs 2`. Every survivor gets a test or a reasoned exclusion.
- [ ] **Step 2: Run** the full PR 3 gate under the run rules: fmt; clippy `-D warnings` default and all features (excluding `cambiumdb-server`); the workspace tests; the core and sim wasm32 builds; the budget test; the five 10,000-seed sweeps; both per-PR model jobs. Expected: green. Record the numbers in the task report.
- [ ] **Step 3: Grep** the repo for `same log_retention`, `R48`, `refund`, `MAX_REFUNDS`, `ListWitnessSummaries`, `retention_keep`, `kept moving`: only spec history and the ledger may mention them.
- [ ] **Step 4: Commit** `docs: trim markers in architecture, operations and cost model; mutants clean`. **The PR 3 amendment ends here.**
