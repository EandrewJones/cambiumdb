# Steppable Simulator API Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a browser page (and the CLI) step through a simulator run, one event at a time, with an event stream, a drawable snapshot, and scenarios that force specific faults, crashes and pauses, with seed replay identical to `cambiumdb-sim`.

**Architecture:** The scheduler gets one public stepping primitive (`Sim::advance`) that carries the per-step crash and pause draws, plus an optional event buffer and a hook that replaces a request's drawn fault. A new `stepping` module wraps `simulate()`'s two phases and end check in a `Run` that yields `Step`s and `Snapshot`s, and `simulate()` becomes `Run` finished with events off. Scenarios (JSON) feed `Run`, `replay --scenario`, `find` and a thin `wasm-bindgen` crate. A fingerprint file committed first proves no RNG draw moved.

**Tech Stack:** Rust 1.94 workspace; serde 1 + serde_json 1; libm 0.2; wasm-bindgen (exact pin); wasm-pack 0.13.1; wasmtime (CI, `bytecodealliance/actions/wasmtime/setup@v1`); GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-03-sim-stepping-api-design.md`. Its "Contract with the page" section is the source for every `Event`/`Snapshot` field name below; copy names from there.

## Global Constraints

- CPU budget: 4 cores (`--jobs 4`, `CARGO_BUILD_JOBS=4`).
- `cambiumdb-core` and the `cambiumdb-sim` library build for `wasm32-unknown-unknown`: no threads, files or clocks in either library; only `crates/sim/src/main.rs` may use them. Core gains only `Owner::epoch()`.
- `wasm-bindgen` only in `crates/wasm`; `serde`, `serde_json`, `libm` may go in the sim library.
- `crates/sim/tests/golden/fingerprints.txt` is committed in Task 1 and never changes afterwards. A task that changes it is wrong; stop and report.
- Same seed and scenario → same event stream, native and wasm. No `HashMap`/`HashSet`, no wall clock, no `f64` transcendental from `std` in the library.
- `Sim`'s public surface does not grow beyond `advance()` and `report()`; everything `Run` needs is `pub(crate)`.
- All JSON field names snake_case; `SCHEMA_VERSION: u32 = 1`.
- Repo is public: no secrets, account details or local absolute paths in committed files.
- No backward compatibility to keep.
- `cargo fmt`, and `cargo clippy --workspace --all-targets -- -D warnings` (also `--all-features`) pass after every task.
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. `step()` called again after `None` keeps returning `None` and changes nothing; `finish()` after a partial stepping gives `simulate()`'s fingerprint (tests in Task 5).
2. A run that stops on a per-step violation still quiesces, starts the final owner (consuming its draws) and finishes with `ok: false` (test in Task 5).
3. A forced pause of an owner with requests in flight: its replies are held and delivered on resume, and the invariants still hold (test in Task 9).
4. A malformed scenario (unknown field, `seed` missing, both `genome` and flat fields, unknown `force` name, `req` together with `class`) gives an error naming the problem, not a panic (test in Task 7).
5. A snapshot taken after every step changes nothing: same fingerprint as without (test in Task 6).

---

### Task 1: Fingerprint and golden baseline (before any other change)

**Files:**
- Modify: `crates/sim/src/real.rs` (add `RealRun::fingerprint`)
- Create: `crates/sim/tests/golden_test.rs`, `crates/sim/tests/golden/fingerprints.txt`

**Interfaces:**
- Produces: `RealRun::fingerprint(&self) -> u64`; `golden_test.rs` exposes nothing, but later tasks rely on its run list and on `CAMBIUMDB_BLESS=1` rewriting the fixture.

- [ ] **Step 1: Capture sweep baselines (not committed).** Run each, saving to `target/baseline-{std,zombie,ckpt}.txt`:
  `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --jobs 4`, the same with `--zombie`, and with `--faults checkpoint-damage`. Expected: each prints `0 failed`.
- [ ] **Step 2: Implement `RealRun::fingerprint`.** FNV-1a 64 (offset `0xcbf29ce484222325`, prime `0x100000001b3`) over, in this order, each followed by a `\n` byte: `format!("{:?}", x)` of `report.steps`, `report.acks`, `report.closed`, `report.notices`, `report.trace_len`, `report.fault_counts`, `report.hit_step_cap`, `report.crashes`, `report.pauses`, `report.resubmits`, `report.lost`, `report.violation`, `sim.trace()`, `sim.ack_owners()`, `instances`, `final_owner`, `final_start`, `sim.owner_count()`. Hash the explicit fields, not `Debug` of `SimReport`, so later added fields don't move it. Doc comment: "stable across refactors; any change means the run changed".
- [ ] **Step 3: Write `golden_test.rs`.**
  - `fn runs() -> Vec<(String, SimConfig, OwnerConfig)>` lists, labelled one per line: seeds 0..24 for `standard`, `zombie` and `checkpoint-damage` on `s3_standard` (via `real::sim_config` and `FaultProfile::owner_config`); seeds 0..8 for `s3_express` and `seaweedfs_local` (standard, no zombie); then each corpus genome as `corpus/NNNN`. Read the genomes via `include_str!`, listing the 15 files explicitly so the test needs no filesystem on wasip1.
  - `#[test] fn fingerprints_match_golden()`: compute `label fingerprint-as-16-hex` lines. If `CAMBIUMDB_BLESS=1`, write them to `tests/golden/fingerprints.txt` (path from `env!("CARGO_MANIFEST_DIR")`) and pass. Otherwise compare against `include_str!("golden/fingerprints.txt")` and, on a mismatch, list every differing label.
  - Mark it `#[cfg_attr(debug_assertions, ignore)]` only if the debug run exceeds 60 s; measure first and record the time in a comment.
- [ ] **Step 4: Bless and check.** `CAMBIUMDB_BLESS=1 cargo test -p cambiumdb-sim --test golden_test`, then `cargo test -p cambiumdb-sim --test golden_test`. Expected: PASS. Run the second command twice more: still PASS, file unchanged (`git diff --stat` empty).
- [ ] **Step 5: Commit** `real.rs`, `golden_test.rs`, `golden/fingerprints.txt`: "sim: fingerprint runs and commit a golden baseline".

### Task 2: Target-independent float math

**Files:**
- Modify: `crates/sim/Cargo.toml` (add `libm = "0.2"`), `crates/sim/src/storage_model.rs` (`LatencyProfile::sample_us`)
- Test: `crates/sim/tests/golden_test.rs` (existing)

**Interfaces:**
- Consumes: Task 1's golden test. Produces: nothing new.

- [ ] **Step 1: Replace** `.ln()`, `.exp()`, `.cos()`, `.sqrt()` in `sample_us` with `libm::log`, `libm::exp`, `libm::cos`, `libm::sqrt`, keeping the expressions' order of operations. Grep the library (`crates/sim/src`, excluding `main.rs`) for any other `f64` method from that family and convert it too. Add a comment: std's versions differ between glibc and wasm in the last bit.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim --test golden_test`. Expected: PASS with the fixture unchanged. If any label differs, stop: report the labels and do not re-bless.
- [ ] **Step 3: Build for wasm:** `cargo build -p cambiumdb-sim --lib --target wasm32-unknown-unknown`. Expected: success.
- [ ] **Step 4: Commit:** "sim: use libm so latency draws are identical on every target".

### Task 3: `Sim::advance` and `Sim::report`; `step` private

**Files:**
- Modify: `crates/sim/src/scheduler.rs`, `crates/sim/tests/harness_test.rs`
- Test: `crates/sim/tests/harness_test.rs`

**Interfaces:**
- Produces: `pub fn advance(&mut self) -> bool`; `pub fn report(&self) -> SimReport`; `fn step(&mut self) -> bool` (private). `run()` keeps its signature.

- [ ] **Step 1: Write failing tests** in `harness_test.rs`:
  - `advance_loop_equals_run`: two `Sim<Mock>`s from `cfg(5, 50, some_faults())` with `crash_rate = 0.05`, `pause_rate = 0.05`. Call `a.run()`, then `while b.advance() {}`, then `assert_eq!(b.report(), a_report)` and `assert_eq!(a.trace(), b.trace())`.
  - `advance_stops_at_cap`: `max_steps = 10`; count `advance()` calls that return true → 10; `report().hit_step_cap`.
  - `advance_after_end_is_false_and_inert`: after the loop, `advance()` is false and `report()` is unchanged.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim --test harness_test`. Expected: compile errors (`advance`, `report` missing).
- [ ] **Step 3: Implement.** `advance`: return false if `violation.is_some() || steps >= max_steps || !self.step()`; then the two draws, moved verbatim from `run()`; return true. `report()`: the `SimReport` literal from `run()`. `run()`: `while self.advance() {}` then `self.report()`. Make `step` private. Replace each `sim.step()` in `harness_test.rs` with `sim.advance()`; their rates are 0, so behaviour is the same.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim`. Expected: all PASS, golden unchanged.
- [ ] **Step 5: Commit:** "sim: one stepping primitive, advance(), carries the crash and pause draws".

### Task 4: Event types and recording in the scheduler

**Files:**
- Modify: `crates/sim/Cargo.toml` (add `serde = { version = "1", features = ["derive"] }`, `serde_json = "1"`), `crates/sim/src/lib.rs`, `crates/sim/src/scheduler.rs`, `crates/sim/src/storage_model.rs` (`KeyClass` helper)
- Create: `crates/sim/src/stepping/mod.rs`, `crates/sim/src/stepping/event.rs`
- Test: `crates/sim/tests/harness_test.rs`, `crates/sim/tests/golden_test.rs`

**Interfaces:**
- Produces (in `stepping::event`, re-exported from `stepping`):
  - `pub const SCHEMA_VERSION: u32 = 1`.
  - `Event` and the helper enums `StartCause`, `ReqOp`, `KeyClass`, `FaultName`, `ReplyResult`, `AckOutcome`, `CheckPoint`, `QuiesceReason`, all exactly as in the spec's contract, with `#[derive(Debug, Clone, PartialEq, Serialize)]` and `#[serde(tag = "kind", rename_all = "snake_case")]` on `Event` (`tag = "result"` on `ReplyResult`).
  - `pub struct Step { pub n: u64, pub sim_step: u64, pub now_us: u64, pub events: Vec<Event> }` (`Serialize`).
- On `Sim` (all `pub(crate)`): `set_recording(&mut self, on: bool)`; `take_events(&mut self) -> Vec<Event>`.
- In `storage_model.rs`: `pub(crate) fn classify(key: &Key) -> (KeyClass, Option<u64>)`, using `keys::parse_number` and the `/epoch/`, `/log/`, `/ckpt/`, `/blob/` segments.
- In `faults.rs`: `impl From<Fault> for FaultName`.

The scheduler emits these events (Run emits the rest in Task 5):
- `owner_started`: in `start_owner`, with a `StartCause` passed by each caller: initial (constructor), zombie (`StartOwner`), restart, pause_replacement. Final is passed by Run.
- `submitted`: when a `Submit` is delivered to a target. `resubmit` is true when the tag came from `resubmit` or `resume` (keep a `BTreeSet<ClientTag>` of those).
- `lost`.
- `resubmit_scheduled`.
- `request_sent`: in `process_outputs`. `forced: false` until Task 8.
- `reply`: in `dispatch`'s `StorageDone`, before the generation check. `created` is the existing `created` computation; `delivered` is whether the generation is current.
- `timer_fired`: `delivered` likewise.
- `held`.
- `acked`.
- `closed`.
- `checkpoint_skipped`: from `Output::Notice`.
- `crashed`: `forced: false`.
- `paused`: `forced: false`.
- `resumed`.
- `invariant_broken`: `at: per_step`, in `observe` when it stores the first violation.

Every push goes through one `fn emit(&mut self, e: impl FnOnce() -> Event)` that does nothing when recording is off, so sweeps build no events.

- [ ] **Step 1: Write failing tests** in `harness_test.rs` (recording on, `Mock` owner, `cfg(1, 1, FaultRates::none())`):
  - `events_for_one_submission`: the kinds, in order, over the whole run are `owner_started`, `submitted`, `request_sent`, `reply` (delivered, `created: true`), `acked`.
  - `crash_loses_open_submission_and_drops_reply`: as `stale_completion_after_crash_…`. Call `sim.crash(0, …)` (it records `crashed`), then the reply event has `delivered: false, created: true`.
- [ ] **Step 2: Add to `golden_test.rs`** `fingerprints_unchanged_with_recording`: for the first 8 runs of `runs()`, a `Sim` built like `simulate` but with `set_recording(true)` gives the golden fingerprint. Until Task 5 exists, build it through a `pub(crate)`-free path: add `#[doc(hidden)] pub fn simulate_recording(cfg, owner) -> RealRun` in `real.rs`, which Task 5 deletes.
- [ ] **Step 3: Run** the two test files. Expected: compile errors.
- [ ] **Step 4: Implement** the types and the emission points above. `op_id` is rendered as 32 lowercase hex chars by a `pub(crate) fn hex(bytes: &[u8]) -> String` in `event.rs`.
- [ ] **Step 5: Run** `cargo test -p cambiumdb-sim` and the wasm32 library build. Expected: PASS, golden unchanged.
- [ ] **Step 6: Commit:** "sim: record per-step events in the scheduler".

### Task 5: `Run` lifecycle; `simulate` through it

**Files:**
- Modify: `crates/core/src/owner/mod.rs` (`pub fn epoch(&self) -> Epoch`), `crates/sim/src/stepping/mod.rs`, `crates/sim/src/real.rs`, `crates/sim/src/scheduler.rs`, `crates/sim/src/lib.rs`
- Create: `crates/sim/src/scenario.rs` (only the `Scenario` struct for now)
- Create: `crates/sim/tests/stepping_test.rs`

**Interfaces:**
- Produces:
  - `pub struct Scenario { pub cfg: SimConfig, pub owner: OwnerConfig, pub overrides: Vec<Override> }`; `Override` is an empty enum placeholder until Task 7; `Scenario::plain(cfg, owner) -> Scenario`.
  - `pub struct Run`; `Run::new(scenario: Scenario) -> Run` (events on); `step(&mut self) -> Option<Step>`; `finish(self) -> RealRun`.
  - `pub(crate) fn Run::quiet(scenario) -> Run` (events off).
  - `RealRun` gains `pub overrides: Vec<OverrideStatus>` (empty until Task 8). Create `stepping/snapshot.rs` now holding only `OverrideStatus` and `OverrideState` with the spec's fields; Task 6 adds the rest.
  - `pub fn simulate(cfg, owner) -> RealRun` = `Run::quiet(Scenario::plain(cfg, owner)).finish()`.
  - `pub(crate) fn check_parts(sim, report, instances, final_owner, final_start) -> Result<(), InvariantViolation>`, extracted from `RealRun::check`, which now calls it.
- Delete `simulate_recording` (Task 4) and point its test at `Run::new`.

Lifecycle (spec §3):
- Stages: `Main → Final → Finished → Done`.
- `step()` in Main: if `sim.advance()`, emit the phase diffs and return the step. Otherwise do `simulate()`'s middle: set both rates to 0, record `final_start = sim.now()`, then `start_owner` with cause `final`. Emit `quiesced`: its reason is `violation` if `sim` has one, else `step_cap` if the queue is non-empty, else `drained`. Go to Final and return that step.
- Final: `advance()`; when it returns false, set `report = sim.report()`, run `check_parts`, and emit `invariant_broken { at: end }` on error, then `finished { ok, hit_step_cap }`. Go to Done.
- Done: `None`.
- Phase diffs: after each step, for each slot with a machine, compare `(phase_name(), epoch())` with the cached pair and emit `phase_changed` on a change. The cache starts at the phase seen when the slot started.
- `Step.n` counts from 1. `sim_step` is the scheduler's steps; `now_us` is `sim.now()`.

`finish()`: `set_recording(false)`, step until `None`, build `RealRun`.

- [ ] **Step 1: Write failing tests** in `stepping_test.rs`:
  - `stepping_to_end_equals_simulate`: for seeds 0..6 in standard and zombie (`s3_standard`), step `Run::new` until `None`, keeping the last `Step`. Then `finish()`. `fingerprint` equals `simulate(…)`'s and the golden line for that label (reuse the golden file by label).
  - `partial_then_finish_equals_simulate`: step 100 times, then `finish()`, gives the same fingerprint.
  - `none_is_sticky`: after `None`, five more `step()` calls return `None`.
  - `stages_in_order`: exactly one `quiesced`, then at least one `owner_started{cause: final}` in the same step, then exactly one `finished` in the last step; `n` strictly increases by 1.
  - `violation_still_finishes`: with `cambiumdb_core::mutation::set(Some(Mutation::AckBeforeDurable))`, find (loop seeds 0..50) a seed where `simulate(…).report.violation` is `Some`. Stepping it shows `invariant_broken{at: per_step}`, then `quiesced{reason: violation}`, then `finished{ok: false}`, and the fingerprint equals `simulate`'s. Reset the mutation with `mutation::set(None)` at the end.
  - `phase_changes_reach_serving`: for seed 1, slot 0's `phase_changed` events go `claim_epoch → …` and include a transition to `serving`.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim --test stepping_test`. Expected: compile errors.
- [ ] **Step 3: Implement** as above.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim` (corpus, golden, mutation tests all go through `simulate`). Expected: all PASS, golden unchanged.
- [ ] **Step 5: Commit:** "sim: Run steps simulate()'s phases; simulate is Run finished".

### Task 6: Snapshot

**Files:**
- Create: `crates/sim/src/stepping/snapshot.rs`
- Modify: `crates/sim/src/stepping/mod.rs`, `crates/sim/src/scheduler.rs`
- Test: `crates/sim/tests/stepping_test.rs`

**Interfaces:**
- Produces: `Run::snapshot(&self) -> Snapshot`, and the types `Snapshot`, `Stage`, `OwnerView`, `OwnerStatus`, `LogSlot`, `CheckpointView`, `InflightView`, `AckSummary`, `InvariantStatus`, `Violation { id: u8, detail: String }`, `EndCheck`, `OverrideStatus`, `OverrideState`. Field names are exactly the spec's; all derive `Debug, Clone, PartialEq, Serialize`.
- On `Sim`, all `pub(crate)`:
  - `slot_view(&self, owner) -> SlotView { generation, closed, open: usize, inflight: u32, paused_until: Option<Instant>, live_machine: bool }`.
  - `pending_requests(&self) -> Vec<PendingRequest { owner, req, request: &StorageRequest, issued: Instant, due: Instant, stale: bool, fault: Fault, forced: bool }>`, collected from the queue's `StorageDone` entries and sorted by `(time, seq)`.
  - `violation(&self) -> Option<&InvariantViolation>`.
  - `lost_count(&self) -> usize`.

`Run` keeps:
- `log: Vec<LogSlot>`, appended when a `reply` event has `created: true` and class `log`. Decode with `decode_segment(&storage.objects()[key])` once. If it fails to decode, skip it; the checker reports that. Map the writer to a slot by looking `writer.instance` up in `instances`. `fence` is `entries.is_empty()`.
- The ack counters and a ring of the last 20 `acked` events.
- `last_phase: Vec<String>`, so crashed slots keep a phase.

This bookkeeping is driven by events, so it runs only with events on. `Run::snapshot`'s doc says it is meaningful only on a `Run::new` session; a quiet `Run` is never exposed (`quiet` is `pub(crate)`).

- [ ] **Step 1: Write failing tests** in `stepping_test.rs`:
  - `snapshot_every_step_changes_nothing`: for seeds 0..4 standard and zombie, take a snapshot after every step. The fingerprint equals the golden one.
  - `snapshot_agrees_with_storage`: at the end of seed 3, the `log` segments are exactly the numbers of the `log/` keys in storage, ascending; `checkpoints` matches the `ckpt/` keys, with `damaged` matching `storage.corrupted()`. `acks.committed + conflict + not_committed + unknown == report.acks.len()`.
  - `inflight_matches_slots`: after every step of seed 2, for each owner `i`, `owners[i].inflight == inflight.iter().filter(|r| r.owner == i).count()`. The slot counter includes stale requests, since `dispatch` decrements it on every `StorageDone`, so stale entries are counted too.
  - `crashed_owner_keeps_last_phase`: in a seed with `crashes > 0`, the crashed slot has `status: crashed` and a non-empty `phase`.
- [ ] **Step 2: Run.** Expected: compile errors.
- [ ] **Step 3: Implement.** Record the snapshot's cost in the doc comment on `Run::snapshot`: O(owners + log segments + in-flight + 20), no decoding.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim`. Expected: PASS.
- [ ] **Step 5: Commit:** "sim: Run::snapshot, a plain drawable view".

### Task 7: Scenario JSON

**Files:**
- Modify: `crates/sim/src/scenario.rs`, `crates/sim/src/lib.rs`
- Create: `crates/sim/tests/scenario_test.rs`, `crates/sim/tests/scenarios/` (example files used by tests and docs)

**Interfaces:**
- Produces:
  - `Scenario::from_json(text: &str) -> Result<Scenario, String>`; `Scenario::with_seed(&self, seed: u64) -> Scenario`.
  - `pub enum Override { Request { matcher: RequestMatch, force: ForcedFault }, Action { when: Trigger, action: Action } }`.
  - `pub enum RequestMatch { Req { owner: usize, req: u64 }, Nth { owner: Option<usize>, class: KeyClass, op: ReqOp, nth: u32 } }`.
  - `pub enum ForcedFault { None, LandsButAmbiguous, AmbiguousNotLanded, Transient, Stall { stall_us: u64 }, CorruptCheckpoint { byte: u64 } }`.
  - `pub enum Trigger { Step(u64), Phase { owner: usize, is: String } }`; `pub enum Action { Crash { owner: usize }, Pause { owner: usize, for_us: u64 } }`.
- The JSON shape is the spec's §6 example. Parse it into private `serde::Deserialize` structs with `#[serde(deny_unknown_fields)]`, then convert. `schema` must be 1.
- Flat `run` defaults come from `real::sim_config(seed, latency, zombie, profile)` and `profile.owner_config()`. Latency names are those of `genome::Latency::parse`, profile names those of `FaultProfile::parse`. The `genome` form uses `Genome::parse(text)?.to_config()`. Default `stall_us` is 31_000_000, default `byte` 0.
- A phase name must be one of `claim_epoch`, `load_checkpoint`, `probe_tail`, `write_fence`, `serving`, `closed`.

- [ ] **Step 1: Write failing tests** in `scenario_test.rs`:
  - `seed_only_equals_replay_seed`: `{"schema":1,"run":{"seed":42}}` gives `cfg == sim_config(42, s3_standard, false, Standard)` (compare field by field via `Debug`) and the standard owner config.
  - `genome_form_equals_genome`: the text of `corpus/0003.genome` embedded gives `Genome::parse(..).to_config()`.
  - `field_overrides_apply`: `"ops": 12, "crash_rate": 0.0` change only those fields.
  - `rejects`: each of these yields `Err` containing the quoted word:
    - an unknown top-level field ("unknown field");
    - no `seed` ("seed");
    - `genome` together with `seed` ("genome");
    - `"force": "explode"` ("explode");
    - `{"owner":0,"req":1,"class":"log"}` ("unknown field" or "req");
    - `"schema": 2` ("schema");
    - `"is": "fencing"` ("fencing").
  - `example_files_parse`: every file in `tests/scenarios/*.json` parses. Ship `ambiguous-put.json`, `corrupt-checkpoint.json` and `pause-before-fence.json`, each with `ops` ≤ 20 and both rates 0, as worked examples for the README.
- [ ] **Step 2: Run.** Expected: compile errors.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim --test scenario_test`. Expected: PASS.
- [ ] **Step 5: Commit:** "sim: scenario files (seed or genome, plus overrides)".

### Task 8: Forced request faults

**Files:**
- Modify: `crates/sim/src/storage_model.rs` (`Issued` gains `base_latency_us`), `crates/sim/src/scheduler.rs`, `crates/sim/src/stepping/mod.rs`
- Test: `crates/sim/tests/scenario_test.rs`

**Interfaces:**
- Consumes: Task 7's `RequestMatch`, `ForcedFault`; Task 6's `OverrideStatus`.
- Produces:
  - `Sim::set_request_overrides(&mut self, v: Vec<(usize, RequestMatch, ForcedFault)>)` (`pub(crate)`; the `usize` is the scenario index).
  - `Sim::override_status(&self) -> …`. Store the per-index status in `Sim`, since the match happens there; `Run` merges request statuses with its own action statuses into `Vec<OverrideStatus>`.
- `StorageModel::issue` makes exactly the draws it makes today and returns `Issued { latency_us, base_latency_us, fault }`.
- `process_outputs`:
  1. After `issue`, count the request in a per-`(slot, class, op)` counter and a global `(class, op)` counter.
  2. Find the first pending override that matches.
  3. If the forced fault is applicable, set `fault` and the latency (`base_latency_us + stall_us` for stall, `base_latency_us` otherwise). Mark it `applied { sim_step }`, emit `override_applied`, and set `forced: true` on the request (carried in `StorageDone` so in-flight views see it).
  4. Otherwise mark it `inapplicable { sim_step, why }`.
  - Applicable means: `lands_but_ambiguous` and `ambiguous_not_landed` only on puts; `corrupt_checkpoint` only on a `ckpt` put. A corrupt checkpoint's `pick` is `byte`.

- [ ] **Step 1: Write failing tests** (all use a seed-only scenario with `ops: 20`, both rates 0, `fault_rates` all 0):
  - `forced_ambiguous_landed`: override `{owner:0, class:log, op:put, nth:0}` → `lands_but_ambiguous`. The matching `reply` has `result: ambiguous{landed:true}, created: true`. The status is `applied`. The invariants hold (`finish().check()`).
  - `forced_ambiguous_not_landed`, `forced_transient`: the reply results are `ambiguous{landed:false}` and `transient`.
  - `forced_stall_past_deadline`: on the first log put, `stall` with the default. The run contains an `acked` with `outcome: unknown`.
  - `forced_corrupt_checkpoint`: with `faults: "checkpoint-damage"` and its rate set to 0 through `fault_rates`, `{class:ckpt, op:put, nth:0}` → `corrupt_checkpoint`. `storage.corrupted()` has one key, and the snapshot's checkpoint shows `damaged: true`.
  - `forced_on_wrong_kind_is_inapplicable`: `lands_but_ambiguous` on `{class:epoch, op:list, nth:0}` gives status `inapplicable`; with `nth: 9999`, the status stays `pending`.
  - `draws_do_not_move`: run the same scenario with and without an override on `{owner:0, req:R}`, where R is the first log put of the unforced run. Compare the `request_sent` events strictly before the forced one: identical. Also compare the forced request's `due_us - issued`: equal to the unforced one for any `force` other than `stall`.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim`. Expected: PASS, golden unchanged (no overrides there).
- [ ] **Step 5: Commit:** "sim: scenarios can force a request's fault without moving any draw".

### Task 9: Forced crashes and pauses

**Files:**
- Modify: `crates/sim/src/scheduler.rs`, `crates/sim/src/stepping/mod.rs`
- Test: `crates/sim/tests/scenario_test.rs`

**Interfaces:**
- Produces, all `pub(crate)`:
  - `Sim::force_crash(&mut self, owner) -> Result<(), &'static str>`: crashes and starts a replacement (cause `restart`), emitting `crashed{forced:true}`; errors with `"not live"` if the slot has no machine or is closed.
  - `Sim::force_pause(&mut self, owner, for_us) -> Result<(), &'static str>`: any live, unpaused slot; sets `paused_until`, schedules `Resume`, starts a replacement (cause `pause_replacement`), emits `paused{forced:true}`. No idleness check, no RNG draw for the duration.
- `Run`, after each Main or Final step (after `advance()` and its draws), evaluates the pending action overrides in list order. Phase triggers use the same phase cache as the phase diffs. A fired action marks `applied` or `inapplicable`; the events go into the same `Step`.

- [ ] **Step 1: Write failing tests:**
  - `forced_crash_at_step`: `{when:{step:30}, crash:{owner:0}}`. The step with `sim_step == 30` contains `crashed{owner:0, forced:true}` and `owner_started{cause:restart}`; the invariants hold.
  - `forced_pause_with_inflight_holds_replies`: `{when:{phase:{owner:0,is:"serving"}}, pause:{owner:0, for_us:20000000}}`, with a seed where slot 0 has requests in flight at that step (assert it from the snapshot before relying on it). Then: `held{owner:0}` events, later `resumed{owner:0}`, and the invariants hold.
  - `action_on_dead_owner_inapplicable`: crash owner 0 at step 10 and again at step 20 → the second is `inapplicable`.
  - `scenario_runs_are_reproducible`: running `pause-before-fence.json` twice gives identical fingerprints and identical `Vec<Step>`.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim`. Expected: PASS.
- [ ] **Step 5: Commit:** "sim: scenarios can crash or pause an owner at a step or phase".

### Task 10: JSON output, `run_until`, golden event stream

**Files:**
- Modify: `crates/sim/src/stepping/mod.rs`
- Create: `crates/sim/tests/golden/events-seed42.txt`
- Modify: `crates/sim/tests/golden_test.rs`

**Interfaces:**
- Produces:
  - `Step::to_json(&self) -> String` and `Snapshot::to_json(&self) -> String` (`serde_json::to_string`).
  - `pub enum Stop { Step(u64), TimeUs(u64), Event(String) }` with `Stop::from_json(&str) -> Result<Stop, String>`, accepting `{"step":n}`, `{"time_us":t}`, `{"event":"kind"}`.
  - `Run::run_until(&mut self, stop: &Stop, budget: u64) -> (StopReason, Option<Step>)` where `StopReason` is `Condition | Finished | Budget` (serialised lowercase). It returns the last step taken, and doesn't serialise anything.
- `Stop::Event(kind)` matches the serde tag name. Validate it against the list of tags; an unknown kind is an `Err`.

- [ ] **Step 1: Write failing tests** in `golden_test.rs`:
  - `event_stream_matches_golden`: `Run::new(Scenario::from_json(r#"{"schema":1,"run":{"seed":42}}"#))`, stepped to the end. Hash every `step.to_json()` plus a `\n` with FNV-1a, alongside the step count and the final snapshot's JSON length, and compare with `include_str!("golden/events-seed42.txt")`. Bless with `CAMBIUMDB_BLESS=1` as in Task 1. This fixture is new, so blessing it here is expected.
  - `json_field_names`: the first step's JSON contains `"kind":"owner_started"`, `"cause":"initial"`, `"n":1`, `"sim_step"`, `"now_us"`; a snapshot contains `"schema":1`, `"owners"`, `"log"`, `"inflight"`, `"acks"`, `"invariants"`, `"overrides"`.
  - `run_until_each_stop`: `Step(50)` stops with `n == 50`; `Event("crashed")` on a seed with crashes stops at a step containing one; `TimeUs(u64::MAX)` returns `Finished`; `budget: 10` returns `Budget` with `n == 10`.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement**, then bless `events-seed42.txt` once.
- [ ] **Step 4: Run** twice without bless. Expected: PASS both times, and `fingerprints.txt` unchanged.
- [ ] **Step 5: Commit:** "sim: JSON steps and snapshots, run_until, golden event stream".

### Task 11: CLI `replay --scenario` and `find`

**Files:**
- Modify: `crates/sim/src/main.rs`, `crates/sim/src/coverage.rs` (`parse_want`)
- Test: `crates/sim/tests/cli_test.rs` (create; runs the binary via `env!("CARGO_BIN_EXE_cambiumdb-sim")`)

**Interfaces:**
- Consumes: `Scenario::from_json`, `Scenario::with_seed`, `RealRun.overrides`, `RealRun::coverage`.
- Produces:
  - `replay --scenario FILE [--trace]`, which rejects `--seed`, `--genome`, `--profile`, `--faults` and `--zombie`, as `--genome` does.
  - `find --scenario FILE --seeds A..B --want ITEM[,ITEM…] [--jobs N] [--max M]` (default jobs 4, max 20).
  - `pub fn parse_want(s: &str) -> Result<Want, String>`, where `Want` is `Item(Item) | Pair(Transition, Transition)`. Match against `Item::all()` by `Display`; a pair is `A>B`.

`replay --scenario` prints what `replay` prints, plus one line per override: `override N: applied at step S` / `inapplicable at step S: why` / `pending (never matched)`. It exits 1 if the invariants fail or any override is not applied.

`find` uses the same thread pattern as `run`. A seed matches if every override is applied, every want has a nonzero count (`coverage.count`/`pair`), and `check()` is Ok. It prints `seed S: steps N`, sorted by seed, at most `--max`, then `found K of B-A seeds`. It exits 1 if K is 0.

- [ ] **Step 1: Write failing tests** in `cli_test.rs`:
  - `replay_scenario_matches_wasm_path`: `replay --scenario tests/scenarios/ambiguous-put.json` exits 0 and prints `override 0: applied`. Its `steps N` line equals `Run::new(from_json(same file)).finish().report.steps`.
  - `replay_scenario_rejects_seed`: adding `--seed 1` exits nonzero with a message naming `--seed`.
  - `find_reaches_want`: `find --scenario tests/scenarios/ambiguous-put.json --seeds 0..40 --want outcome:Committed --max 3` prints 3 `seed` lines.
  - `parse_want` unit cases: `T21`, `slot:OlderWhileFencing`, `outcome:Unknown` and `T20>T21` parse; `T99` and `T20>` fail.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.** Update the `//!` usage block at the top of `main.rs`.
- [ ] **Step 4: Run** `cargo test -p cambiumdb-sim`. Expected: PASS.
- [ ] **Step 5: Commit:** "sim: replay --scenario and find".

### Task 12: `crates/wasm` shim and CI build

**Files:**
- Create: `crates/wasm/Cargo.toml`, `crates/wasm/src/lib.rs`, `crates/wasm/README.md`
- Modify: root `Cargo.toml` (`members`), `.github/workflows/ci.yml` (`wasm` job), `.gitignore` (`crates/wasm/pkg/`)

**Interfaces:**
- Consumes: `Run`, `Scenario::from_json`, `Stop::from_json`, `Step::to_json`, `Snapshot::to_json`, `SCHEMA_VERSION`.
- Produces (JS names as in the spec §8): `#[wasm_bindgen] pub struct SimSession`, with a constructor `new(scenario_json: &str) -> Result<SimSession, JsError>`, `step() -> Option<String>`, `step_n(n: u32) -> String`, `run_until(stop_json: &str, budget: u32) -> Result<String, JsError>` and `snapshot() -> String`, plus a free `schema_version() -> u32`.
- Each method is a one-line call to a plain function in the same file: `session_new(&str) -> Result<Run, String>`, `steps_json(&mut Run, n) -> String`, `run_until_json(&mut Run, &str, u32) -> Result<String, String>`. Native tests call those, because building a `JsError` panics off wasm.
- `Cargo.toml`: name `cambiumdb-wasm`, `publish = false`, `license = "MIT OR Apache-2.0"`, `crate-type = ["cdylib", "rlib"]`, deps `cambiumdb-sim` (path) and `wasm-bindgen = "=<version cargo resolves today>"`. Set `[package.metadata.wasm-pack.profile.release] wasm-opt = false` so the build doesn't depend on a downloaded binaryen.

- [ ] **Step 1: Write failing tests** in `crates/wasm/src/lib.rs` `#[cfg(test)]`:
  - `steps_json_is_array`: `steps_json(&mut run, 5)` parses as a JSON array of 5 objects with `"n"` 1..=5.
  - `session_new_error_is_message`: a bad scenario gives `Err` containing "unknown field".
  - `run_until_json_finished`: `{"time_us":18446744073709551615}` gives `"stopped":"finished"`.
  - `same_as_simulate`: for `{"schema":1,"run":{"seed":7}}`, finish via `steps_json` in chunks of 100 until empty, then compare the last snapshot's `acks` totals with `simulate(sim_config(7, …))`'s report.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-wasm`. Expected: FAIL.
- [ ] **Step 3: Implement.** Add to the CI `wasm` job: `cargo build -p cambiumdb-wasm --target wasm32-unknown-unknown --release`.
- [ ] **Step 4: Verify.** `cargo test -p cambiumdb-wasm` passes; `cargo build -p cambiumdb-wasm --target wasm32-unknown-unknown --release` succeeds. If `wasm-pack` is installed locally, `wasm-pack build crates/wasm --target web` writes `crates/wasm/pkg/cambiumdb_wasm.js`; otherwise note that it was not run.
- [ ] **Step 5: README** (`crates/wasm/README.md`):
  - the JS API with a 15-line usage example (`import init, { SimSession } from …`, `await init()`, a loop over `step()`);
  - the scenario format, linking the spec and `crates/sim/tests/scenarios/`;
  - the schema version rule;
  - both ways to consume it: local `wasm-pack build crates/wasm --target web`, and the release tarball via `npm install https://github.com/EandrewJones/cambiumdb/releases/download/wasm-vX.Y.Z/cambiumdb-wasm-X.Y.Z.tgz`, with why it isn't on GitHub Packages.
- [ ] **Step 6: Commit:** "wasm: SimSession shim over the stepping API; build in CI".

### Task 13: wasm determinism job (wasip1 + wasmtime)

**Files:**
- Modify: `.github/workflows/ci.yml` (new job `wasm-determinism`), `crates/sim/tests/golden_test.rs` (only if something must be gated)

- [ ] **Step 1: Make the golden tests wasip1-safe.** Bless writes only under `#[cfg(not(target_os = "wasi"))]`; everything else is `include_str!` already. Locally, if `wasmtime` is available: `rustup target add wasm32-wasip1` and `CARGO_TARGET_WASM32_WASIP1_RUNNER=wasmtime cargo test -p cambiumdb-sim --profile sweep --target wasm32-wasip1 --test golden_test`. Expected: PASS. If wasmtime is not available locally, say so in the task report; CI is the check.
- [ ] **Step 2: Add the CI job:** checkout; `dtolnay/rust-toolchain@1.94.0` with `targets: wasm32-wasip1`; `Swatinem/rust-cache@v2`; `bytecodealliance/actions/wasmtime/setup@v1`; then the command above with `CARGO_TARGET_WASM32_WASIP1_RUNNER: wasmtime` in `env`.
- [ ] **Step 3: Commit:** "ci: run the golden fingerprint and event-stream tests on wasm32-wasip1".

### Task 14: Release workflow, docs, final verification

**Files:**
- Create: `.github/workflows/wasm-release.yml`
- Modify: `crates/sim/README.md`, `ARCHITECTURE.md` (crate table and CI paragraph)

- [ ] **Step 1: The workflow.**
  - Trigger: `on: push: tags: ['wasm-v*']`, with `permissions: contents: write`.
  - Steps: checkout; toolchain 1.94.0 with the `wasm32-unknown-unknown` target; `cargo install wasm-pack --version 0.13.1 --locked`.
  - Check that `${GITHUB_REF_NAME#wasm-v}` equals the `version` in `crates/wasm/Cargo.toml`, failing otherwise.
  - Then `wasm-pack build crates/wasm --target web --release`, then `wasm-pack pack crates/wasm/pkg`, then `gh release create "$GITHUB_REF_NAME" crates/wasm/pkg/*.tgz --title "$GITHUB_REF_NAME" --notes "Browser build of the CambiumDB simulator (schema $(…))"` with `GH_TOKEN: ${{ github.token }}`.
  - Validate with `actionlint` if available; otherwise state that it is unvalidated until the first tag.
- [ ] **Step 2: Docs.**
  - `crates/sim/README.md`: a "Stepping and scenarios" section covering `Run`, the event and snapshot contract (pointing at the spec and the doc comments), the scenario format with the three example files, `replay --scenario`, `find`, how to pick a seed (`find`, the corpus genomes via `"run":{"genome":…}`, `search`), and that `libm` keeps float math target-independent.
  - `ARCHITECTURE.md`: a `cambiumdb-wasm` row in the crate table, plus the wasm-determinism job and the release workflow in the CI paragraph.
- [ ] **Step 3: Final verification.**
  - Re-run Task 1's three sweeps into `target/after-*.txt`; `diff <(grep -v wall target/baseline-std.txt) <(grep -v wall target/after-std.txt)`, and the same for zombie and ckpt. Expected: no differences.
  - `cargo test --workspace --exclude cambiumdb-server`. Expected: PASS.
  - `cargo clippy --workspace --all-targets -- -D warnings`. Expected: PASS.
  - `git diff main -- crates/sim/tests/golden/fingerprints.txt` shows only Task 1's addition.
- [ ] **Step 4: Commit:** "docs and release workflow for the wasm simulator".
