# Verification Slice Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure and widen what the simulator verifies: transition coverage, property tests, mutation testing, bounded model checking of the real owner, and a coverage-guided seed search.

**Architecture:** The sans-IO core counts its own state-machine transitions behind a `coverage` feature. The simulator aggregates those counts, gates sweeps on them, and uses transition pairs to steer a genome search. Property tests and `cargo-mutants` harden the pure code. A new `crates/check` drives the real `Owner` (made `Clone + Hash + Eq`) under Stateright.

**Tech Stack:** Rust 1.94 workspace; proptest 1.12; stateright 0.31; cargo-mutants 27.1; GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-03-verification-slice-design.md` (issue #7). The T1–T25 triggers are listed in Task 2.

## Global Constraints

- CPU budget: 4 cores (`--jobs 4`, `CARGO_BUILD_JOBS=4`, mutants `-j` sized so total threads ≤ 4).
- `cambiumdb-core` stays sans-IO, deterministic (no clock, no hash-order iteration, no threads) and builds for `wasm32-unknown-unknown`. The `cambiumdb-sim` **library** also builds for wasm32; only `crates/sim/src/main.rs` may use threads, files or the wall clock.
- Every failure is reproducible from a seed or a corpus entry.
- The repo is public: nothing committed contains AWS account details, credentials or bucket names.
- No production users: change core types freely; no compatibility shims.
- Property tests together: under 60 s in a debug `cargo test` with 4 test threads.
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- `cargo fmt`, and `cargo clippy --workspace --all-targets -- -D warnings` (also with `--all-features`) pass after every task.

## Review Focus

1. Coverage from crashed, paused and replaced owners must be counted, not only the owners live at the end (test in Task 3).
2. A short sweep (few seeds) must not fail the coverage gate spuriously; it prints the table and says the gate was skipped (test in Task 3).
3. A cloned `Owner` must be fully independent of its original: driving one must not change the other (test in Task 8).
4. A malformed corpus file must give an error naming the file and line, not a panic (test in Task 10).
5. With the `coverage` feature off, the engine and the wasm32 builds must not change behaviour or pull in counting (check in Task 2).

---

### Task 1: wasm32 build guard in CI

**Files:**
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Add a `wasm` job** to `ci.yml`: checkout, `dtolnay/rust-toolchain@1.94.0` with `targets: wasm32-unknown-unknown`, `Swatinem/rust-cache@v2`, then:
  - `cargo build -p cambiumdb-core --target wasm32-unknown-unknown`
  - `cargo build -p cambiumdb-sim --lib --target wasm32-unknown-unknown`
- [ ] **Step 2: Verify locally**: both commands finish with no errors.
- [ ] **Step 3: Commit** `ci: build core and the sim library for wasm32`.

### Task 2: Transition coverage in the core

**Files:**
- Create: `crates/core/src/coverage.rs`
- Modify: `crates/core/src/lib.rs`, `crates/core/Cargo.toml` (feature `coverage = []`), `crates/core/src/owner/{mod,recovery,commit,resolve,checkpoint}.rs` (record calls), `crates/core/README.md`
- Test: `crates/core/tests/owner_coverage_test.rs` (with `required-features = ["coverage"]`, or the self dev-dependency enabling `coverage` alongside `test-support`)

**Interfaces:**
- Produces (all in `cambiumdb_core::coverage`):
  - `enum Transition { T1, …, T26 }` — `Copy, Ord, Hash, Debug`; `Transition::ALL: [Transition; 26]`; `fn describe(self) -> &'static str` (the trigger text below).
  - `enum SlotCase { Ours, Empty, Newer, OlderWhileFencing, OlderAfterFence, SameEpochOtherNonce, GetFailed }`; `SlotCase::ALL: [SlotCase; 7]`.
  - `enum OutcomeKind { Committed, Conflict, NotCommitted, Unknown }`; `OutcomeKind::ALL`; `fn of(o: &Outcome) -> OutcomeKind`.
  - `enum Item { Transition(Transition), SlotCase(SlotCase), Outcome(OutcomeKind) }` with `fn all() -> Vec<Item>` (transitions, then slot cases, then outcomes) and `Display` (`T7`, `slot:Ours`, `outcome:Unknown`).
  - `struct Coverage` — `Clone, Debug, Default`; `fn count(&self, item: Item) -> u64`; `fn pair(&self, from: Transition, to: Transition) -> u64`; `fn pairs(&self) -> impl Iterator<Item = ((Transition, Transition), u64)>` (nonzero only, sorted); `fn merge(&mut self, other: &Coverage)` (adds counts; does not merge the per-owner "last transition").
  - `Hash for Coverage` hashes nothing; `PartialEq` always returns `true`; `Eq`.
  - `Owner::coverage(&self) -> &Coverage`.
  - Crate-private recorders: `record(&mut self, t: Transition)` (also counts the pair `(last, t)` and sets `last`), `record_slot(&mut self, c: SlotCase)`, `record_outcome(&mut self, o: &Outcome)`. With the feature off each is an empty `#[inline]` body and `Coverage` holds no data.

Transitions (from the slice 1 walkthrough, with the hardening's changes):

| T | From → to | Trigger |
|---|---|---|
| T1 | ClaimEpoch → ClaimEpoch | epoch put → AlreadyExists; relist and claim the next |
| T2 | ClaimEpoch → LoadCheckpoint | epoch put → Created, or Ambiguous and a Get shows our instance |
| T3 | LoadCheckpoint → ProbeTail | a checkpoint loaded and verified, or none listed |
| T4 | ProbeTail → ProbeTail | a tail segment replayed (epoch ≤ ours, CRC and hash link ok) |
| T5 | ProbeTail → WriteFence | Get of the next slot → None: end of log; put the fence |
| T6 | ProbeTail → Closed | replayed segment has a higher epoch (Fenced), or CRC/hash link fails (Corrupt) |
| T7 | WriteFence → Idle | fence put → Created (or slot rule finds ours) |
| T8 | WriteFence → ResolvingSlot | fence put → AlreadyExists / Ambiguous / Transient |
| T9 | Idle → Batching | first submit |
| T10 | Batching → Batching | further submit |
| T11 | Batching → WritingBlobs | batch closes with content over the inline limit |
| T12 | Batching → SegmentInFlight | batch closes, no large content; segment put |
| T13 | WritingBlobs → WritingBlobs | blob put → Transient / Ambiguous; re-put |
| T14 | WritingBlobs → SegmentInFlight | every blob stored; segment put |
| T15 | SegmentInFlight → Batching | segment put → Created, ops waiting |
| T16 | SegmentInFlight → SegmentInFlight | submit while a segment is in flight |
| T17 | SegmentInFlight → ResolvingSlot | segment put → AlreadyExists / Ambiguous / Transient |
| T18 | ResolvingSlot → SegmentInFlight | slot Get → None; re-put identical bytes |
| T19 | ResolvingSlot → ResolvingSlot | the slot Get itself fails; retry |
| T20 | ResolvingSlot → Batching or Idle | slot Get → our writer token; ack as committed |
| T21 | ResolvingSlot → AbsorbZombie | slot Get → older epoch while writing our fence |
| T22 | AbsorbZombie → WriteFence | older segment replayed; retry fence one slot later |
| T23 | ResolvingSlot → Closed | newer epoch (Fenced); our epoch other nonce, or older epoch while serving (Corrupt) |
| T24 | any → Closed | a Permanent storage error (StoragePermanent), or a checkpoint `last_seq` mismatch (Corrupt) |
| T25 | SegmentInFlight → Idle | segment put → Created, nothing waiting |
| T26 | LoadCheckpoint → LoadCheckpoint or ProbeTail | a listed checkpoint is bad (missing, CRC, decode); fall back to an older one or an empty index (`Notice::CheckpointSkipped`) |

Record each transition at the one code site where the owner commits to it (not where a request is merely sent). Slot cases are recorded where the slot Get is classified (`classify_slot` / `on_slot_read`), `GetFailed` where the slot Get errors. Outcomes are recorded in `ack`.

- [ ] **Step 1: Write failing tests** in `owner_coverage_test.rs`, driving the owner with the existing helpers in `crates/core/tests/support`:
  - `clean_start_counts_recovery_transitions`: empty storage → `T2, T3, T5, T7` each count 1; `pair(T2, T3) == 1`, `pair(T3, T5) == 1`, `pair(T5, T7) == 1`; every other transition 0.
  - `one_op_counts_serving_transitions`: serving owner, one submit, window ends, put → Created: `T9`, `T12`, `T25` each 1; `count(Item::Outcome(Committed)) == 1`.
  - `lost_response_counts_slot_ours`: segment put → Ambiguous, slot Get returns our bytes: `T17` 1, `T20` 1, `count(Item::SlotCase(Ours)) == 1`.
  - `bad_checkpoint_counts_t26`: two listed checkpoints, newest corrupt: `T26` 1, then `T3` 1.
  - `merge_adds_counts_and_pairs`: two owners' coverage merged equals the sum per item and per pair.
  - `coverage_hash_and_eq_ignore_counts`: two `Coverage` values with different counts are `==` and hash equal (`std::hash::DefaultHasher`). (The owner-level version is Task 8's.)
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --features coverage --test owner_coverage_test`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** the module and the record calls. Store counts in `BTreeMap<Item, u64>` and pairs in `BTreeMap<(Transition, Transition), u64>` plus `last: Option<Transition>`, all under `#[cfg(feature = "coverage")]`.
- [ ] **Step 4: Run** the tests above (PASS), `cargo test -p cambiumdb-core` (feature off, PASS), `cargo build -p cambiumdb-engine` and `cargo build -p cambiumdb-core --target wasm32-unknown-unknown --features coverage` (both succeed).
- [ ] **Step 5: Document** the table in `crates/core/README.md` (one line per T, as above) and commit `core: count owner transitions, slot cases and outcomes (coverage feature)`.

### Task 3: Coverage in the simulator, and the sweep gate

**Files:**
- Create: `crates/sim/src/coverage.rs`
- Modify: `crates/sim/Cargo.toml` (core with `features = ["coverage"]`), `crates/sim/src/lib.rs`, `crates/sim/src/real.rs`, `crates/sim/src/main.rs`, `crates/sim/README.md`, `.github/workflows/ci.yml`, `ARCHITECTURE.md` (one line on coverage)
- Test: `crates/sim/tests/coverage_test.rs`

**Interfaces:**
- Consumes: Task 2's `Coverage`, `Item`, `Transition`.
- Produces:
  - `RealRun::coverage(&self) -> Coverage`: merge over `sim.dead_machines()` and every `sim.machine(i)` (live and paused).
  - `cambiumdb_sim::coverage::unreachable(zombie: bool, faults: FaultProfile) -> Vec<(Item, &'static str)>` — items the configuration cannot reach, each with its reason.
  - `cambiumdb_sim::coverage::gate(cov: &Coverage, zombie: bool, faults: FaultProfile) -> Vec<Item>` — expected items (all minus unreachable) with count 0.
  - `cambiumdb_sim::coverage::table(cov: &Coverage, zombie: bool, faults: FaultProfile) -> String` — one row per item: name, count, and `unreachable: <reason>` where listed; then `pairs: <n> distinct`.
  - `pub const GATE_MIN_SEEDS: u64 = 500;`
- `run` prints the table after the summary. With at least `GATE_MIN_SEEDS` seeds it exits 1 if `gate` is non-empty, listing the missing items; with fewer it prints `coverage gate skipped: fewer than 500 seeds`.

- [ ] **Step 1: Write failing tests** in `coverage_test.rs`:
  - `coverage_includes_crashed_owners`: find (by scanning seeds 0..200 with the standard profile) a run with `report.crashes > 0`; assert `run.coverage().count(Item::Transition(T2))` is greater than the number of owners alive at the end.
  - `sweep_reaches_every_expected_item`: seeds 0..500 for each of (standard, no zombie), (standard, zombie), (checkpoint-damage, no zombie): `gate(...)` is empty. Use `real::simulate` directly; run seeds on 4 threads with `std::thread::scope` (tests may use threads).
  - `unreachable_items_have_reasons`: every reason is non-empty, and no item is listed twice.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-sim --release --test coverage_test`. Expected: FAIL.
- [ ] **Step 3: Implement** aggregation, `table`, `gate`, and the `run` integration.
- [ ] **Step 4: Fill in reachability.** Run `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..2000` for the three configurations above. For each item with count 0, first try to reach it by adjusting the profile's fault rates or workload (`real::sim_config`, `real::*_faults`) without weakening existing tests; only if that fails, add it to `unreachable` with the reason (e.g. `T21 needs an older owner writing during our fence: zombie or pause only`). Record the final counts per configuration in `crates/sim/README.md`.
- [ ] **Step 5: Run** the tests (PASS) and `cargo test -p cambiumdb-sim` (PASS; existing mutation tests' thresholds still hold — if a fault-rate change moved their counts, update the `Measured:` comments, not the thresholds, unless a threshold now fails, in which case report it).
- [ ] **Step 6: CI.** In `ci.yml`'s `test` job add a step running the three sweeps (`--seeds 0..1000`, `--profile sweep`, `--jobs 4`).
- [ ] **Step 7: Commit** `sim: aggregate owner coverage, print it, and gate sweeps on it`.

### Task 4: Property tests — encoding

**Files:**
- Create: `crates/core/tests/support/arb.rs` (proptest strategies), `crates/core/tests/prop_encoding_test.rs`
- Modify: `crates/core/Cargo.toml` (dev-dependency `proptest = "1.12"`), `crates/core/tests/support/mod.rs`

**Interfaces:**
- Produces in `support::arb`: `fn op() -> impl Strategy<Value = Op>` (valid ops: 1–4 updates over a pool of 6 paths, requirements drawn from all three kinds, inline content 0–64 bytes, some metadata), `fn segment() -> impl Strategy<Value = Segment>` (committed and rejected entries, fence segments with no entries), `fn checkpoint() -> impl Strategy<Value = Checkpoint>`. Later tasks reuse them.

- [ ] **Step 1: Write the tests** (each a `proptest!` with default 256 cases unless noted):
  - `segment_round_trips`: `decode_segment(&encode_segment(&s)) == Ok(s_filled)` where `(_, s_filled) = encode_segment_filled(&s)`.
  - `checkpoint_round_trips`: `decode_checkpoint(&encode_checkpoint(&c)) == Ok(c)`.
  - `decode_never_panics_on_arbitrary_bytes`: `vec(any::<u8>(), 0..4096)` into both decoders; only `Ok`/`Err` (1024 cases).
  - `decode_never_panics_on_mutated_encodings`: encode a valid segment/checkpoint, then flip, truncate, or extend it at a random position; both decoders return without panicking, and a changed buffer never decodes to the original value.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test prop_encoding_test`. Expected: PASS, or a shrunk counterexample. A counterexample that is a real bug is fixed in the core (with a regression unit test in `encoding_test.rs`); report it in the commit message.
- [ ] **Step 3: Time** it: under 20 s in a debug build. Commit `core: property tests for encoding`.

### Task 5: Property tests — replay, requirements, conformance

**Files:**
- Create: `crates/core/tests/prop_model_test.rs`, `crates/core/tests/prop_conformance_test.rs`

**Interfaces:**
- Consumes: Task 4's `support::arb`.

- [ ] **Step 1: Write the tests:**
  - `replay_matches_naive_model`: generate 1–30 ops; build segments by applying each op through a naive model (`BTreeMap<Path, (version: Seq, live: bool, content)>`, three-state requirement table from the slice 1 spec: never written = version 0 not live; Put → live at seq; Delete → not live at seq) — an op whose requirements hold commits at the next seq, otherwise it is recorded rejected; chain the segments with `segment_hash`; then `replay(None, segments)` must succeed and its `Index` must agree with the model on `state(path)` for every pool path and on `last_seq`. Also replay from a checkpoint taken midway (`Index::to_checkpoint`) plus the remaining segments: same result.
  - `requirement_table`: for each path state (never written, live at v, deleted at v) and each `Requirement` (`Absent`, `Exists`, `VersionIs(x)` with x ∈ {0, v, v+1}), `check_requirement` agrees with the table.
  - `checker_agrees_with_reference`: generate random traces over 3 keys (puts with Created/AlreadyExists/Ambiguous/Transient, gets, lists, with consistent or deliberately inconsistent responses); a reference checker written in the test (per key: at most one Created; after Created, gets/lists that start later see it; an Ambiguous put either fully landed or not) must agree with `conformance::check` on pass/fail.
- [ ] **Step 2: Run** both files. Expected PASS (or fix real bugs as in Task 4).
- [ ] **Step 3: Check the budget**: `time cargo test -p cambiumdb-core -- --test-threads=4` for all `prop_*` tests together under 60 s debug. Reduce case counts if needed (state the final counts in each file's header comment).
- [ ] **Step 4: Commit** `core: property tests for replay, requirements and the conformance checker`.

### Task 6: Mutation testing setup

**Files:**
- Create: `.cargo/mutants.toml`, `crates/sim/tests/mutants_sweep_test.rs`, `.github/workflows/mutants.yml`
- Modify: `.github/workflows/ci.yml`, `.gitignore` (`mutants.out*/`)

**Interfaces:**
- `.cargo/mutants.toml`: `examine_globs = ["crates/core/src/**/*.rs"]`; test packages `cambiumdb-core` and `cambiumdb-sim` (`test_package` or the equivalent option in cargo-mutants 27.1); `exclude_re` entries each preceded by a `#` comment giving the reason (this file is the exclusions file); `timeout_multiplier` set so a hung mutant is cut off. Mutation-testing helper code (`src/mutation.rs`) and `coverage.rs` are excluded with that reason.
- `mutants_sweep_test.rs`: `mutant_sweep` runs 500 seeds total — 200 standard, 150 zombie, 150 checkpoint-damage — through `real::simulate` + `check()` on 4 threads, failing on the first violation with its seed and configuration. Marked `#[ignore]` so normal runs skip it; mutants runs it with `--include-ignored` via its test args. It must finish under 60 s in release.

- [ ] **Step 1: Install** `cargo install cargo-mutants --version 27.1.0 --locked`.
- [ ] **Step 2: Write** `mutants_sweep_test.rs` and run `cargo test -p cambiumdb-sim --release --test mutants_sweep_test -- --include-ignored`. Expected: PASS, time printed.
- [ ] **Step 3: Write** `.cargo/mutants.toml`; run `cargo mutants --list | wc -l` (non-zero, only core files) and `cargo mutants -j 2 --file crates/core/src/keys.rs` (completes; report kill count).
- [ ] **Step 4: CI.** In `ci.yml` add a `mutants-diff` job on `pull_request` only: fetch base, `git diff origin/${{ github.base_ref }}... > pr.diff`, `RUST_TEST_THREADS=2 cargo mutants --in-diff pr.diff -j 2` (2 jobs × 2 test threads = 4); upload `mutants.out` as an artifact. Create `mutants.yml`: `schedule: cron "0 6 * * 1"` plus `workflow_dispatch`, full `RUST_TEST_THREADS=2 cargo mutants -j 2`, artifact upload. Both fail on any surviving (missed) mutant, which is cargo-mutants' default exit code.
- [ ] **Step 5: Commit** `mutants: config, sweep test, PR and weekly jobs`.

### Task 7: First full mutation run and triage

**Files:**
- Create: `docs/design/measurements/2026-12-03-mutants-core.md`
- Modify: `.cargo/mutants.toml` (exclusions), core and sim tests as needed

- [ ] **Step 1: Run** `cargo mutants -j 2` in the background (it may take hours); keep `mutants.out/` locally.
- [ ] **Step 2: Triage every missed mutant in `owner/` and `encoding.rs`**: either add the smallest test that kills it (a unit test in `crates/core/tests/…` preferred; a sim assertion if only a run can show it), or add an `exclude_re` with a reason stating why it is equivalent. Survivors elsewhere in core get the same treatment if cheap; otherwise list them in the report as known gaps.
- [ ] **Step 3: Re-run** the affected files (`cargo mutants --file <f>`) until `owner/` and `encoding.rs` have no unexplained survivors.
- [ ] **Step 4: Write the report**: date, cargo-mutants version, command, total/caught/missed/timeout/unviable counts, kill rate, a table of exclusions with reasons, and remaining known gaps outside `owner/`/`encoding`.
- [ ] **Step 5: Commit** `mutants: first full run, tests for survivors, report`.

### Task 8: Owner is Clone + Hash + Eq

**Files:**
- Modify: `crates/core/src/{types,storage,index}.rs`, `crates/core/src/owner/{mod,state,checkpoint}.rs` (derives)
- Test: `crates/core/tests/owner_clone_test.rs`

**Interfaces:**
- Produces: `impl Clone + PartialEq + Eq + Hash for Owner` (derived through every contained type; `Coverage` contributes nothing, per Task 2).

- [ ] **Step 1: Write failing tests:**
  - `clone_is_independent`: start an owner, clone it, drive the clone through recovery to serving with a submit; the original's `phase_name()` and `poll()` outputs are unchanged and it can then be driven through the same inputs to an equal state.
  - `same_inputs_same_state_same_hash`: two owners built and driven with identical inputs are `==` and hash equal; after one more different input they are `!=`.
  - `coverage_does_not_split_states` (needs `coverage` feature): two equal owners whose coverage differs (one replayed an extra no-op `Tick`) still compare and hash equal — only if the extra tick leaves all other state identical; otherwise construct the difference via `merge` on a clone's coverage through a test-support hook.
- [ ] **Step 2: Run** `cargo test -p cambiumdb-core --test owner_clone_test`. Expected: FAIL (no impls).
- [ ] **Step 3: Add the derives.** Use derives only; no hand-written `Hash` except `Coverage`'s (Task 2). Collections are already ordered (`BTreeMap`, `VecDeque`), so hashing is deterministic.
- [ ] **Step 4: Run** the tests, the whole core suite, and the wasm32 build. Expected: PASS.
- [ ] **Step 5: Commit** `core: Owner and its state are Clone, Eq and Hash`.

### Task 9: Stateright model checking of the real owner

**Files:**
- Create: `crates/check/Cargo.toml` (`cambiumdb-check`, `publish = false`, deps: `cambiumdb-core`, `stateright = "0.31"`, `bytes`), `crates/check/src/lib.rs`, `crates/check/src/model.rs`, `crates/check/tests/check_test.rs`, `crates/check/README.md`
- Modify: root `Cargo.toml` (workspace member), `ARCHITECTURE.md` (crate list)

**Interfaces:**
- Consumes: Task 8's `Owner: Clone + Hash + Eq`.
- Produces:
  - `pub struct Bounds { pub owners: u8, pub slots: u64, pub ops: u8, pub crashes: u8, pub faults: u8 }` with `Bounds::ci()` (the bounds the test uses).
  - `pub struct OwnerModel { pub bounds: Bounds }` implementing `stateright::Model`.
  - State: owner slots (`Option<Owner>` plus each slot's acks and whether it has been told it is fenced), the storage map (`BTreeMap<Key, Bytes>`), outstanding requests per owner as `(ReqId, StorageRequest)`, a global abstract `now`, counters for submitted ops, crashes and injected faults.
  - Actions: `Submit { owner, op }` (from a fixed op list built from `bounds.ops`: two ops on overlapping paths, and op 0 resubmitted with the same `op_id`); `Respond { owner, req, kind }` where `kind ∈ {Normal, LandedAmbiguous, NotLandedAmbiguous, Transient}` (faults count against `bounds.faults`; puts follow create-only semantics; Normal means the honest answer); `Tick { owner }` (advance `now` to that owner's armed `WakeAt`, deliver `Input::Tick`); `Crash { owner }` then `Start { owner }` (fresh `Owner::new` with a deterministic instance id per start; counts against `bounds.crashes`). After each `handle`, drain `poll()` into the state.
  - `within_boundary`: no `log/` key above `bounds.slots`; counters within bounds.
  - Properties (`Property::always`), named exactly: `"committed acks are in the log once, at their seq"`, `"no two owners ack different ops at one seq"`, `"epochs never decrease along the log"`, `"fenced owners never ack Committed afterwards"`, `"one op_id commits at most once and its acks agree"`. Decode the log with `encoding::decode_segment` to evaluate them.
- `Bounds::ci()`: start at 2 owners, 3 slots, 2 ops + 1 resubmit, 1 crash, 2 faults; raise toward the spec's 3 owners / 4 slots while the exhaustive BFS stays under 5 minutes on 4 threads.

- [ ] **Step 1: Write the test** `check_test.rs`: `exhaustive_at_ci_bounds` runs `OwnerModel { bounds: Bounds::ci() }.checker().threads(4).spawn_bfs().join()`, asserts `is_done()` and that no property has a discovery (`assert_properties()`), and prints `unique_state_count()`. Add `catches_planted_bug`: with core's `mutation-testing` feature and `Mutation::AckBeforeDurable` on, the checker finds a counterexample for the first property (non-vacuity).
- [ ] **Step 2: Run** `cargo test -p cambiumdb-check --release`. Expected: FAIL (no model).
- [ ] **Step 3: Implement** the model. Keep owner configs small (short window, small batch cap) so state stays bounded.
- [ ] **Step 4: Run** until both tests pass; tune `Bounds::ci()` as described. If a real protocol bug is found, stop and report it with the counterexample path (do not weaken a property).
- [ ] **Step 5: Record** in `crates/check/README.md`: the bounds, unique and total state counts, wall time, and threads; what the model abstracts away (time, latency, list ordering).
- [ ] **Step 6: CI.** In `ci.yml` add `cargo test -p cambiumdb-check --release` to the `test` job (it is excluded from nothing; the existing workspace test step may already run it in debug — make that step exclude `cambiumdb-check` so it only runs once, in release).
- [ ] **Step 7: Commit** `check: exhaustive Stateright model of the real owner`.

### Task 10: Genome, guided search and corpus replay

**Files:**
- Create: `crates/sim/src/genome.rs`, `crates/sim/src/search.rs`, `crates/sim/tests/genome_test.rs`, `crates/sim/tests/corpus_test.rs`, `crates/sim/corpus/README.md`
- Modify: `crates/sim/src/lib.rs`, `crates/sim/src/main.rs` (`search` command), `crates/sim/README.md`

**Interfaces:**
- Consumes: Task 3's `RealRun::coverage`, `Coverage::pairs`.
- Produces:
  - `pub struct Genome { pub seed: u64, pub latency: Latency /* standard|express|seaweedfs */, pub faults: FaultRates, pub clients: u32, pub ops: u32, pub paths: u32, pub zombie: bool, pub crash_rate: f64, pub pause_rate: f64, pub large_content_rate: f64 }` (add workload knobs only if `workload.rs` supports them; otherwise leave them out).
  - `Genome::to_config(&self) -> (SimConfig, OwnerConfig)`; `Genome::random(rng) -> Genome`; `Genome::mutate(&self, rng) -> Genome` (change one or two fields, keeping rates in [0, 0.3] and counts within the standard profile's ranges ×2).
  - `Genome::to_text(&self) -> String` (one `key = value` per line, fixed key order) and `Genome::parse(text: &str) -> Result<Genome, String>` (error text names the line number and key).
  - `pub struct Search { … }` with `Search::new(search_seed: u64) -> Search`, `fn step(&mut self) -> StepResult` (run one genome: mutate a corpus member or draw a random one; keep it if it adds a transition pair not seen before; a failing genome is kept and reported), `fn corpus(&self) -> &[Genome]`, `fn pairs_seen(&self) -> usize`. Lives in the library, so no clock: the binary loops `step()` until its wall-clock budget ends.
  - CLI: `cambiumdb-sim search --secs N [--search-seed S] [--out DIR]` writes each kept genome to `DIR/<4-digit index>.genome` (default `crates/sim/corpus/`), prints pairs seen over time, and `--random-baseline` runs plain `sim_config` seeds 0.. for the same seconds and prints their pairs seen.

- [ ] **Step 1: Write failing tests** in `genome_test.rs`:
  - `text_round_trips`: `Genome::parse(&g.to_text()) == Ok(g)` for 100 random genomes.
  - `parse_error_names_line_and_key`: a file with `crash_rate = banana` on line 7 → `Err` containing `line 7` and `crash_rate`; a missing key and an unknown key are errors too. No panics.
  - `search_is_deterministic`: two `Search::new(1)` running 20 steps keep identical corpora.
  - `search_keeps_only_new_pairs`: every kept genome added at least one pair (track `pairs_seen` before/after).
- [ ] **Step 2: Write** `corpus_test.rs`: `corpus_replays_clean` loads every `crates/sim/corpus/*.genome`, runs it, and `check()`s it, failing with the file name on a violation; it must take under 60 s in release (cap the corpus size accordingly).
- [ ] **Step 3: Run** the tests. Expected: FAIL. **Implement**, then PASS.
- [ ] **Step 4: Check** the sim library still builds for wasm32.
- [ ] **Step 5: Commit** `sim: genomes, coverage-guided search and corpus replay`.

### Task 11: Run the search, commit the corpus, report

**Files:**
- Create: `crates/sim/corpus/*.genome`, `docs/design/measurements/2026-12-03-guided-search.md`
- Modify: `.github/workflows/ci.yml` (corpus replay runs in release in the `test` job), `crates/sim/README.md`, `ARCHITECTURE.md`

- [ ] **Step 1: Run** `cargo run --profile sweep -p cambiumdb-sim -- search --secs 1800 --search-seed 1` (4 threads at most). Any failing genome is a bug: stop, report seed and genome text.
- [ ] **Step 2: Run** the baseline: `-- search --secs 1800 --random-baseline`.
- [ ] **Step 3: Trim** the corpus if replay exceeds 60 s: keep a greedy minimal set that preserves every pair seen.
- [ ] **Step 4: Write the report**: date, budget, machine cores used, pairs seen over time for search and baseline (a small table at 1, 5, 15, 30 min), pairs only the search reached (with their transitions), corpus size, replay time.
- [ ] **Step 5: Run** the whole workspace test suite and clippy; commit `sim: guided search corpus and report`.
