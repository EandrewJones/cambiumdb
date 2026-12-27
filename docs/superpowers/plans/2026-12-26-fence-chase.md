# End the Fence Chase Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A serving owner checks for its successor's epoch claim every N batches and closes `Fenced` when it finds one, so a new owner's fence lands after at most N + 1 old-owner batches.

**Architecture:** A new `OwnerConfig::epoch_check_every` knob (per preset). While serving, the owner sends `Get epoch/<e+1>` beside the first put of every Nth frozen batch, and holds the next freeze until the check answers. A present claim stops new batches; the in-flight batch settles through the existing slot rule, then the owner closes `Fenced` (new transition T30). Cost model, sim, model checker and docs follow.

**Tech Stack:** Rust workspace (`cambiumdb-core`, `cambiumdb-sim`, `cambiumdb-check`), Stateright, wasm golden replay.

**Spec:** `docs/superpowers/specs/2026-12-26-fence-chase-design.md`

## Global Constraints

- Every `cargo` test, sim, sweep, model-check or mutants run is capped: prefix with `prlimit --as=4000000000` and pass `-j 4`.
- Safety must never depend on the check: fencing rests only on create-only puts. The core reads no clock; the check is counted in batches.
- Error classes exact: a successor claim closes `CloseReason::Fenced`, never `Corrupt`, whatever the record's bytes. Ops whose segment was never put ack `NotCommitted`; a landed in-flight batch acks `Committed`.
- Preset values: `LatencyFirst` 1, `Balanced` (default) 4, `CostFirst` 16. Safe range 1 to 64.
- No backward compatibility (no production users).
- Per-PR CI must stay near today's (~10 min total; `model-check` 4m43s, `model-check-trim` 6m50s).
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. No local absolute paths, account IDs or bucket names in committed files.

## Rulings made while planning

- **Zero is unrepresentable:** the knob is `NonZeroU32`. The spec says "0 is rejected by config validation", but `OwnerConfig` has no validation step; the type rejects it instead.
- **The check gates the next freeze.** A check's answer can arrive after its batch's put does; without a gate the owner could freeze more batches before learning, and the N + 1 bound would not hold. The gate costs latency only when the GET is slower than the PUT.
- **The check is sent at freeze**, beside the batch's first put (a blob put, or the segment put when there are no blobs). Checked batches are the 1st, (N+1)th, (2N+1)th… served batch, so the first batch after the fence checks.
- **The model checker gets the behaviour, not the bound property.** Its slot bound (3) caps absorbs anyway, and one fault on the check GET legitimately extends the bound. The N + 1 bound is pinned by core unit tests and a fault-free sim test instead.

## Review Focus

1. A check answer that arrives after the owner closed, or after its batch already committed (stale or late) — ignored, no panic, no double close. Test in Task 2.
2. A claim found while the in-flight batch still has blob puts pending — the segment put is never issued; its ops ack `NotCommitted`; close `Fenced` at once. Test in Task 2.
3. The check GET answers `Transient` or `Ambiguous` — the gate releases, the owner keeps serving, the next check is N batches later (no retry storm, no stuck gate). Test in Task 2.
4. A claim found while the in-flight segment put answers `Ambiguous` and the slot rule then finds our bytes — acks `Committed`, then closes `Fenced`. Test in Task 2.
5. `epoch/<e+1>` holds bytes that do not decode — still `Fenced`, not `Corrupt`. Test in Task 2.

---

### Task 1: The knob, presets, cost model and operations doc

**Files:**
- Modify: `crates/core/src/types.rs` (`OwnerConfig` field and `Default`)
- Modify: `crates/core/src/cost.rs` (`Preset::owner_config`, `CostBreakdown`, `cost_estimate`)
- Modify: `docs/operations.md` (Batching knobs table; a line in the cost discussion)
- Test: `crates/core/tests/cost_test.rs`

**Interfaces:**
- Produces: `OwnerConfig::epoch_check_every: NonZeroU32` (default 4); `CostBreakdown::successor_checks: f64` (monthly $ of check GETs, included in `total`).

- [ ] **Step 1: Write the failing tests** in `cost_test.rs`:

```rust
#[test]
fn presets_set_epoch_check_every() {
    for b in [BucketKind::Standard, BucketKind::Express] {
        assert_eq!(Preset::LatencyFirst.owner_config(b).epoch_check_every.get(), 1);
        assert_eq!(Preset::Balanced.owner_config(b).epoch_check_every.get(), 4);
        assert_eq!(Preset::CostFirst.owner_config(b).epoch_check_every.get(), 16);
    }
    assert_eq!(OwnerConfig::default().epoch_check_every.get(), 4);
}

#[test]
fn successor_checks_cost_scales_with_one_over_n() {
    // Same inputs, N = 1 vs N = 4: the check cost divides by 4, and is in the total.
    let at = |n: u32| { /* the file's usual busy-Standard CostInputs with owner.epoch_check_every = n */ };
    let (one, four) = (cost_estimate(&at(1)), cost_estimate(&at(4)));
    assert!(one.successor_checks > 0.0);
    assert!((one.successor_checks / four.successor_checks - 4.0).abs() < 1e-9);
    assert!((one.total - four.total - (one.successor_checks - four.successor_checks)).abs() < 1e-9);
}
```

- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -p cambiumdb-core --test cost_test -j 4` — expect compile failure (no field).
- [ ] **Step 3: Implement.** Field doc in the file's Unit / Default / Safe range / Trades form: "Batches per successor check: every Nth batch also GETs `epoch/<e+1>`. Unit: batches. Default: 4. Safe range: 1 to 64. Trades: GET cost (one GET per N segment PUTs) against how long a takeover can chase a busy old owner (at most N + 1 segments)." Presets per Global Constraints. `successor_checks` = busy namespaces × `s / N` GETs/s × seconds per month × GET price, using the same month and price fields `commit_puts` uses.
- [ ] **Step 4: Run** the Step 2 command — PASS; then `prlimit --as=4000000000 cargo test -p cambiumdb-core -j 4` — PASS (fix any struct literal that lists every field).
- [ ] **Step 5: Docs.** Add a `epoch_check_every` row to the Batching table in `docs/operations.md`: `| epoch_check_every | batches | 4 | 1 to 64 | GET cost (+8%/N of segment PUT cost on Standard, about 3%/N on Express) against takeover time under load (at most N + 1 segments) |`.
- [ ] **Step 6: Commit** `Add epoch_check_every knob, presets and its cost (#15)`.

### Task 2: The successor check in the owner

**Files:**
- Modify: `crates/core/src/owner/state.rs` (`Purpose::CheckSuccessor(Epoch)`; `ServingState` fields)
- Modify: `crates/core/src/owner/commit.rs` (send at freeze, gate in `flush_if_due`, response handling, close after the in-flight batch settles)
- Modify: `crates/core/src/owner/mod.rs` (response routing if GETs route through a shared read path; `fence_absorbs` counter and getter)
- Modify: `crates/core/src/owner/resolve.rs` (`absorb` increments `fence_absorbs`)
- Modify: `crates/core/src/coverage.rs` (T30: module table row, enum, `ALL` → 30, `describe`)
- Modify: `crates/core/src/mutation.rs` (`Mutation::SkipSuccessorClose`)
- Create: `crates/core/tests/owner_successor_test.rs` (reuse `tests/support` and the helpers style of `owner_resolve_test.rs`)

**Interfaces:**
- Consumes: `OwnerConfig::epoch_check_every` (Task 1); existing `keys::epoch(ns, Epoch)`, `ack_batches`, `close_as`, `commit_inflight`, `close_fenced`.
- Produces: `Transition::T30` ("Serving -> Closed: the successor check found `epoch/<e+1>`; Fenced"); `Mutation::SkipSuccessorClose` (on a present claim, does nothing); `Owner::fence_absorbs(&self) -> u32` (segments absorbed by T22 since this owner's current claim; reset on every new claim or recovery restart), public, `#[cfg(any(test, feature = "test-support"))]` like `new_serving`.

Behaviour, per the spec's Responses section:
- `ServingState` gains `since_check: u32` (served batches since the last check), `check_pending: bool`, `replaced: bool`.
- In `freeze`, when `since_check == 0` send `Get { key: keys::epoch(ns, epoch + 1), range: None }` with `Purpose::CheckSuccessor(epoch + 1)` and set `check_pending`; then `since_check = (since_check + 1) % N`.
- `flush_if_due` returns early while `check_pending` or `replaced`.
- Response `Some(_)` (any bytes) → `replaced = true`; if no in-flight batch, or its segment put was never issued, `ack_batches(NotCommitted)` and close `Fenced` as T30 now; else wait. `None` → clear `check_pending`, then `flush_if_due`. `Transient`/`Ambiguous` → same as `None` (no retry). `Permanent` → close `StoragePermanent` as for any request.
- After `commit_inflight` acks, if `replaced`: ack the rest `NotCommitted`, close `Fenced` as T30. A slot rule that finds a higher epoch keeps today's `close_fenced` (T23).
- Responses for a closed owner are ignored as today.

- [ ] **Step 1: Write the failing tests** in `owner_successor_test.rs`, each driving a `new_serving` owner (epoch 2) through `ScriptedStorage`:
  - `check_sent_every_nth_batch`: N = 4, freeze 9 batches (each answered `Created`, each check answered `None`): `Get epoch/3` sent with batches 1, 5, 9 only.
  - `next_batch_waits_for_the_check`: N = 1; batch 1's put answers `Created` before its check; a submitted op is not frozen (no `log/` put for slot 2) until the check answers `None`, then it is.
  - `claim_with_nothing_in_flight_closes_fenced`: check answers `Some(bytes)` after batch 1 committed → closed `Fenced`, building ops acked `NotCommitted`, coverage has T30.
  - `inflight_batch_that_lands_commits_then_fenced`: claim seen while batch put outstanding; put answers `Created` → its ops ack `Committed { seq }`, then closed `Fenced`; no further `log/` put.
  - `inflight_ambiguous_then_ours_commits_then_fenced` (Review Focus 4): put `Ambiguous`, slot Get finds our bytes → `Committed`, then `Fenced`.
  - `inflight_losing_slot_acks_not_committed`: put `AlreadyExists`, slot holds epoch 3 → `NotCommitted`, `Fenced` (T23 path).
  - `claim_while_blobs_pending_never_puts_segment` (Review Focus 2): op over the inline threshold; claim answers before blobs → no segment put ever issued, ack `NotCommitted`, `Fenced`.
  - `failed_check_releases_gate` (Review Focus 3): check answers `Transient`, then `Ambiguous` on the next one → owner still serving, next batch freezes, no re-sent check until N batches later.
  - `undecodable_claim_is_fenced_not_corrupt` (Review Focus 5): `Some(b"junk")` → `Fenced`.
  - `late_check_answer_after_close_is_ignored` (Review Focus 1): close the owner by a slot-rule fence first, then deliver the check's `Some` → no panic, close reason unchanged, no new outputs.
  - `chase_bound_n_plus_one`: for N in {1, 4, 16}: a rival claims `epoch/3` right after the old owner froze batch k; the old owner keeps receiving submits and every put answers `Created` → at most N + 1 segments land after the claim, then `Fenced`.
  - `skip_successor_close_is_caught` (feature `mutation-testing`, pattern of `owner_recovery_test.rs::break_closes_corrupt_is_caught`): with `Mutation::SkipSuccessorClose` on, the `chase_bound_n_plus_one` setup with N = 1 lands more than 2 segments after the claim.
- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -p cambiumdb-core --features test-support,mutation-testing --test owner_successor_test -j 4` (match the features the other owner tests use) — expect compile failures.
- [ ] **Step 3: Implement** the behaviour above, plus `fence_absorbs` and T30.
- [ ] **Step 4: Run** Step 2's command — PASS. Then the whole core suite: `prlimit --as=4000000000 cargo test -p cambiumdb-core --all-features -j 4` — PASS. Existing serving tests that script exact request sequences will now see check GETs: answer them `None` in the shared test helpers (or set N high in those configs where the test is about something else), never by weakening assertions.
- [ ] **Step 5: Commit** `Owner: check for a successor claim every N batches and close Fenced (#15)`.

### Task 3: Simulator — goldens, coverage, budget and the chase bound

**Files:**
- Modify: `crates/sim/tests/golden/*.txt` (re-bless)
- Modify: `crates/sim/src/coverage.rs` (only if T30 needs an `unreachable` entry — it should not)
- Modify: `crates/sim/tests/request_budget_test.rs` (if its budgets fail on the extra GETs)
- Modify: `crates/sim/tests/mutation_test.rs` (list `SkipSuccessorClose` with its reason if the file enumerates every mutation)
- Create: `crates/sim/tests/fence_chase_test.rs`

**Interfaces:**
- Consumes: `Owner::fence_absorbs()`, `Transition::T30`, `Mutation::SkipSuccessorClose` (Task 2).

- [ ] **Step 1: Write the failing test** `fence_chase_test.rs::new_owner_fences_a_busy_owner_within_n_plus_one` — for N in {1, 4, 16}, for seeds 0..50: a fault-free, crash-free, pause-free run where owner 0 serves under continuous submits and a second owner opens the namespace mid-run. Assert the run passes every invariant, the second owner reaches serving, its `fence_absorbs() <= N + 1`, and owner 0 closed `Fenced`. How the run starts the second owner while owner 0 is busy is the builder's choice (scenario override or stepping API).
- [ ] **Step 2: Run** `prlimit --as=4000000000 cargo test -p cambiumdb-sim --test fence_chase_test -j 4` — expect FAIL or compile error before wiring.
- [ ] **Step 3: Wire it**, then re-bless goldens: `CAMBIUMDB_BLESS=1 prlimit --as=4000000000 cargo test -p cambiumdb-sim --test golden_test -j 4`. Inspect the diff: the only new events should be `epoch/` GETs and their answers (and the shifts they cause). Anything else is a bug — stop and investigate.
- [ ] **Step 4: Run** the whole sim suite `prlimit --as=4000000000 cargo test -p cambiumdb-sim --profile sweep -j 4` (include `--ignored` only for tests CI runs) — PASS, coverage gate shows T30 reached. Update `request_budget_test.rs` budgets only by the measured check GETs (about 1/N of segment puts), with a comment giving the reason.
- [ ] **Step 5: wasm golden.** Build and replay as CI does: `CARGO_PROFILE_RELEASE_OPT_LEVEL=z wasm-pack build crates/wasm --release --target web` then `node crates/wasm/tests/golden.mjs` — PASS.
- [ ] **Step 6: Commit** `Sim: bound the fence chase; re-bless goldens for the successor check (#15)`.

### Task 4: Model checker and docs

**Files:**
- Modify: `crates/check/src/model.rs` (`owner_config()`: `epoch_check_every: NonZeroU32::MIN` with a doc bullet)
- Modify: `crates/check/README.md` (state counts and times for `ci()` and `trim_ci()`)
- Modify: `docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md` (fence-chase non-goal: "Resolved by the successor check; see `2026-12-26-fence-chase-design.md`.")
- Modify: `crates/core/README.md` or the crate's state-machine doc only if it lists transitions by count.

- [ ] **Step 1: Set N = 1** in the model's `owner_config()`; doc bullet: "A successor check on every batch (N = 1): the largest share of check interleavings for the fewest batches."
- [ ] **Step 2: Run the CI searches** as CI does and time them: `prlimit --as=4000000000 cargo test -p cambiumdb-check --profile sweep -j 4 --test check_test -- --exact --nocapture exhaustive_at_ci_bounds` and the same for the trim CI search. All properties PASS.
- [ ] **Step 3: Budget.** If either search exceeds 1.5× its current time (4m43s, 6m50s on CI; compare against a local baseline run on `main`), reduce that search's bounds until it is back under, and record the change and the measured counts. Do not raise CI timeouts.
- [ ] **Step 4: Update** `crates/check/README.md` rows with the new unique / total / depth / seconds, and the slice-1 spec line.
- [ ] **Step 5: Commit** `Model check: successor check on every batch; docs (#15)`.

The weekly full searches are not run here; they run on the PR branch via `workflow_dispatch` after push, if the user asks.
