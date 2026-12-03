# Mutation testing: first full run over `cambiumdb-core`

Date: 2026-12-03. Tool: cargo-mutants 27.1.0, Rust 1.94.0. Config: `.cargo/mutants.toml` (test packages `cambiumdb-core` and `cambiumdb-sim`, profile `sweep`, the simulator's 500-seed `mutant_sweep` included). Spec: `docs/superpowers/specs/2026-12-03-verification-slice-design.md`, section 3 (#7).

## Read this first

- **Kill rate before triage: 84.8%** (367 of the 433 viable mutants caught, 4 more timed out, 62 survived); **after triage: 100%** (413 caught, 0 missed, 3 timeouts). Every survivor, in `owner/` and `encoding.rs` and elsewhere in the core, was killed by a new test, removed with the code it mutated, or excluded as equivalent with a reason (5 mutants).
- **The first run was split in two** because the local CPU budget changed part-way (from 4 to 14 cores). The first part ran at `-j 2` and was stopped cleanly after 77 mutants; the second resumed with `--iterate`, which skipped the 71 already caught or unviable and retested the rest. No source or test changed between the two parts: both tested the tree at `4fec5cc`.
- **No bug found in the core.** Every survivor was a gap in the tests (mostly exact boundaries and the batch size estimate), dead or redundant code, or an equivalent mutant.
- **Timeouts are detections, not survivors**, but cargo-mutants exits 3 when any mutant times out, so the weekly job fails on them. See "Concerns".

## Commands

```
# first part, 4-core budget (stopped after 77 mutants)
RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 2
# second part, 14-core budget, reusing mutants.out
RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 7 --iterate
# verification after triage
RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 7
```

CI keeps `-j 2` with 2 test threads (4 cores). Durations: the first part about 23 minutes for 77 mutants at `-j 2`, the second 78 minutes for 415 at `-j 7`, on a shared 18-core machine that was otherwise loaded (load average about 25), so each mutant's build took 40-150 s instead of the baseline's 16 s. A quiet 4-core CI runner should be faster per build but runs fewer at once.

## Counts (first run, at `4fec5cc`)

| | Mutants |
|---|---:|
| Total | 486 |
| Caught | 367 |
| Missed | 62 |
| Timeout | 4 |
| Unviable | 53 |
| **Kill rate** (caught / (caught + missed)) | **84.8%** |
| Kill rate counting timeouts as detected | 85.7% |

Missed by file: `owner/commit.rs` 25 (21 in `entry_size`), `owner/recovery.rs` 13, `owner/checkpoint.rs` 4, `owner/mod.rs` 4, `owner/resolve.rs` 1, `encoding.rs` 5, `conformance.rs` 5, `types.rs` 4, `index.rs` 1. `owner/state.rs` had none: the core's own tests catch `Backoff::next -> 1` (the unit test `zero_initial_backoff_still_grows`) and `Backoff::reset -> ()` (`failing_get_retries_with_doubling_backoff_capped_at_1s`, which checks the delay restarts after a commit), though the simulator alone does not.

Timeouts (the tests hang, so the mutant is detected): `Index::empty -> Default::default()` and three in `Owner::pump_probe` (`>=` to `<` in the end-of-log check, `delete !` and `+=` to `*=` in the refetch bookkeeping).

## Survivors and their disposition

Line numbers are those of `4fec5cc`.

### `owner/` and `encoding.rs`

| Mutant | Disposition |
|---|---|
| `commit.rs` `entry_size`: 21 arithmetic mutants (lines 42-69) and `> with ==`, `> with >=` at the inline threshold | Killed by `batch_size_estimate_is_exact_per_term` (owner_commit_test): the estimate is exactly the cap at which a lone op closes its batch, pinned term by term (origin, reads, paths, inline content at and above the threshold, metadata, deletes, a rejected op's failed requirements). |
| `commit.rs:216` `would_overflow`, byte cap `>` to `>=` | Killed by `op_that_exactly_fills_the_byte_cap_joins_the_batch`. |
| `commit.rs:378` `freeze`, `batch_counter += 1` to `-=`; `recovery.rs:422` `start_fence`, `+=` to `-=` and `*=` | Killed by `each_frozen_segment_gets_a_fresh_writer_token`: fence and batches carry tokens 0, 1, 2, 3. |
| `commit.rs:529` `commit_inflight`, `\|\|` to `&&` (T15 vs T25) | Killed by `commit_with_a_building_batch_counts_t15` (owner_coverage_test). |
| `commit.rs:93` `start_serving -> ()` | Code removed: the `serving_pump` that ends every `handle` already admits the submissions queued during recovery, so the call was redundant. |
| `mod.rs:213` `send`, `next_req += 1` to `-=` | **Excluded, equivalent.** The counter wraps (the sweep profile has overflow checks off) and still yields distinct ids, which is all a `ReqId` promises. |
| `mod.rs:316` `on_submit`, delete arm `Phase::Closed` | Killed by `submit_after_close_is_acked_not_committed_at_once` (owner_recovery_test). |
| `mod.rs:323` `on_submit`, delete arm `Phase::Serving(_)` | Killed by `op_arriving_past_the_window_before_its_wake_joins_the_batch`: without the arm the op is queued, and the pump freezes the due batch before admitting it. |
| `mod.rs:346` `on_storage`, `delete !` (T19 on a `Permanent` slot Get) | Killed by `failed_slot_get_counts_t19_only_when_retried` (owner_coverage_test). |
| `checkpoint.rs:59` `Checkpointer::replayed -> ()`; `checkpoint.rs:79` byte trigger `<` to `<=` | Killed by `byte_trigger_counts_the_replayed_tail_and_fires_at_the_exact_total` (owner_checkpoint_test). |
| `checkpoint.rs:112`, `:125` match guard `s == slot` to `true` | **Excluded, equivalent.** Only one checkpoint request is outstanding at a time and responses are matched to requests by `ReqId` first, so a checkpoint response always names the in-flight slot. |
| `recovery.rs:294` `pump_probe` reservation `+` to `*`; `:295` budget `>` to `>=` | Killed by `probe_reserves_the_largest_segment_per_get_up_to_the_exact_budget`: a budget of `k` segments allows exactly `k` Gets in flight. |
| `recovery.rs:342` `on_probe` refetch check `+` to `*` and `>` to `>=`; `:380` `drain_probe_buffer` `-=` to `/=` | Killed by `probe_buffer_accounting_is_exact`, which pins the answers' order by holding Gets: a segment that brings the buffer exactly to the budget is buffered, and replaying releases its bytes. |
| `recovery.rs:331` `on_probe` `-=` to `+=` (bytes dropped above a `None`); `:332` `retain(r < slot)` to `==` and `>` | Killed by `hole_in_the_tail_drops_what_lies_above_it`: a hole in a tail that is being buffered and refetched. |
| `recovery.rs:326` `slot < n` to `<=`; `:332` `retain(r < slot)` to `<=` | **Excluded, equivalent.** They differ only when the slot answering `None` equals the known end or a pending refetch, and it can be neither (a slot is answered once per issue, nothing at or above the end is issued again, and a refetched slot leaves `refetch` when re-issued). |
| `recovery.rs:389` `decode_slot` `\|\|` to `&&` | Killed by a new case in `corrupt_segment_closes_corrupt`: a valid segment stored under another slot's key is rejected by the slot check, with its reason. |
| `resolve.rs:159` `> with >=` in the `HigherEpochAbsorbable` condition | The mutant was in the deliberate bug, not the owner. The condition moved to `mutation::absorbs_higher_epoch`, so it lives in the file the sweep skips with the other deliberate bugs. |
| `encoding.rs:29` `check_frame` `<` to `<=`; `:124` `decode_segment` `<` to `<=` and `==` | Killed by `short_bodies_are_rejected_past_the_header` (encoding_test): frames of 8, 9, 12 and 13 bytes, each rejected for the right reason. |
| `encoding.rs:118` two `+` to `*` in the `frame` capacity argument | Code changed: `frame` now computes its own capacity inside `Vec::with_capacity`, which cargo-mutants does not mutate. The argument was only an allocation hint. |

### Elsewhere in the core

| Mutant | Disposition |
|---|---|
| `conformance.rs:244` property 6 window `p.end > a.start` to `>=`; `:250` `&&` to `\|\|` (earlier puts); `:260` `e.end > w` to `>=` | Killed by `ambiguous_window_boundaries_are_exact` (conformance_test). These were the Task 5 note's survivors. |
| `conformance.rs:300`, `:303` delete either property 7 Get arm | Killed by `observed_by_get_then_missing_or_changed_violates_property_7`. |
| `types.rs:101` `Path::as_str -> ""` and `"xyzzy"` | Killed: `path_rejects_dotdot_leading_slash_and_overlong` now checks `as_str`. |
| `types.rs:138` `+` to `*`, `:139` `>` to `>=` in `Op::validate` | Killed: `op_validate_rejects_metadata_over_4kib` now tests exactly 4096 bytes (key plus value) and 4097. |
| `index.rs:185` `Index::set_last_hash -> ()` | Code removed: the setter was used only by one test, where it had no effect (`apply_segment` does not check the chain). |

## Exclusions

All in `.cargo/mutants.toml`, each anchored to one file and function (not to line numbers, which drift) and commented with its reason.

| Pattern | Mutants | Reason |
|---|---|---|
| `owner/mod.rs … replace += with -= in Owner::send` | 1 | `ReqId`s need only be distinct; a wrapping decrement keeps them distinct. |
| `owner/checkpoint.rs … match guard s == slot with true in Owner::on_checkpoint_response` | 2 | Defensive guard that cannot be false: one checkpoint request at a time, matched by `ReqId`. |
| `owner/recovery.rs … replace < with <= in Owner::on_probe` | 2 | The `None` slot is never the known end nor a pending refetch, so `<` and `<=` agree. |

## After triage

A full run over the triaged tree (`RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 7`, 84 minutes on the same loaded machine):

| | Mutants |
|---|---:|
| Total | 469 |
| Caught | 413 |
| Missed | **0** |
| Timeout | 3 |
| Unviable | 53 |
| **Kill rate** | **100%** |

469 rather than 486: 5 mutants are excluded, and 12 went with the code that was removed or moved (the `frame` capacity argument, `Index::set_last_hash`, `Owner::start_serving`, and the deliberate-bug condition now in `mutation.rs`). The three timeouts are three of the first run's four: `Index::empty -> Default::default()` (`Index::default` calls `empty`, so the mutant recurses forever) and two in `Owner::pump_probe`; the fourth (`delete !` in the refetch bookkeeping) is now caught outright.

## Known gaps

None remain among the survivors. Two weaker spots the run exposed but did not flag as survivors:

- **Coverage-only code paths are tested by the core's coverage tests alone.** The transition counters (T15, T19) feed the simulator's coverage gate and the seed search, not correctness, so a wrong count is visible only to `owner_coverage_test`.
- **The probe's byte accounting is exercised in detail only by scripted, held-order tests.** The simulator's sweep did not kill any of the probe-accounting mutants on its own.

## Concerns

- **Timeouts fail the CI job.** cargo-mutants exits 3 when a mutant times out and none is missed, and both mutants jobs treat any non-zero exit as failure. The four timeouts are real detections (the mutant makes the probe or a test loop forever), so as configured the weekly run fails every week. Either the workflow should accept exit 3, or the four mutants need a test that fails fast instead of hanging.
