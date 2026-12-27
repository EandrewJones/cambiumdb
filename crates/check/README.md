# cambiumdb-check

Exhaustive bounded model checking of the real `cambiumdb-core` owner with [Stateright](https://github.com/stateright/stateright). The simulator samples random runs; this crate visits every reachable state at small bounds and checks seven safety properties, more with log retention on (the trim model: markers, a damage and reads), and two self-checks of the model in each one. Not part of the wasm build.

It runs in the workspace's `sweep` profile (release speed with debug assertions on), so core's `debug_assert!`s (one batch in flight, client-tag reuse, phase consistency) are checked in every state the search visits. CI runs it in its own `model-check` job.

```sh
cargo test -p cambiumdb-check --profile sweep -- --test-threads=1 --skip trim_   # each test uses 4 checker threads
cargo test -p cambiumdb-check --profile sweep -- --test-threads=1 trim_         # the trim model (its own CI job)
cargo test -p cambiumdb-check --profile sweep -- --ignored                     # the full and trim full bounds (weekly in CI)
```

## The model

`model::OwnerModel` drives real `Owner`s exactly as the simulator does (each input, then drain `poll()`) and plays the world around them:

- **Owners.** `owners` slots, all started at once, so they race for the epoch from the first step. `Crash` drops a live (not closed) owner; `Start` puts a fresh one (a new instance id) in the empty slot. Crashes count against `crashes`.
- **Storage.** A `BTreeMap<Key, Bytes>` with create-only puts. Each outstanding request can be answered at any time, in any order (`Respond`): `Normal` is the honest answer; a put may instead be answered `Ambiguous` having landed or not, and any request `Transient`. Each faulty answer counts against `faults`.
- **Orphaned puts.** The puts of a crashed or closed owner, and those it has abandoned (`Owner::awaits` is false), stay on the wire: `Land` applies one at any later point onto an absent key (it is offered only then, and "an orphaned put lands" means it was `Created`), or it never lands. With log retention, an orphaned log put stays on the wire while its key exists, since a delete may free the key. Their reads are dropped, since nobody listens.
- **Time** is abstract. `Tick` advances the clock to the owner's armed `WakeAt` and delivers `Input::Tick`.
- **Clients.** A fixed list of submissions, each made at most once, to any owner, closed ones included (they ack `NotCommitted` at once): `ops` distinct ops that all write path `a` (all but the first require `a` absent, so the order decides `Committed` versus `Conflict`), then op 0 again under the same `op_id`.
- **Compactor.** Owners do not checkpoint; the compactor is three atomic actions. `WriteCheckpoint(n)` replays `log/1..=n` from storage and puts `ckpt/<n>-<last_seq>` (core's `keys::ckpt`) when absent; `WriteSummary(n)` later, as a separate action, puts that checkpoint's summary (`keys::sum`); `Thin` deletes every checkpoint but the newest, and their summaries. `checkpoints` caps `WriteCheckpoint`s over the run. A restarted owner lists and loads the checkpoint.
- **GC (the trim model, `keep: Some(n)`).** In place of `Thin`, `PlanGc` plans a GC pass atomically from storage with core's own planner: it lists `ckpt/` and `sum/`, counts a summary whose sha matches its checkpoint (`retention::eligible_newest_first`), takes the floor (`retention::choose_floor`), and plans either a sweep (`PlanGc { sweep: true }`, always offered, as after a compactor start: `retention::plan_sweep` over `log/` and `blob/` listed by `retention::prefixes_at_or_below` the floor, plus `retention::plan_range`'s checkpoints and summaries below it) or a steady-state pass (`PlanGc { sweep: false }`, offered once a pass has chosen a floor: `retention::plan_range` from that previous floor, by number, with its pins, ruling R34). `State::gc_floor` is the compactor's memory of the last pass's floor. The planned keys that are stored go to `pending_deletes`. A pass that plans no delete is dropped and writes no marker (core writes one for every pass; such a marker deletes nothing, so it only over-claims). `WriteMarker` then puts the pass's history marker `trim/F-q` (create-only; spec section 3.6.3), and only once it is stored (`Created`, or already there from an earlier pass at the same floor) is each `Delete(key)` enabled: it lands one of the planned keys, in any order, at any later step, or never (a compactor that crashed). The next pass is planned once the last one's deletes have all landed, so a marker or a delete that never lands stops GC for the rest of that run. `State::history` keeps the first object that landed at each log key, and `ever_deleted` every key a delete removed.
- **Damage (`damage: 1`).** Once a history marker G is stored, `Damage(key)` flips the last byte of one stored log slot or checkpoint in `Needed(G)` (spec section 3.6.1: log slots at or above `F_g`, the floor's pinned segments and epoch starts below it, the floor checkpoint, the newest checkpoint), at most once per run, and stops the compactor, as the simulator's damage phase does. Markers have no bytes; a summary is read only by GC, which the damage stops; an epoch object's body only after an ambiguous claim, and the trim bounds have no faults; so those are not damaged. History keeps the log as written.
- **Reads (`reads: 1`).** Once a history marker is stored, `Read(seq)` drives core's `StateReader` (`cambiumdb_core::reader`) to completion against the store in one action, at the newest segment boundary below `q_g`, at `q_g` itself, and at the last committed seq, and judges the result at once. A read changes nothing but the evidence it leaves, so it is offered in every such state rather than counted: that checks what "at most one read" does without splitting states.
- **Evidence and violations.** The owner's `RecoveryRestarted` and `RestartCapReached` notices and its closes are judged as they are emitted; violations that need the moment (a delete, a notice, a close, a read) are recorded in `State::violations`, set only when they happen, so an honest search carries none of them.
- **Boundary.** A state with `log/<slots + 1>` is outside the search.

### Properties (`Property::always`)

The log is read from `State::history`, the first object that landed at each `log/` key (storage loses deleted slots, and may hold a stale owner's junk fence in one), decoding each with `encoding::decode_segment`. Without log retention, history is exactly the `log/` part of storage.

| Name | Holds when |
|---|---|
| committed acks are in history once, at their seq | every `Committed { seq }` ack's op id appears in the log as `Committed` exactly once, at `seq` |
| no two owners ack different ops at one seq | no two `Committed` acks at one seq name different op ids |
| epochs never decrease along the log | segment epochs are non-decreasing in slot order (and every segment decodes) |
| fenced owners never ack Committed afterwards | no `Committed` ack follows its owner's `Closed(Fenced)` |
| one op_id commits at most once and its acks agree | no op id is logged `Committed` twice, and all `Committed`/`Conflict` acks of one op id are equal |
| a Created put at a previously occupied log key is an empty fence whose owner acks nothing definitive before restarting recovery | every stored `log/` object that differs from the first one landed there (a refill of a deleted slot) is an empty segment, and no `Committed` or `Conflict` ack is marked `on_junk_fence`: an owner whose put refilled a slot acks nothing definitive until it restarts recovery (`load_checkpoint`; ruling R44, the spec's "never acks"; `NotCommitted` and a closing owner's `Unknown` claim nothing). A byte-identical refill (an owner re-putting the very segment that first landed there) is not a refill. A refill by an orphaned put is checked for its content only: its owner crashed, closed or abandoned the put |
| kept fences are never deleted | no deleted `log/` key held, in history, the first segment of its epoch (computed from history, not from the summary's `epoch_starts` the planner uses) |
| GC deletes log slots only strictly below the floor it chose (log/F is kept) | every pending `log/` delete is below the floor of the pass that planned it (ruling R36) |
| no owner closes Corrupt and no read returns Corrupt unless Damage ran | every bound: `Corrupt` means damage (spec section 3.6) |
| every recovery restart names a stored history marker above its suspect | every bound: each `RecoveryRestarted` (and the refused `RestartCapReached`) names a marker stored when it is emitted (its `trim/` List was answered in that very step) and above its suspect slot (spec section 3.6.7) |
| no owner closes InvalidConfig | every bound: every owner opens with the run's log retention setting, so its check of the newest `epoch/` record never refuses (spec section 3.6.11) |
| every delete ran with a covering history marker stored, and outside Needed(G) | log retention: when a `Delete` runs, the largest stored history marker covers its key and the key is not in `Needed(G)` (spec section 3.6.1) |
| every GC pass's floor checkpoint has a summary stored that names its sha | log retention: eligibility by summary sha (spec section 2.3; the simulator's invariant 15) |
| a read at or above q_g is the history's state or, after damage, Corrupt; Trimmed only below q_g | with reads: with G the largest stored history marker, a read at or above `q_g` is `Ok` and equals the history's state (entries and last seq) or, after a damage, `Corrupt`; below `q_g`, `Ok` and equal or `Trimmed { oldest: q_g }`; never `Busy` (the read is atomic) |
| no owner closes HistoryTrimmed after Damage | with damage: damage costs at most a restart (spec section 3.6.7) |

Two more `always` checks are self-checks of the model, not properties of the owner: the model's compactor is atomic and writes from the same replay the check uses, so they fail only if the model (or its memos) is wrong. The real compactor's checkpoint and thinning logic is tested in core and the simulator.

| Name | Holds when |
|---|---|
| model self-check: checkpoints equal the replay of the log, summaries match their key | every `ckpt/<n>` equals the encoded replay of `log/1..=n` and records segment `n`; every summary decodes to the segment and last seq its key names and, while its checkpoint is stored, that checkpoint's sha256 (a summary may outlive its checkpoint: the real compactor deletes the checkpoint first) |
| the newest checkpoint is never deleted | the newest checkpoint ever written is still stored (a self-check of `Thin`; with log retention, a check of core's `plan_range`) |

### Reachability checks (`Property::sometimes`)

`assert_properties` also requires an example of each of these, so a bound or configuration change that makes a safety property vacuous fails the test: a `Committed` ack, a `Conflict` ack, one op id acked `Committed`/`Conflict` twice (the resubmit), the top log slot (`log/<slots>`) written, an orphaned put landing, and an ack after `Closed(Fenced)` (which is what makes "fenced owners never ack Committed afterwards" non-vacuous). When the bounds allow a checkpoint, also a checkpoint written, one present without its summary and one with it; when they allow a checkpoint and a crash, an owner whose recovery starts from a stored checkpoint (its Get answered with the bytes, it leaves `load_checkpoint` with its index ending at that checkpoint); when they allow two checkpoints, a checkpoint thinned. With log retention: a GC pass's marker written; a delete (after its pass's marker); a junk fence landing in a GC hole; T27 (the fence witness restarts recovery, by its notice); with a crash, a recovering owner reading another owner's junk fence, and T28 (the failure witness restarts recovery by a marker, by its notice); with a fourth slot, a lower-epoch serving owner's segment put answered `AlreadyExists` at a kept fence after a delete below it (rule 1 across a hole; shown per PR by `trim_reaches_stale_put_at_kept_fence`, see below). With reads, a read below the floor returning `Trimmed`; with damage, a damage closing an owner `Corrupt`. A check whose situation the bounds rule out is not listed (`properties(&bounds)`): Stateright evaluates every `sometimes` in every state and records each one that holds, so the trivially true checks that used to stand in for them were not free (see Results).

`catches_planted_bug` turns on core's `Mutation::AckBeforeDurable` (via the `mutation-testing` feature, set in every checker thread) and requires a counterexample to the first property; breadth-first search finds one in 7 steps (one submission and six honest answers: the owner recovers, its fence witness's `ckpt/` List included, puts the batch and acks it before the put is answered).

The trim catches search depth-first until the named property fails (breadth-first holds the frontier, which does not fit 4 GB at these bounds), for at most 5 minutes. Every catch then replays its counterexample with the mutation off and requires it to diverge (a step not taken, or leading to another state): the unmutated model cannot follow it, so the mutation is what breaks the property. `catch_control_follows_an_unmutated_path` shows the control is not vacuous.

| Test | Mutation | Bounds | Property that fails |
|---|---|---|---|
| `trim_catches_gc_deletes_fences` | `GcDeletesFences` | `trim_ci()` | kept fences are never deleted |
| `trim_catches_skip_fence_witness` | `SkipFenceWitness` | `trim_ci()` with 4 slots | a Created put at a previously occupied log key ... (the owner serves on its junk fence and acks a resubmit `Committed` from the stale history it replayed) |
| `trim_catches_unsummarised_floor` | `GcUsesUnsummarisedFloor` | `trim_ci()` | every GC pass's floor checkpoint has a summary stored that names its sha (until Task 33 it broke the junk-fence property at 4 slots, through the summary-reading witness; revision 3's witness reads markers, so that path is gone) |
| `trim_catches_skip_trim_marker` | `SkipTrimMarker` (planted in the model's `MarkerOrder`) | `trim_ci_two_checkpoints()` | every delete ran with a covering history marker stored |
| `trim_catches_delete_before_marker` | `DeleteBeforeMarker` (planted in the model's `MarkerOrder`) | `trim_ci_two_checkpoints()` | the same |

`SkipFenceWitness` needs a fourth slot: the junk-fenced owner must have replayed a committed op (slot 2) below the hole (slot 3) that the floor (slot 4, the restarted owner's fence) leaves, since an owner on a junk fence can never commit a new segment (the floor's own slot is kept, so its next put meets it). The model's GC is its own atomic planner, not core's compactor, so the two marker mutations are planted in the model (`OwnerModel::marker_order`); with them off, `Delete` is refused until the marker is stored, so the control diverges. Every owner of a run opens with the run's log retention setting (`State::log_retention`), as a namespace's setting is fixed at its creation (spec section 3.6.11), so a recovery's first Get of the newest `epoch/` record never refuses one.

### Owner configuration

Small so the state stays bounded: no batching window (`window_us: 0`; a batch freezes as soon as nothing is in flight, and ops arriving while one is in flight share the next batch, up to `max_batch_ops: 2`), no op deadline, 1 us backoff and a probe window of 1 (one tail Get at a time; core's recovery tests cover out-of-order probe completion).

### Why the search is finite

Time only moves on a `Tick`, and with no window and no deadline the only timers are backoff retries. Every retry follows a faulty answer (a transient or ambiguous response, or a slot read that finds nothing after a put that did not land), so ticks are bounded by `faults` and the clock never runs away. Epoch claims are bounded by owner starts, segments by `slots`, submissions by the fixed list. No tick counter is needed.

## Results

All bounds have 2 owners, 3 slots and 2 ops + 1 resubmit; 4 threads, depth-first, `sweep` profile (debug assertions on), the per-PR rows were last re-measured 2026-12-05 after log retention became fixed per namespace (ruling R68: every open of an existing namespace first Gets the newest `epoch/` record; #9 PR 3 Task 34; `prlimit --as` 4 GB, the test binary run directly, one test at a time), and the rows #15 changed (`ci()`, `ci_checkpoints()`, `trim_ci()`, `trim_ci_two_checkpoints()`) were re-measured 2026-12-27 on a loaded local machine, about 5 to 6 times slower than CI, so their local seconds are not CI times (projected CI is about 7.6 min for `model-check` and 10.7 min for `model-check-trim`; see the ratio table below). The wall times were measured on a machine under other load, so they are upper bounds; the state counts are exact. Every PR runs the first two searches (with `thinning_at_two_checkpoints` and `catches_planted_bug`) in the `model-check` job, and the trim searches and catches in the `model-check-trim` job; the weekly `model-check-full` workflow (`.github/workflows/model-check-full.yml`) runs the third, which combines the first two, and `trim_full()`, one job each, with `--ignored`.

| Bounds | Test | Unique states | Total | Max depth | Wall time | Peak memory |
|---|---|---|---|---|---|---|
| `ci()`: 1 crash, 1 fault, 0 checkpoints | `exhaustive_at_ci_bounds` (every PR) | 52,171,652 | 152,708,839 | 45 | 1,782 s | 959,424 KiB (the whole `model-check` job) |
| `ci_checkpoints()`: 1 crash, 0 faults, 1 checkpoint | `exhaustive_at_checkpoint_bounds` (every PR) | 21,197,388 | 69,379,029 | 42 | 1,025 s | 959,424 KiB (the whole `model-check` job) |
| `full()`: 1 crash, 1 fault, 1 checkpoint | `exhaustive_at_full_bounds` (weekly) | 237,779,534 | 798,561,625 | 45 | 2,268 s (GitHub runner) | unmeasured (under the runner's 16 GB) |
| 1 owner, 0 crashes, 0 faults, 2 checkpoints | `thinning_at_two_checkpoints` (every PR) | 553 | | | under 1 s | 4,724 KiB |
| `trim_ci()`: 1 crash, 0 faults, 1 checkpoint, keep 1, damage 1, reads | `trim_model_holds` (every PR) | 29,876,594 | 105,355,207 | 57 | 2,028 s | 632,184 KiB (the whole `trim_` run) |
| `trim_ci_two_checkpoints()`: 0 crashes, 0 faults, 2 checkpoints, keep 1, damage 1, reads | `trim_model_holds_at_two_checkpoints` (every PR) | 7,148,708 | 31,398,049 | 44 | 680 s | 632,184 KiB (the whole `trim_` run) |
| `trim_full()`: 1 crash, 0 faults, 2 checkpoints, keep 1, no damage, no reads | `trim_model_holds_full` (weekly) | 157,856,486 | 561,208,911 | 61 | 4,017 s (GitHub runner) | unmeasured |

The `trim_full()` row (ruling R45) checks a restarted owner meeting a rising floor, which neither per-PR trim search combines. It is not run locally (rulings R37, R45).

With a damage and reads it was measured once, on 2026-12-26 (a GitHub-hosted 4-core runner, run on PR #19's branch): 701,964,428 unique states, 2,979,496,911 total, max depth 64, 19,694 s (328 minutes), and every property held. That was one minute under the job's 330-minute limit, and a hosted job cannot run past 360, so a slightly slower runner would have cancelled it every week. The weekly bound now leaves out the damage and the reads: both per-PR trim searches (`trim_ci()` and `trim_ci_two_checkpoints()`) check them, and the weekly search is there for the crash and the rising floor together. Without them (2026-12-26, same runner type): 157,856,486 unique states (x0.22), 4,017 s (67 minutes), every property held.

**Successor check (#15, 2026-12-27; wall times on a loaded machine, so the ratios are what to read).** A serving owner now sends `Get epoch/<e+1>` with every Nth frozen batch and the next freeze waits for it (transition T30; the spec is `docs/superpowers/specs/2026-12-26-fence-chase-design.md`). The model runs it at `epoch_check_every: 1` (a check on every batch: the largest share of interleavings for the fewest batches; the default N = 4 is not what the model checks). It adds no property: the model's 3-slot bound caps what an owner can absorb anyway, and a fault on the check's Get legitimately extends any N+1 bound. `Owner::fence_absorbs` is outside the owner's `Eq`/`Hash`, so it does not split states. Every property and every reachability check held. The CI commands, measured one after the other against `5c7c64c` (core before the check, behaviourally `main`):

| Search | Before (unique, wall) | N = 4, the default (unique, wall) | N = 1, the model (unique, wall) | N = 1 over before |
|---|---|---|---|---|
| `ci()` | 34,189,898, 1,064 s | 50,403,008, 1,709 s | 52,171,652, 1,782 s | x1.53 states, x1.68 time |
| `ci_checkpoints()` | 13,560,222, 612 s | 20,291,334, 968 s | 21,197,388, 1,025 s | x1.56 states, x1.67 time |
| `trim_ci()` | 21,541,272, 1,485 s | not run | 29,876,594, 2,028 s | x1.39 states, x1.37 time |
| `trim_ci_two_checkpoints()` | 2,834,848, 258 s | not run | 7,148,708, 680 s | x2.52 states, x2.64 time |
| `model-check` job (`--skip trim_`) | 1,751 s (29:12 wall) | 2,736 s (45:36) | 2,830 s (47:11) | x1.61 |
| `model-check-trim` job (`trim_`) | 1,862 s (31:02) | not run | 2,918 s (48:39) | x1.57 |

Max depth: 43 to 45 (`ci()`), 40 to 42, 56 to 57, 43 to 44. Peak memory: 959,424 KiB (`model-check`, base 952,676), 632,184 KiB (`model-check-trim`, base 327,444). The two jobs took 4 min 43 s and 6 min 50 s on a GitHub runner before; scaled by the local ratios they are about 7.6 and 10.7 minutes, inside the 20-minute step. The bounds are unchanged. The trim catches stay fast (`SkipFenceWitness` 41 steps, 202.9 s; the rest under 2 s).

**Final fix wave, revision 3 (ruling R78).** Recovery now judges a `ckpt/` re-list stable when it adds no checkpoint to the union of every listing the attempt saw, not when it equals the previous one. `trim_model_holds_at_two_checkpoints` fell from 2,853,848 to 2,834,848 states (11,562,013 to 11,507,013 total): a re-list that shows only checkpoints already seen (GC deleted one between the List and its Get) no longer retries them. Control: the same tree with core's recovery reverted to before R78 gives 2,853,848 again, and with the union but no backoff on later re-lists 2,834,848 (the backoff never fires in this search). `ci()` (34,189,898), `ci_checkpoints()` (13,560,222), `trim_ci()` (21,541,272) and the thinning row (553) are unchanged. Walls on this run (load about 4): 279 s, 158 s, 385 s and 62 s; peaks 612,044, 168,252, 315,704 and 52,572 KiB.

**Task 34 (log retention fixed per namespace, ruling R68).** Every open of an existing namespace now Gets the newest `epoch/` record before it claims the next epoch, and that Get interleaves with every other response: `ci()` rose from 27,144,246 to 34,189,898 states (+26%, depth 39 to 43), `ci_checkpoints()` from 11,357,634 to 13,560,222 (+19%), `trim_ci()` from 18,468,830 to 21,541,272 (+17%) and `trim_ci_two_checkpoints()` from 2,831,736 to 2,853,848 (no crash, so only the first owner's open is new; the second opens a namespace the first created). The new `always` property `no owner closes InvalidConfig` holds in every search (every owner of a run opens with its setting). The `model-check` job's tests (`--skip trim_`) took 1,119.5 s and peaked at 958,864 KiB resident; `trim_model_holds` alone took 779.3 s (316,280 KiB) and the other trim tests together 92.6 s (54,540 KiB), on the loaded machine noted above. Task 34a measured the two jobs at 473.9 s and 521.0 s (`--skip trim_` peak 940,600 KiB, `trim_` 336,820 KiB) on the same tree's model, so the per-PR jobs take about 8 to 9 minutes on an idle 4-core machine, inside CI's 20-minute step.

**Task 33 (trim markers, a damage and reads).** Measured on the base commit first (the check crate had not run since Task 30 changed core), then after:

| Search | Task 28 (README) | Base of Task 33 (core after Tasks 30-32, old model) | After Task 33 |
|---|---|---|---|
| `ci()` | 27,144,246, depth 39 | 27,144,246, depth 39, 197 s | 27,144,246, depth 39, 199 s |
| `ci_checkpoints()` | 21,332,400, depth 42 | 11,357,634, depth 37, 111 s | 11,357,634, depth 37, 119.7 s (the Task 33 fix round's run) |
| thinning, 2 checkpoints | 1,715 | 553 | 553 |
| `trim_ci()` | 25,693,942, depth 53 | 12,958,642, depth 47, 166 s (fails: T27 unreachable) | 18,468,830, depth 54, 293 s |
| `trim_ci_two_checkpoints()` | 5,306,598, depth 45 | 560,730, depth 38, 10 s (fails: T27 unreachable) | 2,831,736, depth 42, 57 s |

- **The base drop is core's (Task 30).** The fence witness now lists `trim/` instead of `ckpt/` and then, conditionally, `sum/`; without log retention no marker exists, so it always serves, and the benign T27 (a compactor checkpointing and summarising an owner's own fence before its witness listed), which ruling R47 had excused, is gone. `ci()` has no checkpoints, so its one witness List was unconditional either way and it is unchanged. On the base, the old trim model wrote no markers, so no owner could restart and both trim searches failed their T27 reachability check.
- **Task 33's own cost.** It leaves the three searches without log retention unchanged (its new state is set only by violations, or with log retention). `trim_ci()` with markers alone (`WriteMarker` a separate action, no damage or reads) was 13,295,086 states (+2.6% on the base, 177 s), far under ruling P12's fallback (50% over 25,693,942, or 10 minutes), so `WriteMarker` stays separate there. The two-checkpoint search was 750,910 states with markers alone. A damage and reads then raised them to 18,468,830 (+39%) and 2,831,736 (x3.8); both stay under P12's limits, so they are on in both per-PR searches, not only the two-checkpoint one.
- **Reads are not counted.** A `Read` changes only the evidence it leaves (a reach flag, or a violation), so it is offered in every state with a history marker instead of once per run; the counts above include its few flag-split states.

The trim rows were re-measured after Task 28's review fixes: `Land` only onto an absent key (an orphan that would change nothing no longer counts as landing), the steady-state `PlanGc` pass, and planned keys restricted to stored ones. Net, `trim_ci()` fell from 26,032,948 to 25,693,942 states and the two-checkpoint search rose from 5,306,510 to 5,306,598, so the steady-state pass is nearly free (with one checkpoint the floor cannot rise, so its range is mostly empty; it plans by number only in the two-checkpoint and weekly searches).

The `full()` row was measured by the first weekly run (2026-12-06, run by hand after #17 merged; a GitHub-hosted 4-core runner): 237,779,534 unique states, x1.8 the 132,325,872 before the fence witness, and all properties hold. It is not run locally: it exceeds the 4 GB local cap (ruling R37). In that run and the next two weekly runs `trim_full()` shared the job's 120 minutes and was cancelled unfinished, so each search now has its own job (see the `trim_full()` notes above for its bounds). The second measurement of `full()` (2026-12-26) took 2,341 s.

Peak memory per search is `/usr/bin/time -v`'s maximum resident set size of the test binary run alone (`--exact <test>`, after the build, so no compiler in it; Task 33 fix round). The catches and targeted searches peak at 5-37 MB (`SkipFenceWitness` 36,476 KiB, the rest under 11 MB), `catches_planted_bug` at 181,144 KiB and `catch_control_follows_an_unmutated_path` at 293,384 KiB (breadth-first). After Task 33, the per-PR `model-check` job's tests (`--skip trim_`) took 315.4 s (5:19 wall, including a rebuild) and peaked at 639,456 KiB resident (the rebuild's compiler; the same job without a rebuild on the base peaked at 405,052 KiB in 5:10); the `model-check-trim` job's (`trim_`) took 361.3 s (6:05 wall) and peaked at 321,468 KiB (`/usr/bin/time`, maximum resident set size). The trim catches took 0.1 s each (`SkipTrimMarker` 23 steps, `DeleteBeforeMarker` 26, `GcDeletesFences` 15-24, `GcUsesUnsummarisedFloor` 18-22) and 8-13 s (`SkipFenceWitness`, 34-37 steps); depth-first search on several threads finds a different counterexample each run. (Before Task 33: 428.9 s and 521.7 s for the two jobs, `SkipFenceWitness` 11-31 s, `GcUsesUnsummarisedFloor` 43-78 s.)

Task 28 left the per-PR state counts unchanged (the owner's new `check_break` phase and restart floor from Task 27 had not moved them either: 27,144,246, 21,332,400 and 1,715, as after Task 25). Its new state (`history`, `ever_deleted`, `pending_deletes`, the trim evidence) stays empty or false without log retention. Its new reachability checks first cost the per-PR searches time, as trivially true checks: Stateright evaluates every `sometimes` property in every state and, each time one holds, inserts the path into its discovery map, so six more always-true checks slowed `ci()` from 245.6 s (the base commit, measured on the same machine the same day) to 302.5 s. Listing only the checks the bounds allow (old and new) brought it to 205.9 s, and the checkpoint bounds from 229.6 s (base) to 222.6 s.

The safety properties and both self-checks hold in each. Every reachability check that a row's bounds allow finds an example there (`thinning_at_two_checkpoints` and `trim_model_holds_at_two_checkpoints` require only the checks they are for: without a crash or a fault nothing is orphaned). The whole per-PR test run took 242 s with a peak of 352,796 KiB (about 0.36 GB) resident (re-run 2026-12-04 beside the full search: 326.5 s, 351,552 KiB; the time is inflated by the contention) (`/usr/bin/time`, maximum resident set size); the full search, re-measured on 2026-12-04 with the "an owner loads a checkpoint" flag in the state (4 threads, `prlimit` 4 GB, other tests running beside it, so its time is an upper bound), took 1,546.6 s and peaked at 2,387,024 KiB (about 2.44 GB). The flag raised the full bounds from 110,938,736 to 132,325,872 unique states (+19%), as it raised the checkpoint bounds from 6,658,436 to 7,823,964.

The fence witness (#9 PR 3, Task 25) raised the per-PR counts: `ci()` from 18,940,996 to 27,144,246 unique states (+43%, depth 37 to 39, 166 s to 241 s), the checkpoint bounds from 7,823,964 to 21,332,400 (x2.7, depth 35 to 42, 75 s to 224 s) and the thinning row from 505 to 1,715. Every recovery now lists `ckpt/` once more after its fence lands, and that List interleaves with every other response; with a checkpoint, the compactor can also checkpoint (and summarise) a recovering owner's fence before the witness answers, which adds the `sum/` List and the T27 restart. The per-PR run took 465 s (7.8 min, peak 369,528 KiB resident). The full bounds (weekly) were not re-measured; they will grow by a similar factor.

### The trim model (Task 28)

The trim bounds are not the plan's (2 owners, 4 slots, 2 ops + resubmit, 1 crash, 0 faults, 2 checkpoints, keep 1): that search ran over 10 minutes (killed at 596 s and 612 MB, still growing) before the reductions below, and its three-slot version did not finish in 580 s. With the reductions (the compactor writes only above the newest checkpoint; one GC pass at a time), measured with a 4-thread time limit:

| Bounds (owners, slots, ops, crashes, faults, checkpoints, keep) | Unique states | Time | Reached |
|---|---|---|---|
| 2, 3, 2, 0, 0, 2, 1 | 5,306,510 | 88 s | deletes, junk fences in holes, T27, the stale serving owner at a kept fence |
| 2, 4, 2, 0, 0, 2, 1 | 7,394,344 | 124 s (cut off) | the same; no junk replay, no T28 |
| 2, 3, 2, 1, 0, 1, 1 | 26,032,948 | 365-381 s | everything but the stale serving owner: junk replay and T28 need the crash |
| 2, 3, 2, 1, 0, 1, 1, orphaned log puts dropped | 22,250,504 | 324 s | the same (keeping orphaned log puts costs 17%) |
| 2, 3, 2, 1, 0, 2, 1 | over 54,940,370 | over 900 s (cut off) | everything |

So every PR checks two searches (and the weekly workflow the combined bound): `trim_ci()` (the crash: a restarted third owner replays a stale owner's junk fence, breaks the hash chain at the floor and restarts on the failure witness by a marker, T28) and `trim_ci_two_checkpoints()` (the rising floor). Until Task 30 the second also reached rule 1 across a hole, through a benign T27 that revision 3 removed (see the Task 33 notes above); it is now shown at four slots by `trim_reaches_stale_put_at_kept_fence`. Fewer bounds lose T28. The two searches, the five catches and that targeted search take about 9 minutes locally on an idle machine (521 s, Task 34a), in their own CI job.

What the trim model shows, with zero faults:

- **Below-floor recovery.** Owners recover below a floor: an owner that listed `ckpt/` before the floor's checkpoint was written probes into the deleted range, fences into a hole (a junk fence, "a junk fence lands in a GC hole"), and its witness, listing `trim/`, restarts it (T27), proven by the pass's marker.
- **A stale owner replaying another owner's junk fence (Task 27's F1).** Reached at `trim_ci()`: a restarted owner that listed `ckpt/` before the floor's checkpoint replays the junk fence a stale owner put into a hole, meets the broken `prev_hash` at the next real slot, lists `trim/` and restarts on the marker above its suspect (T28, spec section 3.6.7; the `sum/` listing of ruling R39 is gone). Every safety property holds in every such state.
- **Damage (Task 33).** After a damage to one object of `Needed(G)`, some owner closes `Corrupt` (in both per-PR searches) and none closes `HistoryTrimmed`; every read at or above `q_g` is the history's state or `Corrupt`, and reads below the floor return `Trimmed`. No owner or read is ever `Corrupt` without the damage, and every restart names a stored marker above its suspect.
- **Rule 1 across a hole** (a stale serving owner meeting a kept fence above a hole) is no longer reached at three slots: the only deletable segment below a kept fence there was an owner's second fence after the benign T27, which revision 3 removed; every epoch start is kept, the one value write is pinned, and a crash only adds another fence. That structural argument is the reason `trim_full()` no longer requires it (rulings R65, R67). A targeted depth-first search of the weekly `trim_full()` bound (damage and reads off) is supporting evidence only: it found no example before its 300 s limit stopped it (16,118,022 states, 315 MB), so it was not exhaustive. With a fourth slot it is reached at once: `trim_reaches_stale_put_at_kept_fence` (every PR; 4 slots, no crash, 1 checkpoint) stops at the first example, about 26 steps and 15,000 states in 0.2 s, and requires that no safety property fails on the way. (4 slots and 2 checkpoints: 30 steps, 10,713 states; 4 slots and a crash: 28 steps, 16,253 states.)

`ci()` fell from 43,967,668 states to 18,940,996 because owners stopped checkpointing in Task 16, when the compactor took over (first re-measured in Task 19): their checkpoint puts, lists and thinning deletes no longer interleave with every other response. The compactor's checkpoint, which restarted owners then load, multiplies the space about sixfold, hence the split.

History of the `ci()` search before Task 16, when owners checkpointed:

The ratio checkpoint trigger raised the count from 31,225,910 to 33,347,978 unique states (+6.8%): the owner now remembers C, the size of the last checkpoint written or loaded, as part of its state, and a checkpoint can fire after one segment instead of every second one, so more interleavings with in-flight checkpoint puts exist. Before it, the counts were unchanged by time-embedded op ids, `Input::WallClock` and expiry (checked again 2026-12-04 at the same bounds): the model sends no wall clock, so no owner ever raises a cutoff, its op ids carry time 0, and `window_us` is pinned at 0 in `owner_config`.

Checkpoint thinning raised the count from 33,347,978 to 43,967,668 unique states (+31.8%) and the depth from 38 to 42. The owner then listed `ckpt/` and deleted older checkpoints after each confirmed one (`keep_checkpoints: 1` in the model's `owner_config`; the model's storage already applied `Delete`), so the in-flight list and deletes interleave with every other response, and a restarted owner can list a checkpoint that a live owner's delete then removes. The model does not fault deletes (no ambiguous or transient answers) and drops a crashed owner's pending deletes instead of landing them late; the simulator covers faulted deletes. The five properties still hold.

Adaptive group commit (`max_put_rate`, `target_ops_per_segment`) left the counts unchanged at 43,967,668 unique and 123,555,225 total states (2026-12-04, 380 s): the owner's new `Pacing` state is written only when its knob is set, and the model sets neither.

Depth-first search: breadth-first keeps the whole frontier of full owner states and ran out of memory (over 20 GB) at 2 owners, 3 slots, 1 crash, 1 fault. Depth-first keeps fingerprints and the current paths and visits the same states.

### Compactor actions (Task 19)

The model's per-state work is memoised per thread by bytes (`memo.rs`): segment decoding for the properties, the compactor's replay of `log/1..=n`, and a checkpoint's decode, sha256 and summary. Each memo caches a pure function of its key and stays outside `State`, so hashing and equality are unchanged (the state counts were identical before and after). The actions are offered on cheap key checks and `next_state` does the replay. Measured with `checkpoints: 1`: 1 crash, 0 faults 88.5 s before, 65-67 s after; 0 crashes, 1 fault 14.2 s before, 9.1 s after (980,586 states); with `checkpoints: 0`, 1 crash, 0 faults 10.1 s before, 7.6 s after (1,118,924 states). The full bounds took over 24.6 min before (killed) and under 20 min after, still over the 10 minutes a PR may spend, so they run weekly.

### Bounds tuning

The brief's starting point was 2 owners, 3 slots, 2 ops + resubmit, 1 crash, 2 faults, to be raised toward 3 owners and 4 slots. Measured (4 threads, depth-first, release, unless noted). All rows but the last two `2, 3, 2, 1, 1` rows are from the first version (probe window 2, submissions to live owners only, crashes of closed owners allowed):

| Bounds (owners, slots, ops, crashes, faults) | Unique states | Time | |
|---|---|---|---|
| 2, 3, 2, 0, 0 | 23,660 | 0.1 s | |
| 2, 3, 2, 1, 0 | 2,150,068 | 9 s | |
| 2, 3, 2, 0, 1 | 427,908 | 2.5 s | |
| 2, 3, 2, 1, 1 | 41,595,954 | 200 s | first CI version |
| 2, 3, 2, 1, 1 | 50,903,908 | 277 s | plus submissions to closed owners and the orphan-landed flag |
| **2, 3, 2, 1, 1** | **31,225,910** | **157 s** | **CI: the same with a probe window of 1** |
| 2, 3, 2, 1, 1 | 31,225,910 | 216 s | the same in the `sweep` profile (debug assertions on), before the ratio trigger |
| 2, 3, 2, 1, 1 | 33,347,978 | 262 s | with the ratio checkpoint trigger (`sweep` profile) |
| **2, 3, 2, 1, 1** | **43,967,668** | **391 s** | **CI as run: with checkpoint thinning (`sweep` profile)** |
| 2, 3, 1, 1, 2 | 33,072,132 | 135 s | one op only: no conflicts, and "one op per seq" is vacuous |
| 2, 2, 2, 1, 2 | over 61,700,000 | did not finish in 290 s | |
| 2, 3, 2, 1, 2 | | not attempted: each fault multiplies the space by about 20 | |

With `faults: 1`, no run combines two faults: for example, an ambiguous epoch claim followed by an ambiguous segment put, two failed attempts at one slot, or an ambiguous put whose resolving read is then transient.

Each fault multiplies the space by roughly 20 and the crash by roughly 90, so 2 faults, 3 owners or 4 slots are out of reach of a CI run (the CI step allows 20 minutes; the per-PR searches take about 4). Configuration costs, measured along the way: a 1 us batching window doubled the space (2, 3, 2, 1, 0: 6,562,338 against 3,124,396 states, before abandoned requests were turned into orphans), and an op deadline multiplied the space by about 30 (2, 3, 2, 0, 0: 2,342,552 states with a 4 us deadline and a 1 us window, against 79,516 without the deadline).

## What the model abstracts away

- **Time and latency.** No clock: a response arrives whenever the checker chooses, and a tick jumps to the owner's next wake. Interleaving covers every ordering of responses, so latency is the order of events, not a duration.
- **List ordering.** Lists return keys sorted; the owner does not depend on the order (it takes the maximum epoch and sorts checkpoints).
- **Op deadlines.** Off, so no deadline `Unknown` acks (they only affect acks; the simulator covers them). A closing owner still acks `Unknown`.
- **Permanent errors, corrupt objects, blobs and checkpoint damage.** Not injected, except the trim model's one `Damage` (a flipped byte in a log slot or checkpoint of `Needed(G)`, after which the compactor stops); content is inline (one byte), so no blob puts. The simulator covers the rest.
- **Faulted deletes.** Thinning's deletes are answered honestly (never ambiguous or transient), and a crashed owner's pending deletes are dropped. The simulator injects both.
- **Late landing of ambiguous puts.** A put answered `Ambiguous` either landed before the answer (`LandedAmbiguous`) or never lands (`NotLandedAmbiguous`), as in the simulator. Real S3 can land a timed-out put later, after the owner has read the slot as empty; the model does not explore that (only orphaned puts of crashed, closed or abandoned requests land late).
- **Duplicate delivery.** Each response is delivered at most once.
- **The GC compactor (trim model).** Atomic and honest: `WriteCheckpoint` replays history (a real compactor follows from a checkpoint at or above every hole) and, with log retention, writes only above the newest stored checkpoint (a real one lists first; core's `CompactorSkipsListBeforeCheckpoint` guards that); `PlanGc` plans from one consistent view, one pass at a time (no two racing compactors' passes), and drops planned keys that are not stored (a real steady-state pass deletes by number; a refill landing there later waits for the next pass); the floor's summary is the one built from the checkpoint's bytes, as a compactor holds the summaries it wrote (the stored one whenever the floor is summarised); a pass that plans no delete writes no marker; one marker kind (the only kind since spec section 3.6.11: a namespace never mixes a thinner with GC, so a read's boundary is `q_g`). Deletes are never faulted. The simulator's `--faults trim` covers racing compactors and faulted deletes.
- **Batching window.** Zero; group commit still happens behind the in-flight batch.
- **Bounds.** Everything above is exhaustive only within the bounds in the results table; on every PR, a checkpoint never meets a fault in one run (the weekly search covers that).

Liveness is out of scope.
