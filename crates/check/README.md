# cambiumdb-check

Exhaustive bounded model checking of the real `cambiumdb-core` owner with [Stateright](https://github.com/stateright/stateright). The simulator samples random runs; this crate visits every reachable state at small bounds and checks five safety properties (and two self-checks of the model) in each one. Not part of the wasm build.

It runs in the workspace's `sweep` profile (release speed with debug assertions on), so core's `debug_assert!`s (one batch in flight, client-tag reuse, phase consistency) are checked in every state the search visits. CI runs it in its own `model-check` job.

```sh
cargo test -p cambiumdb-check --profile sweep -- --test-threads=1   # each test uses 4 checker threads
cargo test -p cambiumdb-check --profile sweep -- --ignored          # the full bounds (weekly in CI)
```

## The model

`model::OwnerModel` drives real `Owner`s exactly as the simulator does (each input, then drain `poll()`) and plays the world around them:

- **Owners.** `owners` slots, all started at once, so they race for the epoch from the first step. `Crash` drops a live (not closed) owner; `Start` puts a fresh one (a new instance id) in the empty slot. Crashes count against `crashes`.
- **Storage.** A `BTreeMap<Key, Bytes>` with create-only puts. Each outstanding request can be answered at any time, in any order (`Respond`): `Normal` is the honest answer; a put may instead be answered `Ambiguous` having landed or not, and any request `Transient`. Each faulty answer counts against `faults`.
- **Orphaned puts.** The puts of a crashed or closed owner, and those it has abandoned (`Owner::awaits` is false), stay on the wire: `Land` applies one at any later point, or it never lands. Their reads are dropped, since nobody listens.
- **Time** is abstract. `Tick` advances the clock to the owner's armed `WakeAt` and delivers `Input::Tick`.
- **Clients.** A fixed list of submissions, each made at most once, to any owner, closed ones included (they ack `NotCommitted` at once): `ops` distinct ops that all write path `a` (all but the first require `a` absent, so the order decides `Committed` versus `Conflict`), then op 0 again under the same `op_id`.
- **Compactor.** Owners do not checkpoint; the compactor is three atomic actions. `WriteCheckpoint(n)` replays `log/1..=n` from storage and puts `ckpt/<n>-<last_seq>` (core's `keys::ckpt`) when absent; `WriteSummary(n)` later, as a separate action, puts that checkpoint's summary (`keys::sum`); `Thin` deletes every checkpoint but the newest, and their summaries. `checkpoints` caps `WriteCheckpoint`s over the run. A restarted owner lists and loads the checkpoint.
- **Boundary.** A state with `log/<slots + 1>` is outside the search.

### Properties (`Property::always`)

The log is read by decoding every `log/` object with `encoding::decode_segment`.

| Name | Holds when |
|---|---|
| committed acks are in the log once, at their seq | every `Committed { seq }` ack's op id appears in the log as `Committed` exactly once, at `seq` |
| no two owners ack different ops at one seq | no two `Committed` acks at one seq name different op ids |
| epochs never decrease along the log | segment epochs are non-decreasing in slot order (and every segment decodes) |
| fenced owners never ack Committed afterwards | no `Committed` ack follows its owner's `Closed(Fenced)` |
| one op_id commits at most once and its acks agree | no op id is logged `Committed` twice, and all `Committed`/`Conflict` acks of one op id are equal |

Two more `always` checks are self-checks of the model, not properties of the owner: the model's compactor is atomic and writes from the same replay the check uses, so they fail only if the model (or its memos) is wrong. The real compactor's checkpoint and thinning logic is tested in core and the simulator.

| Name | Holds when |
|---|---|
| model self-check: checkpoints equal the replay of the log, summaries match their key | every `ckpt/<n>` equals the encoded replay of `log/1..=n` and records segment `n`; every summary decodes to the segment and last seq its key names and, while its checkpoint is stored, that checkpoint's sha256 (a summary may outlive its checkpoint: the real compactor deletes the checkpoint first) |
| model self-check: thinning never deletes the newest checkpoint | the newest checkpoint ever written is still stored |

### Reachability checks (`Property::sometimes`)

`assert_properties` also requires an example of each of these, so a bound or configuration change that makes a safety property vacuous fails the test: a `Committed` ack, a `Conflict` ack, one op id acked `Committed`/`Conflict` twice (the resubmit), the top log slot (`log/<slots>`) written, an orphaned put landing, and an ack after `Closed(Fenced)` (which is what makes "fenced owners never ack Committed afterwards" non-vacuous). When the bounds allow a checkpoint, also a checkpoint written, one present without its summary and one with it; when they allow a checkpoint and a crash, an owner whose recovery starts from a stored checkpoint (its Get answered with the bytes, it leaves `load_checkpoint` with its index ending at that checkpoint); when they allow two checkpoints, a checkpoint thinned. A check whose condition the bounds rule out passes trivially.

`catches_planted_bug` turns on core's `Mutation::AckBeforeDurable` (via the `mutation-testing` feature, set in every checker thread) and requires a counterexample to the first property; breadth-first search finds one in 6 steps (one submission and five honest answers: the owner recovers, puts the batch and acks it before the put is answered).

### Owner configuration

Small so the state stays bounded: no batching window (`window_us: 0`; a batch freezes as soon as nothing is in flight, and ops arriving while one is in flight share the next batch, up to `max_batch_ops: 2`), no op deadline, 1 us backoff and a probe window of 1 (one tail Get at a time; core's recovery tests cover out-of-order probe completion).

### Why the search is finite

Time only moves on a `Tick`, and with no window and no deadline the only timers are backoff retries. Every retry follows a faulty answer (a transient or ambiguous response, or a slot read that finds nothing after a put that did not land), so ticks are bounded by `faults` and the clock never runs away. Epoch claims are bounded by owner starts, segments by `slots`, submissions by the fixed list. No tick counter is needed.

## Results

All bounds have 2 owners, 3 slots and 2 ops + 1 resubmit; 4 threads, depth-first, `sweep` profile (debug assertions on), measured 2026-12-04 with the compactor actions. Every PR runs the first two searches (with `thinning_at_two_checkpoints` and `catches_planted_bug`, about 8 min in all locally since the fence witness); the weekly `model-check-full` workflow (`.github/workflows/model-check-full.yml`) runs the third, which combines them, with `--ignored`.

| Bounds | Test | Unique states | Total | Max depth | Wall time | Peak memory |
|---|---|---|---|---|---|---|
| `ci()`: 1 crash, 1 fault, 0 checkpoints | `exhaustive_at_ci_bounds` (every PR) | 27,144,246 | 76,359,109 | 39 | 241 s | |
| `ci_checkpoints()`: 1 crash, 0 faults, 1 checkpoint | `exhaustive_at_checkpoint_bounds` (every PR) | 21,332,400 | 62,799,303 | 42 | 224 s | |
| `full()`: 1 crash, 1 fault, 1 checkpoint | `exhaustive_at_full_bounds` (weekly) | 132,325,872 | 428,489,339 | 39 | up to 1,547 s (contended) | 2.44 GB |
| 1 owner, 0 crashes, 0 faults, 2 checkpoints | `thinning_at_two_checkpoints` (every PR) | 1,715 | | | under 1 s | |

The five safety properties and both self-checks hold in each. Every reachability check that a row's bounds allow finds an example there (with no checkpoint, the checkpoint checks pass trivially; the thinning check needs the fourth row's two checkpoints). The whole per-PR test run took 242 s with a peak of 352,796 KiB (about 0.36 GB) resident (re-run 2026-12-04 beside the full search: 326.5 s, 351,552 KiB; the time is inflated by the contention) (`/usr/bin/time`, maximum resident set size); the full search, re-measured on 2026-12-04 with the "an owner loads a checkpoint" flag in the state (4 threads, `prlimit` 4 GB, other tests running beside it, so its time is an upper bound), took 1,546.6 s and peaked at 2,387,024 KiB (about 2.44 GB). The flag raised the full bounds from 110,938,736 to 132,325,872 unique states (+19%), as it raised the checkpoint bounds from 6,658,436 to 7,823,964.

The fence witness (#9 PR 3, Task 25) raised the per-PR counts: `ci()` from 18,940,996 to 27,144,246 unique states (+43%, depth 37 to 39, 166 s to 241 s), the checkpoint bounds from 7,823,964 to 21,332,400 (x2.7, depth 35 to 42, 75 s to 224 s) and the thinning row from 505 to 1,715. Every recovery now lists `ckpt/` once more after its fence lands, and that List interleaves with every other response; with a checkpoint, the compactor can also checkpoint (and summarise) a recovering owner's fence before the witness answers, which adds the `sum/` List and the T27 restart. The per-PR run took 465 s (7.8 min, peak 369,528 KiB resident). The full bounds (weekly) were not re-measured; they will grow by a similar factor.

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
- **Permanent errors, corrupt objects, blobs and checkpoint damage.** Not injected; content is inline (one byte), so no blob puts. The simulator covers these.
- **Faulted deletes.** Thinning's deletes are answered honestly (never ambiguous or transient), and a crashed owner's pending deletes are dropped. The simulator injects both.
- **Late landing of ambiguous puts.** A put answered `Ambiguous` either landed before the answer (`LandedAmbiguous`) or never lands (`NotLandedAmbiguous`), as in the simulator. Real S3 can land a timed-out put later, after the owner has read the slot as empty; the model does not explore that (only orphaned puts of crashed, closed or abandoned requests land late).
- **Duplicate delivery.** Each response is delivered at most once.
- **Batching window.** Zero; group commit still happens behind the in-flight batch.
- **Bounds.** Everything above is exhaustive only within the bounds in the results table; on every PR, a checkpoint never meets a fault in one run (the weekly search covers that).

Liveness is out of scope.
