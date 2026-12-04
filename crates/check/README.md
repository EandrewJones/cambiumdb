# cambiumdb-check

Exhaustive bounded model checking of the real `cambiumdb-core` owner with [Stateright](https://github.com/stateright/stateright). The simulator samples random runs; this crate visits every reachable state at small bounds and checks five safety properties in each one. Not part of the wasm build.

It runs in the workspace's `sweep` profile (release speed with debug assertions on), so core's `debug_assert!`s (one batch in flight, client-tag reuse, phase consistency) are checked in every state the search visits. CI runs it in its own `model-check` job.

```sh
cargo test -p cambiumdb-check --profile sweep -- --test-threads=1   # each test uses 4 checker threads
```

## The model

`model::OwnerModel` drives real `Owner`s exactly as the simulator does (each input, then drain `poll()`) and plays the world around them:

- **Owners.** `owners` slots, all started at once, so they race for the epoch from the first step. `Crash` drops a live (not closed) owner; `Start` puts a fresh one (a new instance id) in the empty slot. Crashes count against `crashes`.
- **Storage.** A `BTreeMap<Key, Bytes>` with create-only puts. Each outstanding request can be answered at any time, in any order (`Respond`): `Normal` is the honest answer; a put may instead be answered `Ambiguous` having landed or not, and any request `Transient`. Each faulty answer counts against `faults`.
- **Orphaned puts.** The puts of a crashed or closed owner, and those it has abandoned (`Owner::awaits` is false), stay on the wire: `Land` applies one at any later point, or it never lands. Their reads are dropped, since nobody listens.
- **Time** is abstract. `Tick` advances the clock to the owner's armed `WakeAt` and delivers `Input::Tick`.
- **Clients.** A fixed list of submissions, each made at most once, to any owner, closed ones included (they ack `NotCommitted` at once): `ops` distinct ops that all write path `a` (all but the first require `a` absent, so the order decides `Committed` versus `Conflict`), then op 0 again under the same `op_id`.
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

### Reachability checks (`Property::sometimes`)

`assert_properties` also requires an example of each of these, so a bound or configuration change that makes a safety property vacuous fails the test: a `Committed` ack, a `Conflict` ack, one op id acked `Committed`/`Conflict` twice (the resubmit), a checkpoint written, the top log slot (`log/<slots>`) written, an orphaned put landing, and an ack after `Closed(Fenced)` (which is what makes "fenced owners never ack Committed afterwards" non-vacuous).

`catches_planted_bug` turns on core's `Mutation::AckBeforeDurable` (via the `mutation-testing` feature, set in every checker thread) and requires a counterexample to the first property; breadth-first search finds one in 6 steps (one submission and five honest answers: the owner recovers, puts the batch and acks it before the put is answered).

### Owner configuration

Small so the state stays bounded: no batching window (`window_us: 0`; a batch freezes as soon as nothing is in flight, and ops arriving while one is in flight share the next batch, up to `max_batch_ops: 2`), no op deadline, 1 us backoff, a checkpoint trigger of `min_segments: 1, max_segments: 2` (so a restarted owner can load one within 3 slots; the ratio can fire on a single segment, the cap forces one at two) and a probe window of 1 (one tail Get at a time; core's recovery tests cover out-of-order probe completion).

### Why the search is finite

Time only moves on a `Tick`, and with no window and no deadline the only timers are backoff retries. Every retry follows a faulty answer (a transient or ambiguous response, or a slot read that finds nothing after a put that did not land), so ticks are bounded by `faults` and the clock never runs away. Epoch claims are bounded by owner starts, segments by `slots`, submissions by the fixed list. No tick counter is needed.

## Results

`Bounds::ci()`: 2 owners, 3 slots, 2 ops + 1 resubmit, 1 crash, 1 fault.

| | |
|---|---|
| unique states | 43,967,668 |
| total states generated | 123,555,225 |
| max depth | 42 |
| wall time | 384 s, 4 threads, depth-first, `sweep` profile (debug assertions on; 2026-12-04, with checkpoint thinning). 262 s before thinning, 157 s in release before the ratio trigger (2026-12-03) |
| peak memory | 0.64 GB resident (`/usr/bin/time -v`, 654,468 kB maximum resident set size, 2026-12-04); 0.61 GB before thinning |
| result | all five properties hold; all seven reachability checks find an example |

The ratio checkpoint trigger raised the count from 31,225,910 to 33,347,978 unique states (+6.8%): the owner now remembers C, the size of the last checkpoint written or loaded, as part of its state, and a checkpoint can fire after one segment instead of every second one, so more interleavings with in-flight checkpoint puts exist. Before it, the counts were unchanged by time-embedded op ids, `Input::WallClock` and expiry (checked again 2026-12-04 at the same bounds): the model sends no wall clock, so no owner ever raises a cutoff, its op ids carry time 0, and `window_us` is pinned at 0 in `owner_config`.

Checkpoint thinning raised the count from 33,347,978 to 43,967,668 unique states (+31.8%) and the depth from 38 to 42. The owner now lists `ckpt/` and deletes older checkpoints after each confirmed one (`keep_checkpoints: 1` in the model's `owner_config`; the model's storage already applied `Delete`), so the in-flight list and deletes interleave with every other response, and a restarted owner can list a checkpoint that a live owner's delete then removes. The model does not fault deletes (no ambiguous or transient answers) and drops a crashed owner's pending deletes instead of landing them late; the simulator covers faulted deletes. The five properties still hold.

Adaptive group commit (`max_put_rate`, `target_ops_per_segment`) left the counts unchanged at 43,967,668 unique and 123,555,225 total states (2026-12-04, 380 s): the owner's new `Pacing` state is written only when its knob is set, and the model sets neither.

Depth-first search: breadth-first keeps the whole frontier of full owner states and ran out of memory (over 20 GB) at 2 owners, 3 slots, 1 crash, 1 fault. Depth-first keeps fingerprints and the current paths and visits the same states.

### Compactor actions (Task 19)

Owners no longer checkpoint, so the model has the compactor as three atomic actions: `WriteCheckpoint(n)` (replays `log/1..=n` from storage and puts `ckpt/<n>` when absent), `WriteSummary(n)` (a later, separate put of `sum/<n>-<last_seq>`) and `Thin` (deletes every checkpoint but the newest and their summaries). `Bounds::checkpoints` caps `WriteCheckpoint`s over the run (1 in `ci()`, so `Thin` is reached only by `thinning_at_two_checkpoints`, a small search with 2). Two more safety properties: checkpoints equal the replay of the log and summaries match their checkpoint, and thinning never deletes the newest checkpoint. Restarted owners now load the checkpoint, which multiplies the space.

Measured (4 threads, depth-first, `sweep` profile, 2 owners, 3 slots, 2 ops), unique states and time with `checkpoints` 0 against 1: crashes 0, faults 1: 232,638 (2.0 s) against 980,586 (13.7 s); crashes 1, faults 0: 1,118,924 (10.1 s) against 6,658,436 (90.7 s). The full `ci()` run (1 crash, 1 fault, 1 checkpoint) did not finish in 24.6 min (1.24 GB resident), against 44.0M states and 6.5 min before. The CI bounds need reducing or the search cutting down before this lands; see the Task 19 report.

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

Each fault multiplies the space by roughly 20 and the crash by roughly 90, so 2 faults, 3 owners or 4 slots are out of reach of a CI run (the CI step allows 20 minutes; the current search takes about 6.5). Configuration costs, measured along the way: a 1 us batching window doubled the space (2, 3, 2, 1, 0: 6,562,338 against 3,124,396 states, before abandoned requests were turned into orphans), and an op deadline multiplied the space by about 30 (2, 3, 2, 0, 0: 2,342,552 states with a 4 us deadline and a 1 us window, against 79,516 without the deadline).

## What the model abstracts away

- **Time and latency.** No clock: a response arrives whenever the checker chooses, and a tick jumps to the owner's next wake. Interleaving covers every ordering of responses, so latency is the order of events, not a duration.
- **List ordering.** Lists return keys sorted; the owner does not depend on the order (it takes the maximum epoch and sorts checkpoints).
- **Op deadlines.** Off, so no deadline `Unknown` acks (they only affect acks; the simulator covers them). A closing owner still acks `Unknown`.
- **Permanent errors, corrupt objects, blobs and checkpoint damage.** Not injected; content is inline (one byte), so no blob puts. The simulator covers these.
- **Faulted deletes.** Thinning's deletes are answered honestly (never ambiguous or transient), and a crashed owner's pending deletes are dropped. The simulator injects both.
- **Late landing of ambiguous puts.** A put answered `Ambiguous` either landed before the answer (`LandedAmbiguous`) or never lands (`NotLandedAmbiguous`), as in the simulator. Real S3 can land a timed-out put later, after the owner has read the slot as empty; the model does not explore that (only orphaned puts of crashed, closed or abandoned requests land late).
- **Duplicate delivery.** Each response is delivered at most once.
- **Batching window.** Zero; group commit still happens behind the in-flight batch.
- **Bounds.** Everything above is exhaustive only within `Bounds::ci()`.

Liveness is out of scope.
