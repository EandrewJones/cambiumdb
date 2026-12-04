# Steppable simulator API and scenarios

Date: 2026-12-03. Builds on the verification slice spec (`2026-12-03-verification-slice-design.md`), whose wasm32 guard keeps the simulator library buildable for the browser. The page itself lives in the user's website repo; this slice gives it an engine to drive.

## Why

The next blog posts are about the simulator, and the user wants readers to watch a run step by step in the browser: an op arrives, a put goes out, it comes back ambiguous, a pause lets a replacement owner overtake, the fence races, an invariant holds or breaks. Today a run can only be taken as a whole. `simulate()` (in `crates/sim/src/real.rs`) drives it to the end and hands back a finished `RealRun`. Stepping by hand with `Sim::step()` gives a different run from the same seed, because the crash and pause draws live in `Sim::run()`'s loop, not in `step()`. The page also needs a stream of what happened at each step and a cheap picture of the state, and neither exists.

Watching seeds is not enough for teaching. To show a specific behaviour (a put that lands but reports ambiguous, a checkpoint with a flipped byte, an owner paused just before its replacement's fence) the author must be able to make it happen on purpose. So this slice also adds **scenarios**: a seed plus a list of forced faults and forced crashes or pauses, replayed the same way in the browser and on the CLI.

## How it works today (checked against the code)

- `Sim::step()` pops the earliest queued event, advances the clock, adds 1 to `steps` and dispatches. Events are a client submission arriving, a storage reply, an owner timer, and three more the request did not list: the zombie run's second owner starting, a pause ending (`Resume`, which also sends the resumed owner traffic), and an input held during a pause being delivered. An event addressed to an older generation of a slot (its owner crashed) is dropped, but its storage effect still applies and it still counts as a step. `step()` ignores the step cap and an invariant violation.
- `Sim::run()` loops: stop on a violation or the step cap, otherwise `step()`, then one crash draw and one pause draw. A rate of 0.0 makes no draw, so runs without that fault keep their random stream.
- `simulate()` calls `run()` (its report is discarded), sets both rates to 0, starts one more owner and calls `run()` again; that second report is the one returned. The last owner starts even when the first phase stopped on a violation or the cap, and starting it draws from the RNG (its instance id, then the latency and fault of its first requests).
- Between steps the caller can read each owner's machine and `phase_name()`, storage, acks and the trace. It cannot read requests in flight, a slot's paused, closed or crashed state, the violation, or an owner's epoch (`Owner` has no getter for it).
- Latency sampling (`LatencyProfile::sample_us`) uses `ln`, `exp` and `cos`. On native Linux these are glibc's; on wasm they are Rust's port of musl's libm. Measured over 20 M draws, the raw `f64` results differ in the last bit about 7% of the time, but no latency, once rounded to whole microseconds, differed. A browser run could in principle diverge from the CLI on some rare draw.

## Goals, in build order

### 0. A fingerprint before anything moves

`RealRun::fingerprint() -> u64` is a stable hash (FNV-1a over a fixed rendering) of the report, the storage trace, the instance ids, the final owner's slot and start. A committed file (`crates/sim/tests/golden/fingerprints.txt`) records it, **taken before any other change**, for each of these runs: seeds 0..24 in each of standard, `--zombie` and `--faults checkpoint-damage` on `s3-standard`; seeds 0..8 on each of `s3-express` and `seaweedfs-local`; and every genome in `crates/sim/corpus/`. Every later task leaves the file unchanged. The three CI sweeps (0..10000) are also run once before the work and once at the end, and their output must match apart from the wall-time figure.

### 1. Target-independent float math

`sample_us` uses the `libm` crate (pure Rust, the same code on every target) for `log`, `exp`, `cos` and `sqrt`. The fingerprints must not change; if any does, the change stops and the differing runs are reported rather than re-blessed silently.

### 2. One stepping primitive

- `Sim::advance() -> bool` is the only public way to move a simulation: it returns false on a violation, at the step cap, or with the queue empty; otherwise it dispatches one event, then makes that step's crash and pause draws exactly as `run()` does now.
- `Sim::run()` becomes `while self.advance() {}` followed by `Sim::report()`, which builds the `SimReport` (`hit_step_cap` as today).
- `Sim::step()` becomes private. The public surface of `Sim` does not grow otherwise; what `Run` needs is `pub(crate)`.

### 3. `Run`: `simulate()` as a stepping session

```rust
// crates/sim/src/stepping/
pub struct Run { … }
impl Run {
    pub fn new(scenario: Scenario) -> Run;                       // events on
    pub fn step(&mut self) -> Option<Step>;                      // None once finished
    pub fn run_until(&mut self, stop: &Stop, budget: u64) -> (StopReason, Option<Step>); // why it stopped, last step taken
    pub fn snapshot(&self) -> Snapshot;
    pub fn finish(self) -> RealRun;                              // drains the rest, events off
}
pub fn simulate(cfg: SimConfig, owner: OwnerConfig) -> RealRun; // = Run without events, finished
```

A run has four stages:
1. **Main**: each `step()` is one `advance()`, plus that step's scenario actions (goal 6).
2. **Quiesced**: when `advance()` returns false, the next `step()` sets both rates to 0, records `final_start` and starts the final owner (also after a violation or the cap, as `simulate()` does). Its events are `quiesced` and `owner_started`.
3. **Final**: `advance()` until it returns false.
4. **Finished**: one last `step()` builds the report, runs the end-of-run check (`RealRun::check`'s logic) and emits `finished` and, on failure, `invariant_broken`. After it, `step()` returns `None`, every time.

`simulate()` is `Run` with events off, finished; the CLI, sweeps, search and corpus test all go through it, so the browser and the CLI share one code path. `finish()` turns events off and drains, so stepping part way and then finishing gives the same `RealRun` as `simulate()`.

### 4. Events

The scheduler holds an optional event buffer (`None` in sweeps, so they pay nothing). Recording never touches the RNG or changes control flow. `Run` adds what the generic scheduler cannot know: owner phase changes (by comparing each live slot's `phase_name()` and epoch after every step, O(owners)), the stage changes, and the end check. Each `step()` returns:

```rust
pub struct Step { pub n: u64, pub sim_step: u64, pub now_us: u64, pub events: Vec<Event> }
```

`n` counts `Run::step` calls from 1 (the page's scrub position); `sim_step` is the scheduler's step count (the CLI's "step N" in violation details). The events are listed under "Contract with the page".

`run_until` always takes at least one step, even if the condition already holds; with a budget of 0 it takes none and returns `(budget, None)`.

### 5. Snapshot

`Run::snapshot()` builds a plain value from state `Run` and the scheduler already keep. The log table is filled in as each `log/` object is created, decoding its header once, so a snapshot never decodes. Its cost is O(owners + log segments + queued events + 20), because the in-flight list is read by walking the whole event queue, a few KB of JSON for a standard run. Calling it every step is fine, and calling it never changes the run (a test fingerprints a run with a snapshot taken after every step).

### 6. Scenarios: forced faults, crashes and pauses

A scenario is a run configuration plus overrides, read from JSON. The same JSON is the wasm `new()` config and the CLI's `replay --scenario <file>`.

```json
{
  "schema": 1,
  "run": { "seed": 42, "latency": "s3-standard", "faults": "standard", "zombie": false,
           "ops": 12, "crash_rate": 0.0, "pause_rate": 0.0 },
  "overrides": [
    { "request": { "owner": 0, "req": 5 }, "force": "lands_but_ambiguous" },
    { "request": { "owner": 1, "class": "log", "op": "put", "nth": 0 }, "force": "stall", "stall_us": 31000000 },
    { "request": { "class": "ckpt", "op": "put", "nth": 0 }, "force": "corrupt_checkpoint" },
    { "when": { "step": 120 }, "crash": { "owner": 0 } },
    { "when": { "phase": { "owner": 1, "is": "write_fence" } }, "pause": { "owner": 0, "for_us": 20000000 } }
  ]
}
```

**`run`**: either `{"genome": "<genome text>"}` (a corpus file's contents, the same as `replay --genome`), or flat fields. In the flat form only `seed` is required. `latency` (default `s3-standard`), `faults` (the fault profile, default `standard`) and `zombie` (default false) give exactly `replay --seed`'s configuration. The optional `clients`, `ops`, `paths`, `crash_rate`, `pause_rate`, `fault_rates` (all five, as in a genome), `max_resubmits` and `max_steps` replace single fields of it. Unknown fields are an error.

**Request overrides** pin the fault of one storage request:
- Matched either by `{owner, req}` (the slot and the `ReqId` its owner gave the request, both shown in `request_sent` events, so an author can click a request in the page and pin it), or by `{owner?, class, op, nth}`: the `nth` (from 0) request of that key class (`epoch`, `log`, `ckpt`, `blob`) and operation (`put`, `get`, `list`), counted over that slot, or over all slots without `owner`. The second form survives earlier changes to the scenario better.
- `force` is one of `none` (succeeds normally), `lands_but_ambiguous`, `ambiguous_not_landed`, `transient`, `stall` (extra latency `stall_us`, default 31 000 000, past the 30 s op deadline) or `corrupt_checkpoint` (flips byte `byte % len`, default 0).
- **No draw moves.** The scheduler issues the request exactly as now, making every draw it makes today (fault roll, latency, and the stall or corrupt draw if the rolled fault needs one), then replaces the outcome: the fault, and the extra stall latency (the drawn base latency is kept). The RNG is in the same position after the request as without the override; anything that differs afterwards differs only because the forced outcome changed what the owners did.
- An override whose fault cannot apply to the matched request (an ambiguous put forced on a get, a corrupt checkpoint on a non-checkpoint put) is not applied; its status becomes `inapplicable` and the request keeps its drawn fault. Each override applies at most once; when several match one request, the first in the list wins.

**Action overrides** crash or pause an owner:
- `when` is `{"step": n}` (after scheduler step `n`) or `{"phase": {"owner": o, "is": "<phase name>"}}` (after the first step that leaves slot `o` in that phase).
- `crash: {owner}` crashes the slot and starts a replacement, as a random crash does. `pause: {owner, for_us}` freezes the slot for `for_us` and starts a replacement, as a random pause does, except that the owner need not be idle: a forced pause may land with requests in flight, whose replies are held until it resumes, exactly as other inputs to a paused owner are.
- Actions run after the step's random draws, in list order, so they never change those draws. A target that is not live (crashed or closed) gives status `inapplicable`, and so does a pause aimed at an owner that is already paused (a paused owner can still be crashed).

**Status and reporting**: every override ends `applied`, `inapplicable` or `pending`. `pending` means a matched request is still in flight (a `corrupt_checkpoint` put that has not landed) or nothing ever matched; an action that never fired ends `inapplicable`. Status is in the snapshot, applying one emits `override_applied`, and `RealRun` carries the list. `replay --scenario` prints each status and exits 1 if any override is not `applied`, so a committed scenario cannot silently stop teaching what it was written for.

Request overrides apply in every stage, including the final owner's. Forced crashes and pauses fire only in the main stage: the final stage checks that one owner recovers the quiescent log, and a replacement started there would outrun it. Any action still pending when the run enters its final stage ends `inapplicable` ("the main stage ended before it fired").

### 7. Finding a seed for a scenario

`cambiumdb-sim find --scenario <file> --seeds A..B --want ITEMS [--jobs 4] [--max 20]` runs the scenario with each seed in turn (replacing `run.seed`, or the genome's seed), on `--jobs` threads. It prints, in seed order, the first `--max` seeds where every override applied, every item in `ITEMS` was reached, and the invariants held, each with its step count, so the author can take the shortest. Items are the coverage table's names (`T21`, `slot:OlderWhileFencing`, `outcome:Unknown`) or a transition pair `T20>T21`. Two other starting points: the committed corpus (each genome there reaches transition pairs no other one does; the guided-search report says which), used via `"run": {"genome": …}`; and the search itself (`search --secs N`), whose output genomes work the same way.

### 8. wasm wrapper crate

`crates/wasm` (`cambiumdb-wasm`, `crate-type = ["cdylib", "rlib"]`, `publish = false`) is a thin `wasm-bindgen` shim. The JSON parsing and serialising live in the sim library, so the shim holds no logic worth testing apart from the error mapping.

```text
new SimSession(scenarioJson)        throws on a bad scenario, with the parse error
session.step()      -> string|undefined   one Step as JSON; undefined when finished
session.step_n(n)   -> string             JSON array of up to n Steps
session.run_until(stopJson, budget) -> string   {"stopped": "condition"|"finished"|"budget", "last": Step|null}
session.snapshot()  -> string             Snapshot as JSON
schema_version()    -> number
```

`stopJson` is `{"step": n}` (Run step `n` reached), `{"time_us": t}` (simulated time ≥ `t`) or `{"event": "<kind>"}` (stop after the step containing such an event). `run_until` does not serialise the steps it skips, which is what scrubbing by re-running from the seed needs. Data crosses as JSON strings (`serde_json`), so the bytes the page sees are the bytes the native tests check.

Building and consuming:
- Local: `wasm-pack build crates/wasm --target web` writes `crates/wasm/pkg/` (ES module plus `.wasm`), which the website repo imports. `wasm-pack` fetches the `wasm-bindgen` CLI version matching the crate's exact-pinned `wasm-bindgen`.
- Released: a workflow on tags `wasm-v*` runs the same build plus `wasm-pack pack`, and attaches the tarball to a GitHub Release. The website installs it with `npm install https://github.com/EandrewJones/cambiumdb/releases/download/wasm-vX.Y.Z/cambiumdb-wasm-X.Y.Z.tgz`. Release assets of a public repo need no auth; GitHub Packages' npm registry does, even for public packages, so it is not used. The workflow fails if the tag's version differs from `crates/wasm/Cargo.toml`'s.

### 9. Determinism on wasm

The run has no code whose result depends on the target. The RNG is integer ChaCha8, maps are `BTreeMap`s, float math is `libm` after goal 1, float-to-integer steps are explicit, and no `usize` arithmetic can overflow at 32 bits (owner, path and tag counts are small, and random picks reduce modulo `u64` before narrowing). So a native test of the event stream and fingerprints argues for the browser too. It is backed by a CI job that runs the golden tests compiled to `wasm32-wasip1` under wasmtime. That job tests the sim library's code on a 32-bit wasm target with no glibc involved; the browser build differs only in the `wasm-bindgen` shim, which carries strings. The golden tests read their fixtures with `include_str!`, so they need no filesystem.

## Contract with the page

All JSON field names are snake_case; enums are tagged with `"kind"` (events) or are lowercase strings. `SCHEMA_VERSION = 1` appears in every snapshot and from `schema_version()`. Any rename, removal or change of meaning bumps it; adding a field does not. The Rust doc comments on these types are the reference; the crate README links them.

**Owners** are named by slot index (`owner`): the order they started, 0 first. It is stable for the whole run and matches the CLI's `owner N`. It is also unique, which epochs are not: every owner is at epoch 0 until it claims one. Epoch is a field.

```rust
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    OwnerStarted { owner: usize, cause: StartCause },   // initial | zombie | restart | pause_replacement | final
    Submitted { owner: usize, tag: u64, op_id: String, paths: Vec<String>, resubmit: bool },
    Lost { tag: u64 },                                  // its owner crashed first, or none was live
    ResubmitScheduled { tag: u64, new_tag: u64, at_us: u64 },
    RequestSent { owner: usize, req: u64, op: ReqOp, class: KeyClass, number: Option<u64>,
                  key: String, bytes: u32, due_us: u64, planned_fault: FaultName, forced: bool },
    Reply { owner: usize, req: u64, key: String, result: ReplyResult, created: bool, delivered: bool },
    TimerFired { owner: usize, delivered: bool },
    Held { owner: usize, until_us: u64 },               // input held while its owner is paused
    PhaseChanged { owner: usize, from: String, to: String, epoch: u64 },
    Acked { owner: usize, tag: u64, op_id: String, outcome: AckOutcome, seq: Option<u64> },
    Closed { owner: usize, reason: String },
    CheckpointSkipped { owner: usize, segment: u64, reason: String },
    Crashed { owner: usize, forced: bool },
    Paused { owner: usize, until_us: u64, forced: bool },
    Resumed { owner: usize },
    OverrideApplied { index: usize },
    InvariantBroken { id: u8, detail: String, at: CheckPoint },   // per_step | end
    Quiesced { reason: QuiesceReason },                 // drained | step_cap | violation
    Finished { ok: bool, hit_step_cap: bool },
}
// ReqOp: put | get | list | delete.  KeyClass: epoch | log | ckpt | blob | other.
// FaultName: none | lands_but_ambiguous | ambiguous_not_landed | transient | stall | corrupt_checkpoint.
// ReplyResult (tag "result"): created | already_exists | found { bytes } | not_found | listed { keys } | deleted
//   | ambiguous { landed: bool } | transient.  A corrupted checkpoint replies `created`, with planned_fault telling why.
//   Flattened into reply: {"kind": "reply", …, "result": "ambiguous", "landed": true}.
// AckOutcome: committed | conflict | not_committed | unknown | expired.  `expired` (issue #9): the op id's
//   time is below the owner's expiry cutoff, so its outcome was forgotten; seq is null and it is not retried.
// phase_changed has from == to when only the epoch moved. It is computed at the end of the scheduler
//   step, after that step's random crash and pause draws, so it may follow a crashed, paused or
//   owner_started of the same step; an owner crashed in the same step reports no phase change.
// Step 1 also carries what building the run did (the initial owner_started and its first
//   request_sent) with step 1's now_us, so the snapshot before step 1 can show requests in flight
//   that no event has reported yet.
// A reply to a paused owner is reply { delivered: true } then held. If that owner is crashed before
//   it resumes, the held input is dropped silently. The slot's inflight count drops when the reply
//   arrives, not when the held input is handed over.
// A per-step violation (invariant_broken, at per_step) appears again as invariant_broken { at: end }
//   at the finish, because the end check sees it too.
```

`op_id` is the 16-byte id as 32 lowercase hex characters. Since issue #9 (format v3) its first 12 hex characters are the id's time in Unix milliseconds, big-endian; the sim's workload stamps every id with time 0. No payload bytes cross: puts report their size.

```rust
pub struct Snapshot {
    pub schema: u32, pub n: u64, pub sim_step: u64, pub now_us: u64,
    pub stage: Stage,                          // main | final | finished
    pub owners: Vec<OwnerView>,                // by slot
    pub log: Vec<LogSlot>,                     // by segment, ascending
    pub checkpoints: Vec<CheckpointView>,      // { segment, damaged }
    pub epochs: Vec<u64>,                      // epoch objects present
    pub blobs: u32,
    pub inflight: Vec<InflightView>,           // by due time, then issue order
    pub acks: AckSummary,
    pub invariants: InvariantStatus,
    pub overrides: Vec<OverrideStatus>,        // per scenario override, in list order
}
pub struct OwnerView { pub owner: usize, pub instance: String, pub epoch: u64, pub phase: String,
    pub status: OwnerStatus /* live | paused { until_us } | crashed | closed { reason } */,
    pub inflight: u32, pub open_submissions: u32, pub last_seq: u64, pub last_segment: u64,
    pub expiry_cutoff_ms: u64, pub clock_skew_ms: i64, pub is_final: bool }
pub struct LogSlot { pub segment: u64, pub epoch: u64, pub writer_owner: Option<usize>,
    pub first_seq: u64, pub last_seq: u64, pub entries: u32, pub fence: bool, pub bytes: u32, pub landed_at_us: u64,
    pub expiry_cutoff_ms: u64 }
pub struct InflightView { pub owner: usize, pub req: u64, pub op: ReqOp, pub class: KeyClass, pub key: String,
    pub issued_us: u64, pub due_us: u64, pub stale: bool, pub planned_fault: FaultName, pub forced: bool }
pub struct AckSummary { pub committed: u32, pub conflict: u32, pub not_committed: u32, pub unknown: u32,
    pub expired: u32, pub lost: u32, pub recent: Vec<Event> /* last 20 Acked events */ }
pub struct InvariantStatus { pub per_step: Option<Violation>, pub end: EndCheck /* pending | ok | violated { id, detail } */ }
pub struct OverrideStatus { pub index: usize, pub state: OverrideState /* pending | applied { sim_step } | inapplicable { sim_step, why } */ }
```

Issue #9 (retention) added, without a schema bump since each is additive: the `expired` ack outcome and `AckSummary::expired`; `expiry_cutoff_ms` (Unix ms; the outcomes of op ids older than it are forgotten, so such an id whose outcome is no longer known is acked `expired`) on `OwnerView`, read from the owner's index, and on `LogSlot`, read from the segment header; and `clock_skew_ms` (signed ms) on `OwnerView`, the offset of that owner's wall clock from true time. Op ids are stamped with a client clock that has its own skew, and each owner is fed its own skewed clock before every submit and timer, so a fast owner or a slow client yields a spurious `expired`. Checkpoint thinning (#9, PR 1) adds no field: a `delete` reply (or an ambiguous one that landed) removes the checkpoint from `Snapshot::checkpoints` and the log slot from `Snapshot::log`, read from storage after the step, so the snapshot lists only what is stored. Compactors (#9, PR 2) add, again without a bump: compactors are named by their own slot index (`compactor`, counted apart from owners), and every event about one is a new kind, so no owner event changes meaning: `compactor_started { compactor, cause }` (`initial` or `restart`), `compactor_request_sent` and `compactor_reply` (the fields of `request_sent` and `reply`, with `compactor` for `owner`), `notice_sent { owner, compactor, segment, lost, due_us }` (an owner's landed segment going to a compactor, or dropped by the notice-loss fault), `granted { compactor }`, `released { compactor, resident_bytes }`, `evicted { compactor }`, `compactor_checkpoint_skipped { compactor, segment, reason }`, `compactor_reloaded { compactor, reason }`, `compactor_phase_changed { compactor, from, to }` (computed at the end of the step, like `phase_changed`), `compactor_crashed { compactor }` and `compactor_closed { compactor, reason }`; and `Snapshot::compactors: Vec<CompactorView { compactor, phase, status, inflight, granted, resident_bytes, known_tail }>` (status `live`, `crashed` or `closed { reason }`). Owners no longer put or delete checkpoints; the snapshot's `checkpoints` follow the compactors' replies. `inflight` still lists owners' requests only. `quiesced { reason: drained }` now means nothing is left but idle compactors' poll timers. Log retention (#9, PR 3) adds, again without a bump: the `compactor_started` cause `late` (the trim profile's second compactor, started at a random time), the owner phase `check_break` (the break witness's `sum/` List after a broken hash chain in recovery) in `phase_changed`, and GC deletes of `log/`, `blob/`, `ckpt/` and `sum/` keys in `compactor_request_sent` and `compactor_reply`. Later #9 work extends this list.

Enums that carry data in a snapshot (`OwnerStatus`, `EndCheck`, `OverrideState`) are tagged with `"state"`; the unit-only `Stage` is a lowercase string. `OverrideStatus` flattens its state, so it reads `{"index":0,"state":"pending"}`, `{"index":1,"state":"applied","sim_step":7}` or `{"index":2,"state":"inapplicable","sim_step":9,"why":"…"}`. `EndCheck` is `pending` (not finished, or events off), `ok` or `violated { id, detail }`.

A crashed owner's `phase` is the last phase it was seen in, and its `last_seq`, `last_segment` and `expiry_cutoff_ms` are 0 (the crash discards the machine they are read from). Every other owner reports them. `stale` marks a request whose owner crashed: its reply will be dropped, but its effect on storage will still happen. `planned_fault` shows the outcome the model already decided (the page may hide it).

## Constraints

- CPU budget: 4 cores (`--jobs 4`).
- Core and the sim library stay wasm32-buildable: no threads, files or clocks in the library. Core gains only `Owner::epoch()`. `serde` (derive), `serde_json` and `libm` go in the sim library (all pure Rust and wasm-safe; core already depends on `serde`). `wasm-bindgen` appears only in `crates/wasm`. `crates/wasm` is added to CI's wasm build.
- Same seed and scenario → same event stream and fingerprint, every time, native and wasm.
- No backward compatibility (no production users). The repo is public: no secrets, account details or local absolute paths in committed files.

## Non-goals

- Item 5 of the user's list stays with the fence-chase work in issue #15: a continuously writing old owner and a liveness/progress check. (Forcing faults, crashes and pauses moved into this slice as scenarios.) No `--config` flag: a scenario file covers it.
- Rewind or scrubbing in the engine: the page re-runs the scenario to the target step.
- The page itself, and an npm registry package.

## Done when

- The fingerprint file was committed before any other change and is unchanged at the end, including after the `libm` switch; the three 0..10000 sweeps print the same totals and coverage before and after.
- Stepping a `Run` to the end, with a snapshot after every step, gives the same fingerprint as `simulate()` for every fingerprinted run; with events on and off too.
- A committed golden digest of seed 42's full event stream (JSON) passes natively and on `wasm32-wasip1` under wasmtime in CI.
- Each forced fault kind, a forced crash and a forced pause have a test showing the effect, `override_applied` and an unchanged RNG position (the request's draws match the unforced run's).
- `replay --scenario` and the wasm `SimSession` give the same fingerprint for the same scenario file; `find` finds a seed for a test scenario.
- CI builds `crates/wasm` for `wasm32-unknown-unknown`; a `wasm-v*` tag produces a GitHub Release with the packed tarball; the crate README documents both ways of consuming it.

## Calls made without asking

- **`Sim::step()` private, `Sim::advance()` public** (user agreed). Alternative: keep both public, which leaves the seed-drift trap open.
- **`Run::new` takes a `Scenario`**, not `(SimConfig, OwnerConfig)`. A scenario with no overrides is the plain run, and this keeps one constructor. `simulate(cfg, owner)` stays as the plain entry point.
- **Scenario format**: JSON with `schema`, `run` and `overrides`.
  - `run` is either the CLI's preset fields plus optional single-field replacements, or a genome text verbatim. Alternative: genome text only, which is simpler but awkward to write by hand and has no `seed`-only short form.
  - Requests are matched by `(owner, req)`, which an author reads off the event stream, or by `(owner?, class, op, nth)`, which survives earlier edits better. Alternative: a global request ordinal, which is shorter but shifts with any change to the scenario.
  - Actions trigger on a scheduler step or on an owner entering a phase. Alternative: step only, which is simpler but brittle when the scenario changes.
- **Overrides replace outcomes after the normal draws** (including the stall and corrupt draws when the rolled fault needs them). A forced stall keeps the drawn base latency and adds `stall_us`; a forced corrupt checkpoint uses `byte` instead of a drawn pick. Alternative: skip draws for forced requests, which would shift every later draw.
- **Forced pauses need not wait for an idle owner**, unlike random ones. This lets a scenario pause an owner with its fence put in flight. Its held replies are delivered on resume, as for any paused owner. Alternative: the random pause's idleness rule, which is safer for the checker's assumptions but cannot stage the most interesting races.
- **An override that never applies makes `replay --scenario` exit 1**; the browser shows its status instead of failing. Alternative: a warning only.
- **A `find` subcommand** rather than extending `search`: `search` optimises for new coverage, while an author wants the shortest seed that shows one named thing under their overrides.
- **JSON (de)serialisation in the sim library**, not the wasm crate, so the CLI reads the same scenario files and the native tests check the exact bytes. Cost: `serde_json` in the library's dependency tree.
- **Snapshot carries ack counts and the last 20 acks**, not every ack; the page builds full history from events. Alternative: every ack each time, which costs O(acks) per snapshot.
- **Log slots filled in incrementally** by `Run` when a `log/` object is created (header decoded once). Alternative: decode on each snapshot, O(log bytes) per call.
- **`planned_fault` shown** in `request_sent` and in-flight entries (user agreed); the page decides whether to reveal it.
- **wasip1 + wasmtime for the wasm determinism job** (user agreed), rather than `wasm-bindgen-test` in node, which would need a matching `wasm-bindgen` CLI in CI.
- **Release asset tarball**, not GitHub Packages (user agreed). The release workflow pins `wasm-pack` 0.13.1.
- **`wasm-opt` off in the wasm-pack build**, so CI and local builds don't download binaryen. The `.wasm` is larger; the page can run `wasm-opt` itself if size matters.
- **Fingerprint = FNV-1a over a fixed `Debug` rendering** of report and trace, computed in the library so the wasm crate's tests can use it. Alternative: SHA-256 via `sha2`, which is unneeded for regression detection.
