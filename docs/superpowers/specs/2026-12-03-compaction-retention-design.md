# Compaction and retention (issue #9)

Date: 2026-12-03, revision 3 (2026-12-05). Issue: #9. Builds on the log engine slice 1 spec (`2026-11-29-log-engine-slice-1-design.md`, cited as "slice 1 spec"), the hardening spec (`2026-11-30-slice-1-hardening-design.md`), the verification spec (`2026-12-03-verification-slice-design.md`) and the **cost model** (`docs/design/2026-12-03-cost-model.md`, cited as "cost model §n"). The design was talked through with the user twice on 2026-12-03, and their decisions are folded in. "Calls made without asking" lists only what was decided after the second round.

**Revision 2** follows the cost model. It changes:
- the PR order: a cheap PR that closes the biggest leaks comes first;
- the compactor: transient builds by default, a resident LRU under a memory budget, a bounded worker pool, and commit notices with a slow fallback poll;
- the checkpoint trigger: a ratio of tail to checkpoint size, capped;
- the op-outcome default: 1 h, plus `max_outcomes`;
- checkpoint thinning: on by default, separate from log retention;
- GC: no decode per pass, using per-checkpoint summaries and refcounts;
- recovery's restart cap: it gets its own close reason;
- knobs, presets, `cost_estimate` and a simulator request budget: now first-class deliverables;
- deployment traps: they get operator docs.

**Revision 3** (2026-12-05, user-approved) replaces the inferred `Trimmed`-against-`Corrupt` classification with **trim markers** (§3.6). It changes:
- GC: a create-only `trim/<F>-<q>` marker is put, and confirmed, before a pass deletes anything below its floor; old markers are deleted only below a newer one;
- thinning: with log retention on it is done by GC after the marker; with it off it deletes only redundant checkpoints, with no marker;
- whether a namespace runs log retention is fixed at its first open and recorded in its `epoch/` objects; an open or compactor that differs fails `InvalidConfig` (§3.6.11);
- readers and recovery: a failure is `Trimmed` (reader) or a restart (recovery) only when a listed marker is above it, otherwise `Corrupt`; reader classification moves into core;
- `ReadError::Busy` for a `state_at` whose checkpoints kept changing;
- it supersedes rulings R35, R39, R47 and R48 and the "same `log_retention` everywhere" operator caveat;
- verification: sim invariants 16 and 17, reader actors and a damage phase in the `trim` profile, marker properties in the trim model, four new mutations.

**Revision 3, amended** (2026-12-05, ruling R68, the user's decision): mixed `log_retention` on one namespace is forbidden (§3.6.11): engines may differ in `keep_checkpoints`, never in whether log retention is on. That removes everything that existed only to classify exactly under mixed configurations: the checkpoint marker `trim/<F>-<q>-ckpt` (ruling R53), the reader's clause 2 and its confirming `ckpt/` List (rulings R58, R60), the band of ruling R61, GC's handling of the largest checkpoint marker (ruling R62, point 1), the simulator's mixed compactor and the `ThinningSkipsMarker` mutation.

## Why

Everything in a namespace grows without bound. The cost model shows that the **checkpoint**, not the segment PUT, is what runs away (cost model §1.1, §4):
- every checkpoint carries every op id ever seen and is rewritten every 1,000 segments;
- at 100 ops/s on S3 Standard, after 30 days, each checkpoint is 5.2 GB, takes 18 s to encode on the commit path, and the stored checkpoints cost about $5,500 a month for one namespace.

The rest is smaller but real:
- the log;
- blobs;
- a compactor polling idle namespaces (cost model §5.1);
- epoch objects and fences, one of each per open (cost model §8).

The work is three projects, built as **three separate PRs** in this order. Each ships green on its own:

| PR | Work | Closes |
|---|---|---|
| **1: cost controls** | time-embedded op ids with a 1 h outcome window and `max_outcomes`; the ratio checkpoint trigger; checkpoint thinning (needs storage `Delete`); adaptive group-commit knobs; presets; `cost_estimate`; the simulator request budget | the quadratic checkpoint growth and the unbounded op-id set, without new moving parts |
| **2: compactor** | a separate compactor: commit notices, transient builds, a worker pool, a resident LRU, verify-on-write, per-checkpoint summaries; the owner stops checkpointing | the commit-path encode spike; idle cost |
| **3: deletion and GC** | log retention below a floor, slot-keyed blobs, the fence check after recovery (T27), the stray sweep, `Trimmed` reads | log and blob growth |

Local-cache and field-node retention wait for #8 and field nodes (see Non-goals).

## What the recon and the cost model found

1. **Checkpoints do not hold values.** Index entries point to inline byte ranges in log segments, so a live value pins its segment. Resolution: pin the segment (§3.3). Relocation is a follow-up.
   - Pinning reclaims less than it seems: pinned bytes ≈ H_k × live bytes under uniform overwrites (3.8× at 25 ops/segment), 10–29× under Zipf, and nothing for write-once keys (cost model §6).
2. **Deleting a key re-opens it to create-only puts.** Stale owners could then resurrect deleted slots. §3.2 closes this without any timing assumption.
3. **Content-addressed blobs race with GC.** Blobs become keyed by slot (§3.4). The cost model confirms that dedup never saved requests, only storage (§9).
4. **`state_at` reads `log/<n>` for every checkpoint number.** Checkpoint keys gain `last_seq` (§3.5).
5. **The K = 1,000 trigger makes checkpoint write amplification unbounded,** because C grows while K stays fixed. A ratio trigger bounds it at 1/r (cost model §4).
6. **A time-only op-id bound lets the busiest namespace dictate memory:** at 1,000 ops/s, 7 days is 12 GB per checkpoint and 47 GB of RAM (cost model §7).
7. **A resident second index per namespace does not scale** (207 B/path, doubled), and a 1 s poll costs $1.05 per idle namespace-month on Standard (cost model §5).

## Design

### 1. PR 1: cost controls

#### 1.1 Time-embedded op ids, the expiry cutoff, and `max_outcomes`

- **`OpId` embeds time.** It stays 16 bytes: bytes 0..6 hold Unix milliseconds (big-endian, 48 bits) and bytes 6..16 are random (80 bits).
  - Core has `OpId::new(unix_ms, random: [u8; 10])`, `OpId::unix_ms()` and `OpId::min_at(unix_ms)`.
  - The engine's `OpBuilder::new` and `with_new_id` stamp the engine clock. `cambiumdb_engine::new_op_id()` is for callers who supply their own id via `.op_id(..)`.
  - The time is part of the identity, so a resubmit cannot change it.
  - Big-endian order makes `BTreeMap<OpId, _>` time-ordered, so pruning is one `split_off`.
- **Wall time is an input.** `Input::WallClock { unix_ms }`, sent by the driver before each `Submit` and `Tick`; the simulator sends it too, with per-owner skew. The owner keeps `wall_ms = max(seen)`. Core reads no clock.
- **The cutoff is recorded in the log.** `SegmentHeader` gains `expiry_cutoff_ms`. When freezing a segment (fence or batch) the owner sets:

  ```
  cutoff = max(frozen_cutoff, wall_ms − op_retention_ms, count_cutoff)
  ```

  - `count_cutoff` is the id time of the outcome at position `len − max_outcomes` from the oldest end of the owner's outcome set when `len > max_outcomes`, and 0 otherwise. Finding it walks only the excess: `iter().nth(len − max_outcomes)`.
  - Same-millisecond ties may keep a few more than `max_outcomes`.
  - An owner that never received `WallClock` skips the wall term.
  - The wall term is clamped to the newest outcome's id time (`min(wall_ms − op_retention_ms, newest)`, skipped when the outcome set is empty), so a wild owner clock can only expire ids at or below what is already logged.
  - `Index` and `Checkpoint` carry the cutoff. `apply_segment` raises the index's cutoff to the header's (never lowers it) and prunes outcomes below it, so replay stays a pure function of the log.
- **Admission order:**
  1. The stored outcome, if known.
  2. Attach to the pending op, if one is pending.
  3. `op_id.unix_ms() < frozen_cutoff` → `Outcome::Expired`, which is not logged.
  4. `op_id.unix_ms() > wall_ms + max_future_ms` → `NotCommitted`. The engine refuses such ids earlier with `SubmitError::Invalid`.
  5. Validate and evaluate.
  
  `frozen_cutoff` is the cutoff of the newest frozen segment: the in-flight one if any, otherwise the index's.
- **Log check.** `apply_segment` rejects an entry whose id time is below the cutoff in force *before* its segment (`"expired op_id in log"`).
- **`Outcome::Expired`** means "older than the namespace remembers; it may have committed; inspect state rather than resubmit". The engine's retry rule gains that sentence.

**Soundness (never applied twice).** Op X with id time `t` committed, or conflicted, in segment `s`, and is resubmitted later with the same id.
- Header cutoffs never decrease along the log, because each is a `max`.
- If X's outcome is still in the index, it is returned.
- If it was pruned, some cutoff `c' > t` was applied. The current frozen cutoff is at least `c'`, so admission returns `Expired` before evaluating anything.
- Every owner's index is a replay of the same log, so this holds across owners.

The `max_outcomes` term changes only *which* outcomes are kept, never this argument.

**Clock skew** changes only which answer a client gets, never the count of applications:
- a slow client clock, or a fast owner clock, gives a spurious `Expired`;
- a fast client clock, or a slow owner clock, means longer retention. `max_future_ms` bounds the client side, and `max_outcomes` bounds memory.

**An op pending across a cutoff raise** is still logged (the check uses the cutoff before its segment) and acked `Committed`. A later resubmit gets `Expired`.

#### 1.2 The ratio checkpoint trigger

The trigger fires when **either**:
- the uncheckpointed tail's bytes reach `checkpoint_ratio × C` **and** the tail has at least `checkpoint_min_segments` segments; or
- the tail reaches `checkpoint_max_segments` segments.

C is the encoded size of the last checkpoint written or loaded (0 for none).
- Write amplification is at most `max(1/r, C/(K_max · segment bytes))`.
- Replay on open is at most about r × the checkpoint's decode work, or K_max segments.
- `checkpoint_min_segments` stops a small namespace from checkpointing every other segment, which would double its PUT cost.
- `checkpoint_every_segments` and `checkpoint_every_bytes` are removed.

In PR 1 the owner's existing checkpointer uses the trigger. In PR 2 the compactor uses the same pure function, `checkpoint_due(&TriggerState, &CheckpointPolicy) -> bool`.

#### 1.3 Storage `Delete` and checkpoint thinning

- **The contract:** `StorageRequest::Delete { key }` and `StorageResponse::Delete(Result<(), StorageError>)`.
  - A missing key returns `Ok`.
  - `Ambiguous` means it may or may not have taken effect, and is safe to retry.
- **Backends:**
  - Memory: `remove`.
  - LocalFs: `remove_file`, treating `NotFound` as `Ok`, then fsync the directory.
  - S3: `object_store::delete` with retries off, and a timeout mapped to `Ambiguous`.
- **Conformance properties:**
  - **1, reworded:** exactly one `Created` among racing puts with no `Delete` of the key between them.
  - **7, reworded:** monotonic visibility until a `Delete` of the key starts.
  - **8, new:** deleting a missing key returns `Ok`.
  - **9, new:** after a `Delete` returns `Ok`, later reads do not see the key until a later `Created`.
  - **10, new:** a delete changes no other key.
- **Thinning** is on by default with `keep_checkpoints = 2`. After a checkpoint is confirmed, the checkpointer lists `ckpt/` and deletes every checkpoint older than the newest `keep_checkpoints`. It never deletes the newest one.
  - Thinning is separate from log retention, and **never loses history**: the log is intact, so recovery and `state_at` below the oldest kept checkpoint replay from `log/1`.
  - Thinning cannot hide a fork either, because PR 1 deletes no log segment and so needs no witness.
  - In PR 1 the owner's checkpointer does this. In PR 2 it moves to the compactor, and from then on only the compactor deletes.

#### 1.4 Adaptive group commit

- **`max_put_rate`** (segments per second per namespace): a batch may freeze only once `now ≥ last_freeze + 1/rate`. This is a hard cost ceiling, independent of the backend's latency; on Express with W = 0 it is the only bound.
- **`target_ops_per_segment` with `window_max_us`:** the owner keeps an estimate λ̂ of the arrival rate (EWMA over `Submit` arrival times, from the `now` input) and uses an effective window of `clamp(k_target/λ̂, window_us, window_max_us)`. It waits longer only while ops are arriving.
- Both affect latency and cost only. Neither affects what commits or in what order.

#### 1.5 Knobs, presets, `cost_estimate`, and the request budget

- **Knobs.** Every knob gets a name, unit, default (balanced), safe range and a one-line "trades" doc, in one table:
  - in rustdoc on the config structs;
  - in a new operator guide, `docs/operations.md`.
  
  The table is §4 below.
- **Presets.** `Preset::{LatencyFirst, Balanced, CostFirst}` with `BucketKind::{Standard, Express}`. `EngineConfig::preset(preset, bucket)` returns the full configuration from cost model §10. **The defaults are Balanced.**
- **`cost_estimate`.** A pure function in core (`crates/core/src/cost.rs`; wasm-safe, no I/O):

  ```rust
  pub fn cost_estimate(inputs: &CostInputs) -> CostBreakdown
  ```

  - Inputs: λ, live paths P, value size, namespaces with their idle fraction, opens per month, bucket kind, a `Prices` table (`Prices::us_list_2026_12(BucketKind)`), and the knobs.
  - Output: monthly dollars for commit PUTs, blob PUTs, upload and retrieval bytes, checkpoint PUTs and storage, compactor GETs, fallback polls, opens, GC LISTs, and storage by kind; plus predicted ops per segment, ack p50 and the worst recovery tail.
  - It implements the cost model's formulas, and its unit tests reproduce the cost model's preset table within 5%.
- **The request budget.** The simulator's storage model counts requests by kind and key prefix. A CI test runs a fixed, fault-free workload per preset (10,000 ops at λ = 1,000, S3 Standard latency profile) and fails when any count per 1,000 ops exceeds its budget:
  - PUT `log/` ≤ 1.1 × 1000/k_model;
  - PUT `ckpt/` ≤ 1.1 × the trigger's prediction;
  - GET while caught up and idle = 0 once notices exist (PR 2);
  - LIST per GC pass ≤ 2 outside sweeps (PR 3).
  
  The budgets live in a committed golden file and are updated deliberately.
- **Operator docs** (`docs/operations.md`):
  - the knob table;
  - the presets;
  - the deployment traps from cost model §11: a NAT gateway instead of a gateway endpoint, bucket versioning, CloudTrail data events, cross-AZ and cross-region clients, prefix request-rate limits, and lifecycle transitions;
  - "keep namespaces open rather than reopening": each open leaves an `epoch/` object and a fence forever, and `List epoch/` grows by one key per open (cost model §8).

### 2. PR 2: the compactor

#### 2.1 State machine

`Compactor` is a sans-IO state machine in core, one per namespace. `StateMachine` gains associated types (`type Input; type Output;`). The owner keeps today's types and the compactor has its own:

```rust
pub enum CompactorInput {
    /// From the owner: slot `segment` landed. `bytes` when owner and compactor share a process.
    Committed { segment: SegNo, bytes: Option<Bytes> },
    /// From the pool: you may build and encode now.
    Grant,
    /// From the pool: drop your resident index (LRU eviction).
    Evict,
    Tick,
    Storage { req: ReqId, resp: StorageResponse },
}
pub enum CompactorOutput {
    Storage { req: ReqId, request: StorageRequest },
    WakeAt(Instant),
    Notice(Notice),
    /// A checkpoint is due and needs a worker.
    WantGrant,
    /// The granted work is done; `resident_bytes` is the index kept (0 if none).
    Released { resident_bytes: u64 },
    Closed { reason: CloseReason },
}
```

- **Following the log.** `Committed` notices advance the compactor's view of the tail and its trigger state (segments, bytes).
  - With an index resident, it also applies the segment: from the notice's bytes after checking the CRC and hash chain, or by a GET when `bytes` is `None`.
  - Without an index it only counts, so following costs no GETs.
  - If no notice arrives for `fallback_poll_us` (default 300 s), it GETs `log/<known tail + 1>` and continues while slots exist. This covers lost notices, a crash, or a future separate process. Liveness only.
- **Building** happens only between `Grant` and `Released`.
  - Without a resident index: List `ckpt/` → GET the newest eligible checkpoint, falling back like recovery (the hardening spec's bad-checkpoint rule) → read the tail → apply.
  - With one: apply what is outstanding.
- **Writing a checkpoint:**
  1. Encode it.
  2. Decode the encoded bytes again; a mismatch is a bug, and closes the compactor `Corrupt`.
  3. List `ckpt/`. If a checkpoint at or above ours is listed, skip and reload instead.
  4. `PutIfAbsent` it. `AlreadyExists` followed by a GET with identical bytes, or other bytes that decode for the same namespace, segment and `last_seq`, also counts as present.
  5. **Read back:** GET the key and compare with the encoded bytes.
  6. Only then put the **summary** (§2.3).
  7. Thinning (§1.3) follows.
  8. `Released { resident_bytes }`.
- **Errors.** Storage errors retry with backoff. A chain or decode failure while following emits `Notice::CompactorReloaded` and drops the index. `Permanent` closes the compactor. The compactor never affects the owner.
- **The owner** loses its checkpointer and gains `Output::Committed { segment, bytes }` after each landed segment (fence, batch, or absorbed predecessor). From PR 2 the owner neither encodes checkpoints nor deletes anything.

#### 2.2 Engine: worker pool, LRU, fairness

- **`compactor_workers`** (default 1) OS threads, each running a current-thread tokio runtime.
- At most `compactor_workers` grants are outstanding, which caps both CPU and transient memory at workers × (2 × the largest index + C).
- `WantGrant` requests enter a FIFO queue, and a namespace re-queues behind the others after each grant, so namespaces are served **round-robin** and one large namespace cannot starve the rest.
- **`compactor_memory_bytes`** (default 0, pure transient) is an LRU budget for resident indexes. After `Released { resident_bytes }`, the pool sends `Evict` to the least recently granted compactors until the total is within budget.
- The engine forwards the owner's `Output::Committed` to that namespace's compactor, with the bytes, since they share a process.
- **`idle_close_after`** (default none) closes a namespace's owner and compactor after no calls for that long. The next call reopens it, which costs one open (cost model §8).

#### 2.3 Per-checkpoint summaries and refcounts

- `Index` keeps **`inline_refs: BTreeMap<SegNo, u32>`**, the live inline entries per segment, updated in `apply_segment` whenever an entry is written, overwritten or deleted. It is rebuilt from the entries by `from_checkpoint` and is not encoded.
- `Index` also keeps **`epoch_starts: Vec<SegNo>`** (the first segment of each epoch), which is encoded in the checkpoint.
- **The summary** is a small object at `ns/<n>/sum/<20-digit segment>-<20-digit last_seq>`. Format: `"CDBS"`, version, CRC32C, then postcard of:

  ```rust
  pub struct CheckpointSummary {
      pub segment: SegNo, pub last_seq: Seq,
      pub checkpoint_sha256: [u8; 32],
      pub pinned_segments: Vec<SegNo>,              // inline_refs > 0, ascending
      pub pinned_blobs: Vec<(SegNo, [u8; 32])>,     // live Location::Blob entries
      pub epoch_starts: Vec<SegNo>,
      pub blobs_written: Vec<(SegNo, [u8; 32])>,    // blob refs in segments (covers_from, segment]
      pub covers_from: SegNo,
  }
  ```

- **A checkpoint is *eligible*** (to be kept by thinning, or to serve as a floor) only if its summary exists and the summary's `checkpoint_sha256` matches. A checkpoint without a summary, because the compactor crashed between the two puts, is never a floor and never counts toward `keep_checkpoints`. It is still never deleted while it is the newest.
- Summaries are kept in memory between passes and re-read (small GETs) after a compactor restart.

### 3. PR 3: deletion and GC

#### 3.1 Policy

`CompactorConfig::log_retention: Option<LogRetention { keep_checkpoints: u32 }>`, default **None** (no log deletion). When set:
- thinning keeps at least that many eligible checkpoints (from revision 3 thinning does not run with log retention on: GC deletes the checkpoints below its floor after its marker, §3.6.5);
- the **floor F** is the segment of the oldest of the newest `keep_checkpoints` eligible checkpoints.

#### 3.2 Who deletes, and why stale writers cannot resurrect history

- **Only the compactor deletes.**
- **What may be deleted:**
  - a log segment `s < F` that is neither pinned nor a kept fence (an element of `epoch_starts`). The floor's own slot `log/F` is kept: were it deleted, a stale owner could fence junk into it, and another owner replaying from an older checkpoint would take that junk as history and fence at F + 1, above every checkpoint, so no witness would see the hole;
  - a blob keyed to a slot `≤ F` that the floor's summary does not pin;
  - checkpoints and summaries older than the floor's.
- **Never deleted:** the newest checkpoint, `epoch/` objects, the floor's own log slot `log/F`, the largest trim marker and, while it is the largest, its floor checkpoint (§3.6.2).
- **Rule 1 (stale serving owners).** The slot after a serving owner's last own segment is always the fence of a higher epoch. Kept fences are never deleted, so the stale owner's next put gets `AlreadyExists` and the slot rule closes it `Fenced`. This costs nothing on the commit path.
- **Rule 2 (stale recovering owners).** After the owner's fence put lands (`Created`, or the slot rule finds it) at slot P, the owner lists `trim/` (revision 3, §3.6.7):
  - If the largest history marker's segment `F_g` is above P, slot P was written once and later deleted: the owner abandons the fence and restarts recovery (**T27**), trying only checkpoints at or above `F_g`.
  - After `max_recovery_restarts` (default 3) counted restarts it closes with **`CloseReason::HistoryTrimmed`** (engine: `OpenError::HistoryTrimmed`), meaning "the history this open was reading was deleted under it more than that many times".
  - **Why the witness is always visible:** a GC pass deletes a log slot only after it confirmed a marker above the slot, and the largest marker is never deleted, so a marker above any deleted slot is visible to any List that starts after the deletion.
  - (Revision 2's summary-confirmed witness, R35, its refunds, R47, and its residual risk are superseded: §3.6.8.)
  - This costs one List per recovery.
- **Stray sweep.** Rule 2 can leave an empty junk fence in a deleted hole. Every `gc_sweep_every` passes (default 100), and on the first pass after the compactor starts, GC lists `log/` below the floor and `blob/` at or below it (digit prefixes of `1..=F`; Express has no `start-after` and no order). It deletes log slots below F that are neither pinned nor kept fences, and blobs keyed at or below F that the floor does not pin.
  - Junk is therefore swept, never a permanent leak.
  - It never becomes wrong data: an empty junk fence breaks the next real segment's hash link.
  - **What recovery does at that break** (ruling R39, superseded by §3.6.7). Another stale owner whose replay reads the junk fence as history meets a `prev_hash` that does not chain at the next real slot. The break is attributed to the earlier slot and, before closing `Corrupt`, the owner lists `trim/`: a history marker above that slot restarts recovery (T28), counted toward `max_recovery_restarts`; none means the log itself is broken, and the owner closes `Corrupt`.
- **Steady-state passes** need no `log/` LIST.
  - First put the pass's trim marker `trim/<F>-<q>` and wait until it is confirmed (§3.6.3).
  - Delete log slots in `[F_prev, F)` minus pins and fences, by number, in windows of `probe_window` (the previous floor's own slot goes once it is below the floor; the current floor's stays).
  - Delete blobs from the summaries' `blobs_written` for that range, minus the floor's `pinned_blobs`. Blobs orphaned by losing owners are left for the sweep.
  - Delete checkpoints and summaries below the floor, checkpoint first, then the markers of the checkpoints deleted (§3.6.4).
  - `F_prev` is held in memory, so the first pass after a restart is a sweep.
- **Racing compactors are safe:**
  - each deletes only below a floor that a present eligible checkpoint witnesses, and only after its own marker for that floor is confirmed;
  - the newest checkpoint ever written is never deleted;
  - pins are monotone (§3.3).
- **The summary-write race:** a checkpoint without a summary is ineligible, so a crash between the two puts can never make a floor whose pins are unknown.

#### 3.3 Pins

The floor's summary pins every segment with live inline entries and every live slot-keyed blob.

**Monotonicity.** Take a value that is live at any state at or above the floor and was written at segment `s ≤ F`. It was live at F, so F's summary pins it. The current index, every retained checkpoint and every `state_at(seq ≥ floor)` therefore stay readable.

Each pass reports `Notice::GcPass { floor, deleted, pinned_segments, pinned_bytes, live_bytes }`, so the ratio `pinned_bytes / live_bytes` signals when to build relocation.

#### 3.4 Slot-keyed blobs

`ns/<n>/blob/<20-digit slot>/<sha256 hex>`, with `Location::Blob { segment, hash }`.
- A live owner writes blob keys only above the committed tail, which is at least F.
- Blobs orphaned by an owner that lost its slot are swept.
- Dedup across batches is lost: storage only, never requests (cost model §9).

#### 3.5 Checkpoint keys and readers

- Keys: `ns/<n>/ckpt/<20-digit segment>-<20-digit last_seq>`, parsed by `keys::parse_ckpt`. `state_at` no longer reads segment headers.
- `ReadError::Trimmed { oldest: Seq }` is returned exactly when a read failed and a listed trim marker shows that history was deliberately deleted there; `ReadError::Busy` when a `state_at`'s checkpoints kept changing; otherwise a failure is `Corrupt`. The rule, and why it is exact, are in §3.6.6. (Revision 2's estimate from `sum/` and the reader's own `log_retention`, ruling R48, is superseded.)
- A checkpoint whose body's `last_seq` disagrees with its key's is a bad checkpoint: `state_at` skips it, and recovery falls back past it.
- With log retention off, `state_at` below the oldest kept checkpoint replays from `log/1`, as today.
- **What each actor loses and keeps:**

| Actor | Loses | Keeps |
|---|---|---|
| `state_at` / `Snapshot` | history below the floor (with log retention on); a snapshot the floor overtakes gets `Trimmed` | never wrong data; everything at or above the floor; `Corrupt` only for damage, `Busy` under checkpoint churn |
| resubmit / `outcome` | ids below the op-id cutoff (PR 1; independent of the floor) | exactly-once above the cutoff |
| Owner recovery | fallback below the floor; the full replay from `log/1` once trimmed | fallback among retained checkpoints; a stale view restarts (T27, a trim marker above its fence; T28, a marker above a replay failure) and never serves; damage at or above the floor closes `Corrupt`; `HistoryTrimmed` after the cap |
| Stale serving owner | nothing new | it hits a kept fence and is `Fenced` |
| Compactor | none | a lagging compactor reloads instead of checkpointing behind the floor |

### 3.6 Trim markers (revision 3)

**Why.** Through revision 2, GC deleted first and readers and recovery inferred the cause of a failure afterwards, from a `sum/` listing and the reader's own `keep_checkpoints`. That inference was wrong in four known ways:
1. a reader with another `keep_checkpoints`, or with retention off, misread the band between the two floors (a trim as `Corrupt`, or damage as `Trimmed`);
2. `index_at` returned `Corrupt("kept moving")` after `READ_ATTEMPTS` re-lists: contention, not damage;
3. recovery's break witness (ruling R39, T28) restarted on any summary at or above a hash break, so real damage could end as `HistoryTrimmed`, and one orphan summary was enough;
4. ruling R47's refunds patched benign fence-witness restarts that the summary-confirmed witness (R35) caused.

Revision 3 makes the classification exact. **`Corrupt` means the store is damaged; `Trimmed` and `HistoryTrimmed` mean history was deliberately deleted.** Neither is inferred from a configuration. Point 1's retention-off half is also closed at the root: every engine on a namespace runs log retention, or none does (§3.6.11).

#### 3.6.1 The marker

- **Key.** `ns/<n>/trim/<20-digit F>-<20-digit q>` is a *history marker*. `(F, q)` is the segment and `last_seq` of the floor checkpoint of the GC pass that wrote it. Core gains `keys::trim(ns, F, q)`, `keys::trim_prefix(ns)` and `keys::parse_trim(&Key) -> Option<(SegNo, Seq)>`. The body is empty: the key is the record.
- **"Largest".** The numbers are fixed-width, so S3 Standard lists markers in order, but nothing relies on order (Express lists unordered): the largest marker is the maximum of the parsed `(F, q)` pairs of one listing (`retention::largest_marker`). `G = (F_g, q_g)` below is the largest marker; it may be absent.
- **Coverage.** A marker `(F, q)` covers log slots `< F`, blobs keyed at slots `≤ F`, and checkpoints, summaries and markers below `(F, q)`.
- **Needed.** For the largest marker G, `Needed(G)` is every object a read at a seq `≥ q_g`, or a recovery that loads a checkpoint at or above `F_g`, can need: log slots `≥ F_g` (`log/F_g` included, ruling R36), the floor summary's pinned segments and epoch starts below `F_g`, blobs at slots `> F_g` and the floor's pinned blobs, the floor checkpoint `ckpt/F_g-q_g` and its summary, the newest checkpoint, G itself, and every `epoch/` object. Checkpoints above the floor checkpoint are not needed: the floor checkpoint and the log above `F_g` rebuild any state they hold.
- **The one rule for deletes.** With log retention on, a delete is sent only after its deleter has confirmed a marker that covers the key (§3.6.3), and never removes an object in `Needed(G)` for the largest marker. Since pins are monotone (§3.3) and markers only rise, a delete outside `Needed(m)` for its own marker `m` is outside `Needed(G)` for every larger G too. With it off, the only deleter is thinning, of redundant checkpoints (§3.6.5); nothing else is ever deleted, and no marker exists.

#### 3.6.2 Delete-path audit

Every `StorageRequest::Delete` in production code is sent by the compactor, from `compactor/gc.rs` (GC) or `compactor/write.rs` (thinning); the owner sends none (since PR 2), the engine none. Tests, the storage conformance suite and the simulator's and model checker's storage models also execute deletes, under test prefixes or as the store itself.

| # | Delete path | What it deletes | Range against the floor F | Could a read at or above F, or recovery from a checkpoint at or above F, need it? | Marker rule |
|---|---|---|---|---|---|
| 1 | GC range pass (`plan_range`) | log slots in `[F_prev, F)` minus the floor's pins and epoch starts | below F | no: pins and fences are kept; `log/F` is kept | covered by the pass's history marker `trim/F-q`, sent first |
| 2 | GC, ruling R34 | log slots the previous floor pinned and F does not | below F | no: not live at F, so not live at any state at or above it (§3.3) | covered by `trim/F-q` |
| 3 | GC blobs (`blobs_written` in `(F_prev, F]`, and R34's unpinned blobs) | blobs keyed at slots `≤ F` that F does not pin | at or below F | no: a value live at a seq `≥ q` and written at a slot `≤ F` is live at F, so pinned | covered by `trim/F-q` (blobs at slot F included) |
| 4 | GC sweep, log (`plan_sweep`) | listed log slots below F, unpinned, not epoch starts: old slots and junk fences in holes | below F | no | covered by `trim/F-q` |
| 5 | GC sweep, blobs | listed blobs at slots `≤ F` the floor does not pin: orphans of owners that lost their slot | at or below F | no | covered by `trim/F-q` |
| 6 | GC checkpoints | checkpoints below `(F, q)`, the previous floor's included | below F | no: reads at or above `q` start from the floor checkpoint or a newer one | covered by `trim/F-q`. Thinning no longer does this with log retention on: see row 9 |
| 7 | GC summaries (orphans included) | summaries below `(F, q)`, each after its checkpoint | below F | no: from revision 3 readers and recovery never read `sum/`; only GC eligibility does | covered by `trim/F-q` |
| 8 | Thinning, log retention off | checkpoints below thinning's cut (never the newest), then their summaries | anywhere below the cut | no: the namespace runs no log retention (§3.6.11), so no GC deletes anything and the whole log from `log/1` is kept; every thinned checkpoint is redundant | none needed: a reader or recovery that listed a thinned checkpoint and gets a 404 walks down to an older one or replays from `log/1` (a missing checkpoint is skipped), and the re-list after a failed attempt retries (§3.6.6) |
| 9 | Thinning, log retention on | checkpoints below the cut, which equals or trails the next floor | can include the **current** largest marker's floor checkpoint, deleted before the pass that will cover it writes its marker | **yes**: a read at a seq in `[q_prev, q_new)` needs the previous floor checkpoint, and the log below it is gone; it would read `Corrupt` | **moves**: with log retention on, thinning is skipped and GC deletes the same checkpoints after its marker (`plan_range` already deletes checkpoints below the floor) |
| 10 | Old markers | markers below the deleter's own confirmed one | below every marker that still matters | no: classification uses only the largest, and a lower marker is deleted only after a higher one is confirmed | §3.6.4 |
| 11 | Storage conformance tests, sim and model storage | test keys, the store's own bookkeeping | n/a | n/a | n/a |

**Never deleted:** `epoch/` objects; kept fences (epoch starts); `log/F` for the largest floor (R36: were it deletable, a junk fence there would sit above every marker); the newest checkpoint; while G is the largest marker, the floor checkpoint `ckpt/F_g-q_g` and its summary; the largest marker.

**The audit, for each setting.** Only the compactor deletes, and every compactor on a namespace runs log retention, or none does (§3.6.11), so the two settings never meet:
- *Retention on:* GC deletes (rows 1–7, 10) only after its confirmed marker, and only outside `Needed(G)`; thinning is skipped (row 9). A checkpoint GC deletes is below its own floor, so at or above `q_g` a reader walks down to the kept floor checkpoint at worst.
- *Retention off:* no GC and no marker; thinning (row 8) deletes only checkpoints below its cut, never the newest; nothing else is deleted, so every state is rebuilt by the log from `log/1`. A reader or recovery that meets a thinned checkpoint walks down past it, to an older one or to `log/1`, or re-lists and retries. On an honest store it never classifies `Corrupt` (the log replay cannot fail), and never `Trimmed` (no marker: nothing is below `q_g`). Contention stays `Busy`.

**A thinned checkpoint is not damage.** A reader finds checkpoints by `List ckpt/`. A checkpoint deleted before the List is simply not listed. One listed and then deleted answers its Get with nothing: `checkpoint_at` already treats that as a bad checkpoint and walks down to the next older listed one, or to `log/1`. With log retention on only GC deletes checkpoints, below its floor, so at or above `q_g` the walk reaches the floor checkpoint (kept) at worst; the floor checkpoint plus the log above `F_g` is enough. If the attempt fails anyway, the re-list differs from the listing it used (the deleted key is gone), so the reader retries rather than classify (§3.6.6). Recovery likewise skips a missing checkpoint (T26) and falls back.

#### 3.6.3 Writing a marker

- **Order.** A GC pass, once it has chosen its floor (unchanged: eligibility by summary sha, §2.3), puts `trim/F-q` with `PutIfAbsent`, empty body, and sends no delete until the marker is confirmed. Then log slots, blobs and checkpoints, then summaries (as today), then old markers (§3.6.4).
- **Confirmed** means the put answered `Created` or `AlreadyExists`. Under the storage contract `AlreadyExists` proves the key exists: an equal marker from an earlier attempt, a crashed pass or a racing compactor with the same floor is as good as ours. No read-back is needed.
- **`Ambiguous` and `Transient`** retry the same put with backoff until it is confirmed. `Permanent` closes the compactor, as everywhere. Nothing is deleted meanwhile.
- **A crash between the marker and its deletes** leaves a marker that over-claims: nothing below it was deleted yet. That is allowed. The marker records a decision to give up that history, and the next pass (a sweep, since `F_prev` is in memory only) carries it out. Until then a failure below the marker reads `Trimmed`, which is the accepted reading of damage below the floor.
- **A racing pass with a lower floor** (a lagging compactor) still writes its own, lower marker before its own deletes. That is harmless: the largest marker is unchanged, its deletes are below its own floor and outside `Needed` of the larger one (pins are monotone), and it deletes only markers below its own.
- **Coverage is monotone.** If a higher pass deletes our marker after we confirmed it, our deletes are covered by the higher one, which covers more.

#### 3.6.4 Deleting old markers

- **When and by whom.** Last in a GC pass, after its summaries: for each checkpoint the pass deleted, `trim/<s>-<q>` (deleting a missing key is `Ok` and free). The previous pass's floor checkpoint is below the new floor, so its marker goes this way, with no listing and nothing held in memory. A sweep pass also lists `trim/` and deletes every marker below its own. Nobody ever deletes a marker at or above its own confirmed marker, so the largest is never deleted.
- **Readers stay correct** because the `trim/` List is sent after the read failed, and the store is strongly consistent: a List started after a put was acknowledged sees it. The deletes that made the read fail were sent after their covering marker was confirmed, and a marker is deleted only after a higher one was confirmed. So the List sees a marker at least as high as the one covering anything that read lost. This is the one consistency assumption the rule makes, the one the conformance suite already checks (properties 5 and 9).
- **Leaks.** A crash between a pass's checkpoint deletes and its marker deletes can leave a marker whose checkpoint is gone; the next sweep removes it.

#### 3.6.5 Thinning

- **Log retention on: no separate thinning.** Thinning ran before the GC pass that follows it and could delete the current largest marker's floor checkpoint before the new marker existed (audit row 9). GC's `plan_range` already deletes every checkpoint and summary below its floor, after its marker, and its floor is never below thinning's cut (thinning's eligible set is a subset of GC's and keeps at least as many). The net effect on stored checkpoints is the same.
- **Log retention off: no marker.** No engine on the namespace runs log retention (§3.6.11), so nothing deletes the log and every checkpoint thinning deletes is redundant: the log from `log/1` rebuilds any state it held. Thinning deletes, as before revision 3, with no marker. (Revision 3 first had it put a checkpoint marker `trim/<cut>-ckpt`, ruling R53, for a namespace shared with a retention-on engine; that configuration is now refused.)

#### 3.6.6 Readers

All reader classification moves into core, as a sans-IO `reader` module (the owner's and compactor's style), which the engine drives and the simulator and model checker run. The engine keeps no `retention_keep`: readers do not depend on their engine's configuration.

- **`state_at(seq)`.** An attempt lists `ckpt/`, walks down from the newest checkpoint with `last_seq ≤ seq` past missing or bad ones, and replays the log to `seq`. On failure (a missing object, a failed check, a broken chain) it re-lists `ckpt/`:
  - if the checkpoints with `last_seq ≤ seq` differ from those the attempt used, it retries with the new listing, at most `READ_ATTEMPTS` (3) attempts in all;
  - then one `List trim/`, and:
    1. `seq < q_g`: `ReadError::Trimmed { oldest: q_g }`;
    2. else, if every attempt's re-list differed: **`ReadError::Busy { seq, attempts }`** (retry; never damage);
    3. else (a stable listing): `ReadError::Corrupt`.
- **Snapshot reads and live reads.** A value read that fails lists `trim/` once: `Trimmed { oldest: q_g }` when the read's seq is below `q_g`, else `Corrupt`. A snapshot's seq is its own; a live read (`NamespaceHandle::read`, `Txn::read`) uses the owner's index `last_seq`, so a stale serving owner whose view the floor has overtaken reads `Trimmed` instead of `Corrupt`.
- (Revision 3 first had a clause 2 between 1 and 3, `Trimmed` by a checkpoint marker when the floor checkpoint was thinned, with a confirming `ckpt/` List, rulings R58 and R60, and the band of ruling R61. It existed only for a namespace shared by engines with different `log_retention`, which §3.6.11 refuses.)
- **`ReadError::Busy { seq: Seq, attempts: u32 }`**, displayed "state at seq {seq} changed under {attempts} attempts; retry": the checkpoints a `state_at` depends on kept changing (a compactor checkpointing or thinning faster than the read could fetch). It never means damage. Retry with backoff; if it persists, a namespace is checkpointing very often (raise `checkpoint_min_segments`).
- **Why it is exact.**
  - *Honest stores never read `Corrupt`.* With log retention off nothing but redundant checkpoints is ever deleted, so an attempt that walks past missing ones reaches an intact checkpoint or `log/1`, and the log replays. With it on, a stable listing and `seq ≥ q_g`: the floor checkpoint qualifies and is listed (only GC deletes checkpoints, and it deletes this one only under a higher marker, which would then be G); its Get was answered after the listing, before the re-list that still lists it, so it was present, and the attempt reached it or a newer intact checkpoint and then read only log slots above `F_g`. All of that is in `Needed(G)`, so its failure is damage. A value live at a seq `≥ q_g` is pinned or above the floor.
  - *Damage at or above the floor never reads `Trimmed`.* Clause 1 needs `seq < q_g`, and a marker is put only by a GC pass that chose that floor, never by damage.
  - *Damage below the floor reads `Trimmed`* (accepted): that history is given up either way.

#### 3.6.7 Recovery

Recovery uses the markers, by slot. One rule: **a failure that suspects slot s restarts recovery iff `s < F_g`; otherwise it closes `Corrupt`.**

- **The fence witness (T27), kept.** After the fence lands at slot P (`Created`, or the slot rule finds ours), the owner lists `trim/` (instead of `ckpt/`, then `sum/`). `P < F_g`: P lies in history below a floor checkpoint, so it was written once and is empty only because it was deleted; the fence is in a hole, and recovery restarts. Otherwise P was never deleted (nothing at or above `F_g` is), the replay that reached `P − 1 ≥ F_g` chained through the kept `log/F_g`, so it was genuine, and the owner serves. This is not a heuristic: it is exact with markers, and still necessary, because a hole looks exactly like the end of the log to the tail probe. It costs the one List per open it always cost. A compactor that checkpoints and summarises the owner's own fence before the witness List can raise the floor to at most P, never above it, so the benign restart that ruling R47 refunded cannot happen.
- **The failure witness (T28, generalised from R39).** A replay failure that would close `Corrupt` (in the tail probe, or while the slot rule reads or absorbs a predecessor's segment during fencing, an undecodable one included; ruling R55) lists `trim/` first. The suspect slot is: for a `prev_hash` break between slots `t − 1` and `t`, the earlier slot `t − 1` (the one whose bytes `t` rejects; when a junk fence in a hole chains onto a genuine `t − 1`, the break shows at `t + 1` and the suspect is the junk slot itself; when it does not, `t − 1` is below the hole and so below the floor too); for a segment that does not decode, fails its CRC, names another namespace or slot, or breaks epoch order, its own slot. (An epoch above ours is still `Fenced`, not a failure.) `s < F_g` restarts; otherwise `Corrupt`. Honest runs never close `Corrupt` here: junk exists only in holes, holes only below a history marker written before the delete, and a chain through junk breaks at or before the kept `log/F_g`, so the suspect is below `F_g`. Damage at or above `F_g` has a suspect at or above it and closes `Corrupt`. (This covers the junk-refill case of R39: a stale owner refills a deleted slot `F_g − 1` with a junk fence, and the break is noticed reading `log/F_g`: the suspect is `F_g − 1`.)
- **After a restart** the owner tries only checkpoints at or above the proving marker's `F` (the restart floor; `abandoned`, the own-epoch exception and the refunds are removed: our abandoned fence is below that floor, so no checkpoint of it can qualify). If none of them loads (all missing or bad), it first re-lists `ckpt/` when any was missing (ruling R54, the reader's rule P8): a thinner may delete listed checkpoints between the List and their Gets, never the newest, so a listing (of checkpoints at or above the floor) that names a checkpoint not in the union of every listing this attempt saw is tried afresh (ruling R78). No cap is needed: the union only grows, and only by keys that were created, so even a listing that flaps ({3}, {3,5}, {3}, ...) is stable at its third List. Re-lists after the first wait a fixed backoff (`backoff_initial_us`, the retry timer path); time decides only when, never how the set is judged. Only a stable listing whose loads all fail goes on: it lists `trim/` again, and a larger history marker means the floor moved past them (T29, a restart with the new floor); the same marker means every checkpoint at or above the floor is damaged, and it closes `Corrupt`. The first, unfiltered attempt re-lists the same way before replaying from `log/1`.
- **The cap.** `max_recovery_restarts` (default 3) keeps its meaning: counted restarts, after which the next closes `HistoryTrimmed`. Every restart emits `Notice::RecoveryRestarted { cause, suspect, marker }`, and the refused one before `HistoryTrimmed` emits `Notice::RestartCapReached` with the same evidence. Every restart is now proven by a marker above its suspect, and every restart after the first needs a strictly larger history marker than the previous one (the owner already reads only at or above the old one), so the count is bounded by the GC passes that overtook this open. `HistoryTrimmed` therefore means exactly "the history this open was reading was deleted under it more than `max_recovery_restarts` times". Retrying the open is safe.
- **The first attempt** is unfiltered (it has no marker yet). If it falls back below the floor because every checkpoint at or above it is bad, it meets a hole, its fence witness restarts it once, and the filtered attempt then closes `Corrupt`. Damage costs one restart, never a `HistoryTrimmed`.
- The compactor is unchanged: it never closes on storage contents (a chain or decode failure reloads it), and a compactor that fell below the floor and builds on a hole skips its checkpoint at step 3, since the floor checkpoint is listed above it.

#### 3.6.8 What revision 3 supersedes and keeps

- **Superseded:** the summary-confirmed fence witness (ruling R35) and its `ListWitnessSummaries`; the break witness's `sum/` listing (ruling R39); the abandoned-fence acceptance, the refunds and `MAX_REFUNDS` (ruling R47) and the "residual risk" of §3.2; the reader's floor estimate from `sum/` (ruling R48) and `Fetcher::retention_keep`; `Corrupt("kept moving")`; the operator caveat that every engine must use the same `log_retention` (on or off is now enforced, §3.6.11; `keep_checkpoints` may differ); thinning with log retention on. By the amendment (ruling R68): the checkpoint marker (R53), the reader's clause 2 and its confirming List (R58, R60), R61's band, GC's handling of the largest checkpoint marker (R62, point 1).
- **Kept:** the fence witness itself (T27), now by marker; `log/F` kept (R36); kept fences; eligibility by summary sha for choosing a floor (§2.3); pins (§3.3); the sweep; the sim's excuse of a never-served owner whose replay read a refill (inv 5).

#### 3.6.9 Cost

- **GC pass:** +1 PUT (the marker), +1 free DELETE per deleted checkpoint (its marker, usually absent). On Standard $0.000005 per pass. A sweep adds one `List trim/` (a page). A GC pass follows each checkpoint, so it is one more small PUT per checkpoint: at most about half the "checkpoint PUT + LIST" term of cost model §10, so at most $0.29 a month at λ = 1,000/s on Standard (balanced), against $279 for the namespace, and $0.07 on Express.
- **Thinning with retention off:** unchanged from revision 2 (no marker).
- **Open:** the fence witness's one List moves from `ckpt/` to `trim/`, and its conditional `sum/` List is gone; the setting check adds one GET of an `epoch/` object (§3.6.11).
- **Failure paths only:** a failed read lists `trim/` once (it listed `sum/` before); a failed `state_at` re-lists `ckpt/` per attempt, as before; a recovery failure lists `trim/` once (it listed `sum/` before). A `trim/` listing is one page: markers are deleted as they are superseded.
- The request budget gains `PUT trim`, `DELETE trim` and `LIST trim` rows; `LIST` per steady-state GC pass stays at most 2.

#### 3.6.10 Verification

- **Sim invariant 16 (deletes are covered).** From the storage model's history: every delete by a compactor with log retention that may have landed started after a marker covering its key had landed, and no delete removed an object in `Needed(G)` for the largest marker landed when it started. Thinning (log retention off) deletes only checkpoints and summaries below the newest checkpoint.
- **Sim invariant 17 (exact classification).** Reader actors (core's `reader`) run `state_at` at random seqs and snapshot reads during `--faults trim` runs, through the faulty scheduler.
  - No reader `Corrupt` and no owner or compactor `Corrupt` in a run, or the part of a run, without injected damage (checkpoint damage on landing is not injected damage: recovery and readers fall back past it).
  - A reader `Ok` equals the model's state or value at its seq; `Trimmed` only when the seq is below the largest marker landed when its `trim/` List was answered; `Busy` is allowed and counted.
  - Every recovery restart is proven: the owner reports `Notice::RecoveryRestarted { suspect, marker }`, and that marker had landed when the List was answered and lies above the suspect.
  - **Damage phase.** After the workload quiesces, a run with `damage` drawn (half the `trim` runs) stops the compactors and flips one byte of, or removes, one object in `Needed(G)` (removal only for checkpoints, summaries and blobs; a removed log slot is indistinguishable from the log's end, see residual risks), chosen from the store's ground truth. Then readers probe seqs at and above `q_g` (and some below), and a fresh owner opens. Every probe that fails at a seq `≥ q_g` reads `Corrupt`; the fresh open serves the model's state or closes `Corrupt`, never `HistoryTrimmed`; probes below `q_g` may read `Trimmed`.
- **One setting per run.** Every owner and compactor of a simulated run has log retention on (the trim profile; its late compactor keeps 2 against the others' 1) or off (the other profiles). A dedicated sim test races first opens with different settings through the faulty scheduler (§3.6.11).
- **Mutations**, each caught under `--faults trim` within 2,000 seeds: `SkipTrimMarker` (GC deletes without a marker; 16, and 17 by a reader or owner `Corrupt`), `DeleteBeforeMarker` (GC sends its deletes with the marker put, not after its confirmation; 16), `ReaderIgnoresMarker` (the core reader classifies every failure `Corrupt`; 17), `ReaderTrimmedAbove` (the reader compares with `F_g` instead of `q_g`; 17, damage phase). `BreakClosesCorrupt` and `SkipFenceWitness` stay. `GcUsesUnsummarisedFloor`, `GcIgnoresPins`, `GcDeletesFences` stay.
- **Coverage.** T27 (fence witness), T28 (failure witness), T29 (the floor moved past every checkpoint at or above it), and reader items: retried after a re-list, `Trimmed`, `Busy`, damage surfaced as `Corrupt` by a reader and by an open. T28 and T29 are rare and reached by corpus genomes if the sweeps miss them.
- **The trim model.** The marker put is a separate action (`WriteMarker`) after `PlanGc`; `Delete` actions are enabled only once it has landed (the `DeleteBeforeMarker` mutation enables them at once). New `always` properties: every delete was covered by a marker present when it ran; no owner closes `Corrupt` without damage; every restart was proven by a marker above its suspect. A bounded `Damage(key)` action (at most one, on an object in `Needed(G)`) and an atomic `Read(seq)` action (at most one, driving core's `reader` to completion against the model store) give: a read below `q_g` may be `Trimmed`, at or above it is `Ok` or, after damage, `Corrupt`; damage never leads to `HistoryTrimmed`. Reachability: a marker written, a delete after it, a damage closing an owner `Corrupt`, a read `Trimmed`. `SkipTrimMarker` and `DeleteBeforeMarker` are caught with a mutation-off control.
- **Residual risks.**
  - A *removed log slot* at or above the floor (an object the backend lost) still looks like the log's end to the tail probe, as it did before revision 3; recovery may fence into it. Object stores do not lose objects silently at that rate, and nothing in the engine deletes there, so it is out of scope and not injected.
  - Damage below the floor reads `Trimmed`, as accepted.
  - A marker that over-claims (crash between the marker and its deletes) makes failures below it read `Trimmed` until the next pass deletes them.
  - The rule relies on strong list-after-write consistency (S3 Standard, Express, LocalFs, SeaweedFS under conformance properties 5 and 9).

#### 3.6.11 The namespace's `log_retention` (ruling R68)

**Whether a namespace runs log retention is fixed when it is created**, by its first open. Exactness needs it: a retention-off thinner can delete a retention-on engine's floor checkpoint, and a retention-on GC deletes history a retention-off reader replays. `keep_checkpoints` is not part of the setting: engines with log retention on may differ in it (each GC pass writes its own marker first, §3.6.3, and readers and recovery go by the largest), and the smallest then decides how much history is kept.
- **The record.** Every `epoch/<e>` object carries it: `"CDBE" | version | crc32c | instance id | log retention u8 (0 off, 1 on)`, 26 bytes (it was 21). An owner opens with its engine's compactor's setting. An engine with no compactor deletes nothing, so its owner does not compare (ruling R77): it carries the newest record's setting forward into its own record, and on a first open (nothing listed) records off.
- **The check.** Recovery lists `epoch/` as before. With no epoch listed it puts `epoch/1` with its own setting. Otherwise it Gets the newest listed epoch's record first, and claims the next epoch only if the setting is its own (an owner without a compactor adopts it); otherwise it closes `CloseReason::InvalidConfig` (engine: `OpenError::InvalidConfig`) having written nothing. Every claim copies a record it has checked, and `epoch/1` is created once, so every record holds `epoch/1`'s setting.
- **The race.** Concurrent first opens both list no epoch and race on `epoch/1`'s create-only put: one gets `Created`; the other gets `AlreadyExists`, re-lists, reads the winner's record, and closes `InvalidConfig` if the settings differ (or claims `epoch/2` as before if they agree). An `Ambiguous` put resolves by the Get it already made.
- **Damage, not config.** A listed record that is missing or fails to decode is `Corrupt` (`epoch/` objects are never deleted); `Transient` and `Ambiguous` Gets retry with backoff, as everywhere in recovery.
- **Every deleter is bound.** Only the compactor deletes, and the engine starts one only after its owner's open has passed the check, seeded from that owner (`CompactorSeed::log_retention`); `Compactor::new_seeded` closes `InvalidConfig` at once, before any request, if its config disagrees with the seed. The simulator and the model checker run every owner and compactor of a run with the run's one setting (a simulator run with no compactors opens its owners without one).
- **Changing it** on an existing namespace is not supported: it is fixed at creation. A migration (for example a recorded, monotone switch from off to on) is a follow-up.
- **Cost.** One GET of a 26-byte object per open of an existing namespace (none on its first open), on the open path only; 5 more bytes per `epoch/` object. Nothing on the commit or read paths. Latency: the GET is a sequential round trip before the epoch claim, so an open of an existing namespace takes one GET longer (about 20-30 ms on S3 Standard, a few ms on Express).

### 4. Knobs (Balanced defaults)

**Safety depends on none of these.**

| Knob | Struct | Unit | Default | Safe range | Trades |
|---|---|---|---|---|---|
| `window_us` | Owner | µs | 50,000 | 5,000–1,000,000 (0 only with `max_put_rate`) | ack latency for PUT cost: k = 1 + λW, PUT/s ≤ 1/max(W, L) |
| `max_put_rate` | Owner | segments/s | none | 1–100 | latency under load for a hard PUT cap |
| `target_ops_per_segment` | Owner | ops | none | 1–100 | latency at low load for fewer PUTs per op |
| `window_max_us` | Owner | µs | 1,000,000 | ≥ `window_us`, ≤ 1 s | the most adaptive batching may wait |
| `max_batch_bytes` / `max_batch_ops` | Owner | B / ops | 8 MiB / 10,000 | unchanged | segment size against put latency |
| `inline_threshold` | Owner | B | 16 KiB | 16 KiB–1 MiB | blob PUTs and ack latency against segment size and pinned dead bytes |
| `op_retention_ms` | Owner | ms | 3,600,000 (1 h) | 600,000–86,400,000 | retry-dedup horizon against memory and checkpoint size |
| `max_outcomes` | Owner | count | 1,000,000 | 10⁵–10⁷ | the same, bounded by count: 20 B checkpoint + 78 B RAM each |
| `max_future_ms` | Owner | ms | 300,000 | 1,000–3,600,000 | tolerance for fast client clocks against how long a wild id is held |
| `checkpoint_ratio` | Checkpoint policy | fraction | 0.5 | 0.25–2 | recovery tail against checkpoint bytes: WA ≤ 1/r |
| `checkpoint_max_segments` | Checkpoint policy | segments | 10,000 | 1,000–50,000 | worst recovery tail against checkpoint rate |
| `checkpoint_min_segments` | Checkpoint policy | segments | 100 | 10–1,000 | checkpoint PUTs on small namespaces against their tail |
| `keep_checkpoints` (thinning) | Checkpoint policy | count | 2 | 1–5 | checkpoint storage against fallback depth and `state_at` speed |
| `log_retention` | Compactor | policy | off | opt-in; `keep_checkpoints` 2–10; on or off is fixed at the namespace's creation (§3.6.11) | history horizon against log storage |
| `compactor_workers` | Engine | threads | 1 | 1 to cores/2 | checkpoint lag against CPU and peak memory |
| `compactor_memory_bytes` | Engine | B | 0 | 0 to RAM/4 | memory against checkpoint CPU (resident LRU) |
| `fallback_poll_us` | Compactor | µs | 300,000,000 | 60 s–1 h | idle GETs against checkpoint staleness if notices fail |
| `gc_sweep_every` | Compactor | passes | 100 | 10–1,000 | stray lifetime against LIST cost |
| `probe_window` / `probe_bytes` | Owner, Compactor | count / B | 32 / 64 MiB | 32–256 | open latency against memory; raise with `checkpoint_max_segments` |
| `cache_bytes` | Engine | B | 256 MiB | workload | memory against read GETs |
| `idle_close_after` | Engine | s | none | ≥ 10 × the open time | memory of idle namespaces against open cost |
| `max_recovery_restarts` | Owner | count | 3 | 1–10 | how long recovery chases a moving floor (each restart proven by a trim marker) before `HistoryTrimmed` |

**Presets** (cost model §10). `LatencyFirst`: W = 10 ms on Standard, W = 0 with `max_put_rate` 140 on Express; K_max 1,000; 1 h; compactor memory = RAM/8; fallback 60 s; keep 2. `Balanced` is the defaults above. `CostFirst`: W = 500 ms; r = 1, K_max 50,000; 10 min; fallback 1 h; keep 1.

## Non-goals

- Local cache and field-node retention (#8; "never trim what the hub hasn't acknowledged" belongs there), causal-stability trimming, and a cold archive tier.
- Relocating live values out of pinned segments. Watch `pinned_bytes / live_bytes`.
- Moving outcomes into append-only `ops/` chunks with a membership filter (cost model §7.3).
- Incremental (delta) checkpoints (cost model §4).
- Pruning tombstones from the index (ABA on `VersionIs(0)`).
- Time-based log retention.
- The checkpoint layout and decode speed.
- Seeding the read cache on commit, and engine request metrics. Both are useful (cost model §9, §13) but are engine features of their own.
- A compactor in a separate process, and who runs it when ownership moves (#15).
- **Bounding the epoch objects and kept fences that accumulate per open.** This needs leases (#15). Until then the operator docs say to keep namespaces open.
- Prefix sharding of namespace keys against S3 request-rate limits (cost model §11). It goes in the operator docs only.

## Anti-goals

- Safety that depends on wall-clock time, lease timing or a minimum age before deleting.
- An ack for an op that is not in history, an op applied twice, or a read returning bytes other than those written.
- From PR 2: the owner doing checkpoint work or deletes.

## Alternatives considered for safe deletion

| Alternative | Why rejected |
|---|---|
| Minimum age before a delete (SlateDB, Delta) | Time-based, so it breaks the anti-goal. A paused zombie is exactly the failure it misses. |
| Overwrite trimmed segments with stubs using `If-Match` | One stub per segment forever. It needs conditional overwrite, which is unverified on Express and SeaweedFS. |
| An epoch Get before every ack | Serial with the put, so it roughly doubles commit latency, and recovery still needs its own check. |
| Generations or prefix rotation | Every owner must switch prefix, which is effectively a takeover (#15). |
| Never deleting log segments | The log is most of the growth once checkpoints are bounded. |
| Relocation instead of pinning | The owner's index would have to learn relocations through the log. Deferred. |

Kept fences can later be bounded by lease expiry once #15 exists.

## Constraints

- Core stays sans-IO, deterministic and wasm32-buildable, including `cost_estimate`. The sim library stays wasm32-buildable.
- The verification harness covers every PR:
  - coverage transitions (owner T27; compactor C-transitions);
  - sim faults and invariants;
  - Stateright;
  - mutants over new core code;
  - property tests for every new encoding and pure function.
- No production users: formats, keys, defaults and APIs change freely, with no migration. Encoding version 3 arrives in PR 1, and later PRs change keys and formats in place.
- The repo is public: no account IDs, ARNs, bucket names, credentials or absolute local paths.
- CPU: at most 4 cores.
- The simulator pins its own `window_us` (10 ms) so that changing the default does not move existing seeds or the coverage gate's calibration.

## Verification per PR

**PR 1:**
- Property tests: `OpId` time round trip and time ordering; `replay` with cutoffs against a naive model (including the count term); `checkpoint_due` against its formula; encoder round trips; `cost_estimate` reproduces the cost model tables within 5%.
- Owner tests for each admission branch, `max_outcomes`, the trigger, thinning and adaptive batching.
- Sim:
  - wall clock with per-owner and per-client skew;
  - `op_retention_ms` short enough to expire within a run;
  - invariant 7 unchanged;
  - **invariant 11:** `Expired` only below the acking owner's frozen cutoff;
  - thinning on in every profile;
  - **invariant 13a:** the newest checkpoint is never deleted;
  - conformance properties 8–10 on the storage model;
  - the request budget test per preset.
- Model check: owner thinning deletes in the model, and the five properties still hold.
- Mutations: `ExpiryCutoffNotMonotone`, `ExpiryIgnoredOnAdmit`, `ThinningDeletesNewest`.

**PR 2:**
- Compactor transitions C1–C11.
- The sim runs compactors through a modelled pool (1 worker, round robin), with lost and delayed notices as faults, and crashes and restarts like owners. Invariant 5 and the skip-notice check cover compactor checkpoints.
- New check `checkpoint_matches_log`: every intact checkpoint equals `replay` of history up to it, and every summary matches its checkpoint.
- The request budget: idle GETs while caught up = 0.
- Model check: atomic `WriteCheckpoint` and `WriteSummary` actions, interleaved separately.
- Mutations: `CheckpointOmitsOutcomes` (moved), `CompactorSkipsListBeforeCheckpoint`, `SummaryBeforeReadBack`.

**PR 3:**
- Conformance on every backend.
- `--faults trim`:
  - log retention with `keep_checkpoints = 1`, a small trigger, a second racing compactor, and delete faults;
  - pauses and the zombie supply stale owners;
  - invariants read the storage model's *history* of first-landed objects;
  - **12:** a `Created` put at a previously occupied log key is an empty fence, and its owner acks nothing before restarting; or it is the very segment that first landed there (a serving owner re-putting its own `Ambiguous` batch after a stalled slot-rule Get found the slot deleted; ruling R40, D1);
  - **13:** kept fences and the newest checkpoint are never deleted;
  - **14:** every live entry of the final state, and of every eligible retained checkpoint at or above the highest floor any GC pass chose, resolves to a present object with matching CRC or SHA-256 (below that floor a checkpoint may lose history legitimately until the next pass deletes it: a pass cut short by a crash, or a racing compactor's checkpoint landing below a floor after that pass listed `ckpt/`; ruling R40, D3);
  - **15:** every deleted log slot is strictly below, and every deleted blob at or below, as many checkpoints as the deleting compactor keeps, each of which landed with its summary before the delete (it reads landing times from the store, not the floor the compactor reports; ruling R40, D2, extended to blobs);
  - **16** and **17** (revision 3, §3.6.10): every delete was covered by an earlier marker and removed nothing a read at or above the largest floor needs; and classification is exact: no `Corrupt` without injected damage, `Trimmed` and every recovery restart proven by a landed marker, and damage at or above the floor (the damage phase) surfacing as `Corrupt`, never `Trimmed` or `HistoryTrimmed`;
  - reader actors run core's `reader` in the `trim` profile, which also adds a retention-off compactor in some runs;
  - coverage expects T27 and the GC transitions; T28 (the failure witness, §3.6.7) and T29 are too rare for the sweeps and are reached by corpus genomes.
- **The Stateright trim model is required:** two owners, the compactor as atomic `WriteCheckpoint`, `WriteSummary` and `PlanGc` (sweep, or steady-state by number from the previous floor) actions plus individual `Delete(key)` actions, keep 1, three slots, no faults. A single search with a crash and two checkpoints is too slow for every PR (over 55M states), so (rulings R43, R45):
  - every PR runs two searches: one crash and one checkpoint (`trim_ci`: junk replay and T28 need the crash), and no crash and two checkpoints (`trim_ci_two_checkpoints`: a rising floor);
  - the weekly workflow runs the combined bound (a crash and two checkpoints);
  - the mutation catches stop at the first counterexample, at four slots where needed, and each replays its counterexample with the mutation off to show the mutation is what breaks it.
  - Properties: committed acks in history; resurrection only by an empty fence whose owner never acks definitively (`Committed` or `Conflict`) before restarting (ruling R44); kept fences never deleted; GC deletes log slots only strictly below its floor (`log/F` kept, ruling R36); and from revision 3 every delete covered by a marker present when it ran, no `Corrupt` without damage, every restart proven by a marker, a bounded damage and read (§3.6.10).
  - Reachability: a delete happened; a junk fence lands in a hole; **a lower-epoch owner's segment put answered `AlreadyExists` at a kept fence after deletions below it**; T27 reached; with a crash, a recovering owner replays another owner's junk fence and T28 is reached; a checkpoint present without its summary.
- Mutations: `GcDeletesFences`, `GcIgnoresPins`, `SkipFenceWitness`, `GcUsesUnsummarisedFloor`; from revision 3 `SkipTrimMarker`, `DeleteBeforeMarker`, `ThinningSkipsMarker`, `ReaderIgnoresMarker`, `ReaderTrimmedAbove` (§3.6.10).

## Done when

- **PR 1:**
  - checkpoint size is bounded by `max_outcomes` and live paths;
  - checkpoint write amplification is bounded by 1/r;
  - stored checkpoints stay at `keep_checkpoints`;
  - `Expired` works end to end;
  - presets and `cost_estimate` exist;
  - `docs/operations.md` exists;
  - the request budget is in CI;
  - all sweeps and the model check are green.
- **PR 2:**
  - the owner has no checkpoint code;
  - the compactor pool, LRU and notices work in the engine;
  - an idle namespace issues 0 requests between fallback polls;
  - a local bench shows no p99 step at checkpoint boundaries (a before/after table in the PR).
- **PR 3:**
  - conformance 8–10 pass on SeaweedFS;
  - the 10,000-seed `--faults trim` sweep is gated in CI;
  - the trim model passes, with state counts in the README;
  - (revision 3) trim markers: the `--faults trim` sweeps report no `Corrupt` outside the damage phase and invariants 16 and 17 hold; `docs/operations.md` documents `log_retention` as fixed at a namespace's creation (an open with another fails `InvalidConfig`) instead of a "same `log_retention`" caveat;
  - ARCHITECTURE.md, the README roadmap and the operator docs are updated.

## Calls made without asking

Round 2. Round-1 calls that still stand are folded into the design above.

1. **Thinning comes in PR 1, done by the owner's checkpointer,** before the compactor exists. So the owner deletes checkpoints (never log segments) until PR 2 moves thinning to the compactor. Alternative: wait for PR 2, which leaves the checkpoint storage leak open through PR 2.
2. **`Delete` and conformance 8–10 move to PR 1,** because thinning needs them.
3. **`checkpoint_min_segments`** (default 100) is added to the ratio trigger, so a small checkpoint does not cause a checkpoint every few segments.
4. **The compactor has its own input and output types** (`StateMachine` gains associated types), with an explicit grant, evict and release protocol for the engine's pool. Alternative: extend the owner's `Input`/`Output`, which muddies both.
5. **Notices carry the segment bytes in-process** (`bytes: Option<Bytes>`; the compactor still checks the CRC and the hash chain), so a resident compactor follows with zero GETs (cost model §5.1).
6. **Read-back is a GET after the put** (1 GET of C per checkpoint), as well as decoding before the put. The GET catches damage in storage, such as the sim's corrupt-on-landing fault, before a summary vouches for the checkpoint.
7. **Summaries live under `sum/`**, not next to the checkpoint under `ckpt/`, so `ckpt/` listings and the witness stay one key per checkpoint. They also record `blobs_written`, so blob GC needs no LIST outside sweeps.
8. **`inline_refs` lives in `Index`** (the owner also maintains it; 16 B per segment with a live entry) and is rebuilt on load rather than encoded.
9. **The first GC pass after a compactor start is a sweep,** because `F_prev` is held in memory only. Alternative: a persisted progress record, which is another object type.
10. **Log retention reuses thinning's count:** `log_retention.keep_checkpoints` raises thinning to at least that many, and the floor is the oldest of them.
11. **The default window is now 50 ms** (Balanced). The simulator and model checker pin their own windows so their seeds and state counts do not move.
12. **Prices are a table in code** (`Prices::us_list_2026_12`) with a "re-check before relying" doc, not fetched.
13. **The `HistoryTrimmed` close reason** replaces round 1's `Corrupt` for the restart cap (the user's decision); `OpenError` gains the same variant.
14. **Express's latency-first preset** uses W = 0 with `max_put_rate = 140`, the measured Express ceiling, because the cost model says W = 0 is unsafe for cost without a rate cap.
