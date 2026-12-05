# Compaction and retention (issue #9)

Date: 2026-12-03, revision 2. Issue: #9. Builds on the log engine slice 1 spec (`2026-11-29-log-engine-slice-1-design.md`, cited as "slice 1 spec"), the hardening spec (`2026-11-30-slice-1-hardening-design.md`), the verification spec (`2026-12-03-verification-slice-design.md`) and the **cost model** (`docs/design/2026-12-03-cost-model.md`, cited as "cost model §n"). The design was talked through with the user twice on 2026-12-03, and their decisions are folded in. "Calls made without asking" lists only what was decided after the second round.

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
- thinning keeps at least that many eligible checkpoints;
- the **floor F** is the segment of the oldest of the newest `keep_checkpoints` eligible checkpoints.

#### 3.2 Who deletes, and why stale writers cannot resurrect history

- **Only the compactor deletes.**
- **What may be deleted:**
  - a log segment `s < F` that is neither pinned nor a kept fence (an element of `epoch_starts`). The floor's own slot `log/F` is kept: were it deleted, a stale owner could fence junk into it, and another owner replaying from an older checkpoint would take that junk as history and fence at F + 1, above every checkpoint, so no witness would see the hole;
  - a blob keyed to a slot `≤ F` that the floor's summary does not pin;
  - checkpoints and summaries older than the floor's.
- **Never deleted:** the newest checkpoint, `epoch/` objects, and the floor's own log slot `log/F`.
- **Rule 1 (stale serving owners).** The slot after a serving owner's last own segment is always the fence of a higher epoch. Kept fences are never deleted, so the stale owner's next put gets `AlreadyExists` and the slot rule closes it `Fenced`. This costs nothing on the commit path.
- **Rule 2 (stale recovering owners).** After the owner's fence put lands (`Created`, or the slot rule finds it) at slot P, the owner lists `ckpt/`:
  - If a checkpoint at segment `≥ P` is listed, confirmed by a listed summary (`sum/`) at segment `≥ P`, slot P may have been written and later deleted: the owner abandons the fence and restarts recovery (**T27**). A checkpoint alone is not enough, because a compactor may checkpoint the owner's own fence before the witness List runs; when that checkpoint's put was damaged it is never summarised and never loadable, and restarting on it would close a namespace that lost nothing. A checkpoint without a summary cannot have been a floor, and P now holds a kept fence, so no later floor deletes it.
  - After a restart the owner tries only checkpoints at or above the abandoned fence's slot, and accepts one of its own epoch only when it ends at that fence (by segment and hash): that is history ending at its own fence, which was not junk.
  - A restart whose next load accepts the checkpoint ending at its own abandoned fence was benign (a compactor checkpointed and summarised that fence before the witness ran; nothing was trimmed), so it is refunded and the abandoned fence is cleared once consumed (ruling R47). At most 8 restarts are refunded per open; after that benign restarts count like any other, which bounds the loop even with a very eager compactor.
  - After `max_recovery_restarts` (default 3) counted restarts it closes with **`CloseReason::HistoryTrimmed`** (engine: `OpenError::HistoryTrimmed`), meaning "no readable checkpoint covers the trimmed history".
  - **Why the witness is always visible:** a log slot is deleted only below an eligible floor, a checkpoint with its summary, strictly above the slot. The floor's checkpoint and summary are deleted only once a newer eligible one exists, and the newest eligible one never is, so an eligible checkpoint above any deleted slot is visible to any List that starts after the deletion.
  - **Residual risk:** recovery accepts a checkpoint of its own epoch that matches the abandoned fence. A lagging compactor that checkpointed the owner's junk fence would produce one, but only if every newer eligible checkpoint fails too, i.e. only under bit rot of eligible checkpoints, which the simulator does not model.
  - This costs one List per recovery.
- **Stray sweep.** Rule 2 can leave an empty junk fence in a deleted hole. Every `gc_sweep_every` passes (default 100), and on the first pass after the compactor starts, GC lists `log/` below the floor and `blob/` at or below it (digit prefixes of `1..=F`; Express has no `start-after` and no order). It deletes log slots below F that are neither pinned nor kept fences, and blobs keyed at or below F that the floor does not pin.
  - Junk is therefore swept, never a permanent leak.
  - It never becomes wrong data: an empty junk fence breaks the next real segment's hash link.
  - **What recovery does at that break** (ruling R39). Another stale owner whose replay reads the junk fence as history (in its tail probe, or absorbed by the slot rule while fencing) meets a `prev_hash` that does not chain at the next real slot. Since `log/F` is kept, that is the only way a chain through junk can end, other than a fence in another hole, which the witness restarts. On the break the owner lists `sum/`: a summary at or above the broken slot means a summary-witnessed floor stands there, so it restarts recovery (T28, counted toward `max_recovery_restarts`, so `HistoryTrimmed` once they are used up), trying only checkpoints at or above that slot. No such summary means the log itself is broken, and the owner closes `Corrupt` as before. This costs one `sum/` List, only on the break path.
- **Steady-state passes** need no `log/` LIST.
  - Delete log slots in `[F_prev, F)` minus pins and fences, by number, in windows of `probe_window` (the previous floor's own slot goes once it is below the floor; the current floor's stays).
  - Delete blobs from the summaries' `blobs_written` for that range, minus the floor's `pinned_blobs`. Blobs orphaned by losing owners are left for the sweep.
  - Delete checkpoints and summaries below the floor, checkpoint first.
  - `F_prev` is held in memory, so the first pass after a restart is a sweep.
- **Racing compactors are safe:**
  - each deletes only below a floor that a present eligible checkpoint witnesses;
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
- `ReadError::Trimmed { oldest: Seq }` is returned when:
  - `state_at(seq)` targets a seq below the oldest checkpoint while log retention has deleted history (that is, a summary-witnessed floor exists);
  - a snapshot, or a `state_at` in progress, meets a missing object or failed check, and a `sum/` List shows the floor has passed its seq. The reader's floor estimate is the checkpoint named by the `keep_checkpoints`-th newest listed summary (ruling R48): summaries are a superset of GC's eligible set (a summary is put only after its checkpoint's read-back), and the extra ones are orphans older than the newest `keep`, so the estimate is at or above the floor that trimmed anything. One List, so a GC pass between two Lists cannot leave it short. The estimate uses the reader's own `log_retention`, so every engine opening a namespace should configure the same one.
- A checkpoint whose body's `last_seq` disagrees with its key's is a bad checkpoint: `state_at` skips it, and recovery falls back past it.
- With log retention off, `state_at` below the oldest kept checkpoint replays from `log/1`, as today.
- **What each actor loses and keeps:**

| Actor | Loses | Keeps |
|---|---|---|
| `state_at` / `Snapshot` | history below the floor (with log retention on); a snapshot the floor overtakes gets `Trimmed` | never wrong data; everything at or above the floor |
| resubmit / `outcome` | ids below the op-id cutoff (PR 1; independent of the floor) | exactly-once above the cutoff |
| Owner recovery | fallback below the floor; the full replay from `log/1` once trimmed | fallback among retained checkpoints; a stale view restarts (T27, a checkpoint and a summary at or above its fence) and never serves; `HistoryTrimmed` after the cap |
| Stale serving owner | nothing new | it hits a kept fence and is `Fenced` |
| Compactor | none | a lagging compactor reloads instead of checkpointing behind the floor |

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
| `log_retention` | Compactor | policy | off | opt-in; `keep_checkpoints` 2–10 | history horizon against log storage |
| `compactor_workers` | Engine | threads | 1 | 1 to cores/2 | checkpoint lag against CPU and peak memory |
| `compactor_memory_bytes` | Engine | B | 0 | 0 to RAM/4 | memory against checkpoint CPU (resident LRU) |
| `fallback_poll_us` | Compactor | µs | 300,000,000 | 60 s–1 h | idle GETs against checkpoint staleness if notices fail |
| `gc_sweep_every` | Compactor | passes | 100 | 10–1,000 | stray lifetime against LIST cost |
| `probe_window` / `probe_bytes` | Owner, Compactor | count / B | 32 / 64 MiB | 32–256 | open latency against memory; raise with `checkpoint_max_segments` |
| `cache_bytes` | Engine | B | 256 MiB | workload | memory against read GETs |
| `idle_close_after` | Engine | s | none | ≥ 10 × the open time | memory of idle namespaces against open cost |
| `max_recovery_restarts` | Owner | count | 3 | 1–10 | how long recovery chases a moving floor before `HistoryTrimmed` |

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
  - coverage expects T27 and the GC transitions; T28 (the break witness, ruling R39) is too rare for the sweeps and is reached by a corpus genome.
- **The Stateright trim model is required:** two owners, the compactor as atomic `WriteCheckpoint`, `WriteSummary` and `PlanGc` (sweep, or steady-state by number from the previous floor) actions plus individual `Delete(key)` actions, keep 1, three slots, no faults. A single search with a crash and two checkpoints is too slow for every PR (over 55M states), so (rulings R43, R45):
  - every PR runs two searches: one crash and one checkpoint (`trim_ci`: junk replay and T28 need the crash), and no crash and two checkpoints (`trim_ci_two_checkpoints`: a rising floor);
  - the weekly workflow runs the combined bound (a crash and two checkpoints);
  - the mutation catches stop at the first counterexample, at four slots where needed, and each replays its counterexample with the mutation off to show the mutation is what breaks it.
  - Properties: committed acks in history; resurrection only by an empty fence whose owner never acks definitively (`Committed` or `Conflict`) before restarting (ruling R44); kept fences never deleted; GC deletes log slots only strictly below its floor (`log/F` kept, ruling R36).
  - Reachability: a delete happened; a junk fence lands in a hole; **a lower-epoch owner's segment put answered `AlreadyExists` at a kept fence after deletions below it**; T27 reached; with a crash, a recovering owner replays another owner's junk fence and T28 is reached; a checkpoint present without its summary.
- Mutations: `GcDeletesFences`, `GcIgnoresPins`, `SkipFenceWitness`, `GcUsesUnsummarisedFloor`.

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
