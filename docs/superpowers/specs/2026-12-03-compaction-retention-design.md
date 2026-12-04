# Compaction and retention (issue #9)

Date: 2026-12-03. Issue: #9. Builds on the log engine slice 1 spec (`2026-11-29-log-engine-slice-1-design.md`, cited as "slice 1 spec"), the hardening spec (`2026-11-30-slice-1-hardening-design.md`) and the verification spec (`2026-12-03-verification-slice-design.md`). The design was talked through with the user on 2026-12-03; their answers are folded in, and "Calls made without asking" lists only what was decided after that.

## Why

Everything in a namespace grows without bound: the log, checkpoints, blobs, and the exactly-once `op_id` set. The owner also encodes checkpoints on the commit path, which causes a latency spike every 1,000 segments (slice 1 spec §5.5).

This is three projects, built in order as **three separate PRs**. Each one ships green on its own:

| PR | Work | Risk |
|---|---|---|
| **A** | A separate checkpointer (the *compactor*); the owner stops checkpointing | low: nothing is deleted |
| **B** | A bounded `op_id` set: ids carry their creation time, and the owner expires old ones against a cutoff recorded in the log | medium: changes exactly-once |
| **C** | `delete` in the storage contract, a retention floor, and garbage collection of segments, blobs and checkpoints | high: objects disappear |

The issue's local-cache retention item waits for the disk cache (#8) and for field nodes. Both are deferred (see Non-goals).

## What the recon found

Four findings shaped this design. Each is resolved below.

1. **Checkpoints do not hold values.** An index entry points to an inline byte range in a log segment (`Location::Inline { segment, range, crc32c }`) or to a blob. A live value written long ago therefore needs its old segment, so "segments below the oldest retained checkpoint are deletable" is false as stated. Resolution: segments that hold live values are **pinned** (§C.3). Relocating those values is a follow-up.
2. **Deleting a key re-opens it to create-only puts.** On S3, `If-None-Match: *` succeeds on a deleted key. Two kinds of owner could then write a slot that history already filled:
   - a stale *serving* owner whose next slot was deleted, which would ack `Committed` for an op that is not in history;
   - a stale *recovering* owner whose probe ended in a hole, which would fence there and serve.
   
   §C.2 closes both without any timing assumption.
3. **Content-addressed blobs race with GC.** The owner treats a blob put answered `AlreadyExists` as success (`commit.rs`). If GC deletes that old blob before the referencing segment lands, a committed value dangles. Resolution: blobs are keyed by the slot they were written for (§C.4).
4. **`state_at` reads `log/<n>` for every checkpoint number** (`Fetcher::checkpoint_at`) to learn its `last_seq`. Those segments will be deleted. Resolution: the checkpoint key carries its `last_seq` (§C.5).

## Goals

### PR A: the compactor

- A new sans-IO state machine in core, `Compactor`. It owns its own copy of the index, follows the log by reading forward, and writes checkpoints using `PutIfAbsent`. It implements the existing `StateMachine` trait (`Input`/`Output`), so the engine driver and the simulator drive it unchanged.
- **The owner no longer checkpoints.** `owner/checkpoint.rs`, `Purpose::PutCkpt`/`VerifyCkpt` and the counters seeded in recovery are deleted, and `checkpoint_every_*` move from `OwnerConfig` to `CompactorConfig`. The owner never clones or encodes the index.
- **The compactor's behaviour:**
  - **Load.** List `ckpt/`, then load the newest checkpoint that is not bad, falling back exactly as owner recovery does (the hardening spec's bad-checkpoint definition). With none left, start from an empty index.
  - **Follow.** Read slots `last + 1 …` with a window of parallel Gets (`probe_window`, `probe_bytes`). The windowed reader is moved out of `owner/recovery.rs` into a shared core module, so the owner and the compactor use the same code. A `None` at the next slot means "caught up": the compactor wakes again after `poll_us` (default 1 s) and reads that slot again. Polling affects liveness only.
  - **Checkpoint.** A checkpoint is due once `checkpoint_every_segments` (1,000) segments or `checkpoint_every_bytes` (256 MiB) have been applied since the last one. Before putting `ckpt/<s>` the compactor lists `ckpt/`. If a checkpoint at or above `s` is listed, it does not write and reloads instead: another compactor is ahead, or (in PR C) history below it may have been trimmed.
  - **Put results.** `Created` means done. `AlreadyExists` or `Ambiguous` lead to a Get of the key: identical bytes mean done. Different bytes that decode for the same namespace and segment also mean done, because a correct checkpoint is a pure function of the log, so any decodable one is fine. Anything else is given up until the next trigger.
  - **Errors.** A storage error is retried with backoff. A chain or decode failure while following emits `Notice::CompactorReloaded { reason }` and goes back to Load after backoff. A `Permanent` error closes the compactor; the compactor never touches the owner.
- **Engine.** By default each `Engine::open` also starts a compactor for the namespace (`Engine::with_compaction(Option<CompactorConfig>)`, default `Some(CompactorConfig::default())`).
  - All of one `Engine`'s compactors run on **one dedicated OS thread** with a current-thread tokio runtime. A compactor's CPU work (replay, encode) therefore never runs on a worker that drives an owner.
  - The compactor keeps its own index copy: memory per namespace roughly doubles. That cost was accepted.
- **Recovery's tail bound** now depends on the compactor running. Without one (`with_compaction(None)`) the tail grows without bound. That is documented.

### PR B: a bounded `op_id` set

- **`OpId` embeds time.** It stays 16 bytes. Bytes 0..6 hold the creation time in Unix milliseconds (big-endian, 48 bits), and bytes 6..16 are random (80 bits).
  - `OpId::new(unix_ms, random: [u8; 10])` builds one, and `OpId::unix_ms(&self) -> u64` reads the time back.
  - The engine's `OpBuilder::new` and `with_new_id` use the engine clock. Callers who supply their own id via `.op_id(..)` build it with `cambiumdb_engine::new_op_id()` (now plus random) or with core's `OpId::new(unix_ms, random)`.
  - Because the time is part of the identity, a resubmit cannot change it.
- **Big-endian bytes make `BTreeMap<OpId, _>` time-ordered,** so pruning is one `split_off`.
- **Wall time enters as an input.** `Input::WallClock { unix_ms: u64 }` is new. The engine driver sends it before every `Submit` and every `Tick`, and the simulator does the same from its own clock, with optional per-owner skew. The owner keeps `wall_ms = max(seen)`. Core still reads no clock.
- **The cutoff is recorded in the log.** `SegmentHeader` gains `expiry_cutoff_ms: u64`. When freezing a segment (fence or batch), the owner sets:

  ```
  cutoff = max(previous cutoff, wall_ms.saturating_sub(op_retention_ms))
  ```

  If the owner has never received `WallClock`, the cutoff stays at the previous value. `Index` and `Checkpoint` gain `expiry_cutoff_ms`. `apply_segment` raises the index's cutoff to the header's (it never lowers it) and then prunes every outcome whose id time is `< cutoff`. Replay therefore stays a pure function of the log.
- **Admission order** in `admit`:
  1. If the op_id is in `outcomes`, return the stored outcome (as today).
  2. If it is pending, attach to it (as today).
  3. If `op_id.unix_ms() < frozen_cutoff`, ack `Outcome::Expired`. `frozen_cutoff` is the cutoff of the newest frozen segment: the in-flight one if any, otherwise the index's.
  4. If `op_id.unix_ms() > wall_ms + max_future_ms`, ack `NotCommitted`. Such an id can never be admitted.
  5. Validate and evaluate as today.
  
  `Expired` is not logged and not stored, so a resubmit gets `Expired` again.
- **Log check.** `apply_segment` rejects an entry whose id time is below the cutoff in force *before* that segment ("expired op_id in log", `CorruptError`).
- **New outcome.** `Outcome::Expired` means "this id is older than the namespace remembers; it may or may not have committed; inspect state instead of resubmitting". The engine's retry rule (slice 1 spec §5.3) gains that sentence.
- **Defaults.** `OwnerConfig::op_retention_ms` is 7 days and `max_future_ms` is 5 minutes. `op_retention_ms = u64::MAX` disables expiry.

**Soundness (never applied twice).** Let op X have id time `t`. Suppose X committed, or was rejected with a conflict, in segment `s`, and is resubmitted later with the same id.
- The cutoffs `c` in headers never decrease along the log, because each is a `max` with the previous one.
- When the resubmit arrives, either X's outcome is still in the owner's index, which returns it, or it was pruned.
- If it was pruned, some segment's cutoff `c'` satisfied `t < c'`. The current frozen cutoff is at least `c'`, so `t < frozen_cutoff` and admission returns `Expired` before evaluating anything.
- The same holds for any owner, because every owner's index is the replay of the same log.

**Clock skew** changes only which of the two answers a client gets, never the count of applications:
- A slow client clock gives a small `t`, so the id expires early: a spurious `Expired`.
- A fast client clock keeps the id in the set longer. That is bounded by `max_future_ms`, so a wild clock cannot pin an id indefinitely and keep the set from shrinking.
- A fast owner clock raises the cutoff early, which also means spurious `Expired`. A slow owner clock raises it late, so outcomes are kept longer. Neither double-applies.

**Pending ops are safe.** An op admitted with `t ≥ frozen_cutoff` may sit in a batch whose freeze raises the cutoff above `t`. It is still logged (the log check compares against the cutoff *before* its segment) and acked `Committed`; its outcome is pruned on apply, and a later resubmit gets `Expired`. It is never re-executed.

### PR C: delete, retention and GC

#### C.1 Storage contract

- `StorageRequest::Delete { key }` and `StorageResponse::Delete(Result<(), StorageError>)`.
- Deleting a missing key returns `Ok(())`. `Ambiguous` means it may or may not have taken effect, and is safe to retry.
- Backends:
  - Memory: `remove`.
  - LocalFs: `remove_file`, treating `NotFound` as `Ok`, then fsync the directory.
  - S3: `object_store::delete` with retries off, and a timeout mapped to `Ambiguous`.
- Conformance properties:
  - **1 (reworded):** among racing `PutIfAbsent`s on a key with no `Delete` between them, exactly one gets `Created`.
  - **7 (reworded):** monotonic visibility holds for a key until a `Delete` of it starts.
  - **8 (new):** `Delete` of a missing key returns `Ok`.
  - **9 (new):** after a `Delete` returns `Ok`, a `Get` or `List` that starts later does not see the key until a later put returns `Created`.
  - **10 (new):** a `Delete` changes no other key.
  - The checker, every backend's suite (SeaweedFS in CI) and the simulator's model all cover them.

#### C.2 Who deletes, and why stale writers cannot resurrect history

- **Only the compactor deletes.** The owner never issues `Delete`.
- **The floor `F`** is the segment number of the oldest retained checkpoint. Retention is count-based: `RetentionPolicy { keep_checkpoints: u32 }` (at least 1) keeps the `keep_checkpoints` newest checkpoints that decode.
- **What may be deleted:**
  - A log segment `s ≤ F` that is neither *pinned* (§C.3) nor a *kept fence*. Kept fences are the first segment of every epoch, recorded in the index as `epoch_starts`.
  - A blob keyed for a slot `≤ F` that the floor checkpoint does not reference.
  - A checkpoint older than the floor checkpoint, deleted last.
  - The newest checkpoint is never deleted.
- **Rule 1 (stale serving owners):** the slot after a serving owner's last own segment is always the fence of a higher epoch. The new owner fences at the end of the log it read, and any lower-epoch segments it meets are absorbed below its fence. Kept fences are never deleted, so a stale serving owner's next put always gets `AlreadyExists`, and the slot rule closes it `Fenced`. This uses no time and no extra request on the commit path.
- **Rule 2 (stale recovering owners).** A recovering owner whose probe went stale may meet a hole, which is a deleted slot. After its fence put returns `Created` at slot `P`, and before serving, the owner lists `ckpt/`:
  - If any listed checkpoint is at segment `≥ P`, then slot `P` was written and later deleted. The owner abandons its fence and restarts recovery from `LoadCheckpoint` (new transition **T27**).
  - After `max_recovery_restarts` (default 3) consecutive restarts it closes `Corrupt("history trimmed below every readable checkpoint")`.
  - Otherwise it serves.
  - **Why the witness is always visible:** GC deletes `log/s` only while a checkpoint at or above `s` exists, and deletes a checkpoint only while a newer one exists. By induction, after `log/P` is deleted, some checkpoint `≥ P` is listed forever. The owner's List starts after its put returned, so property 7 makes that checkpoint visible.
  - This costs one List per recovery and nothing on the commit path.
- **Stray sweep.** The junk fence that rule 2 abandons is an empty segment sitting in a deleted hole. Each GC pass lists `log/` and deletes every key `≤ F` that is neither pinned nor a kept fence, including strays, so junk is never a permanent leak.
  - The listing is bounded: below the floor only pinned segments, fences and strays remain, and above it only the retained window.
  - The first pass in a namespace lists its whole history once.
- **Junk never becomes wrong data.** An empty junk fence chains to its real predecessor but breaks the hash link of the real segment after it. Anything that reads across it fails a check and never returns a wrong state.
- **Compactors racing each other** (two engines opened one namespace) are safe:
  - Each deletes only below a floor that a present checkpoint witnesses, and the newest checkpoint ever written is never deleted by anyone.
  - Pins are monotone (§C.3), so a lower floor's pins include a higher floor's.
- **Epoch objects (`epoch/<e>`) are never deleted.** The claim takes the listed maximum plus 1, so a deleted maximum could be claimed again. They are tiny, one per owner start.

#### C.3 Pins

The floor checkpoint pins every segment its `Location::Inline` entries reference, and every slot-keyed blob its `Location::Blob` entries reference. GC decodes the floor checkpoint for this; it already decodes candidates to pick the floor.

**Monotonicity.** Take a value that is live at any state at or above the floor and was written at segment `s ≤ F`. It was also live at `F`, so the floor checkpoint pins `s`. Every retained checkpoint, the owner's current index and every `state_at(seq ≥ floor)` therefore stay fully readable.

Pinning keeps dead bytes alive inside pinned segments. The compactor reports `pinned_segments` and `pinned_bytes` per pass (`Notice::GcPass`). Relocating live values is a follow-up.

#### C.4 Slot-keyed blobs

Blob keys become `ns/<n>/blob/<20-digit slot>/<sha256 hex>`, and `Location::Blob` gains `segment: SegNo`.
- A live owner writes blobs only for slot `last + 1`, which is greater than the committed tail, which is at least `F`. So GC (`slot ≤ F`) never deletes a blob that a live owner is about to reference.
- A blob orphaned by an owner that lost its slot is collected once `F` passes that slot.
- Deduplication across batches is lost. Within a batch it stays.

#### C.5 Checkpoint keys and readers

- Checkpoint keys become `ns/<n>/ckpt/<20-digit segment>-<20-digit last_seq>`. `keys::parse_ckpt(&Key) -> Option<(SegNo, Seq)>` parses them. Recovery, the compactor and `state_at` read both numbers from the listing, and `state_at` no longer reads any segment header.
- **`state_at(seq)`:**
  - It picks the newest listed checkpoint with `last_seq ≤ seq`.
  - If `seq` is below the oldest listed checkpoint's `last_seq`, it returns `ReadError::Trimmed { oldest: Seq }`.
  - If a missing object or a failed check occurs while building, it re-lists `ckpt/`. If the oldest checkpoint now lies above the target, it returns `Trimmed`; otherwise it returns the error as before.
- **`Snapshot::read`:** a missing object or failed check re-lists `ckpt/`, and returns `Trimmed` if the floor has passed the snapshot's seq.
- **`NamespaceHandle::read`** (the owner's live index) never hits a deleted object, by §C.3.
- **What each actor loses and keeps:**

| Actor | Loses | Keeps |
|---|---|---|
| `state_at` / `Snapshot` | anything below the floor; a snapshot that the floor overtakes fails with `Trimmed` | never wrong data; everything at or above the floor |
| `outcome` lookup / resubmit | ids older than the op-id cutoff (PR B; independent of the floor) | exactly-once for every id at or above the cutoff |
| Owner recovery | falling back to a checkpoint below the floor, and the full replay from `log/1` once trimmed | fallback among the retained checkpoints; a stale view restarts (T27), it never serves |
| Stale serving owner | nothing new | it hits a kept fence and is `Fenced` |
| Compactor | none | a lagging compactor reloads instead of checkpointing behind the floor |

**Engine config:** `CompactorConfig::retention: Option<RetentionPolicy>`, default **`None`**: nothing is deleted unless the caller opts in.

## Non-goals

- Local cache and field-node retention (waits for #8 and field nodes), causal-stability trimming, and a cold archive tier.
- Relocating live inline values out of pinned segments.
- Pruning tombstones from the index. It would make `VersionIs(0)` pass on a path that was created and deleted (ABA). Index size stays bounded by the number of distinct paths ever written.
- Time-based retention of storage. Retention is count-based (keep N checkpoints).
- The checkpoint layout and decode speed (0.55 s at 1M paths, measurements 2026-12-02). That is a separate optimisation.
- A compactor in a separate process, and deciding who runs the compactor when ownership moves. Both belong to failover (#15).
- Bounding the kept fences (one small object per owner start). Once leases exist (#15), a fence older than every possible lease holder could be released.
- Deleting `epoch/` objects.

## Anti-goals

- Safety that depends on wall-clock time, lease timing or a minimum age before deleting. Time enters PR B only as an *input* whose recorded effect (the cutoff) is in the log, and skew can only cause spurious `Expired` or longer retention.
- An ack for an op that is not in history, any op applied twice, or a read that returns bytes other than the ones written.
- The owner doing checkpoint work or deletes.

## Alternatives considered for safe deletion

| Alternative | Why rejected |
|---|---|
| Minimum age before a delete (SlateDB, Delta) | Time-based, which breaks the anti-goal. A paused zombie is exactly the failure it misses. |
| Overwrite trimmed segments with stubs using `If-Match` | One stub per segment forever. It needs conditional overwrite in the contract, which is unverified on S3 Express and SeaweedFS. |
| An epoch Get before every ack | Serial with the put, so it roughly doubles commit latency, and recovery still needs its own check. |
| Generations or prefix rotation | Every owner must switch prefix, which is effectively a takeover protocol (#15's job). |
| Never deleting log segments | The log is most of the growth. |
| Relocating live inline values instead of pinning | The live owner's index would have to learn the relocations through the log. Deferred. |

## Constraints

- Core stays sans-IO, deterministic and builds for `wasm32-unknown-unknown`; so does the sim library. Core gets no clock, and wall time is an input.
- The verification harness (#7) covers every PR:
  - new transitions in the coverage tables;
  - sim faults and invariants;
  - Stateright properties;
  - mutants over the new core code (PR jobs run `--in-diff`);
  - property tests for every new encoding and pure function.
- No production users: formats, keys and APIs change freely, with no migration.
- The repo is public: no account IDs, ARNs, bucket names, credentials or absolute local paths.
- CPU budget: 4 cores (`--jobs 4`, mutants `-j` sized to fit).
- Encoding versions go to 3 in PR B (header field) and stay at 3 in PR C (key and location changes are in the same version line; nothing reads old data).

## Verification per PR

**A:**
- Compactor transitions `C1`–`C9` in `coverage` (table in the plan).
- The simulator runs one compactor beside the owners, and it crashes and restarts like an owner. Invariants 5 and 10, and the skip-notice check, cover compactor checkpoints.
- The `CheckpointOmitsOutcomes` mutation moves to the compactor, and a new `CompactorSkipsListBeforeCheckpoint` mutation is added.
- The model checker drops owner checkpointing. It gains an atomic `WriteCheckpoint` action that builds a checkpoint with the real `replay` and encoder, so the "a checkpoint written" reachability check still holds and owners still load checkpoints.
- Property tests check that the compactor's checkpoint equals `replay` over the same segments.

**B:**
- Property tests: the `OpId` time round-trips; `BTreeMap<OpId>` order is time order; `replay` with cutoffs agrees with a naive model; the encoder round-trips headers.
- Owner tests cover each admission branch and the log check.
- Sim:
  - per-owner clock skew and an op-retention window small enough to expire ops within a run;
  - invariant 7 (never committed twice) still checked against the oracle;
  - a new invariant 11: an `Expired` ack only for an id whose time is below the frozen cutoff at the moment of the ack.
- Mutations: `ExpiryCutoffNotMonotone` and `ExpiryIgnoredOnAdmit`.

**C:**
- Storage: conformance properties 8–10 against every backend and the simulator's model.
- Sim:
  - a `--faults trim` profile: standard faults, a compactor with retention `keep_checkpoints = 1`, a small checkpoint interval, a second racing compactor, and `Delete` faults (`Transient`, `Ambiguous` landed or not);
  - the existing pause and zombie rates supply stale owners;
  - invariants that read the log now read the storage model's *history* (every first-landed object per key), not current storage;
  - new invariants:
    - **12:** a `Created` put at a log key that held an object before is an empty fence, and its owner acks nothing before restarting recovery.
    - **13:** kept fences and the newest checkpoint are never deleted.
    - **14:** every entry of every live owner's index, and of every retained good checkpoint, resolves to a present object whose CRC or SHA-256 matches (no dangling pins).
    - **15:** every deleted log slot is at or below some listed checkpoint (the witness).
  - Coverage expects T27 and the GC transitions under `--faults trim`.
- Stateright, a required new model: two owners, one crash, a compactor modelled as atomic `WriteCheckpoint` and `PlanGc` actions plus individual `Delete(key)` actions interleaved freely, and keep 1 checkpoint. Properties:
  - every `Committed` ack is in the history at its seq;
  - a `Created` put at a previously occupied log key is an empty fence whose owner never acks `Committed` before restarting;
  - kept fences are never deleted.
  
  Reachability checks: a delete happened; *a lower-epoch owner's segment put was answered `AlreadyExists` at a kept fence after a delete below it*; T27 reached. Its own test and bounds target under 5 minutes on 4 cores.
- Mutations: `GcDeletesFences`, `GcIgnoresPins`, `SkipFenceWitness`. The sim (`--faults trim`) and the model must each catch the relevant one.

## Done when

- **A:** the owner has no checkpoint code; the engine's compactor writes checkpoints on its own thread; sweeps (standard, zombie, checkpoint-damage) and the model check are green; and a local `cambiumdb-demo bench` with `checkpoint_every_segments = 50` shows no p99 step at checkpoint boundaries, with a before/after table in the PR.
- **B:** `Outcome::Expired` exists end to end; the soundness argument above is in the core docs; sims with skew are green; and engine tests cover `Expired` and the far-future rejection.
- **C:** conformance 8–10 pass on memory, local fs and SeaweedFS; `--faults trim` sweeps (10,000 seeds) are green and gated in CI; the trim model check passes with state counts in the crate README; ARCHITECTURE.md's storage contract, layout, limitations 2 and 3, and the README roadmap are updated.

## Calls made without asking

1. **The compactor is a `StateMachine` and polls for new segments** (`poll_us` = 1 s) instead of taking commit hints from the owner. Alternative: an engine channel from the owner. That saves idle Gets but couples the two and would not work for a separate worker later.
2. **One dedicated compactor thread per `Engine`** (current-thread runtime) for every namespace. Alternatives: a thread per namespace (too many threads), or `spawn_blocking` per handle call (more churn).
3. **Retention is off by default** (`retention: None`). Deleting history shortens the rollback and quarantine horizon, so it should be an explicit choice.
4. **The windowed tail reader is extracted** from `owner/recovery.rs` into `crates/core/src/tail.rs` and shared by the owner and the compactor, rather than written twice.
5. **Wall time arrives as `Input::WallClock`,** sent by the driver before each `Submit` and `Tick`. Alternative: widen `now` to carry wall time in every `handle` call, which would touch every caller in the sim and the model checker.
6. **A far-future id is acked `NotCommitted`,** and the engine also returns `SubmitError::Invalid` before submitting. Alternative: a separate outcome. `NotCommitted` is truthful (it was not committed), and the engine never creates such ids.
7. **Defaults:** `op_retention_ms` 7 days, `max_future_ms` 5 minutes, `max_recovery_restarts` 3, `keep_checkpoints` at least 1 (no default policy, since retention is off), `poll_us` 1 s.
8. **The checkpoint key carries `last_seq`** (`<seg>-<seq>`), rather than a sidecar object or reading the checkpoint body.
9. **GC lists `log/` and `blob/` every pass,** with no survivor record. Below the floor only pins, fences and strays remain, so the listing is bounded, and strays are swept for free. Alternative: a `gc/<F>` record of survivors, which avoids the first full listing but adds an object type and still needs a stray sweep.
10. **GC decodes the retained checkpoints every pass** to choose the newest `keep_checkpoints` good ones. At 1M paths that is about 0.55 s per checkpoint per pass, once per checkpoint interval.
11. **Restarting recovery (T27) is bounded** by `max_recovery_restarts`, after which the owner closes `Corrupt`. Alternative: restart forever, which is a liveness hole when every retained checkpoint is bad.
12. **The model checker abstracts the compactor** as atomic `WriteCheckpoint`/`PlanGc` actions that call the real pure functions, with deletes as separate interleaved actions. Running the real `Compactor` state machine in the model would multiply the state space; its IO is covered by unit tests and the sim.
