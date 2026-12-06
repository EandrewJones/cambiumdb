# CambiumDB architecture

How the log engine in `crates/` works. It is the foundation the project builds on (see the [README](README.md) for the direction and roadmap). The full design, with every rule and default, is the [log engine spec](docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md); checkpoints, compaction and log retention are in the [compaction and retention spec](docs/superpowers/specs/2026-12-03-compaction-retention-design.md) and its [cost model](docs/design/2026-12-03-cost-model.md). The older cache-over-S3 service in `src/` is described separately in [docs/cache-service-architecture.md](docs/cache-service-architecture.md).

## Overview

```
  your code ──► Engine / NamespaceHandle          cambiumdb-engine
                   │  one Tokio task per open namespace
                   ▼
                 Owner  (sans-IO state machine)   cambiumdb-core
                   │  emits StorageRequests, consumes StorageResponses,
                   │  and a Committed notice per landed segment ──► Compactor (checkpoints, GC)
                   ▼
                Storage trait                     cambiumdb-storage
         Memory │ LocalFs │ S3 (object_store)
                   ▼
   bucket:  ns/<name>/epoch/…  log/…  blob/…  ckpt/…  sum/…  trim/…

  cambiumdb-sim runs the same Owner against a fault-injecting storage model
```

| Crate | Responsibility |
|---|---|
| `cambiumdb-core` | Data model, segment and checkpoint encoding, the pure `Index` and `replay`, the `Owner` and `Compactor` state machines, and the storage conformance properties. No I/O and no clock: it builds for `wasm32`. |
| `cambiumdb-storage` | The async `Storage` trait and its backends (memory, local filesystem, S3), plus the conformance suite every backend must pass. |
| `cambiumdb-engine` | The Tokio driver, the compaction pool, the shared content cache and the Rust API (`Engine`, `NamespaceHandle`, `OpBuilder`, `Txn`). |
| `cambiumdb-sim` | A seeded, deterministic simulator: fault injection, random workloads, per-step invariants and an independent oracle. |
| `cambiumdb-wasm` | Browser bindings (`wasm-bindgen`) over the simulator's stepping API: a `SimSession` that takes a scenario and returns JSON steps and snapshots. Released as an npm tarball by a `wasm-v*` tag. |
| `cambiumdb-check` | Exhaustive bounded model checking (Stateright) of the real `Owner` against create-only storage, with ambiguous and transient faults and crashes. Not part of the wasm build. |

## Data model

- **Namespace:** the unit of ownership, ordering and atomicity. All of its objects live under `ns/<name>/`.
- **Seq:** a `u64` assigned to each committed operation, contiguous per namespace. A path's version is the `Seq` of the operation that last wrote it, so versions never rewind, even across deletes.
- **Op:** an `op_id` (128 bits, whose high 48 bits are the client's wall-clock milliseconds, so an id says how old it is), an `origin` (the writer, for provenance), **requirements** on paths (`Absent`, `Exists`, `VersionIs(v)`), **updates** (`Put` or `Delete`), and **reads**: the versions the writer observed. `Txn` records reads automatically. They are stored in the log for lineage and are not validated.
- **Outcome:** `Committed { seq }`; `Conflict { record }`, naming the failed requirements and the actual versions; `NotCommitted`, which is safe to resubmit; or `Unknown`, meaning look it up with `outcome(op_id)`.
- **Exactly-once, bounded:** every `op_id` that committed or conflicted is remembered for `op_retention_ms` (1 h by default) and at most `max_outcomes` of them (1,000,000). Resubmitting an id within that bound returns the stored outcome and never applies twice. Each segment records the cutoff time below which outcomes were forgotten, so replay forgets the same ids the owner did. An op older than the cutoff, and a lookup of such an id, answers `Expired`: it may have committed, so inspect state rather than resubmit. After a conflict, retry with a new id.

## Storage contract

Backends speak four requests: `PutIfAbsent`, `Get` (optionally a byte range), `List` (complete, unordered) and `Delete`. Every object is written once; there is no overwrite. `Delete` removes a key and succeeds on a missing one. Only the compactor issues it: with log retention off, to thin old checkpoints and their summaries; with it on, in GC passes that delete log segments, blobs, checkpoints, summaries and old trim markers below the retention floor, each pass only after its trim marker is confirmed. Errors are `Transient` (did not take effect), `Ambiguous` (a put that may or may not have landed) or `Permanent`.

Backends are deliberately dumb. They make one attempt per request and never resolve ambiguity themselves, so every retry and ambiguity decision lives in the core, where the simulator can exercise it. Ten conformance properties are written once in core as checks over a request and response trace. They are run against every backend, including S3 on SeaweedFS in CI, and against the simulator's storage model. Examples: exactly one of N racing `PutIfAbsent`s wins, and an ambiguous put either landed completely or not at all. Properties 8 to 10 cover `Delete`: deleting a missing key returns `Ok`; after a delete returns, reads do not see the key until a later create; and a delete changes no other key. An ambiguous delete may or may not have taken effect, and the checker accepts either reading.

## Layout in the bucket

| Key | Written | Contents |
|---|---|---|
| `ns/<n>/epoch/<epoch>` | once per owner start | the owner instance that claimed this epoch and whether the namespace runs log retention (26 B, with a CRC32C) |
| `ns/<n>/log/<slot>` | once per commit | header and the batch's committed and rejected ops |
| `ns/<n>/blob/<slot>/<sha256>` | before the segment at `<slot>` that references it | content too large to inline (over 16 KiB by default) |
| `ns/<n>/ckpt/<segment>-<last seq>` | periodically, by the compactor | the full index and op-id set as of that segment |
| `ns/<n>/sum/<segment>-<last seq>` | after its checkpoint is verified, by the compactor | a small summary of the checkpoint: its SHA-256, the segments and blobs it pins, the blobs written since the previous one and the first segment of each epoch |
| `ns/<n>/trim/<segment>-<last seq>` | by each GC pass, before its first delete (log retention only) | nothing: the key is the record. It names the pass's floor checkpoint and proves that history below it was deleted on purpose |

Every number in a key is 20 zero-padded digits, so keys sort by number and a range below a slot can be listed by digit prefixes. A blob is keyed to the slot of the segment that first references it (format v3), so GC can delete blobs by slot without reading them; the price is that identical content written in two batches is stored twice (storage only, never requests: cost model §9). Checkpoint keys carry the segment and last `Seq`, so readers pick a checkpoint from the listing without reading any segment.

Each segment header carries the writer's epoch, a writer token, its `Seq` range, the SHA-256 of the previous segment (a hash chain) and a CRC32C of the body. Inline content also carries its own CRC32C, checked on every read. The log is dense, segment 1, 2, 3 and so on, so the tail can be found without ordered listing.

## The owner

The `Owner` is a pure state machine. The driver feeds it `Submit`, `Tick` and storage responses, each with the current time, and it returns storage requests, acknowledgements, wake-up times and, finally, `Closed`.

**Recovery:**
1. Claim the next epoch with `PutIfAbsent`. On a namespace that has epochs, first Get the newest `epoch/` record: whether the namespace runs log retention is fixed at its first open and copied into every record, and an owner whose engine's setting differs closes `InvalidConfig` having written nothing. A newest record that is missing or fails its CRC closes it `Corrupt`.
2. Load the newest intact checkpoint, falling back to older ones or a full replay from `log/1` and logging each skip, then read the log tail with a window of parallel Gets, replaying in order and verifying every CRC and the hash chain.
3. If the log holds a higher epoch, close as fenced.
4. Write an empty **fence segment** at the next slot. A previous owner can no longer commit after it.
5. **The fence witness.** List `trim/`. If the largest trim marker's floor segment is above the fence's slot, the slot was written once and deleted by GC: the fence landed in a hole, so abandon it and restart recovery, trying only checkpoints at or above that floor (T27). Otherwise the slot was never deleted and the owner serves. The witness costs one List per open.

**The failure witness.** A replay failure that would close `Corrupt` (a segment that does not chain onto the one before it, or one that does not decode or fails its CRC) lists `trim/` first. If the slot it suspects is below the largest marker's floor, a stale owner's empty fence in a deleted slot caused it, not damage: recovery restarts at or above that floor (T28). Otherwise the store is damaged and the owner closes `Corrupt`. Recovery re-lists `ckpt/` after a missing checkpoint and retries only while a re-list names a checkpoint none of its earlier listings did, so a flapping listing cannot loop it (re-lists after the first wait a backoff). If no checkpoint at or above the floor loads and a re-list shows a larger marker, the floor moved past them and recovery restarts again (T29). Every restart is proven by a marker above its suspect and emits `Notice::RecoveryRestarted`; after `max_recovery_restarts` (3) the open fails `HistoryTrimmed`.

**Group commit:**
- Ops are validated as they arrive, against committed state plus everything already batched. Conflicts are decided immediately but acknowledged only once the segment recording them is durable.
- A batch closes after a 10 ms window or at a size cap. Its blobs are written first, then one segment put at slot `last + 1`. Only one segment put is ever in flight.

**The slot rule.** Any result other than `Created` at slot `s` (`AlreadyExists`, `Ambiguous` or `Transient`) triggers a `Get` of `s`. The bytes found there decide what happens:

| Found at `s` | Meaning | Action |
|---|---|---|
| our writer token | our batch committed | acknowledge it |
| nothing | nothing landed | re-put the identical bytes, with backoff |
| a higher epoch | a newer owner took over | close as fenced |
| a lower epoch, while writing our fence segment | the old owner committed first | replay it as history and fence at `s + 1` |
| anything else | impossible under honest storage | close as corrupt |

The owner does not write checkpoints and deletes nothing. Its log puts never overwrite, so a deleted slot can only be refilled by an empty fence that recovery then abandons. After each segment lands (the fence, a batch, or a predecessor's segment it absorbs) it emits `Output::Committed { segment, bytes }`, which the engine forwards to that namespace's compactor.

## The compactor

The `Compactor` is a second sans-IO state machine in core, one per open namespace, with its own inputs and outputs. It follows the log through the owner's `Committed` notices and writes the namespace's checkpoints, which bound the recovery tail. Nothing it does affects the owner: if it stalls or closes, commits continue and only recovery gets slower.

- **Trigger.** A checkpoint is due when the uncheckpointed tail's bytes reach `ratio` (0.5 by default) times the last checkpoint's size and the tail has at least `min_segments` (100) segments, or when it reaches `max_segments` (10,000) whatever the ratio says. The ratio keeps checkpoint write amplification at most 1/ratio, where a fixed interval makes total checkpoint bytes grow quadratically. Notices only count segments and bytes, so an idle compactor makes no requests. If no notice arrives for `fallback_poll_us` (5 min), it GETs the next slot to catch up after a lost notice; this affects liveness only.
- **Transient builds.** By default (`compactor_memory_bytes` 0) the compactor keeps no index. When a checkpoint is due it asks the pool for a grant, loads the newest eligible checkpoint, reads the tail, builds the index, encodes the checkpoint and releases the memory. With a memory budget it can keep the index resident between builds and apply notices to it directly, the bytes coming with each notice.
- **Writing.** Encode, decode the bytes again to check them, list `ckpt/` (if a checkpoint at or above ours is listed, skip and reload instead), `PutIfAbsent`, read the object back and compare, and only then put the **summary** at `sum/<segment>-<last seq>`. A checkpoint is eligible to be kept by thinning or GC only once its summary exists and matches its SHA-256, so a crash between the two puts leaves a checkpoint that is never counted. Storage errors retry with backoff. With log retention off, thinning then deletes checkpoints (and their summaries) beyond the newest `keep_checkpoints` (2) eligible ones; with it on, the GC pass that follows does (below). The newest checkpoint is never deleted.
- **Notices.** A segment that fails its CRC, does not decode, breaks the hash chain or is missing makes the compactor drop its index and emit `Notice::CompactorReloaded`; the next build reloads from storage. A `Permanent` storage error, or a checkpoint that does not decode back to the index it was built from, closes the compactor, and the engine logs it. That namespace then writes no checkpoints until it is reopened.
- **Seeded start.** The engine starts a compactor once its owner serves, seeded with what recovery already learned (the newest checkpoint, the tail length and its bytes, and the namespace's log retention setting), so an open does not recover a second time. A compactor whose config disagrees with the seed's setting closes `InvalidConfig` before any request.
- **The pool** (`cambiumdb-engine`). `compactor_workers` OS threads (1 by default; 0 runs the compactors on the caller's runtime and is for tests and embedding only), each running a current-thread runtime; each compactor lives on one worker, chosen round-robin. At most one grant per worker is outstanding, which caps CPU and transient memory at workers times (twice the largest index plus one checkpoint). Requests for grants queue first in, first out, and a compactor that asks again queues behind the others, so one large namespace cannot starve the rest. After each release the pool evicts the least recently granted resident indexes until the total is within `compactor_memory_bytes`; with the default 0 every release evicts. The workers use their own storage client (an S3 connection pool of their own), so a long checkpoint transfer does not queue behind commit traffic. `idle_close_after` closes a namespace's owner and compactor after no calls for that long; the next call reopens it.
- **Summaries** let GC decide what may be deleted. Each lists the segments and blobs its checkpoint still points at and the first segment of each epoch, so deletion needs no scan of the log.

The simulator and the model checker run the same `Compactor`, so its writes and deletes are exercised under the same faults as the owner's. The simulator's request budget (`crates/sim/budgets/requests.txt`) pins the requests per 1,000 ops each preset makes.

## Compaction and retention

Checkpoint thinning is on by default and deletes no history: the log stays, and `state_at` below the oldest kept checkpoint replays from `log/1`. **Log retention** is opt-in (`CompactorConfig::log_retention: Some(LogRetention { keep_checkpoints })`, default `None`) and deletes history.

- **One setting per namespace.** Whether a namespace runs log retention is fixed when its first open creates it, and recorded in every `epoch/` object. An engine whose compactor has the other setting fails `open` with `OpenError::InvalidConfig`; an engine with no compactor deletes nothing, so it opens either kind and carries the setting forward (a namespace it creates runs retention off); racing first opens with different settings leave one winner. `keep_checkpoints` may differ between engines, and the smallest decides how much history is kept. So thinning (retention off) and GC (retention on) never run on the same namespace. Changing the setting needs a migration, not built.
- **The floor.** A checkpoint is *eligible* once its summary is stored and matches its SHA-256. The floor F is the segment of the oldest of the newest `keep_checkpoints` eligible checkpoints, and q its last seq.
- **The trim marker.** Each GC pass first puts `trim/<F>-<q>` (create-only, empty) and sends no delete until the put is confirmed (`Created` or `AlreadyExists`). A marker covers log slots below F, blobs at slots at or below F, and checkpoints, summaries and markers below `(F, q)`. The largest marker, G = (F_g, q_g), is never deleted, and neither is anything a read at or above `q_g` or a recovery from the floor checkpoint can need (`Needed(G)`).
- **What GC deletes**, after each checkpoint it writes and its marker: log segments below F that are neither pinned by F's summary nor a kept fence (the first segment of an epoch); blobs keyed to a slot at or below F that F's summary does not pin; checkpoints and summaries older than F's, checkpoint first; then the markers of the checkpoints it deleted. With log retention on there is no separate thinning: GC deletes the same checkpoints, after its marker.
- **What it never deletes:** `epoch/` objects, kept fences, the newest checkpoint, the largest marker and its floor checkpoint, and the floor's own slot `log/F` (were it deleted, a stale owner could fence junk into it above every marker; ruling R36).
- **Pins.** F's summary pins every segment with a live inline entry and every live blob. A value that is live at some state at or above F and was written at a segment at or below F was already live at F, so F's summary pins it, and pins are monotone: the current index, every retained checkpoint and every `state_at(seq)` at or above the floor stay readable.
- **Steady-state passes** need no `log/` List: they delete by number the slots between the previous floor and F (in windows of `probe_window`), and the blobs the summaries in that range recorded as written. **The stray sweep**, on the first pass after a compactor starts and every `gc_sweep_every` (100) passes after, lists `log/` and `blob/` below F only, by digit prefixes, and deletes whatever is not pinned, a kept fence or `log/F`: junk fences and blobs orphaned by losing owners. It also lists `trim/` and deletes every marker below its own. Junk is swept, never a permanent leak.
- **Stale writers cannot resurrect history.** A stale serving owner's next put lands on the slot after its last one, which holds a newer epoch's kept fence: `AlreadyExists`, and the slot rule closes it `Fenced` (rule 1, free on the commit path). A stale recovering owner whose fence lands in a deleted slot finds a marker above it, because a slot is deleted only after a covering marker is confirmed and the largest marker is never deleted, and restarts (rule 2, the fence witness, T27). The fence it abandoned is empty, so it never becomes wrong data: it breaks the next real segment's hash link, which the failure witness attributes to a slot below the floor (T28), and the sweep later removes it.
- **Racing compactors** (two engines on one namespace) are safe: each deletes only below a floor that a stored eligible checkpoint witnesses, and only after its own marker for that floor is confirmed. A lagging pass with a lower floor writes its own, lower marker; the largest is unchanged, and pins are monotone.
- **Readers.** A read that fails lists `trim/` once and classifies by the largest marker, never by its engine's configuration (core's `reader` module, which the engine drives): a seq below `q_g` returns `ReadError::Trimmed { oldest: q_g }`; a `state_at` whose checkpoints changed under each of its 3 attempts returns `ReadError::Busy` (retry); anything else is `ReadError::Corrupt`, which therefore means damage. With retention off no marker exists, so nothing is trimmed, and a thinned checkpoint is walked past (reported for logging), not an error.
- **Signals.** Each pass reports `Notice::GcPass { floor, deleted, pinned_segments, pinned_bytes, live_bytes }` (logged by the engine at info). `pinned_bytes / live_bytes` well above 1 says pinned segments hold mostly dead bytes, which only relocating live values (not built) would reclaim.

## Driver and API

The driver runs one Tokio task per open namespace. It is mechanical: it executes each storage request once, feeds the response back and sleeps until the owner's next wake-up. It makes no retry decisions. Reads go through a bounded in-memory content cache shared by all handles of an `Engine`. `state_at(seq)` loads the nearest checkpoint at or before `seq` and replays to it, which is how you read history. Beside each owner task, the engine forwards the owner's `Committed` notices to the namespace's compactor, which runs on the compaction pool (see above).

See the [`cambiumdb-engine` README](crates/engine/README.md) for an example.

## Simulator

`cambiumdb-sim` runs real owners, one or two to model a zombie, against a storage model with measured latency profiles (SeaweedFS, S3 Standard, S3 Express). It injects puts that land but report `Ambiguous`, puts that report `Ambiguous` without landing, `Transient` errors, and owner crashes and restarts at any step. The `checkpoint-damage` fault profile (`--faults checkpoint-damage`) additionally corrupts stored checkpoints to exercise recovery fallback. The `trim` profile (`--faults trim`) turns on log retention and faulted deletes, and adds readers and a damage phase (see Testing). After every step it checks seventeen invariants against an independent oracle (12, 13, 15, 16 and 17 concern deletion and trim markers, so only `--faults trim` exercises them; 14, every live entry resolves to matching stored bytes, runs on every run and bites under trim). Examples:
- every `Committed` ack is in the log exactly once, at its `Seq`;
- the hash chain verifies;
- replaying from scratch shows every committed op's requirements held;
- recovery after a crash reproduces the committed state exactly;
- no `op_id` commits twice.

Every run is reproducible from its seed (`cambiumdb-sim replay --seed S --trace`). The `mutation-testing` feature plants known bugs to check that the invariants catch them. With core's `coverage` feature on, `run` also counts every owner transition (T1-T29) and compactor transition (C1-C14), slot-rule case, ack outcome, reader outcome (`reader:Retried|Trimmed|Busy|Corrupt`) and damage surfaced (`damage:Reader|Open`) over the sweep, and fails a sweep of 10000 or more seeds that never reaches an item its configuration can reach.

A coverage-guided search (`cambiumdb-sim search`) draws and mutates genomes. A genome is every knob of one run: seed, latency and fault profiles, fault, crash and pause rates, workload size and the zombie. The search keeps each genome that reaches a new pair of consecutive owner transitions. Its bounds are chosen so every run ends. The genomes it kept are committed in `crates/sim/corpus/`, and a test replays each one against the invariants. In its first 30-minute run, the guidance found its pairs about 3 times faster than unguided random genomes but no more of them ([measurements](docs/design/measurements/2026-12-03-guided-search.md)).

## Known limitations

1. **One owner per namespace, and no automatic failover yet.** A new owner fences out the old one, but nothing detects a dead owner or hands over a namespace. Two live owners can repeatedly fence each other. Leases come in the failover slice.
2. **Retention reclaims less than it seems.** A segment stays while it holds one live value, so the pinned log is several times the live data under overwrites (cost model §6: 3.8× at 25 ops per segment under uniform overwrites, 10× to 29× under Zipf), and for write-once keys log retention reclaims nothing. Relocating live values out of old segments is not built; `pinned_bytes / live_bytes` in `GcPass` says when it would pay.
5. **Every open leaves objects that are never deleted.** Each open writes an `epoch/<e>` object and a fence segment, a kept fence, and neither is ever deleted, so `List epoch/` and the kept log grow by one key per open for ever. Keep namespaces open; leases (#15) are what will bound this.
3. **The owner is trusted.** Requirements are checked by the owner, so a compromised owner can commit anything. The hash chain makes the log tamper-evident, not tamper-proof. Recovering from a compromised writer is the research part of the [roadmap](README.md#roadmap).
4. **The engine is not wired into the service.** The HTTP and gRPC service in `src/` still runs the cache-over-S3 design.

## Testing

- Unit and integration tests per crate (`cargo test --workspace --exclude cambiumdb-server --exclude cambiumdb-check`). This normal debug run also replays the committed search corpus (`crates/sim/corpus/`) against the invariants.
- Model checking: `cargo test -p cambiumdb-check --profile sweep` explores every interleaving of two owners, a crash and a faulty answer at small bounds and checks seven safety properties in every state ([README](crates/check/README.md)). **The trim model** adds a deleting compactor (atomic `WriteCheckpoint`, `WriteSummary` and `PlanGc` actions, a separate `WriteMarker`, and individual deletes enabled only once the marker is stored) with log retention keeping 1 checkpoint, at most one `Damage` of an object in `Needed(G)`, and atomic `Read`s through core's reader. It checks that committed acks stay in history, that history is resurrected only by an empty fence whose owner never acks definitively before restarting, that kept fences are never deleted, that GC deletes log slots only strictly below its floor, that every delete ran with a covering marker stored and outside `Needed(G)`, that no owner or read is `Corrupt` without the damage, that every restart names a stored marker above its suspect, that a read below `q_g` may be `Trimmed` and at or above it is the history's state or (after damage) `Corrupt`, and that damage never leads to `HistoryTrimmed`. In every search, with or without log retention, no owner closes `InvalidConfig`. Every PR runs it at two bounds, one crash and one checkpoint (`trim_ci`: junk replay and T28) and no crash and two checkpoints (`trim_ci_two_checkpoints`: a rising floor), plus catches of the planted GC and marker bugs; the combined bound (a crash and two checkpoints) runs weekly. The weekly full bounds, plain and trim, have not been measured since the fence witness and the trim model (Tasks 25 and 28) grew them; the first weekly run records them.
- The storage conformance suite against memory, the local filesystem and S3 (SeaweedFS via testcontainers).
- Simulator sweeps: `cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000`. The `sweep` profile is release speed with debug assertions on, so core's `debug_assert!`s are checked; the model check and the genome-bound corners use it too, rather than `--release`.
- The genome-bound corners (ignored in debug): `cargo test -p cambiumdb-sim --profile sweep --test genome_test -- --ignored`.
- **The trim sweep** (`--faults trim`): log retention keeping 1 checkpoint, a small checkpoint trigger, a second racing compactor keeping 2 and faulted deletes, with pauses (and with `--zombie`, a second owner; the pause rate is then 0.02, not 0.03, `real::TRIM_ZOMBIE_PAUSE_RATE`, so the pause and replacement loop does not feed itself) supplying stale owners. Every owner and compactor of a run has the run's one log retention setting. Invariants 12 to 16 read the storage model's history of first-landed objects: a deleted log key is refilled only by an empty fence whose owner acks nothing before restarting (or by the very segment that was there); kept fences and the newest checkpoint are never deleted; every live entry of the final state and of every eligible checkpoint at or above the highest floor resolves to a stored object with a matching checksum; every deleted slot or blob was below as many summarised checkpoints as the deleting compactor keeps; and (16) every delete started after a covering marker had landed and removed nothing in `Needed(G)`. Eight reader actors run core's reader at random seqs, and invariant 17 checks the classification: no `Corrupt` from a reader or owner without injected damage, `Ok` equals the model, `Trimmed` only below the largest marker landed when its List was answered, and every recovery restart names a landed marker above its suspect. **The damage phase**: in half the runs, once the workload quiesces, the compactors stop, one object in `Needed(G)` is flipped or removed, readers probe at and below `q_g` and a fresh owner opens; every failed probe at or above `q_g` must read `Corrupt`, and the open must serve or close `Corrupt`, never `HistoryTrimmed`.
- **The request budget** (`cargo test -p cambiumdb-sim --test request_budget_test`): a fixed fault-free workload per preset, and one with log retention, whose requests per 1,000 ops (PUT, GET, LIST and DELETE by prefix, and the LISTs per GC pass and sweep) must stay within `crates/sim/budgets/requests.txt`.
- Mutation testing of `cambiumdb-core` with cargo-mutants ([config](.cargo/mutants.toml)).
- CI on every PR and push to main: fmt and clippy (default and all features) on the whole workspace; the server's unit and integration tests and the log engine crates' tests (corpus replay included); the genome-bound corners and five gated sweeps (standard, `--zombie`, `--faults checkpoint-damage`, `--faults trim` and `--faults trim --zombie`, 10000 seeds each) in the `sweep` profile; the model check and the trim model in two jobs of their own, also in the `sweep` profile; a wasm32 build of `cambiumdb-core`, the simulator library and `cambiumdb-wasm`; a `wasm-determinism` job that runs the golden fingerprint and event-stream tests on `wasm32-wasip1` under wasmtime; and a Docker build. Pushing a `wasm-v*` tag runs a separate release workflow (`.github/workflows/wasm-release.yml`): it checks the tag against `crates/wasm/Cargo.toml`'s version, builds with `wasm-pack` and attaches the packed npm tarball to a GitHub release. On PRs, cargo-mutants runs over the diff's mutants of `cambiumdb-core`, and a weekly workflow runs it over the whole crate. A surviving mutant fails either job; timeouts pass and are listed in the job log and summary.
