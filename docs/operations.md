# Operating CambiumDB

Everything here is a deployment choice. **Safety depends on none of the knobs below.** Each one changes only how much is batched, what is kept, how much memory is used, or how often something is polled. Two writers, a crash, a stale clock or a bad setting can make the engine slow or expensive, never wrong.

The same table lives in rustdoc on `OwnerConfig`, `CompactorConfig` with its `CheckpointPolicy`, and `EngineConfig`, each field with its unit, default, safe range and a "Trades:" line. The reasoning and the measurements behind the numbers are in `docs/design/2026-12-03-cost-model.md` (cited below as "cost model").

## Choosing a configuration

```rust
use cambiumdb_engine::api::{BucketKind, Engine, EngineConfig, Preset};

let config = EngineConfig::preset(Preset::CostFirst, BucketKind::Standard);
let engine = Engine::with_config(storage, config);
```

`Engine::new(storage)` is the Balanced preset. The preset values come from one place, `cambiumdb_core::cost::Preset` (`owner_config`, `compactor_config`, `compactor_memory_bytes`), which `EngineConfig::preset` wraps. Change any field of the result afterwards.

| Preset | Settings |
|---|---|
| `LatencyFirst` | Window 10 ms on Standard; on Express no window (`window_us` 0) with `max_put_rate` 140. At most 1,000 segments between checkpoints. Op window 1 h. Keep 2 checkpoints. Fallback poll 60 s. Resident compactor indexes up to RAM/8. |
| `Balanced` (the default) | The defaults in the table below. |
| `CostFirst` | Window 500 ms. Checkpoint ratio 1 with at most 50,000 segments between checkpoints. Op window 10 min. Keep 1 checkpoint. Fallback poll 1 h. |

`EngineConfig::preset` sizes latency-first's `compactor_memory_bytes` (RAM/8) from the host's total memory as `/proc/meminfo` reports it, capped by a cgroup v2 `memory.max` limit, taking 8 GiB where neither can be read. Every preset runs one compaction worker.

Predicted request cost per preset, bucket kind and load is in cost model §10. To price your own workload and settings, call `cambiumdb_core::cost::cost_estimate` with a `CostInputs` and a `Prices` table (`Prices::us_list_2026_12(BucketKind)`). It is a pure function that implements the cost model's formulas and reproduces its preset table within 5%.

The demo's `bench` and `cold-start` commands take `--preset <latency|balanced|cost>` (default `balanced`). The bucket kind is taken from the backend: an S3 bucket named `*--x-s3` is Express, anything else Standard. `bench --window-ms` replaces the preset's `window_us`, so it overrides the preset's window (and on Express a `LatencyFirst` window of 0). `bench --checkpoint-ratio <fraction>` and `--checkpoint-max-segments <n>` likewise replace the preset's checkpoint ratio and segment cap.

## Knobs

Balanced defaults. A range given as "0 only with `max_put_rate`" means a window of 0 is safe for cost only when the rate cap bounds the PUTs.

### Batching (`OwnerConfig`)

| Knob | Unit | Default | Safe range | Trades |
|---|---|---|---|---|
| `window_us` | µs | 50,000 | 5,000 to 1,000,000; 0 only with `max_put_rate` | ack latency for PUT cost: ops per segment k = 1 + λ·W, PUT/s ≤ 1/max(W, L) for put latency L |
| `max_put_rate` | segments/s | none | 1 to 100 (Standard); up to about 140, the measured Express ceiling, on Express | latency under load for a hard PUT cap |
| `target_ops_per_segment` | ops | none | 1 to 100 | latency at low load for fewer PUTs per op |
| `window_max_us` | µs | 1,000,000 | at least `window_us`, at most 1 s | the most adaptive batching may wait (only with `target_ops_per_segment`) |
| `max_batch_bytes` / `max_batch_ops` | B / ops | 8 MiB / 10,000 | leave as is | segment size against put latency |
| `inline_threshold` | B | 16 KiB | 16 KiB to 1 MiB | blob PUTs and ack latency against segment size and pinned dead bytes |

### Op outcomes (`OwnerConfig`)

| Knob | Unit | Default | Safe range | Trades |
|---|---|---|---|---|
| `op_retention_ms` | ms | 3,600,000 (1 h) | 600,000 to 86,400,000 | retry-dedup horizon against memory and checkpoint size |
| `max_outcomes` | count | 1,000,000 | 10^5 to 10^7; 0 means no count bound | the same, bounded by count: 20 B of checkpoint and 78 B of RAM each |
| `max_future_ms` | ms | 300,000 | 1,000 to 3,600,000 | tolerance for fast client clocks against how long a wild id is held |

### Checkpoints (`CompactorConfig::checkpoint`, a `CheckpointPolicy`)

| Knob | Unit | Default | Safe range | Trades |
|---|---|---|---|---|
| `ratio_permille` | per-mille | 500 (ratio 0.5) | 250 to 2,000 | recovery tail against checkpoint bytes: write amplification ≤ 1/ratio |
| `max_segments` | segments | 10,000 | 1,000 to 50,000 | worst recovery tail against checkpoint rate |
| `min_segments` | segments | 100 | 10 to 1,000 | checkpoint PUTs on small namespaces against their tail |
| `keep_checkpoints` | checkpoints | 2 | 1 to 5; `u32::MAX` is thinning off | checkpoint storage against fallback depth and `state_at` speed |

### Recovery (`OwnerConfig`)

| Knob | Unit | Default | Safe range | Trades |
|---|---|---|---|---|
| `probe_window` | segments | 32 | 32 to 256 | open latency against probe memory; raise it with `max_segments` |
| `probe_bytes` | B | 64 MiB | 64 MiB and up, with `probe_window` | open latency against probe memory |
| `max_recovery_restarts` | restarts | 3 | 1 to 10 | how long an open keeps chasing a moving floor before it fails `HistoryTrimmed`; a benign restart (its next load ends at the fence it abandoned) is refunded, up to 8 per open |

### Compactor (`CompactorConfig`)

| Knob | Unit | Default | Safe range | Trades |
|---|---|---|---|---|
| `fallback_poll_us` | µs | 300,000,000 (5 min) | 60 s to 1 h | idle GETs against checkpoint staleness if notices are lost |
| `probe_window` / `probe_bytes` | segments / B | 32 / 64 MiB | 32 to 256 / 32 MiB to 256 MiB | build latency against memory |
| `log_retention` | `Option<LogRetention { keep_checkpoints }>` | none (no log deletion) | `keep_checkpoints` 2 to 10; 0 is rejected at open (`OpenError::InvalidConfig`) | history horizon against log storage: segments and blobs below the floor (the oldest of the newest `keep_checkpoints` summarised checkpoints) are deleted unless still live or a kept fence; `state_at` below the floor returns `ReadError::Trimmed` |
| `gc_sweep_every` | GC passes | 100 | 10 to 1,000 | stray lifetime against LIST cost: every this many passes (and the first after a start) GC lists `log/` and `blob/` below the floor |

### Engine (`EngineConfig`)

| Knob | Unit | Default | Safe range | Trades |
|---|---|---|---|---|
| `compactor` | `Option<CompactorConfig>` | `Some(default)` | `None` writes no checkpoints | `None` makes every open replay the whole log |
| `compactor_workers` | threads | 1 | 1 to cores/2 | checkpoint lag against CPU and peak memory (each build holds up to twice its index plus the checkpoint) |
| `compactor_memory_bytes` | B | 0 (every build transient) | 0 to RAM/4 | memory against checkpoint CPU and build reads (resident indexes, least recently built evicted first) |
| `idle_close_after` | duration | none | at least 10 × the open time | memory of idle namespaces against open cost (the next call reopens) |
| `cache_bytes` | B | 256 MiB | workload-dependent | memory against read GETs (each miss is one GET) |

`compactor_workers: 0` is for tests and embedding only: the compactors then run as tasks on the runtime that opens the namespace, one build at a time, so builds share the owners' threads (tests use it with tokio's paused clock).

A compactor starts once its owner serves, seeded from the owner's recovery, so an open does not rebuild the index a second time: the compactor asks for a build only when its checkpoint trigger is due. On S3 the compaction workers use their own client and connection pool.

### How to read the knobs

- **The recovery tail.** Opening a namespace reads the newest checkpoint, then every segment after it. The tail is bounded by `max_segments` and, once past `min_segments`, by the ratio. Worst-case tail time is about ⌈(max_segments + 32) / `probe_window`⌉ × the GET latency: 0.65 s at 1,000 segments on Standard, 6.3 s at 10,000, 31 s at 50,000. Raising `probe_window` to 128 divides that by 4 at the same cost, for more probe memory. Raise `probe_window` together with `max_segments`.
- **Window against rate cap.** A window of 0 acks as fast as storage allows and would PUT as fast as ops arrive. Use it only with `max_put_rate`, which spaces freezes at least `1/rate` apart without delaying a lone op. A preset never sets 0 without the cap.
- **Thinning.** After each checkpoint the compactor deletes every checkpoint older than the newest `keep_checkpoints` eligible ones (a checkpoint is eligible once its summary is written). `keep_checkpoints: 0` is treated as 1: the newest checkpoint is never deleted. `u32::MAX` turns thinning off (no listing, no deletes), so every checkpoint is kept. Each checkpoint then costs its full size and covers `ratio` times that much new log, so when the ratio is what triggers them, checkpoint storage grows at about `1/ratio` times the log's own rate (twice it at the default 0.5) instead of staying at `keep_checkpoints` checkpoints.

## Log retention

Off by default: with `log_retention: None` the engine deletes old checkpoints (thinning) but never a log segment or a blob, so all history stays readable. Turn it on with `CompactorConfig { log_retention: Some(LogRetention { keep_checkpoints: n }), .. }` when the log's storage matters more than history older than the last few checkpoints.

### What it deletes

After each checkpoint it writes, the compactor runs a GC pass. The **floor** is the oldest of the newest `keep_checkpoints` *eligible* checkpoints (a checkpoint whose summary is stored and matches it). Below the floor it deletes:

- log segments that hold no live value and are not the first segment of an epoch (a kept fence);
- blobs keyed to a slot at or below the floor that no live value uses;
- checkpoints and summaries older than the floor's.

It never deletes `epoch/` objects, kept fences, the floor's own log segment or the newest checkpoint. Steady-state passes delete by number and list nothing in `log/` or `blob/`; every `gc_sweep_every` passes, and on the first pass after the compactor starts, a sweep lists `log/` below the floor and `blob/` at or below it to remove strays (empty fences abandoned by restarting owners, and blobs of batches that lost their slot). Request costs per pass are in cost model §5.4; the request budget pins them (`trim` rows of `crates/sim/budgets/requests.txt`).

Deletion is safe without coordination: a stale owner cannot write history back into a deleted slot (it hits a kept fence, or its recovery sees a checkpoint above its fence and starts over), and two compactors on one namespace each delete only below a floor that a stored checkpoint and summary witness.

### What readers see

- **`ReadError::Trimmed { oldest }`.** `state_at(seq)` for a `seq` below the floor, once retention has deleted history, returns `Trimmed`; `oldest` is the `last_seq` of the trim marker that proves it, and reads at or above it do not meet that trim. A snapshot or a `state_at` in progress that the floor overtakes (an object it needs is deleted under it), and a stale owner's live read whose view the floor overtook, also get `Trimmed`, never wrong data. Everything at or above the floor stays readable. With retention off, `state_at` below the oldest checkpoint replays from `log/1` instead.
- **Classification is by trim marker, not by the reader's configuration.** Before a GC pass deletes anything it puts `trim/<F>-<q>` (and thinning with retention off puts `trim/<F>-<q>-ckpt` before its deletes); a read that fails lists `trim/` once and decides from the largest markers (spec section 3.6.6). So any engine reads the same answer, whatever its own `log_retention`: one with retention off, or with another `keep_checkpoints`, reads another engine's trim as `Trimmed`. `ReadError::Corrupt` means the store is damaged.
- **`ReadError::Busy { seq, attempts }`.** A `state_at` whose checkpoints changed under every one of its 3 attempts (a compactor checkpointing or thinning faster than the read could fetch). It never means damage: retry with backoff, and if it persists, raise `checkpoint_min_segments`.
- **`OpenError::HistoryTrimmed`.** Opening a namespace restarts recovery when it finds that history it was about to replay may have been deleted under it: its fence landed in a deleted slot (a checkpoint and its summary stand at or above the fence: the fence witness), or its replay met a segment that does not chain onto the one before while a summary stands at or above that slot (the break witness: another stale owner's empty fence in a deleted slot). After `max_recovery_restarts` counted restarts it fails `HistoryTrimmed`: no readable checkpoint covers the trimmed history. A restart that turns out benign (the next load accepts a checkpoint ending at the very fence it abandoned, because a compactor checkpointed that fence before the witness ran) is not counted, up to 8 per open. Retrying the open is safe.
- **Exactly-once is unaffected.** Op-id outcomes expire by `op_retention_ms` and `max_outcomes`, independently of the floor.

How to read `HistoryTrimmed` and `Corrupt` with log retention on:

- **`HistoryTrimmed` is not proof that history was lost.** A broken hash chain below a summarised checkpoint restarts recovery instead of closing `Corrupt`. This holds with retention off too: compactors write summaries either way, so a real break with a summary at or above it restarts, and can close `HistoryTrimmed`. If the log really is damaged there and every retained checkpoint at or above it is also unreadable, the restarts run out and the open fails `HistoryTrimmed`, though the cause was damage. A summary whose checkpoint was deleted first (an orphan, left by a compactor that stopped between the two deletes) is enough to witness such a break, so newer checkpoints need not be damaged for the restart path to be taken. Check the newest checkpoints and the log around the floor before assuming retention trimmed something a client needed.
- **`Corrupt` still means a broken log or checkpoint** wherever no summary witnesses the break.
- **Compactors may be notified of a junk fence.** When an opening owner absorbs another stale owner's empty fence while writing its own, it forwards that segment to the compactors before replay finds the break and restarts. Compactors check the hash chain of every notice and reload on a mismatch, so this costs a reload, not wrong data.

### How much it reclaims: `pinned_bytes / live_bytes`

A segment is kept while it holds even one live value, so retention reclaims much less than "everything below the floor". Under uniform overwrites the pinned log is about H_k times the live data, k being ops per segment (3.8× at k = 25, 6.8× at k = 500); under a Zipf workload 10× to 29×; with write-once keys (message or event ids) retention reclaims no log at all, only checkpoints (cost model §6). Bigger batches make it worse.

Each pass logs `Notice::GcPass { floor, deleted, pinned_segments, pinned_bytes, live_bytes }` at info ("garbage collection pass"). `pinned_bytes / live_bytes` is how many bytes of pinned log each live byte keeps; near 1 the log is as small as retention can make it, and well above 1 the pinned segments are mostly dead bytes that only relocating live values (not built) would free. `pinned_bytes` is a lower bound: it counts the sizes of pinned segments the compactor has seen since it started, and an unseen segment counts 0.

## Op ids, outcomes and retry

Every op id carries its creation time. The owner keeps an op's outcome (committed, conflict, and so on) for `op_retention_ms`, and at most the newest `max_outcomes`. This is what makes a retry safe: resubmitting the same op id after an `Unknown` ack returns the recorded outcome instead of applying the op twice.

- **Exactly-once is bounded by `op_retention_ms` and `max_outcomes`.** Past that horizon the outcome is gone. A lookup then answers `Outcome::Expired`, and a retry of an op that old is not deduplicated.
- So retry an unresolved op within the window. Defaults give an hour and a million outcomes; at λ = 1,000 ops/s the count bound (about 17 minutes) is the one that binds, so raise `max_outcomes` to widen the window there, at 20 B of checkpoint and 78 B of RAM per outcome.
- An op id stamped more than `max_future_ms` ahead of the owner's wall clock is refused (`NotCommitted`). This stops a client with a fast clock from extending retention. Keep client clocks within that tolerance of the owner.
- Time only decides what is kept. Which ops commit, and in what order, never depends on any clock.

## Keep namespaces open

Each `open` writes an `epoch/<e>` object and a fence segment, and the engine never deletes either, log retention included (a fence is kept so that stale owners stay fenced). So `List epoch/` grows by one key per open for ever: after 1 million opens every open lists 1,000 pages, about $0.005 and 30 s. An open also costs about 15 segment PUTs at a 100-segment tail and about 86 at a 1,000-segment tail (cost model §8).

Keep a namespace open for as long as the process uses it, and share the handle. Do not open per request, per batch job or in a crash loop. `Engine::open` already returns the live handle when the engine has one. Bounding the growth needs leases (issue #15); until then this is the operator's job.

## Deployment traps

Each of these is outside the code, silent, and can cost more than the engine (cost model §11). The bucket is private storage that the engine owns: nothing else should read, write or manage objects in it.

| Trap | Cost | What to do |
|---|---|---|
| NAT gateway on the path to S3 | per-GB processing plus an hourly fee. Commit bytes are small, but checkpoints are not: a 75 MB checkpoint every 26 s is about 250 GB/day | use a gateway VPC endpoint for S3 (free) in the client's VPC; check that Express is reachable the same way in your region |
| Bucket versioning on a general-purpose bucket | every delete becomes a delete marker and old versions stay billed, so thinning and log retention free nothing | keep versioning off, or add a lifecycle rule that expires noncurrent versions after 1 day. Directory buckets have no versioning. |
| CloudTrail S3 data events | about $1 per million requests: roughly +20% on Standard PUTs, +88% on Express PUTs, and 33 times an Express GET | log management events only, or scope data events to a different prefix or bucket |
| Cross-AZ client with Express | Express is single-AZ: latency rises, so put latency L rises and the PUT ceiling 1/max(W, L) falls, which loses the point of Express | run in the bucket's AZ; on Standard the AZ matters less |
| Cross-region client | transfer fees plus 60 ms or more per request | never; one bucket per region |
| Request-rate limits | Standard allows 3,500 PUT/s and 5,500 GET/s per partitioned prefix. One namespace makes at most about 38 PUT/s, but namespaces share the `ns/` prefix: about 90 busy namespaces reach 3,500/s until S3 splits the prefix | S3 answers 503 SlowDown, which the engine treats as a transient error: slow, not unsafe. Prefix sharding of namespace keys is not implemented; measure on directory buckets. |
| Lifecycle transitions (IA, Glacier, Intelligent-Tiering) on engine objects | minimum durations and per-object fees on small objects, and a GET of a transitioned segment fails | do not transition engine objects |
| `List epoch/` growth from open loops | one key per open for ever | keep namespaces open (above) |

Prices and the unverified figures are marked in the cost model; check current AWS pricing for your region before relying on a dollar figure.
