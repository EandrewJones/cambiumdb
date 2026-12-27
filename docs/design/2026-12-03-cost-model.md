# Cost and performance model

Date: 2026-12-03. Status: draft for discussion; it feeds a revision of the compaction and retention spec (#9, `docs/superpowers/specs/2026-12-03-compaction-retention-design.md`). It changes no code.

S3 was chosen because it is cheap, but the engine's defaults were tuned for latency. This document models every storage cost driver of the log engine as it is today (slice 1 plus hardening) and as the #9 spec would make it. For each driver it gives a formula in named inputs and knobs, numbers at a few operating points, the limits as load and namespace size grow, and the bound that can be guaranteed. It ends with a set of knobs and presets that trade latency, recovery time and memory for cost, and a list of deployment traps.

The formulas were checked against request counts from the real engine, not just algebra (§12). Request counts do not depend on the backend; latency comes from the AWS measurements of 2026-12-02 (`docs/design/measurements/2026-12-02-engine-aws-us-west-2.md`).

## 1. Summary

The eight findings that matter most, each with the number that matters:

1. **The checkpoint, not the segment PUT, is the cost that runs away.** Today a checkpoint holds every op id ever seen (about 20 B each) and is rewritten every 1,000 segments. At 100 ops/s on S3 Standard with W = 10 ms, a checkpoint is written every 28 s. After 30 days each one is 5.2 GB, takes about 18 s to encode on the commit path, and the stored checkpoints total about 240 TB: about **$5,500/month on Standard, $26,000 on Express**, for one namespace. Total checkpoint bytes grow quadratically with time. The #9 7-day op-id window still leaves 1.2 GB checkpoints and 3.7 TB/day written at that rate.
2. **Per-namespace PUT spend has a ceiling, but it is set by latency, not by the window.** Segments/s ≤ 1/max(W, L), where L is the segment put latency. The model in the brief, 1/(W + L), is the low-load cycle, not the ceiling: the next window opens while the previous put is in flight. At the defaults one busy namespace costs **about $505/month on Standard** (about 38 PUT/s) and **$420/month on Express at W = 0** (about 140 PUT/s). With W = 0 on fast storage there is no ceiling but storage latency: the local harness committed 1,000 PUT/s at 1,000 ops/s.
3. **As load falls to zero, each op costs one PUT:** $5.00 per million ops on Standard and $1.13 on Express. DynamoDB on-demand charges $0.625 per million 1 KB writes, or $1.25 transactionally. Standard therefore breaks even with DynamoDB only at **8 ops/segment** (4 against transactional writes); Express breaks even at 1.8 (0.9). Standard reaches 8 ops/segment at the default window only above about 270 ops/s. Below that, a namespace on Standard costs more per op in requests than DynamoDB, and is cheaper only on storage ($0.023 against $0.25 per GB-month).
4. **The #9 compactor's 1 s poll costs $1.05 per idle namespace-month on Standard** (2.6 million GETs). At 10,000 open idle namespaces that is $10,500/month for nothing. An idle owner itself issues no requests (measured: zero in 5 s). Commit notices with a 5-minute fallback poll bring this to $0.0035.
5. **Retention reclaims much less log than it seems, and bigger batches make it worse.** Under uniform overwrites, the pinned log is H_k × live data, where H_k is the k-th harmonic number and k is ops/segment: 3.8× at k = 25 and 6.8× at k = 500 (simulated; it matches to 1%). Under a Zipf(1) workload it is 10× to 29×. For write-once keys, which are common in agent memory, log retention reclaims nothing at all until values are relocated.
6. **Compactor memory option (a), a resident second index, does not scale.** An index costs about 207 B per path and 78 B per remembered op id (measured). Option (a) doubles that for every open namespace. Option (b) peaks at workers × 2 × the largest index, plus 3.5× the CPU per checkpoint. On price alone, (a) pays for itself only for a namespace that checkpoints more often than about every 20 s, which the default trigger produces only on Express. Use (b), with a bounded resident cache as the hybrid (§5).
7. **Opening a namespace is cheap once and expensive in a loop.** An open costs 3 LIST (one is the fence witness), 2 PUT and (tail + 35) GETs (one is the newest `epoch/` record): about $0.00008 on Standard with a 100-segment tail and $0.00044 with a 1,000-segment tail (measured counts, plus the witness and the record). It also leaves an epoch object and a fence segment behind for ever, so `List epoch/` grows by one key per open. More than one open per ~100 commits makes opens a top cost driver.
8. **The silent deployment costs can exceed the engine's own.** CloudTrail S3 data events cost $1 per million requests. That is 20% of a Standard PUT, 88% of an Express PUT and 33× an Express GET. A NAT gateway adds about $0.045/GB where a free gateway endpoint would do. Bucket versioning turns every GC delete into a delete marker that frees nothing.

The proposed knobs and presets are in §10. The short version: cap PUTs/s per namespace (the window is that knob, made explicit); trigger checkpoints on a ratio of tail to checkpoint size with a segment cap; bound the op-id set by count as well as time; delete old checkpoints by default, independently of log retention; use transient compaction with a memory budget; and use a notice-driven compactor with a slow fallback poll.

## 2. Prices and units

US list prices, verified 2026-12-03 from the AWS pricing pages. **Re-check them before relying on any dollar figure here.** Request counts and bytes are the durable part of this model; dollars are those counts times these prices.

| | S3 Standard | S3 Express One Zone |
|---|---|---|
| Storage | $0.023 / GB-month | $0.11 / GB-month |
| PUT, COPY, POST, LIST | $0.005 / 1,000 | $0.00113 / 1,000 |
| GET, HEAD | $0.0004 / 1,000 | $0.00003 / 1,000 |
| Upload bytes | free | $0.0032 / GB (all bytes) |
| Retrieval bytes | free | $0.0006 / GB (all bytes) |
| DELETE | free | free |

For comparison only:
- DynamoDB on-demand (verified 2026-12-03 from the on-demand pricing page's US East examples): $0.625 per million write request units (1 KB each), $0.125 per million read units, $0.25/GB-month. Transactional writes take 2 WRUs per KB.
- Not verified, from memory: EBS gp3 $0.08/GB-month; NAT gateway data processing about $0.045/GB; CloudTrail data events $0.10 per 100,000 events; cross-region transfer about $0.02/GB; EC2 memory about $0.005/GB-hour and vCPU about $0.04/vCPU-hour (on-demand, general purpose; used only for the compactor crossover in §5).

Units and constants:
- A month is 730 h (2.628 × 10⁶ s), as AWS bills.
- A GET that finds nothing (404) is assumed to be billed as a GET.
- Measured sizes (§12, this engine, format v2):
  - a log entry for one put of a 200 B value takes about 252 B;
  - a segment header takes about 70 B;
  - a checkpoint takes about 30 B per path (28.6 to 30.5 B measured) and 20 B per remembered op id;
  - an index in memory takes 207 B per path and 78 B per remembered op id;
  - decode plus index build costs 0.50 µs per path and 0.20 µs per op id;
  - `to_checkpoint` plus encode costs 0.20 µs per path and 0.07 µs per op id.

Named inputs used throughout:

| Symbol | Meaning |
|---|---|
| λ | offered ops/s to one namespace |
| W | group-commit window (`window_us`), s |
| L | segment PUT latency, s (about 0.026 Standard and 0.007 to 0.008 Express, same AZ) |
| k | ops per segment |
| s | segments/s = λ / k |
| b | log bytes per op (about value size + 52) |
| h | segment header bytes (about 70) |
| P | live paths in the namespace (the index includes tombstones) |
| N_out | op ids remembered (the outcome set) |
| C | checkpoint size ≈ 30·P + 20·N_out bytes |
| K | `checkpoint_every_segments` (1,000) |
| n | namespaces |

## 3. Group commit

**Mechanism (from `owner/commit.rs`).**
- A batch's window starts at its first op.
- The batch freezes when the window passes, if no put is in flight, or at once when the in-flight put lands after the window has passed.
- Exactly one segment put is in flight at a time.
- So two consecutive freezes are at least W apart (the windows do not overlap) and at least L apart (one put in flight).

**Formulas** (Poisson arrivals; deterministic arrivals in brackets, as the bench uses):

```
ops/segment  k = 1 + λW                       if W ≥ L     [1 + ⌊λW⌋]
             k = λL + e^(−λ(L−W))             if W < L     [≈ max(1, λL)]
segments/s   s = λ / k   ≤  1 / max(W, L)
ack latency  ≈ W + L for a lone op; mean ≈ W/2 + L when λW ≫ 1; ≈ 1.5 L at saturation with W < L
cost per op  = p_put / k  +  p_up · (b + h/k)          (p_up = 0 on Standard)
cost per namespace-month = s · 2.628e6 · p_put  +  s · (h + k·b) · 2.628e6 · p_up
```

**Limits.**
- **λ → 0:** k → 1. Cost per op → p_put: $5.00 per million ops on Standard and $1.13 on Express, whatever the window. A window shorter than the gap between ops buys nothing.
- **λ → ∞:** s → 1/max(W, L), so cost per namespace-month is flat:

| W | Standard ceiling (L ≈ 26 ms) | Express ceiling (L ≈ 7 ms) |
|---|---|---|
| 0 | 38 PUT/s, **$505/mo** | 140 PUT/s, **$420/mo** (+ upload bytes) |
| 10 ms | 38 PUT/s, $505/mo | 100 PUT/s, $297/mo |
| 50 ms | 20 PUT/s, $263/mo | 20 PUT/s, $59/mo |
| 100 ms | 10 PUT/s, $131/mo | 10 PUT/s, $30/mo |
| 500 ms | 2 PUT/s, $26/mo | 2 PUT/s, $6/mo |
| 1 s | 1 PUT/s, $13/mo | 1 PUT/s, $3/mo |

- **The guarantee.** For W > 0, segments/s ≤ 1/W on any storage. This is the only bound that holds independently of the backend. With W = 0 the bound is 1/L_min. That makes W = 0 unsafe for cost on fast storage: the local harness with near-zero latency committed **1,000 segments/s at 1,000 ops/s**, one PUT per op.
- **The successor check.** Every `epoch_check_every` = N batches the owner also GETs `epoch/<e+1>` to see whether a successor has claimed the namespace. That is s/N GETs per second per busy namespace, priced at the GET price (`CostBreakdown::successor_checks`), about 8%/N of segment PUT cost on Standard and 3%/N on Express. The tables in §3 and §10 predate it and exclude it.
- **Many namespaces:** cost is additive. n busy namespaces cost n × the ceiling; nothing is shared between namespaces' commit paths.

**Cost per million ops, request part only:**

| λ (ops/s) | Std W=10 ms | Std W=50 ms | Std W=500 ms | Exp W=0 | Exp W=10 ms | Exp W=50 ms |
|---|---|---|---|---|---|---|
| 1 | $4.95 | $4.76 | $3.33 | $1.13 | $1.12 | $1.08 |
| 10 | $4.50 | $3.33 | $0.83 | $1.13 | $1.03 | $0.75 |
| 100 | $1.84 | $0.83 | $0.10 | $0.94 | $0.56 | $0.19 |
| 1,000 | $0.20 | $0.10 | $0.01 | $0.16 | $0.10 | $0.02 |
| 5,000 | $0.04 | $0.02 | $0.002 | $0.03 | $0.02 | $0.004 |

Express also charges upload bytes: $0.0032/GB × (b + h/k), about $0.0008 per million 200 B ops. That is negligible beside requests unless values are large, at about 256 KB per op.

**Against DynamoDB.** The break-even is k* = p_put / p_dynamo:

| | against 1 WRU per op ($0.625/M) | against transactional, 2 WRU ($1.25/M) |
|---|---|---|
| Standard | k* = 8 | k* = 4 |
| Express | k* = 1.8 | k* = 0.9 |

Reaching k = 8 on Standard needs λ·max(W, L) ≥ 7: λ ≥ 270 ops/s at the default W = 10 ms, λ ≥ 140 at W = 50 ms, and λ ≥ 14 at W = 500 ms. A CambiumDB op with several requirements is closer to a DynamoDB transaction, so the fair comparison is the right-hand column.

**Validation.** The model matches the real engine to within edge effects of deterministic arrivals (§12.1). The AWS bench rows match too: Standard at 1,000 ops/s and W = 50 ms predicts k = 51 against 52.9 measured; Express at 5,000 ops/s and W = 10 ms predicts 51 against 53.2.

**What the window buys and costs.** Each extra millisecond of W adds about 0.5 to 1 ms to mean ack latency. It divides PUT spend by (1 + λW) when W ≥ L, and caps it at 1/W. Raising W from 10 to 50 ms on Standard costs about 15 to 25 ms of p50 (measured 41 to 54-62 ms) and halves the ceiling, from $505 to $263/month. Raising it to 500 ms costs about 0.5 s and cuts the ceiling to $26.

## 4. Checkpoints

**Today (owner, slice 1).**
- A checkpoint is written after K = 1,000 segments or 256 MiB of log, whichever comes first.
- Each one costs 1 PUT of C bytes; the compactor in #9 adds a `List ckpt/` first, and with log retention on the GC pass that follows adds one PUT, its trim marker (§5.4).
- Nothing is ever deleted.
- C = 30·P + 20·N_out, and today N_out is the count of every op ever submitted.

```
checkpoints/s        f = max(s / K, s·(h + k·b) / 256 MiB)
bytes written/s      f · C
write amplification  WA = C / (K · (h + k·b))       (checkpoint bytes per log byte)
stored checkpoints   Σ C_i ; with C growing ~ 20·λ·t, this is ≈ f · 10·λ·t²   (quadratic)
```

**The runaway.** At 100 ops/s on Standard with W = 10 ms, s = 35.7, so f = one checkpoint per 28 s, or 3,084 a day. Every op adds 20 B (its outcome) and, for a new path, 30 B.

| age of namespace | C | encode time on the commit path | stored checkpoints, cumulative |
|---|---|---|---|
| 1 day | 0.18 GB | 0.6 s every 28 s | about 0.3 TB |
| 7 days | 1.2 GB | 4.3 s every 28 s | about 13 TB |
| 30 days | 5.2 GB | 18 s every 28 s | about 240 TB: **$5,500/mo Standard, $26,000/mo Express** |

The namespace stops working before the bill matters: by day 30 the owner spends most of its time encoding. #9 PR A moves encoding off the commit path and PR B caps N_out at λ × 7 days. That caps C at 1.2 GB at 100 ops/s, but the K trigger still writes **3.7 TB/day**, which is 114 TB a month and $2,600 of new storage a month on Standard, because retention is off by default.

**Limits of the K trigger.**
- WA grows without bound as C grows, because K fixes the log per checkpoint, not the ratio.
- As λ → 0, f → 0, but a namespace that grows its index slowly still rewrites the whole index every K segments.
- As P → ∞ at fixed load, WA → ∞.
- The tail on open is bounded by K segments, which is good, but that bound is bought with unbounded checkpoint bytes.

**Alternative: a ratio trigger with a cap.** Checkpoint when the uncheckpointed tail's bytes reach r·C, or when its segment count reaches K_max, whichever comes first:

```
f = max( s·(h + k·b) / (r·C),  s / K_max )
WA = (f · C) / (s·(h + k·b))  ≤  max(1/r,  C / (K_max·(h + k·b)))
tail on open ≤ min(r·C / (h + k·b), K_max) segments
```

- r bounds write amplification at 1/r. Total checkpoint bytes stay linear in log bytes, not quadratic in time.
- r also bounds the replay work on open to about r × the work of decoding the checkpoint.
- **K_max is needed because small segments make r·C a huge number of GETs.** With k = 1 (about 320 B segments) and C = 30 MB, r = 0.5 means 47,000 tail segments: 47,000 GETs (about $0.019 on Standard) and about 1,470 probe rounds of 20 ms, or 29 s, per open. A cap of K_max = 10,000 bounds that at about 6.3 s on Standard and 1.6 s on Express (§8).
- r is a "what is kept / how much is batched" knob only. It never affects safety, because a checkpoint is a pure function of the log.

| trigger | 100 ops/s, P = 100 k, Std W = 10 ms, N_out ≤ 360 k (1 h) | interval | WA | tail on open |
|---|---|---|---|---|
| K = 1,000 (today) | C = 10.2 MB | 28 s | 13× | ≤ 1,000 segments |
| r = 0.5, K_max = 10,000 | C = 10.2 MB | about 185 s (r binds; K_max would give 280 s) | 2× | about 6,600 segments |
| r = 1, K_max = 50,000 | C = 10.2 MB | about 370 s (r binds) | 1× | about 13,000 segments |

**Incremental checkpoints.** A delta checkpoint (only the paths and outcomes changed since the previous one, plus a full base every m deltas) cuts bytes written per checkpoint from C to about the tail's distinct keys. It is not worth it yet:
- the ratio trigger already bounds WA at 1/r;
- a delta chain costs m GETs and m decodes per open;
- every GC rule in #9 reasons about a single floor checkpoint.

**One part of the checkpoint is worth splitting out: the outcome set.** It is append-only and time-ordered, so its chunks never need rewriting. Writing each checkpoint's new outcomes as an immutable `ops/<segment>` chunk makes their write amplification 1 and lets expiry drop whole chunks (§6). Revisit general incremental checkpoints only if P exceeds about 10 million paths in one namespace.

**Without and with retention.**
- Without retention (the #9 default), stored checkpoint bytes are Σ C_i. That is O(t²) under the K trigger with a growing C, and O(log bytes / r) under the ratio trigger.
- With `keep_checkpoints = N`, stored checkpoint bytes are N·C.
- **Deleting old checkpoints loses no history.** The log remains, `state_at` below the oldest kept checkpoint can replay from `log/1`, and rule 2's witness only matters once log segments are deleted. Recommendation: checkpoint thinning (keep the newest N, default 2 or 3) should be **on by default and separate from log retention**, which deletes history and rightly stays opt-in. Thinning must still never delete the newest checkpoint. With log retention on there is no separate thinning: the GC pass deletes the checkpoints below its floor, after its trim marker (§5.4), so a checkpoint a reader needs is never thinned before the marker that explains its absence exists.

## 5. The compactor

### 5.1 Following the log: commit notices instead of a 1 s poll

The #9 spec has the compactor re-GET `log/<last + 1>` every `poll_us` = 1 s once it has caught up:

```
idle cost per namespace-month = (2.628e6 / poll_s) · p_get
  poll 1 s:     $1.05 Standard, $0.079 Express
  poll 60 s:    $0.0175 Standard
  poll 300 s:   $0.0035 Standard
  poll 3600 s:  $0.0003 Standard
```

With commit notices from the owner, the in-process engine already knows when slot s landed, so the compactor reads only slots that exist. Each committed segment is GET once by the compactor (one GET per PUT, so +8% on Standard, +3% on Express). A slow fallback poll, `fallback_poll_us`, covers notices lost to a crash or a separate process.
- Liveness only: a missed notice delays a checkpoint, never safety.
- The fallback interval bounds how stale a checkpoint can get when notices fail.
- **Better still, skip the GET.** The owner already holds the encoded segment bytes, so the notice could carry them (an `Arc<Bytes>`) when compactor and owner share a process. The compactor still verifies the CRC and the hash chain, so this trusts nothing new. Compactor GETs for following the log then cost 0 in the common case. The checkpoint's own requests remain: the read-back of each checkpoint, and for a transient build the previous checkpoint and the tail (§5.2 and the note under the §10 preset table). This keeps the compactor a separate state machine: the notice is an input it may use, and its fallback path is the poll.

### 5.2 Memory: resident (a) against transient (b)

Measured: index memory m_p = 207 B per path and m_o = 78 B per op id. A decoded `Checkpoint` struct is the same size again.

| | (a) resident second index | (b) transient build |
|---|---|---|
| memory | Σ over open namespaces of (207·P_i + 78·N_out,i); doubles the owner's | workers × (2 × the largest index + C_max) peak, 0 at rest |
| CPU per checkpoint | apply tail + `to_checkpoint` and encode: 0.20 µs/path + 0.07 µs/op id | GET C + decode and build 0.50 µs/path + 0.20 µs/op id + apply tail + encode: about 3.5× (a) |
| requests per checkpoint | 1 LIST + 1 PUT, + 1 read-back GET of C | 1 LIST + 1 PUT + 1 read-back GET of C, + 1 GET of the previous C and one GET per tail segment (Express: + C × $0.0006/GB) |
| example, 1 M paths | 207 MB resident for ever | 413 MB + 30 MB peak for 0.7 s, then 0 |

**At scale.** 10,000 open namespaces of 100,000 paths each means 10⁹ paths: (a) adds 207 GB of RAM. (b) with 2 workers peaks at 2 × (41 MB + 3 MB) = 88 MB. (a) uses less peak memory than (b) only when Σ M_i < workers × 2 × max M_i: with 2 workers, only when about 4 equal-sized namespaces or fewer are open.

**On price.** (a) costs M_i × p_mem per hour, and (b) costs f_i × P_i × 0.5 µs × p_cpu more per hour. The P_i cancel, so (a) is worth it when

```
f_i  >  m_p · p_mem / (t_decode · p_cpu)  ≈  (207e-9 GB · $0.005/GB-h) / (0.5e-6 s / 3600 · $0.04/vCPU-h)  ≈  185 checkpoints/hour
```

That is a checkpoint more often than about every 20 s. With the default K = 1,000, only a namespace committing more than 50 segments/s qualifies, which means Express at W ≤ 10 ms under heavy load. With the ratio trigger almost nothing qualifies. Memory is also a hard limit, not just a price: (a) makes the host's RAM a ceiling on how many namespaces it can hold open.

**Verdict.** Option (a) is fine for a handful of namespaces and for the demo. It does not scale: it doubles per-namespace memory to save CPU that is cheap at sane checkpoint rates. **Make (b) the default.** If a hybrid is wanted, do not make it a per-namespace "hot or cold" setting. Make it a **bounded LRU of compactor indexes**, `compactor_memory_bytes` (default 0, which is pure (b)):
- a namespace whose index is cached checkpoints in O(tail);
- a miss falls back to a transient build;
- the budget, not a classification, decides.

A hybrid is warranted only for Express latency-first deployments with a few very hot namespaces.

A third option exists but is not recommended now: (c) the compactor takes a copy-on-write snapshot of the owner's index (a persistent map). That costs only the changed entries. It couples the compactor to the owner's in-memory structure, which the #9 spec deliberately avoided so the compactor can move to another process, and persistent maps are slower on the commit path.

### 5.3 Worker pool and encode cap

The #9 spec's one dedicated thread is a pool of 1.
- A bounded pool of `compactor_workers` (default 1 or 2) with at most that many concurrent builds caps both CPU, at `workers` cores, and transient memory, at workers × 2 × the largest index.
- Queueing delay: with a 1 M-path namespace taking about 0.9 s per transient checkpoint (0.5 µs × 10⁶ decode + 0.2 µs × 10⁶ encode + GET), one worker sustains about 1 checkpoint/s across all namespaces.
- A backlog only delays checkpoints. That lengthens recovery tails up to the trigger's cap; it does not affect commits.

### 5.4 GC pass cost, with the user's replacement design

The design that was rejected decoded every retained checkpoint every pass: N_keep × (GET C + 0.5 µs·P). Its replacement:
- **Verify once at write.** The compactor decodes the bytes it encoded before it puts them, which is CPU only, and records the result.
- **A per-checkpoint summary object** holds the pin set (segment numbers with live inline entries, about 2 B each delta-encoded) and `epoch_starts`.
- **Per-segment refcounts** (live inline entries per segment) are maintained by the compactor as it applies segments: 16 B per segment that has a live entry. The pin set is then {segments with refcount > 0}.

Cost of one GC pass, as built (the request budget's `trim` rows pin it):

| step | requests | notes |
|---|---|---|
| list `sum/`, then `ckpt/` | 2 LIST | 1 page each, since GC deletes old checkpoints and summaries; the budget's `per-gc-pass-max 2` |
| read summaries this compactor does not hold | GETs, small, usually 0 | its own summaries are kept in memory from writing them; after a restart, about `keep_checkpoints` |
| put the trim marker `trim/<F>-<q>` | 1 PUT, empty body | before any delete, which waits until it is confirmed (retention spec section 3.6.3); $0.000005 on Standard, $0.0000011 on Express |
| delete log slots in [F_prev, F) minus pins and fences | DELETEs, free | `log/F` is kept (ruling R36); computed from known slot numbers, **no LIST needed** |
| delete blobs keyed to slots in (F_prev, F] not pinned | DELETEs, free | blob keys are slot-keyed and the pin set is in the summary: no LIST |
| delete checkpoints and summaries older than the floor | DELETEs, free | with log retention on there is no separate thinning; these are its deletes |
| delete the marker of each checkpoint deleted | 1 DELETE per deleted checkpoint, free | usually the previous floor's marker; a missing key is `Ok` |
| stray sweep, every `gc_sweep_every` passes | about 2 × Σ digits(F) LIST, plus ⌈keys ≤ F / 1,000⌉ further pages, plus 1 LIST `trim/` | one LIST per digit prefix of `1..=F`, for `log/` and for `blob/`; the budget's `per-gc-sweep` row measures 43.8 LISTs per sweeping pass in the `trim` budget run (every List of the pass); the `trim/` List is one page, since passes delete markers as they are superseded |

- **Steady-state passes need no `log/` LIST at all.** Strays (junk fences abandoned by rule 2) can only appear at slots that were already deleted, so they are rare and lie below the floor. Sweep them every `gc_sweep_every` passes (for example 100), or when a `CheckpointSkipped`/T27 notice suggests one.
- A sweep issues one LIST per digit prefix (Express has no `start-after`), about 2 × Σ digits(F), plus one `List trim/`: 43.8 measured in the budget run, roughly 2 × 9 × 20 = 360 at most. At $5 per million LISTs that is about $0.0002 to $0.002 per sweep, and a sweep runs once every 100 passes by default: negligible.
- It also pages through the keys it finds, about P·H_k/k + epochs keys. For example P = 1 M and k = 25 gives about 152,000 keys: 152 more pages, $0.00076 on Standard.
- On Standard, `start-after = log/<F_prev>` can bound a listing to the new range. On Express there is no `start-after` and no order, so narrow with digit prefixes of the 20-digit slot instead (`log/000000000000012…`). That works on both.
- **The first pass lists the whole history** in the #9 design: s × age keys. A month at 38 segments/s is 10⁸ keys: 10⁵ LISTs, $0.50, about 50 minutes serial. That is cheap but slow. The range-delete design avoids it: delete (0, F] by number in windows of `probe_window`, and DELETE is free.
- **LIST is not a cost driver.** At $5 per million pages of 1,000 keys it adds at most about N_keep/1,000 PUT-equivalents per segment. It matters only through latency on the first pass.

## 6. Retention and pinning

```
stored = N_keep · C                                   (checkpoints)
       + log retained window ≈ N_keep · interval · λ · b
       + pinned log ≈ P · H_k · b                     (uniform overwrites; H_k ≈ ln k + 0.577)
       + kept fences + epoch objects ≈ opens · (h + 26 B)
       + blobs: live blobs + blobs in the retained window
```

**Pinning.** A segment is deletable only when every inline value in it is dead.
- Under uniform random overwrites of P paths, the time for all k entries of a segment to die is the maximum of k exponentials. That gives P·H_k/k pinned segments, so **pinned bytes = H_k × live bytes**.
- Simulated with P = 10,000 (a throwaway Python model):

| k | pinned/live (simulated) | H_k |
|---|---|---|
| 1 | 1.00 | 1.00 |
| 10 | 2.93 | 2.93 |
| 25 | 3.82 | 3.82 |
| 100 | 5.15 | 5.19 |
| 500 | 6.85 | 6.79 |

- **Skewed workloads are worse.** Under Zipf(1) overwrites, 26% of segments stay pinned at k = 25 (pinned/live 10.5×) and 73% at k = 500 (29×), because cold keys pin their segments for ever.
- **Worst case:** every segment holds one value that is never overwritten, which is the norm for write-once keys such as message or event ids. Then pinned = all log, and log retention reclaims nothing. Only checkpoints are reclaimed.
- **Batching trades against pinning.** A larger k cuts PUT cost by k but raises pinned storage by about ln k. On Standard, a 7 GB-month of storage costs what 32,000 PUTs cost. For any namespace with sustained load, PUTs win and larger batches are right; pinning is a storage-bound concern, at its largest on Express ($0.11/GB-month).
- **The fix is relocation,** a #9 non-goal: copy live inline values out of a mostly-dead segment into a new one, which the owner logs. Until then, report `pinned_bytes / live_bytes` per pass (#9 already plans `pinned_bytes`) and treat a ratio well above H_k as the signal to build relocation.

**Storage growth without retention**, at 200 B values: log growth = λ · b · 2.628e6 per month. That is 66 GB/month at 100 ops/s, which is $1.52 per month on Standard and $7.30 on Express, *added each month*. Next to the checkpoint growth in §4 it is small. The log is not what makes "retention off" expensive; checkpoints are.

## 7. The op-id outcome set

PR B bounds it by time: ids older than `op_retention_ms` expire through a cutoff recorded in the log. The size is N_out = λ × T.

| λ | T = 10 min | T = 1 h | T = 1 day | T = 7 days (the #9 default) |
|---|---|---|---|---|
| 1/s | 12 KB ckpt, 47 KB RAM | 72 KB, 0.3 MB | 1.7 MB, 6.7 MB | 12 MB, 47 MB, 0.12 s decode |
| 10/s | 0.12 MB, 0.5 MB | 0.7 MB, 2.8 MB | 17 MB, 67 MB | 121 MB, 472 MB, 1.2 s |
| 100/s | 1.2 MB, 4.7 MB | 7.2 MB, 28 MB | 173 MB, 674 MB | **1.2 GB, 4.7 GB, 12 s** |
| 1,000/s | 12 MB, 47 MB | 72 MB, 281 MB | 1.7 GB, 6.7 GB | **12 GB, 47 GB, 121 s** |

The owner holds the set in RAM, (a) doubles it, the checkpoint carries it, and open decodes it. A time-only bound lets the busiest namespace dictate everyone's memory.

**Recommendations.**
1. Add **`max_outcomes`** beside `op_retention_ms`. The owner's cutoff becomes `max(prev, wall − retention, id time of the max_outcomes-th newest outcome)`. This only changes what is kept. The cutoff is still recorded in the log, monotone and replayed, so PR B's soundness argument is unchanged: an id older than the cutoff gets `Expired`, never a second application. Suggested default: 1 M (20 MB of checkpoint, 78 MB of RAM).
2. Shorten the default `op_retention_ms` from 7 days to 1 hour. Exactly-once protects retries, which happen in seconds to minutes. Seven days is an audit horizon, and the log already answers audit questions.
3. If long windows are a product need, move outcomes out of the checkpoint into append-only `ops/` chunks (WA 1). Then add a membership filter in RAM (about 1.2 B per id at 1% false positives) that GETs the chunk only on a hit. Memory would then be about 1/65 of today's per id.

## 8. Recovery and open

Measured counts per open (§12.3), for a tail of n segments:

```
requests = LIST epoch/ (⌈opens_ever / 1000⌉ pages) + GET epoch (the newest record; none on a first open) + PUT epoch
         + LIST ckpt/ (⌈N_ckpt / 1000⌉ pages) + GET ckpt (C bytes)
         + (n + 1) GET log  + probe_window GET misses (32)  + PUT fence
         + LIST trim/ (the fence witness, retention rule 2)
time     ≈ RTT_list + L_get + L + RTT_list + C / BW + 0.5 µs·P + 0.2 µs·N_out
           + ⌈(n + 32) / 32⌉ · L_get + replay(n) + L + RTT_list
```

- The failure witness (#9 PR 3, retention spec section 3.6.7) adds one `LIST trim/` only when a replay failure would close `Corrupt`: a stale owner reading another's junk fence in a GC hole, or a damaged log. It is not on any normal open's path and costs nothing in the table below.
- The fence witness (#9 PR 3) adds one LIST and one round trip to every open, after the fence lands: $0.000005 on Standard, $0.0000011 on Express, and one `RTT_list` (about 35 ms on Standard). It lists `trim/` (one page: markers are deleted as they are superseded). The measured counts and timings (§12.3) predate it; the cost table below includes it, and so does `cost_estimate`.
- The log retention setting check (retention spec section 3.6.11) adds one GET of the newest `epoch/` record, 26 B, to every open of an existing namespace: $0.0000004 on Standard, $0.00000003 on Express, and one `L_get` (about 20 to 30 ms on Standard, a few ms on Express) before the epoch claim. An open is then 3 LIST, 2 PUT and 135 GETs at a 100-segment tail. It moves no cell of the table below at its precision ($0.0000786 to $0.0000790 on Standard: 5 PUT-class requests at $5 per million and 135 GETs at $0.40 per million; the cell reads $0.000079); `cost_estimate` counts it. Each `epoch/` object is 26 B (it was 21).

- BW ≈ 90 MB/s on Standard and 145 MB/s on Express, from the AWS 1 M-path checkpoint GETs.
- **Check against the AWS cold-start table** (Standard, 1 M paths, 100-segment tail): 35 + 336 + 543 + ⌈133/32⌉ × 20 + 28 ≈ 1,040 ms against 1,079 measured. On Express the tail term predicts 5 × 5 = 25 ms; 25.0 ms was measured.

Cost per open:

| | Standard | Express |
|---|---|---|
| tail 100, C = 2.8 MB | $0.000079 | $0.000011 |
| tail 1,000 | $0.00044 | $0.000055 (+ C × $0.0006/GB) |

- **When opens matter.** An open costs about 15 segment PUTs at a 100-segment tail and 86 at a 1,000-segment tail on Standard. Opens become a top cost when they happen more often than about once per 100 commits: an open per request (serverless), a reopen per batch job, or crash loops. 1 open/s with a 1,000-segment tail is $1,140/month on Standard.
- **Opens leave permanent objects.** Each open writes `epoch/<e>` and a fence segment, and #9 never deletes either (kept fences and epochs). So `List epoch/` costs ⌈opens_ever/1,000⌉ pages and grows without bound: after 1 M opens every open lists 1,000 pages, $0.005 and about 30 s. Bounding this needs leases (#15). Until then, keep namespaces open rather than reopening them, and say so in the docs.
- **Recovery time against the trigger:** the tail term is ⌈(n_tail + 32)/32⌉ × L_get.
  - K = 1,000: ≤ 0.65 s on Standard, 0.17 s on Express;
  - K_max = 10,000: ≤ 6.3 s and 1.6 s;
  - K_max = 50,000: ≤ 31 s and 7.8 s.

  Raising `probe_window` to 128 divides these by 4 at the same request count and dollar cost, at the price of probe memory (`probe_bytes`). It should rise with K_max.

## 9. Reads, blobs and idle namespaces

**Reads (`api.rs`).**
- An inline value is a **ranged GET** of exactly its bytes (`fetch_for` gives `log/<seg>` plus a range), not the whole segment. A blob is a whole-object GET.
- The engine's content cache (256 MiB, shared by the engine's handles) is keyed by (key, range), so a hit costs nothing. Two values in one segment are two GETs.
- Measured: 100 inline reads gave 100 GETs (20,000 B); 10 blob reads gave 10 GETs; a second pass gave 0.

```
cost per read = (1 − hit) · (p_get + p_down · bytes)
  Standard: $0.40 per million misses
  Express:  $0.03 per million misses + $0.0006/GB: a 1 MB blob read costs 20× its request fee
```

- Ranged GETs are right: whole-segment GETs would cost up to 8 MiB of retrieval each on Express.
- Commits do not seed the cache, so the first read of a value just written always misses. Seeding the cache from the owner's committed bytes is a cheap latency and cost win for read-your-writes workloads.
- `state_at` costs one GET of C plus whole-segment GETs of the replayed tail.
- A read that meets a missing object or failed check lists `trim/` once (one page) to tell `Trimmed` from `Corrupt` by the largest trim marker (retention spec section 3.6.6). A `state_at` that fails also re-lists `ckpt/` once per attempt (at most 3) to look for a changed checkpoint set; if the set changed under every attempt it returns `Busy` after that one `trim/` List, and the caller's retry pays the read again. Only failing reads pay this, so it is not a cost driver.

**Blobs.** A value over `inline_threshold` (16 KiB) costs its own PUT, before the segment PUT and serial with it:
- an op with one 17 KiB value costs $5 per million in blob PUTs on Standard on top of its segment share, whatever the batching;
- it also adds one L to ack latency.

The threshold is a cost knob:
- Raising it to 256 KiB to 1 MiB removes those PUTs.
- Express upload bytes are the same either way.
- Reads stay ranged.
- The cost is bigger segments under the 8 MiB batch cap, and larger dead bytes when an inline value pins its segment.

**Slot-keyed blobs (#9 C.4) lose cross-batch dedup.** The loss is storage only: content-addressed puts were still PUT requests (answered `AlreadyExists`), so dedup never saved requests. Extra storage = bytes of identical content rewritten in different batches inside the retained window. With retention off it is never reclaimed, but it was never reclaimed before either. Accept it.

**Idle namespaces (per namespace-month).**

| design | requests | memory |
|---|---|---|
| owner open and idle (today) | **0** (measured: no requests in 5 s idle; no timers) | 207 B/path + 78 B/op id |
| + #9 compactor, 1 s poll | 2.6 M GETs: **$1.05 Std, $0.079 Express** | (a): × 2 |
| + notices and 300 s fallback poll | 8,760 GETs: $0.0035 Std | (b): 0 extra |
| namespace closed | 0 | 0 |
| storage of a closed 10 k-path namespace, keep 2 | — | about 0.6 MB checkpoints + log: about $0.00002 Std |

This scales linearly in n. With 10,000 idle open namespaces the 1 s poll costs $10,500/month on Standard, and option (a) holds two indexes each. An engine-level idle close (`idle_close_after`) costs one open (§8) per wake-up.

## 10. Knobs for deployers

**Safety never depends on any of these.** Each knob changes only how much is batched, what is kept or how often something is polled. "Exists" says whether the knob is in the code today.

| knob | unit | default | exists | trades | effect | safe range |
|---|---|---|---|---|---|---|
| `window_us` (W) | µs | 10,000 | yes (owner) | latency for PUT cost | k = 1 + λW; PUT/s ≤ 1/max(W, L); ack +≈ W | 0 on Express only with `max_put_rate`; 5 ms to 1 s |
| `max_put_rate` | segments/s per namespace | none | **new** | latency under load for a hard cost cap | freezes are at least max(L, 1/rate) apart, measured from the last freeze, so a lone op is not delayed; PUT/s ≤ 1/max(W, L, 1/rate); cost ≤ rate × p_put × 2.628e6 per month | 1 to 100 |
| `target_ops_per_segment` | ops | none | **new** | latency at low load for cost | adaptive W = clamp(k_target/λ̂, W, W_max): waits only when ops are arriving | 1 to 100, with W_max ≤ 1 s |
| `max_batch_bytes`, `max_batch_ops` | B, ops | 8 MiB, 10,000 | yes | segment size against put latency | caps k; rarely binds below 5,000 ops/s | as today |
| `inline_threshold` | B | 16 KiB | yes | blob PUTs and ack latency against segment size and pinned dead bytes | each value over it is +1 PUT and +L | 16 KiB to 1 MiB |
| `checkpoint_ratio` (r) | fraction | none | **new** (replaces the K trigger as primary) | recovery tail against checkpoint bytes | WA ≤ 1/r; tail ≤ r·C bytes | 0.25 to 2 |
| `checkpoint_max_segments` (K_max) | segments | 1,000 (as K) | yes, as K | recovery time against checkpoint rate | tail time ≤ ⌈K_max/32⌉ × L_get | 1,000 to 50,000 |
| `checkpoint_every_bytes` | B | 256 MiB | yes | | superseded by r | |
| `keep_checkpoints` (thinning) | count | none (retention off) | in #9, tied to log retention | storage against `state_at` speed and recovery fallback | stored = N·C | 2 to 5, **on by default and separate from log retention** |
| `retention` (log) | policy | off | in #9 | history horizon against storage | §6 | opt-in |
| `op_retention_ms` | ms | 7 days (#9) | in #9 | retry-dedup horizon against memory and checkpoint size | N_out = λ·T | 10 min to 1 day; suggest **1 h** |
| `max_outcomes` | count | none | **new** | same, bounded by count | N_out ≤ max; 20 B ckpt + 78 B RAM each | 10⁵ to 10⁷; suggest 10⁶ |
| `compactor_memory_bytes` | B | (a) unbounded in #9 | **new** | memory against checkpoint CPU | resident LRU; misses build transiently | 0 (pure b) up to RAM/4 |
| `compactor_workers` | threads | 1 (#9) | **new** | CPU and peak memory against checkpoint lag | peak RAM ≤ workers × (2·max index + C) | 1 to cores/2 |
| `fallback_poll_us` | µs | 1 s (`poll_us` in #9) | renamed | idle GETs against checkpoint staleness if notices fail | idle GETs/month = 2.628e6 / poll_s | 60 s to 1 h with notices; never 1 s at scale |
| `probe_window` / `probe_bytes` | count / B | 32 / 64 MiB | yes | open latency against memory | tail time ∝ 1/window; misses = window | 32 to 256 |
| `cache_bytes` | B | 256 MiB | yes (`with_cache_bytes`) | memory against read GETs | GETs = misses | workload-dependent |
| `idle_close_after` | s | none | **new** | memory of idle namespaces against open cost | 1 open (§8) per wake-up | ≥ 10 × the open time |
| `gc_sweep_every` | passes | every pass (#9) | **new** | stray-key latency against LIST cost | LIST ≈ 2 × Σ digits(F) + keys below F / 1,000 per sweep | 10 to 1,000 |

### Presets

Workload for the predictions: P = 100,000 live paths, 200 B values, Poisson arrivals, uniform overwrites, and retention plus thinning on. The figures are request cost; storage is under $0.05/month in every row at this P (log ≈ H_k × 25 MB live plus the retained window), so request cost dominates.

| preset | settings |
|---|---|
| **latency-first** | W = 10 ms on Standard, W = 0 with `max_put_rate` 140 on Express; K_max = 1,000; op window 1 h; compactor (a) within budget; fallback poll 60 s; keep 2 |
| **balanced** | W = 50 ms; r = 0.5 with K_max = 10,000; op window 1 h with `max_outcomes` 10⁶; compactor (b); fallback poll 300 s; keep 2 |
| **cost-first** | W = 500 ms (max 2 PUT/s); r = 1 with K_max = 50,000; op window 10 min; compactor (b); fallback poll 1 h; keep 1 |

Predicted request cost per namespace-month, with $ per million ops in brackets. The table predates the successor check (§3) and excludes it. Cells marked * were recomputed with the compactor's requests (note below the table):

| | λ = 1/s | λ = 100/s | λ = 1,000/s | ack p50 (approx.) | worst recovery tail |
|---|---|---|---|---|---|
| Standard, latency-first | $13.0 ($4.96) | $470 ($1.79) | $506 ($0.19) | 36 ms | 0.65 s |
| Standard, balanced | $13.5* ($5.15) | $237* ($0.90) | $279* ($0.11) | 60 to 75 ms | 6.3 s |
| Standard, cost-first | $9.5* ($3.60) | $28* ($0.11) | $29* ($0.011) | 0.3 to 0.5 s | 31 s |
| Express, latency-first | $3.0 ($1.14) | $245 ($0.93) | $453 ($0.17) | 8 ms | 0.17 s |
| Express, balanced | $2.8 ($1.08) | $50 ($0.19) | $68* ($0.026) | 35 to 58 ms | 1.6 s |
| Express, cost-first | $2.0 ($0.75) | $6.3 ($0.024) | $11.7* ($0.004) | 0.3 to 0.5 s | 7.8 s |

\* Corrected 2026-12-04 (`cost_estimate` in `crates/core/src/cost.rs` reproduces every cell within 5%; the trim marker added 2026-12-05, below). The first version of this table left out the compactor's requests, which the spec's design adds. A resident compactor (latency-first) reads each checkpoint back once after its put and follows the log from the commit notices' bytes. A transient one (balanced, cost-first) also GETs the previous checkpoint and every tail segment to build its index: two GETs of C per checkpoint plus one GET per segment (+8% on Standard, §5.1), with retrieval bytes on Express. Every compactor also polls once per fallback interval. Unmarked cells moved by less than 5% under this accounting and are left as first published. **Rounding.** A starred cell prints the total of its row in the term table below, rounded for print, and its bracket is that unrounded total divided by the month's ops (λ × 2.628 million), rounded the same way. An unstarred cell is exactly as first published: it was not recomputed, so its printed digits can differ from `cost_estimate`'s, which reproduces it within 5%. With log retention on (this table's workload), each checkpoint is followed by a GC pass that puts one trim marker (§5.4), so the "checkpoint PUT + LIST" term counts three PUT-class requests per checkpoint, not two: the term grows by half. One published cell changes: Express cost-first at 1,000/s, $11.62 to $11.67 (+0.4%), now $11.7 (was $11.6). The largest move is Standard cost-first at 1,000/s, $28.80 to $29.02 (+0.8%), which still reads $29; every other cell moves by under 0.3% and keeps its printed value. (The summary PUT and GC's `List sum/` and `List ckpt/` per pass are not in the term either; counting them would add about as much again.) The terms of the corrected cells, in $/month:

| cell | segment PUTs | upload bytes | checkpoint PUT + LIST + marker PUT | compactor GETs and polls | total |
|---|---|---|---|---|---|
| Standard, balanced, 1/s | 12.51 | 0 | 0.01 | 1.00 | 13.53 |
| Standard, balanced, 100/s | 219.00 | 0 | 0.20 | 17.53 | 236.74 |
| Standard, balanced, 1,000/s | 257.65 | 0 | 0.87 | 20.66 | 279.18 |
| Standard, cost-first, 1/s | 8.76 | 0 | 0.00 | 0.70 | 9.47 |
| Standard, cost-first, 100/s | 25.77 | 0 | 0.24 | 2.07 | 28.08 |
| Standard, cost-first, 1,000/s | 26.23 | 0 | 0.66 | 2.13 | 29.02 |
| Express, balanced, 1,000/s | 58.23 | 6.39 | 0.20 | 3.55 | 68.36 |
| Express, cost-first, 1,000/s | 5.93 | 4.24 | 0.15 | 1.35 | 11.67 |

- An idle open namespace adds $0.0175 (latency-first), $0.0035 (balanced) or $0.0003 (cost-first) per month on Standard, from the fallback poll.
- At λ = 1/s no preset gets far from one PUT per op. Only `target_ops_per_segment` with W_max ≥ 1 s moves that point, and it costs about a second of latency.
- **Express with batching is the cheapest per op** wherever its single-AZ durability is acceptable. It is not the "expensive fast tier": its PUTs are 4.4× cheaper than Standard's, and only its storage (4.8×) and per-byte fees are dearer.

## 11. Deployment traps

Each of these is outside the code, silent, and can cost more than the engine.

| trap | cost | what to do |
|---|---|---|
| **NAT gateway** on the path to S3 | about $0.045/GB processed (unverified) plus hourly. Commit bytes are small, but checkpoints are not: 75 MB every 26 s is about 250 GB/day, about $11/day | a **gateway VPC endpoint** for S3 (free) in the client's VPC; check that Express is reachable the same way in your region |
| **Bucket versioning** on a general-purpose bucket | every GC delete becomes a delete marker; old versions stay billed, so retention frees nothing; checkpoints accumulate as noncurrent versions | keep versioning off, or add a lifecycle rule expiring noncurrent versions after 1 day. Directory buckets have no versioning. |
| **CloudTrail S3 data events** | $0.10 per 100,000 events (unverified) = $1 per million requests: +20% on Standard PUTs, +88% on Express PUTs, 33× an Express GET | log management events only, or scope data events to a different prefix or bucket |
| **Cross-AZ client** with Express | Express is single-AZ: latency rises, so L rises, and the ceiling 1/max(W, L) falls, which lowers cost but loses the point of Express | run in the bucket's AZ; on Standard the AZ matters less |
| **Cross-region** client | about $0.02/GB transfer plus about 60 ms or more of L | never; one bucket per region |
| **Request-rate limits** | Standard: 3,500 PUT and 5,500 GET/s per partitioned prefix. One namespace makes at most 1/max(W, L) ≈ 38 PUT/s on Standard, far below. Many namespaces start in one partition under `ns/`: about 90 namespaces at the Standard ceiling reach 3,500/s, and S3 answers 503 SlowDown until it splits | 503 maps to `Transient`, so it is safe, only slow. To pre-spread, prefix the namespace key with 2 hex chars of its hash (a format change, free while there are no users). Directory buckets scale differently (unverified); measure. |
| **Lifecycle transitions** (IA, Glacier, Intelligent-Tiering) on `log/` | minimum durations and per-object fees on small objects; a GET of a transitioned segment fails | do not transition engine objects; the bucket is private storage the engine owns |
| **`List epoch/` growth** from open loops (§8) | grows by one key per open, for ever | keep namespaces open; leases (#15) |

## 12. Validation

All runs used at most 2 cores. No AWS was used; the AWS figures come from the 2026-12-02 measurements.

The harness was a throwaway Rust binary, not committed. It wrapped `MemoryStorage` with per-request sleeps (Standard-like: PUT 25 ms, GET and LIST 20 ms; Express-like: PUT 7 ms, GET and LIST 5 ms) and counted requests and bytes by kind and key prefix. It drove the real `Engine` with the bench's open-loop load: deterministic arrivals and 200 B puts, 8 s per cell. A counting global allocator measured memory, and the real encoder and decoder were timed. Tokio's timer adds about 1 ms per sleep, so the effective L was 26 ms and 8.3 ms.

### 12.1 Group commit: model against harness against AWS

Model column: deterministic-arrival form of §3 with the harness's L. AWS column: the 2026-12-02 bench.

| profile | λ | W ms | model k | harness k (seg/s) | AWS k (seg/s) |
|---|---|---|---|---|---|
| Std | 10 | 0, 10, 50 | 1 | 1.00 (10.0) | – |
| Std | 10 | 100 | 2 | 1.78 (5.6) | – |
| Std | 100 | 0 | 2.6 | 2.61 (38.4) | 2.7 (37.5) |
| Std | 100 | 50 | 6 | 5.84 (17.1) | 5.9 (16.8) |
| Std | 100 | 100 | 11 | 10.81 (9.2) | 10.9 (9.2) |
| Std | 1,000 | 10 | 26 | 26.2 (38.1) | 24.0 (41.5) |
| Std | 1,000 | 50 | 51 | 51.0 (19.6) | 52.9 (18.8) |
| Std | 5,000 | 0 | 130 | 134 (37.2) | 147 (34.0) |
| Std | 5,000 | 100 | 501 | 506 (9.9) | 505 (9.8) |
| Exp | 100 | 0 | 1 | 1.00 (100) | 1.0 (100) |
| Exp | 100 | 10 | 2 | 1.82 (55.0) | 1.9 (52.1) |
| Exp | 1,000 | 0 | 8.3 | 8.26 (121) | 7.0 (143) |
| Exp | 1,000 | 10 | 11 | 11.08 (90.2) | 11.0 (90.4) |
| Exp | 5,000 | 10 | 51 | 52.8 (94.8) | 53.2 (93.9) |
| Exp | 5,000 | 100 | 501 | 506 (9.9) | 502 (9.9) |
| no latency | 1,000 | 0 | 1 | 1.00 (**1,000**) | – |

- **Agreement** is within about 10% everywhere and within 3% at most points. The gaps are deterministic-arrival edge effects (λ = 10, W = 100 gives 1.78, not 2) and different L: AWS's Express L is about 7 ms against the harness's 8.3.
- **Request mix while serving** was exactly 1 log PUT per segment and nothing else, with no checkpoint because K was not reached in 8 s.
- **Bytes:** 6,663 B per segment at k = 26.3, about 252 B per 200 B op, and 320 B for a 1-op segment.
- **Ack latency** matched §3: for example Standard at 1,000/s and W = 100 ms gave p50 78 ms against W/2 + L = 76 ms.

### 12.2 Checkpoints and memory

| P paths | op ids | size | B/item | decode + build | encode | index RAM | transient peak |
|---|---|---|---|---|---|---|---|
| 10,000 | 0 | 0.29 MB | 28.6 | 0.62 µs/path | 0.15 µs | 207 B/path | 2 × index |
| 100,000 | 0 | 2.97 MB | 29.7 | 0.51 | 0.17 | 207 | 2 × index |
| 1,000,000 | 0 | 30.5 MB | 30.5 | 0.50 | 0.20 | 207 | 413 MB |
| 0 | 1,000,000 | 20.0 MB | 20.0 | 0.20 µs/id | 0.07 | 78 B/id | 2 × index |
| 100,000 | 1,000,000 | 23.0 MB | – | – | – | 99 MB | 198 MB |

- The size matches the AWS cold-start table: 0.28, 2.8 and 29.7 MB at 10 k, 100 k and 1 M paths.
- Decode plus build at 1 M paths took 0.50 s, against 0.54 s inside AWS's 0.55 s decode phase.
- A 20 s Express-profile run with K = 1,000 wrote exactly one checkpoint at segment 1,000, of 518 KB for about 11,000 paths and 11,000 outcomes. The model gives 30 × 11 k + 20 × 11 k = 550 KB.

### 12.3 Open, reads, idle

- **Open** (P = 100 k with a 100-segment tail, and P = 10 k with a 1,000-segment tail), per open:
  - LIST `epoch/` 1, PUT `epoch/` 1, LIST `ckpt/` 1, GET `ckpt/` 1;
  - GET `log/` n + 1 (then n + 2 on the second open, which reads the first open's fence);
  - GET misses: exactly 32 (`probe_window`);
  - PUT `log/` 1 (the fence).

  This matches §8 exactly.
- **Reads:** described in §9, matching exactly.
- **Idle:** an open owner issued 0 requests in 5 s after a commit.

### 12.4 Pinning

A Python model of segments and overwrites gave the §6 table: H_k matched to within 1% under uniform overwrites.

### Not validated, and why

- **Dollar figures** are counts times list prices; no bill was checked.
- **Anything with AWS latency under new settings.** The #9 compactor does not exist yet, and no AWS runs were allowed. That covers W = 500 ms on real S3, the ratio trigger, the compactor's poll and notice costs, the GC pass, transient builds, and recovery with K_max = 10,000 or 50,000. Their request counts follow from the code paths and #9's design, not from runs.
- **The simulator** was not used. It models latency profiles and could reproduce §12.1 deterministically, but it has no per-request counter export yet (see §13).
- **Prefix throttling, NAT, CloudTrail and versioning** come from AWS documentation, partly unverified as marked in §2.
- **Zipf pinning** and the compactor crossover depend on the workload and on EC2 prices assumed, not measured.

## 13. Tooling to add

- **A `cost-estimate` command: yes.** It should be a pure function in core, so it builds for wasm and the blog can embed it:
  - inputs: λ (or a λ profile), P, N_out, n namespaces with their idle fraction, value size, bucket type, every knob in §10, and the price table;
  - outputs: a monthly breakdown (commit PUTs, upload bytes, checkpoints, compactor GETs, opens, reads, storage by kind) plus ack latency and worst recovery time;
  - it is the formulas of this document. Keeping them in code next to the engine keeps them honest.
- **A CI request budget in the simulator.** Run a fixed, fault-free workload per preset (for example 10,000 ops at λ = 1,000 under the S3 Standard latency profile) and count requests by kind and prefix per 1,000 ops. Fail if a count exceeds its budget:
  - PUT `log/` ≤ 1.1 × 1000/k_model;
  - PUT `ckpt/` ≤ 1.1 × the trigger's prediction;
  - GET while caught up and idle = 0 with notices on;
  - LIST per GC pass ≤ 2 + sweep.

  The sim is deterministic per seed, so a golden file of counts works as well as a bound. This makes a cost regression, such as a 1 s poll, a missed batch or an extra LIST per commit, a test failure instead of a bill.
- **Engine metrics:** requests by kind and prefix, bytes up and down, segments/s, k, checkpoint bytes and interval, `pinned_bytes / live_bytes`, and outcome-set size. Without them a deployer cannot see any of §3 to §9.

## 14. What this suggests for the #9 revision

These are listed for discussion; nothing here changes the spec yet.

1. **PR A:**
   - commit notices with a slow fallback poll instead of the 1 s poll;
   - transient builds by default, with a bounded worker pool and a resident LRU budget;
   - the ratio trigger with K_max.
2. **PR B:**
   - a `max_outcomes` cap beside `op_retention_ms`;
   - a 1 h default window instead of 7 days.
3. **PR C:**
   - checkpoint thinning on by default, separate from log retention;
   - GC by computed slot ranges with no per-pass LIST, a per-checkpoint pin summary, and per-segment refcounts;
   - a periodic stray sweep;
   - blob keys recorded in the summary, so blob GC needs no LIST.
4. **Engine:** the cost knobs in §10 (`max_put_rate`, `target_ops_per_segment`, `idle_close_after`), request metrics, and cache seeding on commit.
5. **Later:**
   - relocation of live values (§6);
   - an op-outcome chunk store with a membership filter (§7);
   - bounding epochs and fences once leases exist (#15).
