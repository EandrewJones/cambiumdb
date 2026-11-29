# Storage measurements: SeaweedFS 4.55 on one local machine

Date: 2026-11-29. Harness: `spikes/storage-bench/` (see its README). Raw JSON: `raw/`.
Design under test: `../2026-11-29-storage-architecture-comparison.md` sections 5, 10, 11.

## Read this first

**Local docker on one machine has no network hop and no real durability path. Treat every number below as a lower bound on the backend's own cost, not a deployment figure.** The 1-6 ms PUTs here say nothing about S3 Standard (50-100 ms assumed) or a networked on-prem cluster. What this run *can* tell us is: whether SeaweedFS enforces conditional PUTs, whether create-only is atomic under contention, how it behaves under contention (its own latency pathologies), how much of the cold-start cost is CPU/decode rather than network, and the shape of the group-commit trade-off. Further caveats:

- The machine was not idle (browser and editor running); this is a developer laptop, not a quiet benchmark host.
- SeaweedFS ran as a single `weed server` (master + volume + filer + S3 gateway in one process), single volume, no replication, in a docker named volume on ext4/NVMe. Whether it fsyncs on each write was not verified.
- One client process on the same host competes for the same CPU.
- Server page cache is warm for all GETs; SDK retries are disabled; requests go over keep-alive connections.

## Environment

| | |
|---|---|
| CPU | Intel Core Ultra 5 125H, 18 logical CPUs, up to 4.5 GHz |
| RAM | 30 GB |
| Disk | NVMe (`nvme0n1`), LVM, ext4 root; docker volume `s3-data` on it |
| OS | Pop!_OS 22.04, kernel 7.2.15-76070215-generic |
| Docker | 29.10.1 |
| SeaweedFS | `chrislusf/seaweedfs:4.55` (`weed version`: 4.55 a98c9e271 linux amd64), compose service `s3`: `server -s3 -dir=/data -ip.bind=0.0.0.0`, single node, port 8333 |
| Client | Rust 1.94.0, `aws-sdk-s3` 1.131.0 (Cargo.lock from main crate), SDK retries disabled, path-style, creds `dev/dev` |

## Commands

```
docker compose up -d s3 s3-init
cd spikes/storage-bench && cargo build --release
B=./target/release/storage-bench; R=../../docs/design/measurements/raw
$B --out $R/check.json check
$B --out $R/m1.json m1                                   # n=300, warmup=30, sizes 4 KiB/256 KiB/4 MiB
$B --out $R/m3.json m3                                   # rates 100,1000,5000 x windows 0,10,50,100 ms, 20 s, 200 B ops
$B --out $R/m4.json m4                                   # P=10k,100k,1M; 100 x 64 KiB tail; concurrency 16; 3 repeats
$B --run-id k2 --out $R/m2-k2.json m2 --k 2
$B --run-id k4 --out $R/m2-k4.json m2 --k 4
$B --run-id k8 --out $R/m2-k8.json m2 --k 8 --lanes 4    # 4 keys raced at once, see M2 notes
docker compose down -v
```

`check` result: SeaweedFS 4.55 enforces both preconditions. A second `If-None-Match: *` on an existing key returns 412; `If-Match` with a wrong ETag returns 412; the right ETag succeeds.

## M1: PUT and GET latency (ms; n=300 each after 30 warm-up; 0 errors)

| size | operation | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| 4 KiB | PUT unconditional | 1.35 | 1.60 | 1.71 | 1.88 |
| 4 KiB | PUT `If-None-Match: *` (new key) | 1.55 | 1.86 | 1.94 | 2.50 |
| 4 KiB | PUT `If-Match` (existing ETag) | 1.73 | 2.03 | 2.17 | 2.51 |
| 4 KiB | GET | 0.81 | 1.03 | 1.16 | 1.38 |
| 256 KiB | PUT unconditional | 4.08 | 5.08 | 6.08 | 7.40 |
| 256 KiB | PUT `If-None-Match: *` | 4.22 | 5.45 | 6.45 | 8.73 |
| 256 KiB | PUT `If-Match` | 4.29 | 5.44 | 5.66 | 5.71 |
| 256 KiB | GET | 1.26 | 1.58 | 1.70 | 3.03 |
| 4 MiB | PUT unconditional | 36.07 | 43.74 | 48.24 | 54.56 |
| 4 MiB | PUT `If-None-Match: *` | 37.47 | 46.51 | 48.70 | 69.68 |
| 4 MiB | PUT `If-Match` | 36.77 | 49.10 | 56.39 | 65.28 |
| 4 MiB | GET | 5.28 | 6.24 | 6.66 | 7.14 |

Interpretation:
- Conditional PUTs cost about 0.2-0.4 ms over unconditional at 4 KiB (roughly 15-25%) and nothing clearly measurable at 256 KiB or 4 MiB. The `If-None-Match`/`If-Match` machinery is not a meaningful cost on SeaweedFS; size dominates.
- Backend floor for a small segment is about 1.5 ms. Against the doc's assumptions this is 30-60x below S3 Standard (50-100 ms) and 3-10x below the low-latency profile (5-20 ms). The doc's "5-20 ms on MinIO-class on-prem" is a network + disk number that this run cannot confirm or refute.
- 4 MiB PUT is about 110 MB/s through the S3 gateway on this box; GET about 800 MB/s.
- The ~15 CAS/s per-object assumption (about 65 ms per serialized commit) is not reproduced: a serialized chain of `If-Match` PUTs on one object ran at 1.7 ms each (about 580/s for 4 KiB). That ceiling is a property of S3's latency, not of the conditional-write mechanism.

## M2: create-only contention and atomicity

K writers, each its own tokio task and its own client, released together by a barrier to PUT `seg/<20-digit seq>` with `If-None-Match: *` and a body carrying a writer token. After each round the key was read back and its token compared to the claimed winner. 200 keys per K.

| K | keys | keys with 0 or >1 winners, wrong token, or non-412 failure | winner p50 / p99 / max (ms) | loser p50 / p95 / p99 / max (ms) | loser requests (all 412) |
|---|---|---|---|---|---|
| 2 | 200 | **0** | 1.5 / 2.2 / 3.8 | 2.1 / 2.4 / 3.0 / 4.8 | 200 |
| 4 | 200 | **0** | 3.6 / 6.0 / 6.2 | 1006.8 / 2009.3 / 2010.5 / 2012.8 | 600 |
| 8 | 200 (4 keys in flight) | **0** | 3.1 / 6.5 / 8.0 | 3006.6 / 6011.2 / 6012.7 / 6014.2 | 1400 |

Interpretation:
- **No atomicity violation found.** In 600 contended keys (200 each at K=2, 4, 8), every key had exactly one winner, the stored token matched that winner, and no request failed with anything other than 412. This is evidence, not proof (single node, one run), but it answers the question for this version: SeaweedFS 4.55 conditional create is atomic under concurrent racing on one node.
- **Losers are slow, and the slowness is quantized and grows with K.** Loser latency clusters at whole multiples of 1.000 s: K=4 losers return at about 1 to 2 s; K=8 at about 1 to 6 s (median 3 s). This is consistent with the server serializing contenders behind a lock with a 1 s retry/poll interval, so the n-th loser waits about n-1 seconds (this is inferred from the latency pattern, not from reading SeaweedFS source). K=2 losers were fast (about 2 ms), so the stall appears only with 3 or more simultaneous contenders. The reported 1-5 s loser latency is reproduced.
- **Winners are unaffected** (1.5-8 ms), so the winner's commit path stays fast even while losers stall.
- K=8 was run with 4 keys raced concurrently (`--lanes 4`) to fit the time budget (K=4 sequential already took 381 s). If SeaweedFS's lock is global rather than per key, the K=8 loser latencies could be inflated by the lanes; a `--lanes 1` run was not done. Treat the K=8 loser figures as an upper estimate.
- Design impact (section 5 fence): realistic failover has 2 contenders (zombie plus successor), which is the fast case here. But anything that waits synchronously on a loser's response needs a timeout well above 6 s on SeaweedFS, and the ambiguous-commit path (GET and compare token) must not assume a quick 412.

## M3: group commit (one owner, open-loop load, 200 B ops, 20 s per cell, segment PUT create-only)

Window semantics: the owner waits for at least one pending op, sleeps W ms, drains everything pending into one segment, does one create-only PUT, acks all ops in it, repeats. W=0 means commit immediately after the previous PUT completes. Ack latency is measured from each op's scheduled submit time. No cell had unacknowledged ops or PUT errors.

| offered ops/s | W (ms) | ack p50 (ms) | ack p99 (ms) | ack max (ms) | achieved ops/s | segments/s | mean ops/segment | segment PUT p50 (ms) |
|---|---|---|---|---|---|---|---|---|
| 100 | 0 | 4.1 | 6.2 | 8.4 | 100 | 100.0 | 1.0 | 2.6 |
| 100 | 10 | 14.5 | 20.6 | 23.2 | 100 | 51.8 | 1.9 | 3.3 |
| 100 | 50 | 35.3 | 60.1 | 65.6 | 100 | 16.9 | 5.9 | 4.4 |
| 100 | 100 | 57.7 | 109.8 | 114.6 | 100 | 9.2 | 10.9 | 4.7 |
| 1000 | 0 | 3.1 | 6.5 | 10.5 | 1000 | 565.1 | 1.8 | 1.7 |
| 1000 | 10 | 10.2 | 18.5 | 22.1 | 999 | 70.6 | 14.2 | 3.0 |
| 1000 | 50 | 32.5 | 60.6 | 64.8 | 998 | 18.1 | 55.4 | 4.2 |
| 1000 | 100 | 58.6 | 110.8 | 116.5 | 997 | 9.4 | 105.8 | 4.9 |
| 5000 | 0 | 2.7 | 4.7 | 9.6 | 4999 | 611.5 | 8.2 | 1.6 |
| 5000 | 10 | 10.7 | 19.2 | 23.5 | 4998 | 69.3 | 72.2 | 3.3 |
| 5000 | 50 | 33.5 | 62.1 | 67.2 | 4998 | 17.8 | 280.9 | 5.0 |
| 5000 | 100 | 60.3 | 113.5 | 118.6 | 4998 | 9.3 | 534.8 | 6.3 |

Interpretation:
- Ack latency is approximately the window plus one PUT: p99 is about `W + PUT p99 + timer slack`; p50 is lower than that when W is large because ops arriving mid-window wait less than the full window. The section 5 model ("batch window + one S3 PUT") holds; here the PUT term is 2-6 ms.
- Throughput was never the limit: 5000 ops/s was absorbed at every window, including W=0 at about 610 segments/s. The doc's "~15 commits/s on S3 Standard" ceiling comes from S3 PUT latency and is not exercised here. That is what the AWS rerun must answer: with a 60 ms PUT, W=0 would cap near 16 segments/s and batching would be doing all the work (at 5000 ops/s, about 300 ops/segment).
- Batching works as designed: at 1000 ops/s, W=100 gives about 106 ops per segment and 9.4 segments/s at about 59 ms p50 ack latency, versus 565 segments/s at W=0 (565 objects/s of PUT requests and storage for roughly 3 ms better latency).
- Larger segments cost more PUT time, but only modestly here (535 ops, about 107 KB: 6.3 ms vs 1.6 ms).

## M4: cold start (medians of 3 repeats; fresh client per repeat; server page cache warm)

Checkpoint encoding: entries of `u16 path_len, path (40 B), u64 version, 16 B location` = 66 B per entry, decoded into an in-memory `HashMap<String, (u64, [u8;16])>`. Tail: 100 segments of 64 KiB (about 327 ops each, 32,700 ops), listed, fetched with concurrency 16, then replayed in order into the index.

| P | checkpoint size | checkpoint GET (ms) | decode (ms) | checkpoint total | tail list (ms) | tail GET (ms) | replay (ms) | tail total | cold start total |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 0.66 MB | 4.0 | 1.1 | 4.8 | 3.2 | 22.7 | 2.9 | 30 | 35 |
| 100,000 | 6.6 MB | 19.5 | 6.5 | 26 | 3.5 | 20.9 | 8.7 | 36 | 60 |
| 1,000,000 | 66 MB | 103.8 | 142.9 | 246 | 7.9 | 24.2 | 10.7 | 42 | 288 |

(Per-component cells are the middle repeat's values; the totals are medians. Per-run values are in `raw/m4.json`.)

Interpretation:
- At 1M entries the checkpoint dominates cold start (about 250 of 290 ms), and **decode is larger than the GET** (143 vs 104 ms). Locally the GET is memory-speed; over a real network 66 MB adds roughly 0.1-0.7 s depending on bandwidth, and a single-stream GET of that size from S3 Standard is plausibly 0.5-1 s. Cold start at 1M paths is therefore plausibly 1-2 s on S3 (an estimate, not measured), fine for a seconds-scale failover budget but not free. Range-parallel GETs or prefix-sharded checkpoints would cut it.
- Decode cost is CPU-bound allocation (one `String` per entry) and would shrink with an arena or sorted-array index; it is a property of this naive harness decoder, not of the design.
- The 100-segment tail is cheap here (30-42 ms) because 16 parallel GETs of 64 KiB cost about 1-2 ms each locally. At about 50 ms per S3 Standard GET, 7 waves of 16 would be about 0.35-0.5 s plus the list call (estimate).
- Replaying 32.7k ops took 3-11 ms; checkpoint cadence should be driven by tail GET latency and checkpoint write cost, not replay CPU.

## What changes in the design doc

| doc assumption | this run |
|---|---|
| Conditional PUT may cost materially more than unconditional | Not on SeaweedFS: +0.2-0.4 ms at 4 KiB, none measurable at larger sizes |
| Create-only is atomic under concurrent writers (the probe must test it) | Held: 0 violations in 200 keys each at K=2, 4, 8 |
| SeaweedFS losers are slow | Confirmed, and not a flat 1-5 s: whole-second quantized, grows with K, absent at K=2 |
| Commit latency = window + one PUT | Confirmed with PUT = 2-6 ms here; real backends must supply their own PUT term |
| About 15 commits/s per namespace on S3 Standard, 5-20 ms on-prem | Not testable locally. Local ceiling is about 600 segments/s |
| Cold start is checkpoint load plus tail replay | Confirmed; at 1M paths decode CPU is as large as the transfer and worth designing for |

## Not measured / follow-ups

- Real network and a real S3 profile (Standard, Express). The AWS run is one command per measurement (README); it was deliberately not run.
- M2 K=8 with `--lanes 1`, and contention at larger K, to separate per-key from global lock effects.
- Whether SeaweedFS fsyncs before acknowledging; durability was not tested (no kill/restart test).
- Multi-node SeaweedFS (volume replication), which would add real write-path cost.
