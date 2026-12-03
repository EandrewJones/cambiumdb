# Engine measurements: S3 Standard and S3 Express One Zone, us-west-2

Date: 2026-12-02. Binary: `cambiumdb-demo` at branch `slice-1-hardening` (format v2, checkpoint fallback), built with `bench/aws/build-al2023.sh`. Scripts: `bench/aws/`. Spec: `docs/superpowers/specs/2026-11-30-slice-1-hardening-design.md` (#5).

This repeats the storage spike's M3 (group commit) and M4 (cold start) against the real engine, on the same instance type, AZ and bucket types. The spike measured raw object storage with a purpose-built harness (report [`2026-11-29-aws-us-west-2.md`](https://github.com/EandrewJones/cambiumdb/blob/spike/storage-measurements/docs/design/measurements/2026-11-29-aws-us-west-2.md) on the `spike/storage-measurements` branch); its numbers are quoted below for comparison.

## Read this first

- **One run, one instance, about 11 minutes.** Every bench cell is one 20 s run; every cold-start figure is the median of 3 opens. Nothing was repeated across hours or days, so tails (p99, max) describe this window only. S3 Standard tails in particular vary; re-measure before quoting them.
- **Best case for an in-region client**: the instance and both buckets were in usw2-az1. A client in another AZ pays extra on Standard and much more on Express (single-AZ).
- **Fresh, nearly empty buckets.** No prefix-scaling or long-lived Express session effects were exercised.
- **The engine and the spike measure overlapping but different things.** The bench ack includes the engine's whole commit path (group commit, encoding, the slot rule, the segment put); the spike's ack was a raw put. Cold start here includes the engine's epoch claim and fence write, which the spike did not have, and the engine's own checkpoint format (about 30 B per path instead of the spike's 66 B) and index build.
- **Correctness first**: the walkthrough, the storage conformance suite (`s3_aws_test`, storage crate) and the engine walkthrough test (`s3_aws_test`, engine crate) all passed on both buckets. Every command in the grid exited 0, and every cold-start repeat fetched exactly one checkpoint.

## Environment

| | |
|---|---|
| Instance | `c7i.large` (2 vCPU, Intel Xeon Platinum 8488C), AZ usw2-az1, default VPC subnet, public IP; Amazon Linux 2023 from the SSM public parameter `al2023-ami-kernel-default-x86_64` |
| Buckets | S3 Standard general-purpose bucket in us-west-2; S3 Express One Zone directory bucket in usw2-az1 (detected from its `--x-s3` suffix) |
| Credentials | EC2 instance role scoped to the two buckets (instance metadata, no keys) |
| Client | `cambiumdb-demo`, Rust 1.94.0, `object_store` 0.14.2, retries off, 10 s request timeout, default `OwnerConfig` (inline threshold 16 KiB, batch cap 8 MiB / 10,000 ops) |

## Commands

Per bucket (`bench/aws/userdata.sh`):

```
cambiumdb-demo walkthrough --backend s3:<bucket>
CAMBIUMDB_AWS_TEST_BUCKETS=<bucket> s3_aws_test_storage; ... s3_aws_test_engine
cambiumdb-demo bench --backend s3:<bucket> --rate {100,1000,5000} --secs 20 --window-ms {0,10,50,100}
cambiumdb-demo cold-start --backend s3:<bucket> --paths {10000,100000,1000000} --tail-segments 100 --tail-bytes 65536 --repeats 3
```

`bench` is one writer submitting 200 B puts open-loop at the offered rate, as in the spike's M3.

## M3: group commit (ack latency in ms)

### S3 Standard

| offered ops/s | W (ms) | ack p50 | ack p99 | ack max | achieved ops/s | segments/s | ops/segment | spike p50 / p99 |
|---|---|---|---|---|---|---|---|---|
| 100 | 0 | 41.1 | 67.0 | 94.5 | 100 | 37.5 | 2.7 | 37.9 / 76.2 |
| 100 | 10 | 41.5 | 73.0 | 106.4 | 100 | 37.2 | 2.7 | 42.5 / 69.3 |
| 100 | 50 | 53.8 | 89.9 | 131.2 | 100 | 16.8 | 5.9 | 64.9 / 113.9 |
| 100 | 100 | 78.3 | 133.4 | 153.9 | 100 | 9.2 | 10.9 | 87.5 / 152.1 |
| 1000 | 0 | 38.6 | 79.4 | 115.4 | 998 | 39.0 | 25.6 | 37.3 / 70.1 |
| 1000 | 10 | 36.6 | 67.6 | 92.0 | 998 | 41.5 | 24.0 | 44.0 / 83.2 |
| 1000 | 50 | 56.7 | 256.8 | 354.4 | 997 | 18.8 | 52.9 | 64.5 / 108.4 |
| 1000 | 100 | 80.9 | 132.3 | 164.7 | 998 | 9.9 | 100.5 | 88.1 / 152.7 |
| 5000 | 0 | 44.2 | 223.5 | 324.1 | 4990 | 34.0 | 146.6 | 38.7 / 232.4 |
| 5000 | 10 | 41.4 | 80.0 | 111.0 | 4987 | 37.2 | 134.2 | 42.0 / 69.9 |
| 5000 | 50 | 61.7 | 132.7 | 175.5 | 4992 | 19.2 | 260.4 | 68.0 / 125.1 |
| 5000 | 100 | 93.3 | 208.6 | 302.3 | 4971 | 9.8 | 505.1 | 96.5 / 168.7 |

### S3 Express One Zone

| offered ops/s | W (ms) | ack p50 | ack p99 | ack max | achieved ops/s | segments/s | ops/segment | spike p50 / p99 |
|---|---|---|---|---|---|---|---|---|
| 100 | 0 | 7.9 | 9.3 | 13.3 | 100 | 100.0 | 1.0 | 8.9 / 11.5 |
| 100 | 10 | 17.8 | 20.9 | 24.3 | 100 | 52.1 | 1.9 | 18.7 / 27.9 |
| 100 | 50 | 37.9 | 60.6 | 73.1 | 100 | 17.0 | 5.9 | 38.5 / 67.3 |
| 100 | 100 | 59.1 | 110.5 | 113.3 | 100 | 9.2 | 10.8 | 60.4 / 116.7 |
| 1000 | 0 | 11.7 | 16.1 | 25.1 | 1000 | 142.8 | 7.0 | 11.2 / 15.5 |
| 1000 | 10 | 13.7 | 19.5 | 27.8 | 999 | 90.4 | 11.0 | 16.8 / 26.8 |
| 1000 | 50 | 33.8 | 58.9 | 67.2 | 999 | 19.6 | 50.9 | 37.2 / 66.3 |
| 1000 | 100 | 59.4 | 108.9 | 118.3 | 999 | 9.9 | 100.5 | 62.7 / 116.1 |
| 5000 | 0 | 11.7 | 16.9 | 51.8 | 4997 | 138.2 | 36.2 | 11.2 / 15.7 |
| 5000 | 10 | 14.1 | 20.0 | 42.1 | 4997 | 93.9 | 53.2 | 17.2 / 27.4 |
| 5000 | 50 | 35.3 | 60.4 | 67.2 | 4996 | 19.7 | 253.8 | 37.2 / 66.2 |
| 5000 | 100 | 61.8 | 111.4 | 139.2 | 4982 | 9.9 | 502.5 | 63.5 / 117.6 |

Headline at 1000 ops/s, W = 10 ms (ack p50 / p99, ms):

| | spike (raw puts) | engine |
|---|---|---|
| S3 Standard | 44.0 / 83.2 | 36.6 / 67.6 |
| S3 Express | 16.8 / 26.8 | 13.7 / 19.5 |

Interpretation:
- **The engine adds no measurable cost over raw puts.** In every cell its ack p50 is within a few ms of the spike's, and usually below it. "Ack latency is about the window plus one segment put" holds: about 24 ms per put on Standard, about 7 ms on Express.
- **The engine is a little faster at W = 10 ms than the spike's harness.** It batches 11 to 24 ops per segment where the spike's window logic gave 18 to 37. So it sends segments more often (Express: 90 segments/s against the spike's 54). This is a difference in batching policy between the two windowing implementations, not in storage; the exact cause was not investigated.
- **The single-owner commit chain sets the same ceiling as the spike**: about 38 to 42 segments/s on Standard at W = 0 and about 140/s on Express.
- **Throughput was never the limit.** Every cell achieved at least 99.4% of the offered rate, up to 5000 ops/s on both buckets.
- **Standard's tails are noisy, as the spike warned.** One cell (1000 ops/s, W = 50 ms) had p99 257 ms against the spike's 108 ms, while its neighbours matched the spike. This was one 20 s window; treat Standard p99 as roughly 70 to 260 ms until it is re-measured over time. W = 0 at 5000 ops/s again shows the queued-batch tail (p99 224 ms, as in the spike's 232 ms), and W = 10 ms again fixes it (p99 80 ms).
- **Express is tight end to end**: p99 within 2 to 6 ms of p50 at W ≤ 10 ms.

## M4: cold start (median of 3 opens; fresh engine and empty content cache per open)

Setup: P paths in one checkpoint, then a tail of 100 segments of about 64 KiB each (16 KiB inline puts). Every open reads 101 to 103 tail segments: the tail, plus the tail writer's fence, plus one fence from each earlier open. Phase times come from the driver.
- **ckpt list+get** is the List of `ckpt/` plus the checkpoint Get.
- **ckpt decode** is time inside the owner: checkpoint decode plus index build.
- **probe_tail** is the windowed parallel Gets of the tail (32 in flight), with the tail replayed in order.

| backend | P | checkpoint size | claim_epoch | ckpt list+get | ckpt decode | probe_tail | write_fence | open total | spike total |
|---|---|---|---|---|---|---|---|---|---|
| Standard | 10,000 | 0.28 MB | 33.2 | 42.2 | 4.0 | 121.2 | 26.7 | **229** | 265 |
| Standard | 100,000 | 2.8 MB | 36.8 | 48.6 | 33.7 | 107.7 | 27.4 | **273** | 324 |
| Standard | 1,000,000 | 29.7 MB | 34.7 | 336.0 | 543.0 | 115.0 | 27.6 | **1079** | 1090 |
| Express | 10,000 | 0.28 MB | 11.7 | 8.1 | 4.0 | 24.7 | 6.9 | **68** | 93 |
| Express | 100,000 | 2.8 MB | 12.0 | 19.7 | 37.4 | 24.9 | 6.8 | **109** | 135 |
| Express | 1,000,000 | 29.7 MB | 14.8 | 205.5 | 552.4 | 25.0 | 7.1 | **799** | 721 |

All times are in ms. Phase cells are medians per column, so they need not add up to the median total.

Interpretation:
- **Cold start is O(checkpoint) plus O(tail), as designed.** At 1M paths it was about 1.1 s on Standard and 0.8 s on Express, close to the spike's 1.09 s and 0.72 s.
- **The engine's checkpoint is less than half the spike's encoding** (29.7 MB against 66 MB at 1M paths). The Get is correspondingly faster: 336 ms against 693 ms on Standard, and 206 ms against 488 ms on Express.
- **Decode and index build are now the largest single cost at 1M paths**: about 0.55 s, against the spike's 0.17 s HashMap decode. That is about 0.55 µs per path to deserialize and build the ordered index, including the exactly-once outcome map. On Express this alone makes the engine slower than the spike at 1M paths. It is the first thing to optimise if cold start at this size matters; the checkpoint layout from #9 is the natural place.
- **The tail costs less than in the spike**: 115 ms against 229 ms on Standard, and 25 ms against 70 ms on Express. The probe keeps 32 Gets in flight where the spike used 16, and it doesn't need a List.
- **Fixed per-open costs** are an epoch claim (a List plus a conditional put) and a fence put. That is about 60 ms on Standard and 20 ms on Express, the floor for opening a small namespace.
- **Seeding speed** is not part of the measurement: 1M paths took 39 s on Standard and 20 s on Express in batches of 1000 puts.

## What this changes

- The README makes no latency claims, so nothing there changes.
- The design's latency figures hold for the engine. At W = 10 ms the ack is about 15 ms p50 / 20 ms p99 on Express and about 37 / 70 ms on Standard, at 1000 ops/s. Cold start is under 0.3 s up to 100k paths on either bucket type.
- Follow-up candidate: checkpoint decode and index build at 1M paths (0.55 s).
