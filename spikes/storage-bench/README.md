# storage-bench

Measurement spike for the log-on-object-storage design
(`docs/design/2026-11-29-storage-architecture-comparison.md`, sections 5, 10, 11).
Standalone Cargo package: it is not part of the main crate's build or tests.
`Cargo.lock` is copied from the main crate to pin `aws-sdk-s3` to a version that builds on rustc 1.94.0.

## Build

    cd spikes/storage-bench && cargo build --release

## Backend (SeaweedFS via docker compose)

    docker compose up -d s3 s3-init     # from the repo root; bucket `grovefs`, creds dev/dev
    docker compose down -v              # tear down

## Connection flags

Global flags go **before** the subcommand. Each has an env-var form.

| flag | env | default |
|---|---|---|
| `--endpoint` | `BENCH_ENDPOINT` | `http://localhost:8333` (empty string = real AWS endpoint) |
| `--region` | `BENCH_REGION` | `us-east-1` |
| `--bucket` | `BENCH_BUCKET` | `grovefs` |
| `--aws-profile` | `BENCH_AWS_PROFILE` | none (static keys used) |
| `--access-key`/`--secret-key` | `BENCH_ACCESS_KEY`/`BENCH_SECRET_KEY` | `dev`/`dev` |
| `--path-style` | `BENCH_PATH_STYLE` | `true` (ignored when endpoint is empty) |
| `--run-id` | | unix time; prefixes all keys so runs never collide |
| `--out` | | also write the JSON result to this file |

Retries are disabled in the SDK so latencies are the backend's, not the retry loop's.

## Subcommands

    B=./target/release/storage-bench
    $B check                       # are If-None-Match / If-Match enforced at all?
    $B --out m1.json m1            # M1: PUT (unconditional / If-None-Match / If-Match) + GET, 4 KiB/256 KiB/4 MiB, n=300 after 30 warm-up
    $B --out m2.json m2 --k 2,4,8 --keys 200 --lanes 1
                                   # M2: K racing writers per key, verify exactly one winner by GET + token
    $B --out m3.json m3 --rates 100,1000,5000 --windows-ms 0,10,50,100 --secs 20
                                   # M3: group commit, open-loop load, one owner, create-only segments
    $B --out m4.json m4 --p 10000,100000,1000000 --tail-segments 100 --segment-bytes 65536 --concurrency 16 --repeats 3
                                   # M4: checkpoint GET+decode, tail list+GET+replay

`--lanes N` in M2 races N different keys at once (N independent groups of K writers). It exists because
SeaweedFS losers can take seconds, which makes K=8 x 200 keys serial very slow. `--lanes 1` is strictly sequential.

Keys written: `check/`, `m1/`, `seg/`, `m4/` under the bucket. The bench never deletes anything; use a scratch bucket
(or `docker compose down -v`).

## Future AWS run (do not run without deciding which account/bucket to use)

    $B --endpoint "" --region us-east-1 --bucket <scratch-bucket> --aws-profile <profile> --path-style false \
       --out raw/aws-m1.json m1

and likewise for `m2`, `m3`, `m4`. For S3 Express One Zone use the directory bucket name and its region;
for a latency-representative result run from an instance in the same AZ as the bucket.
