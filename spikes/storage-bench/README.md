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

## AWS run (S3 Standard and S3 Express One Zone)

Results: `docs/design/measurements/2026-11-29-aws-us-west-2.md`. Scripts: `aws/build-al2023.sh` (build in an
`amazonlinux:2023` container so the glibc matches the instance) and `aws/userdata.sh` (runs check, M1-M4 against both buckets
from EC2 user-data, uploads results to the general bucket, then shuts down; bucket names are baked in for that run).

    $B --endpoint "" --region us-west-2 --bucket <bucket> --path-style false --out raw/aws-m1.json m1

With `--endpoint ""` and no `--aws-profile` the harness uses the default AWS credential chain (instance role, env vars).
Static `dev`/`dev` keys are used only when a custom endpoint is given; an earlier version used them against real AWS and got 403s.

Directory-bucket (S3 Express One Zone) notes:

- The bucket name is `<name>--<az-id>--x-s3` (for example `--usw2-az1--x-s3`); pass it as `--bucket` unchanged. Region must be the bucket's region.
- Session auth (`CreateSession`) is handled by `aws-sdk-s3` 1.131 automatically; no harness changes were needed. The IAM role needs
  `s3express:CreateSession` on the bucket ARN (`arn:aws:s3express:<region>:<acct>:bucket/<name>`) as well as the `s3:*` object actions.
- Create with `aws s3api create-bucket --bucket <name> --region <r> --create-bucket-configuration 'Location={Type=AvailabilityZone,Name=<az-id>},Bucket={DataRedundancy=SingleAvailabilityZone,Type=Directory}'`.
  Delete with `aws s3 rm s3://<name> --recursive` then `aws s3api delete-bucket`.
- Directory buckets could not be tagged here: `s3api put-bucket-tagging` returns NotImplemented, and `s3control tag-resource` with the
  `s3express` ARN returned InvalidURI. Identify them by name; teardown checks should use `s3api list-directory-buckets`, not a tag filter.
- `ListObjectsV2` on a directory bucket is not lexicographic; M4 sorts the listed tail keys before replay.
- `If-None-Match` and `If-Match` are both enforced on directory buckets (see `check`).
- Latency is representative only from an instance in the same AZ as the bucket.
