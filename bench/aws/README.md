# AWS engine measurement run

Scripts for measuring `cambiumdb-demo` on S3 Standard and S3 Express One Zone from an EC2
instance (issue #5). They reproduce the storage spike's setup with the engine on top.

Launching anything here spends money in an AWS account. It needs the project owner's explicit
go-ahead at that step, and it runs only in the project's dedicated experiment account and
profile. Nothing in this directory is run by CI.

| File | Purpose |
|---|---|
| `build-al2023.sh` | Builds the demo and the two opt-in test binaries for Amazon Linux 2023 |
| `userdata.sh` | Instance userdata template (placeholders, not runnable as is) |
| `render-userdata.sh` | Fills in the template; the output is never committed |
| `check-public.sh` | Fails if a tracked file leaks a bucket name, account ID or ARN |

## Prerequisites

- An S3 Standard bucket in the run's region (default `us-west-2`). It also holds the artifacts
  and the results.
- An S3 Express directory bucket in the instance's AZ (the spike used `usw2-az1`). Its name
  ends in `--x-s3`; the demo detects Express from that suffix.
- An EC2 instance profile whose role allows only those two buckets. Object access on the
  Standard bucket, and `s3express:CreateSession` plus object access on the Express bucket:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:<partition>:s3:::<STD_BUCKET>",
        "arn:<partition>:s3:::<STD_BUCKET>/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": "s3express:CreateSession",
      "Resource": "arn:<partition>:s3express:<REGION>:<ACCOUNT_ID>:bucket/<EXP_BUCKET>"
    }
  ]
}
```

- Docker for the build, and the AWS CLI configured for the experiment account.
- A `c7i.large` on Amazon Linux 2023 in the Express bucket's AZ, as the spike used.

Credentials on the instance come from the role (the object store falls back to the instance
metadata service when no keys are set). The userdata sets the region through
`CAMBIUMDB_S3_REGION`.

## Build

From the repo root:

```sh
mkdir -p out
docker run --rm -v "$PWD":/src:ro -v "$PWD/out":/out amazonlinux:2023 \
  bash /src/bench/aws/build-al2023.sh
```

This produces `cambiumdb-demo`, `s3_aws_test_storage` and `s3_aws_test_engine` in `out/`. The
Rust toolchain defaults to 1.94.0; override with `RUST_TOOLCHAIN`.

## Render

```sh
STD_BUCKET=<STD_BUCKET> EXP_BUCKET=<EXP_BUCKET> \
  bash bench/aws/render-userdata.sh bench/aws/run.rendered.sh
```

Optional: `REGION` (default `us-west-2`), `WATCHDOG_SECS` (default `8400`). `*.rendered.sh` is
gitignored; it contains the real bucket names, so keep it local.

## Launch

1. Upload the three binaries to `s3://<STD_BUCKET>/artifacts/`.
2. Launch the instance with the rendered file as userdata, the instance profile above, and
   instance-initiated shutdown behaviour set to `terminate`.

Per bucket, the instance runs, in order: `walkthrough`, both opt-in test binaries
(`CAMBIUMDB_AWS_TEST_BUCKETS=<bucket>`), `bench` at rates 100, 1000 and 5000 ops/s crossed with
windows 0, 10, 50 and 100 ms (20 s each), then `cold-start` at 10k, 100k and 1M paths with a
100 x 64 KiB tail and 3 repeats. Each command writes `res/<std|exp>-<n>-<name>.txt` and the
whole `res/` directory is uploaded to `s3://<STD_BUCKET>/results/` after every step.

Timeout budget, if every command hits its limit: per bucket, walkthrough 300 s + two tests
2 x 300 s = 900 s; 12 benches x 90 s = 1080 s; 3 cold-starts x 600 s = 1800 s; 3780 s in all.
Two buckets give 7560 s, plus about 300 s for the artifact download and setup, which fits under
the 8400 s default. If you change a limit in `userdata.sh`, redo this sum.

A watchdog uploads what exists and powers the instance off after `WATCHDOG_SECS`, whatever the
run is doing. The instance also shuts down when the run finishes (`res/DONE` marks a full run; `res/FAILED` marks a setup failure such as a missing artifact).

## Fetch

```sh
aws s3 cp s3://<STD_BUCKET>/results/ results/ --recursive
```

`res/DONE` means the grid completed, not that every command passed; read each `res/*.txt`'s trailing `exit N` (124 = timed out).

Results are for `docs/design/measurements/<date>-engine-aws-us-west-2.md`. Before committing
anything derived from them, scrub bucket names, account IDs and ARNs from every file in
`results/`: `bench.log` holds the `set -x` trace, and `res/*.txt` can echo names through
demo error messages. Do not commit raw result files. Then run
`STD_BUCKET=<STD_BUCKET> EXP_BUCKET=<EXP_BUCKET> bash bench/aws/check-public.sh`, which also
fails if either real name appears in any tracked or untracked file, `docs/` included.

## Teardown

Empty and delete both buckets, delete the instance profile and role, and confirm the instance
has terminated. Leaving Express buckets or stopped instances behind keeps billing.
