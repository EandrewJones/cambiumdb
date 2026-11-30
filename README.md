# GroveFS

A path-addressed object store written in Rust. Clients read and write objects at paths over HTTP or gRPC, and GroveFS serves them through a tiered cache (in-process → Redis) in front of any S3-compatible bucket, which stays the source of truth.

> **Status: early.** The cache-over-S3 service works and is well tested. The project's direction (multi-writer correctness, conditional operations, offline sync) is still being explored; see [Roadmap](#roadmap) and the [known limitations](ARCHITECTURE.md#known-limitations).

## Features

- **Filesystem-like API:** read, write, delete, exists, list by prefix, batch read/write; identical over HTTP (axum, OpenAPI at `/api-docs/openapi.json`) and gRPC (tonic, server-streaming batch reads).
- **Three tiers:** in-process LRU (moka) → Redis → S3. Reads fall through and backfill; writes commit to S3 before caching (write-behind is accepted but currently synchronous).
- **Caller-controlled caching:** TTL, size limit, write mode and cache bypass are per-request parameters. GroveFS never interprets paths or content.
- **Optimistic concurrency:** every write commits through an S3 conditional put, so `if_version` conditional writes are atomic and per-path versions are durable and monotonic (they live in S3, not Redis). See [known limitations](ARCHITECTURE.md#known-limitations) for the remaining caveats.
- **Operational safety:** Redis circuit breaker with S3 fallback, pub/sub L1 invalidation across instances, hot-path detection.
- **Bring your own bucket:** AWS S3, or an S3-compatible store via `GROVEFS_S3_ENDPOINT`, provided it enforces conditional writes. GroveFS checks this at startup and refuses to run on a store that does not (see [Configuration](#configuration)). GroveFS stores objects in its own framed format, so the bucket must be dedicated to GroveFS and read only through its API (see [Storage format](ARCHITECTURE.md#storage-format)).
- **Observability:** `tracing` logs and Prometheus metrics at `/metrics`. Sentry is an optional cargo feature.

## Quick start

```bash
docker compose up --build
```

This starts Redis, SeaweedFS (S3-compatible) and GroveFS. The dev API key is `dev-key`.

```bash
# write
curl -X PUT localhost:8080/v1/objects/notes/hello.md \
  -H 'Authorization: Bearer dev-key' -H 'Content-Type: text/markdown' \
  --data '# hello'
# → {"version":1}

# read
curl localhost:8080/v1/objects/notes/hello.md -H 'Authorization: Bearer dev-key'

# conditional write: succeeds only if the current version is 1
curl -X PUT localhost:8080/v1/objects/notes/hello.md \
  -H 'Authorization: Bearer dev-key' -H 'X-If-Version: 1' --data '# hello again'

# list by prefix
curl 'localhost:8080/v1/objects?prefix=notes/' -H 'Authorization: Bearer dev-key'
```

## HTTP API

| Method | Path | Purpose |
|---|---|---|
| `GET` / `HEAD` | `/v1/objects/{path}` | Read an object / its metadata (`X-No-Cache` bypasses caches) |
| `PUT` | `/v1/objects/{path}` | Write (headers: `X-If-Version`, `X-TTL`, `X-Max-Size`, `X-Write-Mode`) |
| `DELETE` | `/v1/objects/{path}` | Delete |
| `GET` | `/v1/objects?prefix=` | List objects under a prefix |
| `POST` | `/v1/batch/read`, `/v1/batch/write` | Batch operations |
| `POST` | `/v1/cache/invalidate`, `/v1/cache/warm` | Cache management |
| `GET` | `/admin/dlq` | List the write-behind dead-letter queue |
| `POST` | `/admin/dlq/retry` | Disabled: returns `501` until the write-behind redesign; entries are preserved |
| `POST` | `/admin/drain` | Drain the write-behind worker |
| `GET` | `/health`, `/metrics` | Unauthenticated probes |

The authoritative reference is the OpenAPI document served at `/api-docs/openapi.json`. The gRPC service is `grovefs.v1.GroveFs` in [`proto/grovefs/v1/grovefs.proto`](proto/grovefs/v1/grovefs.proto).

## Configuration

All settings are `GROVEFS_`-prefixed environment variables; see [`src/config.rs`](src/config.rs) for the full list and defaults.

| Variable | Required | Purpose |
|---|---|---|
| `GROVEFS_REDIS_URL` | yes | Redis connection string |
| `GROVEFS_S3_BUCKET`, `GROVEFS_S3_REGION` | yes | Backing bucket |
| `GROVEFS_S3_ENDPOINT`, `GROVEFS_S3_FORCE_PATH_STYLE` | no | S3-compatible stores |
| `GROVEFS_AUTH_CLIENTS` | yes | JSON array of client policies (below) |
| `GROVEFS_AUTH_KEY_SOURCE` | no | `env` (default) or `aws-ssm` |
| `GROVEFS_TRANSPORT` | no | `http`, `grpc` or `both` (default) |

S3 credentials come from the standard AWS credential chain (`AWS_ACCESS_KEY_ID`, instance roles, workload identity, ...).

### Supported S3 backends

Every write commits through an S3 conditional put (`If-None-Match` / `If-Match`), so the backend must enforce those preconditions atomically, even under concurrent writes. A backend that accepts the headers but ignores them would silently lose updates.

- **AWS S3**
- **SeaweedFS ≥ 4.55**: verified, including under concurrent writes. SeaweedFS 3.97 fails: it rejects a second conditional put but lets concurrent ones all succeed.

Any other S3-compatible store must pass the startup check. On startup GroveFS writes probe objects under `.grovefs/probe/` and checks both `If-None-Match` and `If-Match`, sequentially and concurrently: a repeated create-only put and a put on a stale ETag must be rejected, a put on the current ETag must succeed, and at most one of several concurrent create-only puts, or of several concurrent puts on the same ETag, may succeed. It then deletes the probe objects. If the backend fails, GroveFS refuses to start with `S3 backend does not enforce conditional writes`.

In a versioned bucket, each process start leaves delete markers and noncurrent versions under `.grovefs/probe/`; a lifecycle rule on that prefix can expire them.

### Authentication

Clients authenticate with `Authorization: Bearer <key>`. Each client policy names where its key lives and what it may touch:

```json
[
  {"name": "ingest", "key_env": "GROVEFS_KEY_INGEST", "allowed_prefixes": ["raw/"], "allowed_operations": ["write"]},
  {"name": "reader", "key_env": "GROVEFS_KEY_READER", "allowed_operations": ["read"]}
]
```

By default `key_env` is an environment variable name. With the `aws-ssm` feature and `GROVEFS_AUTH_KEY_SOURCE=aws-ssm`, keys are read from SSM Parameter Store at `{GROVEFS_AUTH_SSM_PREFIX}{key_env}`. Keys are stored only as SHA-256 hashes in memory.

### Cargo features

| Feature | Adds |
|---|---|
| `sentry` | Sentry error tracking and tracing integration, configured by the standard `SENTRY_DSN`, `SENTRY_ENVIRONMENT`, `SENTRY_RELEASE` and `SENTRY_TRACES_SAMPLE_RATE` variables |
| `aws-ssm` | API key resolution from AWS SSM Parameter Store |

Docker: `docker build --build-arg FEATURES="sentry aws-ssm" .`

## Deployment

- **Local:** `docker compose up --build` (full stack) or `make dev` (dependencies in Docker, GroveFS via `cargo run` with settings from `.env`; copy `.env.example`).
- **Kubernetes:** kustomize manifests in [`deploy/k8s`](deploy/k8s). `base/` is the GroveFS Deployment and Service and expects a `grovefs-secrets` Secret; `overlays/dev` adds in-cluster Redis and SeaweedFS for a self-contained test install (`kubectl apply -k deploy/k8s/overlays/dev`).

## Development

```bash
make protoc            # install a project-local protoc (once)
make test-unit         # unit tests
make test-integration  # integration tests (needs Docker; uses testcontainers)
make clippy            # lints, all features
make watch             # run with hot reload (bacon)
```

Load tests (k6) live in [`tests/load`](tests/load).

## Log engine (in development)

`crates/` holds a log-structured engine on object storage: one owner per namespace, multi-path operations with preconditions, durable conflict records, and a hash-chained log you can replay to any sequence number. It is a library plus a deterministic simulator. It is **not** integrated into the service, which still runs the cache-over-S3 design described above.

| Crate | Purpose |
|---|---|
| [`grovefs-core`](crates/grovefs-core) | Sans-IO core: data model, encoding, index, owner state machine |
| [`grovefs-storage`](crates/grovefs-storage) | `Storage` trait; memory, local filesystem and S3 backends; conformance suite |
| [`grovefs-engine`](crates/grovefs-engine) | Tokio driver and Rust API; demo binary |
| [`grovefs-sim`](crates/grovefs-sim) | Seeded simulator with fault injection and invariant checks |

Design: [`docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md`](docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md).

```bash
cargo run -p grovefs-engine --bin grovefs-demo -- walkthrough --backend memory
cargo run --profile sweep -p grovefs-sim -- run --seeds 0..1000
```

## Roadmap

The current service is a solid cache over S3, but on its own it is not a new contribution. The direction under evaluation is **correct multi-writer access to path-addressed state**:

1. **S3 as the commit point (done).** Versions and conditional writes now commit through S3 conditional puts, so they are atomic and durable, and GroveFS refuses to start on a backend that does not enforce them. Remaining caveats are listed under [known limitations](ARCHITECTURE.md#known-limitations).
2. **Operations with preconditions.** Writes state what they expect (one or more paths and versions); failed preconditions return structured conflict records instead of silently overwriting. An append-only op log in the bucket gives history and audit.
3. **Offline clients and sync.** Clients apply operations optimistically and reconcile with the server, in the style of Bayou and Replicache.

See [ARCHITECTURE.md](ARCHITECTURE.md) for how the service works today.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
