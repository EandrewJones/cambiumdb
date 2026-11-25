# GroveFS architecture

This describes how GroveFS works today. For where it is going, see the [roadmap](README.md#roadmap).

## Overview

```
  HTTP (axum :8080)     gRPC (tonic :50051)        ← thin transports
           \               /
            AuthLayer (tower)                      ← API key → client policy
                   |
                 Store                             ← all business logic
          /        |         \
   L1 moka     L2 Redis     L3 S3-compatible       ← tiers
   ~µs         ~1 ms        ~30–80 ms
               + pub/sub invalidation
               + metadata index (sorted sets)
               + write-frequency tracker
               + dead-letter queue
```

Everything is an **object at a path** (`a/b/c.md`). GroveFS never interprets paths or content: TTL, size limits, write mode and cache bypass come from each request.

| Module | Responsibility |
|---|---|
| `store/mod.rs` | `Store`: read/write/delete/list/batch orchestration across tiers |
| `store/l1.rs` | In-process LRU (moka), bounded by size, short per-entry TTL |
| `store/l2.rs` | Redis cache and per-path version counters, behind a circuit breaker |
| `store/l3.rs` | S3 source of truth; metadata in `grovefs-*` object metadata |
| `store/flush.rs` | Write-behind worker: batching, dedup by path, retry, Redis DLQ |
| `store/cache_sync.rs` | Redis pub/sub so peer instances evict stale L1 entries |
| `store/metadata_index.rs` | Redis sorted-set index so `list()` avoids `ListObjectsV2` |
| `store/write_tracker.rs` | Detects hot paths; shortens their TTL and keeps them out of L1 |
| `store/circuit_breaker.rs` | Lock-free failure-count breaker for Redis |
| `auth/` | Tower layer shared by both transports; policies, key resolvers |
| `transport/` | HTTP handlers (+ OpenAPI) and gRPC service |

## Data model

```
Object { content: bytes, meta: ObjectMeta }
ObjectMeta { path, content_type, version: u64, updated_at: i64 (ms), size: u64 }
```

Each path has a monotonic `version`, incremented on every write. A write may carry `if_version`; it is rejected with a conflict (HTTP 409 / gRPC `ABORTED`) when the current version differs.

## Read path

1. Unless `no_cache`: check L1, then L2 (Redis), honouring `max_stale_seconds`.
2. On miss, fetch from S3; 404 if absent.
3. Backfill L2 then L1 (L1 is skipped for large or hot entries).

Batch reads do the same per tier in bulk: L1 lookups, one Redis `MGET`, then bounded-concurrency S3 fetches. Over gRPC, results stream back as they resolve.

## Write path

1. Enforce size limits (global, per-client policy, per-request).
2. Compute the new version: Redis `INCR`, or for conditional writes `GET` + compare.
3. Write L1 and L2, publish an invalidation for peer instances, update the list index.
4. **Write-through** (default): `PutObject` to S3 before responding.
   **Write-behind**: enqueue for the flush worker and respond immediately.

The flush worker batches by count or interval, keeps only the highest version per path, retries with backoff, and moves persistent failures to a Redis DLQ (`/admin/dlq`, `/admin/dlq/retry`). `/admin/drain` flushes everything; use it before shutdown.

If Redis fails repeatedly, the circuit breaker opens: reads go straight to S3 and writes are forced write-through until a half-open probe succeeds.

## Authentication

`Authorization: Bearer <key>` is hashed (SHA-256) and looked up against client policies from `GROVEFS_AUTH_CLIENTS`. A policy can restrict path prefixes, operations (`read`, `write`, `delete`, `invalidate`, `warm`) and maximum write size. HTTP checks happen in the middleware; gRPC and batch requests are checked per path in the handlers. Paths containing `..` are rejected. Keys are resolved through the `SecretResolver` trait: environment variables by default, AWS SSM with the `aws-ssm` feature.

## Known limitations

These are real correctness gaps in the current design, not just missing features. Fixing them is the first roadmap item.

1. **Conditional writes are not atomic.** With `if_version`, the version is read (`GET`), compared, and written later in a separate pipeline. Two concurrent writers holding the same `if_version` can both succeed, which loses one update.
2. **Versions live only in Redis, with a TTL.** When a version key expires or is evicted, or when the circuit breaker is open, the counter silently restarts at 1, even though S3 holds the object at a higher version. Versions can therefore go backwards, and `if_version` checks can pass or fail spuriously.
3. **Write-behind acknowledges before durability.** A crash before flush loses acknowledged writes. A flush that keeps failing goes to the DLQ after the client was told the write succeeded.
4. **L1 is eventually consistent across instances.** Pub/sub invalidation is best-effort, so a peer can serve a stale entry for up to the L1 TTL (default 10 s).
5. **Redis is required.** There is no single-node mode without Redis.

The likely fix for 1–2 is to make S3 the commit point, using S3 conditional writes (`If-Match` / `If-None-Match`) on the object or on an op log, with Redis as a pure cache.

## Observability

- Logs: `tracing`, filtered by `RUST_LOG`.
- Metrics: Prometheus at `/metrics`, all prefixed `grovefs_` (reads by tier and result, writes by mode, request latency histograms by transport, DLQ size, write-frequency profile counters).
- Optional: Sentry via the `sentry` cargo feature.

## Testing

- `tests/unit`: pure logic (types, L1, circuit breaker, auth, config, flush dedup).
- `tests/integration`: the full service against Redis and LocalStack S3 via testcontainers, over both HTTP and gRPC.
- `tests/load`: k6 scenarios (agent-style small-file sessions, hot reads, Redis failure, consistency, noisy neighbours).
