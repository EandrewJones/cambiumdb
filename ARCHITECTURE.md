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
| `store/l2.rs` | Redis cache (entries plus a companion version key), behind a circuit breaker |
| `store/l3.rs` | S3 source of truth; metadata in `grovefs-*` object metadata |
| `store/commit.rs` | Commit protocol: S3 conditional puts assign versions and make writes durable |
| `store/backend_check.rs` | Startup probe: refuse to run on an S3 backend that does not enforce conditional writes |
| `store/flush.rs` | Write-behind worker: batching, dedup by path, retry, Redis DLQ (currently idle: write-behind is synchronous) |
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

Each path has a monotonic `version`, incremented on every write and stored in S3 object metadata (`grovefs-version`). A write may carry `if_version`; it is rejected with a conflict (HTTP 409 / gRPC `ABORTED`) when the current version differs.

## Read path

1. Unless `no_cache`: check L1, then L2 (Redis), honouring `max_stale_seconds`.
2. On miss, fetch from S3; 404 if absent.
3. Backfill L2 then L1 (L1 is skipped for large or hot entries).

Batch reads do the same per tier in bulk: L1 lookups, one Redis `MGET`, then bounded-concurrency S3 fetches. Over gRPC, results stream back as they resolve.

## Write path

1. Enforce size limits (global, per-client policy, per-request).
2. Commit to S3 (`store/commit.rs`): `HeadObject` reads the current version and ETag, then `PutObject` writes version + 1 conditioned on `If-Match: <etag>` (or `If-None-Match: *` for a new path). With `if_version`, a mismatched version or a lost race is a conflict (HTTP 409 / gRPC `ABORTED`), except that a lost race whose re-read finds the expected version again (the object was deleted, or deleted and rewritten, in between) is reported as contended. Without it, a lost race is retried with jittered backoff up to 8 attempts, then fails as contended (HTTP 503 / gRPC `UNAVAILABLE`).
3. Only after the commit succeeds: write L1 and L2 with the committed metadata, update the list index, and publish an invalidation for peer instances. Each tier refuses an entry older than or equal to the one it holds; when the write path finds a tier holding a strictly newer version, that entry is either legitimate (a later commit, or a backfill of one, reached the tier first) or stale (deleted content, since versions restart at 1 after a delete). The write path HEADs S3 (one HEAD per refusing tier, issued after that tier's refusal and never shared between tiers): if S3 no longer holds the version just committed, or the HEAD fails, it leaves the tier alone, since whoever moved S3 on updates the caches itself. If S3 still holds it, the newer entry is stale: the write path removes it with a compare-and-delete on the exact version that refused it (a Lua script in Redis, a per-key compute in L1), then re-caches once. If that re-cache is refused again, the tier is left as it is.
4. Respond with the committed version. **Write-behind** requests are accepted but currently commit synchronously, exactly like write-through.

Within one process, same-path commits are serialised by a per-path lock (`store/path_locks.rs`) held across the commit only, so concurrent writers to one path queue instead of each paying the latency of a rejected conditional put (1-5 s on SeaweedFS). This is an efficiency measure only: races between instances are still decided by the S3 conditional put.

The flush worker (batching by count or interval, dedup by path, retry with backoff, a Redis DLQ listed at `/admin/dlq`) is still constructed and `/admin/drain` still stops it, but no write enqueues to it. `/admin/dlq/retry` returns `501 Not Implemented`: a replay would be an unconditional put of the entry's own version, which predates the S3 commit protocol and cannot be compared with S3's, so it could overwrite an acknowledged write. Entries stay in Redis until write-behind is redesigned on conditional commits.

On startup, `store/backend_check.rs` probes the bucket under `.grovefs/probe/`, checking both `If-None-Match` and `If-Match`, sequentially and concurrently (a repeated create-only put and a put on a stale ETag must be rejected, a put on the current ETag must succeed, and at most one of several concurrent create-only puts, or of several concurrent puts on one ETag, may succeed), and refuses to start if S3 does not enforce conditional writes, since every commit relies on them. A passed probe is cached for the process per endpoint and bucket; a failed one runs again on the next start.

If Redis fails repeatedly, the circuit breaker opens: reads go straight to S3, and writes still commit to S3 (versions are unaffected) until a half-open probe succeeds.

### Storage format

Every body GroveFS writes to S3 is framed (`store/frame.rs`): the 4-byte magic `GFS\x01`, then a 16-byte nonce (a fresh UUIDv4 per put), then the content, with the S3 metadata marker `grovefs-format: 1`. The frame exists because the commit fences on `If-Match`, which compares ETags, and an ETag is a hash of the body: without the nonce, two writes of identical content would have identical ETags, so several same-content compare-and-set writers holding one ETag could all succeed (a same-content double commit), and an `X -> Y -> X` history would make the first `X`'s ETag current again (content ABA). With the nonce, every write has a unique ETag. The frame is invisible to callers: reads return the content without it, and every reported size is the content size.

An object without the `grovefs-format` marker is unframed and is read as-is, even if its body happens to start with the magic; there is no migration step, and it becomes framed on its next write. An object marked framed whose body is not a valid frame is an error (`CorruptFrame`), never truncated content, and so is any `grovefs-format` value other than `1`: a format this build does not know fails closed on reads, heads and existence checks. ListObjectsV2 returns no metadata, so listings that fall back to S3 report every size as framed: an unframed legacy object shows 20 bytes short there until it is rewritten.

The bucket is GroveFS-private: other tools must read and write through the GroveFS API, since raw objects carry the frame.

## Authentication

`Authorization: Bearer <key>` is hashed (SHA-256) and looked up against client policies from `GROVEFS_AUTH_CLIENTS`. A policy can restrict path prefixes, operations (`read`, `write`, `delete`, `invalidate`, `warm`) and maximum write size. HTTP checks happen in the middleware; gRPC and batch requests are checked per path in the handlers. Paths containing `..` are rejected. Keys are resolved through the `SecretResolver` trait: environment variables by default, AWS SSM with the `aws-ssm` feature.

## Log engine

A log-structured engine lives in `crates/` (`grovefs-core`, `grovefs-storage`, `grovefs-engine`, `grovefs-sim`). It is a separate library with its own on-disk format and is not used by the service. The service described in this document still runs Design A (cache tiers over per-object S3 conditional puts). See the [engine design](docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md) and the [architecture comparison](docs/design/2026-11-29-storage-architecture-comparison.md).

## Known limitations

These are real gaps in the current design, not just missing features.

1. **Write-behind is currently synchronous.** `X-Write-Mode: write-behind` is accepted but commits to S3 before responding, so it has write-through latency.
2. **L1 is eventually consistent across instances.** Pub/sub invalidation is best-effort, so a peer can serve a stale entry for up to the L1 TTL (default 10 s).
3. **Redis is required.** There is no single-node mode without Redis.
4. **Delete resets a path's version (ABA).** Deleting a path removes its S3 object, so the next write starts again at version 1, and a conditional write based on a version read before the delete can succeed against the recreated object.
5. **Lost S3 responses are ambiguous.** A write whose S3 response is lost may be reported as a conflict, a `Contended`/S3 error, or (for unconditional writes) committed twice if another writer commits in between; S3 errors from a write are indeterminate — the write may have committed.
6. **Contended writes between instances are slow on SeaweedFS.** Within one process, same-path writers queue on the per-path lock instead of racing. Between instances they still race at S3, and on SeaweedFS 4.55 a losing conditional write takes about 1–5 s to fail, so paths contended across instances see high write latency.

## Observability

- Logs: `tracing`, filtered by `RUST_LOG`.
- Metrics: Prometheus at `/metrics`, all prefixed `grovefs_` (reads by tier and result, writes by mode, request latency histograms by transport, DLQ size, write-frequency profile counters).
- Optional: Sentry via the `sentry` cargo feature.

## Testing

- `tests/unit`: pure logic (types, L1, circuit breaker, auth, config, flush dedup).
- `tests/integration`: the full service against Redis and SeaweedFS 4.55 via testcontainers, over both HTTP and gRPC. LocalStack 3.0 and SeaweedFS 3.97 are started only as negative cases for the startup probe (the first ignores conditional writes, the second does not enforce them under concurrency).
- `tests/load`: k6 scenarios (agent-style small-file sessions, hot reads, Redis failure, consistency, noisy neighbours).
