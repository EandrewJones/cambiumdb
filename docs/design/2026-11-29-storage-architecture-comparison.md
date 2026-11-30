# Storage architecture: cache tiers vs a log on object storage

**Status:** proposal for discussion · **Date:** 2026-11-29 · **Code at:** `main` @ `9dbbeed`

Ousterhout's "design it twice": before building the op log on top of today's design, sketch the alternatives and score them against the same criteria. This doc compares three designs, says what we'd lose by leaving the current one, and asks honestly whether anything in it is novel.

Inputs (kept out of the repo; summaries and citations below):
- an inventory of the current code (API, what Redis does, hop counts, limitations, sizes);
- a survey of object-storage-native systems (SlateDB, Delta Lake, Iceberg, turbopuffer, WarpStream, Neon, Durable Objects, Litestream, Turso, Aurora DSQL, Tigris, JuiceFS) with S3 performance figures. Sources are listed at the end.

---

## 1. What the system has to do

From the project direction (two tracks):

1. **Agent shared memory.** Many agents read and write paths concurrently. They need multi-path preconditions ("write X only if Y is still at version 7"), durable conflict records, and an op log for audit and rollback.
2. **Field ↔ hub data plane.** Field nodes work disconnected and sync to a central S3-compatible hub, possibly on-prem. Every record needs provenance. When a compromised node poisons data, the hub must find what it touched, quarantine it and replay without it.
3. **Learning track.** A sans-IO core that a deterministic simulator can drive, compiled to WASM for blog posts.

Constraint already decided: the bucket is private storage. Nothing bypasses the CambiumDB API, so the on-disk layout is ours.

## 2. Evaluation criteria

| # | Criterion | Why it matters |
|---|---|---|
| C1 | Correctness model is simple to state and to test | Every bug in the last two plans was a coherence bug between tiers |
| C2 | Multi-path atomic writes and preconditions | Required by track 1 |
| C3 | Op log, history, rollback, provenance | Required by tracks 1 and 2; the flagship demo |
| C4 | Write latency and throughput | Agents wait on writes |
| C5 | Read latency | Agents hydrate context by reading a lot |
| C6 | Disconnected field nodes | Required by track 2 |
| C7 | Module depth / information hiding | The design principle we're applying |
| C8 | Operations: dependencies, scaling, failover | On-prem and air-gapped deploys |
| C9 | Simulator-friendliness | Track 3 |

---

## 3. Design A: today (cache tiers over per-object CAS)

```
client ─▶ any instance ─▶ L1 (moka, per process)
                       ─▶ L2 (Redis, shared) + listing index (Redis) + pub/sub invalidation
                       ─▶ S3: one object per path, commit = conditional PUT on its ETag
```

- **Commit:** HEAD the object, then PUT with `If-Match` on its ETag (or `If-None-Match: *` to create). The version is stored in object metadata. A 20-byte frame with a random nonce makes every ETag unique.
- **Write cost:** 2 S3 calls plus about 4–5 serial Redis round trips (write counter, L2 Lua set, index Lua set, publish). A batch write is N sequential commits, and it is not atomic.
- **Read cost:** an L1 hit costs nothing, an L2 hit about 1 ms, and a miss one S3 GET (30–80 ms measured locally; 100–200 ms first byte per AWS's guide).
- **Redis does six jobs:**
  - L2 cache;
  - listing index;
  - L1 invalidation via pub/sub;
  - the hot-path write counter;
  - version-guard Lua scripts;
  - a dead write-behind queue.

  It holds no authority: versions and locks live in S3. It is required at startup and degrades gracefully at runtime.
- **Size:** about 5,600 lines of Rust, about 1,300 of them Redis-specific, plus about 250 lines of evict-and-recache logic. 294 tests.

**Known weaknesses (from ARCHITECTURE.md and the inventory):**
- **Delete resets the version to 1.** That is the source of the stale-entry and re-cache bugs, and of a CAS ABA across delete.
- **Three tiers enforce version order independently:** L1 in Rust, and L2 and the index each in Lua. This is the definition of information leakage.
- **Listings can be partial.** Index metadata keys expire independently of the sorted set, and the index is only populated by writes.
- **The pub/sub subscriber never resubscribes after a drop.** L1 then relies on its 10 s TTL.
- **No multi-path atomicity.** Batch writes stop at the first error and leave earlier writes committed.
- **Contention losers are slow on SeaweedFS:** 1–5 s per losing conditional PUT.

## 4. Design A′: A minus Redis (the cheap alternative)

Keep per-object CAS on S3 and delete Redis.

- **Reads:** each instance has memory + local-disk caches. It revalidates with a conditional GET (`If-None-Match: <etag>`, 304 if unchanged), or simply serves within a short TTL.
- **Listing:** S3 `ListObjectsV2`. Per-object metadata comes from HEADs or from a separate listing object.
- **Deletes:** tombstones (an object with a `deleted` marker and the next version), so versions never rewind.

**Gains:**
- Redis and its ~1,300 lines go.
- The tier-coherence class of bugs goes, because there is no shared cache to keep coherent.
- The delete ABA goes, thanks to tombstones.

**Still true:**
- No multi-path atomicity: S3 CAS is single-object.
- The op log must be bolted on as a second write per operation (op record + object), which reopens the atomicity question between the two.
- Listing costs S3 LIST calls.
- Read-your-writes across instances costs one S3 round trip per validated read.

A′ is a good *incremental* step. It fixes correctness and operations but not the product requirements C2 and C3.

## 5. Design B: a log on object storage (single owner per namespace)

The shape every surveyed system converges on (§8):

```
client ─▶ any instance ─▶ routes to namespace owner (lease + epoch)
owner:  in-memory index of path → (version, location)
        group commit: batch ops ─▶ log segment  log/<ns>/<seq>   (If-None-Match: *)
                                   blobs        blobs/<hash>     (If-None-Match: *, content-addressed)
        periodic checkpoint of the index ─▶ checkpoint/<ns>/<seq>; small manifest points at latest
readers: memory + local NVMe cache, tail the log for freshness
```

**Commit protocol.** The owner holds a lease and an epoch, both acquired by conditional write.
- It batches every op that arrives during the in-flight PUT into the next segment, at sequence `n+1`.
- The segment PUT is create-only, so a zombie owner's write collides with its successor's and loses. That collision is the fence.
- An op is acknowledged once its segment is durable.
- The manifest is updated only at checkpoints, not per commit, so it never becomes the per-write bottleneck.

This is the turbopuffer broker, SlateDB's writer epoch, and Litestream's lease on conditional writes.

**Preconditions and conflicts.** Each op carries *requirements* (path P at version V, path absent, …) and *updates*: Iceberg's REST commit shape.
- The owner validates requirements against its in-memory index at commit time, as DSQL's adjudicator and SlateDB's transaction oracle do.
- Multi-path atomicity is free, because a batch is one segment.
- A failed requirement becomes a typed conflict record in the log (Delta's exception taxonomy), not just a 409.

**Versions.** A path's version is the log sequence number of its last write. It never rewinds. A delete is a tombstone op. The ABA and stale-cache bug classes disappear by construction.

**Op log = audit = rollback.** The log *is* the database, and the index is derived from it.
- Point-in-time restore is "replay to `n`," which is what Durable Objects (30-day PITR) and Litestream LTX give for free.
- Retention is a policy decision: compaction archives instead of deleting.

**Ambiguous commits.** Each segment carries `(owner_id, epoch, batch_id)`. After a timeout or a 412, the owner GETs the slot to learn whether it won. The API exposes Iceberg's explicit "commit state unknown" outcome instead of guessing.

**Field nodes.** Each node keeps its own local log: hash-chained and signed ops, after Kleppmann's BFT hash-DAG.
- On reconnect it uploads segments create-only into `inbox/<node>/`.
- The hub validates signatures, the chain, and preconditions against the op's causal past, then ingests the ops as ordinary commits that record the source op hash. That record is the provenance.
- **Quarantine:** stop ingesting from the node, mark its ops and their causal descendants, and replay without them.

**Sans-IO fit.** The owner is a state machine: `(index, incoming ops, storage completions) → (segment writes, acks, conflict records)`. That is exactly what the simulator wants to drive.

**What B costs (be honest):**
- **Single writer per namespace.** Writes for a namespace must reach its owner, which means request routing (forward to the owner or redirect), plus lease failover measured in seconds. Today any instance writes any path with no coordination.
- **Write latency floor** = batch window + one S3 PUT: measured at 4 KiB, create-only PUT p50: 26.5 ms on S3 Standard, 7.4 ms on S3 Express One Zone, 1.6 ms on local SeaweedFS. Group-commit ack p50/p99 at W = 10 ms: Standard 44/83 ms, Express 17/27 ms (spike: `docs/design/measurements/2026-11-29-seaweedfs-local.md`, `2026-11-29-aws-us-west-2.md`, branch `spike/storage-measurements`). Estimates of 50–100 ms apply to MB-sized objects, not measured here. Today's per-object write is HEAD + PUT, so B is roughly the same or better per op and much better per multi-path op. It is *not* faster than the ~1 ms Redis hit for reads (see C5).
- **Write throughput per namespace** is capped by serialized segment PUTs: measured at about 40 commits/s on S3 Standard and about 138/s on Express (single-object serial commits, spike above). Group commit spreads many ops over each one. Scaling out means more namespaces, not more writers.
- **New machinery:** checkpointing, log compaction and retention, blob GC, and cold start (load checkpoint + replay the tail + warm the disk).
- **Pods become stateful-ish.** Local NVMe for caches is optional but expected for good read latency.

## 6. Design B′: B built on SlateDB

Use SlateDB (Rust, embedded LSM on object storage, single writer with formally verified epoch fencing) as the KV engine, and put CambiumDB's op log, conflict records and provenance on top.

- **For:** compaction, caching, readers and fencing come for free. It is mature, maintained, and the same language.
- **Against:**
  - SlateDB garbage-collects its WAL after compaction, so the audit log needs its own storage anyway.
  - The op log is the product, so the most important structure would sit *beside* the engine, not in it.
  - An LSM is far more machinery than we need at our data sizes. A checkpointed index plus log tail is enough.
  - It hides exactly the part the learning track is meant to teach.

**Verdict:** build B bespoke and small, but read SlateDB's manifest and fencing RFCs and copy their protocol. Revisit B′ if data outgrows a single in-memory index per namespace.

---

## 7. Scoring

✅ good · ➖ adequate · ❌ poor

| Criterion | A (today) | A′ (no Redis) | B (log + owner) |
|---|---|---|---|
| C1 simple correctness | ❌ four version domains, recent bugs | ➖ one domain, tombstones fix ABA | ✅ one log, versions = sequence numbers |
| C2 multi-path atomicity | ❌ impossible with per-object CAS | ❌ same | ✅ one batch = one segment |
| C3 op log / rollback / provenance | ❌ bolt-on, second write per op | ❌ same | ✅ the log *is* the store |
| C4 write latency (single path) | ➖ HEAD + PUT + ~5 Redis RTTs | ➖ HEAD + PUT | ➖ batch window + PUT |
| C4 write throughput | ✅ per-path parallelism, any writer | ✅ same | ➖ serialized per namespace; group commit; shard by namespace |
| C5 read latency (hot) | ✅ L1 µs / L2 ~1 ms shared | ➖ per-instance caches, cold per pod | ➖/✅ owner memory µs; others local NVMe ~100 µs once warm |
| C6 disconnected field nodes | ❌ needs Redis + S3 reachable | ➖ no Redis, still central CAS | ✅ local log, inbox upload, hub ingest |
| C7 module depth | ❌ version rules leak across 3 tiers | ➖ | ✅ one deep `Namespace` module behind a small API |
| C8 operations | ➖ stateless pods, but Redis required | ✅ stateless, S3 only | ➖ S3 only, but leases, routing, failover |
| C9 simulator | ❌ correctness lives in Lua + Redis + S3 | ➖ | ✅ owner is a pure state machine |

## 8. What we lose by dropping Redis and Design A

Real losses, roughly in order of how much they matter:

1. **Uncoordinated multi-writer.** Any stateless instance can write any path today, and S3 decides races. B gives that up for a single owner per namespace. That is the price of multi-path atomicity and of a cheap ordered log. Every surveyed system pays it: SlateDB, turbopuffer, Durable Objects, Delta, Iceberg and DSQL all serialize per unit. The cost is routing, lease failover (seconds of write unavailability for one namespace), and a throughput ceiling per namespace.
2. **Per-path write parallelism.** Independent paths never contend today. In B they share a namespace's commit stream. Group commit makes this cheap, but a hot namespace now has a ceiling (about 40–138 segment commits/s measured, each carrying many ops).
3. **A shared warm read cache.** Redis lets one instance's S3 fetch warm every other instance. Without it each pod warms its own cache, and a new pod starts cold. Mitigations: route reads for a namespace to its owner or to sticky replicas (turbopuffer routes by namespace for locality), and keep local NVMe caches.
4. **Push invalidation and sub-ms cross-instance freshness.** Pub/sub gives near-instant L1 invalidation, although today it is best-effort and never resubscribes. B's non-owner readers are stale by their log-tail poll interval, unless they ask the owner.
5. **Fully stateless pods.** B wants local disk for caches and has an owner role with a lease. The k8s deploy becomes a StatefulSet or Deployment plus leases instead of a plain Deployment.
6. **Familiarity.** "A Redis cache in front of S3" is easy to explain and operate. "Namespace owners with leases over a log on S3" is less familiar, although it is the same shape as SlateDB, Litestream and turbopuffer.
7. **Work already done.** About 250 lines of evict-and-recache logic and its 30-plus tests, the version-guard Lua scripts, and the Redis hot-path tracker become obsolete. The reasoning behind them carries over (§9); the code does not.

Not actually losses:
- **The 9 MB write cap** exists because of Redis request limits. It goes away.
- **Listing quality.** Today's index can be partial, while the owner's in-memory index is complete and consistent.
- **Redis availability.** Today a Redis outage at startup takes the service down.

## 9. Is anything in Design A novel or valuable?

Honest answer: **nothing in A is research-novel, but three pieces are unusually careful engineering and survive the redesign.**

| Item | Novel? | Survives into B? |
|---|---|---|
| **Startup conditional-write probe** (`backend_check.rs`): sequential and concurrent rounds, `If-None-Match` and `If-Match` tested separately, cached per endpoint | Not novel, but rare: most users trust the header. It caught SeaweedFS 3.97 and LocalStack ignoring preconditions, and MinIO's upstream repo is archived, so on-prem backends need this check more than ever. | **Yes, verbatim.** B's segment fencing depends on create-only writes being atomic. This is the most valuable piece of A. |
| **Unique-ETag frame** (random nonce per write) | Known technique, but the failure it fixes (same-content and ABA `If-Match`) is under-documented. Blog-worthy. | Mostly no. B's segments are create-only and its blobs are content-addressed, so ETag uniqueness isn't needed. The lesson survives. |
| **Commit-id recognition after an ambiguous 412** | Known (cf. Iceberg's "commit state unknown", the sharp-edges post). Good practice. | **Yes**, as `(owner_id, epoch, batch_id)` in each segment. |
| **Multi-tier monotonic guards** (NewerCached, compare-and-delete, per-tier HEAD) | No. It is careful repair work for a problem the design created. | No. The problem class disappears. |
| **Write-frequency hot-path classification** (cluster-wide counter, skip L1 and pub/sub) | A twist on cache admission (TinyLFU-style). Mildly interesting. | As a local cache-admission policy only. |
| **Auth policy layer, HTTP + gRPC transports** | No | **Yes, unchanged.** About 1,850 lines. |

**The contrast with JuiceFS** is worth stating, since A was partly inspired by it.
- JuiceFS uses Redis as the *authoritative* metadata store, for 3–6x lower metadata latency than TiKV, SQL or etcd, and S3 holds only immutable blocks. It has no coherence problem because nothing else is authoritative. It accepts Redis's durability caveats in writing.
- CambiumDB made S3 authoritative and Redis a *cache* of it. No surveyed system does that, and it is where our bugs came from.
- Either fix is legitimate: make the fast tier authoritative (JuiceFS, ideally with consensus like TiKV, WarpStream's control plane or Tigris on FoundationDB), or make the owner's memory authoritative over a log (B).

**Where novelty could actually live: not in the storage engine.** B's engine is deliberately conventional. The interesting, under-explored part is above it:
- provenance and read-dependency tracking in the op log;
- deterministic validation of field-node ops from their causal past;
- quarantine-and-replay when a node is compromised.

Kleppmann's BFT op-log work guarantees *convergence*, not *correctness*: a compromised node can emit valid but malicious ops. Turning "this node is compromised" into "these records, and everything derived from them, are rolled back" is the demo, and it is easiest to build on B.

## 10. Storage backend interface

Users should choose their own cost, performance and hardware profile, so the engine must not know which backend it runs on. B makes this easy, because it needs very little from storage: immutable objects written once, plus one way to say "create this only if it doesn't exist." That is a deep module: a small interface over very different implementations.

```rust
/// Everything the engine needs from durable storage. Objects are immutable
/// once written; there is no overwrite.
trait Storage {
    /// Create `key` only if absent. Err(AlreadyExists) if another writer got there first.
    /// This is the fence (segments) and the dedup (blobs).
    async fn put_if_absent(&self, key: &Key, bytes: Bytes) -> Result<(), PutError>;
    async fn get(&self, key: &Key, range: Option<Range<u64>>) -> Result<Bytes, GetError>;
    /// Keys under `prefix` in lexicographic order, starting after `after`.
    async fn list(&self, prefix: &Key, after: Option<&Key>) -> Result<Page, ListError>;
    async fn delete(&self, key: &Key) -> Result<(), DeleteError>; // GC only
}
```

- **Backends:**
  - `S3` (Standard, Express, SeaweedFS, any S3-compatible store);
  - `LocalFs` (`O_CREAT|O_EXCL` + fsync; field nodes, single-box deploys);
  - `Memory` (tests, and the simulator's fault-injecting backend).

  GCS and Azure can come later via the same trait.
- **Hidden behind it:** SDKs, auth, retries, ETags, the 20-byte frame (not needed for create-only writes), multipart, and how "already exists" is spelled (412 vs 409 vs `EEXIST`).
- **Ambiguity stays inside the trait.** On a lost response, the S3 backend GETs the key and compares a writer token embedded in the object (the commit-id idea from A). The caller only ever sees "created" or "already exists."
- **Not in the interface: latency.** Performance differences show up only as configuration (the group-commit window, cache sizes), never as branches in engine code.
- **Capability check at startup.** The current `backend_check` probe generalizes to a conformance suite every backend must pass: create-only is atomic under concurrent writers, list is consistent after a write, and get-after-put works. The same suite runs in CI against each backend, which is how a user knows a new backend is safe.
- **Leases.** The owner lease needs one conditional *overwrite* (`put_if_match`). Either add it as a second method, or avoid it: claim the next lease slot `lease/<ns>/<epoch>` with `put_if_absent`. The second keeps the interface at four methods.
- **Prior art:** the `object_store` crate (arrow-rs, used by SlateDB and delta-rs) already offers this shape (`PutMode::Create`, local/memory/S3/GCS/Azure). Options: wrap it behind our trait, or implement the four methods directly on `aws-sdk-s3`. Wrapping is less code. Implementing directly keeps the frame and commit-id lessons and full control of retries. Either way the engine sees only our trait.
- **What can't be hidden:**
  - throughput ceilings per object or prefix (GCS ~1 write/s per object; S3 3,500 PUT/s per prefix), which affect key layout but not correctness;
  - durability class (Express is single-AZ), which is a deploy choice the docs must surface;
  - and backends that silently ignore preconditions, which the probe exists to reject.

## 11. Recommendation

1. **Adopt B as the target**, built bespoke and small:
   - one owner per namespace;
   - group commit into create-only log segments;
   - content-addressed blobs;
   - an in-memory index with periodic checkpoints;
   - requirements + updates ops with typed conflict records;
   - versions equal to log sequence numbers.
2. **Keep from A:** the backend probe (extend it to test create-only contention on segments), commit-id-style ambiguity resolution, auth, transports, and the HTTP/gRPC API surface where it still makes sense. Drop the cache-management endpoints (`invalidate`, `warm`) and the write-behind leftovers.
3. **Don't do A′ as a separate project.** Its fixes (tombstones, no Redis) fall out of B. Doing A′ first would rebuild listing and caching twice.
4. **Write the core sans-IO from day one.** The owner state machine is the simulator's unit under test.
5. **Measure before committing to the numbers in §5:**
   - conditional vs unconditional PUT p50 and p99 on SeaweedFS and AWS S3;
   - create-only contention between two owners during failover (the 412 storm);
   - cold start: checkpoint load + tail replay at 10k, 100k and 1M paths;
   - group-commit latency at 10, 50 and 100 ms windows, on each backend profile (S3 Standard, S3 Express, SeaweedFS).

   Measured by the spike (`docs/design/measurements/2026-11-29-seaweedfs-local.md`, `2026-11-29-aws-us-west-2.md`): cold start at 1M paths takes 1.09 s on S3 Standard and 0.72 s on S3 Express. SeaweedFS conditional-put losers stall in whole seconds under contention.

## 12. Open questions

1. ~~Latency budget: S3 Standard or Express/on-prem?~~ **Decided 2026-11-29: both.** The protocol is the same on any backend; only the PUT latency differs. Treat latency as a per-backend profile (measured 4 KiB PUT p50: S3 Standard 26.5 ms, Express 7.4 ms, local SeaweedFS 1.6 ms), make the group-commit window configurable, and benchmark every profile in CI-style runs. Express is single-AZ, so durability on that profile needs an asynchronous copy to Standard.
2. **Namespace granularity:** per tenant, per workspace, or per agent swarm? It bounds parallelism and blast radius. Cross-namespace atomicity would need a coordinator (Iceberg's multi-table commit); probably "never."
3. **Owner failover:** is a lease on conditional writes plus a standby tailing the log enough, or do we need quorum fencing (Durable Objects)?
4. **Storage growth (flagged for later optimization).** Objects are immutable, but that does not mean they are kept forever: `delete` exists for GC. Without a retention policy, though, the log, checkpoints and blobs grow without bound. Candidate mechanisms:
   - **Checkpoints as safe points.** A checkpoint at sequence `n` is a full snapshot of the index. Every log segment before the oldest retained checkpoint is then redundant for *reads*.
   - **Compaction.** Rewrite live values into fresh segments and drop superseded versions and tombstones older than the retention floor. Blobs no longer referenced by any retained checkpoint or log range get GC'd.
   - **Trimming at causal choke points.** On the field-node DAG, an op is *causally stable* once every known node has it in its causal past. No future op can be concurrent with it, so history before a stable cut can be collapsed into a checkpoint. This is the same idea as causal stability in pure op-based CRDTs (Baquero et al.) and as Bayou's log truncation: Bayou discarded committed writes and fell back to full state transfer for a replica that needed older ones.
   - **Archive instead of delete.** Move trimmed segments to a cold tier (S3 Glacier, tape) rather than deleting them, if audit requires it.

   The tension to design around: **the retention window is the rollback and quarantine horizon.** Trimming before a compromise is detected makes surgical replay impossible past that point, leaving only "restore the checkpoint and re-ingest from the inboxes." Retention must therefore be at least the expected time to detect a compromise, and it should be a per-namespace policy.

   **Local caches need their own policy.** Each node configures how many checkpoints, or how much log, it keeps locally while connected (for example "the last K checkpoints" or "the last T hours"). A disconnected field node must keep every op the hub has not yet acknowledged, whatever the cap. It can only trim behind the hub's acknowledged watermark. If its disk fills while it is offline, that is a configurable choice between refusing writes and evicting the read cache, never unacknowledged ops.
5. **Read dependencies:** quarantine cascades need to know what each write *read*. Do ops declare their reads (SSI-style read sets), or is that opt-in?
6. **On-prem hub store:** the MinIO repo is archived as of Apr 2026. SeaweedFS ≥ 4.55 passes our probe and claims cluster-wide atomic conditional PUTs; verify that under contention.

## Sources

- SlateDB: [overview](https://slatedb.io/docs/design/overview/), [RFC 0001 manifest](https://raw.githubusercontent.com/slatedb/slatedb/main/rfcs/0001-manifest.md), [RFC 0011 transactions](https://raw.githubusercontent.com/slatedb/slatedb/main/rfcs/0011-transaction.md), [writes](https://slatedb.io/docs/design/writes/), [readers](https://slatedb.io/docs/design/readers/), [tuning](https://slatedb.io/docs/operations/tuning/)
- Delta Lake: [PROTOCOL.md](https://raw.githubusercontent.com/delta-io/delta/master/PROTOCOL.md), [concurrency control](https://docs.delta.io/latest/concurrency-control.html), [storage](https://docs.delta.io/latest/delta-storage.html)
- Iceberg: [reliability](https://iceberg.apache.org/docs/latest/reliability/), [REST catalog spec](https://raw.githubusercontent.com/apache/iceberg/main/open-api/rest-catalog-open-api.yaml)
- turbopuffer: [architecture](https://turbopuffer.com/docs/architecture), [queue on object storage](https://turbopuffer.com/blog/object-storage-queue)
- WarpStream: [architecture](https://docs.warpstream.com/warpstream/overview/architecture), [low-latency clusters](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/low-latency-clusters)
- Neon [architecture](https://neon.com/docs/introduction/architecture-overview); Cloudflare [SQLite in Durable Objects](https://blog.cloudflare.com/sqlite-in-durable-objects/); Fly.io [Litestream revamped](https://fly.io/blog/litestream-revamped/); Turso [sync](https://docs.turso.tech/sync)
- Brooker, [Inside DSQL writes](https://brooker.co.za/blog/2024/12/05/inside-dsql-writes.html); [Aurora paper](https://www.amazon.science/publications/amazon-aurora-design-considerations-for-high-throughput-cloud-native-relational-databases); [Tigris architecture](https://www.tigrisdata.com/docs/concepts/architecture/)
- JuiceFS: [architecture](https://juicefs.com/docs/community/architecture/), [metadata engine benchmark](https://juicefs.com/docs/community/metadata_engines_benchmark/), [Redis best practices](https://juicefs.com/docs/community/redis_best_practices/)
- S3: [performance guide](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html), [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), [enforcing conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html), [Express One Zone](https://aws.amazon.com/s3/storage-classes/express-one-zone), [Express price cut](https://aws.amazon.com/blogs/aws/up-to-85-price-reductions-for-amazon-s3-express-one-zone)
- Conditional-write behaviour: [cdouglas CAS benchmark](https://cdouglas.github.io/posts/2026/01/conditional), [sharp edges of conditional writes](https://alexr17.github.io/notes/the-sharp-edges-of-object-storage-conditional-writes.html), [SeaweedFS conditional ops](https://github.com/seaweedfs/seaweedfs/wiki/S3-Conditional-Operations), [MinIO repo (archived)](https://github.com/minio/minio)
- Edge sync: [Kleppmann, BFT CRDTs (PaPoC 2022)](https://martin.kleppmann.com/papers/bft-crdt-papoc22.pdf), [Automerge storage](https://automerge.org/docs/reference/under-the-hood/storage/), [MPS3 sync protocol](https://github.com/endpointservices/mps3/blob/main/docs/sync_protocol.md)
- Redis: [latency](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)
