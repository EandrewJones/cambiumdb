# S3 Commit Point Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make S3 conditional writes the single point where a write commits, so per-path versions are durable, monotonic and compare-and-set is atomic. This fixes known limitations 1 and 2 in `ARCHITECTURE.md`.

**Architecture:** Every write reads the object's current version and ETag (`HeadObject`), then commits version + 1 with `PutObject` conditioned on that ETag (`If-Match`), or on absence (`If-None-Match: *`). S3 rejects the losing writer of any race with 412. Conditional writes (`if_version`) turn that into a version conflict; unconditional writes retry with fresh state. Redis stops being a source of versions and becomes a pure cache that only accepts newer versions.

**Tech Stack:** Rust, aws-sdk-s3 1.131 (`PutObjectFluentBuilder::if_match` / `if_none_match`), redis 0.27 (Lua via `redis::Script`), moka 0.12, testcontainers 0.27.

**Spec:** `ARCHITECTURE.md` → "Known limitations" items 1–2, plus the decisions below (agreed in planning, 2026-11-25).

### Design decisions

1. **Commit protocol.** `Expect::Version(0)` means "create only" (`If-None-Match: *`). `Expect::Version(v)` with v > 0 means: HEAD; if the current version ≠ v, return `VersionConflict { expected: v, actual }` (`actual` = 0 when absent); otherwise `PutObject` with `If-Match: <etag>` and version v + 1. A 412 means another writer won, so re-HEAD and return `VersionConflict` with the fresh `actual`. `Expect::Any` (unconditional) does the same but retries on 412 up to `MAX_COMMIT_ATTEMPTS = 8`, with jittered backoff of 5–50 ms. When attempts run out it returns the new `StoreError::Contended { path }`.
2. **Write-behind commits synchronously for now.** `X-Write-Mode: write-behind` / `WRITE_MODE_WRITE_BEHIND` is accepted but committed exactly like write-through. Acknowledging a write before its version is committed is incompatible with this design. A real "pending write" mode, or removing the flush worker and DLQ, is a follow-up plan. *(Confirm with the user before executing; this is the one product-visible change.)*
3. **Caches never go backwards.** L1, L2 and the metadata index only accept an entry whose version is greater than the one they hold.
4. **Fail fast on unsafe backends.** At startup, the store checks that the bucket rejects a second `If-None-Match: *` put. If it doesn't (LocalStack 3.0 silently ignores conditional headers, verified 2026-11-25), `Store::new` returns an error. There is no override flag.
5. **Tests run on SeaweedFS.** Its conditional PUT semantics were verified on 2026-11-25 with `chrislusf/seaweedfs:3.97`, the same image as `docker-compose.yml`. LocalStack stays only as the negative case for the startup check.

### Out of scope (follow-up plans)

- Skipping the HEAD round-trip with an ETag hint cached in Redis (measure write-through latency first).
- Tombstones on delete. After delete, the path restarts at version 1 (an ABA risk); document it, don't fix it here.
- Removing or redesigning the flush worker and DLQ.

## Global Constraints

- Versions are `u64`, start at 1, and increase by exactly 1 per committed write of a path.
- S3 object metadata keys stay `cambiumdb-version`, `cambiumdb-content-type`, `cambiumdb-updated-at`.
- Redis key prefix stays `gfs:`; the companion version key is `gfs:v:{path}`, used only for cache comparisons.
- HTTP: `VersionConflict` → 409 (unchanged); `Contended` → 503. gRPC: `VersionConflict` → `ABORTED` (unchanged); `Contended` → `UNAVAILABLE`.
- `cargo clippy --all-targets --all-features -- -D warnings` and `cargo fmt -- --check` pass after every task.
- Tests needing Docker live in `tests/integration`; pure logic in `tests/unit`.

## Review Focus

- **Backend silently ignores preconditions** (LocalStack 3.0, some S3-compatible stores): the service must refuse to start rather than lose updates silently. Test in Task 6.
- **A slow writer or read-backfill caches an older version after a newer commit:** caches must keep the newer entry. Tests in Task 5.
- **Redis flushed, restarted or circuit-broken between writes:** the next write's version continues from S3 and never resets to 1. Test in Task 4.
- **Many unconditional writers on one hot path:** every acknowledged write gets a distinct version, or the caller gets 503 `Contended`; no acknowledged write is silently overwritten without a version bump. Tests in Tasks 3 and 4.
- **Conditional write on a missing path:** `if_version=0` creates; `if_version=N>0` returns 409 with `actual: 0`. Tests in Task 3.

---

### Task 1: Run integration tests against SeaweedFS

**Files:**
- Modify: `tests/common/mod.rs` (replace `start_localstack` / `TestLocalStack` with `start_seaweedfs` / `TestS3`)
- Modify: `Cargo.toml` (`testcontainers-modules` features: keep `redis`; keep `localstack` only because Task 6 uses it)
- Create: `tests/integration/s3_backend_test.rs`; register it in `tests/integration/main.rs`

**Interfaces:**
- Produces: `common::shared_s3_client() -> aws_sdk_s3::Client` (path-style, endpoint of the shared SeaweedFS container, credentials `test`/`test`) and `common::TEST_BUCKET` (unchanged name), used by Tasks 2–3.

- [ ] **Step 1: Write the failing test** `s3_backend_enforces_conditional_puts` in `s3_backend_test.rs`. Using the raw SDK client, put key `cond/{uuid}` with `if_none_match("*")` → Ok. Put again with `if_none_match("*")` → Err, and the service error's HTTP status is 412. Put with `if_match("\"deadbeef\"")` → Err with 412. Put with `if_match(<etag from first put>)` → Ok.
- [ ] **Step 2: Run** `cargo test --test integration s3_backend_test` → expect FAIL (LocalStack 3.0 accepts the second put).
- [ ] **Step 3: Implement** `start_seaweedfs()` with `testcontainers::GenericImage::new("chrislusf/seaweedfs", "3.97")`, cmd `["server","-s3","-dir=/data","-ip.bind=0.0.0.0"]`, exposed port 8333. Wait for readiness by retrying `create_bucket(TEST_BUCKET)` every 500 ms for up to 30 s; don't rely on a log line. Keep the existing 3-attempt container-start retry and `register_container` cleanup.
- [ ] **Step 4: Run** `cargo test --test integration` → all 138 existing tests plus the new one PASS. If an existing test depended on LocalStack-only behaviour, fix the test and note why in the commit body.
- [ ] **Step 5: Commit** `test: run integration tests against SeaweedFS, which enforces conditional writes`

### Task 2: Conditional S3 primitives

**Files:**
- Modify: `src/store/l3.rs`
- Test: `tests/integration/l3_conditional_test.rs` (register in `main.rs`)

**Interfaces:**
- Produces:
  - `pub struct L3Head { pub meta: ObjectMeta, pub etag: String }`
  - `pub enum PutCondition { IfAbsent, IfMatch(String) }`
  - `L3Error::PreconditionFailed` (new variant)
  - `L3Store::head(&self, path: &str) -> Result<Option<L3Head>, L3Error>`
  - `L3Store::put_conditional(&self, path: &str, content: &Bytes, meta: &ObjectMeta, cond: PutCondition) -> Result<String /* new etag */, L3Error>`
- Keep `L3Store::put` (unconditional) for the flush worker's DLQ retry path only.

- [ ] **Step 1: Write the failing tests:**
  - `put_conditional_if_absent_creates_once`: first call Ok(etag); second call `Err(L3Error::PreconditionFailed)`.
  - `put_conditional_if_match_rejects_stale_etag`: create; a put with a made-up etag → `PreconditionFailed`.
  - `put_conditional_if_match_accepts_current_etag`: create; `head` → etag e1; put with `IfMatch(e1)` and different content → Ok(e2) with e2 ≠ e1; `head` now reports the new `meta.version`.
  - `head_missing_returns_none`.
- [ ] **Step 2: Run** `cargo test --test integration l3_conditional_test` → FAIL (items not defined).
- [ ] **Step 3: Implement.** Reuse `put`'s metadata construction. Map a service error with HTTP status 412 (`PreconditionFailed`), *or* 409 with code `ConditionalRequestConflict` (AWS returns this for concurrent conditional writes to one key), to `L3Error::PreconditionFailed`. `head` reuses `parse_s3_metadata` and takes `e_tag()` from `HeadObjectOutput`.
- [ ] **Step 4: Run** the tests → PASS.
- [ ] **Step 5: Commit** `feat(l3): conditional put and head with etag`

### Task 3: Commit protocol

**Files:**
- Create: `src/store/commit.rs` (declare `pub mod commit;` in `src/store/mod.rs`)
- Modify: `src/store/mod.rs` (`StoreError::Contended { path: String }`, message `"write contention on {path}, retry"`)
- Test: `tests/integration/commit_test.rs` (register in `main.rs`)

**Interfaces:**
- Consumes: `L3Store::head`, `L3Store::put_conditional`, `PutCondition`, `L3Error::PreconditionFailed` (Task 2).
- Produces:
  - `pub enum Expect { Any, Version(u64) }`
  - `pub const MAX_COMMIT_ATTEMPTS: u32 = 8;`
  - `pub async fn commit(l3: &L3Store, path: &str, content: &Bytes, content_type: &str, expect: Expect) -> Result<ObjectMeta, StoreError>`. It returns the committed meta (version, `updated_at = types::now_ms()`, size, content_type).

- [ ] **Step 1: Write the failing tests** (call `commit` directly against SeaweedFS through `L3Store::with_client`):
  - `sequential_unconditional_commits_increment_versions`: three `Expect::Any` commits → versions 1, 2, 3.
  - `concurrent_unconditional_commits_get_distinct_versions`: 20 tasks each commit `Expect::Any` with distinct content. Collect the `Ok` versions; every result is `Ok` or `Err(Contended)`. The `Ok` versions are distinct, and `head` reports a version equal to the number of `Ok`s, so no acknowledged write was overwritten without a bump.
  - `concurrent_conditional_commits_have_one_winner`: create at v1; 10 tasks commit `Expect::Version(1)` → exactly one `Ok(meta)` with `meta.version == 2`; nine `Err(VersionConflict { expected: 1, actual: 2 })`.
  - `create_only_on_existing_path_conflicts`: path at v3; `Expect::Version(0)` → `VersionConflict { expected: 0, actual: 3 }`.
  - `conditional_on_missing_path_reports_actual_zero`: `Expect::Version(5)` on a missing path → `VersionConflict { expected: 5, actual: 0 }`.
- [ ] **Step 2: Run** `cargo test --test integration commit_test` → FAIL.
- [ ] **Step 3: Implement** design decision 1. Use `rand` for jitter in 5–50 ms between `Expect::Any` attempts.
- [ ] **Step 4: Run** → PASS (run the concurrency tests 5 times: `for i in 1 2 3 4 5; do cargo test --test integration commit_test || break; done`).
- [ ] **Step 5: Commit** `feat(store): S3 conditional-write commit protocol`

### Task 4: Route all writes through the commit protocol

**Files:**
- Modify: `src/store/mod.rs` (`Store::write`; remove version-key reads and INCR)
- Modify: `src/store/l2.rs` (delete `incr_version`, `get_version`, `set_content_only`)
- Modify: `src/transport/http.rs`, `src/transport/grpc.rs` (map `Contended`)
- Modify: `tests/integration/phase2_test.rs`, `tests/integration/write_behind_test.rs`
- Modify: `README.md`, `ARCHITECTURE.md`

**Interfaces:**
- Consumes: `commit::{commit, Expect}`, `StoreError::Contended` (Task 3).
- Produces: `Store::write` keeps its signature `-> Result<u64, StoreError>`; the returned version is the committed S3 version.

- [ ] **Step 1: Write / replace the failing tests:**
  - Replace the phase2 test that asserts `gfs:v:{path}` has a TTL with `version_survives_redis_flush`: PUT twice → versions 1, 2; run `FLUSHALL` on the test Redis; PUT → body `{"version":3}`.
  - Add `concurrent_http_conditional_writes_one_winner` (in `read_write_test.rs`): create (v1); 10 concurrent PUTs with `X-If-Version: 1` → exactly one 200 with version 2, nine 409.
  - Replace `write_behind_not_in_s3_before_flush` with `write_behind_is_committed_synchronously`: PUT with `X-Write-Mode: write-behind`; immediately `head_object` on S3 → exists with `cambiumdb-version` = the returned version.
  - Add `contended_maps_to_503` as a unit test of the HTTP error mapping (`StoreError::Contended` → 503), next to the existing `AppError` mapping tests, or create `tests/unit/http_error_test.rs` if none exist.
- [ ] **Step 2: Run** `cargo test --test integration` and `cargo test --test unit` → the new tests FAIL.
- [ ] **Step 3: Implement.** In `Store::write`:
  1. Size check.
  2. `commit(..., expect)` with `Expect::Version(v)` when `opts.if_version = Some(v)`, else `Expect::Any`. Both write modes go through this (design decision 2; log once per process at `info` that write-behind is currently synchronous).
  3. Only after a successful commit: L1 insert, L2 set, index update and pubsub using the committed `ObjectMeta`, with the existing hot-path rules unchanged.

  Remove the flush-enqueue branch from `write` (the flush worker stays constructed; nothing enqueues). Map `Contended` → HTTP 503 and gRPC `Status::unavailable`.
- [ ] **Step 4: Update docs.**
  - `ARCHITECTURE.md`: rewrite "Write path" steps 2–4. Remove known limitations 1–2. Change limitation 3 to "write-behind is currently synchronous". Add "delete resets a path's version (ABA)".
  - `README.md`: note under Features that conditional writes are atomic and versions are durable.
- [ ] **Step 5: Run** `cargo test --test unit && cargo test --test integration` → all PASS (update any remaining test that asserted on `gfs:v:` keys or write-behind deferral, explaining each change in the commit body).
- [ ] **Step 6: Commit** `feat(store): commit every write through S3 conditional puts`

### Task 5: Caches only move forward

**Files:**
- Modify: `src/store/l2.rs` (`set` becomes version-guarded via a Lua `redis::Script`)
- Modify: `src/store/l1.rs` (`insert` becomes version-guarded)
- Modify: `src/store/metadata_index.rs` (`index_set` becomes version-guarded)
- Test: `tests/integration/cache_monotonic_test.rs` (register in `main.rs`); `tests/unit/l1_test.rs`

**Interfaces:**
- Produces: the existing method names keep their signatures, plus a return value telling callers whether the entry was stored:
  - `L2Cache::set(&self, path, entry, ttl) -> Result<bool, redis::RedisError>`
  - `L1Cache::insert(&self, path, entry, ttl) -> bool`
  - `MetadataIndex::index_set(&self, path, meta, ttl) -> Result<bool, redis::RedisError>`
  - Update call sites in `src/store/mod.rs` (lines ~312, ~667, ~791 and the write path); they ignore the bool except for a `debug!` log.

- [ ] **Step 1: Write the failing tests:**
  - `l2_set_ignores_older_version`: set v2, then v1 → `get` returns v2's content and version; second `set` returns `Ok(false)`.
  - `l2_set_accepts_newer_version`: v1 then v2 → v2.
  - `index_set_ignores_older_version`: index v2 then v1 → `index_list` shows version 2.
  - Unit `l1_insert_ignores_older_version`: insert v2 then v1 → `get` returns v2; returns `false`.
  - `stale_read_backfill_does_not_regress_l2` (end-to-end): write v1 and v2 via `Store::write`, then call the read-backfill path with a v1 entry (call `l2.set` with the v1 entry as the backfill would) → HTTP GET returns v2.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement.**
  - **L2:** a single `redis::Script`. If `GET gfs:v:{path}` is present and ≥ `ARGV[version]`, return 0. Otherwise `SET gfs:{path} <bytes> EX ttl` and `SET gfs:v:{path} <version> EX ttl`, then return 1. `L2Cache::delete` keeps deleting both keys.
  - **L1:** `moka::future::Cache::entry(key).and_compute_with` keeps the existing entry when its `meta.version` ≥ the new one.
  - **Index:** the same guard in Lua over its hash field holding the version (read `metadata_index.rs` for the exact key layout).
- [ ] **Step 4: Run** `cargo test --test unit && cargo test --test integration` → PASS.
- [ ] **Step 5: Commit** `fix(cache): never replace a cached entry with an older version`

### Task 6: Refuse to start on backends that ignore preconditions

**Files:**
- Modify: `src/store/mod.rs` (`Store::new` / `new_with_l3` call the probe before spawning workers)
- Create: `src/store/backend_check.rs` (declare in `mod.rs`)
- Test: `tests/integration/backend_check_test.rs` (register in `main.rs`)
- Modify: `README.md` (supported backends), `ARCHITECTURE.md`

**Interfaces:**
- Consumes: `L3Store::put_conditional`, `L3Store::delete`, `PutCondition::IfAbsent` (Task 2).
- Produces: `pub async fn verify_conditional_writes(l3: &L3Store) -> Result<(), StoreError>`, which returns `StoreError::Internal("S3 backend does not enforce conditional writes (If-None-Match); refusing to start because concurrent writes could be lost")`.

- [ ] **Step 1: Write the failing tests:**
  - `probe_passes_on_seaweedfs`: `verify_conditional_writes` → Ok, and no object remains under `.cambiumdb/probe/` afterwards (`list_objects_v2` with that prefix is empty).
  - `probe_rejects_localstack_3_0`: start `localstack/localstack:3.0` (S3 only) through the existing testcontainers-modules LocalStack image → `verify_conditional_writes` returns `Err(StoreError::Internal(msg))` with `msg` containing `"does not enforce conditional writes"`.
  - `store_new_fails_on_unsafe_backend`: `Store::new_with_s3_client` against that LocalStack → `Err`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement.** Key `.cambiumdb/probe/{uuid v4}`: put `IfAbsent` → must be Ok; put `IfAbsent` again → must be `Err(PreconditionFailed)`, anything else fails the check; always attempt `delete` of the key before returning. Errors other than `PreconditionFailed` on the second put (network, auth) are returned as `StoreError::S3` so that misconfiguration isn't reported as an unsafe backend.
- [ ] **Step 4: Update docs.** README "Configuration": supported backends are AWS S3 and SeaweedFS ≥ 3.97 (verified); any other S3-compatible store must pass the startup check. ARCHITECTURE: one line on the probe.
- [ ] **Step 5: Run** `cargo test --test unit && cargo test --test integration` → PASS; `docker compose up --build`, then the README curl examples still return 200 / 409 as documented.
- [ ] **Step 6: Commit** `feat(store): refuse to start on S3 backends that ignore conditional writes`
