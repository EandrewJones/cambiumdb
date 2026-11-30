# Unique-ETag Envelope Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make every stored object's bytes unique per write, so S3 `If-Match` fences on the write, not on the content. Add an in-process per-path write lock. Close the LIST gap left by write-path index eviction.

**Architecture:**
- `L3Store` wraps every body it puts in a fixed 20-byte frame: 4 magic bytes, then a fresh 16-byte nonce, then the content.
- It marks framed objects with the S3 metadata entry `cambiumdb-format: 1`, and strips the frame on read.
- Framing lives entirely inside `l3.rs` plus a pure `frame.rs`. Callers keep seeing content bytes and content sizes.
- A `PathLocks` map in `Store` serialises commits to the same path within one process. It is for efficiency only; correctness stays with the S3 conditional put.

**Tech Stack:** Rust, aws-sdk-s3, tokio, uuid v4, testcontainers (SeaweedFS 4.55, Redis).

**Spec:**
- Decisions made in conversation on 2026-11-25/26, building on `docs/superpowers/plans/2026-11-25-s3-commit-point.md` (the prior plan; its Global Constraints still apply).
- If-Match compares ETags, and for normal uploads the ETag is MD5(body). So identical bodies fence identically: same-content rewrites can both commit, and content ABA (X → Y → X) lets a stale ETag pass. The fix is to make the bodies unique.
- The bucket is private storage: nothing reads it except CambiumDB, so the on-disk format is ours to choose.
- Distributed locks were rejected (they need fencing that S3 can only provide via the ETag). The in-process lock only removes same-instance races.

## Global Constraints

- Branch `s3-commit-point`. Commit per task. **Never push.**
- Frame layout: `b"CDB\x01"` (4 bytes) followed by 16 nonce bytes (`Uuid::new_v4().as_bytes()`, fresh per put call), then the content. `FRAME_LEN = 20`.
- Metadata marker: key `cambiumdb-format`, value `1`. An object without it is unframed and returned as-is. No migration step; an unframed object becomes framed on its next write.
- Framing never changes `ObjectMeta.size` or `Object.content` as callers see them. Sizes are content sizes.
- The `cambiumdb-commit-id` metadata and the commit protocol in `commit.rs` are unchanged. The nonce is independent of the commit id.
- Tests get S3 via `common::shared_s3_client().await` (fresh client per call; never cache a client in a static).
- Verification gate for every task: `cargo fmt -- --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --test unit`, `cargo test --test integration`.

## Review Focus

1. **Empty content:** a framed empty body is exactly 20 bytes and reads back as empty with size 0. Test `encode_decode_empty` (Task 1).
2. **Legacy body that happens to start with the magic:** an unframed object (no `cambiumdb-format`) whose body begins `CDB\x01` must be returned byte-for-byte. Test `unframed_object_with_magic_prefix_is_read_as_is` (Task 1).
3. **Corrupt framed object:** `cambiumdb-format: 1` with a body shorter than 20 bytes or with wrong magic is an error, never silently truncated content. Test `malformed_frame_is_an_error` (Task 1).
4. **Cancelled lock waiter:** a request dropped while waiting for a path lock must not leak a map entry. Test `cancelled_waiter_does_not_leak` (Task 2).
5. **Failed write releases the lock:** a `VersionConflict` must not hold the path lock. Test `failed_conditional_write_releases_lock` (Task 2).

---

### Task 1: Frame stored bodies so ETags are unique per write

**Files:**
- Create: `src/store/frame.rs` (register `pub mod frame;` in `src/store/mod.rs`)
- Modify: `src/store/l3.rs` (`put`, `put_conditional`, `get`, `head`, `exists`, `list`, `L3Error`)
- Test: `tests/unit/frame_test.rs` (register in `tests/unit/main.rs`), `tests/integration/l3_conditional_test.rs`, `tests/integration/commit_test.rs`
- Docs: `ARCHITECTURE.md`

**Interfaces:**
- Produces in `cambiumdb_server::store::frame`:
  - `pub const MAGIC: [u8; 4] = *b"CDB\x01";`
  - `pub const FRAME_LEN: usize = 20;`
  - `pub const FORMAT_KEY: &str = "cambiumdb-format";`
  - `pub const FORMAT_V1: &str = "1";`
  - `pub fn encode(content: &Bytes) -> Bytes` (fresh nonce each call, one allocation)
  - `pub fn decode(stored: Bytes) -> Result<Bytes, FrameError>` (zero-copy `stored.slice(FRAME_LEN..)`)
  - `pub fn content_size(stored_size: u64) -> u64` (saturating subtract of `FRAME_LEN`)
  - `#[derive(Debug, thiserror::Error)] pub enum FrameError { #[error("frame too short")] TooShort, #[error("bad frame magic")] BadMagic }`
- Produces in `l3.rs`: `L3Error::CorruptFrame { path: String, reason: FrameError }` with message `stored object {path} has a malformed CambiumDB frame: {reason}`.
- Signatures of `put`, `put_conditional`, `get`, `head`, `exists` and `list` are unchanged.

- [ ] **Step 1: Write failing unit tests** in `tests/unit/frame_test.rs`:
  - `encode_decode_round_trip`: `decode(encode(&b"hello"))` equals `b"hello"`, and `encode(..).len() == 5 + FRAME_LEN`.
  - `encode_decode_empty`: `encode(&Bytes::new()).len() == FRAME_LEN`, and decode gives an empty result.
  - `encode_is_unique_per_call`: two `encode` calls on the same content produce different bytes.
  - `decode_rejects_short`: a 19-byte input gives `Err(FrameError::TooShort)`.
  - `decode_rejects_bad_magic`: 20 zero bytes give `Err(FrameError::BadMagic)`.
  - `content_size_saturates`: `content_size(25) == 5` and `content_size(3) == 0`.

- [ ] **Step 2: Write failing integration tests** in `tests/integration/l3_conditional_test.rs`:
  - `same_content_rewrite_changes_etag`:
    1. Put `X` with `IfAbsent`; the ETag is `e1`.
    2. Put `X` with `IfMatch(e1)`; the ETag is `e2`, and `e2 != e1`.
    3. Put `X` with `IfMatch(e1)` again; this must give `Err(L3Error::PreconditionFailed)`.
  - `content_aba_rejects_stale_etag`: put `X` (`e1`), then `Y` with `IfMatch(e1)` (`e2`), then `X` with `IfMatch(e2)` (`e3`). A put of `Z` with `IfMatch(e1)` must give `PreconditionFailed`.
  - `framed_object_round_trips`: after a `put_conditional` of 11 bytes:
    - `get` returns the exact bytes with `meta.size == 11`.
    - `head(..).meta.size == 11`.
    - `exists(..).size == 11`.
    - The `list` entry for the key has `size == 11`.
  - `unframed_object_with_magic_prefix_is_read_as_is`: write `b"CDB\x01legacy-body-bytes"` with the raw SDK client (`common::shared_s3_client().await.put_object()`, no metadata). `get` must return those exact bytes.
  - `malformed_frame_is_an_error`: write `b"short"` with the raw SDK client and metadata `cambiumdb-format=1`. `get` must return `Err(L3Error::CorruptFrame { .. })`.

  And in `tests/integration/commit_test.rs`:
  - `concurrent_same_content_cas_has_one_winner`:
    1. Commit v1, then spawn 8 tasks (with `tokio::spawn`), each running `commit(&l3, &path, &same_body, "text/plain", Expect::Version(1))`.
    2. Exactly one returns `Ok` with version 2.
    3. Every other result is `VersionConflict { expected: 1, actual: 2 }` or `Contended`.
    4. A final `head` shows version 2.

- [ ] **Step 3: Run and confirm the failures.**
  - Run: `cargo test --test unit frame_test` (fails to compile: there is no `frame` module yet).
  - Run: `cargo test --test integration l3_conditional_test commit_test`.
  - Expected: `same_content_rewrite_changes_etag`, `content_aba_rejects_stale_etag` and `concurrent_same_content_cas_has_one_winner` fail on main's behaviour, with ETags equal or more than one winner.

- [ ] **Step 4: Implement `frame.rs`, then wire it into `l3.rs`.**
  - `put` and `put_conditional` send `frame::encode(content)` and add `FORMAT_KEY=FORMAT_V1` to the metadata. `build_put_metadata` is the single place that inserts it.
  - `get` decodes only when the metadata has `FORMAT_KEY == FORMAT_V1`; it reports `size` from the decoded content.
  - `head` and `exists` report `content_size(content_length)` only when framed.
  - `list` cannot see metadata, so it reports `content_size(size)` for every key. The ARCHITECTURE note below records that unframed legacy objects show 20 bytes short in S3-fallback listings until they are rewritten.

- [ ] **Step 5: Run the verification gate.** Everything passes, including `backend_check_test` (the probe now writes framed bodies).

- [ ] **Step 6: Update `ARCHITECTURE.md`.**
  - Add a "Storage format" subsection under the write path covering:
    - the frame layout and the `cambiumdb-format` marker;
    - why the frame exists: If-Match compares ETags, an ETag is a content hash, so identical bodies would fence identically;
    - that unframed objects are read as-is and framed on their next write;
    - the S3-fallback LIST size note;
    - that the bucket is CambiumDB-private, so other tools must go through the API.
  - Remove any wording that treats same-content or content-ABA as an open limitation.

- [ ] **Step 7: Commit**
  ```bash
  git add src/store/frame.rs src/store/mod.rs src/store/l3.rs tests/unit/frame_test.rs tests/unit/main.rs tests/integration/l3_conditional_test.rs tests/integration/commit_test.rs ARCHITECTURE.md
  git commit -m "fix(l3): frame stored bodies so every write has a unique ETag"
  ```
  The commit body names both holes (same-content double commit, content ABA) and the tests that pin them.

---

### Task 2: Serialise same-path commits within a process

**Files:**
- Create: `src/store/path_locks.rs` (register `pub mod path_locks;`)
- Modify: `src/store/mod.rs` (a `path_locks: PathLocks` field on `Store`, initialised in `new_with_l3`; `Store::write`)
- Test: `tests/unit/path_locks_test.rs` (register in `tests/unit/main.rs`), `tests/integration/commit_test.rs`
- Docs: `ARCHITECTURE.md`

**Interfaces:**
- Produces in `cambiumdb_server::store::path_locks`:
  - `#[derive(Default)] pub struct PathLocks`
  - `pub async fn lock(&self, path: &str) -> PathGuard`
  - `pub fn len(&self) -> usize`
  - `pub fn is_empty(&self) -> bool`
  - `pub struct PathGuard` (releases on drop)
- Invariant: a path's map entry exists only while a guard or a waiter for that path exists, including waiters whose future was dropped. Use `Arc<tokio::sync::Mutex<()>>` per path inside a `std::sync::Mutex<HashMap<..>>`, and remove the entry on release when no other `Arc` holder remains.
- Consumes: `commit(..)` from `commit.rs`, unchanged.

- [ ] **Step 1: Write failing unit tests** (`#[tokio::test]`) in `tests/unit/path_locks_test.rs`:
  - `same_path_serializes`:
    1. Hold a guard on `"a"`.
    2. A spawned `lock("a")` is still pending after `tokio::time::sleep(50ms)` (check with `JoinHandle::is_finished() == false`).
    3. After the guard is dropped, it completes within 1 s.
  - `different_paths_do_not_block`: holding `"a"`, `lock("b")` completes within 100 ms.
  - `entries_removed_after_release`: after 10 contended lockers on `"a"` all finish, `is_empty()`.
  - `cancelled_waiter_does_not_leak`: hold `"a"`, spawn a waiter, `abort()` it and await it, then drop the guard. `is_empty()` must be true.

- [ ] **Step 2: Write integration tests** in `tests/integration/commit_test.rs`:
  These go through one `common::start_service().await` instance over HTTP, following the pattern in `cache_monotonic_test.rs`.
  - `concurrent_writes_one_instance_all_commit`: 16 `tokio::spawn`ed unconditional PUTs to the same path, each with a distinct body. All return 200, and the set of returned `version` values equals `1..=16`.
  - `failed_conditional_write_releases_lock`:
    1. PUT v1, then PUT with `X-If-Version: 7` and expect 409.
    2. An unconditional PUT then returns 200 with version 2 within 5 s (wrap it in `tokio::time::timeout`).

- [ ] **Step 3: Run the tests.** The unit tests fail to compile (no module). The integration tests may already pass; they are regression guards.

- [ ] **Step 4: Implement `PathLocks`.** In `Store::write`, hold `self.path_locks.lock(path).await` across the `commit(..)` call only. Drop it before the cache updates, which the monotonic caches already order.

- [ ] **Step 5: Run the verification gate.**

- [ ] **Step 6: Update `ARCHITECTURE.md`** with one paragraph: same-path commits are serialised per process to avoid losing-racer latency (1–5 s on SeaweedFS). This is an efficiency measure only; cross-instance races are still decided by the S3 conditional put.

- [ ] **Step 7: Commit**
  ```bash
  git add src/store/path_locks.rs src/store/mod.rs tests/unit/path_locks_test.rs tests/unit/main.rs tests/integration/commit_test.rs ARCHITECTURE.md
  git commit -m "perf(store): serialise same-path commits within a process"
  ```

---

### Task 3: Re-cache after write-path eviction

**Files:**
- Modify: `src/store/mod.rs`, in `Store::write`: the three `CacheWrite::NewerCached` branches (L1 invalidate, L2 delete, index delete)
- Test: `tests/integration/cache_monotonic_test.rs` (`write_evicts_cached_newer_version`)
- Docs: `ARCHITECTURE.md` (remove the LIST-gap limitation if it is listed)

**Interfaces:**
- Consumes: the existing `l1_insert`, `l2_set`, `index_set` and `CacheWrite`.
- Produces: no new API.

- [ ] **Step 1: Extend the failing test.** At the end of `write_evicts_cached_newer_version`, add:
  - The prefix listing from `reader` contains an object whose `path == path` and `version == 4`. Today it fails, because the index entry was evicted and not rewritten.
  - `common::l2_cache().await.get(&path)` returns an entry with `meta.version == 4`.

- [ ] **Step 2: Run** `cargo test --test integration write_evicts_cached_newer_version`. Expected: FAIL on the new listing assertion.

- [ ] **Step 3: Implement.** In each `NewerCached` branch, after a successful evict, retry the same insert or set once.
  - If the retry reports `NewerCached` again, a concurrent stale writer is involved. Log at `warn`, evict again, and leave the tier empty.
  - Do not loop.

- [ ] **Step 4: Run the verification gate.**

- [ ] **Step 5: Commit**
  ```bash
  git add src/store/mod.rs tests/integration/cache_monotonic_test.rs ARCHITECTURE.md
  git commit -m "fix(cache): re-cache a committed write after evicting a stale newer entry"
  ```

---

## Final verification (after all tasks)

- The full gate passes, and `backend_check_test` passes 3 runs in a row.
- Compose smoke test:
  1. `docker compose up --build -d`.
  2. Run the README curls: the first write returns `{"version":1}`, and `X-If-Version: 1` returns version 2.
  3. Rewrite the same content with `X-If-Version: 2`, which must return version 3. Retrying the same request with `X-If-Version: 2` must return 409.
  4. `docker compose down -v`.
