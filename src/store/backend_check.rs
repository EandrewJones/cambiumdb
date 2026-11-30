//! Startup probe: refuse to run on an S3 backend that ignores conditional writes.
//!
//! Every write commits through an S3 conditional put ([`super::commit`]). A
//! backend that accepts `If-None-Match` / `If-Match` but does not enforce them
//! (LocalStack 3.0 ignores them; SeaweedFS 3.97 enforces them only sequentially)
//! would let concurrent writers overwrite each other silently, so the store
//! checks before it starts. Both conditions are checked: creates commit through
//! `If-None-Match`, updates through `If-Match`, and backends have shipped the
//! two separately.

use super::l3::{L3Error, L3Store, PutCondition};
use super::types::ObjectMeta;
use super::StoreError;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::OnceCell;

/// Prefix for probe objects; each probe uses fresh keys and deletes them.
const PROBE_PREFIX: &str = ".cambiumdb/probe/";

/// Number of simultaneous conditional puts per round of the concurrent check.
const CONCURRENT_PUTS: usize = 8;

/// Rounds of the concurrent create-only check, each on a fresh key. The first round mostly
/// opens connections: one request rides the connection left warm by the
/// sequential check and finishes before the rest connect, so a non-atomic
/// backend (SeaweedFS 3.97) can pass it. Later rounds race on warm connections.
const CONCURRENT_ROUNDS: usize = 3;

const UNSAFE_BACKEND: &str = "S3 backend does not enforce conditional writes (If-None-Match / If-Match); refusing to start because concurrent writes could be lost";

/// A well-formed ETag that no probe object has: an `If-Match` on it must fail.
const STALE_ETAG: &str = "\"deadbeefdeadbeefdeadbeefdeadbeef\"";

/// `(endpoint, bucket)`, from [`L3Store::backend_id`].
type BackendId = (String, String);

/// Backends (by [`L3Store::backend_id`]) that passed the probe in this process.
/// A cell is set only on success, so a failed probe runs again next time, and
/// concurrent callers for one backend wait for a single in-flight probe.
static VERIFIED: LazyLock<Mutex<HashMap<BackendId, Arc<OnceCell<()>>>>> =
    LazyLock::new(Default::default);

/// [`probe_conditional_writes`], run at most once per backend per process: the
/// concurrent check can take seconds on SeaweedFS, and every `Store` calls this.
/// A backend that cannot be identified is probed every time.
pub async fn verify_conditional_writes(l3: &L3Store) -> Result<(), StoreError> {
    let Some(backend) = l3.backend_id() else {
        tracing::warn!("cannot identify the S3 backend; probing conditional writes uncached");
        return probe_conditional_writes(l3).await;
    };
    let cell = VERIFIED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(backend)
        .or_default()
        .clone();
    cell.get_or_try_init(|| probe_conditional_writes(l3))
        .await
        .map(|_| ())
}

/// Verify that the backend enforces `If-None-Match: *` and `If-Match`, both for
/// sequential puts and for concurrent puts to one key. Uncached; see
/// [`verify_conditional_writes`].
///
/// Returns [`StoreError::Internal`] when the backend accepts a put it should have
/// rejected, and [`StoreError::S3`] for any other failure (network, auth, ...)
/// so that misconfiguration is not reported as an unsafe backend. Probe objects
/// are deleted whether or not the check passes.
pub async fn probe_conditional_writes(l3: &L3Store) -> Result<(), StoreError> {
    let key = probe_key();
    let sequential = check_sequential(l3, &key).await;
    cleanup(l3, &key).await;
    sequential?;

    for _ in 0..CONCURRENT_ROUNDS {
        let key = probe_key();
        let concurrent = race(l3, &key, PutCondition::IfAbsent, 1).await;
        cleanup(l3, &key).await;
        concurrent?;
    }

    // Updates commit through If-Match, which backends have shipped separately
    // from If-None-Match. This round runs on connections the rounds above warmed.
    let key = probe_key();
    let concurrent = check_concurrent_if_match(l3, &key).await;
    cleanup(l3, &key).await;
    concurrent
}

fn probe_key() -> String {
    format!("{PROBE_PREFIX}{}", uuid::Uuid::new_v4())
}

/// One conditional probe put recording `version` (so a test can see which puts
/// landed). Returns the new ETag.
async fn put(l3: &L3Store, key: &str, cond: PutCondition, version: u64) -> Result<String, L3Error> {
    let meta = ObjectMeta {
        path: key.to_string(),
        content_type: "application/octet-stream".to_string(),
        version,
        updated_at: 0,
        size: 0,
    };
    let commit_id = uuid::Uuid::new_v4().to_string();
    // `L3Store` frames every body with a fresh nonce, so each probe put already
    // has a unique, non-empty stored body (and so a unique ETag) whatever we
    // pass here. Using the commit id keeps the content distinct as well.
    // (Non-empty matters on LocalStack 3.0, which answers an empty conditional
    // put with a 500.)
    let body = Bytes::from(commit_id.clone());
    l3.put_conditional(key, &body, &meta, cond, &commit_id)
        .await
}

/// Create `key` at version 1 and return its ETag (from the put, or a HEAD if the
/// backend's put response carries none).
async fn create(l3: &L3Store, key: &str) -> Result<String, StoreError> {
    let etag = put(l3, key, PutCondition::IfAbsent, 1)
        .await
        .map_err(|e| s3_error("first create-only put", e))?;
    if !etag.is_empty() {
        return Ok(etag);
    }
    match l3.head(key).await {
        Ok(Some(head)) if !head.etag.is_empty() => Ok(head.etag),
        Ok(_) => Err(StoreError::S3(
            "conditional-write probe: HeadObject returned no ETag for the probe object".to_string(),
        )),
        Err(e) => Err(s3_error("head after create", e)),
    }
}

fn s3_error(step: &str, e: L3Error) -> StoreError {
    StoreError::S3(format!("conditional-write probe, {step}: {e}"))
}

fn unsafe_backend() -> StoreError {
    StoreError::Internal(UNSAFE_BACKEND.to_string())
}

/// A put the backend must reject with a precondition failure.
fn expect_rejected(result: Result<String, L3Error>, step: &str) -> Result<(), StoreError> {
    match result {
        Ok(_) => Err(unsafe_backend()),
        Err(L3Error::PreconditionFailed) => Ok(()),
        Err(e) => Err(s3_error(step, e)),
    }
}

/// On a fresh `key`: create it (version 1); create it again, which must be
/// rejected; put with a stale `If-Match`, which must be rejected; then put with
/// the real ETag, which must succeed. Leaves `key` at version 2 on a safe backend.
pub async fn check_sequential(l3: &L3Store, key: &str) -> Result<(), StoreError> {
    let etag = create(l3, key).await?;
    expect_rejected(
        put(l3, key, PutCondition::IfAbsent, 1).await,
        "second create-only put",
    )?;
    expect_rejected(
        put(l3, key, PutCondition::IfMatch(STALE_ETAG.to_string()), 2).await,
        "put with a stale If-Match",
    )?;
    match put(l3, key, PutCondition::IfMatch(etag), 2).await {
        Ok(_) => Ok(()),
        // Rejecting the current ETag is not a lost write, but it is not
        // If-Match semantics either; the commit protocol cannot run on it.
        Err(L3Error::PreconditionFailed) => Err(unsafe_backend()),
        Err(e) => Err(s3_error("put with the current If-Match", e)),
    }
}

/// On a fresh `key`: create it, then race `CONCURRENT_PUTS` puts with
/// `If-Match` on its ETag. At most one may win.
pub async fn check_concurrent_if_match(l3: &L3Store, key: &str) -> Result<(), StoreError> {
    let etag = create(l3, key).await?;
    race(l3, key, PutCondition::IfMatch(etag), 2).await
}

/// Race [`CONCURRENT_PUTS`] puts under `cond` on one key: at most one may win.
///
/// Each put runs in its own task. Polled together in one task (`join_all`) the
/// requests are signed and sent one after another and reach the server nearly
/// sequentially, which SeaweedFS 3.97 then passes.
async fn race(l3: &L3Store, key: &str, cond: PutCondition, version: u64) -> Result<(), StoreError> {
    let tasks: Vec<_> = (0..CONCURRENT_PUTS)
        .map(|_| {
            let l3 = l3.clone();
            let key = key.to_string();
            let cond = cond.clone();
            tokio::spawn(async move { put(&l3, &key, cond, version).await })
        })
        .collect();

    let mut winners = 0;
    for task in tasks {
        let result = task
            .await
            .map_err(|e| StoreError::Internal(format!("conditional-write probe task: {e}")))?;
        match result {
            Ok(_) => winners += 1,
            Err(L3Error::PreconditionFailed) => {}
            Err(e) => return Err(s3_error("concurrent conditional put", e)),
        }
    }
    // Zero winners passes: every put was rejected, which is safe (no write was
    // lost). AWS can reject all racers with 409 ConditionalRequestConflict, which
    // `put_conditional` already reports as PreconditionFailed.
    if winners > 1 {
        return Err(unsafe_backend());
    }
    Ok(())
}

async fn cleanup(l3: &L3Store, key: &str) {
    if let Err(e) = l3.delete(key).await {
        tracing::warn!(key, error = %e, "failed to delete conditional-write probe object");
    }
}
