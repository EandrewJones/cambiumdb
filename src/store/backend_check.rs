//! Startup probe: refuse to run on an S3 backend that ignores conditional writes.
//!
//! Every write commits through an S3 conditional put ([`super::commit`]). A
//! backend that accepts `If-None-Match` / `If-Match` but does not enforce them
//! (LocalStack 3.0 ignores them; SeaweedFS 3.97 enforces them only sequentially)
//! would let concurrent writers overwrite each other silently, so the store
//! checks before it starts.

use super::l3::{L3Error, L3Store, PutCondition};
use super::types::ObjectMeta;
use super::StoreError;
use bytes::Bytes;

/// Prefix for probe objects; each probe uses fresh keys and deletes them.
const PROBE_PREFIX: &str = ".grovefs/probe/";

/// Number of simultaneous create-only puts per round of the concurrent check.
const CONCURRENT_PUTS: usize = 8;

/// Rounds of the concurrent check, each on a fresh key. The first round mostly
/// opens connections: one request rides the connection left warm by the
/// sequential check and finishes before the rest connect, so a non-atomic
/// backend (SeaweedFS 3.97) can pass it. Later rounds race on warm connections.
const CONCURRENT_ROUNDS: usize = 3;

const UNSAFE_BACKEND: &str = "S3 backend does not enforce conditional writes (If-None-Match); refusing to start because concurrent writes could be lost";

/// Verify that the backend enforces `If-None-Match: *`, both for sequential and
/// concurrent puts to one key.
///
/// Returns [`StoreError::Internal`] when the backend accepts a put it should have
/// rejected, and [`StoreError::S3`] for any other failure (network, auth, ...)
/// so that misconfiguration is not reported as an unsafe backend. Probe objects
/// are deleted whether or not the check passes.
pub async fn verify_conditional_writes(l3: &L3Store) -> Result<(), StoreError> {
    let key = probe_key();
    let sequential = check_sequential(l3, &key).await;
    cleanup(l3, &key).await;
    sequential?;

    for _ in 0..CONCURRENT_ROUNDS {
        let key = probe_key();
        let concurrent = check_concurrent(l3, &key).await;
        cleanup(l3, &key).await;
        concurrent?;
    }
    Ok(())
}

fn probe_key() -> String {
    format!("{PROBE_PREFIX}{}", uuid::Uuid::new_v4())
}

async fn put_if_absent(l3: &L3Store, key: &str) -> Result<String, L3Error> {
    let meta = ObjectMeta {
        path: key.to_string(),
        content_type: "application/octet-stream".to_string(),
        version: 1,
        updated_at: 0,
        size: 0,
    };
    let commit_id = uuid::Uuid::new_v4().to_string();
    // Non-empty body: LocalStack 3.0 answers an empty conditional put with a 500,
    // which would be reported as an S3 error instead of an unsafe backend.
    l3.put_conditional(
        key,
        &Bytes::from_static(b"probe"),
        &meta,
        PutCondition::IfAbsent,
        &commit_id,
    )
    .await
}

fn s3_error(step: &str, e: L3Error) -> StoreError {
    StoreError::S3(format!("conditional-write probe, {step}: {e}"))
}

/// Create a key, then create it again: the second put must be rejected.
async fn check_sequential(l3: &L3Store, key: &str) -> Result<(), StoreError> {
    put_if_absent(l3, key)
        .await
        .map_err(|e| s3_error("first create-only put", e))?;
    match put_if_absent(l3, key).await {
        Ok(_) => Err(StoreError::Internal(UNSAFE_BACKEND.to_string())),
        Err(L3Error::PreconditionFailed) => Ok(()),
        Err(e) => Err(s3_error("second create-only put", e)),
    }
}

/// Race [`CONCURRENT_PUTS`] create-only puts on one fresh key: exactly one may win.
///
/// Each put runs in its own task. Polled together in one task (`join_all`) the
/// requests are signed and sent one after another and reach the server nearly
/// sequentially, which SeaweedFS 3.97 then passes.
async fn check_concurrent(l3: &L3Store, key: &str) -> Result<(), StoreError> {
    let tasks: Vec<_> = (0..CONCURRENT_PUTS)
        .map(|_| {
            let l3 = l3.clone();
            let key = key.to_string();
            tokio::spawn(async move { put_if_absent(&l3, &key).await })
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
            Err(e) => return Err(s3_error("concurrent create-only put", e)),
        }
    }
    match winners {
        1 => Ok(()),
        0 => Err(StoreError::S3(format!(
            "conditional-write probe: none of {CONCURRENT_PUTS} concurrent create-only puts to a new key succeeded"
        ))),
        _ => Err(StoreError::Internal(UNSAFE_BACKEND.to_string())),
    }
}

async fn cleanup(l3: &L3Store, key: &str) {
    if let Err(e) = l3.delete(key).await {
        tracing::warn!(key, error = %e, "failed to delete conditional-write probe object");
    }
}
