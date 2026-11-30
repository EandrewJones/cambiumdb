//! Commit protocol: S3 conditional writes are the single commit point.
//!
//! Every write becomes durable, and gets its version, only when a conditional
//! `PutObject` succeeds. The version is read from S3 (`HeadObject`) and the put is
//! fenced on the ETag that HEAD returned, so two writers can never both commit the
//! same version of a path.
//!
//! - [`Expect::Version(0)`](Expect::Version) — create only (`If-None-Match: *`).
//! - [`Expect::Version(v)`](Expect::Version), v > 0 — compare-and-set: commit
//!   version v + 1 only if the current version is v; otherwise `VersionConflict`
//!   (or `Contended` when a lost put finds version v again; see `lost_race`).
//! - [`Expect::Any`] — unconditional: commit current + 1, retrying lost races up to
//!   [`MAX_COMMIT_ATTEMPTS`] times with jittered backoff, then `Contended`.
//!
//! Each put attempt carries a unique `cambiumdb-commit-id`, so when the SDK resends a
//! put that already committed and gets a 412, we recognise our own write instead of
//! reporting a false conflict or committing twice — but only while the object
//! still carries our id. If another writer commits in between, a write whose
//! response was lost may still be reported as a conflict, `Contended` or an S3
//! error, or (for [`Expect::Any`]) be committed twice; an S3 error from a commit
//! is indeterminate — the write may have committed.

use super::l3::{L3Error, L3Head, L3Store, PutCondition};
use super::types::{now_ms, ObjectMeta};
use super::StoreError;
use bytes::Bytes;
use rand::RngExt;
use std::time::Duration;
use uuid::Uuid;

/// What the caller expects the path's current version to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expect {
    /// Unconditional write: commit on top of whatever version is current.
    Any,
    /// Conditional write: `0` means the path must not exist; `v > 0` means the
    /// current version must equal `v`.
    Version(u64),
}

/// How many times an [`Expect::Any`] commit tries before returning `Contended`.
pub const MAX_COMMIT_ATTEMPTS: u32 = 8;

/// Jittered backoff bounds between [`Expect::Any`] attempts, in milliseconds.
const BACKOFF_MIN_MS: u64 = 5;
const BACKOFF_MAX_MS: u64 = 50;

/// Commit `content` to `path` in S3, honouring `expect`. Returns the committed
/// metadata (version, `updated_at`, size, content type).
pub async fn commit(
    l3: &L3Store,
    path: &str,
    content: &Bytes,
    content_type: &str,
    expect: Expect,
) -> Result<ObjectMeta, StoreError> {
    match expect {
        Expect::Version(0) => {
            match attempt(l3, path, content, content_type, 1, PutCondition::IfAbsent).await? {
                PutOutcome::Committed(meta) => Ok(meta),
                PutOutcome::Lost { actual } => Err(lost_race(path, 0, actual)),
            }
        }
        Expect::Version(expected) => {
            let head = head(l3, path).await?;
            let actual = head.as_ref().map_or(0, |h| h.meta.version);
            let Some(head) = head.filter(|_| actual == expected) else {
                return Err(StoreError::VersionConflict { expected, actual });
            };
            let cond = if_match(path, head)?;
            match attempt(l3, path, content, content_type, expected + 1, cond).await? {
                PutOutcome::Committed(meta) => Ok(meta),
                PutOutcome::Lost { actual } => Err(lost_race(path, expected, actual)),
            }
        }
        Expect::Any => {
            for n in 1..=MAX_COMMIT_ATTEMPTS {
                let (version, cond) = match head(l3, path).await? {
                    None => (1, PutCondition::IfAbsent),
                    Some(h) => (h.meta.version + 1, if_match(path, h)?),
                };
                if let PutOutcome::Committed(meta) =
                    attempt(l3, path, content, content_type, version, cond).await?
                {
                    return Ok(meta);
                }
                if n < MAX_COMMIT_ATTEMPTS {
                    let ms = rand::rng().random_range(BACKOFF_MIN_MS..=BACKOFF_MAX_MS);
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
            }
            Err(StoreError::Contended {
                path: path.to_string(),
            })
        }
    }
}

/// The error for a conditional commit whose put lost, given the version the
/// re-HEAD found.
///
/// Usually that is another writer's version: a conflict. But the object can
/// change and come back to the expected version before the re-HEAD (deleted
/// for a create-only put; deleted and rewritten up to `expected` for a
/// compare-and-set), and `VersionConflict { expected: v, actual: v }` would tell
/// the caller its expectation held when the write was refused. Report that case
/// as `Contended`, which asks the caller to retry.
fn lost_race(path: &str, expected: u64, actual: u64) -> StoreError {
    if actual == expected {
        StoreError::Contended {
            path: path.to_string(),
        }
    } else {
        StoreError::VersionConflict { expected, actual }
    }
}

/// Result of one conditional put attempt.
#[derive(Debug)]
pub enum PutOutcome {
    /// The object now holds this attempt's write.
    Committed(ObjectMeta),
    /// Another writer won; `actual` is the current version (0 if absent).
    Lost { actual: u64 },
}

/// One conditional put under a fresh commit id. A precondition failure is resolved
/// with [`resolve_precondition_failure`], so an SDK retry of a put that already
/// committed still counts as committed.
async fn attempt(
    l3: &L3Store,
    path: &str,
    content: &Bytes,
    content_type: &str,
    version: u64,
    cond: PutCondition,
) -> Result<PutOutcome, StoreError> {
    let attempt_id = Uuid::new_v4().to_string();
    let meta = new_meta(path, content, content_type, version);
    match l3
        .put_conditional(path, content, &meta, cond, &attempt_id)
        .await
    {
        Ok(_) => Ok(PutOutcome::Committed(meta)),
        Err(L3Error::PreconditionFailed) => {
            resolve_precondition_failure(l3, path, &attempt_id).await
        }
        Err(e) => Err(StoreError::S3(e.to_string())),
    }
}

/// After a precondition failure, re-HEAD: if the object carries `attempt_id`, the
/// write is ours (its response was lost and the SDK's resend got the 412);
/// otherwise another writer won and the conflict reports the winner's version.
pub async fn resolve_precondition_failure(
    l3: &L3Store,
    path: &str,
    attempt_id: &str,
) -> Result<PutOutcome, StoreError> {
    Ok(match head(l3, path).await? {
        Some(h) if h.commit_id.as_deref() == Some(attempt_id) => PutOutcome::Committed(h.meta),
        Some(h) => PutOutcome::Lost {
            actual: h.meta.version,
        },
        None => PutOutcome::Lost { actual: 0 },
    })
}

fn new_meta(path: &str, content: &Bytes, content_type: &str, version: u64) -> ObjectMeta {
    ObjectMeta {
        path: path.to_string(),
        content_type: content_type.to_string(),
        version,
        updated_at: now_ms(),
        size: content.len() as u64,
    }
}

async fn head(l3: &L3Store, path: &str) -> Result<Option<L3Head>, StoreError> {
    l3.head(path)
        .await
        .map_err(|e| StoreError::S3(e.to_string()))
}

/// `If-Match` on the HEAD's ETag. An empty ETag cannot fence a write, so refuse
/// rather than send `If-Match: ""`.
fn if_match(path: &str, head: L3Head) -> Result<PutCondition, StoreError> {
    if head.etag.is_empty() {
        return Err(StoreError::S3(format!(
            "HeadObject returned no ETag for {path}; cannot make a conditional write"
        )));
    }
    Ok(PutCondition::IfMatch(head.etag))
}
