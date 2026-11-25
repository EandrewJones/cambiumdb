//! Commit protocol: S3 conditional writes are the single commit point.
//!
//! Every write becomes durable, and gets its version, only when a conditional
//! `PutObject` succeeds. The version is read from S3 (`HeadObject`) and the put is
//! fenced on the ETag that HEAD returned, so two writers can never both commit the
//! same version of a path.
//!
//! - [`Expect::Version(0)`](Expect::Version) — create only (`If-None-Match: *`).
//! - [`Expect::Version(v)`](Expect::Version), v > 0 — compare-and-set: commit
//!   version v + 1 only if the current version is v; otherwise `VersionConflict`.
//! - [`Expect::Any`] — unconditional: commit current + 1, retrying lost races up to
//!   [`MAX_COMMIT_ATTEMPTS`] times with jittered backoff, then `Contended`.

use super::l3::{L3Error, L3Head, L3Store, PutCondition};
use super::types::{now_ms, ObjectMeta};
use super::StoreError;
use bytes::Bytes;
use rand::RngExt;
use std::time::Duration;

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
            let meta = new_meta(path, content, content_type, 1);
            match put(l3, path, content, &meta, PutCondition::IfAbsent).await? {
                true => Ok(meta),
                false => Err(conflict(l3, path, 0).await?),
            }
        }
        Expect::Version(expected) => {
            let head = head(l3, path).await?;
            let actual = head.as_ref().map_or(0, |h| h.meta.version);
            let Some(head) = head.filter(|_| actual == expected) else {
                return Err(StoreError::VersionConflict { expected, actual });
            };
            let meta = new_meta(path, content, content_type, expected + 1);
            match put(l3, path, content, &meta, if_match(path, head)?).await? {
                true => Ok(meta),
                false => Err(conflict(l3, path, expected).await?),
            }
        }
        Expect::Any => {
            for attempt in 1..=MAX_COMMIT_ATTEMPTS {
                let (version, cond) = match head(l3, path).await? {
                    None => (1, PutCondition::IfAbsent),
                    Some(h) => (h.meta.version + 1, if_match(path, h)?),
                };
                let meta = new_meta(path, content, content_type, version);
                if put(l3, path, content, &meta, cond).await? {
                    return Ok(meta);
                }
                if attempt < MAX_COMMIT_ATTEMPTS {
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

fn new_meta(path: &str, content: &Bytes, content_type: &str, version: u64) -> ObjectMeta {
    ObjectMeta {
        path: path.to_string(),
        content_type: content_type.to_string(),
        version,
        updated_at: now_ms(),
        size: content.len() as u64,
    }
}

/// Conditional put. `Ok(false)` means the precondition failed (another writer won).
async fn put(
    l3: &L3Store,
    path: &str,
    content: &Bytes,
    meta: &ObjectMeta,
    cond: PutCondition,
) -> Result<bool, StoreError> {
    match l3.put_conditional(path, content, meta, cond).await {
        Ok(_) => Ok(true),
        Err(L3Error::PreconditionFailed) => Ok(false),
        Err(e) => Err(StoreError::S3(e.to_string())),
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

/// After a lost race, re-HEAD so the conflict reports the winner's version.
async fn conflict(l3: &L3Store, path: &str, expected: u64) -> Result<StoreError, StoreError> {
    let actual = head(l3, path).await?.map_or(0, |h| h.meta.version);
    Ok(StoreError::VersionConflict { expected, actual })
}
