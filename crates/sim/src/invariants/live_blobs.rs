//! Invariant 14, its blob half: every blob a live entry of the replayed history refers to is
//! stored.
//!
//! The checker's model is built from the log alone (deleted slots read from `history`), so
//! its live entries are exactly what the current index, every retained checkpoint and every
//! `state_at` at or above the floor may read. From PR 3 garbage collection deletes blobs at or
//! below the floor unless the floor's summary pins them; this is the check that a blob it
//! deleted was not live. The rest of 14 (inline entries and eligible checkpoints resolving
//! with matching CRC or SHA-256) comes with the trim profile.
use super::{fail, InvariantViolation, Model};
use crate::storage_model::StorageModel;
use cambiumdb_core::keys;
use cambiumdb_core::types::{Location, Namespace};

pub(super) fn check_live_blobs_present(
    storage: &StorageModel,
    ns: &Namespace,
    model: &Model,
) -> Result<(), InvariantViolation> {
    for (path, e) in &model.entries {
        let Location::Blob { segment, hash } = e.location else {
            continue;
        };
        let key = keys::blob(ns, segment, &hash);
        if !storage.objects().contains_key(&key) {
            return fail(
                14,
                format!(
                    "{} is live (version {}) but its blob {} is not stored",
                    path.as_str(),
                    e.version.0,
                    key.as_str()
                ),
            );
        }
    }
    Ok(())
}
