//! The checkpointer, a side machine of the serving phase (spec section 5.4, "Checkpoints").
//!
//! A checkpoint is `Index::to_checkpoint`, encoded, put with `PutIfAbsent` at
//! `ckpt/<last_segment>`. It is written when `checkpoint_due` says so (spec section 1.2): the
//! tail's bytes reach a ratio of C, the size of the last checkpoint written or loaded, with at
//! least `min_segments` segments, or the tail reaches `max_segments`. The tail is the whole
//! uncheckpointed log: recovery seeds it with the replayed segments and our fence, so an owner
//! that lives for fewer segments than the trigger still checkpoints once the tail reaches it,
//! and cold start stays bounded. The trigger is evaluated after each commit.
//!
//! C only moves when a checkpoint is confirmed written or when recovery loads one. It does not
//! affect safety, only when the next checkpoint is written.
//!
//! - **Off the commit path.** A checkpoint is its own request, with its own `ReqId`, and is
//!   never the awaited segment put: it neither delays nor is delayed by one. It also never
//!   touches the shared backoff, and it is not retried by timer.
//! - **One at a time.** While one is in flight no other starts; the counters keep growing and
//!   the next commit after it completes retriggers if they are still over.
//! - **Results.** `Created`: done. `AlreadyExists` or `Ambiguous`: Get the key, and it is done
//!   only if the bytes are ours. Anything else (`Transient`, `Permanent`, a failed or
//!   mismatching Get, a response of the wrong kind): give up until the next trigger. A
//!   checkpoint is an optimisation, so none of these closes the owner and none is logged.
//! - **Thinning** follows a confirmed checkpoint (spec section 1.3): `List ckpt/`, then `Delete`
//!   every checkpoint older than the newest `keep_checkpoints` (0 counts as 1, and the newest
//!   listed is never deleted). One pass at a time; a checkpoint confirmed while a pass is
//!   running does not start another. Any error gives up until the next checkpoint: a missed
//!   delete only leaves a checkpoint for the next pass, and recovery tolerates extras. Only
//!   checkpoints are deleted, never log segments or `epoch/` objects. `keep_checkpoints` of
//!   `u32::MAX` turns thinning off.
//! - **Closing** drops the in-flight checkpoint with the rest of the pending requests.
//! - **Counters** count down by what the checkpoint covered, so segments committed while it
//!   was in flight still count toward the next one.
use super::state::{Phase, Purpose};
use super::Owner;
use crate::checkpoint_policy::{checkpoint_due, TriggerState};
use crate::encoding::encode_checkpoint;
use crate::keys;
use crate::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::types::*;
use bytes::Bytes;

/// Log accumulated since the last checkpoint, and the checkpoint being written, if any.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Checkpointer {
    segments: u64,
    bytes: u64,
    /// Recovery bookkeeping: the last segment the loaded checkpoint covered (0 for none) and
    /// the bytes of the tail segments replayed since.
    tail_base: u64,
    tail_bytes: u64,
    /// C: the encoded size of the last checkpoint written or loaded (0 for none).
    last_bytes: u64,
    inflight: Option<CkptInFlight>,
    thinning: Option<Thinning>,
}

/// One thinning pass: listing, then the deletes still unanswered.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Thinning {
    Listing,
    Deleting { outstanding: usize },
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct CkptInFlight {
    slot: SegNo,
    /// The encoded checkpoint: compared with what a verifying Get returns.
    bytes: Bytes,
    /// What the counters held when it was encoded; subtracted on success.
    covers: (u64, u64),
}

impl Checkpointer {
    /// Recovery loaded a checkpoint of `ckpt_len` bytes covering segments up to `base` (both 0
    /// when there is none).
    pub(super) fn start_tail(&mut self, base: u64, ckpt_len: u64) {
        self.tail_base = base;
        self.last_bytes = ckpt_len;
        self.tail_bytes = 0;
    }

    /// Recovery replayed a tail segment of `len` bytes.
    pub(super) fn replayed(&mut self, len: usize) {
        self.tail_bytes = self.tail_bytes.saturating_add(len as u64);
    }

    /// Our fence (segment `last`, `fence_len` bytes) is applied: the whole uncheckpointed tail,
    /// replayed segments and the fence, counts toward the next checkpoint.
    pub(super) fn seed_from_tail(&mut self, last: u64, fence_len: usize) {
        self.segments = last.saturating_sub(self.tail_base);
        self.bytes = self.tail_bytes.saturating_add(fence_len as u64);
    }
}

impl Owner {
    /// A segment of `len` bytes committed by this owner is applied to the index.
    pub(super) fn checkpoint_after_commit(&mut self, len: usize) {
        let c = &mut self.checkpointer;
        c.segments += 1;
        c.bytes = c.bytes.saturating_add(len as u64);
        let state = TriggerState {
            tail_segments: c.segments,
            tail_bytes: c.bytes,
            last_checkpoint_bytes: c.last_bytes,
        };
        if c.inflight.is_some()
            || !matches!(self.phase, Phase::Serving(_))
            || !checkpoint_due(&state, &self.config.checkpoint)
        {
            return;
        }
        let slot = self.index.last_segment();
        #[allow(unused_mut)]
        let mut ck = self.index.to_checkpoint(&self.ns);
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::CheckpointOmitsOutcomes) {
            ck.outcomes.clear();
        }
        let bytes = encode_checkpoint(&ck);
        let covers = (c.segments, c.bytes);
        c.inflight = Some(CkptInFlight {
            slot,
            bytes: bytes.clone(),
            covers,
        });
        self.send(
            Purpose::PutCkpt(slot),
            StorageRequest::PutIfAbsent {
                key: keys::ckpt(&self.ns, slot),
                bytes,
            },
        );
    }

    /// The answer to the checkpoint put or its verifying Get.
    pub(super) fn on_checkpoint_response(&mut self, purpose: Purpose, resp: StorageResponse) {
        match (purpose, resp) {
            (Purpose::ListThin, StorageResponse::List(r)) => self.on_thin_listing(r),
            (Purpose::ListThin, _) => self.checkpointer.thinning = None,
            (Purpose::DeleteCkpt(_), _) => self.on_thin_delete_answered(),
            (purpose, resp) => self.on_checkpoint_put_response(purpose, resp),
        }
    }

    fn on_checkpoint_put_response(&mut self, purpose: Purpose, resp: StorageResponse) {
        let Some(slot) = self.checkpointer.inflight.as_ref().map(|c| c.slot) else {
            return;
        };
        match (purpose, resp) {
            (Purpose::PutCkpt(s), StorageResponse::Put(r)) if s == slot => match r {
                Ok(PutOutcome::Created) => self.checkpoint_done(),
                Ok(PutOutcome::AlreadyExists) | Err(StorageError::Ambiguous) => self.send(
                    Purpose::VerifyCkpt(slot),
                    StorageRequest::Get {
                        key: keys::ckpt(&self.ns, slot),
                        range: None,
                    },
                ),
                Err(_) => self.checkpoint_give_up(),
            },
            (Purpose::VerifyCkpt(s), StorageResponse::Get(Ok(Some(got)))) if s == slot => {
                let ours = self.checkpointer.inflight.as_ref().map(|c| &c.bytes) == Some(&got);
                if ours {
                    self.checkpoint_done();
                } else {
                    self.checkpoint_give_up();
                }
            }
            _ => self.checkpoint_give_up(),
        }
    }

    fn checkpoint_done(&mut self) {
        if let Some(c) = self.checkpointer.inflight.take() {
            self.checkpointer.last_bytes = c.bytes.len() as u64;
            self.checkpointer.segments = self.checkpointer.segments.saturating_sub(c.covers.0);
            self.checkpointer.bytes = self.checkpointer.bytes.saturating_sub(c.covers.1);
        }
        let thin = self.config.checkpoint.keep_checkpoints != u32::MAX;
        if thin && self.checkpointer.thinning.is_none() {
            self.checkpointer.thinning = Some(Thinning::Listing);
            self.send(
                Purpose::ListThin,
                StorageRequest::List {
                    prefix: keys::ckpt_prefix(&self.ns),
                },
            );
        }
    }

    fn on_thin_listing(&mut self, listed: Result<Vec<Key>, StorageError>) {
        let Ok(keys) = listed else {
            self.checkpointer.thinning = None;
            return;
        };
        let mut found: Vec<SegNo> = keys
            .iter()
            .filter_map(keys::parse_number)
            .map(SegNo)
            .collect();
        found.sort_unstable();
        found.dedup();
        let keep = (self.config.checkpoint.keep_checkpoints as usize).max(1);
        #[allow(unused_mut)]
        let mut cut = found.len().saturating_sub(keep);
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::ThinningDeletesNewest) {
            cut = found.len();
        }
        if cut == 0 {
            self.checkpointer.thinning = None;
            return;
        }
        self.checkpointer.thinning = Some(Thinning::Deleting { outstanding: cut });
        for s in found.into_iter().take(cut) {
            self.send(
                Purpose::DeleteCkpt(s),
                StorageRequest::Delete {
                    key: keys::ckpt(&self.ns, s),
                },
            );
        }
    }

    /// A delete's answer, whatever it is: a failed one is left for the next pass.
    fn on_thin_delete_answered(&mut self) {
        self.checkpointer.thinning = match self.checkpointer.thinning {
            Some(Thinning::Deleting { outstanding }) if outstanding > 1 => {
                Some(Thinning::Deleting {
                    outstanding: outstanding - 1,
                })
            }
            _ => None,
        };
    }

    /// Forgets the attempt and keeps the counters, so the next commit retriggers.
    fn checkpoint_give_up(&mut self) {
        self.checkpointer.inflight = None;
    }
}
