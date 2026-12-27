//! Resolution, S9-S10 (spec section 5.5): the slot rule for a segment put, and op deadlines.
//!
//! **The slot rule** is one rule for every segment put, the fence (WriteFence) and a batch
//! (Serving, SegmentInFlight). A put's bytes are frozen when it is first issued. `Created`
//! means they landed. `AlreadyExists`, `Ambiguous` and `Transient` are settled by reading slot
//! `s`:
//!
//! | Get result                           | Action                                             |
//! |--------------------------------------|----------------------------------------------------|
//! | our writer token (and our bytes)     | as `Created`                                       |
//! | `None`                               | re-put the identical bytes after backoff           |
//! | our epoch, another token             | `Closed(Corrupt)`                                  |
//! | a higher epoch                       | `Closed(Fenced)`; both batches acked `NotCommitted`|
//! | a lower epoch, writing our fence     | replay it; freeze a new fence at `s + 1`           |
//! | a lower epoch, at a batch slot       | `Closed(Corrupt)`                                  |
//! | bytes that do not decode, fencing    | the failure witness: restart or `Closed(Corrupt)`  |
//! | the Get fails                        | retry it after backoff (`take_read`)               |
//!
//! A lower epoch can only win a slot before our fence lands: a predecessor puts only at the
//! slot after its own last successful write, and every slot above our fence needs the fence
//! slot first, where the predecessor's own slot rule meets our higher epoch and fences it. So
//! absorbing happens only while writing the fence, when no batches exist; a lower epoch at a
//! batch slot means storage broke its contract.
//!
//! Only one of {put, slot Get, re-put timer} exists for the awaited slot at any time, and no
//! put for `s + 1` is frozen until `s` resolves. A response for anything else (an abandoned
//! phase, a superseded slot, a duplicate delivery) was already dropped by `ReqId`, and
//! anything that names a slot other than the one awaited is ignored here as well.
//!
//! **Deadlines.** Every submission is open from arrival until acked. One still open at
//! `received + op_deadline_us` is acked `Unknown`, and the owner keeps resolving its op: any
//! later ack of that tag is suppressed, and `outcome(op_id)` reports the truth once known.
use super::state::{Phase, Purpose};
use super::{corrupt, CloseReason, Output, Owner};
use crate::coverage::{SlotCase, Transition};
use crate::encoding::segment_hash;
use crate::keys;
use crate::storage::{PutOutcome, StorageError, StorageRequest};
use crate::types::*;
use bytes::Bytes;

/// The segment put the current phase is waiting on.
struct Awaited {
    slot: SegNo,
    writer: WriterToken,
    bytes: Bytes,
    /// Whether a predecessor's segment found here is absorbed: only for the fence itself.
    absorbable: bool,
}

/// What the slot rule makes of a successful read of the awaited slot.
enum SlotRead {
    Ours,
    Empty,
    /// A lower epoch's segment that won the slot before our fence: history to replay. With
    /// its bytes and their hash.
    Predecessor(Box<Segment>, Bytes, [u8; 32]),
    /// While fencing, bytes that do not decode: a replay failure at this slot, which the
    /// failure witness judges like any other (damage below the floor restarts).
    Undecodable(String),
}

impl Owner {
    fn awaited(&self) -> Option<Awaited> {
        match &self.phase {
            Phase::WriteFence(f) => Some(Awaited {
                slot: f.slot,
                writer: f.segment.header.writer,
                bytes: f.bytes.clone(),
                absorbable: true,
            }),
            Phase::Serving(st) => {
                let f = st.inflight.as_ref()?;
                let put = f.put.as_ref()?;
                Some(Awaited {
                    slot: f.slot,
                    writer: f.segment.header.writer,
                    bytes: put.bytes.clone(),
                    absorbable: false,
                })
            }
            _ => None,
        }
    }

    fn awaited_at(&self, s: SegNo) -> Option<Awaited> {
        self.awaited().filter(|a| a.slot == s)
    }

    /// The answer to a segment put at `s`.
    pub(super) fn on_segment_put(&mut self, s: SegNo, r: Result<PutOutcome, StorageError>) {
        if self.awaited_at(s).is_none() {
            return;
        }
        match r {
            Ok(PutOutcome::Created) => self.slot_landed(s, false),
            Err(StorageError::Permanent(m)) => self.close(CloseReason::StoragePermanent(m)),
            Ok(PutOutcome::AlreadyExists)
            | Err(StorageError::Ambiguous)
            | Err(StorageError::Transient) => {
                let t = if matches!(self.phase, Phase::WriteFence(_)) {
                    Transition::T8
                } else {
                    Transition::T17
                };
                self.coverage.record(t);
                self.send(
                    Purpose::GetSlot(s),
                    StorageRequest::Get {
                        key: keys::log(&self.ns, s),
                        range: None,
                    },
                )
            }
        }
    }

    /// A successful read of slot `s` (a failed one was already retried by `take_read`).
    pub(super) fn on_slot_read(&mut self, s: SegNo, got: Option<Bytes>) {
        let Some(a) = self.awaited_at(s) else {
            return;
        };
        match self.classify_slot(&a, got) {
            Ok(SlotRead::Ours) => self.slot_landed(s, true),
            Ok(SlotRead::Empty) => {
                self.coverage.record(Transition::T18);
                let request = StorageRequest::PutIfAbsent {
                    key: keys::log(&self.ns, s),
                    bytes: a.bytes,
                };
                self.send_later(Purpose::PutSegment(s), request);
            }
            Ok(SlotRead::Predecessor(seg, bytes, hash)) => {
                self.coverage.record(Transition::T21);
                self.absorb(s, seg, bytes, hash)
            }
            Ok(SlotRead::Undecodable(reason)) => self.check_trim(s, reason, Transition::T23),
            Err(CloseReason::Fenced) => self.close_fenced(),
            Err(reason) => self.close_as(Transition::T23, reason),
        }
    }

    /// The slot-rule table, for a successful read of the awaited slot. Counts the row it
    /// matched (none for bytes that do not decode or our token with other bytes).
    fn classify_slot(&mut self, a: &Awaited, got: Option<Bytes>) -> Result<SlotRead, CloseReason> {
        let s = a.slot;
        let Some(bytes) = got else {
            self.coverage.record_slot(SlotCase::Empty);
            return Ok(SlotRead::Empty);
        };
        let seg = match self.decode_slot(s.0, &bytes) {
            Ok(seg) => seg,
            Err(CloseReason::Corrupt(why)) if a.absorbable => {
                return Ok(SlotRead::Undecodable(why))
            }
            Err(e) => return Err(e),
        };
        let h = &seg.header;
        if h.writer == a.writer {
            if bytes != a.bytes {
                return Err(corrupt(format!(
                    "slot {} holds our writer token with other bytes",
                    s.0
                )));
            }
            self.coverage.record_slot(SlotCase::Ours);
            return Ok(SlotRead::Ours);
        }
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::absorbs_higher_epoch(h.epoch, self.epoch, a.absorbable) {
            self.coverage.record_slot(SlotCase::Newer);
            let hash = segment_hash(&bytes);
            return Ok(SlotRead::Predecessor(Box::new(seg), bytes, hash));
        }
        if h.epoch > self.epoch {
            self.coverage.record_slot(SlotCase::Newer);
            return Err(CloseReason::Fenced);
        }
        if h.epoch == self.epoch {
            self.coverage.record_slot(SlotCase::SameEpochOtherNonce);
            return Err(corrupt(format!(
                "slot {} holds our epoch with another writer token",
                s.0
            )));
        }
        if !a.absorbable {
            // A batch slot is above our landed fence: no predecessor can have reached it.
            self.coverage.record_slot(SlotCase::OlderAfterFence);
            return Err(corrupt(format!(
                "slot {} holds epoch {} after our fence",
                s.0, h.epoch.0
            )));
        }
        self.coverage.record_slot(SlotCase::OlderWhileFencing);
        let hash = segment_hash(&bytes);
        Ok(SlotRead::Predecessor(Box::new(seg), bytes, hash))
    }

    /// Our frozen bytes are durable at `s`: answered `Created`, or found by the slot rule.
    fn slot_landed(&mut self, s: SegNo, by_slot_rule: bool) {
        match self.phase {
            Phase::WriteFence(_) => self.fence_landed(),
            Phase::Serving(_) => self.commit_inflight(s, by_slot_rule),
            _ => {}
        }
    }

    /// A predecessor won our fence's slot: replay its segment as history (progress; entering
    /// the new fence phase resets the backoff), then freeze a new fence at the next slot. A
    /// segment that does not chain on, or does not apply, is a replay failure: the failure
    /// witness decides between a restart and `Corrupt` (the suspect of a break is the slot
    /// before, as in the probe).
    fn absorb(&mut self, slot: SegNo, seg: Box<Segment>, bytes: Bytes, hash: [u8; 32]) {
        if let Some(reason) = self.hash_break(&seg) {
            return self.check_trim(SegNo(slot.0.saturating_sub(1)), reason, Transition::T24);
        }
        if let Err(e) = self.index.apply_chained(&seg, hash) {
            return self.check_trim(slot, e.reason, Transition::T24);
        }
        self.coverage.record(Transition::T22);
        self.fence_absorbs.0 += 1;
        self.outbox.push_back(Output::Committed {
            segment: slot,
            bytes,
        });
        self.start_fence();
    }

    /// A higher epoch holds the awaited slot, so none of our pending ops is in the log: the
    /// in-flight and building batches are acked `NotCommitted` (not `Unknown`, which a close
    /// gives an issued put), then the queue is, by `close`.
    fn close_fenced(&mut self) {
        self.ack_batches(Outcome::NotCommitted);
        self.close_as(Transition::T23, CloseReason::Fenced);
    }

    // ---- deadlines ----------------------------------------------------------------------

    /// Opens a submission's deadline.
    pub(super) fn open_submission(&mut self, tag: ClientTag) {
        let fresh = self.open.insert(tag);
        debug_assert!(fresh, "client tag {tag:?} reused while still open");
        if self.config.op_deadline_us == u64::MAX {
            return; // No deadline.
        }
        let due = Instant(self.now.0.saturating_add(self.config.op_deadline_us));
        self.deadlines.push_back((due, tag));
    }

    /// Acks `tag` unless it was already acked (by its deadline).
    pub(super) fn ack(&mut self, tag: ClientTag, outcome: Outcome) {
        if self.open.remove(&tag) {
            self.coverage.record_outcome(&outcome);
            self.outbox.push_back(Output::Ack { tag, outcome });
        }
    }

    /// Acks `Unknown` every open submission whose deadline has passed. Deadlines are queued in
    /// arrival order, so they are due in order; acked entries are dropped from the front.
    pub(super) fn fire_deadlines(&mut self) {
        while let Some(&(due, tag)) = self.deadlines.front() {
            if !self.open.contains(&tag) {
                self.deadlines.pop_front();
            } else if due <= self.now {
                self.deadlines.pop_front();
                self.ack(tag, Outcome::Unknown);
            } else {
                return;
            }
        }
    }

    /// The next deadline to wake for. `fire_deadlines` runs first, so the front entry is open
    /// and in the future.
    pub(super) fn deadline_wake(&self) -> Option<Instant> {
        self.deadlines.front().map(|&(due, _)| due)
    }
}
