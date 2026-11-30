//! Serving, S5-S8 (spec section 5.5, group commit): immediate validation, batching, blobs,
//! the segment put, acks and exactly-once delivery.
//!
//! - **Admission.** An op is validated on arrival, checked for a duplicate `op_id` (the index's
//!   outcomes, then `waiters`, which holds every op of the in-flight and building batches), and
//!   its requirements are decided against committed state, then the in-flight batch, then
//!   earlier ops of the building batch. The verdict is final for that batch, but is acked only
//!   once the segment recording it is durable.
//! - **Batches.** The first op of a batch arms the window. A batch closes when the window
//!   passes or when the next op would exceed `max_batch_ops` / `max_batch_bytes` (it closes at
//!   once when it is exactly full). Closing freezes it only when no batch is in flight: exactly
//!   one segment put is in flight at a time. A closed batch waits for the in-flight one, and
//!   ops that do not fit wait, in arrival order, in `queued_submits`.
//! - **Freezing** assigns the final seqs (contiguous, committed entries only), a fresh writer
//!   token, and moves large content to `blob/<sha256>`. Blobs are put first; the segment put at
//!   `last + 1` follows once all of them are stored.
//! - **`Created`** applies the segment to the index and acks every op of the batch. Any other
//!   answer goes to the slot rule (resolve.rs). When a predecessor's segment is absorbed there,
//!   both batches are revalidated and the in-flight one is re-frozen at the next slot
//!   (`refreeze_after_absorb`).
use super::state::{
    Batch, BatchOp, FrozenPut, InFlight, PathState, Phase, Purpose, ServingState, Verdict,
};
use super::{corrupt, mismatched, CloseReason, Owner};
use crate::encoding::{encode_segment_filled, segment_hash};
use crate::index::check_requirement;
use crate::keys;
use crate::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::types::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Allowances in the batch size estimate for an entry's ids, status and lengths, for each
/// path's framing, and for a blob reference (hash and size).
const ENTRY_OVERHEAD: u64 = 64;
const PATH_OVERHEAD: u64 = 16;
const BLOB_REF_BYTES: u64 = 40;

/// The estimated encoded size of an op's log entry. Blob content counts as its reference only,
/// since the cap bounds the segment object.
fn entry_size(op: &Op, verdict: &Verdict, inline_threshold: u32) -> u64 {
    let len = |n: usize| n as u64;
    let mut n = ENTRY_OVERHEAD + len(op.origin.len());
    n += op
        .reads
        .keys()
        .map(|p| len(p.as_str().len()) + PATH_OVERHEAD)
        .sum::<u64>();
    match verdict {
        Verdict::Commit => {
            for (p, u) in &op.updates {
                n += len(p.as_str().len()) + PATH_OVERHEAD;
                if let Update::Put { content, metadata } = u {
                    n += if content.len() > inline_threshold as usize {
                        BLOB_REF_BYTES
                    } else {
                        len(content.len())
                    };
                    n += metadata
                        .iter()
                        .map(|(k, v)| len(k.len() + v.len()) + PATH_OVERHEAD)
                        .sum::<u64>();
                }
            }
        }
        Verdict::Reject(record) => {
            n += record
                .failed
                .iter()
                .map(|f| len(f.path.as_str().len()) + PATH_OVERHEAD + 16)
                .sum::<u64>();
        }
    }
    n
}

impl Owner {
    fn serving(&self) -> Option<&ServingState> {
        match &self.phase {
            Phase::Serving(st) => Some(st),
            _ => None,
        }
    }

    fn serving_mut(&mut self) -> Option<&mut ServingState> {
        match &mut self.phase {
            Phase::Serving(st) => Some(st),
            _ => None,
        }
    }

    /// Entered Serving: take over the submissions queued during recovery.
    pub(super) fn start_serving(&mut self) {
        self.serving_pump();
    }

    pub(super) fn on_serving_submit(&mut self, op: Op, tag: ClientTag) {
        // Arrival order is admission order: nothing overtakes a queued op.
        if !self.queued_submits.is_empty() {
            self.queued_submits.push_back((op, tag));
            return;
        }
        if let Err(back) = self.admit(op, tag) {
            self.queued_submits.push_back(back);
        }
    }

    /// Runs after every input while serving: freezes the building batch if it is due and no
    /// batch is in flight, and admits queued ops while they fit.
    pub(super) fn serving_pump(&mut self) {
        if self.serving().is_none() {
            // Recovering: queued submissions wait for Serving.
            return;
        }
        self.flush_if_due();
        while let Some((op, tag)) = self.queued_submits.pop_front() {
            if let Err(back) = self.admit(op, tag) {
                self.queued_submits.push_front(back);
                break;
            }
        }
        self.flush_if_due();
    }

    /// The window deadline to wake for, if the building batch could be frozen when it passes.
    pub(super) fn window_wake(&self) -> Option<Instant> {
        let st = self.serving()?;
        if st.inflight.is_some() {
            // Frozen when the in-flight batch commits, not on a timer.
            return None;
        }
        st.building.due
    }

    // ---- admission ----------------------------------------------------------------------

    /// Handles `op`: acks it, attaches it to its original, or adds it to the building batch.
    /// Gives it back when the building batch is full and a batch is in flight.
    fn admit(&mut self, op: Op, tag: ClientTag) -> Result<(), (Op, ClientTag)> {
        // Exactly-once comes first: an op_id that is logged, or about to be, gets the
        // original's outcome whatever this resubmission's body looks like.
        if let Some(outcome) = self.index.outcomes().get(&op.op_id) {
            let outcome = outcome.clone();
            self.ack(tag, outcome);
            return Ok(());
        }
        let Some(st) = self.serving_mut() else {
            return Err((op, tag));
        };
        if let Some(tags) = st.waiters.get_mut(&op.op_id) {
            // Pending in the building or in-flight batch: acked with the original.
            tags.push(tag);
            return Ok(());
        }
        if op.validate().is_err() {
            // Malformed and unknown: it can never be logged, so it is definitely not committed.
            self.ack(tag, Outcome::NotCommitted);
            return Ok(());
        }
        let verdict = self.evaluate(&op);
        let size = entry_size(&op, &verdict, self.config.inline_threshold);
        if self.would_overflow(size) {
            if self.serving().is_some_and(|st| st.inflight.is_some()) {
                return Err((op, tag));
            }
            self.freeze();
        }
        self.add_to_building(op, tag, verdict, size);
        Ok(())
    }

    /// The state requirements see: earlier ops of the building batch, then the in-flight batch,
    /// then committed state.
    fn path_state(&self, path: &Path) -> PathState {
        if let Some(st) = self.serving() {
            let layers = [
                Some(&st.building.overlay),
                st.inflight.as_ref().map(|f| &f.overlay),
            ];
            for overlay in layers.into_iter().flatten() {
                if let Some(ps) = overlay.get(path) {
                    return *ps;
                }
            }
        }
        let (version, live) = self.index.state(path);
        PathState { version, live }
    }

    fn evaluate(&self, op: &Op) -> Verdict {
        let failed: Vec<FailedRequirement> = op
            .requirements
            .iter()
            .filter_map(|(path, req)| {
                let ps = self.path_state(path);
                check_requirement(path, req, ps.version, ps.live).err()
            })
            .collect();
        if failed.is_empty() {
            Verdict::Commit
        } else {
            Verdict::Reject(ConflictRecord { failed })
        }
    }

    /// Whether adding an entry of `size` would take a non-empty building batch past a cap.
    ///
    /// The byte cap is approximate: `entry_size` estimates each entry and excludes the segment
    /// header and framing, and blob content counts by reference (40 bytes), not by size.
    fn would_overflow(&self, size: u64) -> bool {
        let Some(st) = self.serving() else {
            return false;
        };
        let b = &st.building;
        !b.is_empty()
            && (b.ops.len() as u64 + 1 > u64::from(self.config.max_batch_ops)
                || b.bytes.saturating_add(size) > self.config.max_batch_bytes)
    }

    fn building_full(&self, b: &Batch) -> bool {
        b.ops.len() as u64 >= u64::from(self.config.max_batch_ops)
            || b.bytes >= self.config.max_batch_bytes
    }

    fn add_to_building(&mut self, op: Op, tag: ClientTag, verdict: Verdict, size: u64) {
        if let Some(st) = self.serving_mut() {
            st.waiters.insert(op.op_id, vec![tag]);
        }
        self.push_building(op, verdict, size);
    }

    /// Appends an op (already in `waiters`) to the building batch and its overlay.
    fn push_building(&mut self, op: Op, verdict: Verdict, size: u64) {
        let due = Instant(self.now.0.saturating_add(self.config.window_us));
        let committed_seq = self.index.last_seq();
        let Some(st) = self.serving_mut() else {
            return;
        };
        // Provisional: the in-flight batch's seqs come first. Final seqs are assigned at freeze.
        let base = st
            .inflight
            .as_ref()
            .map_or(committed_seq, |f| f.segment.header.last_seq);
        let b = &mut st.building;
        if b.is_empty() {
            b.due = Some(due);
        }
        if verdict == Verdict::Commit {
            b.committed += 1;
            let seq = Seq(base.0 + b.committed);
            for (path, u) in &op.updates {
                let live = matches!(u, Update::Put { .. });
                b.overlay
                    .insert(path.clone(), PathState { version: seq, live });
            }
        }
        b.bytes = b.bytes.saturating_add(size);
        b.ops.push(BatchOp { op, verdict });
    }

    // ---- freezing and putting -----------------------------------------------------------

    fn flush_if_due(&mut self) {
        let now = self.now;
        let Some(st) = self.serving() else {
            return;
        };
        let b = &st.building;
        if st.inflight.is_some() || b.is_empty() {
            return;
        }
        if b.due.is_some_and(|d| d <= now) || self.building_full(b) {
            self.freeze();
        }
    }

    /// Freezes the building batch into the in-flight one: final seqs, a fresh writer token and
    /// blob references. Puts its blobs, or its segment if it has none.
    fn freeze(&mut self) {
        let threshold = self.config.inline_threshold as usize;
        let slot = SegNo(self.index.last_segment().0 + 1);
        let mut seq = self.index.last_seq().0;
        let first_seq = Seq(seq + 1);
        let prev_hash = self.index.last_hash();
        let writer = WriterToken {
            instance: self.instance,
            batch: self.batch_counter,
        };
        let (ns, epoch) = (self.ns.clone(), self.epoch);
        let Some(st) = self.serving_mut() else {
            return;
        };
        debug_assert!(st.inflight.is_none(), "one batch in flight at a time");
        let batch = std::mem::take(&mut st.building);

        let mut blobs: BTreeMap<[u8; 32], bytes::Bytes> = BTreeMap::new();
        let entries: Vec<LogEntry> = batch
            .ops
            .iter()
            .map(|b| {
                let (status, updates) = match &b.verdict {
                    Verdict::Commit => {
                        seq += 1;
                        let updates = b
                            .op
                            .updates
                            .iter()
                            .map(|(path, u)| {
                                let logged = match u {
                                    Update::Put { content, metadata } => {
                                        let content = if content.len() > threshold {
                                            let hash: [u8; 32] = Sha256::digest(content).into();
                                            blobs.entry(hash).or_insert_with(|| content.clone());
                                            Content::Blob {
                                                hash,
                                                size: content.len() as u64,
                                            }
                                        } else {
                                            Content::Inline {
                                                bytes: content.clone(),
                                                range: 0..0,
                                            }
                                        };
                                        LoggedUpdate::Put {
                                            content,
                                            metadata: metadata.clone(),
                                        }
                                    }
                                    Update::Delete => LoggedUpdate::Delete,
                                };
                                (path.clone(), logged)
                            })
                            .collect();
                        (LogStatus::Committed { seq: Seq(seq) }, updates)
                    }
                    // A conflict record names the failed requirements; the rejected content is
                    // not stored.
                    Verdict::Reject(record) => (
                        LogStatus::Rejected {
                            record: record.clone(),
                        },
                        BTreeMap::new(),
                    ),
                };
                LogEntry {
                    op_id: b.op.op_id,
                    origin: b.op.origin.clone(),
                    status,
                    updates,
                    reads: b.op.reads.clone(),
                }
            })
            .collect();
        let segment = Segment {
            header: SegmentHeader {
                namespace: ns,
                segment: slot,
                epoch,
                writer,
                first_seq,
                last_seq: Seq(seq),
                prev_hash,
            },
            entries,
        };
        st.inflight = Some(InFlight {
            slot,
            ops: batch.ops,
            overlay: batch.overlay,
            segment,
            blobs_pending: blobs.keys().copied().collect(),
            put: None,
        });
        self.batch_counter += 1;

        if blobs.is_empty() {
            return self.put_segment();
        }
        for (hash, bytes) in blobs {
            let key = keys::blob(&self.ns, &hash);
            self.send(
                Purpose::PutBlob(hash),
                StorageRequest::PutIfAbsent { key, bytes },
            );
        }
    }

    /// Encodes the in-flight segment (once: its bytes are frozen from the first put on) and
    /// puts it at its slot.
    fn put_segment(&mut self) {
        let ns = self.ns.clone();
        let Some(f) = self.serving_mut().and_then(|st| st.inflight.as_mut()) else {
            return;
        };
        let frozen = f.put.get_or_insert_with(|| {
            let (bytes, filled) = encode_segment_filled(&f.segment);
            let hash = segment_hash(&bytes);
            FrozenPut {
                bytes,
                hash,
                filled,
            }
        });
        let request = StorageRequest::PutIfAbsent {
            key: keys::log(&ns, f.slot),
            bytes: frozen.bytes.clone(),
        };
        let slot = f.slot;
        self.send(Purpose::PutSegment(slot), request);
    }

    // ---- responses ----------------------------------------------------------------------

    pub(super) fn on_serving_response(
        &mut self,
        purpose: Purpose,
        request: StorageRequest,
        resp: StorageResponse,
    ) {
        match (purpose, resp) {
            (Purpose::PutBlob(hash), StorageResponse::Put(r)) => match r {
                // Content-addressed: whoever stored it, the bytes are ours.
                Ok(PutOutcome::Created | PutOutcome::AlreadyExists) => self.blob_stored(hash),
                // Always safe to retry: a repeat put of the same content changes nothing.
                Err(StorageError::Transient | StorageError::Ambiguous) => {
                    self.send_later(purpose, request)
                }
                Err(StorageError::Permanent(m)) => self.close(CloseReason::StoragePermanent(m)),
            },
            _ => self.close(mismatched()),
        }
    }

    fn blob_stored(&mut self, hash: [u8; 32]) {
        let Some(f) = self.serving_mut().and_then(|st| st.inflight.as_mut()) else {
            return;
        };
        if f.blobs_pending.remove(&hash) && f.blobs_pending.is_empty() && f.put.is_none() {
            self.put_segment();
        }
    }

    /// Our segment is durable at `slot`: apply it and ack every op of the batch.
    pub(super) fn commit_inflight(&mut self, slot: SegNo) {
        let Some(st) = self.serving() else {
            return;
        };
        let Some((filled, hash)) = st
            .inflight
            .as_ref()
            .filter(|f| f.slot == slot)
            .and_then(|f| f.put.as_ref())
            .map(|p| (p.filled.clone(), p.hash))
        else {
            // Only our in-flight slot's put is ever issued, and only after it was encoded.
            debug_assert!(
                false,
                "Created for slot {} with no matching frozen put",
                slot.0
            );
            return;
        };
        if let Err(e) = self.index.apply_chained(&filled, hash) {
            return self.close(corrupt(e.reason));
        }
        let Some(st) = self.serving_mut() else {
            return;
        };
        st.inflight = None;
        let mut acks = Vec::new();
        for entry in &filled.entries {
            let outcome = match &entry.status {
                LogStatus::Committed { seq } => Outcome::Committed { seq: *seq },
                LogStatus::Rejected { record } => Outcome::Conflict {
                    record: record.clone(),
                },
            };
            for tag in st.waiters.remove(&entry.op_id).unwrap_or_default() {
                acks.push((tag, outcome.clone()));
            }
        }
        for (tag, outcome) in acks {
            self.ack(tag, outcome);
        }
        self.backoff.reset();
    }

    /// Acks every op of both batches, in-flight first, then building, each in arrival order:
    /// `put_issued` for an in-flight batch whose segment put was issued, `NotCommitted` for
    /// everything never put. `close` passes `Unknown` (the put may have landed); fencing passes
    /// `NotCommitted` (the slot holds a newer owner's segment, so ours did not land).
    pub(super) fn ack_batches(&mut self, put_issued: Outcome) {
        let Some(st) = self.serving_mut() else {
            return;
        };
        let mut order: Vec<(OpId, Outcome)> = Vec::new();
        if let Some(f) = &st.inflight {
            let outcome = if f.put.is_some() {
                put_issued
            } else {
                Outcome::NotCommitted
            };
            order.extend(f.ops.iter().map(|b| (b.op.op_id, outcome.clone())));
        }
        order.extend(
            st.building
                .ops
                .iter()
                .map(|b| (b.op.op_id, Outcome::NotCommitted)),
        );
        let mut acks = Vec::new();
        for (id, outcome) in order {
            for tag in st.waiters.remove(&id).unwrap_or_default() {
                acks.push((tag, outcome.clone()));
            }
        }
        for (tag, outcome) in acks {
            self.ack(tag, outcome);
        }
    }

    // ---- after an absorbed predecessor segment ------------------------------------------

    /// A predecessor's segment now holds the in-flight batch's slot and has been applied to the
    /// index. The in-flight bytes never landed, so they are dropped. Every op of both batches is
    /// re-decided against the new state, in the original order: one the predecessor already
    /// logged gets that outcome; the others are re-evaluated (verdicts may flip either way).
    /// The in-flight ops are re-frozen at once, at `last + 1`, with a new writer token; the
    /// building ops stay building and keep their window.
    ///
    /// Caps are not re-checked: both batches fit when formed, and only verdict flips change
    /// their size estimate.
    pub(super) fn refreeze_after_absorb(&mut self) {
        let Some(st) = self.serving_mut() else {
            return;
        };
        let inflight = st.inflight.take();
        let building = std::mem::take(&mut st.building);
        for b in inflight.map(|f| f.ops).unwrap_or_default() {
            self.readmit(b.op);
        }
        if self.serving().is_some_and(|st| !st.building.is_empty()) {
            self.freeze();
        }
        for b in building.ops {
            self.readmit(b.op);
        }
        if let Some(st) = self.serving_mut() {
            if !st.building.is_empty() {
                st.building.due = building.due;
            }
        }
    }

    /// Re-decides a pending op (its tags stay in `waiters`) and appends it to the building
    /// batch, or acks it with the outcome the log already holds for its `op_id`.
    fn readmit(&mut self, op: Op) {
        if let Some(outcome) = self.index.outcomes().get(&op.op_id).cloned() {
            let tags = self
                .serving_mut()
                .and_then(|st| st.waiters.remove(&op.op_id))
                .unwrap_or_default();
            for tag in tags {
                self.ack(tag, outcome.clone());
            }
            return;
        }
        let verdict = self.evaluate(&op);
        let size = entry_size(&op, &verdict, self.config.inline_threshold);
        self.push_building(op, verdict, size);
    }
}
