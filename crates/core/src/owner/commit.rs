//! Serving, S5-S8 (spec section 5.5, group commit): immediate validation, batching, blobs,
//! the segment put, acks and exactly-once delivery.
//!
//! - **Admission**, in order (spec section 1.1):
//!   1. a known `op_id` (the index's outcomes) gets its stored outcome;
//!   2. a pending one (`waiters`, every op of the in-flight and building batches) attaches to
//!      the original;
//!   3. an id whose time is below the frozen cutoff (the in-flight segment's, else the
//!      index's) is acked `Expired` and not logged;
//!   4. an id stamped more than `max_future_ms` past the owner's wall clock is acked
//!      `NotCommitted`;
//!   5. otherwise the op is validated and its requirements are decided against committed
//!      state, then the in-flight batch, then earlier ops of the building batch. The verdict is
//!      final for that batch, but is acked only once the segment recording it is durable.
//! - **The expiry cutoff.** Each frozen segment (a batch here, the fence in recovery) records
//!   `max(frozen_cutoff, min(wall_ms - op_retention_ms, newest), count_cutoff)`, `newest` being the
//!   newest outcome's id time; applying it prunes the outcomes below it. It never makes an op apply
//!   twice. Say op X with id time `t` was logged in segment `s` and is resubmitted later. Header
//!   cutoffs never decrease along the log, as each is a `max` with the one before. If X's outcome
//!   is still in the index, step 1 returns it. If it was pruned, some applied cutoff `c' > t`, so
//!   the frozen cutoff is at least `c'` and step 3 answers `Expired` before anything is evaluated.
//!   Every owner's index is a replay of the same log, so this holds across owners. Wall time and
//!   `max_outcomes` only choose which outcomes are kept: clock skew gives a spurious `Expired` or
//!   longer retention, never a second application. The clamp to `newest` bounds a wild owner clock:
//!   it can expire only ids at or below the newest logged id, never newer ones. An op
//!   admitted before a raise is still logged (the log check uses the cutoff before its segment) and
//!   acked `Committed`.
//! - **Batches.** The first op of a batch arms the window. A batch closes when the window
//!   passes or when the next op would exceed `max_batch_ops` / `max_batch_bytes` (it closes at
//!   once when it is exactly full). Closing freezes it only when no batch is in flight: exactly
//!   one segment put is in flight at a time. A closed batch waits for the in-flight one, and
//!   ops that do not fit wait, in arrival order, in `queued_submits`.
//! - **Freezing** assigns the final seqs (contiguous, committed entries only), a fresh writer
//!   token, and moves large content to `blob/<slot>/<sha256>`. Blobs are put first; the
//!   segment put at `last + 1` follows once all of them are stored.
//! - **`Created`** applies the segment to the index and acks every op of the batch. Any other
//!   answer goes to the slot rule (resolve.rs).
//! - **The successor check** (fence-chase spec). Every `epoch_check_every`th frozen batch also
//!   Gets `epoch/<e+1>`, sent just before its first put, and no batch freezes until that Get
//!   answers. Any object there is a claim, decoded or not: the owner freezes nothing more,
//!   lets an in-flight segment put settle through the slot rule (if it lands, its ops are
//!   acked `Committed`), then acks the rest `NotCommitted` and closes `Fenced` (T30). A failed
//!   check is dropped; the next one retries. So after a claim lands, at most N + 1 of our
//!   segments do, which bounds how long a successor's fence chases us. Safety never rests on
//!   the check: fencing rests only on create-only puts, and a late or failed check only
//!   lengthens the chase.
use super::state::{
    Batch, BatchOp, FrozenPut, InFlight, PathState, Phase, Purpose, ServingState, Verdict,
};
use super::{corrupt, mismatched, CloseReason, Output, Owner};
use crate::coverage::Transition;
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
        if st.inflight.is_some() || st.check_holds() {
            // Frozen when the in-flight batch commits or the check answers, not on a timer.
            return None;
        }
        let full = self.building_full(&st.building) || self.room_blocked();
        let due = st.building.due?;
        // A full batch freezes as soon as the rate cap allows, the rest at their window's end.
        Some(if full {
            self.freeze_gate()
        } else {
            due.max(self.freeze_gate())
        })
    }

    // ---- adaptive group commit ----------------------------------------------------------

    /// With a rate cap, an op queued for room means the building batch should freeze as soon
    /// as the cap allows, not wait out its window (the byte cap can overflow before the op cap).
    fn room_blocked(&self) -> bool {
        self.config.max_put_rate.is_some() && !self.queued_submits.is_empty()
    }

    /// Folds an op that reached the building batch into the arrival-gap estimate. Only with
    /// `target_ops_per_segment`, so that otherwise no state changes.
    fn note_arrival(&mut self) {
        if self.config.target_ops_per_segment.is_none() {
            return;
        }
        let p = &mut self.pacing;
        if let Some(prev) = p.last_arrival {
            let gap = self.now.0.saturating_sub(prev.0).saturating_mul(1_000);
            p.gap_ns = Some(match p.gap_ns {
                None => gap,
                Some(g) => (g.saturating_mul(15).saturating_add(gap)) / 16,
            });
        }
        p.last_arrival = Some(self.now);
    }

    /// How long the first op of a batch waits: `window_us`, stretched to `target` mean gaps
    /// (capped at `window_max_us`) while ops are arriving.
    fn effective_window_us(&self) -> u64 {
        let c = &self.config;
        match (c.target_ops_per_segment, self.pacing.gap_ns) {
            (Some(target), Some(gap_ns)) => {
                let want = u64::from(target).saturating_mul(gap_ns) / 1_000;
                want.min(c.window_max_us).max(c.window_us)
            }
            _ => c.window_us,
        }
    }

    /// The earliest instant a batch may freeze under `max_put_rate`.
    fn freeze_gate(&self) -> Instant {
        match (self.config.max_put_rate, self.pacing.last_freeze) {
            (Some(rate), Some(last)) => {
                Instant(last.0.saturating_add(1_000_000 / u64::from(rate.max(1))))
            }
            _ => Instant(0),
        }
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
        let t = op.op_id.unix_ms();
        #[cfg(feature = "mutation-testing")]
        let check_expiry = !crate::mutation::on(crate::mutation::Mutation::ExpiryIgnoredOnAdmit);
        #[cfg(not(feature = "mutation-testing"))]
        let check_expiry = true;
        if check_expiry && t < self.frozen_cutoff() {
            // Its outcome, if it had one, may have been pruned: evaluating it could apply it
            // twice. Not logged.
            self.ack(tag, Outcome::Expired);
            return Ok(());
        }
        if self
            .wall_ms
            .is_some_and(|w| t > w.saturating_add(self.config.max_future_ms))
        {
            // Stamped by a clock far ahead of ours: it would outlive the retention window.
            self.ack(tag, Outcome::NotCommitted);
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
            if self
                .serving()
                .is_some_and(|st| st.inflight.is_some() || st.check_holds())
                || self.now < self.freeze_gate()
            {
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
        self.note_arrival();
        let due = Instant(self.now.0.saturating_add(self.effective_window_us()));
        let committed_seq = self.index.last_seq();
        let Some(st) = self.serving() else {
            return;
        };
        let t = if st.inflight.is_some() {
            Transition::T16
        } else if st.building.is_empty() {
            Transition::T9
        } else {
            Transition::T10
        };
        self.coverage.record(t);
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
        st.waiters.insert(op.op_id, vec![tag]);
        b.ops.push(BatchOp { op, verdict });
    }

    // ---- the expiry cutoff --------------------------------------------------------------

    /// The cutoff of the newest frozen segment: the in-flight one if any, else the index's.
    pub(super) fn frozen_cutoff(&self) -> u64 {
        self.serving()
            .and_then(|st| st.inflight.as_ref())
            .map_or(self.index.expiry_cutoff_ms(), |f| {
                f.segment.header.expiry_cutoff_ms
            })
    }

    /// The cutoff to record in a segment frozen now (a batch or the fence):
    /// `max(frozen_cutoff, min(wall_ms - op_retention_ms, newest), count_cutoff)`, where
    /// `newest` is the id time of the newest outcome. The wall term is skipped before the first
    /// `WallClock`, when retention is unbounded and when there are no outcomes; `count_cutoff`
    /// is the id time of the oldest of the newest `max_outcomes` outcomes, when there are more.
    pub(super) fn next_cutoff(&self) -> u64 {
        let outcomes = self.index.outcomes();
        // Clamped to the newest outcome's id time, so a wild wall clock (an NTP glitch, a
        // far-future reading) can expire only ids at or below what is already logged.
        let newest = outcomes.keys().next_back().map(OpId::unix_ms);
        let wall = match (self.wall_ms, newest) {
            (Some(w), Some(newest)) if self.config.op_retention_ms != u64::MAX => {
                w.saturating_sub(self.config.op_retention_ms).min(newest)
            }
            _ => 0,
        };
        let excess = (outcomes.len() as u64).saturating_sub(self.config.max_outcomes);
        let count = if excess > 0 {
            // Walks only the excess.
            outcomes
                .keys()
                .nth(excess as usize)
                .map_or(0, OpId::unix_ms)
        } else {
            0
        };
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::ExpiryCutoffNotMonotone) {
            return wall.max(count);
        }
        self.frozen_cutoff().max(wall).max(count)
    }

    // ---- freezing and putting -----------------------------------------------------------

    fn flush_if_due(&mut self) {
        let now = self.now;
        let Some(st) = self.serving() else {
            return;
        };
        let b = &st.building;
        if st.inflight.is_some() || st.check_holds() || b.is_empty() {
            return;
        }
        if now >= self.freeze_gate()
            && (b.due.is_some_and(|d| d <= now) || self.building_full(b) || self.room_blocked())
        {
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
        let expiry_cutoff_ms = self.next_cutoff();
        if self.config.max_put_rate.is_some() {
            self.pacing.last_freeze = Some(self.now);
        }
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
                                                crc32c: 0,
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
                expiry_cutoff_ms,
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
        self.check_successor_if_due();

        if blobs.is_empty() {
            self.coverage.record(Transition::T12);
            return self.put_segment();
        }
        self.coverage.record(Transition::T11);
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::SegmentBeforeBlobs) {
            self.put_segment();
        }
        for (hash, bytes) in blobs {
            let key = keys::blob(&self.ns, slot, &hash);
            self.send(
                Purpose::PutBlob(hash),
                StorageRequest::PutIfAbsent { key, bytes },
            );
        }
    }

    /// Gets `epoch/<e+1>` with every `epoch_check_every`th frozen batch, holding the next
    /// freeze until it answers. `e+1` is the only key to watch: every claim takes the listed
    /// maximum plus one, and ours is the maximum until someone claims after it.
    fn check_successor_if_due(&mut self) {
        let every = self.config.epoch_check_every.get();
        let key = self
            .epoch
            .0
            .checked_add(1)
            .map(|e| (Epoch(e), keys::epoch(&self.ns, Epoch(e))));
        let Some(st) = self.serving_mut() else {
            return;
        };
        // Counts down to the next checked batch: 0 means this one (batches 1, N+1, 2N+1, ...).
        let due = st.until_check == 0;
        st.until_check = if due { every - 1 } else { st.until_check - 1 };
        // With the last epoch ours, no successor can claim one.
        let (Some((next, key)), true) = (key, due) else {
            return;
        };
        st.check_pending = true;
        self.send(
            Purpose::CheckSuccessor(next),
            StorageRequest::Get { key, range: None },
        );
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
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::AckBeforeDurable) {
            self.ack_inflight_early();
        }
    }

    /// Mutation `AckBeforeDurable`: acks every waiter of the in-flight batch with the outcome
    /// its segment will record, before the put has landed.
    #[cfg(feature = "mutation-testing")]
    fn ack_inflight_early(&mut self) {
        let Some(st) = self.serving() else {
            return;
        };
        let Some(f) = st.inflight.as_ref() else {
            return;
        };
        let acks: Vec<(ClientTag, Outcome)> = f
            .segment
            .entries
            .iter()
            .flat_map(|e| {
                let outcome = match &e.status {
                    LogStatus::Committed { seq } => Outcome::Committed { seq: *seq },
                    LogStatus::Rejected { record } => Outcome::Conflict {
                        record: record.clone(),
                    },
                };
                let tags = st.waiters.get(&e.op_id).cloned().unwrap_or_default();
                tags.into_iter().map(move |t| (t, outcome.clone()))
            })
            .collect();
        for (tag, outcome) in acks {
            self.ack(tag, outcome);
        }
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
                    self.coverage.record(Transition::T13);
                    self.send_later(purpose, request)
                }
                Err(StorageError::Permanent(m)) => self.close(CloseReason::StoragePermanent(m)),
            },
            (Purpose::CheckSuccessor(_), StorageResponse::Get(r)) => self.on_successor_check(r),
            _ => self.close(mismatched()),
        }
    }

    /// The successor check's answer. Any object at `epoch/<e+1>` is a claim: it is not
    /// decoded (a bad record is the successor's to report). `Transient` and `Ambiguous` count
    /// as no claim and are not retried: the next check, N batches on, is the retry.
    fn on_successor_check(&mut self, r: Result<Option<bytes::Bytes>, StorageError>) {
        let claimed = match r {
            Ok(got) => got.is_some(),
            Err(StorageError::Transient | StorageError::Ambiguous) => false,
            Err(StorageError::Permanent(m)) => return self.close(CloseReason::StoragePermanent(m)),
        };
        #[cfg(feature = "mutation-testing")]
        let claimed =
            claimed && !crate::mutation::on(crate::mutation::Mutation::SkipSuccessorClose);
        let Some(st) = self.serving_mut() else {
            return;
        };
        st.check_pending = false;
        if !claimed {
            // `serving_pump`, which runs after every input, freezes the batch this check held.
            return;
        }
        st.replaced = true;
        // A segment put in flight settles first, through the slot rule: if it lands it lies
        // before the successor's fence, and `commit_inflight` acks it and then closes; if the
        // slot holds that fence, `close_fenced` acks it `NotCommitted` (T23).
        if st.inflight.as_ref().is_none_or(|f| f.put.is_none()) {
            self.close_replaced();
        }
    }

    /// Closes `Fenced` for a claim the successor check found (T30). It is called only once no
    /// segment put of ours is in flight (none was, its blobs were still pending, or it has
    /// landed), so `close` acks every op still waiting `NotCommitted`; were an issued put ever
    /// still in flight here, its ops would get `Unknown`, as for any close.
    fn close_replaced(&mut self) {
        self.close_as(Transition::T30, CloseReason::Fenced);
    }

    fn blob_stored(&mut self, hash: [u8; 32]) {
        let Some(f) = self.serving_mut().and_then(|st| st.inflight.as_mut()) else {
            return;
        };
        if f.blobs_pending.remove(&hash) && f.blobs_pending.is_empty() && f.put.is_none() {
            self.coverage.record(Transition::T14);
            self.put_segment();
        }
    }

    /// Our segment is durable at `slot`: apply it and ack every op of the batch. `by_slot_rule`
    /// says how we learned it (T20), rather than from a `Created` put (T15 or T25).
    pub(super) fn commit_inflight(&mut self, slot: SegNo, by_slot_rule: bool) {
        let Some(st) = self.serving() else {
            return;
        };
        let Some((filled, hash, bytes)) = st
            .inflight
            .as_ref()
            .filter(|f| f.slot == slot)
            .and_then(|f| f.put.as_ref())
            .map(|p| (p.filled.clone(), p.hash, p.bytes.clone()))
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
        let waiting = !st.building.is_empty() || !self.queued_submits.is_empty();
        let t = match (by_slot_rule, waiting) {
            (true, _) => Transition::T20,
            (false, true) => Transition::T15,
            (false, false) => Transition::T25,
        };
        self.coverage.record(t);
        for (tag, outcome) in acks {
            self.ack(tag, outcome);
        }
        self.backoff.reset();
        self.outbox.push_back(Output::Committed {
            segment: slot,
            bytes,
        });
        if self.serving().is_some_and(|st| st.replaced) {
            self.close_replaced();
        }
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
}
