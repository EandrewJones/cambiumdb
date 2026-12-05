//! Recovery, S1-S4 (spec section 5.5): claim an epoch, load the latest checkpoint, probe and
//! replay the log tail, then write a fence segment and witness it.
//!
//! **The fence witness** (retention spec section 3.2, rule 2). Log retention deletes slots at
//! or below a checkpoint, so a probe can meet a hole where history was, and our fence then
//! lands `Created` in deleted history. After the fence lands the owner lists `ckpt/`. GC
//! deletes a log slot only below an eligible floor (a checkpoint with its summary), and keeps
//! the newest eligible checkpoint and its summary, so a fence at slot P that landed in a hole
//! always finds an eligible checkpoint at segment `>= P`. With no checkpoint at or above P
//! listed, the owner applies the fence and serves (T7).
//!
//! A checkpoint at or above P is not proof on its own: a compactor may have checkpointed our
//! own fence before the witness List ran. So the owner then lists `sum/` and restarts at
//! `LoadCheckpoint` (T27) only if a summary at or above P exists. A checkpoint without one
//! cannot have been a floor yet, and P now holds our fence, a kept fence, so no later floor
//! deletes it. Without this check, a compactor's checkpoint of our fence that was damaged on
//! its put (never summarised, never loadable) restarts recovery until it closes
//! `HistoryTrimmed` on a namespace that lost nothing.
//!
//! A summary at or above P may still be of our own fence. After a restart the owner therefore:
//!
//! - tries only checkpoints at or above the abandoned fence's slot, never older ones, whose
//!   tail would lead back into the deleted range (and to our own junk fence);
//! - loads a checkpoint of our own epoch only when it ends at the abandoned fence, by segment
//!   and hash: then it is history ending at that fence, which was not junk after all;
//! - when none of those loads, re-lists, as one more restart.
//!
//! A restart counts toward `max_recovery_restarts` unless its next load accepts the
//! checkpoint ending at the fence it abandoned: then nothing was trimmed, and the restart is
//! refunded (ruling R47), at most [`MAX_REFUNDS`] times per open, after which benign restarts
//! count like any other. Once `max_recovery_restarts` counted restarts have been taken, the
//! next closes `CloseReason::HistoryTrimmed`.
//!
//! **The break witness** (ruling R39). A stale owner's junk fence in a hole is read as history
//! by another owner whose replay passes through the hole (its tail probe, or the slot rule
//! absorbing it while fencing). The floor's own slot is never deleted, so the next real slot
//! does not chain onto the junk: a `prev_hash` break. Before closing `Corrupt` on such a
//! break, the owner lists `sum/`. A summary at or above the broken slot means a GC floor may
//! stand there, so recovery restarts (T28, counted like the fence witness's T27), trying only
//! checkpoints at or above that slot. Without one, the log itself is broken: `Corrupt`.
use super::state::{BreakState, FenceState, LoadState, Phase, Purpose, ServingState};
use super::{corrupt, mismatched, CloseReason, Notice, Output, Owner, SkipKind};
use crate::coverage::Transition;
use crate::encoding::{classify_checkpoint, decode_segment_at, encode_segment, segment_hash};
use crate::index::Index;
use crate::keys;
use crate::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::tail::TailReader;
use crate::types::*;
use bytes::Bytes;

const EPOCH_MAGIC: &[u8; 4] = b"CDBE";

/// The most benign restarts refunded per open (ruling R47). Each needs a compactor to
/// checkpoint and summarise our newest fence before its witness List, so compactor progress
/// bounds the loop; this backstop bounds it even with a very eager compactor.
pub(super) const MAX_REFUNDS: u32 = 8;
const EPOCH_VERSION: u8 = 1;

/// The bytes of an `epoch/<e>` object: `"CDBE" | version u8 | instance id [u8; 16]`.
fn epoch_record(instance: InstanceId) -> Bytes {
    let mut b = Vec::with_capacity(21);
    b.extend_from_slice(EPOCH_MAGIC);
    b.push(EPOCH_VERSION);
    b.extend_from_slice(&instance.0);
    Bytes::from(b)
}

/// Why tail replay stopped short.
enum Stop {
    Close(CloseReason),
    /// A segment at this slot does not chain onto the one before: see `check_break`.
    Break(SegNo, String),
}

impl From<CloseReason> for Stop {
    fn from(r: CloseReason) -> Stop {
        Stop::Close(r)
    }
}

/// Why a listed checkpoint was not loaded.
enum CkptError {
    /// Damaged or misplaced: skip it and try an older one.
    Bad(SkipKind, String),
    /// Loading must stop: the owner closes with this reason.
    Close(CloseReason),
}

impl Owner {
    pub(super) fn start_recovery(&mut self) {
        self.list_epochs();
    }

    pub(super) fn on_recovery_response(
        &mut self,
        purpose: Purpose,
        request: StorageRequest,
        resp: StorageResponse,
    ) {
        match (purpose, resp) {
            (Purpose::ListEpochs, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    self.claim_after(&keys);
                }
            }
            (Purpose::PutEpoch(e), StorageResponse::Put(r)) => self.on_put_epoch(e, request, r),
            (Purpose::GetEpoch(e), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    match got {
                        Some(b) if b[..] == epoch_record(self.instance)[..] => self.claimed(e),
                        // A rival holds it: they made progress, so look again at once.
                        Some(_) => {
                            self.coverage.record(Transition::T1);
                            self.list_epochs()
                        }
                        // Nothing landed: claim again, after backoff, so a store that keeps
                        // answering Ambiguous is not hammered.
                        None => self.send_later(
                            Purpose::ListEpochs,
                            StorageRequest::List {
                                prefix: keys::epoch_prefix(&self.ns),
                            },
                        ),
                    }
                }
            }
            (Purpose::ListCheckpoints, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    let found = self.listed_checkpoints(&keys);
                    if found.is_empty() && self.restart_floor.is_none() {
                        self.coverage.record(Transition::T3);
                    }
                    self.load_from(found);
                }
            }
            (Purpose::GetCheckpoint(s, seq), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    let len = got.as_ref().map_or(0, |b| b.len() as u64);
                    match self.load_checkpoint(s, seq, got) {
                        Ok((index, ours)) => {
                            if ours {
                                self.refund_restart();
                            }
                            self.coverage.record(Transition::T3);
                            self.recovered.checkpoint = s.0;
                            self.recovered.checkpoint_bytes = len;
                            self.start_probe(index)
                        }
                        #[cfg(feature = "mutation-testing")]
                        Err(CkptError::Bad(_, reason))
                            if crate::mutation::on(
                                crate::mutation::Mutation::CloseOnBadCheckpoint,
                            ) =>
                        {
                            self.close(corrupt(reason))
                        }
                        Err(CkptError::Bad(kind, reason)) => {
                            self.coverage.record(Transition::T26);
                            self.outbox
                                .push_back(Output::Notice(Notice::CheckpointSkipped {
                                    segment: s,
                                    kind,
                                    reason,
                                }));
                            self.try_next_checkpoint();
                        }
                        Err(CkptError::Close(reason)) => self.close(reason),
                    }
                }
            }
            (Purpose::Probe(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_probe(s.0, got);
                }
            }
            (Purpose::ListWitness, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    self.on_witness(&keys);
                }
            }
            (Purpose::ListWitnessSummaries, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    self.on_witness_summaries(&keys);
                }
            }
            (Purpose::ListBreakWitness, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    self.on_break_witness(&keys);
                }
            }
            // PutSegment and GetSlot go to the slot rule (resolve.rs) before this dispatch.
            _ => self.close(mismatched()),
        }
    }

    // ---- S1: claim an epoch ---------------------------------------------------------------

    fn list_epochs(&mut self) {
        self.send(
            Purpose::ListEpochs,
            StorageRequest::List {
                prefix: keys::epoch_prefix(&self.ns),
            },
        );
    }

    fn claim_after(&mut self, listed: &[crate::storage::Key]) {
        let max = listed
            .iter()
            .filter_map(keys::parse_number)
            .max()
            .unwrap_or(0);
        let Some(e) = max.checked_add(1) else {
            return self.close(corrupt("epoch counter exhausted"));
        };
        self.send(
            Purpose::PutEpoch(Epoch(e)),
            StorageRequest::PutIfAbsent {
                key: keys::epoch(&self.ns, Epoch(e)),
                bytes: epoch_record(self.instance),
            },
        );
    }

    fn on_put_epoch(
        &mut self,
        e: Epoch,
        request: StorageRequest,
        r: Result<PutOutcome, StorageError>,
    ) {
        match r {
            Ok(PutOutcome::Created) => self.claimed(e),
            // Lost the race: someone holds `e`. Re-list and claim past them.
            Ok(PutOutcome::AlreadyExists) => {
                self.coverage.record(Transition::T1);
                self.list_epochs()
            }
            // Unknown effect: the epoch object says whether it is ours.
            Err(StorageError::Ambiguous) => self.send(
                Purpose::GetEpoch(e),
                StorageRequest::Get {
                    key: keys::epoch(&self.ns, e),
                    range: None,
                },
            ),
            Err(StorageError::Transient) => self.send_later(Purpose::PutEpoch(e), request),
            Err(StorageError::Permanent(m)) => self.close(CloseReason::StoragePermanent(m)),
        }
    }

    fn claimed(&mut self, e: Epoch) {
        self.coverage.record(Transition::T2);
        self.epoch = e;
        self.enter(Phase::LoadCheckpoint(LoadState::default()));
        self.send(
            Purpose::ListCheckpoints,
            StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
        );
    }

    // ---- S2: load the latest checkpoint ---------------------------------------------------

    /// The checkpoints a `ckpt/` listing names, ascending and without duplicates, after
    /// noting the newest for the compactor's seed.
    fn listed_checkpoints(&mut self, listed: &[crate::storage::Key]) -> Vec<(SegNo, Seq)> {
        let mut found: Vec<(SegNo, Seq)> = listed.iter().filter_map(keys::parse_ckpt).collect();
        found.sort_unstable();
        found.dedup();
        if let Some((newest, _)) = found.last() {
            self.recovered.newest_listed = self.recovered.newest_listed.max(newest.0);
        }
        found
    }

    /// Starts loading from `found` (ascending), dropping those below the restart floor.
    fn load_from(&mut self, mut found: Vec<(SegNo, Seq)>) {
        if let Some(floor) = self.restart_floor {
            found.retain(|&(s, _)| s >= floor);
        }
        let Phase::LoadCheckpoint(l) = &mut self.phase else {
            debug_assert!(false, "checkpoint listing outside LoadCheckpoint");
            return;
        };
        l.remaining = found;
        self.try_next_checkpoint();
    }

    /// Gets the newest checkpoint not yet tried. With none left, replays from `log/1`; after a
    /// restart, when that would lead back into deleted history, restarts again instead.
    fn try_next_checkpoint(&mut self) {
        let Phase::LoadCheckpoint(l) = &mut self.phase else {
            debug_assert!(false, "try_next_checkpoint outside LoadCheckpoint");
            return;
        };
        match l.remaining.pop() {
            None if self.restart_floor.is_some() => self.restart(None),
            None => self.start_probe(Index::empty()),
            Some((s, seq)) => self.send(
                Purpose::GetCheckpoint(s, seq),
                StorageRequest::Get {
                    key: keys::ckpt(&self.ns, s, seq),
                    range: None,
                },
            ),
        }
    }

    /// A checkpoint that is missing, does not decode, or does not match its key is `Bad`:
    /// recovery skips it. One that decodes and matches but whose epoch cannot be in history
    /// closes the owner, since that is a newer owner or a bug, not damage.
    /// With the index, whether it is history ending at the fence a restart abandoned.
    fn load_checkpoint(
        &self,
        s: SegNo,
        seq: Seq,
        got: Option<Bytes>,
    ) -> Result<(Index, bool), CkptError> {
        let kind = match got {
            None => SkipKind::Missing,
            Some(_) => SkipKind::Damaged,
        };
        let ck = classify_checkpoint(&self.ns, s, seq, got.as_deref())
            .map_err(|reason| CkptError::Bad(kind, reason))?;
        // History ending at the fence a restart abandoned: a compactor checkpointed it.
        let ours = self.abandoned == Some((ck.segment, ck.last_hash)) && ck.epoch == self.epoch;
        if !ours {
            self.check_epoch(ck.epoch).map_err(CkptError::Close)?;
        }
        Ok((Index::from_checkpoint(&ck), ours))
    }

    /// The restart that abandoned our fence was benign: the checkpoint just loaded is history
    /// ending at that fence, so nothing was trimmed. Up to [`MAX_REFUNDS`] such restarts per
    /// open are given back; the fence is consumed, so it cannot be matched twice.
    fn refund_restart(&mut self) {
        self.abandoned = None;
        if self.refunds < MAX_REFUNDS {
            self.refunds += 1;
            self.restarts = self.restarts.saturating_sub(1);
        }
    }

    /// A history epoch above ours means a newer owner exists. Ours cannot appear in history:
    /// the epoch claim is exclusive and we have written nothing yet.
    fn check_epoch(&self, e: Epoch) -> Result<(), CloseReason> {
        if e > self.epoch {
            Err(CloseReason::Fenced)
        } else if e == self.epoch {
            Err(corrupt(format!("history already holds our epoch {}", e.0)))
        } else {
            Ok(())
        }
    }

    // ---- S3: probe the tail ---------------------------------------------------------------

    fn start_probe(&mut self, index: Index) {
        let first = index.last_segment().0 + 1;
        self.index = index;
        self.enter(Phase::ProbeTail(TailReader::new(first)));
        self.pump_probe();
    }

    fn next_replay(&self) -> u64 {
        self.index.last_segment().0 + 1
    }

    /// Issues the Gets the tail reader allows (see `TailReader::issue`).
    fn pump_probe(&mut self) {
        let next_replay = self.next_replay();
        let window = self.config.probe_window;
        let budget = self.config.probe_bytes;
        let Phase::ProbeTail(p) = &mut self.phase else {
            return;
        };
        for slot in p.issue(next_replay, window, budget) {
            let s = SegNo(slot);
            self.send(
                Purpose::Probe(s),
                StorageRequest::Get {
                    key: keys::log(&self.ns, s),
                    range: None,
                },
            );
        }
    }

    fn on_probe(&mut self, slot: u64, got: Option<Bytes>) {
        let next_replay = self.next_replay();
        let budget = self.config.probe_bytes;
        let Phase::ProbeTail(p) = &mut self.phase else {
            return;
        };
        p.arrived(slot, next_replay, budget, got);
        match self.drain_probe_buffer() {
            Ok(()) => {}
            Err(Stop::Close(reason)) => return self.close_as(Transition::T6, reason),
            Err(Stop::Break(slot, reason)) => {
                return self.check_break(slot, reason, Transition::T6)
            }
        }
        let next_replay = self.next_replay();
        let Phase::ProbeTail(p) = &self.phase else {
            return;
        };
        if p.ended_at(next_replay).is_some() {
            self.coverage.record(Transition::T5);
            self.start_fence();
        } else {
            self.pump_probe();
        }
    }

    /// Replays arrived slots while the next one is present.
    fn drain_probe_buffer(&mut self) -> Result<(), Stop> {
        loop {
            let slot = self.next_replay();
            let Phase::ProbeTail(p) = &mut self.phase else {
                return Ok(());
            };
            let Some(bytes) = p.take(slot) else {
                return Ok(());
            };
            self.replay_slot(slot, &bytes)?;
        }
    }

    /// Decodes and checks a segment read from `slot`: CRC, namespace and slot number.
    pub(super) fn decode_slot(&self, slot: u64, bytes: &[u8]) -> Result<Segment, CloseReason> {
        decode_segment_at(&self.ns, slot, bytes).map_err(corrupt)
    }

    /// Applies the segment at `next_replay` to the index, checking epoch order and the chain.
    /// A segment that does not chain onto the last one replayed is a `Stop::Break`.
    fn replay_slot(&mut self, slot: u64, bytes: &[u8]) -> Result<(), Stop> {
        let seg = self.decode_slot(slot, bytes)?;
        self.check_epoch(seg.header.epoch)?;
        if let Some(reason) = self.hash_break(&seg) {
            return Err(Stop::Break(SegNo(slot), reason));
        }
        self.index
            .apply_chained(&seg, segment_hash(bytes))
            .map_err(|e| corrupt(e.reason))?;
        self.recovered.tail_bytes += bytes.len() as u64;
        self.backoff.reset();
        self.coverage.record(Transition::T4);
        Ok(())
    }

    // ---- S4: write the fence --------------------------------------------------------------

    /// Freezes an empty segment with our epoch at the next slot and puts it. The slot rule
    /// (resolve.rs) settles any answer but `Created`.
    pub(super) fn start_fence(&mut self) {
        let slot = self.index.last_segment().0 + 1;
        let writer = WriterToken {
            instance: self.instance,
            batch: self.batch_counter,
        };
        self.batch_counter += 1;
        let segment = Segment {
            header: SegmentHeader {
                namespace: self.ns.clone(),
                segment: SegNo(slot),
                epoch: self.epoch,
                writer,
                first_seq: Seq(self.index.last_seq().0 + 1),
                last_seq: self.index.last_seq(),
                prev_hash: self.index.last_hash(),
                expiry_cutoff_ms: self.next_cutoff(),
            },
            entries: Vec::new(),
        };
        let bytes = encode_segment(&segment);
        let hash = segment_hash(&bytes);
        self.enter(Phase::WriteFence(FenceState {
            slot: SegNo(slot),
            segment,
            bytes,
            hash,
        }));
        self.put_fence();
    }

    fn put_fence(&mut self) {
        let Phase::WriteFence(f) = &self.phase else {
            return;
        };
        let request = StorageRequest::PutIfAbsent {
            key: keys::log(&self.ns, f.slot),
            bytes: f.bytes.clone(),
        };
        self.send(Purpose::PutSegment(f.slot), request);
    }

    /// Our fence is durable: witness it before serving (see the module docs).
    pub(super) fn fence_landed(&mut self) {
        let Phase::WriteFence(f) = &self.phase else {
            return;
        };
        let f = f.clone();
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::SkipFenceWitness) {
            self.enter(Phase::CheckFence(f));
            return self.serve_on_fence();
        }
        self.enter(Phase::CheckFence(f));
        self.send(
            Purpose::ListWitness,
            StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
        );
    }

    /// The witness's `ckpt/` listing. No checkpoint at or above our fence's slot: the fence
    /// stands. Otherwise ask whether one of those is eligible (summarised).
    fn on_witness(&mut self, listed: &[crate::storage::Key]) {
        let Phase::CheckFence(f) = &self.phase else {
            return;
        };
        let slot = f.slot;
        let found = self.listed_checkpoints(listed);
        if found.iter().any(|&(s, _)| s >= slot) {
            self.send(
                Purpose::ListWitnessSummaries,
                StorageRequest::List {
                    prefix: keys::sum_prefix(&self.ns),
                },
            );
        } else {
            self.serve_on_fence();
        }
    }

    /// The witness's `sum/` listing: a summary at or above our fence's slot means history may
    /// have been deleted there, so recovery restarts (T27); none lets the fence stand.
    fn on_witness_summaries(&mut self, listed: &[crate::storage::Key]) {
        let Phase::CheckFence(f) = &self.phase else {
            return;
        };
        let (slot, hash) = (f.slot, f.hash);
        if listed
            .iter()
            .filter_map(keys::parse_sum)
            .any(|(s, _)| s >= slot)
        {
            self.abandoned = Some((slot, hash));
            self.raise_restart_floor(slot);
            self.restart(Some(Transition::T27));
        } else {
            self.serve_on_fence();
        }
    }

    /// Restarts recovery at `LoadCheckpoint` with a fresh List (`witnessed`: on a witness's
    /// word, counted as that transition, T27 for the fence witness and T28 for the break
    /// witness; `None` after the checkpoints at or above the restart floor all failed); or,
    /// with `max_recovery_restarts` taken, closes `HistoryTrimmed`.
    fn restart(&mut self, witnessed: Option<Transition>) {
        if self.restarts >= self.config.max_recovery_restarts {
            return self.close(CloseReason::HistoryTrimmed);
        }
        self.restarts += 1;
        if let Some(t) = witnessed {
            self.coverage.record(t);
        }
        // The compactor's seed describes the final pass only.
        self.recovered.checkpoint = 0;
        self.recovered.checkpoint_bytes = 0;
        self.recovered.tail_bytes = 0;
        self.enter(Phase::LoadCheckpoint(LoadState::default()));
        self.send(
            Purpose::ListCheckpoints,
            StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
        );
    }

    /// Why `seg` does not chain onto what was replayed, if it does not.
    pub(super) fn hash_break(&self, seg: &Segment) -> Option<String> {
        (seg.header.prev_hash != self.index.last_hash())
            .then(|| format!("prev_hash mismatch at segment {}", seg.header.segment.0))
    }

    /// Replay met a broken hash chain at `slot`. Before closing `Corrupt` (counted as `t`),
    /// list `sum/`: see [`Phase::CheckBreak`] and the module docs.
    pub(super) fn check_break(&mut self, slot: SegNo, reason: String, t: Transition) {
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::BreakClosesCorrupt) {
            return self.close_as(t, corrupt(reason));
        }
        self.enter(Phase::CheckBreak(BreakState {
            slot,
            reason,
            close_as: t,
        }));
        self.send(
            Purpose::ListBreakWitness,
            StorageRequest::List {
                prefix: keys::sum_prefix(&self.ns),
            },
        );
    }

    /// The break witness's `sum/` listing. A summary at or above the broken slot: a GC floor
    /// may stand there, so the segments replayed before the break may include a stale owner's
    /// junk fence in a hole below it; restart and try only checkpoints at or above the slot
    /// (T28, counted against `max_recovery_restarts`). None: the log itself is broken, and
    /// the owner closes `Corrupt` as it always did.
    fn on_break_witness(&mut self, listed: &[crate::storage::Key]) {
        let Phase::CheckBreak(b) = &self.phase else {
            return;
        };
        let (slot, reason, t) = (b.slot, b.reason.clone(), b.close_as);
        if listed
            .iter()
            .filter_map(keys::parse_sum)
            .any(|(s, _)| s >= slot)
        {
            self.raise_restart_floor(slot);
            self.restart(Some(Transition::T28));
        } else {
            self.close_as(t, corrupt(reason));
        }
    }

    fn raise_restart_floor(&mut self, slot: SegNo) {
        self.restart_floor = Some(self.restart_floor.map_or(slot, |f| f.max(slot)));
    }

    /// The witness shows no checkpoint at or above our fence: apply it and start serving.
    fn serve_on_fence(&mut self) {
        let Phase::CheckFence(f) = &self.phase else {
            return;
        };
        let (slot, segment, hash, bytes) = (f.slot, f.segment.clone(), f.hash, f.bytes.clone());
        if let Err(e) = self.index.apply_chained(&segment, hash) {
            return self.close(corrupt(e.reason));
        }
        self.coverage.record(Transition::T7);
        self.recovered.tail_bytes += bytes.len() as u64;
        self.outbox.push_back(Output::Committed {
            segment: slot,
            bytes,
        });
        // The submissions queued during recovery are admitted by the `serving_pump` that ends
        // this input's `handle`.
        self.enter(Phase::Serving(Box::new(ServingState::new())));
    }
}
