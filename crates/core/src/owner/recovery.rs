//! Recovery, S1-S4 (spec section 5.5): claim an epoch, load the latest checkpoint, probe and
//! replay the log tail, then write a fence segment and witness it.
//!
//! **Whether the namespace runs log retention** (retention spec section 3.6.11) is fixed at its
//! first open; `keep_checkpoints` is not part of it. Each `epoch/<e>` record carries it: the
//! claim of `epoch/1` (no epoch listed) records ours, and every later claim first reads the
//! newest listed record (one Get) and claims the next epoch only if the setting is ours, so
//! every record holds `epoch/1`'s. Racing first
//! opens resolve on `epoch/1`'s create-only put: the loser re-lists, reads the winner's record
//! and, with another setting, closes `CloseReason::InvalidConfig` having written nothing. A
//! record that is gone or does not decode is damage (`Corrupt`): `epoch/` objects are never
//! deleted. "Ours" is the setting of the compactor beside the owner; an owner with no
//! compactor ([`Retention::NoCompactor`]) deletes nothing, so it never compares: it carries
//! the newest record's setting forward, and on a first open records off (ruling R77).
//!
//! **Trim markers** (retention spec section 3.6.7). Log retention deletes history below a
//! floor, so recovery can read into a hole where history was. Before any delete, the deleting
//! GC pass confirms its history marker `trim/<F>-<q>`, and nothing at or above the largest
//! marker's floor `F_g` is ever deleted (`log/F_g` included). So recovery decides by one exact
//! rule, with no inference from configuration or summaries: **a failure that suspects slot `s`
//! restarts recovery iff `s < F_g`** for the largest marker listed after the failure;
//! otherwise it is damage.
//!
//! - **The fence witness (T27).** After the fence lands at slot P, the owner lists `trim/`.
//!   `P < F_g`: P lies below a floor, so it was written once and is empty only because it was
//!   deleted; the fence sits in a hole, which looks exactly like the log's end to the probe,
//!   and recovery restarts. Otherwise nothing at P was ever deleted, the replay that reached
//!   `P - 1` chained through history that is kept, and the owner serves (T7). A compactor that
//!   checkpoints our own fence before the witness List raises the floor to at most P, never
//!   above it.
//! - **The failure witness (T28).** A replay failure that would close `Corrupt` (in the tail
//!   probe, or while the slot rule absorbs a predecessor's segment during fencing) lists
//!   `trim/` first (`Phase::CheckTrim`). The suspect of a `prev_hash` break between slots
//!   `t - 1` and `t` is `t - 1` (the slot whose bytes `t` rejects: a stale owner's junk fence
//!   in a hole at `F_g - 1`, noticed reading the kept `log/F_g`, suspects `F_g - 1`); of a
//!   segment that does not decode, fails its CRC, names another namespace or slot, or breaks
//!   epoch order, its own slot. An epoch above ours is still `Fenced`, not a failure.
//! - **After a restart** the owner tries only checkpoints at or above the proving marker's
//!   floor (the restart floor): older ones would replay back into the deleted range. If none
//!   of them loads, it lists `trim/` again: a larger history marker means the floor moved past
//!   them (T29, a restart with the new floor); the same marker means every checkpoint at or
//!   above the floor is damaged, and it closes `Corrupt`.
//!
//! Every restart emits `Notice::RecoveryRestarted` with its suspect and marker, and counts
//! toward `max_recovery_restarts`; once those are taken, the next closes
//! `CloseReason::HistoryTrimmed`. Every restart after the first needs a strictly larger marker
//! (the owner reads only at or above the previous floor, so every later suspect is at or
//! above it), so the count is bounded by the GC passes that overtook this open. Damage costs
//! at most one restart (the first attempt is unfiltered and may fall below the floor), then
//! `Corrupt`, never `HistoryTrimmed`.
use super::state::{FenceState, LoadState, Phase, Purpose, ServingState, TrimCheck};
use super::{corrupt, mismatched, CloseReason, Notice, Output, Owner, Retention, SkipKind};
use crate::coverage::Transition;
use crate::encoding::{
    classify_checkpoint, decode_epoch_record, decode_segment_at, encode_epoch_record,
    encode_segment, segment_hash, EpochRecord,
};
use crate::index::Index;
use crate::keys;
use crate::retention::largest_marker;
use crate::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::tail::TailReader;
use crate::types::*;
use bytes::Bytes;

fn on_off(on: bool) -> &'static str {
    if on {
        "on"
    } else {
        "off"
    }
}

/// Why tail replay stopped short.
enum Stop {
    /// Not a failure of the log: closes at once (`Fenced`).
    Close(CloseReason),
    /// A failure that would close `Corrupt`, suspecting this slot: see `check_trim`.
    Fail(SegNo, String),
}

impl Stop {
    /// `reason`, met at `slot`: a `Corrupt` is a failure suspecting `slot`.
    fn at(slot: SegNo, reason: CloseReason) -> Stop {
        match reason {
            CloseReason::Corrupt(why) => Stop::Fail(slot, why),
            other => Stop::Close(other),
        }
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
                        Some(b) if b[..] == self.epoch_record()[..] => self.claimed(e),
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
            (Purpose::GetPredecessor(e), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_predecessor(e, got);
                }
            }
            (Purpose::ListCheckpoints, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    let found = self.listed_checkpoints(&keys);
                    self.load_from(found);
                }
            }
            (Purpose::GetCheckpoint(s, seq), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    let len = got.as_ref().map_or(0, |b| b.len() as u64);
                    match self.load_checkpoint(s, seq, got) {
                        Ok(index) => {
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
                            if let Phase::LoadCheckpoint(l) = &mut self.phase {
                                l.missing |= kind == SkipKind::Missing;
                            }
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
            (Purpose::ListTrim, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    self.on_trim_listed(&keys);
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

    /// Claims the epoch after the newest listed one. A fresh namespace (none listed) is
    /// claimed at once, and `epoch/1` records our setting (off without a compactor) as the
    /// namespace's; otherwise
    /// the newest record is read first and must hold the same setting (`on_predecessor`).
    fn claim_after(&mut self, listed: &[crate::storage::Key]) {
        match listed.iter().filter_map(keys::parse_number).max() {
            None => self.put_epoch(Epoch(1)),
            Some(max) => self.send(
                Purpose::GetPredecessor(Epoch(max)),
                StorageRequest::Get {
                    key: keys::epoch(&self.ns, Epoch(max)),
                    range: None,
                },
            ),
        }
    }

    /// The newest listed epoch's record. Its setting (log retention on or off) is the
    /// namespace's: every claim copies its predecessor's after this check, and `epoch/1` is
    /// created only once. Beside a compactor with a different setting, the owner closes
    /// `InvalidConfig` with nothing written; without a compactor it adopts the record's. A
    /// record that is gone or does not decode is damage (`epoch/` objects are never deleted).
    fn on_predecessor(&mut self, e: Epoch, got: Option<Bytes>) {
        let key = keys::epoch(&self.ns, e);
        let record = match got.as_deref().map(decode_epoch_record) {
            None => return self.close(corrupt(format!("{}: listed but missing", key.as_str()))),
            Some(Err(why)) => {
                return self.close(corrupt(format!("{}: {}", key.as_str(), why.reason)))
            }
            Some(Ok(record)) => record,
        };
        let ours = match self.retention {
            // Nothing beside us deletes: carry the namespace's setting forward.
            Retention::NoCompactor => record.log_retention,
            Retention::Compactor(r) => r.is_some(),
        };
        if record.log_retention != ours {
            return self.close(CloseReason::InvalidConfig(format!(
                "namespace {:?} was created with log retention {}; this engine runs it {} \
                 (whether a namespace runs log retention is fixed at creation)",
                self.ns.as_str(),
                on_off(record.log_retention),
                on_off(ours)
            )));
        }
        let Some(next) = e.0.checked_add(1) else {
            return self.close(corrupt("epoch counter exhausted"));
        };
        self.recorded = ours;
        self.put_epoch(Epoch(next));
    }

    fn put_epoch(&mut self, e: Epoch) {
        self.send(
            Purpose::PutEpoch(e),
            StorageRequest::PutIfAbsent {
                key: keys::epoch(&self.ns, e),
                bytes: self.epoch_record(),
            },
        );
    }

    /// The bytes of the `epoch/<e>` object we claim: our instance, and the namespace's
    /// setting as we record it (`recorded`; fixed before each put, so a `GetEpoch` compares
    /// against the bytes we sent).
    fn epoch_record(&self) -> Bytes {
        encode_epoch_record(&EpochRecord {
            instance: self.instance,
            log_retention: self.recorded,
        })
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
        self.fence_absorbs = 0;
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
    ///
    /// A re-list (ruling R54, mirroring the reader's rule P8): when the attempt saw a listed
    /// checkpoint missing, it lists `ckpt/` again; a listing that names a checkpoint not in
    /// the union of every listing this attempt saw is tried afresh, and one that adds none is
    /// stable, so the attempt gives up on it (ruling R78). A thinner may delete checkpoints
    /// between a List and their Gets, but never the newest, so a re-list finds the newer ones.
    /// No cap is needed: the union only grows, and only by keys that were created, so a
    /// listing that flaps ({3}, {3,5}, {3}, ...) stops at its third List. Re-lists after the
    /// first wait a backoff, so even a store outside its contract is not polled in a tight
    /// loop; time decides only when, never how the set is judged.
    fn load_from(&mut self, mut found: Vec<(SegNo, Seq)>) {
        if let Some((floor, _)) = self.restart_marker {
            found.retain(|&(s, _)| s >= floor);
        }
        let first = self.restart_marker.is_none();
        let Phase::LoadCheckpoint(l) = &mut self.phase else {
            debug_assert!(false, "checkpoint listing outside LoadCheckpoint");
            return;
        };
        let grew = found.iter().fold(false, |grew, &c| l.seen.insert(c) | grew);
        if l.missing && !grew {
            return self.no_checkpoint_loads();
        }
        if found.is_empty() && first && l.used.is_empty() {
            self.coverage.record(Transition::T3);
        }
        l.missing = false;
        l.used = found.clone();
        l.remaining = found;
        self.try_next_checkpoint();
    }

    /// Gets the newest checkpoint not yet tried. With none left: a re-list if one was missing,
    /// else see `no_checkpoint_loads`.
    fn try_next_checkpoint(&mut self) {
        let Phase::LoadCheckpoint(l) = &mut self.phase else {
            debug_assert!(false, "try_next_checkpoint outside LoadCheckpoint");
            return;
        };
        match l.remaining.pop() {
            None if l.missing => {
                l.relists += 1;
                let delay = if l.relists > 1 {
                    self.config.backoff_initial_us
                } else {
                    0
                };
                self.send_after(
                    delay,
                    Purpose::ListCheckpoints,
                    StorageRequest::List {
                        prefix: keys::ckpt_prefix(&self.ns),
                    },
                )
            }
            None => self.no_checkpoint_loads(),
            Some((s, seq)) => self.send(
                Purpose::GetCheckpoint(s, seq),
                StorageRequest::Get {
                    key: keys::ckpt(&self.ns, s, seq),
                    range: None,
                },
            ),
        }
    }

    /// No checkpoint of a stable listing loads: replay from `log/1`; after a restart, when
    /// that would lead back into deleted history, check the markers instead (T29 or
    /// `Corrupt`).
    fn no_checkpoint_loads(&mut self) {
        match self.restart_marker {
            Some((floor, _)) => self.enter_check_trim(TrimCheck {
                suspect: floor,
                reason: format!("no checkpoint at or above segment {} loads", floor.0),
                close_as: Transition::T24,
                restart_as: Transition::T29,
            }),
            None => self.start_probe(Index::empty()),
        }
    }

    /// A checkpoint that is missing, does not decode, or does not match its key is `Bad`:
    /// recovery skips it. One that decodes and matches but whose epoch cannot be in history
    /// closes the owner, since that is a newer owner or a bug, not damage.
    fn load_checkpoint(&self, s: SegNo, seq: Seq, got: Option<Bytes>) -> Result<Index, CkptError> {
        let kind = match got {
            None => SkipKind::Missing,
            Some(_) => SkipKind::Damaged,
        };
        let ck = classify_checkpoint(&self.ns, s, seq, got.as_deref())
            .map_err(|reason| CkptError::Bad(kind, reason))?;
        self.check_epoch(ck.epoch).map_err(CkptError::Close)?;
        Ok(Index::from_checkpoint(&ck))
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
            Err(Stop::Fail(suspect, reason)) => {
                return self.check_trim(suspect, reason, Transition::T6)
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
    /// A segment that fails a check is a `Stop::Fail` suspecting its slot; one that does not
    /// chain onto the last one replayed suspects the slot before it (see the module docs).
    fn replay_slot(&mut self, slot: u64, bytes: &[u8]) -> Result<(), Stop> {
        let at = SegNo(slot);
        let seg = self.decode_slot(slot, bytes).map_err(|r| Stop::at(at, r))?;
        self.check_epoch(seg.header.epoch)
            .map_err(|r| Stop::at(at, r))?;
        if let Some(reason) = self.hash_break(&seg) {
            return Err(Stop::Fail(SegNo(slot.saturating_sub(1)), reason));
        }
        self.index
            .apply_chained(&seg, segment_hash(bytes))
            .map_err(|e| Stop::Fail(at, e.reason))?;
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
        self.list_trim(Purpose::ListWitness);
    }

    fn list_trim(&mut self, purpose: Purpose) {
        self.send(
            purpose,
            StorageRequest::List {
                prefix: keys::trim_prefix(&self.ns),
            },
        );
    }

    /// The fence witness's `trim/` listing: the fence's slot below the largest history marker's
    /// floor means it sits in deleted history, so recovery restarts (T27); otherwise the fence
    /// stands.
    fn on_witness(&mut self, listed: &[crate::storage::Key]) {
        let Phase::CheckFence(f) = &self.phase else {
            return;
        };
        let slot = f.slot;
        match largest_marker(listed) {
            Some(marker) if slot < marker.0 => self.restart(Transition::T27, slot, marker),
            _ => self.serve_on_fence(),
        }
    }

    /// Restarts recovery at `LoadCheckpoint` with a fresh List, proven by `marker` above
    /// `suspect` and counted as `cause`; or, with `max_recovery_restarts` taken, closes
    /// `HistoryTrimmed`.
    fn restart(&mut self, cause: Transition, suspect: SegNo, marker: (SegNo, Seq)) {
        if self.restarts >= self.config.max_recovery_restarts {
            self.outbox
                .push_back(Output::Notice(Notice::RestartCapReached {
                    cause,
                    suspect,
                    marker,
                }));
            return self.close(CloseReason::HistoryTrimmed);
        }
        self.restarts += 1;
        self.fence_absorbs = 0;
        self.coverage.record(cause);
        self.restart_marker = Some(self.restart_marker.map_or(marker, |m| m.max(marker)));
        self.outbox
            .push_back(Output::Notice(Notice::RecoveryRestarted {
                cause,
                suspect,
                marker,
            }));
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

    /// A replay failure suspecting `suspect`: before closing `Corrupt` (counted as `close_as`),
    /// the failure witness lists `trim/` (see the module docs).
    pub(super) fn check_trim(&mut self, suspect: SegNo, reason: String, close_as: Transition) {
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::BreakClosesCorrupt) {
            return self.close_as(close_as, corrupt(reason));
        }
        self.enter_check_trim(TrimCheck {
            suspect,
            reason,
            close_as,
            restart_as: Transition::T28,
        });
    }

    fn enter_check_trim(&mut self, check: TrimCheck) {
        self.enter(Phase::CheckTrim(check));
        self.list_trim(Purpose::ListTrim);
    }

    /// The failure witness's `trim/` listing: the suspect below the largest history marker's
    /// floor restarts recovery; otherwise the failure is damage, and the owner closes.
    fn on_trim_listed(&mut self, listed: &[crate::storage::Key]) {
        let Phase::CheckTrim(c) = &self.phase else {
            return;
        };
        let (suspect, restart_as, close_as) = (c.suspect, c.restart_as, c.close_as);
        match largest_marker(listed) {
            Some(marker) if suspect < marker.0 => self.restart(restart_as, suspect, marker),
            _ => {
                let reason = c.reason.clone();
                self.close_as(close_as, corrupt(reason))
            }
        }
    }

    /// The witness shows no marker above our fence: apply it and start serving.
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
