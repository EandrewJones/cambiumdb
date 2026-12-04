//! Recovery, S1-S4 (spec section 5.5): claim an epoch, load the latest checkpoint, probe and
//! replay the log tail, then write a fence segment.
use super::state::{FenceState, LoadState, Phase, ProbeState, Purpose, ServingState};
use super::{corrupt, mismatched, CloseReason, Notice, Output, Owner, SkipKind};
use crate::coverage::Transition;
use crate::encoding::{decode_checkpoint, decode_segment, encode_segment, segment_hash};
use crate::index::Index;
use crate::keys;
use crate::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::types::*;
use bytes::Bytes;

const EPOCH_MAGIC: &[u8; 4] = b"CDBE";
const EPOCH_VERSION: u8 = 1;

/// The bytes of an `epoch/<e>` object: `"CDBE" | version u8 | instance id [u8; 16]`.
fn epoch_record(instance: InstanceId) -> Bytes {
    let mut b = Vec::with_capacity(21);
    b.extend_from_slice(EPOCH_MAGIC);
    b.push(EPOCH_VERSION);
    b.extend_from_slice(&instance.0);
    Bytes::from(b)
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
                    let mut found: Vec<SegNo> = keys
                        .iter()
                        .filter_map(keys::parse_number)
                        .map(SegNo)
                        .collect();
                    found.sort_unstable();
                    found.dedup();
                    if found.is_empty() {
                        self.coverage.record(Transition::T3);
                    }
                    let Phase::LoadCheckpoint(l) = &mut self.phase else {
                        debug_assert!(false, "checkpoint listing outside LoadCheckpoint");
                        return;
                    };
                    l.remaining = found;
                    self.try_next_checkpoint();
                }
            }
            (Purpose::GetCheckpoint(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    match self.load_checkpoint(s, got) {
                        Ok((index, ckpt_len)) => {
                            self.coverage.record(Transition::T3);
                            self.start_probe(index, ckpt_len)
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

    /// Gets the newest checkpoint not yet tried; with none left, replays from `log/1`.
    fn try_next_checkpoint(&mut self) {
        let Phase::LoadCheckpoint(l) = &mut self.phase else {
            debug_assert!(false, "try_next_checkpoint outside LoadCheckpoint");
            return;
        };
        match l.remaining.pop() {
            None => self.start_probe(Index::empty(), 0),
            Some(s) => self.send(
                Purpose::GetCheckpoint(s),
                StorageRequest::Get {
                    key: keys::ckpt(&self.ns, s),
                    range: None,
                },
            ),
        }
    }

    /// A checkpoint that is missing, does not decode, or does not match its key is `Bad`:
    /// recovery skips it. One that decodes and matches but whose epoch cannot be in history
    /// closes the owner, since that is a newer owner or a bug, not damage.
    fn load_checkpoint(&self, s: SegNo, got: Option<Bytes>) -> Result<(Index, u64), CkptError> {
        let key = keys::ckpt(&self.ns, s);
        let bad =
            |kind, detail: String| CkptError::Bad(kind, format!("{}: {detail}", key.as_str()));
        let bytes = got.ok_or_else(|| bad(SkipKind::Missing, "listed but missing".into()))?;
        let ck = decode_checkpoint(&bytes).map_err(|e| bad(SkipKind::Damaged, e.reason))?;
        if ck.namespace != self.ns || ck.segment != s {
            return Err(bad(
                SkipKind::Damaged,
                format!(
                    "names namespace {:?} segment {}",
                    ck.namespace.as_str(),
                    ck.segment.0
                ),
            ));
        }
        self.check_epoch(ck.epoch).map_err(CkptError::Close)?;
        Ok((Index::from_checkpoint(&ck), bytes.len() as u64))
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

    fn start_probe(&mut self, index: Index, ckpt_len: u64) {
        let first = index.last_segment().0 + 1;
        // The loaded checkpoint covers everything up to `first - 1`; what follows is the tail.
        self.checkpointer
            .start_tail(index.last_segment().0, ckpt_len);
        self.index = index;
        self.enter(Phase::ProbeTail(ProbeState::new(first)));
        self.pump_probe();
    }

    fn next_replay(&self) -> u64 {
        self.index.last_segment().0 + 1
    }

    /// Issues Gets while the window and the byte budget allow. Each outstanding Get reserves
    /// the largest segment seen so far against `probe_bytes`; `next_replay` is exempt from the
    /// budget because it is replayed on arrival, never buffered, so the probe cannot stall.
    fn pump_probe(&mut self) {
        let next_replay = self.next_replay();
        let window = self.config.probe_window.max(1) as usize;
        let budget = self.config.probe_bytes;
        loop {
            let Phase::ProbeTail(p) = &mut self.phase else {
                return;
            };
            // `next_replay` is never buffered (it replays on arrival), so the buffer alone must
            // respect the budget.
            debug_assert!(
                p.buffered_bytes <= budget && !p.buffer.contains_key(&next_replay),
                "probe buffer {} over budget {budget}",
                p.buffered_bytes
            );
            if p.outstanding.len() >= window {
                return;
            }
            let slot = match p.refetch.first() {
                Some(&r) => r.min(p.next_issue),
                None => p.next_issue,
            };
            if p.first_none.is_some_and(|n| slot >= n) {
                return;
            }
            if slot != next_replay {
                let Some(est) = p.largest_seen else {
                    return;
                };
                let reserved = (p.outstanding.len() as u64 + 1).saturating_mul(est);
                if p.buffered_bytes.saturating_add(reserved) > budget {
                    return;
                }
            }
            if !p.refetch.remove(&slot) {
                p.next_issue += 1;
            }
            p.outstanding.insert(slot);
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
        if !p.outstanding.remove(&slot) {
            return;
        }
        let mut replay_now = None;
        match got {
            None => {
                if p.first_none.is_none_or(|n| slot < n) {
                    p.first_none = Some(slot);
                    // Anything above the end of the log is a racing writer's; the fence will
                    // meet it through the slot rule.
                    let dropped = p.buffer.split_off(&slot);
                    p.buffered_bytes -= dropped.values().map(|b| b.len() as u64).sum::<u64>();
                    p.refetch.retain(|&r| r < slot);
                }
            }
            Some(bytes) => {
                let len = bytes.len() as u64;
                p.largest_seen = Some(p.largest_seen.map_or(len, |l| l.max(len)));
                if p.first_none.is_some_and(|n| slot >= n) {
                    // Beyond the end of the log: not needed.
                } else if slot == next_replay {
                    replay_now = Some(bytes);
                } else if p.buffered_bytes + len > budget {
                    p.refetch.insert(slot);
                } else {
                    p.buffered_bytes += len;
                    p.buffer.insert(slot, bytes);
                }
            }
        }
        if let Some(bytes) = replay_now {
            if let Err(reason) = self.replay_slot(slot, &bytes) {
                return self.close_as(Transition::T6, reason);
            }
        }
        if let Err(reason) = self.drain_probe_buffer() {
            return self.close_as(Transition::T6, reason);
        }
        let next_replay = self.next_replay();
        let Phase::ProbeTail(p) = &self.phase else {
            return;
        };
        if p.first_none == Some(next_replay) {
            self.coverage.record(Transition::T5);
            self.start_fence();
        } else {
            self.pump_probe();
        }
    }

    /// Replays buffered slots while the next one is present.
    fn drain_probe_buffer(&mut self) -> Result<(), CloseReason> {
        loop {
            let slot = self.next_replay();
            let Phase::ProbeTail(p) = &mut self.phase else {
                return Ok(());
            };
            let Some(bytes) = p.buffer.remove(&slot) else {
                return Ok(());
            };
            p.buffered_bytes -= bytes.len() as u64;
            self.replay_slot(slot, &bytes)?;
        }
    }

    /// Decodes and checks a segment read from `slot`: CRC, namespace and slot number.
    pub(super) fn decode_slot(&self, slot: u64, bytes: &[u8]) -> Result<Segment, CloseReason> {
        let seg =
            decode_segment(bytes).map_err(|e| corrupt(format!("slot {slot}: {}", e.reason)))?;
        if seg.header.namespace != self.ns || seg.header.segment != SegNo(slot) {
            return Err(corrupt(format!(
                "slot {slot} holds namespace {:?} segment {}",
                seg.header.namespace.as_str(),
                seg.header.segment.0
            )));
        }
        Ok(seg)
    }

    /// Applies the segment at `next_replay` to the index, checking epoch order and the chain.
    fn replay_slot(&mut self, slot: u64, bytes: &[u8]) -> Result<(), CloseReason> {
        let seg = self.decode_slot(slot, bytes)?;
        self.check_epoch(seg.header.epoch)?;
        self.index
            .apply_chained(&seg, segment_hash(bytes))
            .map_err(|e| corrupt(e.reason))?;
        self.checkpointer.replayed(bytes.len());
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

    /// Our fence is durable: apply it and start serving.
    pub(super) fn fence_landed(&mut self) {
        let Phase::WriteFence(f) = &self.phase else {
            return;
        };
        let (segment, hash, f_len) = (f.segment.clone(), f.hash, f.bytes.len());
        if let Err(e) = self.index.apply_chained(&segment, hash) {
            return self.close(corrupt(e.reason));
        }
        self.coverage.record(Transition::T7);
        let (last, fence_len) = (self.index.last_segment().0, f_len);
        self.checkpointer.seed_from_tail(last, fence_len);
        // The submissions queued during recovery are admitted by the `serving_pump` that ends
        // this input's `handle`.
        self.enter(Phase::Serving(Box::new(ServingState::new())));
    }
}
