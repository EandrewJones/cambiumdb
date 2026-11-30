//! Recovery, S1-S4 (spec section 5.5): claim an epoch, load the latest checkpoint, probe and
//! replay the log tail, then write a fence segment.
use super::state::{FenceState, Phase, ProbeState, Purpose, ServingState};
use super::{CloseReason, Owner};
use crate::encoding::{decode_checkpoint, decode_segment, encode_segment, segment_hash};
use crate::index::Index;
use crate::keys;
use crate::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::types::*;
use bytes::Bytes;

const EPOCH_MAGIC: &[u8; 4] = b"GFSE";
const EPOCH_VERSION: u8 = 1;

/// The bytes of an `epoch/<e>` object: `"GFSE" | version u8 | instance id [u8; 16]`.
fn epoch_record(instance: InstanceId) -> Bytes {
    let mut b = Vec::with_capacity(21);
    b.extend_from_slice(EPOCH_MAGIC);
    b.push(EPOCH_VERSION);
    b.extend_from_slice(&instance.0);
    Bytes::from(b)
}

fn corrupt(reason: impl Into<String>) -> CloseReason {
    CloseReason::Corrupt(reason.into())
}

fn mismatched() -> CloseReason {
    CloseReason::StoragePermanent("response kind does not match request".into())
}

/// What a slot holds, once its bytes decode and belong to this namespace and slot.
enum SlotContent {
    /// Written with our writer token.
    Ours,
    /// A lower epoch's segment: history to replay.
    Predecessor(Segment, [u8; 32]),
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
                        Some(_) => self.list_epochs(),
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
                    match keys.iter().filter_map(keys::parse_number).max() {
                        None => self.start_probe(Index::empty()),
                        Some(n) => {
                            let s = SegNo(n);
                            self.send(
                                Purpose::GetCheckpoint(s),
                                StorageRequest::Get {
                                    key: keys::ckpt(&self.ns, s),
                                    range: None,
                                },
                            );
                        }
                    }
                }
            }
            (Purpose::GetCheckpoint(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    match self.load_checkpoint(s, got) {
                        Ok(index) => self.start_probe(index),
                        Err(reason) => self.close(reason),
                    }
                }
            }
            (Purpose::Probe(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_probe(s.0, got);
                }
            }
            (Purpose::PutSegment(s), StorageResponse::Put(r)) => self.on_fence_put(s, r),
            (Purpose::GetSlot(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_fence_slot(s, got);
                }
            }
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
            Ok(PutOutcome::AlreadyExists) => self.list_epochs(),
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
        self.epoch = e;
        self.enter(Phase::LoadCheckpoint);
        self.send(
            Purpose::ListCheckpoints,
            StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
        );
    }

    // ---- S2: load the latest checkpoint ---------------------------------------------------

    fn load_checkpoint(&self, s: SegNo, got: Option<Bytes>) -> Result<Index, CloseReason> {
        // Objects are never deleted, so a listed checkpoint that is gone breaks the contract.
        let bytes = got.ok_or_else(|| corrupt(format!("listed checkpoint {} missing", s.0)))?;
        let ck = decode_checkpoint(&bytes).map_err(|e| corrupt(e.reason))?;
        if ck.namespace != self.ns || ck.segment != s {
            return Err(corrupt(format!(
                "checkpoint {} names namespace {:?} segment {}",
                s.0,
                ck.namespace.as_str(),
                ck.segment.0
            )));
        }
        self.check_epoch(ck.epoch)?;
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
                return self.close(reason);
            }
        }
        if let Err(reason) = self.drain_probe_buffer() {
            return self.close(reason);
        }
        let next_replay = self.next_replay();
        let Phase::ProbeTail(p) = &self.phase else {
            return;
        };
        if p.first_none == Some(next_replay) {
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
    fn decode_slot(&self, slot: u64, bytes: &[u8]) -> Result<Segment, CloseReason> {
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
        self.backoff.reset();
        Ok(())
    }

    // ---- S4: write the fence --------------------------------------------------------------

    /// Freezes an empty segment with our epoch at the next slot and puts it.
    fn start_fence(&mut self) {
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

    fn fence(&self) -> Option<&FenceState> {
        match &self.phase {
            Phase::WriteFence(f) => Some(f),
            _ => None,
        }
    }

    fn fence_put_request(&self) -> Option<(Purpose, StorageRequest)> {
        let f = self.fence()?;
        Some((
            Purpose::PutSegment(f.slot),
            StorageRequest::PutIfAbsent {
                key: keys::log(&self.ns, f.slot),
                bytes: f.bytes.clone(),
            },
        ))
    }

    fn put_fence(&mut self) {
        if let Some((purpose, request)) = self.fence_put_request() {
            self.send(purpose, request);
        }
    }

    fn on_fence_put(&mut self, s: SegNo, r: Result<PutOutcome, StorageError>) {
        match r {
            Ok(PutOutcome::Created) => self.fence_landed(),
            // The slot rule: every other result is settled by reading the slot.
            Ok(PutOutcome::AlreadyExists)
            | Err(StorageError::Ambiguous)
            | Err(StorageError::Transient) => self.send(
                Purpose::GetSlot(s),
                StorageRequest::Get {
                    key: keys::log(&self.ns, s),
                    range: None,
                },
            ),
            Err(StorageError::Permanent(m)) => self.close(CloseReason::StoragePermanent(m)),
        }
    }

    fn on_fence_slot(&mut self, s: SegNo, got: Option<Bytes>) {
        let Some(bytes) = got else {
            // Nothing landed: re-put the identical bytes after backoff.
            if let Some((purpose, request)) = self.fence_put_request() {
                self.send_later(purpose, request);
            }
            return;
        };
        match self.classify_slot(s, &bytes) {
            Ok(SlotContent::Ours) => self.fence_landed(),
            Ok(SlotContent::Predecessor(seg, hash)) => {
                // A zombie won this slot before our fence: replay it as history, fence the next.
                if let Err(e) = self.index.apply_chained(&seg, hash) {
                    return self.close(corrupt(e.reason));
                }
                self.start_fence();
            }
            Err(reason) => self.close(reason),
        }
    }

    /// The slot rule's reading of a slot that holds bytes, relative to our frozen fence.
    fn classify_slot(&self, s: SegNo, bytes: &Bytes) -> Result<SlotContent, CloseReason> {
        let f = self.fence().ok_or_else(|| corrupt("no frozen segment"))?;
        let seg = self.decode_slot(s.0, bytes)?;
        let h = &seg.header;
        if h.writer == f.segment.header.writer {
            if *bytes != f.bytes {
                return Err(corrupt(format!(
                    "slot {} holds our token, other bytes",
                    s.0
                )));
            }
            return Ok(SlotContent::Ours);
        }
        if h.epoch > self.epoch {
            return Err(CloseReason::Fenced);
        }
        if h.epoch == self.epoch {
            return Err(corrupt(format!(
                "slot {} holds our epoch with another writer token",
                s.0
            )));
        }
        Ok(SlotContent::Predecessor(seg, segment_hash(bytes)))
    }

    fn fence_landed(&mut self) {
        let Some(f) = self.fence() else {
            return;
        };
        let (slot, segment, hash) = (f.slot, f.segment.clone(), f.hash);
        if let Err(e) = self.index.apply_chained(&segment, hash) {
            return self.close(corrupt(e.reason));
        }
        self.enter(Phase::Serving(ServingState { fence_slot: slot }));
    }
}
