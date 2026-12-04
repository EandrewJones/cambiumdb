//! Writing a checkpoint and its summary, then thinning (compaction-retention spec sections
//! 2.1, steps 1 to 8, 1.3 and 2.3). Runs only while a grant is held, after a build.
//!
//! 1. Encode the index's checkpoint, and 2. decode it again: a mismatch is a bug and closes
//!    the compactor `Corrupt`.
//! 3. List `ckpt/`. A checkpoint at or above ours means another compactor got there first:
//!    drop the index and reload from storage, still under the grant.
//! 4. `PutIfAbsent` it. On `AlreadyExists`, Get the key: our bytes, or other bytes that decode
//!    for the same namespace, segment and `last_seq`, count as present (and that Get is the
//!    read-back). Anything else gives up.
//! 5. Read back: Get the key and compare with what was put. A mismatch gives up.
//! 6. Only then put the summary, `sum/<segment>-<last_seq>`.
//! 7. Thinning: List `ckpt/` and `sum/`, and delete every checkpoint older than the newest
//!    `keep_checkpoints` *eligible* ones (0 counts as 1; `u32::MAX` turns thinning off). A
//!    checkpoint is eligible when a summary for its segment is listed; one without (the
//!    compactor stopped between the two puts) never counts toward the kept ones. The newest
//!    listed checkpoint is never deleted, and nothing but checkpoints is. At most
//!    `probe_window` deletes are outstanding at once, oldest first.
//! 8. `Released`, with the index resident.
//!
//! Giving up writes no summary and keeps the index; no checkpoint is attempted again until the
//! tail passes the one given up on. Storage errors retry with backoff and `Permanent` closes,
//! as everywhere in the compactor.
use super::state::{Phase, Purpose, Write};
use super::Compactor;
use crate::encoding::{classify_checkpoint, decode_checkpoint, encode_checkpoint, encode_summary};
use crate::index::Index;
use crate::keys;
use crate::owner::CloseReason;
use crate::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use crate::types::*;
use bytes::Bytes;
use sha2::{Digest, Sha256};

impl Compactor {
    /// Steps 1 to 3.
    pub(super) fn start_write(&mut self, index: Index) {
        let segment = index.last_segment();
        #[allow(unused_mut)]
        let mut ck = index.to_checkpoint(&self.ns);
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::CheckpointOmitsOutcomes) {
            ck.outcomes.clear();
        }
        let bytes = encode_checkpoint(&ck);
        let verified = decode_checkpoint(&bytes).is_ok_and(|d| d == ck);
        self.enter(Phase::Write(Box::new(Write {
            index,
            segment,
            bytes,
            covers_from: SegNo(self.tail.covered()),
            blobs_written: self.tail.blobs_through(segment.0),
            counted_bytes: self.tail.bytes(),
            read_back: false,
            summarised: false,
            thin_checkpoints: None,
            thin_summaries: None,
            to_delete: Vec::new(),
            deleting: 0,
        })));
        if !verified {
            return self.close(CloseReason::Corrupt(format!(
                "checkpoint {} does not decode to what was encoded",
                segment.0
            )));
        }
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::CompactorSkipsListBeforeCheckpoint) {
            return self.put_checkpoint();
        }
        self.send(
            Purpose::ListBeforePut,
            StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
        );
    }

    fn write(&self) -> Option<&Write> {
        match &self.phase {
            Phase::Write(w) => Some(w),
            _ => None,
        }
    }

    fn write_mut(&mut self) -> Option<&mut Write> {
        match &mut self.phase {
            Phase::Write(w) => Some(w),
            _ => None,
        }
    }

    pub(super) fn on_write_response(
        &mut self,
        purpose: Purpose,
        request: StorageRequest,
        resp: StorageResponse,
    ) {
        match (purpose, resp) {
            (Purpose::ListBeforePut, StorageResponse::List(r)) => {
                if let Some(listed) = self.take_read(purpose, request, r) {
                    self.on_listed_before_put(&listed);
                }
            }
            (Purpose::PutCheckpoint, StorageResponse::Put(r)) => {
                match self.take_read(purpose, request, r) {
                    Some(PutOutcome::Created) => self.present(None),
                    Some(PutOutcome::AlreadyExists) => self.get_checkpoint(Purpose::CheckExisting),
                    None => {}
                }
            }
            (Purpose::CheckExisting, StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_existing(got);
                }
            }
            (Purpose::ReadBack, StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_read_back(got);
                }
            }
            (Purpose::PutSummary, StorageResponse::Put(r)) => {
                if self.take_read(purpose, request, r).is_some() {
                    // `AlreadyExists`: an earlier attempt's summary of this same checkpoint.
                    if let Some(w) = self.write_mut() {
                        w.summarised = true;
                    }
                    self.next_step();
                }
            }
            (Purpose::ThinCheckpoints, StorageResponse::List(r)) => {
                if let Some(listed) = self.take_read(purpose, request, r) {
                    let found = numbers(&listed, keys::parse_number);
                    if let Some(w) = self.write_mut() {
                        w.thin_checkpoints = Some(found);
                    }
                    self.maybe_delete();
                }
            }
            (Purpose::ThinSummaries, StorageResponse::List(r)) => {
                if let Some(listed) = self.take_read(purpose, request, r) {
                    let found = numbers(&listed, |k| keys::parse_sum(k).map(|(s, _)| s.0));
                    if let Some(w) = self.write_mut() {
                        w.thin_summaries = Some(found);
                    }
                    self.maybe_delete();
                }
            }
            (Purpose::Delete(_), StorageResponse::Delete(r)) => {
                if self.take_read(purpose, request, r).is_some() {
                    self.on_deleted();
                }
            }
            _ => self.close(CloseReason::StoragePermanent(
                "response kind does not match request".into(),
            )),
        }
    }

    /// Step 3's answer: reload if a checkpoint at or above ours exists, else put.
    fn on_listed_before_put(&mut self, listed: &[Key]) {
        let Some(segment) = self.write().map(|w| w.segment) else {
            return;
        };
        let newest = numbers(listed, keys::parse_number).last().copied();
        if let Some(n) = newest {
            self.newest_checkpoint = self.newest_checkpoint.max(n.0);
            if n >= segment {
                // The pending requests and the index go with the phase.
                return self.start_load();
            }
        }
        self.put_checkpoint();
    }

    fn put_checkpoint(&mut self) {
        let Some(w) = self.write() else {
            return;
        };
        let request = StorageRequest::PutIfAbsent {
            key: keys::ckpt(&self.ns, w.segment),
            bytes: w.bytes.clone(),
        };
        self.send(Purpose::PutCheckpoint, request);
    }

    fn get_checkpoint(&mut self, purpose: Purpose) {
        let Some(segment) = self.write().map(|w| w.segment) else {
            return;
        };
        self.get(purpose, keys::ckpt(&self.ns, segment));
    }

    /// `AlreadyExists`: present if the stored bytes are ours or an equivalent checkpoint.
    fn on_existing(&mut self, got: Option<Bytes>) {
        let Some(w) = self.write() else {
            return;
        };
        let equivalent = match &got {
            Some(b) if *b == w.bytes => true,
            stored => classify_checkpoint(&self.ns, w.segment, stored.as_deref())
                .is_ok_and(|ck| ck.last_seq == w.index.last_seq()),
        };
        match got {
            Some(b) if equivalent => self.present(Some(b)),
            _ => self.give_up(),
        }
    }

    /// The checkpoint is stored: C and the tail move on. `stored` is what a Get found there,
    /// which also serves as the read-back; `None` after `Created`.
    fn present(&mut self, stored: Option<Bytes>) {
        let Phase::Write(w) = &mut self.phase else {
            return;
        };
        if let Some(b) = stored {
            w.bytes = b;
            w.read_back = true;
        }
        let (segment, len, counted) = (w.segment.0, w.bytes.len() as u64, w.counted_bytes);
        self.tail.checkpointed(segment, len, counted);
        self.newest_checkpoint = self.newest_checkpoint.max(segment);
        self.next_step();
    }

    fn on_read_back(&mut self, got: Option<Bytes>) {
        let Some(w) = self.write_mut() else {
            return;
        };
        if got.as_ref() == Some(&w.bytes) {
            w.read_back = true;
            self.next_step();
        } else {
            self.give_up();
        }
    }

    /// Read back, then the summary, then thinning.
    fn next_step(&mut self) {
        let Some(w) = self.write() else {
            return;
        };
        #[cfg(feature = "mutation-testing")]
        let summary_first = crate::mutation::on(crate::mutation::Mutation::SummaryBeforeReadBack);
        #[cfg(not(feature = "mutation-testing"))]
        let summary_first = false;
        match (w.read_back, w.summarised) {
            (true, true) => self.thin(),
            (false, false) if summary_first => self.put_summary(),
            (false, _) => self.get_checkpoint(Purpose::ReadBack),
            (true, false) => self.put_summary(),
        }
    }

    /// Step 6.
    fn put_summary(&mut self) {
        let Some(w) = self.write() else {
            return;
        };
        let sha: [u8; 32] = Sha256::digest(&w.bytes).into();
        let summary = w.index.summary(sha, w.covers_from, w.blobs_written.clone());
        let request = StorageRequest::PutIfAbsent {
            key: keys::sum(&self.ns, w.segment, w.index.last_seq()),
            bytes: encode_summary(&summary),
        };
        self.send(Purpose::PutSummary, request);
    }

    /// Step 7: list `ckpt/` and `sum/`.
    fn thin(&mut self) {
        if self.config.checkpoint.keep_checkpoints == u32::MAX {
            return self.finish_write();
        }
        let (ckpt, sum) = (keys::ckpt_prefix(&self.ns), keys::sum_prefix(&self.ns));
        self.send(
            Purpose::ThinCheckpoints,
            StorageRequest::List { prefix: ckpt },
        );
        self.send(Purpose::ThinSummaries, StorageRequest::List { prefix: sum });
    }

    /// Once both listings are in: delete every checkpoint below the oldest kept eligible one.
    fn maybe_delete(&mut self) {
        let keep = (self.config.checkpoint.keep_checkpoints as usize).max(1);
        let Some(w) = self.write_mut() else {
            return;
        };
        let (Some(listed), Some(summarised)) = (&w.thin_checkpoints, &w.thin_summaries) else {
            return;
        };
        let eligible: Vec<SegNo> = listed
            .iter()
            .filter(|s| summarised.binary_search(s).is_ok())
            .copied()
            .collect();
        // The oldest of the newest `keep` eligible ones; with fewer, nothing is deleted. It is
        // at most the newest listed, so the newest is never below it.
        #[allow(unused_mut)]
        let mut cut = eligible.len().checked_sub(keep).map(|i| eligible[i]);
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::ThinningDeletesNewest) {
            cut = listed.last().map(|s| SegNo(s.0 + 1));
        }
        if let Some(cut) = cut {
            w.to_delete = listed.iter().rev().filter(|s| **s < cut).copied().collect();
        }
        self.send_deletes();
    }

    /// Sends deletes while fewer than `probe_window` are outstanding; done when none is left.
    fn send_deletes(&mut self) {
        let window = self.config.probe_window.max(1);
        loop {
            let Some(w) = self.write_mut() else {
                return;
            };
            if w.deleting >= window {
                return;
            }
            let Some(s) = w.to_delete.pop() else {
                if w.deleting == 0 {
                    self.finish_write();
                }
                return;
            };
            w.deleting += 1;
            let key = keys::ckpt(&self.ns, s);
            self.send(Purpose::Delete(s), StorageRequest::Delete { key });
        }
    }

    fn on_deleted(&mut self) {
        let Some(w) = self.write_mut() else {
            return;
        };
        w.deleting = w.deleting.saturating_sub(1);
        self.send_deletes();
    }

    /// Step 8.
    fn finish_write(&mut self) {
        let Phase::Write(w) = std::mem::replace(&mut self.phase, Phase::Waiting) else {
            return;
        };
        self.settle(w.index);
    }

    /// No summary for this checkpoint; nothing more is tried until the tail passes it.
    fn give_up(&mut self) {
        let Phase::Write(w) = std::mem::replace(&mut self.phase, Phase::Waiting) else {
            return;
        };
        self.newest_checkpoint = self.newest_checkpoint.max(w.segment.0);
        self.settle(w.index);
    }
}

/// The numbers `parse` finds in `listed`, ascending and without repeats.
fn numbers(listed: &[Key], parse: impl Fn(&Key) -> Option<u64>) -> Vec<SegNo> {
    let mut found: Vec<SegNo> = listed.iter().filter_map(parse).map(SegNo).collect();
    found.sort_unstable();
    found.dedup();
    found
}
