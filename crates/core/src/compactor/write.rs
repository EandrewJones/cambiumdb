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
//! 7. Thinning, with log retention off only: of the checkpoints step 3 listed, plus ours,
//!    delete every one older than the newest `keep_checkpoints` *eligible* ones (0 counts as
//!    1; `u32::MAX` turns thinning off), each followed by its summary and its checkpoint
//!    marker once the checkpoint's delete has landed (checkpoint first, spec section 3.2).
//!    Concurrent additions missed by that listing are safe: only listed checkpoints are
//!    deleted, and only below kept ones. The newest is never deleted, nor anything but
//!    checkpoints, their summaries and their markers. At most `probe_window` deletes are
//!    outstanding at once, oldest first.
//!
//!    **The checkpoint marker** (spec section 3.6.5). A thinning that deletes anything first
//!    puts `trim/<cut>-ckpt` for the oldest kept checkpoint `cut`, empty, with `PutIfAbsent`,
//!    and sends no delete until it is confirmed (`Created` or `AlreadyExists`; `Transient`
//!    and `Ambiguous` re-put after backoff). Without log retention, thinned checkpoints are
//!    redundant, except when another engine on the namespace runs log retention: then
//!    thinning may delete that engine's floor checkpoint, and readers need the marker to read
//!    the lost band as `Trimmed` rather than `Corrupt`.
//!
//!    **Eligibility** (spec section 2.3: a summary exists and its sha256 matches the
//!    checkpoint) is decided from memory, with no extra request: a checkpoint is eligible only
//!    if this compactor read it back and put its summary itself (`Compactor::summarised`), so
//!    the summary carries the sha of the bytes read back. A checkpoint this compactor did not
//!    summarise (written before a restart, by another compactor, or summarised by an earlier
//!    attempt that answered `AlreadyExists`) is not eligible: it never counts toward the kept
//!    ones, so thinning keeps more, never fewer, good checkpoints; it is still deleted once it
//!    falls below the cut. Summary keys carry a `last_seq` too, but eligibility goes by
//!    segment and sha.
//!
//!    So a steady-state checkpoint costs one List (step 3), and one marker put when it thins.
//!    `sum/` is listed only when a checkpoint to delete has a summary key this compactor does
//!    not know (one it did not write). Orphaned summaries are left (see
//!    `on_summaries_listed`).
//!
//!    **With log retention on, thinning is skipped** (spec section 3.6.5, audit row 9): it
//!    would delete the current largest history marker's floor checkpoint before the GC pass
//!    that covers it had written its marker. That pass deletes the same checkpoints (its floor
//!    is never below thinning's cut) after its own marker.
//! 8. `Released`, with the index resident; then, with log retention on, a GC pass (module
//!    `gc`).
//!
//! Giving up writes no summary and keeps the index; no checkpoint is attempted again until the
//! tail passes the one given up on. Storage errors retry with backoff and `Permanent` closes,
//! as everywhere in the compactor.
use super::state::{DeleteJob, Phase, Purpose, Write};
use super::{Compactor, CompactorOutput};
use crate::coverage::CompactorTransition::*;
use crate::encoding::{classify_checkpoint, decode_checkpoint, encode_checkpoint, encode_summary};
use crate::index::Index;
use crate::keys;
use crate::owner::{CloseReason, Notice, SkipKind};
use crate::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use crate::types::*;
use bytes::Bytes;
use sha2::{Digest, Sha256};

impl Compactor {
    /// Steps 1 to 3.
    pub(super) fn start_write(&mut self, index: Index) {
        self.coverage.record_compactor(C6);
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
            listed: None,
            doomed: Vec::new(),
            cut: (SegNo(0), Seq(0)),
            to_delete: Vec::new(),
            deleting: 0,
            summaries_of: std::collections::BTreeMap::new(),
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
                if let Some(outcome) = self.take_read(purpose, request, r) {
                    self.on_summary_put(outcome);
                }
            }
            (Purpose::ThinSummaries, StorageResponse::List(r)) => {
                if let Some(listed) = self.take_read(purpose, request, r) {
                    self.on_summaries_listed(&listed);
                }
            }
            (Purpose::ThinPutMarker, StorageResponse::Put(r)) => {
                if self.take_read(purpose, request, r).is_some() {
                    self.start_deletes();
                }
            }
            (Purpose::DeleteCheckpoint(s, q), StorageResponse::Delete(r)) => {
                if self.take_read(purpose, request, r).is_some() {
                    self.on_checkpoint_deleted(s, q);
                }
            }
            (
                Purpose::DeleteSummary(..) | Purpose::DeleteMarker(..),
                StorageResponse::Delete(r),
            ) => {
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
        let mut found: Vec<(SegNo, Seq)> = listed.iter().filter_map(keys::parse_ckpt).collect();
        found.sort_unstable();
        found.dedup();
        let newest = found.last().map(|(s, _)| *s);
        if let Some(w) = self.write_mut() {
            w.listed = Some(found);
        }
        if let Some(n) = newest {
            self.newest_checkpoint = self.newest_checkpoint.max(n.0);
            if n >= segment {
                // The pending requests and the index go with the phase.
                self.coverage.record_compactor(C8);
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
            key: keys::ckpt(&self.ns, w.segment, w.index.last_seq()),
            bytes: w.bytes.clone(),
        };
        self.send(Purpose::PutCheckpoint, request);
    }

    fn get_checkpoint(&mut self, purpose: Purpose) {
        let Some((segment, last_seq)) = self.write().map(|w| (w.segment, w.index.last_seq()))
        else {
            return;
        };
        self.get(purpose, keys::ckpt(&self.ns, segment, last_seq));
    }

    /// `AlreadyExists`: present if the stored bytes are ours or an equivalent checkpoint.
    fn on_existing(&mut self, got: Option<Bytes>) {
        let Some(w) = self.write() else {
            return;
        };
        let equivalent = match &got {
            Some(b) if *b == w.bytes => true,
            stored => {
                classify_checkpoint(&self.ns, w.segment, w.index.last_seq(), stored.as_deref())
                    .is_ok()
            }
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
            // Never summarised, so never eligible: tell the operator, who otherwise cannot
            // see why this checkpoint is never used.
            let segment = w.segment;
            self.outbox
                .push_back(CompactorOutput::Notice(Notice::CheckpointSkipped {
                    segment,
                    kind: SkipKind::Damaged,
                    reason: "read-back differs from the bytes put".into(),
                }));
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

    /// The summary is stored. Only one this compactor created makes its checkpoint eligible
    /// for thinning: `AlreadyExists` (an earlier attempt's, or another compactor's) is not
    /// verified. With log retention on, GC learns the checkpoint's sha either way (it was read
    /// back) and holds a summary it created; one that already existed it reads and checks.
    fn on_summary_put(&mut self, outcome: PutOutcome) {
        let retention = self.config.log_retention.is_some();
        let Phase::Write(w) = &mut self.phase else {
            return;
        };
        w.summarised = true;
        let (segment, last_seq) = (w.segment, w.index.last_seq());
        let sha: [u8; 32] = Sha256::digest(&w.bytes).into();
        if retention {
            self.known_sha.insert((segment, last_seq), sha);
        }
        if outcome == PutOutcome::Created {
            self.summarised.insert(segment, (last_seq, sha));
            if retention {
                let summary = w.index.summary(sha, w.covers_from, w.blobs_written.clone());
                self.summaries.insert((segment, last_seq), summary);
            }
        }
        self.next_step();
    }

    /// Step 7: pick what to delete from the step-3 listing plus ours. Skipped with log
    /// retention on: GC deletes these checkpoints after its marker.
    fn thin(&mut self) {
        let keep = self.config.checkpoint.keep_checkpoints;
        let skip = keep == u32::MAX || self.config.log_retention.is_some();
        let Phase::Write(w) = &mut self.phase else {
            return;
        };
        let mut listed = w.listed.clone().unwrap_or_default();
        listed.push((w.segment, w.index.last_seq()));
        listed.sort_unstable();
        listed.dedup();
        if w.listed.is_some() {
            // What the listing lacks below ours was deleted: forget it.
            let segment = w.segment;
            self.summarised.retain(|s, _| {
                *s >= segment || listed.binary_search_by_key(s, |(l, _)| *l).is_ok()
            });
        }
        if skip {
            return self.finish_write();
        }
        let keep = (keep as usize).max(1);
        let eligible: Vec<(SegNo, Seq)> = listed
            .iter()
            .filter(|(s, _)| self.summarised.contains_key(s))
            .copied()
            .collect();
        // The oldest of the newest `keep` eligible ones; with fewer, nothing is deleted. It is
        // at most ours, the newest listed, so the newest is never below it.
        #[allow(unused_mut)]
        let mut cut = eligible.len().checked_sub(keep).map(|i| eligible[i]);
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::ThinningDeletesNewest) {
            cut = listed.last().map(|&(s, q)| (SegNo(s.0 + 1), q));
        }
        let Some(cut) = cut else {
            return self.finish_write();
        };
        w.cut = cut;
        w.doomed = listed.into_iter().filter(|c| c.0 < cut.0).collect();
        if w.doomed.is_empty() {
            return self.finish_write();
        }
        for (s, _) in &w.doomed {
            if let Some((seq, _)) = self.summarised.get(s) {
                w.summaries_of.entry(*s).or_default().push(*seq);
            }
        }
        if w.doomed
            .iter()
            .all(|(s, _)| self.summarised.contains_key(s))
        {
            self.put_thin_marker();
        } else {
            let prefix = keys::sum_prefix(&self.ns);
            self.send(Purpose::ThinSummaries, StorageRequest::List { prefix });
        }
    }

    /// The checkpoint marker `trim/<cut>-ckpt`, confirmed before the first delete.
    fn put_thin_marker(&mut self) {
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::ThinningSkipsMarker) {
            return self.start_deletes();
        }
        let Some((s, q)) = self.write().map(|w| w.cut) else {
            return;
        };
        let request = StorageRequest::PutIfAbsent {
            key: keys::trim_ckpt(&self.ns, s, q),
            bytes: Bytes::new(),
        };
        self.send(Purpose::ThinPutMarker, request);
    }

    /// The `sum/` listing: the summary keys of the checkpoints to delete.
    ///
    /// A listed summary below the cut whose checkpoint step 3 did not list is left alone: this
    /// listing follows step 3's, so it may be a racing compactor's summary of a checkpoint
    /// that landed between the two, not an orphan. An orphan left by a compactor that stopped
    /// between a checkpoint's delete and its summary's stays (thinning runs only with log
    /// retention off, where no GC pass deletes it).
    fn on_summaries_listed(&mut self, listed: &[Key]) {
        let Some(w) = self.write_mut() else {
            return;
        };
        for (s, seq) in listed.iter().filter_map(keys::parse_sum) {
            // `doomed` holds only checkpoints below the cut.
            if w.doomed.binary_search_by_key(&s, |(d, _)| *d).is_ok() {
                let seqs = w.summaries_of.entry(s).or_default();
                if !seqs.contains(&seq) {
                    seqs.push(seq);
                }
            }
        }
        self.put_thin_marker();
    }

    /// Queues the doomed checkpoints, oldest first.
    fn start_deletes(&mut self) {
        let Some(w) = self.write_mut() else {
            return;
        };
        let mut jobs: Vec<DeleteJob> = w
            .doomed
            .iter()
            .map(|(s, q)| DeleteJob::Checkpoint(*s, *q))
            .collect();
        jobs.reverse();
        w.to_delete = jobs;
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
            let Some(job) = w.to_delete.pop() else {
                if w.deleting == 0 {
                    self.finish_write();
                }
                return;
            };
            w.deleting += 1;
            let (purpose, key) = match job {
                DeleteJob::Checkpoint(s, q) => {
                    (Purpose::DeleteCheckpoint(s, q), keys::ckpt(&self.ns, s, q))
                }
                DeleteJob::Summary(s, seq) => {
                    (Purpose::DeleteSummary(s, seq), keys::sum(&self.ns, s, seq))
                }
                DeleteJob::Marker(s, q) => {
                    (Purpose::DeleteMarker(s, q), keys::trim_ckpt(&self.ns, s, q))
                }
            };
            self.send(purpose, StorageRequest::Delete { key });
        }
    }

    /// A checkpoint is gone: its summaries go next, then its checkpoint marker (deleting a
    /// missing one is free).
    fn on_checkpoint_deleted(&mut self, s: SegNo, q: Seq) {
        self.summarised.remove(&s);
        let Some(w) = self.write_mut() else {
            return;
        };
        w.to_delete.push(DeleteJob::Marker(s, q));
        for seq in w.summaries_of.remove(&s).unwrap_or_default() {
            w.to_delete.push(DeleteJob::Summary(s, seq));
        }
        self.on_deleted();
    }

    fn on_deleted(&mut self) {
        let Some(w) = self.write_mut() else {
            return;
        };
        w.deleting = w.deleting.saturating_sub(1);
        self.send_deletes();
    }

    /// Step 8, then garbage collection when log retention is on.
    fn finish_write(&mut self) {
        let Phase::Write(w) = std::mem::replace(&mut self.phase, Phase::Waiting) else {
            return;
        };
        self.coverage.record_compactor(C7);
        if self.config.log_retention.is_none() {
            return self.settle(w.index);
        }
        self.index = Some(w.index);
        self.start_gc();
        self.follow_resident();
        self.release();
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
