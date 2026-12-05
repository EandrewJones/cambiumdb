//! Garbage collection (compaction-retention spec sections 3.1 to 3.3 and 3.6): with
//! `CompactorConfig::log_retention` set, each finished write is followed by a pass that deletes
//! history below a summary-witnessed floor, under a confirmed trim marker. The grant is
//! released when the write finishes; a pass needs no worker.
//!
//! 1. List `sum/`, then `ckpt/`. In that order a listed summary whose checkpoint the later
//!    listing lacks has truly lost it: a summary is put only after its checkpoint was read
//!    back, so the checkpoint existed before the first listing and only a `Delete` removed it.
//! 2. Get the listed summaries this compactor does not hold (small Gets, kept in memory; its
//!    own are kept from when it wrote them). A summary that is missing, does not decode, or
//!    names another checkpoint than its key is simply not held.
//! 3. **Eligibility** (spec section 2.3): a listed checkpoint with a listed summary whose
//!    `checkpoint_sha256` equals the sha of that checkpoint's bytes as this compactor knows
//!    them, from writing and reading it back or from loading it (`Compactor::known_sha`). The
//!    floor is `retention::choose_floor` over `retention::eligible_newest_first` of those.
//!    Fewer eligible than `keep_checkpoints`: nothing to trim (C14). The floor's summary not
//!    held: abort (C14).
//! 4. **The marker** (spec section 3.6.3). `PutIfAbsent` of the history marker
//!    `trim/<F>-<q>` for the floor checkpoint `(F, q)`, with an empty body. `Created` or
//!    `AlreadyExists` confirms it (an equal marker from an earlier attempt, a crashed pass or
//!    a racing compactor with the same floor is as good as ours); `Transient` and `Ambiguous`
//!    re-put it after backoff; `Permanent` closes. Nothing below is sent until it is
//!    confirmed, so every delete of the pass is covered by a marker any later `trim/` List
//!    sees: readers and recovery read a failure below the largest marker as deliberate
//!    (`Trimmed`, a restart), and one at or above it as damage. A crash after the marker
//!    leaves it over-claiming until the next pass carries it out, which is allowed.
//! 5. The first pass with a floor after the compactor starts, and every `gc_sweep_every`-th
//!    one, is a **sweep**: List `log/` and `blob/` by `retention::prefixes_at_or_below` the
//!    floor, and `trim/`, then `retention::plan_sweep` (strays, and markers below the floor),
//!    plus `retention::plan_range`'s checkpoint, summary and marker part. Other passes plan
//!    by number with `retention::plan_range` from the previous floor, including what the
//!    previous floor pinned and this one does not (ruling R34), and issue no List after the
//!    marker.
//! 6. Delete, at most `probe_window` at once: log slots, blobs and checkpoints first, then
//!    the summaries once all of those have landed (so each checkpoint goes before its
//!    summary), then the old markers once the summaries have (spec section 3.6.4): both
//!    markers of every checkpoint the pass deleted (the previous floor's among them, with no
//!    listing), and in a sweep every listed marker below the floor. Nothing at or above this
//!    pass's own marker is deleted, so the largest marker of each kind stays. `Transient` and
//!    `Ambiguous` retry, `Permanent` closes.
//! 7. `Notice::GcPass`, the floor becomes the previous floor, and back to idle (C13).
//!
//! A pass with a lower floor than another compactor's (a lagging one) still puts its own,
//! lower marker first; its deletes are below its own floor, so outside what the higher marker
//! needs, and it deletes only markers below its own.
//!
//! Orphaned summaries (a checkpoint deleted, its summary not, because a compactor stopped
//! between the two deletes) are left to this pass: below the floor `plan_range` deletes every
//! listed summary. With log retention on there is no separate thinning (spec section 3.6.5):
//! this pass deletes the checkpoints below its floor, after its marker.
//!
//! `pinned_bytes` is a lower bound (ruling R33): the sizes of the floor's pinned segments that
//! this compactor saw since it started (notice bytes and its own Gets); a size it never saw
//! counts 0.
use super::state::{Gc, Phase, Purpose};
use super::Compactor;
use crate::coverage::CompactorTransition::*;
use crate::encoding::decode_summary;
use crate::keys;
use crate::owner::{CloseReason, Notice};
use crate::retention::{
    choose_floor, eligible_newest_first, plan_range, plan_sweep, prefixes_at_or_below, GcPlan,
};
use crate::storage::{Key, StorageRequest, StorageResponse};
use crate::types::*;
use bytes::Bytes;
use std::collections::BTreeSet;

impl Compactor {
    /// A write finished with log retention on: start a pass. The caller keeps the index
    /// resident and releases the grant.
    pub(super) fn start_gc(&mut self) {
        self.coverage.record_compactor(C12);
        self.enter(Phase::Gc(Box::default()));
        let prefix = keys::sum_prefix(&self.ns);
        self.send(Purpose::GcListSummaries, StorageRequest::List { prefix });
    }

    fn gc_mut(&mut self) -> Option<&mut Gc> {
        match &mut self.phase {
            Phase::Gc(g) => Some(g),
            _ => None,
        }
    }

    pub(super) fn on_gc_response(
        &mut self,
        purpose: Purpose,
        request: StorageRequest,
        resp: StorageResponse,
    ) {
        match (purpose, resp) {
            (Purpose::GcListSummaries, StorageResponse::List(r)) => {
                if let Some(listed) = self.take_read(purpose, request, r) {
                    if let Some(g) = self.gc_mut() {
                        g.sums = listed;
                    }
                    let prefix = keys::ckpt_prefix(&self.ns);
                    self.send(Purpose::GcListCheckpoints, StorageRequest::List { prefix });
                }
            }
            (Purpose::GcListCheckpoints, StorageResponse::List(r)) => {
                if let Some(listed) = self.take_read(purpose, request, r) {
                    self.on_gc_checkpoints_listed(listed);
                }
            }
            (Purpose::GcGetSummary(s, seq), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_gc_summary(s, seq, got);
                }
            }
            (Purpose::GcPutMarker, StorageResponse::Put(r)) => {
                if self.take_read(purpose, request, r).is_some() {
                    self.after_marker();
                }
            }
            (Purpose::GcSweepList, StorageResponse::List(r)) => {
                let under = |base: Key| {
                    matches!(&request, StorageRequest::List { prefix }
                        if prefix.as_str().starts_with(base.as_str()))
                };
                let (log, trim) = (
                    under(keys::log_prefix(&self.ns)),
                    under(keys::trim_prefix(&self.ns)),
                );
                if let Some(listed) = self.take_read(purpose, request, r) {
                    if let Some(g) = self.gc_mut() {
                        g.listing = g.listing.saturating_sub(1);
                        if log {
                            g.found_log.extend(listed);
                        } else if trim {
                            g.found_trim.extend(listed);
                        } else {
                            g.found_blobs.extend(listed);
                        }
                    }
                    self.send_sweep_lists();
                }
            }
            (Purpose::GcDelete, StorageResponse::Delete(r)) => {
                if self.take_read(purpose, request, r).is_some() {
                    if let Some(g) = self.gc_mut() {
                        g.deleting = g.deleting.saturating_sub(1);
                        g.deleted += 1;
                    }
                    self.send_gc_deletes();
                }
            }
            _ => self.close(CloseReason::StoragePermanent(
                "response kind does not match request".into(),
            )),
        }
    }

    /// Step 1's second listing: forget what is no longer listed, then Get the summaries not
    /// held.
    fn on_gc_checkpoints_listed(&mut self, listed: Vec<Key>) {
        let ckpts: BTreeSet<(SegNo, Seq)> = listed.iter().filter_map(keys::parse_ckpt).collect();
        if let Some((newest, _)) = ckpts.last() {
            self.newest_checkpoint = self.newest_checkpoint.max(newest.0);
        }
        let Some(g) = self.gc_mut() else {
            return;
        };
        g.ckpts = listed;
        let sums: BTreeSet<(SegNo, Seq)> = g.sums.iter().filter_map(keys::parse_sum).collect();
        let to_load: Vec<(SegNo, Seq)> =
            sums.iter().filter(|c| ckpts.contains(c)).copied().collect();
        self.known_sha.retain(|c, _| ckpts.contains(c));
        self.summaries.retain(|c, _| sums.contains(c));
        let missing: Vec<(SegNo, Seq)> = to_load
            .into_iter()
            .filter(|c| !self.summaries.contains_key(c))
            .rev()
            .collect();
        if let Some(g) = self.gc_mut() {
            g.to_load = missing;
        }
        self.load_summaries();
    }

    /// Step 2: Gets the summaries not held, at most `probe_window` at once; plans once all
    /// have answered.
    fn load_summaries(&mut self) {
        let window = self.config.probe_window.max(1);
        loop {
            let Some(g) = self.gc_mut() else {
                return;
            };
            if g.loading >= window {
                return;
            }
            let Some((s, seq)) = g.to_load.pop() else {
                if g.loading == 0 {
                    self.plan_gc();
                }
                return;
            };
            g.loading += 1;
            self.get(Purpose::GcGetSummary(s, seq), keys::sum(&self.ns, s, seq));
        }
    }

    fn on_gc_summary(&mut self, s: SegNo, seq: Seq, got: Option<Bytes>) {
        let summary = got
            .and_then(|b| decode_summary(&b).ok())
            .filter(|d| d.segment == s && d.last_seq == seq);
        if let Some(summary) = summary {
            self.summaries.insert((s, seq), summary);
        }
        if let Some(g) = self.gc_mut() {
            g.loading = g.loading.saturating_sub(1);
        }
        self.load_summaries();
    }

    /// Step 3: the floor; then step 4, its marker.
    fn plan_gc(&mut self) {
        let Some(retention) = self.config.log_retention else {
            return self.end_gc(None);
        };
        let Phase::Gc(g) = &self.phase else {
            return;
        };
        // Eligible: a summary whose sha is that of the checkpoint's bytes as this compactor
        // knows them. `eligible_newest_first` also requires the checkpoint to be listed.
        let verified: Vec<CheckpointSummary> = self
            .summaries
            .iter()
            .filter(|(c, s)| self.known_sha.get(c) == Some(&s.checkpoint_sha256))
            .map(|(_, s)| s.clone())
            .collect();
        let eligible = eligible_newest_first(&g.ckpts, &verified);
        let floor = choose_floor(retention.keep_checkpoints, &eligible)
            .and_then(|c| self.summaries.get(&c).cloned());
        let Some(floor) = floor else {
            return self.end_gc(None);
        };
        self.gc_passes += 1;
        let every = u64::from(self.config.gc_sweep_every.max(1));
        let sweep = self.prev_floor.is_none() || (self.gc_passes - 1).is_multiple_of(every);
        let ns = self.ns.clone();
        let Some(g) = self.gc_mut() else {
            return;
        };
        g.floor = Some(floor.clone());
        g.sweep = sweep;
        if sweep {
            let mut to_list = prefixes_at_or_below(&keys::log_prefix(&ns), floor.segment);
            to_list.extend(prefixes_at_or_below(&keys::blob_prefix(&ns), floor.segment));
            to_list.push(keys::trim_prefix(&ns));
            to_list.reverse();
            g.to_list = to_list;
        }
        self.put_marker(&floor);
    }

    /// Step 4: the floor's history marker, before anything is deleted.
    fn put_marker(&mut self, floor: &CheckpointSummary) {
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::SkipTrimMarker) {
            return self.after_marker();
        }
        let key = keys::trim(&self.ns, floor.segment, floor.last_seq);
        self.send(
            Purpose::GcPutMarker,
            StorageRequest::PutIfAbsent {
                key,
                bytes: Bytes::new(),
            },
        );
        #[cfg(feature = "mutation-testing")]
        if crate::mutation::on(crate::mutation::Mutation::DeleteBeforeMarker) {
            self.after_marker();
        }
    }

    /// The marker is confirmed: a sweep's Lists, or the range plan's deletes. Once per pass.
    fn after_marker(&mut self) {
        let Some(g) = self.gc_mut() else {
            return;
        };
        if std::mem::replace(&mut g.marked, true) {
            return;
        }
        if g.sweep {
            return self.send_sweep_lists();
        }
        let Some(floor) = g.floor.clone() else {
            return;
        };
        let prev = self.prev_floor.clone();
        let Phase::Gc(g) = &self.phase else {
            return;
        };
        // Any summary's `blobs_written` names deletion candidates only: the floor's pins
        // decide, so an unverified one does no harm.
        let written: Vec<CheckpointSummary> = self.summaries.values().cloned().collect();
        let plan = plan_range(
            &self.ns,
            prev.as_ref().map_or(floor.segment, |p| p.segment),
            &floor,
            &written,
            &g.ckpts,
            &g.sums,
            prev.as_ref(),
        );
        self.start_gc_deletes(plan);
    }

    /// A sweep's Lists, at most `probe_window` at once; plans once all have answered.
    fn send_sweep_lists(&mut self) {
        let window = self.config.probe_window.max(1);
        loop {
            let Some(g) = self.gc_mut() else {
                return;
            };
            if g.listing >= window {
                return;
            }
            let Some(prefix) = g.to_list.pop() else {
                if g.listing == 0 {
                    self.plan_after_sweep();
                }
                return;
            };
            g.listing += 1;
            self.send(Purpose::GcSweepList, StorageRequest::List { prefix });
        }
    }

    /// The sweep's plan, plus the range plan's checkpoints, summaries and their markers below
    /// the floor (with the previous floor at the floor, it plans nothing else).
    fn plan_after_sweep(&mut self) {
        let Phase::Gc(g) = &self.phase else {
            return;
        };
        let Some(floor) = g.floor.clone() else {
            return;
        };
        let mut plan = plan_sweep(
            &self.ns,
            &floor,
            &g.found_log,
            &g.found_blobs,
            &g.found_trim,
        );
        let old = plan_range(
            &self.ns,
            floor.segment,
            &floor,
            &[],
            &g.ckpts,
            &g.sums,
            None,
        );
        plan.delete.extend(old.delete);
        self.start_gc_deletes(plan);
    }

    /// Step 6: summaries after the rest, markers last. A sweep and its range part may both
    /// name a marker; it is deleted once.
    fn start_gc_deletes(&mut self, plan: GcPlan) {
        let sum_prefix = keys::sum_prefix(&self.ns);
        let trim_prefix = keys::trim_prefix(&self.ns);
        let Some(g) = self.gc_mut() else {
            return;
        };
        let mut rest = Vec::new();
        let mut sums = Vec::new();
        let mut markers = BTreeSet::new();
        for k in plan.delete {
            if k.as_str().starts_with(sum_prefix.as_str()) {
                sums.push(k);
            } else if k.as_str().starts_with(trim_prefix.as_str()) {
                markers.insert(k);
            } else {
                rest.push(k);
            }
        }
        rest.reverse();
        sums.reverse();
        g.to_delete = rest;
        g.then_delete = sums;
        g.last_delete = markers.into_iter().rev().collect();
        self.send_gc_deletes();
    }

    /// Sends deletes while fewer than `probe_window` are outstanding; each later stage (the
    /// summaries, then the markers) only once everything before it has landed; the pass ends
    /// when none is left.
    fn send_gc_deletes(&mut self) {
        let window = self.config.probe_window.max(1);
        loop {
            let Some(g) = self.gc_mut() else {
                return;
            };
            if g.deleting >= window {
                return;
            }
            if let Some(key) = g.to_delete.pop() {
                g.deleting += 1;
                self.send(Purpose::GcDelete, StorageRequest::Delete { key });
                continue;
            }
            if g.deleting > 0 {
                return;
            }
            if !g.then_delete.is_empty() {
                g.to_delete = std::mem::take(&mut g.then_delete);
            } else if !g.last_delete.is_empty() {
                g.to_delete = std::mem::take(&mut g.last_delete);
            } else {
                return self.finish_gc();
            }
        }
    }

    /// Step 7.
    fn finish_gc(&mut self) {
        let Phase::Gc(g) = &self.phase else {
            return;
        };
        let Some(floor) = g.floor.clone() else {
            return;
        };
        let deleted = g.deleted;
        let pinned_bytes = floor
            .pinned_segments
            .iter()
            .filter_map(|s| self.seg_sizes.get(s))
            .sum();
        let live_bytes = self.index.as_ref().map_or(0, |i| i.live_bytes());
        self.outbox
            .push_back(super::CompactorOutput::Notice(Notice::GcPass {
                floor: floor.segment,
                deleted,
                pinned_segments: floor.pinned_segments.len() as u64,
                pinned_bytes,
                live_bytes,
            }));
        // Sizes below the floor matter only while pinned. (A pass that finds no floor prunes
        // too, in `end_gc`.)
        self.seg_sizes
            .retain(|s, _| *s >= floor.segment || floor.pinned_segments.contains(s));
        self.prev_floor = Some(floor.clone());
        self.end_gc(Some(floor));
    }

    /// Back to idle: C13 after a pass carried out (`floor`), C14 otherwise. Unlike `enter`,
    /// this keeps the resident index's outstanding Gets.
    fn end_gc(&mut self, floor: Option<CheckpointSummary>) {
        self.coverage
            .record_compactor(if floor.is_some() { C13 } else { C14 });
        if floor.is_none() {
            // No floor yet (or the pass aborted): keep sizes only above the newest checkpoint
            // known, and those the previous floor pinned, so the map stays bounded while
            // fewer than `keep_checkpoints` are eligible. `pinned_bytes` is a lower bound
            // anyway: a floor that later pins a slot whose size was dropped counts it 0.
            let newest = SegNo(self.newest_checkpoint);
            let prev = self.prev_floor.as_ref();
            self.seg_sizes
                .retain(|s, _| *s > newest || prev.is_some_and(|p| p.pinned_segments.contains(s)));
        }
        self.pending.retain(|_, (p, _)| !p.is_gc());
        self.timers.retain(|t| !t.purpose.is_gc());
        self.backoff.reset();
        self.phase = Phase::Idle;
        self.restart_poll_timer();
        self.follow_resident();
    }

    /// Notes a slot's size, for `pinned_bytes`; only with log retention on (the map is
    /// pruned by each pass).
    pub(super) fn note_size(&mut self, slot: u64, len: u64) {
        if self.config.log_retention.is_some() {
            self.seg_sizes.insert(SegNo(slot), len);
        }
    }
}
