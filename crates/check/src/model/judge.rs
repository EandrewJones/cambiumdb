//! The trim model's judges (spec sections 3.6.1, 3.6.7 and 3.6.10): `Needed(G)`, whether a
//! delete is covered, the `Read` action and its classification, and what a restart notice or
//! a close proves. Moved out of `model.rs` unchanged (ruling R79); the model calls them from
//! `next_state` and `absorb_outputs`.
use super::{is_log, namespace, State};
use crate::memo;
use cambiumdb_core::coverage::Transition;
use cambiumdb_core::encoding::decode_checkpoint;
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice};
use cambiumdb_core::reader::{ReadFailure, Reader, ReaderStep, StateReader};
use cambiumdb_core::storage::Key;
use cambiumdb_core::types::{Entry, Path, SegNo, Seq};
use std::collections::{BTreeMap, BTreeSet};

impl State {
    /// The stored keys of `Needed(G)` for history marker `g` (spec section 3.6.1): log slots at
    /// or above `F_g`, the floor's pinned segments and epoch starts below it, the floor
    /// checkpoint and its summary, the newest checkpoint, the marker, and every `epoch/`
    /// object (the model has no blobs). `None` if the floor
    /// checkpoint is not stored, so its pins are unknown.
    pub(crate) fn needed(&self, g: (SegNo, Seq)) -> Option<BTreeSet<Key>> {
        let ns = namespace();
        let floor_key = keys::ckpt(&ns, g.0, g.1);
        let floor = memo::checkpoint_facts(self.storage.get(&floor_key)?)?.summary_value;
        let mut needed: BTreeSet<Key> = floor
            .pinned_segments
            .iter()
            .chain(&floor.epoch_starts)
            .map(|&s| keys::log(&ns, s))
            .chain(
                self.list(&keys::log_prefix(&ns))
                    .into_iter()
                    .filter(|k| keys::parse_number(k).is_some_and(|n| n >= g.0 .0)),
            )
            .chain(self.list(&keys::ckpt_prefix(&ns)).pop())
            .chain(self.list(&keys::epoch_prefix(&ns)))
            .collect();
        needed.extend([
            floor_key,
            keys::sum(&ns, g.0, g.1),
            keys::trim(&ns, g.0, g.1),
        ]);
        needed.retain(|k| self.storage.contains_key(k));
        Some(needed)
    }

    /// Records whether a delete of `key`, about to run, is covered by the largest stored
    /// history marker and outside its `Needed(G)`. The largest marker's floor checkpoint is
    /// never deleted, so a `Needed(G)` that cannot be computed (that checkpoint gone) is a
    /// violation too.
    pub(super) fn judge_delete(&mut self, key: &Key) {
        let ok = self.history_marker().is_some_and(|g| {
            covered_by(key, g) && self.needed(g).is_some_and(|n| !n.contains(key))
        });
        self.violations.uncovered_delete |= !ok;
    }

    /// The seqs a `Read` is offered at, with history marker `g`: the newest segment boundary
    /// below `q_g` (above 0), if any, `q_g` itself (the floor checkpoint's, a boundary), and the
    /// last committed seq. Segment boundaries only, so [`State::entries_at`] knows the state
    /// there.
    pub(super) fn read_seqs(&self, g: (SegNo, Seq)) -> Vec<Seq> {
        let ends: Vec<Seq> = self
            .history_log()
            .into_iter()
            .map_while(memo::segment)
            .map(|seg| seg.header.last_seq)
            .collect();
        let below = ends.iter().copied().filter(|&q| q.0 > 0 && q < g.1).max();
        let mut seqs: Vec<Seq> = below
            .into_iter()
            .chain([g.1])
            .chain(ends.last().copied())
            .collect();
        seqs.sort_unstable();
        seqs.dedup();
        seqs
    }

    /// The entries of the committed state at `seq`, replayed from history up to the first
    /// segment ending at `seq`; `None` if no segment ends there.
    fn entries_at(&self, seq: Seq) -> Option<BTreeMap<Path, Entry>> {
        let ns = namespace();
        let n = (1..)
            .map_while(|n| {
                let seg = memo::segment(self.first_landed(&keys::log(&ns, SegNo(n)))?)?;
                Some((n, seg.header.last_seq))
            })
            .find(|&(_, last)| last >= seq)
            .filter(|&(_, last)| last == seq)?
            .0;
        let bytes = self.checkpoint_at(n)?;
        Some(decode_checkpoint(&bytes).ok()?.entries)
    }

    /// Core's `state_at(seq)`, driven to completion against the store as it is now.
    fn state_at(&self, seq: Seq) -> Result<Index, ReadFailure> {
        let mut reader = StateReader::new(&namespace(), seq, seq);
        loop {
            match reader.poll() {
                ReaderStep::Request(request) => reader.answer(self.peek(&request)),
                ReaderStep::Done(out) => return out,
            }
        }
    }

    /// A `Read` at `seq` (spec section 3.6.10): with G the largest stored history marker, at or
    /// above `q_g` the read is the history's state or, after a damage, `Corrupt`; below it,
    /// the history's state or `Trimmed { oldest: q_g }`. No `Busy`: the read is atomic, so
    /// its listings never change under it.
    pub(super) fn judge_read(&mut self, seq: Seq) {
        let Some(g) = self.history_marker() else {
            return;
        };
        let damaged = self.damaged.is_some();
        let got = self.state_at(seq);
        let exact = match &got {
            Ok(index) => {
                index.last_seq() == seq
                    && Some(index.to_checkpoint(&namespace()).entries) == self.entries_at(seq)
            }
            Err(ReadFailure::Trimmed { oldest }) => seq < g.1 && *oldest == g.1,
            Err(ReadFailure::Corrupt(_)) => damaged && seq >= g.1,
            Err(_) => false,
        };
        self.violations.inexact_read |= !exact;
        self.violations.corrupt_without_damage |=
            !damaged && matches!(got, Err(ReadFailure::Corrupt(_)));
        self.reached.read_trimmed |= matches!(got, Err(ReadFailure::Trimmed { .. }));
    }

    /// A restart's evidence (spec section 3.6.7): its marker is stored as the owner emits the
    /// notice (the `trim/` List it read was answered in this very step) and lies above its
    /// suspect slot.
    pub(super) fn judge_notice(&mut self, notice: &Notice) {
        let (cause, suspect, marker, restarted) = match notice {
            Notice::RecoveryRestarted {
                cause,
                suspect,
                marker,
            } => (cause, suspect, marker, true),
            Notice::RestartCapReached {
                cause,
                suspect,
                marker,
            } => (cause, suspect, marker, false),
            _ => return,
        };
        let stored = self
            .storage
            .contains_key(&keys::trim(&namespace(), marker.0, marker.1));
        self.violations.unproven_restart |= !(stored && *suspect < marker.0);
        if restarted && self.log_retention.is_some() {
            self.reached.fence_witness |= *cause == Transition::T27;
            self.reached.break_witness |= *cause == Transition::T28;
        }
    }

    /// `Corrupt` only after a damage, never `HistoryTrimmed` after one, and never
    /// `InvalidConfig`.
    pub(super) fn judge_close(&mut self, reason: &CloseReason) {
        let damaged = self.damaged.is_some();
        match reason {
            CloseReason::Corrupt(_) if !damaged => self.violations.corrupt_without_damage = true,
            CloseReason::Corrupt(_) => self.reached.damage_corrupt |= self.log_retention.is_some(),
            CloseReason::HistoryTrimmed => self.violations.trimmed_after_damage |= damaged,
            CloseReason::InvalidConfig(_) => self.violations.invalid_config = true,
            CloseReason::Fenced | CloseReason::StoragePermanent(_) => {}
        }
    }
}

/// Marker `g = (F, q)` covers `key` (spec section 3.6.1): log slots below `F`, blobs at slots up
/// to `F`, and checkpoints, summaries and markers below `(F, q)`.
fn covered_by(key: &Key, g: (SegNo, Seq)) -> bool {
    if is_log(key) {
        return keys::parse_number(key).is_some_and(|n| n < g.0 .0);
    }
    if let Some((s, _)) = keys::parse_blob(key) {
        return s <= g.0;
    }
    keys::parse_ckpt(key)
        .or_else(|| keys::parse_sum(key))
        .or_else(|| keys::parse_trim(key))
        .is_some_and(|c| c < g)
}
