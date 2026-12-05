//! Invariants 16 and 17 (compaction-retention spec section 3.6.10): trim markers make every
//! delete deliberate and every classification exact. Both read landing times from the
//! storage model's history, never a marker a compactor or reader reports.
//!
//! - **16 (deletes are covered).** Every delete that may have landed started after a marker
//!   covering its key had landed: a history marker for a compactor with log retention (GC), a
//!   checkpoint marker for one without (thinning). And no delete removed an object stored then
//!   in `Needed(G)` for the largest history marker `G` landed when it started, except the
//!   floor checkpoint and its summary, which thinning may delete under a landed checkpoint
//!   marker above them (audit row 8).
//! - **17 (exact classification).**
//!   - No reader reads `Corrupt` outside the damage phase (owners: invariant 2).
//!   - A reader's `Ok` equals the model: a state at its seq, a value as its entry says.
//!   - `Trimmed` only when the seq is below the largest history marker landed when its
//!     `trim/` List was answered, or when, by the store, that marker's floor checkpoint was
//!     gone when its last `ckpt/` List was answered and the seq is below the largest
//!     checkpoint marker landed by then (clause 2). `Busy` is allowed outside the damage
//!     phase (the compactors are stopped there, so nothing can change under a read).
//!   - Every recovery restart, and the evidence of every `HistoryTrimmed` close, is proven: the
//!     notice's history marker had landed when the notice was emitted (its `trim/` List was
//!     answered then) and lies above the suspect slot.
//!   - The damage phase: every probe that fails at a seq at or above the boundary (`q_g`, or
//!     `q_k` when the floor checkpoint was thinned under a checkpoint marker, ruling R61) reads
//!     `Corrupt`; the final owner never closes `HistoryTrimmed` (invariant 2 allows it
//!     `Corrupt`, 5 checks the state it serves).
use super::{fail, InvariantViolation, Model, RunContext};
use crate::scheduler::{Actor, Damage, ReadRecord, ReadValue, ReadWhat};
use crate::storage_model::StorageModel;
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::encoding::{decode_summary, segment_hash};
use cambiumdb_core::keys::{self, MarkerKind};
use cambiumdb_core::owner::Notice;
use cambiumdb_core::reader::ReadFailure;
use cambiumdb_core::retention::Markers;
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{CheckpointSummary, Instant, Location, Namespace, SegNo, Seq};
use std::collections::BTreeSet;

/// The largest marker of each kind that had landed at or before `t` (`None`: ever).
pub fn markers_landed(storage: &StorageModel, t: Option<Instant>) -> Markers {
    let mut out = Markers::default();
    for (key, times) in storage.landed_at() {
        let Some((s, q, kind)) = keys::parse_trim(key) else {
            continue;
        };
        if t.is_some_and(|t| times.first().is_none_or(|first| *first > t)) {
            continue;
        }
        let slot = match kind {
            MarkerKind::History => &mut out.history,
            MarkerKind::Checkpoint => &mut out.checkpoint,
        };
        *slot = (*slot).max(Some((s, q)));
    }
    out
}

/// `Needed(G)` (spec section 3.6.1) at one time: what a read at a seq `>= q_g`, or a recovery
/// from a checkpoint at or above `F_g`, can need. Without a history marker the floor is 0:
/// every log slot and blob.
pub struct Needed {
    g: Option<(SegNo, Seq)>,
    k: Option<(SegNo, Seq)>,
    floor: Option<CheckpointSummary>,
    newest: Option<(SegNo, Seq)>,
}

impl Needed {
    /// `Needed(G)` for the largest markers landed at or before `t`, the floor summary as it
    /// first landed, and the newest checkpoint landed by then.
    pub fn at(storage: &StorageModel, ns: &Namespace, t: Instant) -> Needed {
        let m = markers_landed(storage, Some(t));
        let floor = m.history.and_then(|(s, q)| {
            storage
                .history()
                .get(&keys::sum(ns, s, q))
                .and_then(|v| v.first())
                .and_then(|b| decode_summary(b).ok())
        });
        let newest = storage
            .landed_at()
            .iter()
            .filter(|(_, times)| times.first().is_some_and(|f| *f <= t))
            .filter_map(|(k, _)| keys::parse_ckpt(k))
            .max();
        Needed {
            g: m.history,
            k: m.checkpoint,
            floor,
            newest,
        }
    }

    fn f_g(&self) -> u64 {
        self.g.map_or(0, |(s, _)| s.0)
    }

    /// Whether `key` is in `Needed(G)`.
    pub fn contains(&self, ns: &Namespace, key: &Key) -> bool {
        let k = key.as_str();
        if k.starts_with(keys::epoch_prefix(ns).as_str()) {
            return true;
        }
        if k.starts_with(keys::log_prefix(ns).as_str()) {
            let Some(s) = keys::parse_number(key) else {
                return true;
            };
            return s >= self.f_g()
                || self.floor.as_ref().is_some_and(|f| {
                    f.pinned_segments.contains(&SegNo(s)) || f.epoch_starts.contains(&SegNo(s))
                });
        }
        if let Some((s, hash)) = keys::parse_blob(key) {
            return s.0 > self.f_g()
                || self
                    .floor
                    .as_ref()
                    .is_some_and(|f| f.pinned_blobs.contains(&(s, hash)));
        }
        if let Some(id) = keys::parse_ckpt(key) {
            return Some(id) == self.g || Some(id) == self.newest;
        }
        if let Some(id) = keys::parse_sum(key) {
            return Some(id) == self.g;
        }
        if let Some((s, q, kind)) = keys::parse_trim(key) {
            // K counts only above G: a checkpoint marker below the largest history marker is
            // covered by it, so GC deletes it with its checkpoint (spec section 3.6.4), and
            // clause 2 cannot use it (it needs a seq at or above q_g and below q_k).
            return match kind {
                MarkerKind::History => Some((s, q)) == self.g,
                MarkerKind::Checkpoint => Some((s, q)) == self.k && self.k > self.g,
            };
        }
        false
    }

    /// The floor checkpoint, or its summary, which thinning may delete under a checkpoint
    /// marker above it (audit row 8).
    fn thinnable_floor(&self, key: &Key) -> bool {
        let id = keys::parse_ckpt(key).or_else(|| keys::parse_sum(key));
        id.is_some() && id == self.g && self.k > self.g
    }
}

/// Whether marker `(F, q)` of `kind` covers `key` (spec section 3.6.1, "Coverage").
fn covers(marker: (SegNo, Seq), kind: MarkerKind, ns: &Namespace, key: &Key) -> bool {
    if let Some(id) = keys::parse_ckpt(key).or_else(|| keys::parse_sum(key)) {
        return id < marker;
    }
    if let Some((s, q, k)) = keys::parse_trim(key) {
        return (s, q) < marker && (kind == MarkerKind::History || k == MarkerKind::Checkpoint);
    }
    if kind == MarkerKind::Checkpoint {
        return false;
    }
    if key.as_str().starts_with(keys::log_prefix(ns).as_str()) {
        return keys::parse_number(key).is_some_and(|s| s < marker.0 .0);
    }
    keys::parse_blob(key).is_some_and(|(s, _)| s <= marker.0)
}

/// 16; see the module doc.
pub(super) fn check_deletes_covered(
    storage: &StorageModel,
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    let ns = ctx.ns;
    // Every marker that ever landed, with its first landing.
    let landed: Vec<((SegNo, Seq), MarkerKind, Instant)> = storage
        .landed_at()
        .iter()
        .filter_map(|(k, times)| {
            let (s, q, kind) = keys::parse_trim(k)?;
            Some(((s, q), kind, *times.first()?))
        })
        .collect();
    for (e, actor) in trace.iter().zip(ctx.trace_actors) {
        let key = match (&e.req, &e.resp) {
            (
                StorageRequest::Delete { key },
                StorageResponse::Delete(Ok(()) | Err(StorageError::Ambiguous)),
            ) => key,
            _ => continue,
        };
        let c = match actor {
            Actor::Compactor(c) => *c,
            other => return fail(16, format!("{other:?} deleted {}", key.as_str())),
        };
        let kind = if ctx.compactor_keep.get(c).copied().unwrap_or(0) > 0 {
            MarkerKind::History
        } else {
            MarkerKind::Checkpoint
        };
        let covered = landed
            .iter()
            .any(|(m, k, at)| *k == kind && *at <= e.start && covers(*m, kind, ns, key));
        if !covered {
            return fail(
                16,
                format!(
                    "compactor slot {c} deleted {} at {}us with no {kind:?} marker covering \
                     it landed",
                    key.as_str(),
                    e.start.0
                ),
            );
        }
        if !storage.stored_at(key, e.start) {
            continue;
        }
        let needed = Needed::at(storage, ns, e.start);
        if needed.contains(ns, key)
            && !(kind == MarkerKind::Checkpoint && needed.thinnable_floor(key))
        {
            return fail(
                16,
                format!(
                    "compactor slot {c} deleted {} at {}us, which Needed(G) holds for the \
                     largest history marker {:?} landed then",
                    key.as_str(),
                    e.start.0,
                    needed.g
                ),
            );
        }
    }
    Ok(())
}

/// The seq below which a failed read may read `Trimmed` at `t` by the store: `q_g` of the
/// largest history marker landed by `t`, or `q_k` of the largest checkpoint marker when the
/// floor checkpoint was gone at `ckpt_t` (clause 2, ruling R61).
fn trimmed_below(storage: &StorageModel, ns: &Namespace, t: Instant, ckpt_t: Instant) -> Seq {
    let m = markers_landed(storage, Some(t));
    let Some((f_g, q_g)) = m.history else {
        return Seq(0);
    };
    match m.checkpoint {
        Some((_, q_k)) if q_k > q_g && !storage.stored_at(&keys::ckpt(ns, f_g, q_g), ckpt_t) => q_k,
        _ => q_g,
    }
}

/// The damage phase's boundary at `t` for the store as it stands: reads at or above it that
/// fail must read `Corrupt`.
pub fn damage_boundary(storage: &StorageModel, ns: &Namespace, t: Instant) -> Seq {
    trimmed_below(storage, ns, t, t)
}

/// The objects the damage phase may damage at `t`: those stored in `Needed(G)` with a body,
/// each with whether it may be removed (checkpoints, summaries and blobs; a removed log slot
/// looks like the log's end, spec section 3.6.10's residual risks).
pub fn damage_candidates(storage: &StorageModel, ns: &Namespace, t: Instant) -> Vec<(Key, bool)> {
    let needed = Needed::at(storage, ns, t);
    storage
        .objects()
        .iter()
        .filter(|(k, b)| !b.is_empty() && needed.contains(ns, k))
        .map(|(k, _)| {
            let removable = keys::parse_ckpt(k).is_some()
                || keys::parse_sum(k).is_some()
                || keys::parse_blob(k).is_some();
            (k.clone(), removable)
        })
        .collect()
}

/// 17's restart half: every `RecoveryRestarted` and `RestartCapReached` notice names a history
/// marker that had landed when it was emitted and lies above its suspect; and the damage
/// phase's final owner never reaches the cap.
pub(super) fn check_restarts_proven(
    storage: &StorageModel,
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    for ((slot, n), emitted) in ctx.notices.iter().zip(ctx.notice_times) {
        let (suspect, marker, capped) = match n {
            Notice::RecoveryRestarted {
                suspect, marker, ..
            } => (suspect, marker, false),
            Notice::RestartCapReached {
                suspect, marker, ..
            } => (suspect, marker, true),
            _ => continue,
        };
        // The restart is decided on the answer to the owner's last `trim/` List: its end. A
        // paused owner may emit the notice later; the List's answer is the time that counts.
        let trim = keys::trim_prefix(ctx.ns);
        let at = storage
            .trace()
            .iter()
            .zip(ctx.trace_actors)
            .filter(|(e, a)| {
                **a == Actor::Owner(*slot)
                    && e.end <= *emitted
                    && matches!(&e.req, StorageRequest::List { prefix } if *prefix == trim)
            })
            .map(|(e, _)| e.end)
            .max()
            .unwrap_or(*emitted);
        let at = &at;
        let key = keys::trim(ctx.ns, marker.0, marker.1);
        let landed = storage
            .landed_at()
            .get(&key)
            .and_then(|v| v.first())
            .is_some_and(|t| t <= at);
        if !landed || marker.0 <= *suspect {
            return fail(
                17,
                format!(
                    "owner slot {slot}'s restart at {}us names marker {:?} (landed by then: \
                     {landed}) for suspect slot {}",
                    at.0, marker, suspect.0
                ),
            );
        }
        if capped && ctx.damage.is_some() && *slot == ctx.final_slot {
            return fail(
                17,
                format!("the final owner reached the restart cap after the damage: {n:?}"),
            );
        }
    }
    Ok(())
}

/// 17's reader half; see the module doc. `model` is the checker's model after the whole log.
pub(super) fn check_reads(
    storage: &StorageModel,
    ctx: &RunContext,
    model: &Model,
) -> Result<(), InvariantViolation> {
    let ns = ctx.ns;
    for r in ctx.reads {
        let who = format!(
            "reader {} {:?} at seq {} ({}us)",
            r.reader, r.what, r.seq.0, r.started.0
        );
        match &r.result {
            Ok(v) => check_read_ok(ns, model, r, v).map_err(|d| fail_17(&who, d))?,
            // Only a probe at or above the boundary, after an object was actually damaged:
            // below it a failed read must be `Trimmed`.
            Err(ReadFailure::Corrupt(_))
                if r.probe
                    && ctx
                        .damage
                        .is_some_and(|d| d.target.is_some() && r.seq >= d.boundary) => {}
            Err(ReadFailure::Corrupt(why)) => {
                return Err(fail_17(&who, format!("Corrupt without damage: {why}")));
            }
            Err(ReadFailure::Trimmed { oldest }) => {
                let (Some(t), Some(c)) = (r.trim_listed, r.ckpt_listed.or(r.trim_listed)) else {
                    return Err(fail_17(&who, "Trimmed without a trim/ List".into()));
                };
                let below = trimmed_below(storage, ns, t, c.max(t));
                let bound = match ctx.damage {
                    Some(d) if r.probe => d.boundary.min(below),
                    _ => below,
                };
                if r.seq >= bound || *oldest > below {
                    return Err(fail_17(
                        &who,
                        format!(
                            "Trimmed {{ oldest: {} }}, but the store's markers trim only below \
                             seq {}",
                            oldest.0, bound.0
                        ),
                    ));
                }
            }
            Err(ReadFailure::Busy { .. }) if !r.probe => {}
            Err(other) => return Err(fail_17(&who, format!("{other:?}"))),
        }
    }
    Ok(())
}

fn fail_17(who: &str, detail: String) -> InvariantViolation {
    InvariantViolation {
        id: 17,
        detail: format!("{who}: {detail}"),
    }
}

/// A read's `Ok` against the model: a state equals the model's entries at its seq; a value
/// matches its entry, which equals the model's entry for its path at its seq.
fn check_read_ok(
    ns: &Namespace,
    model: &Model,
    r: &ReadRecord,
    v: &ReadValue,
) -> Result<(), String> {
    let at = model.entries_at(r.seq);
    match (v, &r.what) {
        (ReadValue::State(index), _) => {
            if index.last_seq() != r.seq {
                return Err(format!("state at last_seq {}", index.last_seq().0));
            }
            let got = index.to_checkpoint(ns).entries;
            let paths: BTreeSet<_> = got.keys().chain(at.keys()).collect();
            for p in paths {
                if got.get(p) != at.get(p) {
                    return Err(format!(
                        "entry {}: {:?} vs modelled {:?}",
                        p.as_str(),
                        got.get(p),
                        at.get(p)
                    ));
                }
            }
            Ok(())
        }
        (ReadValue::Value(bytes), ReadWhat::Value { path, entry }) => {
            if at.get(path) != Some(entry) {
                return Err(format!("entry {:?} vs modelled {:?}", entry, at.get(path)));
            }
            let Some(b) = bytes else {
                return Err("a live entry read as nothing".into());
            };
            let ok = b.len() as u64 == entry.size
                && match &entry.location {
                    Location::Inline { crc32c, .. } => crc32c::crc32c(b) == *crc32c,
                    Location::Blob { hash, .. } => segment_hash(b) == *hash,
                    Location::Tombstone => false,
                };
            if ok {
                Ok(())
            } else {
                Err("bytes do not match the entry".into())
            }
        }
        (ReadValue::Value(_), ReadWhat::StateAt) => Err("a state read returned a value".into()),
    }
}

/// The damage phase's own claim, judged on the record it left: what it damaged was in
/// `Needed(G)` when it ran.
pub(super) fn check_damage_target(
    storage: &StorageModel,
    ns: &Namespace,
    damage: &Damage,
) -> Result<(), InvariantViolation> {
    if let Some((key, _)) = &damage.target {
        if !Needed::at(storage, ns, damage.at).contains(ns, key) {
            return fail(
                17,
                format!(
                    "the damage phase damaged {}, outside Needed(G)",
                    key.as_str()
                ),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::faults::{Fault, FaultRates};
    use crate::real::namespace;
    use crate::storage_model::LatencyProfile;
    use bytes::Bytes;
    use cambiumdb_core::coverage::{Coverage, Transition};
    use cambiumdb_core::types::{OpId, Outcome};
    use std::collections::BTreeMap;

    const C: Actor = Actor::Compactor(0);

    fn put(key: Key) -> StorageRequest {
        StorageRequest::PutIfAbsent {
            key,
            bytes: Bytes::from_static(b"x"),
        }
    }

    fn del(key: Key) -> StorageRequest {
        StorageRequest::Delete { key }
    }

    fn log(n: u64) -> Key {
        keys::log(&namespace(), SegNo(n))
    }

    fn marker(n: u64) -> Key {
        keys::trim(&namespace(), SegNo(n), Seq(n))
    }

    /// A model that has run `calls` in order, ten ticks apart (start `10i`, end `10i + 1`).
    fn run(calls: Vec<StorageRequest>) -> StorageModel {
        let mut storage = StorageModel::new(LatencyProfile::s3_standard(), FaultRates::none());
        for (i, req) in calls.into_iter().enumerate() {
            let t = 10 * i as u64;
            storage.complete(req, Fault::None, Instant(t), Instant(t + 1));
        }
        storage
    }

    /// Runs `f` with a context in which every trace event is compactor slot 0's, keeping
    /// `keep`, with `notices` (emitted at `times`) and `reads`.
    fn with_ctx<T>(
        n: usize,
        keep: u32,
        notices: &[(usize, Notice)],
        times: &[Instant],
        reads: &[ReadRecord],
        f: impl FnOnce(&RunContext) -> T,
    ) -> T {
        with_damage_ctx(n, keep, notices, times, reads, None, &[], f)
    }

    /// [`with_ctx`] with the damage phase's record and each owner close's slot; the final
    /// owner is slot 9.
    #[allow(clippy::too_many_arguments)]
    fn with_damage_ctx<T>(
        n: usize,
        keep: u32,
        notices: &[(usize, Notice)],
        times: &[Instant],
        reads: &[ReadRecord],
        damage: Option<&Damage>,
        close_slots: &[usize],
        f: impl FnOnce(&RunContext) -> T,
    ) -> T {
        let ns = namespace();
        let actors = vec![C; n];
        let slot_outcome = |_: usize, _: &OpId| None::<Option<Outcome>>;
        let ctx = RunContext {
            ns: &ns,
            submissions: &BTreeMap::new(),
            ack_owners: &[],
            instances: &[],
            lost: &[],
            owner_indexes: Vec::new(),
            compactor_indexes: Vec::new(),
            compactor_notices: &[],
            compactor_closed: &[],
            trace_actors: &actors,
            gc_floors_cut_short: Vec::new(),
            compactor_keep: vec![keep],
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices,
            notice_times: times,
            close_slots,
            reads,
            damage,
            final_slot: 9,
            final_start: Instant(0),
        };
        f(&ctx)
    }

    fn check16(calls: Vec<StorageRequest>, keep: u32) -> Result<(), InvariantViolation> {
        let n = calls.len();
        let storage = run(calls);
        with_ctx(n, keep, &[], &[], &[], |ctx| {
            check_deletes_covered(&storage, storage.trace(), ctx)
        })
    }

    #[test]
    fn a_delete_before_its_marker_is_16() {
        let logs = || (1..=6).map(|n| put(log(n))).collect::<Vec<_>>();
        let mut ok = logs();
        ok.extend([put(marker(5)), del(log(2))]);
        check16(ok, 1).expect("covered by a landed marker");
        for tail in [
            // The delete first, then its marker.
            vec![del(log(2)), put(marker(5))],
            // A marker that does not cover the slot.
            vec![put(marker(2)), del(log(3))],
            // The marker's own floor slot is in Needed(G).
            vec![put(marker(5)), del(log(5))],
        ] {
            let mut calls = logs();
            calls.extend(tail);
            let v = check16(calls, 1).expect_err("not covered");
            assert_eq!(v.id, 16, "{}", v.detail);
        }
        // Thinning (retention off) needs a checkpoint marker, not a history one.
        let ckpt = |n| keys::ckpt(&namespace(), SegNo(n), Seq(n));
        let v = check16(
            vec![put(ckpt(1)), put(ckpt(2)), put(marker(2)), del(ckpt(1))],
            0,
        )
        .expect_err("a history marker does not cover thinning");
        assert_eq!(v.id, 16, "{}", v.detail);
        let thin = keys::trim_ckpt(&namespace(), SegNo(2), Seq(2));
        check16(vec![put(ckpt(1)), put(ckpt(2)), put(thin), del(ckpt(1))], 0)
            .expect("under a checkpoint marker");
    }

    fn trimmed_read(seq: u64, listed: u64) -> ReadRecord {
        ReadRecord {
            reader: 0,
            probe: false,
            seq: Seq(seq),
            what: ReadWhat::StateAt,
            started: Instant(0),
            finished: Instant(listed),
            result: Err(ReadFailure::Trimmed { oldest: Seq(5) }),
            trim_listed: Some(Instant(listed)),
            ckpt_listed: Some(Instant(listed)),
            coverage: Coverage::default(),
        }
    }

    fn check_read(r: ReadRecord) -> Result<(), InvariantViolation> {
        // trim/5-5 lands at 1 tick.
        let storage = run(vec![put(marker(5))]);
        with_ctx(1, 1, &[], &[], &[r], |ctx| {
            check_reads(&storage, ctx, &Model::empty())
        })
    }

    #[test]
    fn a_trimmed_read_above_the_floor_is_17() {
        check_read(trimmed_read(4, 5)).expect("below q_g, marker landed");
        for r in [trimmed_read(5, 5), trimmed_read(9, 5), trimmed_read(4, 0)] {
            let v = check_read(r).expect_err("not trimmed by the store");
            assert_eq!(v.id, 17, "{}", v.detail);
        }
        let mut corrupt = trimmed_read(9, 5);
        corrupt.result = Err(ReadFailure::Corrupt("damage".into()));
        let v = check_read(corrupt).expect_err("no damage phase");
        assert_eq!(v.id, 17, "{}", v.detail);
    }

    #[test]
    fn a_restart_without_a_landed_marker_above_its_suspect_is_17() {
        let storage = run(vec![put(marker(5))]);
        let restart = |suspect: u64| {
            vec![(
                0,
                Notice::RecoveryRestarted {
                    cause: Transition::T27,
                    suspect: SegNo(suspect),
                    marker: (SegNo(5), Seq(5)),
                },
            )]
        };
        let check = |notices: &[(usize, Notice)], at: u64| {
            with_ctx(1, 1, notices, &[Instant(at)], &[], |ctx| {
                check_restarts_proven(&storage, ctx)
            })
        };
        check(&restart(3), 5).expect("proven");
        for (notices, at) in [(restart(3), 0), (restart(5), 5)] {
            let v = check(&notices, at).expect_err("unproven");
            assert_eq!(v.id, 17, "{}", v.detail);
        }
    }

    /// A damage phase at 100 ticks that flipped `log/7`, with its boundary at seq 5.
    fn damage(target: bool) -> Damage {
        Damage {
            at: Instant(100),
            target: target.then(|| (log(7), crate::storage_model::DamageKind::Flip(0))),
            boundary: Seq(5),
        }
    }

    fn probe(seq: u64, result: Result<ReadValue, ReadFailure>) -> ReadRecord {
        ReadRecord {
            probe: true,
            result,
            ..trimmed_read(seq, 5)
        }
    }

    fn check_probe(r: ReadRecord, d: &Damage) -> Result<(), InvariantViolation> {
        let storage = run(vec![put(marker(5))]);
        with_damage_ctx(1, 1, &[], &[], &[r], Some(d), &[], |ctx| {
            check_reads(&storage, ctx, &Model::empty())
        })
    }

    #[test]
    fn a_damage_probe_is_corrupt_only_at_or_above_the_boundary_after_real_damage() {
        let corrupt = || Err(ReadFailure::Corrupt("damage".into()));
        check_probe(probe(6, corrupt()), &damage(true)).expect("damage above the boundary");
        for (r, d) in [
            // Below the boundary a failed read must be Trimmed.
            (probe(4, corrupt()), damage(true)),
            // Nothing was damaged.
            (probe(6, corrupt()), damage(false)),
        ] {
            let v = check_probe(r, &d).expect_err("not excused");
            assert_eq!(v.id, 17, "{}", v.detail);
        }
        // Trimmed at or above the floor, after the damage: the clause 17 forbids end to end.
        let trimmed = || Err(ReadFailure::Trimmed { oldest: Seq(5) });
        check_probe(probe(4, trimmed()), &damage(true)).expect("below q_g");
        let v = check_probe(probe(6, trimmed()), &damage(true)).expect_err("above the floor");
        assert_eq!(v.id, 17, "{}", v.detail);
    }

    #[test]
    fn only_the_final_owner_may_close_corrupt_after_real_damage() {
        use cambiumdb_core::owner::CloseReason;
        let closes = [CloseReason::Fenced, CloseReason::Corrupt("damage".into())];
        let check = |slots: &[usize], d: Option<&Damage>| {
            with_damage_ctx(0, 1, &[], &[], &[], d, slots, |ctx| {
                crate::invariants::check_closes(&closes, ctx)
            })
        };
        check(&[3, 9], Some(&damage(true))).expect("the final owner after damage");
        for (slots, d) in [
            // A mid-run owner closing Corrupt in a damage run.
            ([9, 3], Some(damage(true))),
            // The final owner, but nothing was damaged.
            ([3, 9], Some(damage(false))),
            // No damage phase.
            ([3, 9], None),
        ] {
            let v = check(&slots, d.as_ref()).expect_err("not excused");
            assert_eq!(v.id, 2, "{}", v.detail);
        }
    }
}
