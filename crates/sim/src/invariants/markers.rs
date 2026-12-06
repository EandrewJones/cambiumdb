//! Invariants 16 and 17 (compaction-retention spec section 3.6.10): trim markers make every
//! delete deliberate and every classification exact. Both read landing times from the
//! storage model's history, never a marker a compactor or reader reports.
//!
//! - **16 (deletes are covered).** Every delete by a compactor with log retention (GC) that
//!   may have landed started after a marker covering its key had landed, and removed no object
//!   stored then in `Needed(G)` for the largest marker `G` landed when it started. A compactor
//!   without log retention (thinning; a run never mixes the two, spec section 3.6.11) deletes
//!   only checkpoints and summaries strictly below the newest checkpoint landed then.
//! - **17 (exact classification).**
//!   - No reader reads `Corrupt` outside the damage phase (owners: invariant 2).
//!   - A reader's `Ok` equals the model: a state at its seq, a value as its entry says.
//!   - `Trimmed` only when the seq is below the largest marker landed when its `trim/` List
//!     was answered. `Busy` is allowed outside the damage phase (the compactors are stopped
//!     there, so nothing can change under a read).
//!   - Every recovery restart, and the evidence of every `HistoryTrimmed` close, is proven: the
//!     notice's history marker had landed when the notice was emitted (its `trim/` List was
//!     answered then) and lies above the suspect slot.
//!   - The damage phase: every probe that fails at a seq at or above the boundary `q_g` reads
//!     `Corrupt`; the final owner never closes `HistoryTrimmed` (invariant 2 allows it
//!     `Corrupt`, 5 checks the state it serves).
use super::{fail, InvariantViolation, Model, RunContext};
use crate::scheduler::{Actor, Damage, ReadRecord, ReadValue, ReadWhat};
use crate::storage_model::StorageModel;
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::encoding::{decode_summary, segment_hash};
use cambiumdb_core::keys;
use cambiumdb_core::owner::Notice;
use cambiumdb_core::reader::ReadFailure;
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{CheckpointSummary, Instant, Location, Namespace, SegNo, Seq};
use std::collections::BTreeSet;

/// The largest marker that had landed at or before `t` (`None`: ever).
pub fn marker_landed(storage: &StorageModel, t: Option<Instant>) -> Option<(SegNo, Seq)> {
    storage
        .landed_at()
        .iter()
        .filter(|(_, times)| t.is_none_or(|t| times.first().is_some_and(|first| *first <= t)))
        .filter_map(|(key, _)| keys::parse_trim(key))
        .max()
}

/// `Needed(G)` (spec section 3.6.1) at one time: what a read at a seq `>= q_g`, or a recovery
/// from a checkpoint at or above `F_g`, can need. Without a history marker the floor is 0:
/// every log slot and blob.
pub struct Needed {
    g: Option<(SegNo, Seq)>,
    floor: Option<CheckpointSummary>,
    newest: Option<(SegNo, Seq)>,
}

impl Needed {
    /// `Needed(G)` for the largest marker landed at or before `t`, the floor summary as it
    /// first landed, and the newest checkpoint landed by then.
    pub fn at(storage: &StorageModel, ns: &Namespace, t: Instant) -> Needed {
        let g = marker_landed(storage, Some(t));
        let floor = g.and_then(|(s, q)| {
            storage
                .history()
                .get(&keys::sum(ns, s, q))
                .and_then(|v| v.first())
                .and_then(|b| decode_summary(b).ok())
        });
        Needed {
            g,
            floor,
            newest: newest_checkpoint(storage, t),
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
        if let Some(m) = keys::parse_trim(key) {
            return Some(m) == self.g;
        }
        false
    }
}

/// The newest checkpoint that had landed at or before `t`.
fn newest_checkpoint(storage: &StorageModel, t: Instant) -> Option<(SegNo, Seq)> {
    storage
        .landed_at()
        .iter()
        .filter(|(_, times)| times.first().is_some_and(|f| *f <= t))
        .filter_map(|(k, _)| keys::parse_ckpt(k))
        .max()
}

/// Whether marker `(F, q)` covers `key` (spec section 3.6.1, "Coverage").
fn covers(marker: (SegNo, Seq), ns: &Namespace, key: &Key) -> bool {
    if let Some(id) = keys::parse_ckpt(key)
        .or_else(|| keys::parse_sum(key))
        .or_else(|| keys::parse_trim(key))
    {
        return id < marker;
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
    let landed: Vec<((SegNo, Seq), Instant)> = storage
        .landed_at()
        .iter()
        .filter_map(|(k, times)| Some((keys::parse_trim(k)?, *times.first()?)))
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
        if ctx.compactor_keep.get(c).copied().unwrap_or(0) == 0 {
            // Thinning: a checkpoint or summary below the newest checkpoint landed then.
            let id = keys::parse_ckpt(key).or_else(|| keys::parse_sum(key));
            let newest = newest_checkpoint(storage, e.start);
            if id.is_none() || id >= newest {
                return fail(
                    16,
                    format!(
                        "compactor slot {c} (no log retention) deleted {} at {}us; the newest \
                         checkpoint landed then is {newest:?}",
                        key.as_str(),
                        e.start.0
                    ),
                );
            }
            continue;
        }
        let covered = landed
            .iter()
            .any(|(m, at)| *at <= e.start && covers(*m, ns, key));
        if !covered {
            return fail(
                16,
                format!(
                    "compactor slot {c} deleted {} at {}us with no marker covering it landed",
                    key.as_str(),
                    e.start.0
                ),
            );
        }
        if !storage.stored_at(key, e.start) {
            continue;
        }
        let needed = Needed::at(storage, ns, e.start);
        if needed.contains(ns, key) {
            return fail(
                16,
                format!(
                    "compactor slot {c} deleted {} at {}us, which Needed(G) holds for the \
                     largest marker {:?} landed then",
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
/// largest marker landed by `t`.
fn trimmed_below(storage: &StorageModel, t: Instant) -> Seq {
    marker_landed(storage, Some(t)).map_or(Seq(0), |(_, q_g)| q_g)
}

/// The damage phase's boundary at `t` for the store as it stands: reads at or above it that
/// fail must read `Corrupt`.
pub fn damage_boundary(storage: &StorageModel, t: Instant) -> Seq {
    trimmed_below(storage, t)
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

/// 17's restart half: every `RecoveryRestarted` and `RestartCapReached` notice follows a
/// `trim/` List of its owner's, names a history marker that was stored while that List was in
/// flight, and lies above its suspect; and the damage phase's final owner never reaches the
/// cap.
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
        // The restart is decided on the answer to the owner's last `trim/` List before the
        // notice. A paused owner may emit the notice later; the List is what counts. A notice
        // with no such List is exactly the unproven restart this invariant exists to catch.
        let trim = keys::trim_prefix(ctx.ns);
        let Some((start, end)) = storage
            .trace()
            .iter()
            .zip(ctx.trace_actors)
            .filter(|(e, a)| {
                **a == Actor::Owner(*slot)
                    && e.end <= *emitted
                    && matches!(&e.req, StorageRequest::List { prefix } if *prefix == trim)
            })
            .map(|(e, _)| (e.start, e.end))
            .max_by_key(|&(_, end)| end)
        else {
            return fail(
                17,
                format!(
                    "owner slot {slot}'s restart notice at {}us ({n:?}) follows no trim/ List \
                     of its own",
                    emitted.0
                ),
            );
        };
        // The marker was stored at some instant the List was in flight: stored when it
        // started, or landed while it ran.
        let key = keys::trim(ctx.ns, marker.0, marker.1);
        let listed = storage.stored_at(&key, start)
            || storage
                .landed_at()
                .get(&key)
                .is_some_and(|v| v.iter().any(|t| start <= *t && *t <= end));
        if !listed || marker.0 <= *suspect {
            return fail(
                17,
                format!(
                    "owner slot {slot}'s restart on the trim/ List of {}us..{}us names marker \
                     {:?} (stored during it: {listed}) for suspect slot {}",
                    start.0, end.0, marker, suspect.0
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
                let Some(t) = r.trim_listed else {
                    return Err(fail_17(&who, "Trimmed without a trim/ List".into()));
                };
                let below = trimmed_below(storage, t);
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
        with_damage_ctx(&vec![C; n], keep, notices, times, reads, None, &[], f)
    }

    /// [`with_ctx`] with each trace event's actor, the damage phase's record and each owner
    /// close's slot; the final owner is slot 9.
    #[allow(clippy::too_many_arguments)]
    fn with_damage_ctx<T>(
        actors: &[Actor],
        keep: u32,
        notices: &[(usize, Notice)],
        times: &[Instant],
        reads: &[ReadRecord],
        damage: Option<&Damage>,
        close_slots: &[usize],
        f: impl FnOnce(&RunContext) -> T,
    ) -> T {
        let ns = namespace();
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
            trace_actors: actors,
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
        // Thinning (retention off) deletes checkpoints and summaries below the newest only.
        let ckpt = |n| keys::ckpt(&namespace(), SegNo(n), Seq(n));
        check16(vec![put(ckpt(1)), put(ckpt(2)), del(ckpt(1))], 0)
            .expect("below the newest checkpoint");
        for calls in [
            vec![put(ckpt(1)), put(ckpt(2)), del(ckpt(2))],
            vec![put(ckpt(1)), put(log(1)), del(log(1))],
        ] {
            let v = check16(calls, 0).expect_err("not thinning's to delete");
            assert_eq!(v.id, 16, "{}", v.detail);
        }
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

    /// A restart must follow a `trim/` List of its own owner's that saw its marker (stored when
    /// the List started, or landed while it ran), above its suspect.
    #[test]
    fn a_restart_without_a_listed_marker_above_its_suspect_is_17() {
        let list = || StorageRequest::List {
            prefix: keys::trim_prefix(&namespace()),
        };
        // (request, start, end, actor), completed in this order.
        let check = |calls: &[(StorageRequest, u64, u64, Actor)], suspect: u64, at: u64| {
            let mut storage = StorageModel::new(LatencyProfile::s3_standard(), FaultRates::none());
            for (req, start, end, _) in calls {
                storage.complete(req.clone(), Fault::None, Instant(*start), Instant(*end));
            }
            let actors: Vec<Actor> = calls.iter().map(|c| c.3).collect();
            let notices = [(
                0,
                Notice::RecoveryRestarted {
                    cause: Transition::T27,
                    suspect: SegNo(suspect),
                    marker: (SegNo(5), Seq(5)),
                },
            )];
            with_damage_ctx(
                &actors,
                1,
                &notices,
                &[Instant(at)],
                &[],
                None,
                &[],
                |ctx| check_restarts_proven(&storage, ctx),
            )
        };
        let owner = Actor::Owner(0);
        let landed_then_listed = [(put(marker(5)), 0, 1, C), (list(), 10, 11, owner)];
        check(&landed_then_listed, 3, 11).expect("proven");
        // Landed while the List was in flight.
        check(&[(put(marker(5)), 5, 6, C), (list(), 0, 20, owner)], 3, 20)
            .expect("listed mid-flight");
        for (calls, suspect, at) in [
            // No trim/ List before the notice (the List ends after it).
            (landed_then_listed.to_vec(), 3, 5),
            // Only another actor listed trim/.
            (vec![(put(marker(5)), 0, 1, C), (list(), 10, 11, C)], 3, 20),
            // The marker landed after the List.
            (
                vec![(list(), 0, 1, owner), (put(marker(5)), 10, 11, C)],
                3,
                20,
            ),
            // The marker does not lie above the suspect.
            (landed_then_listed.to_vec(), 5, 11),
        ] {
            let v = check(&calls, suspect, at).expect_err("unproven");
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
        with_damage_ctx(&[C], 1, &[], &[], &[r], Some(d), &[], |ctx| {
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
            with_damage_ctx(&[], 1, &[], &[], &[], d, slots, |ctx| {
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
