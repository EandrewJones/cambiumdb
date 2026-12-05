//! The checkpoint checks of invariants 5 and 13a: which checkpoints owners and compactors may
//! skip, that every checkpoint and summary matches the log (`checkpoint_matches_log`), that a
//! compactor lists `ckpt/` before each checkpoint put, and that the newest checkpoint is
//! never deleted.
use super::{fail, landed_bytes, read_log, violation, InvariantViolation, RunContext};
use crate::scheduler::Actor;
use crate::storage_model::{DamageKind, StorageModel};
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::encoding::{decode_checkpoint, decode_summary, segment_hash};
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{Notice, SkipKind};
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{Instant, Namespace, SegNo};
use std::collections::{BTreeMap, BTreeSet};

/// The segment a `ckpt/` key names; `None` for anything else.
fn ckpt_segment(key: &Key) -> Option<u64> {
    keys::parse_ckpt(key).map(|(s, _)| s.0)
}

/// The `ckpt/` segments stored when the final owner started, newest first. Thinning deletes
/// checkpoints, so the stored set at the end is not the set at the start: that set is every
/// checkpoint now stored plus those deleted from `final_start` on, minus those put from
/// `final_start` on. The run is quiet then: nothing is in flight, and every compactor is idle
/// and has seen the whole log. So every put or delete of a checkpoint from `final_start` on is
/// a compactor's that followed the final owner's fence notice (or its own fallback poll, which
/// finds nothing new before the fence), after the final owner listed and read checkpoints.
pub fn checkpoints_at_start(
    storage: &StorageModel,
    trace: &[TraceEvent],
    ns: &Namespace,
    final_start: Instant,
) -> Vec<SegNo> {
    let prefix = keys::ckpt_prefix(ns);
    let from_final = |start: Instant| start >= final_start;
    let later: BTreeSet<&Key> = trace
        .iter()
        .filter(|e| from_final(e.start))
        .filter_map(|e| match &e.req {
            StorageRequest::PutIfAbsent { key, .. } => Some(key),
            _ => None,
        })
        .collect();
    let deleted_later: BTreeSet<&Key> = trace
        .iter()
        .filter(|e| from_final(e.start))
        .filter_map(|e| match &e.req {
            StorageRequest::Delete { key } => Some(key),
            _ => None,
        })
        .collect();
    let mut found: Vec<SegNo> = storage
        .objects()
        .keys()
        .chain(
            deleted_later
                .iter()
                .copied()
                .filter(|k| !storage.contains(k)),
        )
        .filter(|k| k.as_str().starts_with(prefix.as_str()) && !later.contains(k))
        .filter_map(keys::parse_ckpt)
        .map(|(s, _)| s)
        .collect();
    found.sort_unstable_by(|a, b| b.cmp(a));
    found.dedup();
    found
}

/// 13a: thinning never deletes the newest checkpoint.
///
/// - **At the end:** the newest checkpoint that ever landed (by its slot, read from `history`,
///   which a `Delete` never shortens) is still stored.
/// - **At each delete:** a delete of a checkpoint that may have taken effect (answered `Ok` or
///   `Ambiguous`) follows the start of a put of a higher checkpoint that landed. A delete that
///   removed the newest checkpoint at the time is caught here even when a newer one lands later
///   and the end check no longer sees it. A pass lists first, so a legitimate delete always
///   has such a put behind it.
pub(super) fn check_newest_checkpoint_present(
    storage: &StorageModel,
    trace: &[TraceEvent],
    ns: &Namespace,
) -> Result<(), InvariantViolation> {
    let prefix = keys::ckpt_prefix(ns);
    let is_ckpt = |k: &Key| k.as_str().starts_with(prefix.as_str());
    for e in trace {
        let StorageRequest::Delete { key } = &e.req else {
            continue;
        };
        let may_have_taken_effect = matches!(
            &e.resp,
            StorageResponse::Delete(Ok(()) | Err(StorageError::Ambiguous))
        );
        let Some(n) = ckpt_segment(key).filter(|_| is_ckpt(key) && may_have_taken_effect) else {
            continue;
        };
        let newer_landed_before = trace.iter().any(|p| match &p.req {
            StorageRequest::PutIfAbsent { key: k, .. } => {
                is_ckpt(k)
                    && ckpt_segment(k).is_some_and(|m| m > n)
                    && p.start < e.start
                    && storage.history().contains_key(k)
            }
            _ => false,
        });
        if !newer_landed_before {
            return fail(
                13,
                format!(
                    "{} was deleted at {}us with no higher checkpoint put before it",
                    key.as_str(),
                    e.start.0
                ),
            );
        }
    }
    let newest = storage
        .history()
        .keys()
        .filter(|k| is_ckpt(k))
        .filter_map(|k| ckpt_segment(k).map(|n| (n, k)))
        .max();
    match newest {
        Some((n, key)) if !storage.contains(key) => fail(
            13,
            format!("the newest checkpoint that ever landed, ckpt/{n}, was deleted"),
        ),
        _ => Ok(()),
    }
}

/// 5: an owner or compactor skips only checkpoints the fault model damaged (or that thinning
/// deleted under its load), and the final owner skips exactly the damaged ones it finds newest
/// first, stopping at the first good one.
pub(super) fn check_skip_notices(
    storage: &StorageModel,
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    let damaged = |s: SegNo| {
        storage
            .corrupted()
            .iter()
            .any(|k| ckpt_segment(k) == Some(s.0))
    };
    // A `Missing` skip (the listing named the key, its Get found nothing) is legitimate for a
    // live owner when a Delete of the key started before some Get of it that found nothing
    // ended: a live owner's thinning removed it under the recovery. The final owner starts on
    // a quiet store, so it never sees one. A `Damaged` skip needs actual damage.
    let deleted_before_empty_get = |s: SegNo| {
        let is_s = |k: &Key| ckpt_segment(k) == Some(s.0);
        trace.iter().any(|get| {
            matches!(&get.req, StorageRequest::Get { key: k, .. } if is_s(k))
                && matches!(&get.resp, StorageResponse::Get(Ok(None)))
                && trace.iter().any(|d| {
                    matches!(&d.req, StorageRequest::Delete { key: k } if is_s(k))
                        && d.start < get.end
                })
        })
    };
    // The damage phase may remove a checkpoint: the final owner finds it missing.
    let removed_by_damage = |slot: usize, s: SegNo| {
        slot == ctx.final_slot
            && ctx.damage.is_some_and(|d| {
                matches!(&d.target, Some((k, DamageKind::Remove)) if ckpt_segment(k) == Some(s.0))
            })
    };
    let mut final_skips = Vec::new();
    for (slot, notice) in ctx.notices {
        let Notice::CheckpointSkipped {
            segment,
            kind,
            reason,
        } = notice
        else {
            continue;
        };
        let excused = match kind {
            SkipKind::Damaged => damaged(*segment),
            SkipKind::Missing => {
                (*slot != ctx.final_slot && deleted_before_empty_get(*segment))
                    || removed_by_damage(*slot, *segment)
            }
        };
        if !excused {
            return fail(
                5,
                format!("owner slot {slot} skipped a healthy checkpoint: {reason}"),
            );
        }
        if *slot == ctx.final_slot {
            final_skips.push(*segment);
        }
    }
    // A compactor loads like a recovering owner: a `Damaged` skip needs damage, a `Missing` one
    // a delete of the key that started before the empty Get's answer (another compactor's
    // thinning, or a crashed one's delete still in flight).
    for (slot, notice) in ctx.compactor_notices {
        let Notice::CheckpointSkipped {
            segment,
            kind,
            reason,
        } = notice
        else {
            continue;
        };
        let excused = match kind {
            SkipKind::Damaged => damaged(*segment),
            SkipKind::Missing => deleted_before_empty_get(*segment),
        };
        if !excused {
            return fail(
                5,
                format!("compactor slot {slot} skipped a healthy checkpoint: {reason}"),
            );
        }
    }
    // A checkpoint the damage phase removed is not listed, so the final owner never meets it.
    let removed = |s: &SegNo| {
        ctx.damage.is_some_and(
            |d| matches!(&d.target, Some((k, DamageKind::Remove)) if ckpt_segment(k) == Some(s.0)),
        )
    };
    let expected: Vec<SegNo> = checkpoints_at_start(storage, trace, ctx.ns, ctx.final_start)
        .into_iter()
        .filter(|s| !removed(s))
        .take_while(|s| damaged(*s))
        .collect();
    // A final owner the damage closed may have stopped anywhere.
    if final_skips != expected && !ctx.final_closed() {
        return fail(
            5,
            format!(
                "the final owner skipped checkpoints {:?}, expected {:?}",
                final_skips.iter().map(|s| s.0).collect::<Vec<_>>(),
                expected.iter().map(|s| s.0).collect::<Vec<_>>()
            ),
        );
    }
    Ok(())
}

/// 5 (`checkpoint_matches_log`): every checkpoint that landed intact (not damaged by the fault
/// model) equals core's `replay` of the log's first `segment` slots, field for field; and
/// every summary that landed decodes, names a checkpoint that landed (intact or not) under
/// the same segment, carries the sha256 of that checkpoint's bytes and its `last_seq`, and
/// pins exactly the replay's segments with live inline entries and its epoch starts at that
/// segment. Thinned objects are read from `history`.
///
/// Invariant 5's model comparison checks checkpoints against the checker's own model; this
/// checks them against core's replay, exactly, and is what judges summaries. A summary put
/// for a checkpoint that did not read back intact names a sha its stored bytes do not have.
pub(super) fn check_checkpoints_match_log(
    storage: &StorageModel,
    ns: &Namespace,
) -> Result<(), InvariantViolation> {
    let ckpt_prefix = keys::ckpt_prefix(ns);
    let sum_prefix = keys::sum_prefix(ns);
    let landed = |prefix: &Key| -> BTreeSet<Key> {
        storage
            .objects()
            .keys()
            .chain(storage.history().keys())
            .filter(|k| k.as_str().starts_with(prefix.as_str()))
            .cloned()
            .collect()
    };
    let checkpoints: BTreeMap<u64, Key> = landed(&ckpt_prefix)
        .into_iter()
        .filter_map(|k| ckpt_segment(&k).map(|n| (n, k)))
        .collect();
    let mut summaries: BTreeMap<u64, Vec<Key>> = BTreeMap::new();
    for k in landed(&sum_prefix) {
        let Some((s, _)) = keys::parse_sum(&k) else {
            return fail(5, format!("{} is not a summary key", k.as_str()));
        };
        summaries.entry(s.0).or_default().push(k);
    }
    if checkpoints.is_empty() && summaries.is_empty() {
        return Ok(());
    }
    let want: BTreeSet<u64> = checkpoints
        .keys()
        .chain(summaries.keys())
        .copied()
        .collect();
    let last_wanted = *want.last().expect("not empty");
    let mut index = Index::empty();
    let mut at = 0u64;
    let mut segments = read_log(storage, ns)?.into_iter();
    for s in want {
        while at < s {
            let Some((seg, hash)) = segments.next() else {
                return fail(
                    5,
                    format!("a checkpoint or summary at segment {s} is beyond the log's end {at}"),
                );
            };
            index
                .apply_chained(&seg, hash)
                .map_err(|e| violation(2, format!("log slot {}: {}", at + 1, e.reason)))?;
            at += 1;
        }
        let ckpt_bytes = checkpoints.get(&s).and_then(|k| landed_bytes(storage, k));
        if let Some(key) = checkpoints.get(&s) {
            if !storage.corrupted().contains(key) {
                let bytes = ckpt_bytes.expect("a landed key has bytes");
                let ck = decode_checkpoint(bytes).map_err(|e| {
                    violation(5, format!("{} does not decode: {}", key.as_str(), e.reason))
                })?;
                if ck != index.to_checkpoint(ns) {
                    return fail(
                        5,
                        format!(
                            "checkpoint_matches_log: {} differs from the replay of the log's first \
                             {s} segments",
                            key.as_str()
                        ),
                    );
                }
            }
        }
        for key in summaries.get(&s).into_iter().flatten() {
            let what =
                |d: &str| violation(5, format!("checkpoint_matches_log: {}: {d}", key.as_str()));
            let bytes = landed_bytes(storage, key).expect("a landed key has bytes");
            let sum = decode_summary(bytes).map_err(|e| what(&e.reason))?;
            let Some(ckpt_bytes) = ckpt_bytes else {
                return Err(what("no checkpoint ever landed at its segment"));
            };
            // `segment_hash` is plain SHA-256 of the bytes, as the summary's sha is.
            let sha = segment_hash(ckpt_bytes);
            let (_, key_seq) = keys::parse_sum(key).expect("parsed above");
            let expected = index.summary(sha, sum.covers_from, sum.blobs_written.clone());
            if sum.checkpoint_sha256 != sha {
                return Err(what("its sha256 is not that of the checkpoint stored"));
            }
            if sum.segment.0 != s || sum.last_seq != key_seq || sum.last_seq != index.last_seq() {
                return Err(what(&format!(
                    "names segment {} last_seq {}, the log has last_seq {} there",
                    sum.segment.0,
                    sum.last_seq.0,
                    index.last_seq().0
                )));
            }
            if sum.pinned_segments != expected.pinned_segments
                || sum.pinned_blobs != expected.pinned_blobs
                || sum.epoch_starts != expected.epoch_starts
            {
                return Err(what(&format!(
                    "pins {:?} / epoch starts {:?}, the replay has {:?} / {:?}",
                    sum.pinned_segments,
                    sum.epoch_starts,
                    expected.pinned_segments,
                    expected.epoch_starts
                )));
            }
            if sum.covers_from.0 >= s {
                return Err(what(&format!("covers from {} to {s}", sum.covers_from.0)));
            }
        }
        if s == last_wanted {
            break;
        }
    }
    Ok(())
}

/// 5 (the compactor's step 3): in each compactor's own requests on `ckpt/` and `sum/`, by
/// start time, a checkpoint put follows a `List ckpt/` that answered and named no checkpoint
/// at or above it, with nothing in between but earlier attempts of the same put. So no
/// compactor writes behind a checkpoint it could have seen. (A checkpoint landing between
/// that List and the put is the race the protocol allows.) Its `log/` reads are left out:
/// a build's read-ahead may still be in flight when the List goes out.
pub(super) fn check_list_before_checkpoint_put(
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    let ckpt_prefix = keys::ckpt_prefix(ctx.ns);
    let sum_prefix = keys::sum_prefix(ctx.ns);
    let on_checkpoints = |e: &TraceEvent| {
        let k = crate::scheduler::request_key(&e.req).as_str();
        k.starts_with(ckpt_prefix.as_str()) || k.starts_with(sum_prefix.as_str())
    };
    let mut by_compactor: BTreeMap<usize, Vec<&TraceEvent>> = BTreeMap::new();
    for (e, actor) in trace.iter().zip(ctx.trace_actors) {
        if let Actor::Compactor(c) = actor {
            if on_checkpoints(e) {
                by_compactor.entry(*c).or_default().push(e);
            }
        }
    }
    for (c, mut events) in by_compactor {
        events.sort_by_key(|e| e.start);
        for (i, e) in events.iter().enumerate() {
            let StorageRequest::PutIfAbsent { key, .. } = &e.req else {
                continue;
            };
            let Some(s) =
                ckpt_segment(key).filter(|_| key.as_str().starts_with(ckpt_prefix.as_str()))
            else {
                continue;
            };
            let before = events[..i].iter().rev().find(
                |p| !matches!(&p.req, StorageRequest::PutIfAbsent { key: k, .. } if k == key),
            );
            let listed_clear = match before.map(|p| (&p.req, &p.resp)) {
                Some((StorageRequest::List { prefix }, StorageResponse::List(Ok(keys))))
                    if *prefix == ckpt_prefix =>
                {
                    keys.iter().filter_map(ckpt_segment).all(|n| n < s)
                }
                _ => false,
            };
            if !listed_clear {
                return fail(
                    5,
                    format!(
                        "compactor slot {c} put {} at {}us without a List of ckpt/ right before \
                         it that showed nothing at or above it",
                        key.as_str(),
                        e.start.0
                    ),
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::real::{namespace, standard_faults};
    use crate::storage_model::LatencyProfile;
    use bytes::Bytes;
    use cambiumdb_core::types::{OpId, Seq};

    #[test]
    fn a_skip_of_a_healthy_checkpoint_is_invariant_5() {
        let ns = namespace();
        let storage = StorageModel::new(LatencyProfile::s3_standard(), standard_faults());
        let notices = [(
            0,
            Notice::CheckpointSkipped {
                segment: SegNo(4),
                kind: SkipKind::Damaged,
                reason: format!("{}: bad", keys::ckpt(&ns, SegNo(4), Seq(4)).as_str()),
            },
        )];
        let slot_outcome = |_: usize, _: &OpId| None;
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
            trace_actors: &[],
            gc_floors_cut_short: Vec::new(),
            compactor_keep: Vec::new(),
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &notices,
            notice_times: &[],
            close_slots: &[],
            reads: &[],
            damage: None,
            final_slot: 0,
            final_start: Instant(0),
        };
        let v = check_skip_notices(&storage, &[], &ctx).expect_err("the skip is caught");
        assert_eq!(v.id, 5, "{}", v.detail);
    }

    /// Runs `check_skip_notices` on one skip of `ckpt/4` by `slot` (the final owner is slot 1)
    /// over a storage that has run `calls`.
    fn skip_of_4(
        calls: Vec<StorageRequest>,
        slot: usize,
        kind: SkipKind,
    ) -> Result<(), InvariantViolation> {
        let ns = namespace();
        let storage = model_after(calls);
        let notices = [(
            slot,
            Notice::CheckpointSkipped {
                segment: SegNo(4),
                kind,
                reason: "ns/check/ckpt/4: x".into(),
            },
        )];
        let slot_outcome = |_: usize, _: &OpId| None;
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
            trace_actors: &[],
            gc_floors_cut_short: Vec::new(),
            compactor_keep: Vec::new(),
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &notices,
            notice_times: &[],
            close_slots: &[],
            reads: &[],
            damage: None,
            final_slot: 1,
            final_start: Instant(1_000),
        };
        check_skip_notices(&storage, storage.trace(), &ctx)
    }

    /// Runs `check_skip_notices` on one skip of `ckpt/4` by compactor slot 0 over a storage
    /// that has run `calls`.
    fn compactor_skip_of_4(
        calls: Vec<StorageRequest>,
        kind: SkipKind,
    ) -> Result<(), InvariantViolation> {
        let ns = namespace();
        let storage = model_after(calls);
        let compactor_notices = [(
            0,
            Notice::CheckpointSkipped {
                segment: SegNo(4),
                kind,
                reason: "ns/check/ckpt/4: x".into(),
            },
        )];
        let slot_outcome = |_: usize, _: &OpId| None;
        let ctx = RunContext {
            ns: &ns,
            submissions: &BTreeMap::new(),
            ack_owners: &[],
            instances: &[],
            lost: &[],
            owner_indexes: Vec::new(),
            compactor_indexes: Vec::new(),
            compactor_notices: &compactor_notices,
            compactor_closed: &[],
            trace_actors: &[],
            gc_floors_cut_short: Vec::new(),
            compactor_keep: Vec::new(),
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &[],
            notice_times: &[],
            close_slots: &[],
            reads: &[],
            damage: None,
            final_slot: 1,
            final_start: Instant(1_000),
        };
        check_skip_notices(&storage, storage.trace(), &ctx)
    }

    #[test]
    fn a_compactor_skip_is_excused_only_by_damage_or_a_delete_under_it() {
        // Missing, after a delete started before the Get that found nothing: excused.
        compactor_skip_of_4(
            vec![put_ckpt(4), del_ckpt(4), get_ckpt(4)],
            SkipKind::Missing,
        )
        .expect("excused");
        // Missing with no delete, or Damaged with no damage: caught.
        for (calls, kind) in [
            (vec![get_ckpt(4)], SkipKind::Missing),
            (vec![put_ckpt(4), get_ckpt(4)], SkipKind::Damaged),
            (
                vec![put_ckpt(4), del_ckpt(4), get_ckpt(4)],
                SkipKind::Damaged,
            ),
        ] {
            let v = compactor_skip_of_4(calls, kind).expect_err("caught");
            assert_eq!(v.id, 5, "{}", v.detail);
            assert!(v.detail.contains("compactor slot 0"), "{}", v.detail);
        }
    }

    fn list_ckpt() -> StorageRequest {
        StorageRequest::List {
            prefix: keys::ckpt_prefix(&namespace()),
        }
    }

    /// `check_list_before_checkpoint_put` over `calls`, each made by the actor beside it.
    fn list_check(calls: Vec<(Actor, StorageRequest)>) -> Result<(), InvariantViolation> {
        let ns = namespace();
        let (actors, calls): (Vec<Actor>, Vec<StorageRequest>) = calls.into_iter().unzip();
        let storage = model_after(calls);
        let slot_outcome = |_: usize, _: &OpId| None;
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
            compactor_keep: Vec::new(),
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &[],
            notice_times: &[],
            close_slots: &[],
            reads: &[],
            damage: None,
            final_slot: 0,
            final_start: Instant(0),
        };
        check_list_before_checkpoint_put(storage.trace(), &ctx)
    }

    #[test]
    fn a_checkpoint_put_needs_a_clear_listing_right_before_it() {
        let (a, b) = (Actor::Compactor(0), Actor::Compactor(1));
        let log_get = StorageRequest::Get {
            key: keys::log(&namespace(), SegNo(9)),
            range: None,
        };
        // List (empty), a log read, a retried put: fine. Another compactor's checkpoint
        // landing in between is the race the protocol allows.
        list_check(vec![
            (a, list_ckpt()),
            (b, list_ckpt()),
            (b, put_ckpt(5)),
            (a, log_get.clone()),
            (a, put_ckpt(4)),
            (a, put_ckpt(4)),
        ])
        .expect("listed right before");
        // No List right before (a summary put came between), or one that showed ckpt/4.
        for calls in [
            vec![(a, list_ckpt()), (a, get_ckpt(2)), (a, put_ckpt(4))],
            vec![(b, put_ckpt(4)), (a, list_ckpt()), (a, put_ckpt(4))],
            vec![(a, put_ckpt(4))],
        ] {
            let v = list_check(calls).expect_err("caught");
            assert_eq!(v.id, 5, "{}", v.detail);
        }
    }

    fn get_ckpt(n: u64) -> StorageRequest {
        StorageRequest::Get {
            key: keys::ckpt(&namespace(), SegNo(n), Seq(n)),
            range: None,
        }
    }

    #[test]
    fn a_missing_skip_after_a_delete_is_excused_for_a_live_owner() {
        // The delete, then a Get that found nothing.
        let calls = vec![put_ckpt(4), del_ckpt(4), get_ckpt(4)];
        skip_of_4(calls.clone(), 0, SkipKind::Missing).expect("excused");
        // Not for the final owner.
        assert_eq!(skip_of_4(calls, 1, SkipKind::Missing).unwrap_err().id, 5);
    }

    #[test]
    fn a_missing_skip_with_no_prior_delete_fails() {
        // The key is still stored (or was never deleted before the empty Get).
        let v = skip_of_4(vec![put_ckpt(4)], 0, SkipKind::Missing).unwrap_err();
        assert_eq!(v.id, 5, "{}", v.detail);
        // Deleted only after the empty Get.
        let late = vec![get_ckpt(4), put_ckpt(4), del_ckpt(4)];
        let v = skip_of_4(late, 0, SkipKind::Missing).unwrap_err();
        assert_eq!(v.id, 5, "{}", v.detail);
    }

    #[test]
    fn a_damaged_skip_of_an_intact_key_thinned_later_fails() {
        let calls = vec![put_ckpt(4), get_ckpt(4), del_ckpt(4)];
        let v = skip_of_4(calls, 0, SkipKind::Damaged).unwrap_err();
        assert_eq!(v.id, 5, "{}", v.detail);
    }

    /// A model that has run `calls` in order, one tick apart.
    fn model_after(calls: Vec<StorageRequest>) -> StorageModel {
        let mut storage = StorageModel::new(LatencyProfile::s3_standard(), standard_faults());
        for (i, req) in calls.into_iter().enumerate() {
            let t = 10 * i as u64;
            storage.complete(req, crate::faults::Fault::None, Instant(t), Instant(t + 1));
        }
        storage
    }

    fn put_ckpt(n: u64) -> StorageRequest {
        StorageRequest::PutIfAbsent {
            key: keys::ckpt(&namespace(), SegNo(n), Seq(n)),
            bytes: Bytes::from_static(b"c"),
        }
    }

    fn del_ckpt(n: u64) -> StorageRequest {
        StorageRequest::Delete {
            key: keys::ckpt(&namespace(), SegNo(n), Seq(n)),
        }
    }

    #[test]
    fn thinning_an_older_checkpoint_passes_13a() {
        let storage = model_after(vec![put_ckpt(2), put_ckpt(4), del_ckpt(2)]);
        check_newest_checkpoint_present(&storage, storage.trace(), &namespace()).unwrap();
    }

    #[test]
    fn deleting_the_newest_checkpoint_is_13a_even_when_a_newer_one_lands_later() {
        // ckpt/4 is deleted with nothing higher put yet; ckpt/6 lands after, so the end check
        // alone would pass.
        let storage = model_after(vec![put_ckpt(2), put_ckpt(4), del_ckpt(4), put_ckpt(6)]);
        let v = check_newest_checkpoint_present(&storage, storage.trace(), &namespace())
            .expect_err("the delete is caught");
        assert_eq!(v.id, 13, "{}", v.detail);
    }

    #[test]
    fn a_missing_newest_checkpoint_is_13a_at_the_end() {
        let storage = model_after(vec![put_ckpt(2), put_ckpt(4), del_ckpt(2), del_ckpt(4)]);
        let v = check_newest_checkpoint_present(&storage, &[], &namespace())
            .expect_err("the end check catches it");
        assert_eq!(v.id, 13, "{}", v.detail);
    }

    #[test]
    fn checkpoints_at_start_counts_what_the_final_owner_thinned() {
        let ns = namespace();
        // ckpt/2 and 4 stored; at 100 the final owner starts, puts ckpt/6 and deletes ckpt/2.
        let mut storage = model_after(vec![put_ckpt(2), put_ckpt(4)]);
        let at = |t| (Instant(t), Instant(t + 1));
        for (t, req) in [(100, put_ckpt(6)), (120, del_ckpt(2))] {
            let (s, e) = at(t);
            storage.complete(req, crate::faults::Fault::None, s, e);
        }
        let found = checkpoints_at_start(&storage, storage.trace(), &ns, Instant(100));
        assert_eq!(found, vec![SegNo(4), SegNo(2)]);
        // Put and thinned before the final owner started: ckpt/6 counts, ckpt/2 does not.
        let found = checkpoints_at_start(&storage, storage.trace(), &ns, Instant(130));
        assert_eq!(found, vec![SegNo(6), SegNo(4)]);
    }
}
