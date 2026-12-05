//! Invariants 12 to 15 (compaction-retention spec, "Verification per PR", PR 3): what log
//! retention may delete, and what a stale owner may do in a hole it left.
//!
//! - **12.** A put that created a log key some `Delete` had emptied (a later version in the
//!   storage model's `history`) holds an empty segment: a fence, never a batch. The owner that
//!   put it acks nothing definitive (`Committed`, `Conflict` or `Expired`) and puts no batch
//!   until its next fence put at another slot, which is its recovery starting over (T27). The
//!   per-step monitor checks the first half as each such put lands. The one other thing that
//!   may land there is the very segment that was history there: a serving owner whose batch
//!   put answered `Ambiguous` asks the slot with a Get, and when that Get answers after GC
//!   deleted the slot (a stall), it finds nothing and puts the same bytes again. History is
//!   then restored byte for byte, its acks for that batch are true, and its next put meets the
//!   newer owner's kept fence above.
//! - **13.** No delete that may have taken effect removes a kept fence: a log slot that starts
//!   an epoch in the history (slot 1, or an epoch above every one before it), as a summary's
//!   `epoch_starts` names them. (The newest checkpoint half, 13a, is in `checkpoints`.)
//! - **14.** Every live entry of the final state, and of every eligible checkpoint still
//!   stored at or above the highest floor any GC pass chose, resolves to a stored object whose
//!   bytes match: an inline range by its CRC-32C, a blob by its SHA-256. Eligible: a summary is
//!   stored for it whose `checkpoint_sha256` is that of the stored checkpoint. A checkpoint
//!   below that floor may legitimately have lost history: a pass deletes log slots and blobs
//!   before checkpoints, so one cut short by a crash leaves older checkpoints behind, and a
//!   racing compactor's checkpoint may land below a floor after that pass listed `ckpt/`. The
//!   next pass deletes them.
//! - **15.** Every log slot or blob a delete may have removed was below a summary-witnessed
//!   floor: at least as many checkpoints as the deleting compactor keeps (`keep_checkpoints`),
//!   each of which, and its summary, had landed before that delete started, strictly above a
//!   log slot (the floor's own slot is kept) and at or above a blob's slot. Counting `keep` of
//!   them also checks that eligibility, not just any listed checkpoint, chose the floor; and
//!   because it reads landing times from the store, not the floor a compactor reports, a bug
//!   that inflates the floor cannot widen it (14's exemption below that floor relies on it).
use super::{fail, read_log, InvariantViolation, Model, RunContext};
use crate::scheduler::Actor;
use crate::storage_model::StorageModel;
use bytes::Bytes;
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::encoding::{decode_checkpoint, decode_segment, decode_summary, segment_hash};
use cambiumdb_core::keys;
use cambiumdb_core::owner::Notice;
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{
    ClientTag, Entry, Instant, Location, Namespace, Outcome, Path, SegNo, Seq,
};
use std::collections::{BTreeMap, BTreeSet};

/// 12, per step: `bytes` just landed at log `key`, which a `Delete` had emptied and where
/// `first` had landed first. Only an empty segment (a fence), or `first` itself again, may
/// land there.
pub(super) fn check_refill(
    key: &Key,
    bytes: &Bytes,
    first: &Bytes,
) -> Result<(), InvariantViolation> {
    if bytes == first {
        return Ok(());
    }
    match decode_segment(bytes) {
        Ok(seg) if seg.entries.is_empty() => Ok(()),
        Ok(seg) => fail(
            12,
            format!(
                "{} was put again after a delete, holding a batch of {} entries, not an \
                 empty fence",
                key.as_str(),
                seg.entries.len()
            ),
        ),
        Err(e) => fail(
            12,
            format!(
                "{} was put again after a delete and does not decode: {}",
                key.as_str(),
                e.reason
            ),
        ),
    }
}

/// If `key` held an object that a `Delete` removed before its latest landing, the object that
/// landed there first.
pub(super) fn refilled<'s>(storage: &'s StorageModel, key: &Key) -> Option<&'s Bytes> {
    storage
        .history()
        .get(key)
        .filter(|v| v.len() > 1)
        .and_then(|v| v.first())
}

/// Whether a request may have changed the store: a delete answered `Ok` or `Ambiguous`.
fn delete_may_have_landed(e: &TraceEvent) -> Option<&Key> {
    match (&e.req, &e.resp) {
        (
            StorageRequest::Delete { key },
            StorageResponse::Delete(Ok(()) | Err(StorageError::Ambiguous)),
        ) => Some(key),
        _ => None,
    }
}

fn is_log(ns: &Namespace, key: &Key) -> bool {
    key.as_str().starts_with(keys::log_prefix(ns).as_str())
}

/// The owner slots that read a junk fence: a Get of a log key answered with a version that
/// landed after a `Delete` and is not the segment first landed there.
pub fn junk_readers(
    storage: &StorageModel,
    trace: &[TraceEvent],
    actors: &[Actor],
    ns: &Namespace,
) -> BTreeSet<usize> {
    trace
        .iter()
        .zip(actors)
        .filter_map(|(e, a)| match (a, &e.req, &e.resp) {
            (
                Actor::Owner(o),
                StorageRequest::Get { key, .. },
                StorageResponse::Get(Ok(Some(b))),
            ) if is_log(ns, key) => {
                let v = storage.history().get(key)?;
                (v.len() > 1 && v[0] != *b && v[1..].contains(b)).then_some(*o)
            }
            _ => None,
        })
        .collect()
}

/// 12 over the finished run; see the module doc.
pub(super) fn check_refills(
    storage: &StorageModel,
    acks: &[(ClientTag, Outcome, Instant)],
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    for (key, versions) in storage.history() {
        if !is_log(ctx.ns, key) {
            continue;
        }
        for bytes in versions.iter().skip(1) {
            check_refill(key, bytes, &versions[0])?;
            if *bytes == versions[0] {
                // The segment that was history there, put again (see the module doc).
                continue;
            }
            let Some((put, actor)) = trace.iter().zip(ctx.trace_actors).find(|(e, _)| {
                matches!(&e.req, StorageRequest::PutIfAbsent { key: k, bytes: b }
                    if k == key && b == bytes)
            }) else {
                return fail(12, format!("{} landed again with no put", key.as_str()));
            };
            let Actor::Owner(owner) = *actor else {
                return fail(12, format!("a compactor put {}", key.as_str()));
            };
            check_refiller(key, put, owner, acks, trace, ctx)?;
        }
    }
    Ok(())
}

/// 12's second half: `owner`, whose `put` landed a fence in a hole at `key`, acks nothing
/// definitive and puts no batch until its next put at another log slot, which must be a fence.
fn check_refiller(
    key: &Key,
    put: &TraceEvent,
    owner: usize,
    acks: &[(ClientTag, Outcome, Instant)],
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    let next = trace
        .iter()
        .zip(ctx.trace_actors)
        .filter(|(e, a)| **a == Actor::Owner(owner) && e.start > put.start)
        .filter_map(|(e, _)| match &e.req {
            StorageRequest::PutIfAbsent { key: k, bytes } if is_log(ctx.ns, k) && k != key => {
                Some((e.start, k, bytes))
            }
            _ => None,
        })
        .min_by_key(|(start, _, _)| *start);
    if let Some((_, k, bytes)) = next {
        if decode_segment(bytes).map_or(true, |s| !s.entries.is_empty()) {
            return fail(
                12,
                format!(
                    "owner slot {owner} put a batch at {} after its fence landed in the hole at {}",
                    k.as_str(),
                    key.as_str()
                ),
            );
        }
    }
    let until = next.map(|(start, _, _)| start);
    for (i, (tag, outcome, at)) in acks.iter().enumerate() {
        let definitive = matches!(
            outcome,
            Outcome::Committed { .. } | Outcome::Conflict { .. } | Outcome::Expired
        );
        if ctx.ack_owners[i] == owner
            && definitive
            && *at >= put.start
            && until.is_none_or(|u| *at < u)
        {
            return fail(
                12,
                format!(
                    "owner slot {owner} acked tag {} {outcome:?} at {}us after its fence \
                     landed in the hole at {}, before restarting",
                    tag.0,
                    at.0,
                    key.as_str()
                ),
            );
        }
    }
    Ok(())
}

/// The log slots that start an epoch in the history: slot 1 and each slot whose epoch is above
/// every epoch before it.
fn kept_fences(
    storage: &StorageModel,
    ns: &Namespace,
) -> Result<BTreeSet<u64>, InvariantViolation> {
    let mut kept = BTreeSet::new();
    let mut max_epoch = None;
    for (seg, _) in read_log(storage, ns)? {
        let (slot, epoch) = (seg.header.segment.0, seg.header.epoch);
        if slot == 1 || max_epoch.is_none_or(|m| epoch > m) {
            kept.insert(slot);
        }
        max_epoch = max_epoch.max(Some(epoch));
    }
    Ok(kept)
}

/// 13: no delete that may have taken effect removed a kept fence.
pub(super) fn check_kept_fences(
    storage: &StorageModel,
    trace: &[TraceEvent],
    ns: &Namespace,
) -> Result<(), InvariantViolation> {
    let kept = kept_fences(storage, ns)?;
    for e in trace {
        let Some(key) = delete_may_have_landed(e).filter(|k| is_log(ns, k)) else {
            continue;
        };
        if keys::parse_number(key).is_some_and(|s| kept.contains(&s)) {
            return fail(
                13,
                format!(
                    "{} starts an epoch (a kept fence) and was deleted at {}us",
                    key.as_str(),
                    e.start.0
                ),
            );
        }
    }
    Ok(())
}

/// 15: every log slot or blob a delete may have removed was below a summary-witnessed floor
/// of the deleting compactor: at least `keep` (its `keep_checkpoints`) checkpoints whose
/// object and summary had both landed before the delete started, each strictly above a log
/// slot, or at or above a blob's slot (GC deletes blobs keyed at or below the floor, log slots
/// only below it). A delete by an owner, or by a compactor without log retention, fails.
pub(super) fn check_deletes_witnessed(
    storage: &StorageModel,
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    let ns = ctx.ns;
    // When each checkpoint and summary first landed, by (segment, last_seq).
    let first_landed = |parse: fn(&Key) -> Option<(SegNo, Seq)>| {
        let mut first: BTreeMap<(SegNo, Seq), Instant> = BTreeMap::new();
        for (key, times) in storage.landed_at() {
            if let (Some(id), Some(t)) = (parse(key), times.first()) {
                let e = first.entry(id).or_insert(*t);
                *e = (*e).min(*t);
            }
        }
        first
    };
    let ckpts = first_landed(keys::parse_ckpt);
    let sums = first_landed(keys::parse_sum);
    let blob_prefix = keys::blob_prefix(ns);
    for (e, actor) in trace.iter().zip(ctx.trace_actors) {
        let Some(key) = delete_may_have_landed(e) else {
            continue;
        };
        // The lowest checkpoint segment that may witness the delete.
        let lowest = if is_log(ns, key) {
            keys::parse_number(key).map(|s| s + 1)
        } else if key.as_str().starts_with(blob_prefix.as_str()) {
            keys::parse_blob(key).map(|(s, _)| s.0)
        } else {
            continue;
        };
        let Some(lowest) = lowest else {
            continue;
        };
        let keep = match actor {
            Actor::Compactor(c) => ctx.compactor_keep.get(*c).copied().unwrap_or(0),
            other => return fail(15, format!("{other:?} deleted {}", key.as_str())),
        };
        if keep == 0 {
            return fail(
                15,
                format!(
                    "{} was deleted by a compactor without log retention",
                    key.as_str()
                ),
            );
        }
        let witnesses = ckpts
            .iter()
            .filter(|(id, landed)| {
                id.0 .0 >= lowest
                    && **landed < e.start
                    && sums.get(*id).is_some_and(|s| *s < e.start)
            })
            .count();
        if witnesses < keep as usize {
            return fail(
                15,
                format!(
                    "{} was deleted at {}us with {witnesses} summarised checkpoint(s) landed \
                     at or above segment {lowest}; its compactor keeps {keep}",
                    key.as_str(),
                    e.start.0
                ),
            );
        }
    }
    Ok(())
}

/// 14; see the module doc. `model` is the checker's final state, which invariant 5 has
/// compared with the final owner's index.
pub(super) fn check_live_resolves(
    storage: &StorageModel,
    ctx: &RunContext,
    model: &Model,
) -> Result<(), InvariantViolation> {
    let ns = ctx.ns;
    check_entries(storage, ns, "the final state", &model.entries)?;
    let floor = ctx
        .compactor_notices
        .iter()
        .filter_map(|(_, n)| match n {
            Notice::GcPass { floor, .. } => Some(*floor),
            _ => None,
        })
        .chain(ctx.gc_floors_cut_short.iter().copied())
        .max()
        .unwrap_or(SegNo(0));
    let ckpt_prefix = keys::ckpt_prefix(ns);
    for (key, bytes) in storage.objects() {
        if !key.as_str().starts_with(ckpt_prefix.as_str()) {
            continue;
        }
        let Some((segment, last_seq)) = keys::parse_ckpt(key).filter(|(s, _)| *s >= floor) else {
            continue;
        };
        let eligible = storage
            .objects()
            .get(&keys::sum(ns, segment, last_seq))
            .and_then(|b| decode_summary(b).ok())
            .is_some_and(|s| s.checkpoint_sha256 == segment_hash(bytes));
        if !eligible {
            continue;
        }
        let Ok(ck) = decode_checkpoint(bytes) else {
            return fail(
                14,
                format!("{} is eligible but does not decode", key.as_str()),
            );
        };
        check_entries(storage, ns, key.as_str(), &ck.entries)?;
    }
    Ok(())
}

/// Every live entry of `entries` (of `what`) resolves to a stored object with matching bytes.
fn check_entries(
    storage: &StorageModel,
    ns: &Namespace,
    what: &str,
    entries: &BTreeMap<Path, Entry>,
) -> Result<(), InvariantViolation> {
    for (path, e) in entries {
        let (key, ok) = match &e.location {
            Location::Tombstone => continue,
            Location::Inline {
                segment,
                range,
                crc32c,
            } => {
                let key = keys::log(ns, *segment);
                let ok = storage
                    .objects()
                    .get(&key)
                    .and_then(|b| b.get(range.start as usize..range.end as usize))
                    .is_some_and(|b| crc32c::crc32c(b) == *crc32c);
                (key, ok)
            }
            Location::Blob { segment, hash } => {
                let key = keys::blob(ns, *segment, hash);
                let ok = storage
                    .objects()
                    .get(&key)
                    .is_some_and(|b| segment_hash(b) == *hash);
                (key, ok)
            }
        };
        if !ok {
            return fail(
                14,
                format!(
                    "{what}: {} (version {}) does not resolve: {} is missing or does not match",
                    path.as_str(),
                    e.version.0,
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
    use cambiumdb_core::encoding::encode_segment;
    use cambiumdb_core::types::{
        Epoch, InstanceId, Metadata, OpId, Segment, SegmentHeader, WriterToken,
    };

    /// An empty segment (a fence) of `epoch` at `slot`.
    fn fence(slot: u64, epoch: u64) -> Bytes {
        encode_segment(&Segment {
            header: SegmentHeader {
                namespace: namespace(),
                segment: SegNo(slot),
                epoch: Epoch(epoch),
                writer: WriterToken {
                    instance: InstanceId([epoch as u8; 16]),
                    batch: 0,
                },
                first_seq: Seq(1),
                last_seq: Seq(0),
                prev_hash: [0; 32],
                expiry_cutoff_ms: 0,
            },
            entries: Vec::new(),
        })
    }

    fn put(key: Key, bytes: Bytes) -> StorageRequest {
        StorageRequest::PutIfAbsent { key, bytes }
    }

    fn del(key: Key) -> StorageRequest {
        StorageRequest::Delete { key }
    }

    fn log(n: u64) -> Key {
        keys::log(&namespace(), SegNo(n))
    }

    /// A model that has run `calls` in order, ten ticks apart, each by its actor.
    fn run(calls: Vec<(Actor, StorageRequest)>) -> (StorageModel, Vec<Actor>) {
        let mut storage = StorageModel::new(LatencyProfile::s3_standard(), FaultRates::none());
        let mut actors = Vec::new();
        for (i, (actor, req)) in calls.into_iter().enumerate() {
            let t = 10 * i as u64;
            storage.complete(req, Fault::None, Instant(t), Instant(t + 1));
            actors.push(actor);
        }
        (storage, actors)
    }

    /// Runs `f` with a context naming `actors`, `acks` by `ack_owners` and compactor slot 0
    /// keeping `keep`.
    fn with_ctx<T>(
        actors: &[Actor],
        ack_owners: &[usize],
        keep: u32,
        f: impl FnOnce(&RunContext) -> T,
    ) -> T {
        let ns = namespace();
        let slot_outcome = |_: usize, _: &OpId| None;
        let ctx = RunContext {
            ns: &ns,
            submissions: &BTreeMap::new(),
            ack_owners,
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
            notices: &[],
            notice_times: &[],
            close_slots: &[],
            reads: &[],
            damage: None,
            final_slot: 0,
            final_start: Instant(0),
        };
        f(&ctx)
    }

    const O: Actor = Actor::Owner(0);
    const C: Actor = Actor::Compactor(0);

    #[test]
    fn only_an_empty_fence_may_fill_a_hole() {
        let first = Bytes::from_static(b"history");
        check_refill(&log(2), &fence(2, 3), &first).expect("a fence");
        check_refill(&log(2), &first, &first).expect("history again");
        let v = check_refill(&log(2), &Bytes::from_static(b"junk"), &first).unwrap_err();
        assert_eq!(v.id, 12, "{}", v.detail);
    }

    #[test]
    fn an_owner_acking_after_its_fence_filled_a_hole_is_12() {
        // log/2 lands, GC deletes it, owner 0 fences into the hole at 20 ticks, then fences
        // again at log/5 (its restart) at 30 ticks.
        let (storage, actors) = run(vec![
            (Actor::Owner(1), put(log(2), fence(2, 1))),
            (C, del(log(2))),
            (O, put(log(2), fence(2, 2))),
            (O, put(log(5), fence(5, 2))),
        ]);
        let ack = |at: u64| {
            vec![(
                ClientTag(0),
                Outcome::Committed { seq: Seq(1) },
                Instant(at),
            )]
        };
        let check = |at: u64| {
            with_ctx(&actors, &[0], 1, |ctx| {
                check_refills(&storage, &ack(at), storage.trace(), ctx)
            })
        };
        check(5).expect("an ack before the fence filled the hole");
        check(35).expect("an ack after the restart's fence");
        let v = check(25).expect_err("an ack between the two");
        assert_eq!(v.id, 12, "{}", v.detail);
    }

    #[test]
    fn deleting_a_kept_fence_is_13() {
        // Epoch 1 starts at log/1, epoch 2 at log/2; log/3 is epoch 2 again, not a start.
        let base = vec![
            (O, put(log(1), fence(1, 1))),
            (O, put(log(2), fence(2, 2))),
            (O, put(log(3), fence(3, 2))),
        ];
        let mut ok = base.clone();
        ok.push((C, del(log(3))));
        let (storage, _) = run(ok);
        check_kept_fences(&storage, storage.trace(), &namespace()).expect("not a kept fence");
        let mut bad = base;
        bad.push((C, del(log(2))));
        let (storage, _) = run(bad);
        let v = check_kept_fences(&storage, storage.trace(), &namespace()).unwrap_err();
        assert_eq!(v.id, 13, "{}", v.detail);
    }

    #[test]
    fn a_log_delete_needs_keep_summarised_checkpoints_above_it() {
        let ns = namespace();
        let ckpt = |n| put(keys::ckpt(&ns, SegNo(n), Seq(n)), Bytes::from_static(b"c"));
        let sum = |n| put(keys::sum(&ns, SegNo(n), Seq(n)), Bytes::from_static(b"s"));
        let logs = || {
            (1..=4)
                .map(|n| (O, put(log(n), fence(n, 1))))
                .collect::<Vec<_>>()
        };
        let verdict = |tail: Vec<(Actor, StorageRequest)>, keep| {
            let mut calls = logs();
            calls.extend(tail);
            let (storage, actors) = run(calls);
            with_ctx(&actors, &[], keep, |ctx| {
                check_deletes_witnessed(&storage, storage.trace(), ctx)
            })
        };
        let witnessed = vec![(C, ckpt(3)), (C, sum(3)), (C, del(log(2)))];
        verdict(witnessed.clone(), 1).expect("below a summarised checkpoint");
        for (tail, keep) in [
            // The compactor keeps 2, and one checkpoint is above.
            (witnessed, 2),
            // The floor's own slot.
            (vec![(C, ckpt(3)), (C, sum(3)), (C, del(log(3)))], 1),
            // No summary yet.
            (vec![(C, ckpt(3)), (C, del(log(2))), (C, sum(3))], 1),
            // An owner never deletes.
            (vec![(C, ckpt(3)), (C, sum(3)), (O, del(log(2)))], 1),
            // A compactor without log retention never deletes history.
            (vec![(C, ckpt(3)), (C, sum(3)), (C, del(log(2)))], 0),
            // A blob keyed above the only summarised checkpoint.
            (vec![(C, ckpt(3)), (C, sum(3)), (C, del(blob(4)))], 1),
        ] {
            let v = verdict(tail, keep).expect_err("not witnessed");
            assert_eq!(v.id, 15, "{}", v.detail);
        }
        // A blob keyed at the floor's own slot may go (blobs at or below the floor).
        verdict(vec![(C, ckpt(3)), (C, sum(3)), (C, del(blob(3)))], 1).expect("witnessed");
    }

    fn blob(n: u64) -> Key {
        keys::blob(&namespace(), SegNo(n), &[7; 32])
    }

    #[test]
    fn a_live_value_that_does_not_resolve_is_14() {
        let ns = namespace();
        let (storage, _) = run(vec![(O, put(log(1), Bytes::from_static(b"0123456789")))]);
        let entry = |segment, range: std::ops::Range<u32>, crc| Entry {
            version: Seq(1),
            location: Location::Inline {
                segment: SegNo(segment),
                range,
                crc32c: crc,
            },
            metadata: Metadata::new(),
            size: 4,
        };
        let path = Path::new("p/a").expect("a valid path");
        let crc = crc32c::crc32c(b"2345");
        let one = |e| BTreeMap::from([(path.clone(), e)]);
        check_entries(&storage, &ns, "t", &one(entry(1, 2..6, crc))).expect("resolves");
        for e in [entry(2, 2..6, crc), entry(1, 3..7, crc)] {
            let v = check_entries(&storage, &ns, "t", &one(e)).unwrap_err();
            assert_eq!(v.id, 14, "{}", v.detail);
        }
    }
}
