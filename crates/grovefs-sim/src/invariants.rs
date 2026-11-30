//! Spec section 5.7's invariants, checked on a finished run.
//!
//! The checker reads the log straight out of the storage model and judges it against what the
//! clients submitted and were told. Checks run in this order, so a planted bug is reported
//! under the most specific invariant: 10 (the storage trace), owner closes, 2 (log shape), 8
//! (epochs), 7 (exactly-once), 1 (acks agree with the log), 3, 4 and 6 (a replay of the log
//! against a model of committed state), 9 (every `Unknown` resolves) and 5 (recovery).
use crate::storage_model::StorageModel;
use grovefs_core::conformance::{self, TraceEvent};
use grovefs_core::encoding::{decode_checkpoint, decode_segment, segment_hash};
use grovefs_core::index::Index;
use grovefs_core::keys;
use grovefs_core::owner::CloseReason;
use grovefs_core::types::{
    ClientTag, Content, Epoch, FailedRequirement, InstanceId, Instant, LogStatus, LoggedUpdate,
    Namespace, Op, OpId, Outcome, Path, Requirement, Segment, Seq, Update,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvariantViolation {
    /// The invariant's number in spec section 5.7.
    pub id: u8,
    pub detail: String,
}

fn fail<T>(id: u8, detail: String) -> Result<T, InvariantViolation> {
    Err(InvariantViolation { id, detail })
}

/// What the run looked like beyond the store, acks and trace.
pub struct RunContext<'a> {
    pub ns: &'a Namespace,
    /// Every submission, by tag, including resubmissions.
    pub submissions: &'a BTreeMap<ClientTag, Op>,
    /// The owner slot that emitted each ack, parallel to `acks`.
    pub ack_owners: &'a [usize],
    /// Each owner slot's instance id, by slot.
    pub instances: &'a [InstanceId],
    /// Submissions that never got an ack (their owner crashed, or none was live).
    pub lost: &'a [ClientTag],
    /// Every owner's committed state: the crashed ones as they died, and the rest at the end.
    pub owner_indexes: Vec<&'a Index>,
    /// The owner started on the finished log: its phase and index, and its `outcome()`.
    pub final_owner: Option<FinalOwner<'a>>,
    pub hit_step_cap: bool,
}

pub struct FinalOwner<'a> {
    pub phase: &'static str,
    pub index: &'a Index,
    pub outcome: &'a dyn Fn(&OpId) -> Option<Outcome>,
}

/// The log's segments 1..=n with their SHA-256, decoded. A missing slot below an existing one,
/// or an undecodable segment, is a violation of invariant 2.
pub fn read_log(
    storage: &StorageModel,
    ns: &Namespace,
) -> Result<Vec<(Segment, [u8; 32])>, InvariantViolation> {
    let prefix = keys::log_prefix(ns);
    let slots: Vec<u64> = storage
        .objects()
        .keys()
        .filter(|k| k.as_str().starts_with(prefix.as_str()))
        .filter_map(keys::parse_number)
        .collect();
    let mut log = Vec::with_capacity(slots.len());
    for (i, &slot) in slots.iter().enumerate() {
        if slot != i as u64 + 1 {
            return fail(
                2,
                format!("log slot {} is missing below slot {slot}", i + 1),
            );
        }
        let bytes = &storage.objects()[&keys::log(ns, grovefs_core::types::SegNo(slot))];
        let seg = decode_segment(bytes).map_err(|e| InvariantViolation {
            id: 2,
            detail: format!("log slot {slot} does not decode: {}", e.reason),
        })?;
        log.push((seg, segment_hash(bytes)));
    }
    Ok(log)
}

/// Checks invariants 1-10 on a finished run. See the module doc for the order.
pub fn check_invariants(
    storage: &StorageModel,
    acks: &[(ClientTag, Outcome, Instant)],
    closed: &[CloseReason],
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    // 10: the storage model honoured the conformance properties.
    if let Err(v) = conformance::check(trace) {
        return fail(
            10,
            format!("conformance property {}: {}", v.property, v.detail),
        );
    }
    // Honest storage never corrupts the log and never fails permanently.
    for c in closed {
        match c {
            CloseReason::Fenced => {}
            CloseReason::Corrupt(m) => return fail(2, format!("an owner closed Corrupt: {m}")),
            CloseReason::StoragePermanent(m) => {
                return fail(10, format!("an owner closed StoragePermanent: {m}"))
            }
        }
    }
    let log = read_log(storage, ctx.ns)?;
    check_shape(ctx.ns, &log)?;
    check_epochs(&log)?;
    let in_log = check_exactly_once(&log)?;
    let ops = ops_by_id(ctx.submissions)?;
    check_acks(acks, ctx, &in_log)?;
    check_against_model(storage, ctx.ns, &log, &ops)?;
    check_resolution(acks, ctx, &in_log)?;
    check_recovery(storage, ctx, &log)
}

/// 2: slots are contiguous (`read_log`), each header names its slot and namespace, seqs are
/// contiguous over committed entries, and every `prev_hash` is the previous segment's hash.
fn check_shape(ns: &Namespace, log: &[(Segment, [u8; 32])]) -> Result<(), InvariantViolation> {
    let mut prev_hash = [0u8; 32];
    let mut last_seq = 0u64;
    for (i, (seg, hash)) in log.iter().enumerate() {
        let h = &seg.header;
        let slot = i as u64 + 1;
        if h.segment.0 != slot || h.namespace != *ns {
            return fail(
                2,
                format!(
                    "slot {slot} holds segment {} of {:?}",
                    h.segment.0, h.namespace
                ),
            );
        }
        if h.prev_hash != prev_hash {
            return fail(2, format!("slot {slot}: prev_hash breaks the chain"));
        }
        if h.first_seq.0 != last_seq + 1 {
            return fail(
                2,
                format!(
                    "slot {slot} starts at seq {} after seq {last_seq}",
                    h.first_seq.0
                ),
            );
        }
        let mut next = h.first_seq.0;
        for e in &seg.entries {
            if let LogStatus::Committed { seq } = e.status {
                if seq.0 != next {
                    return fail(
                        2,
                        format!("slot {slot}: committed seq {} where {next} expected", seq.0),
                    );
                }
                next += 1;
            }
        }
        if h.last_seq.0 + 1 != next {
            return fail(
                2,
                format!(
                    "slot {slot}: last_seq {} but entries end at {}",
                    h.last_seq.0,
                    next - 1
                ),
            );
        }
        last_seq = h.last_seq.0;
        prev_hash = *hash;
    }
    Ok(())
}

/// 8: after a fence for epoch e, no segment of an epoch below e follows. Also: epochs never
/// decrease along the log, and an epoch's batches come only after that epoch's fence.
fn check_epochs(log: &[(Segment, [u8; 32])]) -> Result<(), InvariantViolation> {
    let mut highest_fence = Epoch(0);
    let mut fenced: BTreeSet<Epoch> = BTreeSet::new();
    let mut prev = Epoch(0);
    for (seg, _) in log {
        let h = &seg.header;
        let slot = h.segment.0;
        if h.epoch < highest_fence {
            return fail(
                8,
                format!(
                    "slot {slot} has epoch {} after the fence of epoch {}",
                    h.epoch.0, highest_fence.0
                ),
            );
        }
        if h.epoch < prev {
            return fail(
                8,
                format!("slot {slot}: epoch {} follows epoch {}", h.epoch.0, prev.0),
            );
        }
        if seg.entries.is_empty() {
            highest_fence = h.epoch;
            fenced.insert(h.epoch);
        } else if !fenced.contains(&h.epoch) {
            return fail(
                8,
                format!(
                    "slot {slot}: a batch of epoch {} before its fence",
                    h.epoch.0
                ),
            );
        }
        prev = h.epoch;
    }
    Ok(())
}

/// Where an op landed in the log: its slot, its writer and its status.
struct Logged {
    slot: u64,
    writer: InstanceId,
    status: LogStatus,
}

/// 7: no `op_id` is logged twice, committed or rejected.
fn check_exactly_once(
    log: &[(Segment, [u8; 32])],
) -> Result<BTreeMap<OpId, Logged>, InvariantViolation> {
    let mut in_log: BTreeMap<OpId, Logged> = BTreeMap::new();
    for (seg, _) in log {
        let slot = seg.header.segment.0;
        for e in &seg.entries {
            if let Some(first) = in_log.get(&e.op_id) {
                return fail(
                    7,
                    format!(
                        "op {} logged at slot {} and again at slot {slot}",
                        hex(&e.op_id.0),
                        first.slot
                    ),
                );
            }
            in_log.insert(
                e.op_id,
                Logged {
                    slot,
                    writer: seg.header.writer.instance,
                    status: e.status.clone(),
                },
            );
        }
    }
    Ok(in_log)
}

/// Resubmissions reuse an `op_id`, so they must carry the identical op.
fn ops_by_id(subs: &BTreeMap<ClientTag, Op>) -> Result<BTreeMap<OpId, &Op>, InvariantViolation> {
    let mut ops: BTreeMap<OpId, &Op> = BTreeMap::new();
    for op in subs.values() {
        if let Some(prev) = ops.insert(op.op_id, op) {
            if prev != op {
                return fail(
                    7,
                    format!("two different ops share op_id {}", hex(&op.op_id.0)),
                );
            }
        }
    }
    Ok(ops)
}

/// 1: every `Committed{seq}` ack is in the log exactly once (7), at `seq`; every `Conflict`
/// ack is logged as rejected with the same record; and a `NotCommitted` ack is true of the
/// owner that sent it: none of that owner's segments holds the op.
fn check_acks(
    acks: &[(ClientTag, Outcome, Instant)],
    ctx: &RunContext,
    in_log: &BTreeMap<OpId, Logged>,
) -> Result<(), InvariantViolation> {
    for (i, (tag, outcome, at)) in acks.iter().enumerate() {
        let op_id = ctx.submissions[tag].op_id;
        let logged = in_log.get(&op_id);
        let id = hex(&op_id.0);
        match outcome {
            Outcome::Committed { seq } => match logged.map(|l| &l.status) {
                Some(LogStatus::Committed { seq: s }) if s == seq => {}
                other => {
                    return fail(
                        1,
                        format!(
                            "tag {} (op {id}) acked Committed{{{}}} at {}us, but the log has {:?}",
                            tag.0, seq.0, at.0, other
                        ),
                    )
                }
            },
            Outcome::Conflict { record } => match logged.map(|l| &l.status) {
                Some(LogStatus::Rejected { record: r }) if r == record => {}
                other => {
                    return fail(
                        1,
                        format!(
                            "tag {} (op {id}) acked Conflict at {}us, but the log has {:?}",
                            tag.0, at.0, other
                        ),
                    )
                }
            },
            Outcome::NotCommitted => {
                let me = ctx.instances[ctx.ack_owners[i]];
                if let Some(l) = logged.filter(|l| l.writer == me) {
                    return fail(
                        1,
                        format!(
                            "tag {} (op {id}) acked NotCommitted at {}us by the owner whose \
                             slot {} logged it",
                            tag.0, at.0, l.slot
                        ),
                    );
                }
            }
            Outcome::Unknown => {}
        }
    }
    Ok(())
}

/// 3, 4 and 6: replays the log against a model of committed state (path to version and
/// liveness). A committed entry must be a submitted op whose requirements all held there and
/// whose updates are logged faithfully, blobs included (3); a rejected entry must list exactly
/// the requirements that were false there, with the state they saw (4); and each path's
/// version only grows (6).
fn check_against_model(
    storage: &StorageModel,
    ns: &Namespace,
    log: &[(Segment, [u8; 32])],
    ops: &BTreeMap<OpId, &Op>,
) -> Result<(), InvariantViolation> {
    let mut state: BTreeMap<Path, (Seq, bool)> = BTreeMap::new();
    for (seg, _) in log {
        let slot = seg.header.segment.0;
        for e in &seg.entries {
            let id = hex(&e.op_id.0);
            let Some(op) = ops.get(&e.op_id) else {
                return fail(3, format!("slot {slot}: op {id} was never submitted"));
            };
            if e.origin != op.origin || e.reads != op.reads {
                return fail(3, format!("slot {slot}: op {id}'s origin or reads differ"));
            }
            let failed: Vec<_> = op
                .requirements
                .iter()
                .filter_map(|(p, r)| {
                    let (v, live) = state.get(p).copied().unwrap_or((Seq(0), false));
                    (!holds(r, v, live)).then(|| FailedRequirement {
                        path: p.clone(),
                        required: *r,
                        actual: v,
                        actual_live: live,
                    })
                })
                .collect();
            match &e.status {
                LogStatus::Committed { seq } => {
                    if let Some(f) = failed.first() {
                        return fail(
                            3,
                            format!(
                                "slot {slot}: op {id} committed at seq {} although {:?} on {} \
                                 was false (version {}, live {})",
                                seq.0,
                                f.required,
                                f.path.as_str(),
                                f.actual.0,
                                f.actual_live
                            ),
                        );
                    }
                    check_updates(storage, ns, slot, op, &e.updates)?;
                    for (p, u) in &e.updates {
                        let old = state.get(p).map_or(Seq(0), |s| s.0);
                        if *seq <= old {
                            return fail(
                                6,
                                format!(
                                    "slot {slot}: {} goes from version {} to {}",
                                    p.as_str(),
                                    old.0,
                                    seq.0
                                ),
                            );
                        }
                        state.insert(p.clone(), (*seq, matches!(u, LoggedUpdate::Put { .. })));
                    }
                }
                LogStatus::Rejected { record } => {
                    if failed.is_empty() || record.failed != failed {
                        return fail(
                            4,
                            format!(
                                "slot {slot}: op {id} rejected with {:?}, but the failed \
                                 requirements there were {:?}",
                                record.failed, failed
                            ),
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

fn check_updates(
    storage: &StorageModel,
    ns: &Namespace,
    slot: u64,
    op: &Op,
    logged: &BTreeMap<Path, LoggedUpdate>,
) -> Result<(), InvariantViolation> {
    let id = hex(&op.op_id.0);
    let bad = |what: &str| fail(3, format!("slot {slot}: op {id}: {what}"));
    if logged.len() != op.updates.len() {
        return bad("logged paths differ from the submitted ones");
    }
    for (p, u) in &op.updates {
        match (u, logged.get(p)) {
            (Update::Delete, Some(LoggedUpdate::Delete)) => {}
            (
                Update::Put { content, metadata },
                Some(LoggedUpdate::Put {
                    content: c,
                    metadata: m,
                }),
            ) => {
                if m != metadata {
                    return bad("metadata differs");
                }
                match c {
                    Content::Inline { bytes, .. } => {
                        if bytes != content {
                            return bad("inline content differs");
                        }
                    }
                    Content::Blob { hash, size } => {
                        if *hash != segment_hash(content) || *size != content.len() as u64 {
                            return bad("blob reference does not match the content");
                        }
                        if storage.objects().get(&keys::blob(ns, hash)) != Some(content) {
                            return bad("blob object missing or different");
                        }
                    }
                }
            }
            _ => return bad(&format!("update of {} differs", p.as_str())),
        }
    }
    Ok(())
}

/// 9: every op resolves. Each submitted `op_id` got a definitive ack (`Committed` or
/// `Conflict`, which 1 matched to the log), and for every op ever acked `Unknown` or lost to a
/// crash, the final owner's `outcome()` reports the log's truth.
fn check_resolution(
    acks: &[(ClientTag, Outcome, Instant)],
    ctx: &RunContext,
    in_log: &BTreeMap<OpId, Logged>,
) -> Result<(), InvariantViolation> {
    if ctx.hit_step_cap {
        return fail(9, "the run hit its step cap".into());
    }
    let mut resolved: BTreeSet<OpId> = BTreeSet::new();
    let mut doubtful: BTreeSet<OpId> = BTreeSet::new();
    for (tag, outcome, _) in acks {
        let op_id = ctx.submissions[tag].op_id;
        match outcome {
            Outcome::Committed { .. } | Outcome::Conflict { .. } => {
                resolved.insert(op_id);
            }
            Outcome::Unknown => {
                doubtful.insert(op_id);
            }
            Outcome::NotCommitted => {}
        }
    }
    for tag in ctx.lost {
        doubtful.insert(ctx.submissions[tag].op_id);
    }
    for (tag, op) in ctx.submissions {
        if !resolved.contains(&op.op_id) {
            return fail(
                9,
                format!(
                    "op {} (first seen as tag {}) never got a definitive ack",
                    hex(&op.op_id.0),
                    tag.0
                ),
            );
        }
    }
    let Some(f) = &ctx.final_owner else {
        return fail(9, "no final owner to resolve outcomes".into());
    };
    for op_id in &doubtful {
        let truth = in_log.get(op_id).map(|l| match &l.status {
            LogStatus::Committed { seq } => Outcome::Committed { seq: *seq },
            LogStatus::Rejected { record } => Outcome::Conflict {
                record: record.clone(),
            },
        });
        let said = (f.outcome)(op_id);
        if said != truth {
            return fail(
                9,
                format!(
                    "op {}: final outcome() is {:?}, the log says {:?}",
                    hex(&op_id.0),
                    said,
                    truth
                ),
            );
        }
    }
    Ok(())
}

/// 5: recovery reproduces committed state exactly. Every owner's index (crashed ones as they
/// died) equals a replay from scratch of the log up to its last segment; so does every
/// checkpoint in the store; and an owner started on the finished log serves exactly its replay.
fn check_recovery(
    storage: &StorageModel,
    ctx: &RunContext,
    log: &[(Segment, [u8; 32])],
) -> Result<(), InvariantViolation> {
    let ns = ctx.ns;
    let ckpt_prefix = keys::ckpt_prefix(ns);
    let mut checkpoints = Vec::new();
    for (key, bytes) in storage.objects() {
        if !key.as_str().starts_with(ckpt_prefix.as_str()) {
            continue;
        }
        let ck = decode_checkpoint(bytes).map_err(|e| InvariantViolation {
            id: 5,
            detail: format!("{} does not decode: {}", key.as_str(), e.reason),
        })?;
        if keys::parse_number(key) != Some(ck.segment.0) || ck.namespace != *ns {
            return fail(
                5,
                format!("{} names segment {}", key.as_str(), ck.segment.0),
            );
        }
        checkpoints.push(ck);
    }
    let last = log.len() as u64;
    // Everything to compare against the replay prefix ending at a given segment.
    let mut wanted: BTreeMap<u64, Vec<(String, Index)>> = BTreeMap::new();
    for (i, idx) in ctx.owner_indexes.iter().enumerate() {
        wanted
            .entry(idx.last_segment().0)
            .or_default()
            .push((format!("owner index #{i}"), (*idx).clone()));
    }
    for ck in &checkpoints {
        wanted.entry(ck.segment.0).or_default().push((
            format!("checkpoint {}", ck.segment.0),
            Index::from_checkpoint(ck),
        ));
    }
    match &ctx.final_owner {
        Some(f) if f.phase == "serving" && f.index.last_segment().0 == last => {
            wanted
                .entry(last)
                .or_default()
                .push(("the final owner".into(), f.index.clone()));
        }
        Some(f) => {
            return fail(
                5,
                format!(
                    "the final owner is {} at segment {}, the log ends at {last}",
                    f.phase,
                    f.index.last_segment().0
                ),
            )
        }
        None => return fail(5, "no final owner".into()),
    }
    if let Some((&beyond, _)) = wanted.range(last + 1..).next() {
        return fail(
            5,
            format!("state at segment {beyond} is beyond the log's end {last}"),
        );
    }
    let mut replayed = Index::empty();
    let compare = |at: u64, replayed: &Index| -> Result<(), InvariantViolation> {
        for (who, idx) in wanted.get(&at).into_iter().flatten() {
            if idx != replayed {
                return fail(
                    5,
                    format!("{who} differs from a replay of the log's first {at} segments"),
                );
            }
        }
        Ok(())
    };
    compare(0, &replayed)?;
    for (seg, hash) in log {
        replayed
            .apply_chained(seg, *hash)
            .map_err(|e| InvariantViolation {
                id: 2,
                detail: format!("replay of slot {}: {}", seg.header.segment.0, e.reason),
            })?;
        compare(seg.header.segment.0, &replayed)?;
    }
    Ok(())
}

/// Spec section 5.3's requirement semantics, written out again here rather than shared with
/// the owner, so a bug there cannot hide from this checker. `version` is 0 for a path never
/// written and a delete's seq for a deleted one.
fn holds(req: &Requirement, version: Seq, live: bool) -> bool {
    match req {
        Requirement::Absent => !live,
        Requirement::Exists => live,
        Requirement::VersionIs(v) => version == *v,
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
