//! Spec section 5.7's invariants, checked as the run goes and again on the finished run.
//!
//! [`LogChecker`] judges the log one segment at a time, against what the clients submitted.
//! It keeps its own model of committed state, built from the log without core's index or
//! replay code. It runs twice:
//!
//! - **Per step**, as the scheduler's [`Monitor`]. Each newly created `log/` object is checked
//!   at once for invariants 2, 7 and 8, its blob references (3) and the model (3, 4, 6). Each
//!   `Committed` or `Conflict` ack is checked against what storage holds at that moment (1),
//!   so an owner that acks before its segment is durable is caught. Each `Expired` ack is
//!   checked against the acking owner's expiry cutoff at that step (11). A log key that a
//!   `Delete` emptied and a put filled again must hold an empty fence (12), which is not
//!   history: the model keeps the segment that first landed there.
//! - **At the end**, over the whole log. The order is chosen so a planted bug is reported under the
//!   most specific invariant: the per-step result, 9 if the run hit its step cap (nothing after it
//!   is meaningful on an unfinished run), 10 (the storage trace), owner 12, 13 and 15 (what log
//!   retention deleted and what landed in the holes; `trim`), owner closes, 2, 8 and 7 (log shape),
//!   1 (acks), 3, 4 and 6 (the model), 14 (every live entry, of the final state and of each
//!   eligible checkpoint at or above the highest floor, resolves to stored bytes that match;
//!   `trim`), 9 (every `Unknown` resolves) and 5 (every owner's and compactor's checkpoint skip is
//!   of a damaged checkpoint, or of one deleted under it, the final owner skips exactly the damaged
//!   ones newest first, every intact checkpoint equals core's replay of the log up to it and every
//!   summary matches its checkpoint (`checkpoint_matches_log`), each compactor lists `ckpt/` right
//!   before each checkpoint put, and every owner's and compactor's index and every checkpoint equal
//!   the model at their segment, thinned ones read from `history`) and 13a (the newest checkpoint
//!   that ever landed is still stored; its id is 13).
//!
//! Compactors write every checkpoint and summary and do all thinning. A compactor that closes
//! fails the run like an owner closing `Corrupt` (2) or `StoragePermanent` (10).
use crate::scheduler::{Actor, Damage, Monitor, ReadRecord};
use crate::storage_model::StorageModel;
use bytes::Bytes;
use cambiumdb_core::conformance::{self, TraceEvent};
use cambiumdb_core::encoding::{decode_checkpoint, decode_segment, segment_hash};
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice};
use cambiumdb_core::storage::Key;
use cambiumdb_core::types::{
    Checkpoint, ClientTag, Content, Entry, Epoch, FailedRequirement, InstanceId, Instant, Location,
    LogStatus, LoggedUpdate, Metadata, Namespace, Op, OpId, Outcome, Path, Requirement, SegNo,
    Segment, Seq, Update, MAX_METADATA_BYTES,
};
use std::collections::{BTreeMap, BTreeSet};

mod checkpoints;
mod markers;
mod trim;

pub use checkpoints::checkpoints_at_start;
use checkpoints::{
    check_checkpoints_match_log, check_list_before_checkpoint_put, check_newest_checkpoint_present,
    check_skip_notices,
};
pub use markers::{damage_boundary, damage_candidates, markers_landed, Needed};
pub use trim::junk_readers;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvariantViolation {
    /// The invariant's number in spec section 5.7.
    pub id: u8,
    pub detail: String,
}

fn fail<T>(id: u8, detail: String) -> Result<T, InvariantViolation> {
    Err(InvariantViolation { id, detail })
}

fn violation(id: u8, detail: String) -> InvariantViolation {
    InvariantViolation { id, detail }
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
    /// Every compactor's resident index: the crashed ones' as they died, and the rest at the
    /// end. A compactor without one (evicted, or never built) adds nothing.
    pub compactor_indexes: Vec<&'a Index>,
    /// Every compactor notice, with the compactor slot that emitted it, in order.
    pub compactor_notices: &'a [(usize, Notice)],
    /// Why each compactor that closed did so.
    pub compactor_closed: &'a [CloseReason],
    /// Who issued each event of the trace, parallel to it.
    pub trace_actors: &'a [Actor],
    /// The floors of GC passes cut short (by a crash) after choosing one; a pass that ended
    /// reported its floor in `compactor_notices`.
    pub gc_floors_cut_short: Vec<SegNo>,
    /// Each compactor slot's `log_retention.keep_checkpoints`, by slot (0 without retention).
    pub compactor_keep: Vec<u32>,
    /// `outcome()` of the machine still in a slot at the end; `None` if the slot crashed.
    pub slot_outcome: &'a dyn Fn(usize, &OpId) -> Option<Option<Outcome>>,
    /// The owner started on the finished log: its phase and index, and its `outcome()`.
    pub final_owner: Option<FinalOwner<'a>>,
    pub hit_step_cap: bool,
    /// What the per-step monitor found, if anything.
    pub per_step: Option<&'a InvariantViolation>,
    /// Every notice, with the owner slot that emitted it, in order.
    pub notices: &'a [(usize, Notice)],
    /// When each of `notices` was emitted, parallel to it.
    pub notice_times: &'a [Instant],
    /// The owner slot of each owner close, parallel to the closes.
    pub close_slots: &'a [usize],
    /// Every read the run's reader actors finished.
    pub reads: &'a [ReadRecord],
    /// What the damage phase did, if it ran. The final owner then opened on a damaged store.
    pub damage: Option<&'a Damage>,
    /// The slot of the owner started on the finished log.
    pub final_slot: usize,
    /// When that owner started. The run was quiescent then, so every trace event starting at
    /// or after it is the final owner's.
    pub final_start: Instant,
}

impl RunContext<'_> {
    /// The damage phase ran and `f`, the final owner, closed after it.
    fn final_closed_by_damage(&self, f: &FinalOwner) -> bool {
        self.damage.is_some() && f.phase == "closed"
    }

    /// Whether the final owner closed after the damage phase.
    fn final_closed(&self) -> bool {
        self.final_owner
            .as_ref()
            .is_some_and(|f| self.final_closed_by_damage(f))
    }
}

pub struct FinalOwner<'a> {
    pub phase: &'static str,
    pub index: &'a Index,
    pub outcome: &'a dyn Fn(&OpId) -> Option<Outcome>,
}

/// The log's slots 1..=n as stored. A missing slot below an existing one is invariant 2. A slot
/// a `Delete` ever removed is read as the first object that landed there (its `history`), so
/// retention does not hide the segment from the checks, unless the store now holds bytes that
/// never landed (a planted `overwrite`), which are read as stored; every other slot is read as
/// stored too.
fn log_objects(
    storage: &StorageModel,
    ns: &Namespace,
) -> Result<Vec<(u64, Bytes)>, InvariantViolation> {
    let prefix = keys::log_prefix(ns);
    let mut log = Vec::new();
    // Keys that landed (history) and keys planted without a request (objects only).
    let all: BTreeSet<&Key> = storage
        .objects()
        .keys()
        .chain(storage.history().keys())
        .collect();
    for key in all {
        if !key.as_str().starts_with(prefix.as_str()) {
            continue;
        }
        let first = storage
            .history()
            .get(key)
            .filter(|_| storage.ever_deleted().contains(key));
        let bytes = match (storage.objects().get(key), first) {
            // Stored bytes that are not the newest landed version were planted: read them.
            (Some(cur), Some(v)) if v.last() != Some(cur) => Some(cur),
            (_, Some(v)) => v.first(),
            (cur, None) => cur,
        };
        let Some(bytes) = bytes else { continue };
        let Some(slot) = keys::parse_number(key) else {
            return fail(2, format!("unparseable log key {}", key.as_str()));
        };
        if slot != log.len() as u64 + 1 {
            return fail(
                2,
                format!("log slot {} is missing below slot {slot}", log.len() + 1),
            );
        }
        log.push((slot, bytes.clone()));
    }
    Ok(log)
}

/// The log's segments 1..=n with their SHA-256, decoded. A missing slot below an existing one,
/// or an undecodable segment, is a violation of invariant 2.
pub fn read_log(
    storage: &StorageModel,
    ns: &Namespace,
) -> Result<Vec<(Segment, [u8; 32])>, InvariantViolation> {
    log_objects(storage, ns)?
        .into_iter()
        .map(|(slot, bytes)| {
            let seg = decode_segment(&bytes).map_err(|e| {
                violation(2, format!("log slot {slot} does not decode: {}", e.reason))
            })?;
            Ok((seg, segment_hash(&bytes)))
        })
        .collect()
}

/// Committed state as the checker models it, built only from the log's entries and the
/// submitted ops: path to entry, op to outcome, and the log position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Model {
    pub entries: BTreeMap<Path, Entry>,
    pub outcomes: BTreeMap<OpId, Outcome>,
    pub last_seq: Seq,
    pub last_segment: SegNo,
    pub last_hash: [u8; 32],
    pub max_epoch: Epoch,
    /// The largest `expiry_cutoff_ms` of any header so far. `outcomes` holds only ids at or
    /// above it.
    pub expiry_cutoff_ms: u64,
    /// Every entry each path ever had, in log order, for [`Model::entries_at`].
    pub versions: BTreeMap<Path, Vec<Entry>>,
}

impl Model {
    fn empty() -> Model {
        Model {
            entries: BTreeMap::new(),
            outcomes: BTreeMap::new(),
            last_seq: Seq(0),
            last_segment: SegNo(0),
            last_hash: [0; 32],
            max_epoch: Epoch(0),
            expiry_cutoff_ms: 0,
            versions: BTreeMap::new(),
        }
    }

    /// The committed state at `seq`: each path's newest entry with a version at or below it.
    pub fn entries_at(&self, seq: Seq) -> BTreeMap<Path, Entry> {
        self.versions
            .iter()
            .filter_map(|(p, v)| {
                v.iter()
                    .rev()
                    .find(|e| e.version <= seq)
                    .map(|e| (p.clone(), e.clone()))
            })
            .collect()
    }

    fn state(&self, p: &Path) -> (Seq, bool) {
        match self.entries.get(p) {
            None => (Seq(0), false),
            Some(e) => (e.version, e.location != Location::Tombstone),
        }
    }

    /// Where `ck` (an owner's index or a stored checkpoint) first differs from the model.
    fn diff(&self, ck: &Checkpoint) -> Option<String> {
        if ck.segment != self.last_segment {
            return Some(format!(
                "segment {} vs {}",
                ck.segment.0, self.last_segment.0
            ));
        }
        if ck.last_seq != self.last_seq {
            return Some(format!("last_seq {} vs {}", ck.last_seq.0, self.last_seq.0));
        }
        if ck.last_hash != self.last_hash {
            return Some("last_hash differs".into());
        }
        if ck.epoch != self.max_epoch {
            return Some(format!("epoch {} vs {}", ck.epoch.0, self.max_epoch.0));
        }
        if ck.expiry_cutoff_ms != self.expiry_cutoff_ms {
            return Some(format!(
                "expiry cutoff {} vs {} modelled",
                ck.expiry_cutoff_ms, self.expiry_cutoff_ms
            ));
        }
        let paths: BTreeSet<&Path> = ck.entries.keys().chain(self.entries.keys()).collect();
        for p in paths {
            let (theirs, ours) = (ck.entries.get(p), self.entries.get(p));
            if theirs != ours {
                return Some(format!(
                    "entry {}: {theirs:?} vs modelled {ours:?}",
                    p.as_str()
                ));
            }
        }
        if ck.outcomes.len() != self.outcomes.len() {
            return Some(format!(
                "{} outcomes vs {} modelled",
                ck.outcomes.len(),
                self.outcomes.len()
            ));
        }
        for (id, o) in &self.outcomes {
            if ck.outcomes.get(id) != Some(o) {
                return Some(format!(
                    "outcome of {}: {:?} vs modelled {o:?}",
                    hex(&id.0),
                    ck.outcomes.get(id)
                ));
            }
        }
        None
    }
}

/// Where an op landed in the log: its slot, its writer and its status.
struct Logged {
    slot: u64,
    writer: InstanceId,
    status: LogStatus,
}

/// Judges the log one segment at a time; see the module doc.
pub struct LogChecker {
    ns: Namespace,
    ops: BTreeMap<OpId, Op>,
    model: Model,
    highest_fence: Epoch,
    fenced: BTreeSet<Epoch>,
    in_log: BTreeMap<OpId, Logged>,
    /// The first 3/4/6 violation, kept aside so the end check can report 1 first.
    model_violation: Option<InvariantViolation>,
    /// When each blob object was created, as seen per step.
    blob_landed: BTreeMap<Key, Instant>,
}

impl LogChecker {
    pub fn new(ns: Namespace) -> LogChecker {
        LogChecker {
            ns,
            ops: BTreeMap::new(),
            model: Model::empty(),
            highest_fence: Epoch(0),
            fenced: BTreeSet::new(),
            in_log: BTreeMap::new(),
            model_violation: None,
            blob_landed: BTreeMap::new(),
        }
    }

    /// Learns a submitted op. Resubmissions reuse an `op_id`, so they must carry the
    /// identical op (7).
    pub fn add_op(&mut self, op: &Op) -> Result<(), InvariantViolation> {
        match self.ops.get(&op.op_id) {
            Some(prev) if prev != op => fail(
                7,
                format!("two different ops share op_id {}", hex(&op.op_id.0)),
            ),
            Some(_) => Ok(()),
            None => {
                self.ops.insert(op.op_id, op.clone());
                Ok(())
            }
        }
    }

    pub fn model(&self) -> &Model {
        &self.model
    }

    /// Takes the segment stored at `slot`, which must be the next one. Returns 2, 7 and 8 at
    /// once; a 3, 4 or 6 problem is kept in `model_violation`. `storage` is consulted for the
    /// blobs the segment references, which must already be stored.
    pub fn push(
        &mut self,
        slot: u64,
        bytes: &Bytes,
        storage: &StorageModel,
    ) -> Result<(), InvariantViolation> {
        if slot != self.model.last_segment.0 + 1 {
            return fail(
                2,
                format!(
                    "log slot {slot} was created while the log ends at {}",
                    self.model.last_segment.0
                ),
            );
        }
        let seg = decode_segment(bytes)
            .map_err(|e| violation(2, format!("log slot {slot} does not decode: {}", e.reason)))?;
        self.check_shape(slot, &seg)?;
        self.check_epoch(slot, &seg)?;
        for e in &seg.entries {
            if let Some(first) = self.in_log.get(&e.op_id) {
                return fail(
                    7,
                    format!(
                        "op {} logged at slot {} and again at slot {slot}",
                        hex(&e.op_id.0),
                        first.slot
                    ),
                );
            }
        }
        for e in &seg.entries {
            self.in_log.insert(
                e.op_id,
                Logged {
                    slot,
                    writer: seg.header.writer.instance,
                    status: e.status.clone(),
                },
            );
        }
        if let Err(v) = self.apply(slot, &seg, bytes, storage) {
            self.model_violation.get_or_insert(v);
        }
        let m = &mut self.model;
        m.last_seq = seg.header.last_seq;
        m.last_segment = SegNo(slot);
        m.last_hash = segment_hash(bytes);
        m.max_epoch = m.max_epoch.max(seg.header.epoch);
        m.expiry_cutoff_ms = m.expiry_cutoff_ms.max(seg.header.expiry_cutoff_ms);
        let cutoff = m.expiry_cutoff_ms;
        m.outcomes.retain(|id, _| id.unix_ms() >= cutoff);
        Ok(())
    }

    /// 2: the header names its slot and namespace, continues the hash chain, and its seqs are
    /// contiguous over committed entries.
    fn check_shape(&self, slot: u64, seg: &Segment) -> Result<(), InvariantViolation> {
        let h = &seg.header;
        if h.segment.0 != slot || h.namespace != self.ns {
            return fail(
                2,
                format!(
                    "slot {slot} holds segment {} of {:?}",
                    h.segment.0, h.namespace
                ),
            );
        }
        if h.prev_hash != self.model.last_hash {
            return fail(2, format!("slot {slot}: prev_hash breaks the chain"));
        }
        let last = self.model.last_seq.0;
        if h.first_seq.0 != last + 1 {
            return fail(
                2,
                format!(
                    "slot {slot} starts at seq {} after seq {last}",
                    h.first_seq.0
                ),
            );
        }
        // Cutoffs only rise along the log, and an entry's id is not below the cutoff in force
        // before its segment: such an op was to be acked `Expired`, not logged.
        let cutoff = self.model.expiry_cutoff_ms;
        if h.expiry_cutoff_ms < cutoff {
            return fail(
                2,
                format!(
                    "slot {slot}: expiry cutoff {} after {cutoff}",
                    h.expiry_cutoff_ms
                ),
            );
        }
        let mut next = h.first_seq.0;
        for e in &seg.entries {
            if e.op_id.unix_ms() < cutoff {
                return fail(
                    2,
                    format!(
                        "slot {slot}: op {} (id time {} ms) logged below the cutoff {cutoff}",
                        hex(&e.op_id.0),
                        e.op_id.unix_ms()
                    ),
                );
            }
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
        Ok(())
    }

    /// 8: after a fence for epoch e, no segment of an epoch below e. Also: epochs never
    /// decrease, and an epoch's batches come only after that epoch's fence.
    fn check_epoch(&mut self, slot: u64, seg: &Segment) -> Result<(), InvariantViolation> {
        let e = seg.header.epoch;
        if e < self.highest_fence {
            return fail(
                8,
                format!(
                    "slot {slot} has epoch {} after the fence of epoch {}",
                    e.0, self.highest_fence.0
                ),
            );
        }
        if e < self.model.max_epoch {
            return fail(
                8,
                format!(
                    "slot {slot}: epoch {} follows epoch {}",
                    e.0, self.model.max_epoch.0
                ),
            );
        }
        if seg.entries.is_empty() {
            self.highest_fence = e;
            self.fenced.insert(e);
        } else if !self.fenced.contains(&e) {
            return fail(
                8,
                format!("slot {slot}: a batch of epoch {} before its fence", e.0),
            );
        }
        Ok(())
    }

    /// 3, 4 and 6 for each entry, updating the model. A committed entry is a valid submitted
    /// op whose requirements all held here and whose updates are logged faithfully (inline
    /// bytes are where the entry says inside this object; blobs are already stored); a
    /// rejected one lists exactly the requirements that were false here; versions only grow.
    fn apply(
        &mut self,
        slot: u64,
        seg: &Segment,
        bytes: &Bytes,
        storage: &StorageModel,
    ) -> Result<(), InvariantViolation> {
        for e in &seg.entries {
            let id = hex(&e.op_id.0);
            let Some(op) = self.ops.get(&e.op_id) else {
                return fail(3, format!("slot {slot}: op {id} was never submitted"));
            };
            if !valid(op) {
                return fail(3, format!("slot {slot}: malformed op {id} was logged"));
            }
            if e.origin != op.origin || e.reads != op.reads {
                return fail(3, format!("slot {slot}: op {id}'s origin or reads differ"));
            }
            let failed: Vec<FailedRequirement> = op
                .requirements
                .iter()
                .filter_map(|(p, r)| {
                    let (v, live) = self.model.state(p);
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
                    let new =
                        modelled_entries(&self.ns, slot, *seq, op, &e.updates, bytes, storage)?;
                    for (p, entry) in new {
                        let old = self.model.entries.get(&p).map_or(Seq(0), |e| e.version);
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
                        self.model
                            .versions
                            .entry(p.clone())
                            .or_default()
                            .push(entry.clone());
                        self.model.entries.insert(p, entry);
                    }
                    self.model
                        .outcomes
                        .insert(e.op_id, Outcome::Committed { seq: *seq });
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
                    self.model.outcomes.insert(
                        e.op_id,
                        Outcome::Conflict {
                            record: record.clone(),
                        },
                    );
                }
            }
        }
        Ok(())
    }

    /// 1: a `Committed{seq}` ack is in the log at `seq` already; a `Conflict` ack is logged as
    /// rejected with the same record already.
    pub fn check_ack(&self, op_id: &OpId, outcome: &Outcome) -> Result<(), InvariantViolation> {
        let logged = self.in_log.get(op_id).map(|l| &l.status);
        let id = hex(&op_id.0);
        match outcome {
            Outcome::Committed { seq } => match logged {
                Some(LogStatus::Committed { seq: s }) if s == seq => Ok(()),
                other => fail(
                    1,
                    format!(
                        "op {id} acked Committed{{{}}}, but the stored log has {other:?}",
                        seq.0
                    ),
                ),
            },
            Outcome::Conflict { record } => match logged {
                Some(LogStatus::Rejected { record: r }) if r == record => Ok(()),
                other => fail(
                    1,
                    format!("op {id} acked Conflict, but the stored log has {other:?}"),
                ),
            },
            // `Expired` is never logged; invariant 11 (`on_ack`) checks it against the acking
            // owner's cutoff.
            Outcome::NotCommitted | Outcome::Unknown | Outcome::Expired => Ok(()),
        }
    }

    /// The log's verdict on an op: `Committed`, `Conflict`, or `None` if it is not logged.
    fn truth(&self, op_id: &OpId) -> Option<Outcome> {
        self.in_log.get(op_id).map(|l| match &l.status {
            LogStatus::Committed { seq } => Outcome::Committed { seq: *seq },
            LogStatus::Rejected { record } => Outcome::Conflict {
                record: record.clone(),
            },
        })
    }
}

impl Monitor for LogChecker {
    fn on_submit(&mut self, op: &Op) -> Result<(), InvariantViolation> {
        self.add_op(op)
    }

    fn on_landed(
        &mut self,
        key: &Key,
        storage: &StorageModel,
        issued: Instant,
        now: Instant,
    ) -> Result<(), InvariantViolation> {
        if key.as_str().starts_with(&blob_prefix(&self.ns)) {
            self.blob_landed.insert(key.clone(), now);
            return Ok(());
        }
        if !key
            .as_str()
            .starts_with(keys::log_prefix(&self.ns).as_str())
        {
            return Ok(());
        }
        // The scheduler calls this when the put created the object, so it is stored; a key a
        // `Delete` already removed has nothing left to check here (the end-of-run replay reads
        // it from `history`).
        let Some(stored) = storage.objects().get(key) else {
            return Ok(());
        };
        // 12: a key a `Delete` emptied takes only an empty fence, which is not history, or
        // the segment that first landed there again: the model keeps that one.
        if let Some(first) = trim::refilled(storage, key) {
            return trim::check_refill(key, stored, first);
        }
        // 3: a segment's blobs are stored before its put is even issued, so a crash between
        // the two can never leave a segment pointing at a missing blob.
        let seg = decode_segment(stored).ok();
        let seg_slot = match &seg {
            Some(s) => s.header.segment,
            // An undecodable object has no blob references to check.
            None => SegNo(0),
        };
        for e in seg.iter().flat_map(|s| &s.entries) {
            for u in e.updates.values() {
                if let LoggedUpdate::Put {
                    content: Content::Blob { hash, .. },
                    ..
                } = u
                {
                    let blob = keys::blob(&self.ns, seg_slot, hash);
                    if self.blob_landed.get(&blob).is_none_or(|t| *t > issued) {
                        return fail(
                            3,
                            format!(
                                "{} was put at {}us, before its blob {} was stored",
                                key.as_str(),
                                issued.0,
                                blob.as_str()
                            ),
                        );
                    }
                }
            }
        }
        let slot = keys::parse_number(key)
            .ok_or_else(|| violation(2, format!("unparseable log key {}", key.as_str())))?;
        self.push(slot, &stored.clone(), storage)?;
        match self.model_violation.take() {
            Some(v) => Err(v),
            None => Ok(()),
        }
    }

    fn on_ack(
        &mut self,
        op: &Op,
        outcome: &Outcome,
        frozen_cutoff_ms: u64,
    ) -> Result<(), InvariantViolation> {
        self.check_ack(&op.op_id, outcome)?;
        // 11: an `Expired` ack means the owner's own cutoff is past the op id's time.
        if *outcome == Outcome::Expired && op.op_id.unix_ms() >= frozen_cutoff_ms {
            return fail(
                11,
                format!(
                    "op {} (id time {} ms) acked Expired by an owner whose cutoff is {} ms",
                    hex(&op.op_id.0),
                    op.op_id.unix_ms(),
                    frozen_cutoff_ms
                ),
            );
        }
        Ok(())
    }
}

/// The entries a committed op's updates produce, checked against the submitted op. Inline
/// content must sit at its range inside this segment object, and a blob must already be
/// stored under its content hash.
fn modelled_entries(
    ns: &Namespace,
    slot: u64,
    seq: Seq,
    op: &Op,
    logged: &BTreeMap<Path, LoggedUpdate>,
    object: &Bytes,
    storage: &StorageModel,
) -> Result<Vec<(Path, Entry)>, InvariantViolation> {
    let id = hex(&op.op_id.0);
    let bad = |what: String| fail(3, format!("slot {slot}: op {id}: {what}"));
    if logged.len() != op.updates.len() {
        return bad("logged paths differ from the submitted ones".into());
    }
    let mut out = Vec::new();
    for (p, u) in &op.updates {
        let entry = match (u, logged.get(p)) {
            (Update::Delete, Some(LoggedUpdate::Delete)) => Entry {
                version: seq,
                location: Location::Tombstone,
                metadata: Metadata::new(),
                size: 0,
            },
            (
                Update::Put { content, metadata },
                Some(LoggedUpdate::Put {
                    content: c,
                    metadata: m,
                }),
            ) => {
                if m != metadata {
                    return bad(format!("metadata of {} differs", p.as_str()));
                }
                let location = match c {
                    Content::Inline { range, crc32c, .. } => {
                        let (s, e) = (range.start as usize, range.end as usize);
                        if object.get(s..e) != Some(content.as_ref()) {
                            return bad(format!(
                                "inline content of {} is not at {range:?} in the object",
                                p.as_str()
                            ));
                        }
                        if *crc32c != crc32c::crc32c(content) {
                            return bad(format!("inline crc of {} is wrong", p.as_str()));
                        }
                        Location::Inline {
                            segment: SegNo(slot),
                            range: range.clone(),
                            crc32c: *crc32c,
                        }
                    }
                    Content::Blob { hash, size } => {
                        if *hash != segment_hash(content) || *size != content.len() as u64 {
                            return bad("blob reference does not match the content".into());
                        }
                        // As it landed: GC may delete a blob no longer live (14 checks
                        // that every live one is still stored).
                        if landed_bytes(storage, &keys::blob(ns, SegNo(slot), hash))
                            != Some(content)
                        {
                            return bad(format!(
                                "blob of {} is not stored (yet) with its content",
                                p.as_str()
                            ));
                        }
                        Location::Blob {
                            segment: SegNo(slot),
                            hash: *hash,
                        }
                    }
                };
                Entry {
                    version: seq,
                    location,
                    metadata: metadata.clone(),
                    size: content.len() as u64,
                }
            }
            _ => return bad(format!("update of {} differs", p.as_str())),
        };
        out.push((p.clone(), entry));
    }
    Ok(out)
}

/// Invariant 10: the trace passes the conformance checker. A key the checker could only partly
/// check (too many separated ambiguous deletes, see `conformance::MAX_AMBIGUOUS_DELETES`) fails
/// the run too: skipping it silently would let a violation through, and no workload comes near
/// the cap, so a run that reaches it needs a person to look.
pub(crate) fn check_conformance(
    trace: &[TraceEvent],
    exempt: &BTreeSet<Key>,
) -> Result<(), InvariantViolation> {
    match conformance::check_except_report(trace, exempt) {
        Err(v) => fail(
            10,
            format!("conformance property {}: {}", v.property, v.detail),
        ),
        Ok(unchecked) if unchecked.is_empty() => Ok(()),
        Ok(unchecked) => fail(
            10,
            format!(
                "conformance check was only partial for {} key(s), first {}: more than {} \
                 separated ambiguous deletes",
                unchecked.len(),
                unchecked[0].as_str(),
                conformance::MAX_AMBIGUOUS_DELETES
            ),
        ),
    }
}

/// 2 and 17 on the owners' closes: honest storage never corrupts the log and never fails
/// permanently, so the only `Corrupt` close allowed is the final owner's, opening after the
/// damage phase actually damaged an object; every owner opens with the run's `log_retention`,
/// so none closes `InvalidConfig`; and every `HistoryTrimmed` close has a
/// `RestartCapReached` notice, which 17 proves.
fn check_closes(closed: &[CloseReason], ctx: &RunContext) -> Result<(), InvariantViolation> {
    let capped = ctx
        .notices
        .iter()
        .filter(|(_, n)| matches!(n, Notice::RestartCapReached { .. }))
        .count();
    let damaged = ctx.damage.is_some_and(|d| d.target.is_some());
    let mut trimmed = 0;
    for (c, slot) in closed.iter().zip(ctx.close_slots) {
        match c {
            CloseReason::Fenced => {}
            CloseReason::Corrupt(_) if damaged && *slot == ctx.final_slot => {}
            CloseReason::Corrupt(m) => {
                return fail(2, format!("owner slot {slot} closed Corrupt: {m}"))
            }
            CloseReason::StoragePermanent(m) => {
                return fail(10, format!("an owner closed StoragePermanent: {m}"))
            }
            CloseReason::HistoryTrimmed => trimmed += 1,
            // Every owner of a run opens with the run's one log_retention.
            CloseReason::InvalidConfig(m) => {
                return fail(2, format!("owner slot {slot} closed InvalidConfig: {m}"))
            }
        }
    }
    if trimmed > capped {
        return fail(
            17,
            format!(
                "{trimmed} owner(s) closed HistoryTrimmed, {capped} with a RestartCapReached \
                 notice"
            ),
        );
    }
    Ok(())
}

/// `trace` without what the damage phase changed: from its time on, every request for a
/// damaged key and every List whose prefix covers one. (Their earlier requests are checked;
/// a damaged key is also exempt from the Get check, as a corrupted one is.)
fn without_damage(trace: &[TraceEvent], storage: &StorageModel, d: &Damage) -> Vec<TraceEvent> {
    use cambiumdb_core::storage::StorageRequest;
    let damaged = storage.damaged();
    let touches = |e: &TraceEvent| match &e.req {
        StorageRequest::List { prefix } => damaged
            .keys()
            .any(|k| k.as_str().starts_with(prefix.as_str())),
        StorageRequest::PutIfAbsent { key, .. }
        | StorageRequest::Get { key, .. }
        | StorageRequest::Delete { key } => damaged.contains_key(key),
    };
    trace
        .iter()
        .filter(|e| e.start < d.at || !touches(e))
        .cloned()
        .collect()
}

/// Checks invariants 1-11 on a finished run (11 was judged per step; see [`LogChecker`]). See
/// the module doc for the order.
pub fn check_invariants(
    storage: &StorageModel,
    acks: &[(ClientTag, Outcome, Instant)],
    closed: &[CloseReason],
    trace: &[TraceEvent],
    ctx: &RunContext,
) -> Result<(), InvariantViolation> {
    if let Some(v) = ctx.per_step {
        return Err(v.clone());
    }
    // 9 first when the run was cut off: an unfinished run has no settled final owner, so the
    // later checks (5 above all) would report the cut as something else.
    if ctx.hit_step_cap {
        return fail(9, "the run hit its step cap".into());
    }
    // 10: the storage model honoured the conformance properties, except on the keys its
    // checkpoint-damage fault corrupted on purpose.
    match ctx.damage {
        None => check_conformance(trace, storage.corrupted())?,
        Some(d) => check_conformance(&without_damage(trace, storage, d), storage.corrupted())?,
    }
    // 12, 13 and 15: what log retention deleted, and what owners put in the holes. Before the
    // closes: an owner that served on a fence in a hole may then close for another reason.
    trim::check_refills(storage, acks, trace, ctx)?;
    trim::check_kept_fences(storage, trace, ctx.ns)?;
    trim::check_deletes_witnessed(storage, trace, ctx)?;
    markers::check_deletes_covered(storage, trace, ctx)?;
    if let Some(d) = ctx.damage {
        markers::check_damage_target(storage, ctx.ns, d)?;
    }
    // 17: every restart, and every `HistoryTrimmed` close's evidence, is proven by a marker.
    markers::check_restarts_proven(storage, ctx)?;
    check_closes(closed, ctx)?;
    // A compactor is never fenced: any close is a bug or a permanent storage error.
    if let Some(c) = ctx.compactor_closed.first() {
        match c {
            CloseReason::StoragePermanent(m) => {
                return fail(10, format!("a compactor closed StoragePermanent: {m}"))
            }
            other => return fail(2, format!("a compactor closed: {other:?}")),
        }
    }
    let mut checker = LogChecker::new(ctx.ns.clone());
    for op in ctx.submissions.values() {
        checker.add_op(op)?;
    }
    let wanted = recovery_targets(storage, ctx)?;
    // 2, 7, 8 while replaying; 5 is compared at each prefix and reported last.
    let compare = |checker: &LogChecker| -> Option<InvariantViolation> {
        let at = checker.model().last_segment.0;
        wanted.get(&at).into_iter().flatten().find_map(|(who, ck)| {
            checker.model().diff(ck).map(|d| {
                violation(
                    5,
                    format!("{who} differs from the log's first {at} segments: {d}"),
                )
            })
        })
    };
    let mut recovery = compare(&checker);
    let log = log_objects(storage, ctx.ns)?;
    for (slot, bytes) in &log {
        checker.push(*slot, bytes, storage)?;
        if recovery.is_none() {
            recovery = compare(&checker);
        }
    }
    if let Some((&beyond, _)) = wanted.range(log.len() as u64 + 1..).next() {
        recovery.get_or_insert_with(|| {
            violation(
                5,
                format!(
                    "state at segment {beyond} is beyond the log's end {}",
                    log.len()
                ),
            )
        });
    }
    check_acks(acks, ctx, &checker)?;
    if let Some(v) = checker.model_violation.take() {
        return Err(v);
    }
    markers::check_reads(storage, ctx, checker.model())?;
    trim::check_live_resolves(storage, ctx, checker.model())?;
    check_resolution(acks, ctx, &checker)?;
    check_skip_notices(storage, trace, ctx)?;
    check_checkpoints_match_log(storage, ctx.ns)?;
    check_list_before_checkpoint_put(trace, ctx)?;
    check_newest_checkpoint_present(storage, trace, ctx.ns)?;
    match recovery {
        Some(v) => Err(v),
        None => Ok(()),
    }
}

/// Everything invariant 5 compares with the model, keyed by the segment it claims to be at:
/// every owner's index, every stored checkpoint the fault model did not corrupt, and the final
/// owner, which must be serving at the log's end.
fn recovery_targets(
    storage: &StorageModel,
    ctx: &RunContext,
) -> Result<BTreeMap<u64, Vec<(String, Checkpoint)>>, InvariantViolation> {
    let ns = ctx.ns;
    let mut wanted: BTreeMap<u64, Vec<(String, Checkpoint)>> = BTreeMap::new();
    for (i, idx) in ctx.owner_indexes.iter().enumerate() {
        wanted
            .entry(idx.last_segment().0)
            .or_default()
            .push((format!("owner index #{i}"), idx.to_checkpoint(ns)));
    }
    for (i, idx) in ctx.compactor_indexes.iter().enumerate() {
        wanted
            .entry(idx.last_segment().0)
            .or_default()
            .push((format!("compactor index #{i}"), idx.to_checkpoint(ns)));
    }
    let ckpt_prefix = keys::ckpt_prefix(ns);
    // Every checkpoint that landed: a thinned one is read as the first object that landed
    // there (its `history`), so deleting it does not hide it from the comparison. One still
    // stored is read as stored, which also covers a planted overwrite.
    let landed: BTreeSet<&Key> = storage
        .objects()
        .keys()
        .chain(storage.history().keys())
        .filter(|k| k.as_str().starts_with(ckpt_prefix.as_str()))
        .collect();
    for key in landed {
        if storage.corrupted().contains(key) {
            continue;
        }
        let bytes = match storage.objects().get(key) {
            Some(b) => b,
            None => match storage.history().get(key).and_then(|v| v.first()) {
                Some(b) => b,
                None => continue,
            },
        };
        let ck = decode_checkpoint(bytes)
            .map_err(|e| violation(5, format!("{} does not decode: {}", key.as_str(), e.reason)))?;
        if keys::parse_ckpt(key) != Some((ck.segment, ck.last_seq)) || ck.namespace != *ns {
            return fail(
                5,
                format!(
                    "{} names segment {} last_seq {}",
                    key.as_str(),
                    ck.segment.0,
                    ck.last_seq.0
                ),
            );
        }
        wanted
            .entry(ck.segment.0)
            .or_default()
            .push((key.as_str().to_string(), ck));
    }
    let last = log_objects(storage, ns)?.len() as u64;
    match &ctx.final_owner {
        Some(f) if f.phase == "serving" && f.index.last_segment().0 == last => {
            wanted
                .entry(last)
                .or_default()
                .push(("the final owner".into(), f.index.to_checkpoint(ns)));
        }
        // After the damage phase the final owner may close (2 allows it only `Corrupt`).
        Some(f) if ctx.final_closed_by_damage(f) => {}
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
    Ok(wanted)
}

/// The bytes of `key` the checks read: as stored, or, once deleted, as it first landed.
fn landed_bytes<'s>(storage: &'s StorageModel, key: &Key) -> Option<&'s Bytes> {
    storage
        .objects()
        .get(key)
        .or_else(|| storage.history().get(key).and_then(|v| v.first()))
}

/// 1: every `Committed{seq}` and `Conflict` ack agrees with the log; and a `NotCommitted`
/// ack is true of the owner that sent it: none of that owner's segments holds the op.
fn check_acks(
    acks: &[(ClientTag, Outcome, Instant)],
    ctx: &RunContext,
    checker: &LogChecker,
) -> Result<(), InvariantViolation> {
    for (i, (tag, outcome, at)) in acks.iter().enumerate() {
        let op_id = ctx.submissions[tag].op_id;
        checker
            .check_ack(&op_id, outcome)
            .map_err(|v| violation(1, format!("tag {} at {}us: {}", tag.0, at.0, v.detail)))?;
        if *outcome == Outcome::NotCommitted {
            let me = ctx.instances[ctx.ack_owners[i]];
            if let Some(l) = checker.in_log.get(&op_id).filter(|l| l.writer == me) {
                return fail(
                    1,
                    format!(
                        "tag {} (op {}) acked NotCommitted at {}us by the owner whose slot {} \
                         logged it",
                        tag.0,
                        hex(&op_id.0),
                        at.0,
                        l.slot
                    ),
                );
            }
        }
    }
    Ok(())
}

/// 9: every op resolves. Each valid submitted `op_id` got a definitive ack (`Committed` or
/// `Conflict`, which 1 matched to the log, or `Expired`, which 11 justified), and a malformed one
/// only `NotCommitted`. For each op acked `Unknown` or lost, the final owner's `outcome()` is the
/// log's truth, and every surviving owner that acked it `Unknown` reports either nothing or that
/// truth. A run cut off at its step cap fails 9 before any of this, in [`check_invariants`].
fn check_resolution(
    acks: &[(ClientTag, Outcome, Instant)],
    ctx: &RunContext,
    checker: &LogChecker,
) -> Result<(), InvariantViolation> {
    let mut resolved: BTreeSet<OpId> = BTreeSet::new();
    let mut doubtful: BTreeSet<OpId> = BTreeSet::new();
    for (i, (tag, outcome, _)) in acks.iter().enumerate() {
        let op = &ctx.submissions[tag];
        match outcome {
            Outcome::Committed { .. } | Outcome::Conflict { .. } => {
                if !valid(op) {
                    return fail(
                        9,
                        format!("malformed op {} acked {outcome:?}", hex(&op.op_id.0)),
                    );
                }
                resolved.insert(op.op_id);
            }
            Outcome::Unknown => {
                doubtful.insert(op.op_id);
                let truth = checker.truth(&op.op_id);
                if let Some(Some(said)) = (ctx.slot_outcome)(ctx.ack_owners[i], &op.op_id) {
                    if Some(&said) != truth.as_ref() {
                        return fail(
                            9,
                            format!(
                                "op {}: owner {} acked Unknown, now says {said:?}, the log \
                                 says {truth:?}",
                                hex(&op.op_id.0),
                                ctx.ack_owners[i]
                            ),
                        );
                    }
                }
            }
            // The namespace no longer remembers the op, and says to inspect state: the client
            // has its answer. Whether it committed is the log's business (1 and 11 judged the
            // ack).
            Outcome::Expired => {
                resolved.insert(op.op_id);
            }
            Outcome::NotCommitted => {}
        }
    }
    for tag in ctx.lost {
        doubtful.insert(ctx.submissions[tag].op_id);
    }
    for (tag, op) in ctx.submissions {
        if valid(op) && !resolved.contains(&op.op_id) {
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
    // A final owner that the damage closed has nothing to say.
    if ctx.final_closed_by_damage(f) {
        return Ok(());
    }
    for op_id in &doubtful {
        // A final owner that has pruned the outcome has nothing to say about it.
        if op_id.unix_ms() < f.index.expiry_cutoff_ms() {
            continue;
        }
        let truth = checker.truth(op_id);
        let said = (f.outcome)(op_id);
        if said != truth {
            return fail(
                9,
                format!(
                    "op {}: final outcome() is {said:?}, the log says {truth:?}",
                    hex(&op_id.0)
                ),
            );
        }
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

/// Spec section 5.3's validity, written out again: some update, and each put's metadata at
/// most 4 KiB.
fn valid(op: &Op) -> bool {
    !op.updates.is_empty()
        && op.updates.values().all(|u| match u {
            Update::Put { metadata, .. } => {
                metadata
                    .iter()
                    .map(|(k, v)| k.len() + v.len())
                    .sum::<usize>()
                    <= MAX_METADATA_BYTES
            }
            Update::Delete => true,
        })
}

/// `ns/<n>/blob/`, from core's blob key minus its slot and 64-digit hash.
fn blob_prefix(ns: &Namespace) -> String {
    let k = keys::blob(ns, SegNo(0), &[0; 32]);
    k.as_str()[..k.as_str().len() - 20 - 1 - 64].to_string()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::faults::FaultRates;
    use crate::real::namespace;
    use crate::storage_model::LatencyProfile;
    use cambiumdb_core::storage::StorageRequest;

    #[test]
    fn a_capped_conformance_key_fails_invariant_10() {
        use cambiumdb_core::storage::{PutOutcome, StorageError, StorageResponse};
        let key = Key::new("p/a".to_string()).unwrap();
        let ev = |req, resp, start, end| TraceEvent {
            req,
            resp,
            start: Instant(start),
            end: Instant(end),
        };
        let put = ev(
            StorageRequest::PutIfAbsent {
                key: key.clone(),
                bytes: Bytes::from_static(b"x"),
            },
            StorageResponse::Put(Ok(PutOutcome::Created)),
            0,
            1,
        );
        let mut trace = vec![put];
        // Each ambiguous delete is followed by a Get, so no two are interchangeable.
        for i in 0..=conformance::MAX_AMBIGUOUS_DELETES as u64 {
            trace.push(ev(
                StorageRequest::Delete { key: key.clone() },
                StorageResponse::Delete(Err(StorageError::Ambiguous)),
                10 + 10 * i,
                12 + 10 * i,
            ));
            trace.push(ev(
                StorageRequest::Get {
                    key: key.clone(),
                    range: None,
                },
                StorageResponse::Get(Ok(Some(Bytes::from_static(b"x")))),
                14 + 10 * i,
                15 + 10 * i,
            ));
        }
        let none = BTreeSet::new();
        let v = check_conformance(&trace, &none).unwrap_err();
        assert_eq!(v.id, 10);
        assert!(
            v.detail.contains("partial") && v.detail.contains("p/a"),
            "{}",
            v.detail
        );
        // One fewer separated delete is fully checked.
        trace.truncate(trace.len() - 2);
        assert_eq!(check_conformance(&trace, &none), Ok(()));
    }

    #[test]
    fn deleted_log_slots_read_as_their_first_version() {
        use cambiumdb_core::storage::StorageResponse;
        let ns = namespace();
        let mut storage = StorageModel::new(LatencyProfile::s3_standard(), FaultRates::none());
        let slot = |n| keys::log(&ns, SegNo(n));
        let mut run = |req: StorageRequest, t: u64| {
            storage.complete(req, crate::faults::Fault::None, Instant(t), Instant(t + 1))
        };
        for n in 1..=3u64 {
            let r = run(
                StorageRequest::PutIfAbsent {
                    key: slot(n),
                    bytes: Bytes::from(vec![n as u8]),
                },
                n,
            );
            assert!(matches!(r, StorageResponse::Put(Ok(_))));
        }
        // Slot 2 is deleted and recreated with other bytes, slot 1 is deleted outright.
        run(StorageRequest::Delete { key: slot(2) }, 10);
        run(
            StorageRequest::PutIfAbsent {
                key: slot(2),
                bytes: Bytes::from_static(b"later"),
            },
            20,
        );
        run(StorageRequest::Delete { key: slot(1) }, 30);
        let log = log_objects(&storage, &ns).unwrap();
        let got: Vec<(u64, Vec<u8>)> = log.into_iter().map(|(s, b)| (s, b.to_vec())).collect();
        assert_eq!(got, vec![(1, vec![1]), (2, vec![2]), (3, vec![3])]);
    }

    #[test]
    fn planted_overwrites_are_seen_by_the_log_reader() {
        let ns = namespace();
        let mut storage = StorageModel::new(LatencyProfile::s3_standard(), FaultRates::none());
        let slot = |n| keys::log(&ns, SegNo(n));
        // Slot 1 never landed through a request; slot 2 landed, was deleted, and is planted.
        storage.overwrite(slot(1), Bytes::from_static(b"planted"));
        let mut run = |req: StorageRequest, t: u64| {
            storage.complete(req, crate::faults::Fault::None, Instant(t), Instant(t + 1))
        };
        run(
            StorageRequest::PutIfAbsent {
                key: slot(2),
                bytes: Bytes::from_static(b"orig"),
            },
            1,
        );
        run(StorageRequest::Delete { key: slot(2) }, 2);
        storage.overwrite(slot(2), Bytes::from_static(b"planted2"));
        let got: Vec<Vec<u8>> = log_objects(&storage, &ns)
            .unwrap()
            .into_iter()
            .map(|(_, b)| b.to_vec())
            .collect();
        assert_eq!(got, vec![b"planted".to_vec(), b"planted2".to_vec()]);
    }
}
