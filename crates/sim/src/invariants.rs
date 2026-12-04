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
//!   checked against the acking owner's expiry cutoff at that step (11).
//! - **At the end**, over the whole log. The order is chosen so a planted bug is reported
//!   under the most specific invariant: the per-step result, 9 if the run hit its step cap
//!   (nothing after it is meaningful on an unfinished run), 10 (the storage trace), owner
//!   closes, 2, 8 and 7 (log shape), 1 (acks), 3, 4 and 6 (the model), the blob half of 14
//!   (every blob a live entry refers to is stored; `live_blobs`), 9 (every `Unknown`
//!   resolves) and 5 (every owner's and compactor's checkpoint skip is of a damaged
//!   checkpoint, or of one deleted under it, the final owner skips exactly the damaged ones
//!   newest first, every intact checkpoint equals core's replay of the log up to it and every
//!   summary matches its checkpoint (`checkpoint_matches_log`), each compactor lists `ckpt/`
//!   right before each checkpoint put, and every owner's and compactor's index and every
//!   checkpoint equal the model at their segment, thinned ones read from `history`) and 13a
//!   (the newest checkpoint that ever landed is still stored; its id is 13).
//!
//! Compactors write every checkpoint and summary and do all thinning. A compactor that closes
//! fails the run like an owner closing `Corrupt` (2) or `StoragePermanent` (10).
use crate::scheduler::{Actor, Monitor};
use crate::storage_model::StorageModel;
use bytes::Bytes;
use cambiumdb_core::conformance::{self, TraceEvent};
use cambiumdb_core::encoding::{decode_checkpoint, decode_segment, decode_summary, segment_hash};
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice, SkipKind};
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{
    Checkpoint, ClientTag, Content, Entry, Epoch, FailedRequirement, InstanceId, Instant, Location,
    LogStatus, LoggedUpdate, Metadata, Namespace, Op, OpId, Outcome, Path, Requirement, SegNo,
    Segment, Seq, Update, MAX_METADATA_BYTES,
};
use std::collections::{BTreeMap, BTreeSet};

mod live_blobs;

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
    /// `outcome()` of the machine still in a slot at the end; `None` if the slot crashed.
    pub slot_outcome: &'a dyn Fn(usize, &OpId) -> Option<Option<Outcome>>,
    /// The owner started on the finished log: its phase and index, and its `outcome()`.
    pub final_owner: Option<FinalOwner<'a>>,
    pub hit_step_cap: bool,
    /// What the per-step monitor found, if anything.
    pub per_step: Option<&'a InvariantViolation>,
    /// Every notice, with the owner slot that emitted it, in order.
    pub notices: &'a [(usize, Notice)],
    /// The slot of the owner started on the finished log.
    pub final_slot: usize,
    /// When that owner started. The run was quiescent then, so every trace event starting at
    /// or after it is the final owner's.
    pub final_start: Instant,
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
        }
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
    check_conformance(trace, storage.corrupted())?;
    // Honest storage never corrupts the log and never fails permanently.
    for c in closed {
        match c {
            CloseReason::Fenced => {}
            CloseReason::Corrupt(m) => return fail(2, format!("an owner closed Corrupt: {m}")),
            CloseReason::StoragePermanent(m) => {
                return fail(10, format!("an owner closed StoragePermanent: {m}"))
            }
            // No profile deletes a log slot yet, so no summary witnesses a deleted slot: a
            // restart finds the owner's own fence checkpointed and loads it.
            CloseReason::HistoryTrimmed => {
                return fail(
                    2,
                    "an owner closed HistoryTrimmed, but no log slot was deleted".into(),
                )
            }
        }
    }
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
    live_blobs::check_live_blobs_present(storage, ctx.ns, checker.model())?;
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
fn check_newest_checkpoint_present(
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
fn check_skip_notices(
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
            SkipKind::Missing => *slot != ctx.final_slot && deleted_before_empty_get(*segment),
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
    let expected: Vec<SegNo> = checkpoints_at_start(storage, trace, ctx.ns, ctx.final_start)
        .into_iter()
        .take_while(|s| damaged(*s))
        .collect();
    if final_skips != expected {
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
fn check_checkpoints_match_log(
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
                            "checkpoint_matches_log: {} differs from the replay of the log's first {s} segments",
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
fn check_list_before_checkpoint_put(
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
                        "compactor slot {c} put {} at {}us without a List of ckpt/ right before it that showed nothing at or above it",
                        key.as_str(),
                        e.start.0
                    ),
                );
            }
        }
    }
    Ok(())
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
/// `Conflict`, which 1 matched to the log, or `Expired`, which 11 justified), and a malformed one only `NotCommitted`. For each
/// op acked `Unknown` or lost, the final owner's `outcome()` is the log's truth, and every
/// surviving owner that acked it `Unknown` reports either nothing or that truth. A run cut
/// off at its step cap fails 9 before any of this, in [`check_invariants`].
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
    use crate::real::{namespace, standard_faults};
    use crate::storage_model::LatencyProfile;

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
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &notices,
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
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &notices,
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
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &[],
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
            slot_outcome: &slot_outcome,
            final_owner: None,
            hit_step_cap: false,
            per_step: None,
            notices: &[],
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
