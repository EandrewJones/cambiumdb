//! The state of a run at one step, as the page reads it. Field names are the contract with
//! the page (see [`super::event`] for the naming rules): snake_case, enums as lowercase
//! strings, or tagged with `"state"` when a variant carries data.
use super::event::{
    hex, AckOutcome, Event, FaultName, KeyClass, ReplyResult, ReqOp, SCHEMA_VERSION,
};
use super::Run;
use crate::scheduler::{request_key, request_op};
use crate::storage_model::classify;
use cambiumdb_core::encoding::decode_segment;
use cambiumdb_core::storage::Key;
use serde::Serialize;
use std::collections::VecDeque;

/// Where a [`Run`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    /// Each step is one `advance()`. The step where it returns false quiesces the run and
    /// starts the final owner.
    Main,
    /// The final owner recovers on the finished log. The step where `advance()` returns false
    /// builds the report and runs the end check.
    Final,
    /// `step()` returns `None`.
    Finished,
}

impl Snapshot {
    /// The snapshot as the page reads it.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("a snapshot serialises")
    }
}

/// Everything about a run's state at one step, ready to draw.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Snapshot {
    /// [`SCHEMA_VERSION`].
    pub schema: u32,
    /// `Run::step` calls that returned a step.
    pub n: u64,
    /// Scheduler steps taken so far.
    pub sim_step: u64,
    pub now_us: u64,
    pub stage: Stage,
    /// By slot.
    pub owners: Vec<OwnerView>,
    /// By segment, ascending. Segments whose bytes do not decode are left out; the end check
    /// reports them.
    pub log: Vec<LogSlot>,
    /// By segment, ascending.
    pub checkpoints: Vec<CheckpointView>,
    /// The epoch objects present, ascending.
    pub epochs: Vec<u64>,
    /// The blob objects present.
    pub blobs: u32,
    /// By due time, then issue order. Stale requests (their owner crashed) are included.
    pub inflight: Vec<InflightView>,
    pub acks: AckSummary,
    pub invariants: InvariantStatus,
    /// Per scenario override, in list order.
    pub overrides: Vec<OverrideStatus>,
    /// By compactor slot (issue #9, PR 2). Their requests in flight are not in `inflight`,
    /// which lists owners' requests only.
    pub compactors: Vec<CompactorView>,
}

/// One compactor slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CompactorView {
    pub compactor: usize,
    /// `idle`, `waiting`, `load`, `follow`, `write` or `closed`. A crashed compactor keeps the
    /// last phase it was seen in.
    pub phase: String,
    /// `live`, `crashed` or `closed { reason }` (never `paused`).
    pub status: OwnerStatus,
    /// Storage requests issued and not completed, stale ones included.
    pub inflight: u32,
    /// It holds the pool's one worker.
    pub granted: bool,
    /// The size of the index it kept, as it last reported it to the pool; 0 once evicted.
    pub resident_bytes: u64,
    /// The highest log slot it knows to have landed; 0 for a crashed compactor.
    pub known_tail: u64,
}

/// One owner slot.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OwnerView {
    pub owner: usize,
    /// The 16-byte instance id as 32 lowercase hex characters.
    pub instance: String,
    /// The epoch it claimed; 0 until its claim succeeds. A crashed owner keeps the epoch it
    /// had when last seen.
    pub epoch: u64,
    /// A crashed owner keeps the last phase it was seen in (empty if it crashed before it
    /// was ever seen, which does not happen: starting an owner is a step of its own).
    pub phase: String,
    pub status: OwnerStatus,
    /// Storage requests issued and not completed, stale ones included.
    pub inflight: u32,
    pub open_submissions: u32,
    /// Its index's last sequence number; 0 for a crashed owner, whose machine is gone.
    pub last_seq: u64,
    /// Its index's last segment; 0 for a crashed owner.
    pub last_segment: u64,
    /// Its index's expiry cutoff (Unix ms). The owner has forgotten the outcome of every op id
    /// older than this, so it acks such an id `expired` when it is submitted and its outcome
    /// is no longer known (an id still pending, or whose outcome is stored, is answered as
    /// usual). 0 for a crashed owner.
    pub expiry_cutoff_ms: u64,
    /// How far this owner's wall clock is from true time (ms, signed): the skew the run gave
    /// it. Its cutoffs follow its own clock, so a fast one expires ids early.
    pub clock_skew_ms: i64,
    /// The owner started on the finished log for the final recovery.
    pub is_final: bool,
}

/// What an owner slot is doing, tagged with `"state"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum OwnerStatus {
    Live,
    Paused { until_us: u64 },
    Crashed,
    Closed { reason: String },
}

/// One log segment object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LogSlot {
    pub segment: u64,
    pub epoch: u64,
    /// The slot of the owner that wrote it, from its instance id.
    pub writer_owner: Option<usize>,
    pub first_seq: u64,
    pub last_seq: u64,
    pub entries: u32,
    /// A segment with no entries.
    pub fence: bool,
    pub bytes: u32,
    /// When the put that created it completed.
    pub landed_at_us: u64,
    /// The expiry cutoff (Unix ms) its header records: op ids older than this are forgotten.
    pub expiry_cutoff_ms: u64,
}

/// One checkpoint object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CheckpointView {
    pub segment: u64,
    /// The storage model flipped a byte of it.
    pub damaged: bool,
}

/// A storage request not yet completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InflightView {
    pub owner: usize,
    pub req: u64,
    pub op: ReqOp,
    pub class: KeyClass,
    pub key: String,
    pub issued_us: u64,
    pub due_us: u64,
    /// Its owner crashed: the reply will be dropped, but the effect on storage still happens.
    pub stale: bool,
    /// The outcome the model already decided; the page may hide it.
    pub planned_fault: FaultName,
    pub forced: bool,
}

/// Acks so far.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AckSummary {
    pub committed: u32,
    pub conflict: u32,
    pub not_committed: u32,
    pub unknown: u32,
    pub expired: u32,
    /// Submissions that never got an ack.
    pub lost: u32,
    /// The last 20 `acked` events, oldest first.
    pub recent: Vec<Event>,
}

/// An invariant the checker found broken.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Violation {
    pub id: u8,
    pub detail: String,
}

/// The end check, tagged with `"state"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum EndCheck {
    /// The run has not finished, or events are off.
    Pending,
    Ok,
    Violated {
        id: u8,
        detail: String,
    },
}

/// The checker's verdicts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InvariantStatus {
    /// The first violation the per-step monitor reported. The main run stops there. It also
    /// appears again as `invariant_broken` with `at: end` when the run finishes.
    pub per_step: Option<Violation>,
    pub end: EndCheck,
}

/// Where one scenario override stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OverrideStatus {
    /// Its position in the scenario's override list.
    pub index: usize,
    #[serde(flatten)]
    pub state: OverrideState,
}

/// `pending`, `applied` or `inapplicable`, tagged with `"state"`. Each carries the scheduler
/// step at which it was decided.
///
/// `applied` means the override did what it says: a forced crash or pause took effect; a
/// forced request fault was given to the matched request as it was issued (its outcome is
/// then fixed), except `corrupt_checkpoint`, which is applied only when its put lands and
/// stores damaged bytes. `inapplicable` means it fired or matched but could not do that (the
/// owner was not live, the request was of the wrong kind, the checkpoint already existed),
/// with `why`; a forced crash or pause that never fired before the final stage is
/// inapplicable then, since actions fire only in the main stage. `pending` means neither yet:
/// never fired or matched, or a matched `corrupt_checkpoint` put still in flight.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum OverrideState {
    Pending,
    Applied { sim_step: u64 },
    Inapplicable { sim_step: u64, why: String },
}

/// How many acks `AckSummary::recent` keeps.
const RECENT_ACKS: usize = 20;

/// What a [`Run`] learns from its events as they go by, so a snapshot never rescans storage
/// or decodes anything. Empty when events are off.
#[derive(Default)]
pub(super) struct Book {
    log: Vec<LogSlot>,
    checkpoints: Vec<CheckpointView>,
    epochs: Vec<u64>,
    blobs: u32,
    committed: u32,
    conflict: u32,
    not_committed: u32,
    unknown: u32,
    expired: u32,
    recent: VecDeque<Event>,
    /// Why each slot closed, by slot.
    closed: Vec<Option<String>>,
    /// Why each compactor closed, by compactor slot.
    compactor_closed: Vec<Option<String>>,
    end: Option<EndCheck>,
}

/// Inserts `item` in `v` ordered by `key`, replacing an equal key.
fn insert_sorted<T, K: Ord>(v: &mut Vec<T>, item: T, key: impl Fn(&T) -> K) {
    match v.binary_search_by_key(&key(&item), &key) {
        Ok(i) => v[i] = item,
        Err(i) => v.insert(i, item),
    }
}

impl Run {
    /// Learns from one step's events. Storage is read only for objects a `reply` says were
    /// created in this step, so what it sees is what the reply made.
    pub(super) fn observe(&mut self, events: &[Event]) {
        for e in events {
            match e {
                Event::Reply {
                    key, created: true, ..
                }
                | Event::CompactorReply {
                    key, created: true, ..
                } => self.observe_created(key),
                // A delete that took effect: the reply cannot say (an ambiguous one may or may
                // not have), so read storage, which holds what the reply left.
                Event::Reply {
                    key,
                    result: ReplyResult::Deleted | ReplyResult::Ambiguous { .. },
                    created: false,
                    ..
                }
                | Event::CompactorReply {
                    key,
                    result: ReplyResult::Deleted | ReplyResult::Ambiguous { .. },
                    created: false,
                    ..
                } => self.observe_removed(key),
                Event::CompactorClosed { compactor, reason } => {
                    let b = &mut self.book;
                    if b.compactor_closed.len() <= *compactor {
                        b.compactor_closed.resize(compactor + 1, None);
                    }
                    b.compactor_closed[*compactor] = Some(reason.clone());
                }
                Event::Acked { outcome, .. } => {
                    let b = &mut self.book;
                    match outcome {
                        AckOutcome::Committed => b.committed += 1,
                        AckOutcome::Conflict => b.conflict += 1,
                        AckOutcome::NotCommitted => b.not_committed += 1,
                        AckOutcome::Unknown => b.unknown += 1,
                        AckOutcome::Expired => b.expired += 1,
                    }
                    if b.recent.len() == RECENT_ACKS {
                        b.recent.pop_front();
                    }
                    b.recent.push_back(e.clone());
                }
                Event::Closed { owner, reason } => {
                    let b = &mut self.book;
                    if b.closed.len() <= *owner {
                        b.closed.resize(owner + 1, None);
                    }
                    b.closed[*owner] = Some(reason.clone());
                }
                Event::InvariantBroken {
                    id,
                    detail,
                    at: super::event::CheckPoint::End,
                } => {
                    self.book.end = Some(EndCheck::Violated {
                        id: *id,
                        detail: detail.clone(),
                    });
                }
                Event::Finished { ok: true, .. } => self.book.end = Some(EndCheck::Ok),
                _ => {}
            }
        }
    }

    /// Drops a checkpoint or log slot the book holds that storage no longer does. Only these
    /// two are deleted (epochs and blobs are not yet), and a reply that is not a delete's
    /// finds nothing of the book's missing from storage.
    fn observe_removed(&mut self, key: &str) {
        let Ok(k) = Key::new(key.to_owned()) else {
            return;
        };
        if self.sim.storage().contains(&k) {
            return;
        }
        match classify(&k) {
            (KeyClass::Ckpt, Some(n)) => self.book.checkpoints.retain(|c| c.segment != n),
            (KeyClass::Log, Some(n)) => self.book.log.retain(|l| l.segment != n),
            _ => {}
        }
    }

    fn observe_created(&mut self, key: &str) {
        let Ok(k) = Key::new(key.to_owned()) else {
            return;
        };
        let (class, number) = classify(&k);
        match (class, number) {
            (KeyClass::Epoch, Some(n)) => {
                if let Err(i) = self.book.epochs.binary_search(&n) {
                    self.book.epochs.insert(i, n);
                }
            }
            (KeyClass::Blob, _) => self.book.blobs += 1,
            (KeyClass::Ckpt, Some(segment)) => insert_sorted(
                &mut self.book.checkpoints,
                CheckpointView {
                    segment,
                    damaged: self.sim.storage().corrupted().contains(&k),
                },
                |c| c.segment,
            ),
            (KeyClass::Log, _) => {
                let Some(bytes) = self.sim.storage().objects().get(&k) else {
                    return;
                };
                // A segment that does not decode is the checker's to report.
                let Ok(seg) = decode_segment(bytes) else {
                    return;
                };
                let h = &seg.header;
                let slot = LogSlot {
                    segment: h.segment.0,
                    epoch: h.epoch.0,
                    writer_owner: self
                        .instances
                        .borrow()
                        .iter()
                        .position(|i| *i == h.writer.instance),
                    first_seq: h.first_seq.0,
                    last_seq: h.last_seq.0,
                    entries: u32::try_from(seg.entries.len()).unwrap_or(u32::MAX),
                    fence: seg.entries.is_empty(),
                    bytes: u32::try_from(bytes.len()).unwrap_or(u32::MAX),
                    landed_at_us: self.sim.now().0,
                    expiry_cutoff_ms: h.expiry_cutoff_ms,
                };
                insert_sorted(&mut self.book.log, slot, |l| l.segment);
            }
            _ => {}
        }
    }

    /// The run's state now. Meaningful only on a [`Run::new`] session: a quiet run records
    /// no events, so its log, checkpoints and acks stay empty.
    ///
    /// Cost: O(owners + log segments + checkpoints + queue + 20). It decodes
    /// nothing and scans no storage: the log and checkpoint views were filled in as their
    /// objects were created.
    pub fn snapshot(&self) -> Snapshot {
        let b = &self.book;
        Snapshot {
            schema: SCHEMA_VERSION,
            n: self.n,
            sim_step: self.sim.steps(),
            now_us: self.sim.now().0,
            stage: self.stage,
            owners: self.owner_views(),
            log: b.log.clone(),
            checkpoints: b.checkpoints.clone(),
            epochs: b.epochs.clone(),
            blobs: b.blobs,
            inflight: self
                .sim
                .pending_requests()
                .into_iter()
                .map(|p| {
                    let key = request_key(p.request);
                    InflightView {
                        owner: p.owner,
                        req: p.req,
                        op: request_op(p.request),
                        class: classify(key).0,
                        key: key.as_str().to_owned(),
                        issued_us: p.issued.0,
                        due_us: p.due.0,
                        stale: p.stale,
                        planned_fault: p.fault.into(),
                        forced: p.forced,
                    }
                })
                .collect(),
            acks: AckSummary {
                committed: b.committed,
                conflict: b.conflict,
                not_committed: b.not_committed,
                unknown: b.unknown,
                expired: b.expired,
                lost: u32::try_from(self.sim.lost_count()).unwrap_or(u32::MAX),
                recent: b.recent.iter().cloned().collect(),
            },
            invariants: InvariantStatus {
                per_step: self.sim.violation().map(|v| Violation {
                    id: v.id,
                    detail: v.detail.clone(),
                }),
                end: b.end.clone().unwrap_or(EndCheck::Pending),
            },
            overrides: self.override_status(),
            compactors: self.compactor_views(),
        }
    }

    fn compactor_views(&self) -> Vec<CompactorView> {
        (0..self.sim.compactor_count())
            .map(|compactor| {
                let slot = self.sim.compactor_view(compactor);
                let machine = self.sim.compactor(compactor);
                let phase = match (machine, self.compactor_phases.get(compactor)) {
                    (Some(m), _) => m.phase_name().to_owned(),
                    (None, Some(Some(p))) => (*p).to_owned(),
                    _ => String::new(),
                };
                let status = if !slot.live_machine {
                    OwnerStatus::Crashed
                } else if slot.closed {
                    OwnerStatus::Closed {
                        reason: self
                            .book
                            .compactor_closed
                            .get(compactor)
                            .cloned()
                            .flatten()
                            .unwrap_or_default(),
                    }
                } else {
                    OwnerStatus::Live
                };
                CompactorView {
                    compactor,
                    phase,
                    status,
                    inflight: slot.inflight,
                    granted: slot.granted,
                    resident_bytes: slot.resident_bytes,
                    known_tail: machine.map_or(0, |m| m.known_tail().0),
                }
            })
            .collect()
    }

    fn owner_views(&self) -> Vec<OwnerView> {
        let instances = self.instances.borrow();
        (0..self.sim.owner_count())
            .map(|owner| {
                let slot = self.sim.slot_view(owner);
                let machine = self.sim.machine(owner);
                let (phase, epoch) = match (machine, self.phases.get(owner)) {
                    (Some(m), _) => (m.phase_name().to_owned(), m.epoch().0),
                    (None, Some(Some((p, e)))) => ((*p).to_owned(), *e),
                    _ => (String::new(), 0),
                };
                let status = if !slot.live_machine {
                    OwnerStatus::Crashed
                } else if slot.closed {
                    OwnerStatus::Closed {
                        reason: self
                            .book
                            .closed
                            .get(owner)
                            .cloned()
                            .flatten()
                            .unwrap_or_default(),
                    }
                } else if let Some(until) = slot.paused_until {
                    OwnerStatus::Paused { until_us: until.0 }
                } else {
                    OwnerStatus::Live
                };
                OwnerView {
                    owner,
                    instance: hex(&instances[owner].0),
                    epoch,
                    phase,
                    status,
                    inflight: slot.inflight,
                    open_submissions: u32::try_from(slot.open).unwrap_or(u32::MAX),
                    last_seq: machine.map_or(0, |m| m.index().last_seq().0),
                    last_segment: machine.map_or(0, |m| m.index().last_segment().0),
                    expiry_cutoff_ms: machine.map_or(0, |m| m.index().expiry_cutoff_ms()),
                    clock_skew_ms: self.sim.clock_skew_of(owner),
                    is_final: self.stage != Stage::Main && owner == self.final_owner,
                }
            })
            .collect()
    }
}
