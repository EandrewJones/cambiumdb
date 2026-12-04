//! The events a run emits. These types and their field names are the contract with the page:
//! all JSON field names are snake_case, `Event` is tagged with `"kind"`, and the helper enums
//! are lowercase strings (`ReplyResult` is tagged with `"result"` and flattened into `reply`).
//! Any rename, removal or change of meaning bumps [`SCHEMA_VERSION`]; adding a field does not.
//!
//! Owners are named by slot index (`owner`): the order they started, 0 first. It is stable for
//! the whole run and, unlike an epoch, unique. Compactors (issue #9, PR 2) are named the same
//! way by their own slot index (`compactor`), counted apart from owners; every event about a
//! compactor is a `compactor_*` kind (or `notice_sent`, `granted`, `released`, `evicted`), so
//! the owner events keep their meaning.
use serde::{Deserialize, Serialize};

/// The version of the JSON the page sees. Appears in every snapshot. It versions the page's
/// event and snapshot format only; [`crate::scenario::SCHEMA_VERSION`] versions the scenario
/// file format, and the two may diverge.
pub const SCHEMA_VERSION: u32 = 1;

/// Why an owner (or a compactor: `initial`, `restart` or `late`) was started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartCause {
    /// The first owner, at time 0.
    Initial,
    /// The second owner of a zombie run, started while the first keeps running.
    Zombie,
    /// The replacement for a crashed owner.
    Restart,
    /// The replacement for a paused owner.
    PauseReplacement,
    /// The owner started on the finished log for the final recovery.
    Final,
    /// A run's late compactor (`CompactorSetup::late`), started at a random time while the
    /// others run.
    Late,
}

/// The kind of a storage request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReqOp {
    Put,
    Get,
    List,
    Delete,
}

/// What a storage key names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyClass {
    Epoch,
    Log,
    Ckpt,
    Blob,
    Other,
}

/// The outcome the storage model decided for a request when it was issued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultName {
    None,
    LandsButAmbiguous,
    AmbiguousNotLanded,
    Transient,
    Stall,
    CorruptCheckpoint,
}

/// What a storage request answered. A corrupted checkpoint replies `created`; the request's
/// `planned_fault` says why its bytes are damaged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum ReplyResult {
    Created,
    AlreadyExists,
    Found { bytes: u32 },
    NotFound,
    Listed { keys: Vec<String> },
    Deleted,
    Ambiguous { landed: bool },
    Transient,
}

/// How an owner answered a submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AckOutcome {
    Committed,
    Conflict,
    NotCommitted,
    Unknown,
    /// The op id's time was below the owner's expiry cutoff: its outcome, if any, was
    /// forgotten. Not logged and not retried.
    Expired,
}

/// When an invariant was checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckPoint {
    PerStep,
    End,
}

/// Why the main run stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuiesceReason {
    Drained,
    StepCap,
    Violation,
}

/// One thing that happened in a step.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    OwnerStarted {
        owner: usize,
        cause: StartCause,
    },
    Submitted {
        owner: usize,
        tag: u64,
        /// The 16-byte op id as 32 lowercase hex characters. Its first 12 hex characters are
        /// the id's time in Unix milliseconds (big-endian, 48 bits); the sim's workload stamps
        /// every id with time 0.
        op_id: String,
        paths: Vec<String>,
        resubmit: bool,
    },
    /// The submission's owner crashed first, or none was live.
    Lost {
        tag: u64,
    },
    ResubmitScheduled {
        tag: u64,
        new_tag: u64,
        at_us: u64,
    },
    RequestSent {
        owner: usize,
        req: u64,
        op: ReqOp,
        class: KeyClass,
        number: Option<u64>,
        key: String,
        /// The size of a put's payload; 0 for gets and lists. No payload bytes cross.
        bytes: u32,
        due_us: u64,
        planned_fault: FaultName,
        forced: bool,
    },
    Reply {
        owner: usize,
        req: u64,
        key: String,
        /// Flattened: `"result": "ambiguous", "landed": true` sit beside the other fields.
        #[serde(flatten)]
        result: ReplyResult,
        /// A put that created its object.
        created: bool,
        /// False when the owner crashed first: the effect happened, the reply was dropped.
        /// True for a reply to a paused owner too: it reached the owner's slot, and the
        /// `held` that follows says it waits for the resume (see [`Event::Held`]). The slot's
        /// in-flight count drops here, when the reply arrives, not when a held reply is
        /// finally handed to the owner.
        delivered: bool,
    },
    TimerFired {
        owner: usize,
        delivered: bool,
    },
    /// Input held back while its owner is paused, handed to it when it resumes at
    /// `until_us`. A held reply follows its `reply` (`delivered: true`) in the same step. If
    /// the owner is crashed before it resumes, the held input is dropped without an event.
    Held {
        owner: usize,
        until_us: u64,
    },
    /// `from == to` when only the epoch moved.
    ///
    /// Computed at the end of the scheduler step, after that step's random crash and pause
    /// draws, so it may follow a `crashed`, `paused` or `owner_started` of the same step. An
    /// owner crashed in the step reports no phase change for it: a crashed slot keeps its
    /// last reported phase.
    PhaseChanged {
        owner: usize,
        from: String,
        to: String,
        epoch: u64,
    },
    Acked {
        owner: usize,
        tag: u64,
        op_id: String,
        outcome: AckOutcome,
        seq: Option<u64>,
    },
    Closed {
        owner: usize,
        reason: String,
    },
    CheckpointSkipped {
        owner: usize,
        segment: u64,
        reason: String,
    },
    Crashed {
        owner: usize,
        forced: bool,
    },
    Paused {
        owner: usize,
        until_us: u64,
        forced: bool,
    },
    Resumed {
        owner: usize,
    },
    /// Scenario override `index` became `applied`, after the events it caused: a forced
    /// request fault after its `request_sent` (a `corrupt_checkpoint` after the `reply` of
    /// the put it damaged), a forced crash or pause after the replacement's start.
    OverrideApplied {
        index: usize,
    },
    /// A per-step violation is reported again, as `at: end`, when the run finishes: the end
    /// check sees it too.
    InvariantBroken {
        id: u8,
        detail: String,
        at: CheckPoint,
    },
    Quiesced {
        reason: QuiesceReason,
    },
    Finished {
        ok: bool,
        hit_step_cap: bool,
    },
    /// A compactor started: `initial` at time 0, `restart` replacing a crashed one.
    CompactorStarted {
        compactor: usize,
        cause: StartCause,
    },
    /// As `request_sent`, for a compactor's request.
    CompactorRequestSent {
        compactor: usize,
        req: u64,
        op: ReqOp,
        class: KeyClass,
        number: Option<u64>,
        key: String,
        bytes: u32,
        due_us: u64,
        planned_fault: FaultName,
        forced: bool,
    },
    /// As `reply`, for a compactor's request. `delivered` is false when the compactor crashed
    /// first: the effect happened, the reply was dropped.
    CompactorReply {
        compactor: usize,
        req: u64,
        key: String,
        #[serde(flatten)]
        result: ReplyResult,
        created: bool,
        delivered: bool,
    },
    /// An owner's segment landed and its notice went to a compactor, arriving at `due_us`; or,
    /// with `lost`, the notice-loss fault dropped it (`due_us` is then the time it was sent).
    NoticeSent {
        owner: usize,
        compactor: usize,
        segment: u64,
        lost: bool,
        due_us: u64,
    },
    /// The pool gave its worker to the compactor.
    Granted {
        compactor: usize,
    },
    /// The compactor handed the worker back, keeping an index of about `resident_bytes`.
    Released {
        compactor: usize,
        resident_bytes: u64,
    },
    /// The pool told the compactor to drop its resident index (over the memory budget).
    Evicted {
        compactor: usize,
    },
    /// A compactor skipped a listed checkpoint while loading, as `checkpoint_skipped` does
    /// for an owner.
    CompactorCheckpointSkipped {
        compactor: usize,
        segment: u64,
        reason: String,
    },
    /// A segment failed the compactor's checks: it dropped its index.
    CompactorReloaded {
        compactor: usize,
        reason: String,
    },
    /// A compactor's phase moved (`idle`, `waiting`, `load`, `follow`, `write`, `closed`).
    /// Computed at the end of the step, like `phase_changed`.
    CompactorPhaseChanged {
        compactor: usize,
        from: String,
        to: String,
    },
    CompactorCrashed {
        compactor: usize,
    },
    CompactorClosed {
        compactor: usize,
        reason: String,
    },
}

impl Event {
    /// The `kind` tag this event serialises with. The exhaustive match makes a new variant a
    /// compile error here; a test checks each name against the serde tag.
    pub fn kind(&self) -> &'static str {
        match self {
            Event::OwnerStarted { .. } => "owner_started",
            Event::Submitted { .. } => "submitted",
            Event::Lost { .. } => "lost",
            Event::ResubmitScheduled { .. } => "resubmit_scheduled",
            Event::RequestSent { .. } => "request_sent",
            Event::Reply { .. } => "reply",
            Event::TimerFired { .. } => "timer_fired",
            Event::Held { .. } => "held",
            Event::PhaseChanged { .. } => "phase_changed",
            Event::Acked { .. } => "acked",
            Event::Closed { .. } => "closed",
            Event::CheckpointSkipped { .. } => "checkpoint_skipped",
            Event::Crashed { .. } => "crashed",
            Event::Paused { .. } => "paused",
            Event::Resumed { .. } => "resumed",
            Event::OverrideApplied { .. } => "override_applied",
            Event::InvariantBroken { .. } => "invariant_broken",
            Event::Quiesced { .. } => "quiesced",
            Event::Finished { .. } => "finished",
            Event::CompactorStarted { .. } => "compactor_started",
            Event::CompactorRequestSent { .. } => "compactor_request_sent",
            Event::CompactorReply { .. } => "compactor_reply",
            Event::NoticeSent { .. } => "notice_sent",
            Event::Granted { .. } => "granted",
            Event::Released { .. } => "released",
            Event::Evicted { .. } => "evicted",
            Event::CompactorCheckpointSkipped { .. } => "compactor_checkpoint_skipped",
            Event::CompactorReloaded { .. } => "compactor_reloaded",
            Event::CompactorPhaseChanged { .. } => "compactor_phase_changed",
            Event::CompactorCrashed { .. } => "compactor_crashed",
            Event::CompactorClosed { .. } => "compactor_closed",
        }
    }
}

/// What one step of a run did.
///
/// Step 1 also carries what building the run did: the initial `owner_started` and the first
/// owner's first `request_sent`, reported with step 1's `now_us`. So a snapshot taken
/// before step 1 can show requests in flight that no event has reported yet.
///
/// Within a scheduler step, the events come in the order they happened; the step's
/// `phase_changed` events come after those (see [`Event::PhaseChanged`]), then whatever a
/// forced crash or pause fired after the step caused.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Step {
    /// The Run step number, counting from 1.
    pub n: u64,
    /// The scheduler steps taken so far.
    pub sim_step: u64,
    pub now_us: u64,
    pub events: Vec<Event>,
}

impl Step {
    /// The step as the page reads it.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("a step serialises")
    }
}

/// Lowercase hex of `bytes`.
pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from_digit(u32::from(b >> 4), 16).expect("nibble"));
        s.push(char::from_digit(u32::from(b & 15), 16).expect("nibble"));
    }
    s
}
