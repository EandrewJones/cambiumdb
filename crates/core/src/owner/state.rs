//! The owner's phases and the bookkeeping each one carries.
//!
//! Recovery walks `ClaimEpoch -> LoadCheckpoint -> ProbeTail -> WriteFence -> CheckFence ->
//! Serving`, and `CheckFence` may restart it at `LoadCheckpoint` (T27), as may `CheckBreak`
//! (entered from `ProbeTail` or `WriteFence` on a broken hash chain, T28); any phase may end in
//! `Closed`, which is terminal. Entering a phase forgets every outstanding request and
//! retry timer of the previous one, so a late response to an abandoned request is ignored.
use crate::storage::StorageRequest;
use crate::tail::TailReader;
use crate::types::*;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Phase {
    /// S1: list `epoch/` and claim `max + 1`.
    ClaimEpoch,
    /// S2: list `ckpt/` and load the highest checkpoint that is not bad, falling back to older
    /// ones and finally to an empty index.
    LoadCheckpoint(LoadState),
    /// S3: windowed parallel Gets of the log tail, replayed in slot order.
    ProbeTail(TailReader),
    /// S4: put our empty fence segment at the next slot.
    WriteFence(FenceState),
    /// The fence witness: our fence landed; list `ckpt/` (and, if that shows a checkpoint at or
    /// above the fence, `sum/`) before applying it. A summarised checkpoint at or above its
    /// slot means the history we read may have been deleted under us (spec section 3.2).
    CheckFence(FenceState),
    /// The break witness: replay met a segment whose `prev_hash` is not our last hash; list
    /// `sum/` before closing. A summary at or above the broken slot means log retention
    /// deleted history there and what we replayed before the break may be a stale owner's
    /// junk fence in the hole, so recovery restarts (T28) instead of closing `Corrupt`.
    CheckBreak(BreakState),
    /// S5-S8: group commit (see `commit`).
    Serving(Box<ServingState>),
    Closed,
}

impl Phase {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Phase::ClaimEpoch => "claim_epoch",
            Phase::LoadCheckpoint(_) => "load_checkpoint",
            Phase::ProbeTail(_) => "probe_tail",
            Phase::WriteFence(_) => "write_fence",
            Phase::CheckFence(_) => "check_fence",
            Phase::CheckBreak(_) => "check_break",
            Phase::Serving(_) => "serving",
            Phase::Closed => "closed",
        }
    }
}

/// S2 bookkeeping: the listed checkpoints not yet tried.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LoadState {
    /// Ascending, so `pop` yields the newest.
    pub(crate) remaining: Vec<(SegNo, Seq)>,
}

/// What an outstanding storage request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Purpose {
    ListEpochs,
    PutEpoch(Epoch),
    /// Resolves an `Ambiguous` epoch claim.
    GetEpoch(Epoch),
    ListCheckpoints,
    GetCheckpoint(SegNo, Seq),
    Probe(SegNo),
    /// A segment put at a slot: the fence during recovery, a batch while serving.
    PutSegment(SegNo),
    /// A content-addressed blob put, by SHA-256, ahead of the segment that references it.
    PutBlob([u8; 32]),
    /// The slot rule's Get after a non-`Created` segment put.
    GetSlot(SegNo),
    /// The fence witness's List of `ckpt/`.
    ListWitness,
    /// The fence witness's List of `sum/`, after `ckpt/` showed a checkpoint at or above the
    /// fence.
    ListWitnessSummaries,
    /// The break witness's List of `sum/`, after replay met a broken hash chain.
    ListBreakWitness,
}

/// A hash break met in recovery, while its witness List runs.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct BreakState {
    /// The slot whose segment does not chain onto what was replayed before it.
    pub(crate) slot: SegNo,
    /// The close if no summary witnesses a floor at or above `slot`, and how it is counted
    /// (T6 from the tail probe, T24 from the slot rule's absorb).
    pub(crate) reason: String,
    pub(crate) close_as: crate::coverage::Transition,
}

/// A request to (re)issue once `due` has passed.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Timer {
    pub(crate) due: Instant,
    pub(crate) purpose: Purpose,
    pub(crate) request: StorageRequest,
}

/// A frozen segment put: the bytes never change once first issued, and retries resend them.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct FenceState {
    pub(crate) slot: SegNo,
    pub(crate) segment: Segment,
    pub(crate) bytes: Bytes,
    pub(crate) hash: [u8; 32],
}

/// Serving state: at most one building batch and at most one batch in flight.
///
/// Every op that is pending (in either batch) has an entry in `waiters`, which is therefore
/// also the set of pending `op_id`s: a duplicate attaches its tag there and never enters a
/// batch. An op leaves `waiters` exactly when it is acked.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct ServingState {
    pub(crate) building: Batch,
    pub(crate) inflight: Option<InFlight>,
    /// Pending op_id -> the client tags to ack once its outcome is durable (the original's
    /// tag first, then any duplicates' in arrival order).
    pub(crate) waiters: BTreeMap<OpId, Vec<ClientTag>>,
}

impl ServingState {
    pub(crate) fn new() -> Self {
        ServingState {
            building: Batch::default(),
            inflight: None,
            waiters: BTreeMap::new(),
        }
    }
}

/// A path's state as seen by requirement checks: its version and whether it is live.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PathState {
    pub(crate) version: Seq,
    pub(crate) live: bool,
}

/// The validation verdict for an op, decided on arrival and final for its batch.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Verdict {
    Commit,
    Reject(ConflictRecord),
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct BatchOp {
    pub(crate) op: Op,
    pub(crate) verdict: Verdict,
}

/// What adaptive group commit remembers. Integers only, so the owner stays `Hash` and `Eq`.
/// Each field is touched only when its knob is set, so with both off it never changes.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Pacing {
    /// When the last segment froze; kept only with `max_put_rate`.
    pub(crate) last_freeze: Option<Instant>,
    /// The previous `Submit`'s arrival; kept only with `target_ops_per_segment`.
    pub(crate) last_arrival: Option<Instant>,
    /// An exponentially weighted mean (new weight 1/16) of the gap between arrivals, in
    /// nanoseconds; `None` until two arrivals have been seen. Averaging gaps, not rates, keeps
    /// the estimate unbiased for irregular arrivals.
    pub(crate) gap_ns: Option<u64>,
}

/// The batch accepting ops. Seqs are provisional here; they are assigned when it is frozen.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Batch {
    pub(crate) ops: Vec<BatchOp>,
    /// Estimated encoded size, checked against `max_batch_bytes`.
    pub(crate) bytes: u64,
    /// Ops with a `Commit` verdict.
    pub(crate) committed: u64,
    /// The state of every path this batch's committed ops write, as of its last such op.
    pub(crate) overlay: BTreeMap<Path, PathState>,
    /// When the window closes: set by the first op.
    pub(crate) due: Option<Instant>,
}

impl Batch {
    pub(crate) fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

/// The frozen batch: blobs being stored, then its segment put. Its bytes never change once the
/// segment put is first issued.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct InFlight {
    pub(crate) slot: SegNo,
    /// The frozen ops, kept for acks on close.
    pub(crate) ops: Vec<BatchOp>,
    pub(crate) overlay: BTreeMap<Path, PathState>,
    /// The segment with final seqs; inline ranges are filled in when it is encoded.
    pub(crate) segment: Segment,
    /// Blobs not yet stored. The segment put waits until this is empty.
    pub(crate) blobs_pending: BTreeSet<[u8; 32]>,
    /// Set when the segment put is first issued.
    pub(crate) put: Option<FrozenPut>,
}

/// An encoded segment: the bytes put, their hash, and the range-filled segment for the index.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct FrozenPut {
    pub(crate) bytes: Bytes,
    pub(crate) hash: [u8; 32],
    pub(crate) filled: Segment,
}
