//! The owner's phases and the bookkeeping each one carries.
//!
//! Recovery walks `ClaimEpoch -> LoadCheckpoint -> ProbeTail -> WriteFence -> Serving`; any phase
//! may end in `Closed`, which is terminal. Entering a phase forgets every outstanding request and
//! retry timer of the previous one, so a late response to an abandoned request is ignored.
use crate::storage::StorageRequest;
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
    ProbeTail(ProbeState),
    /// S4: put our empty fence segment at the next slot.
    WriteFence(FenceState),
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
            Phase::Serving(_) => "serving",
            Phase::Closed => "closed",
        }
    }
}

/// S2 bookkeeping: the listed checkpoints not yet tried.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LoadState {
    /// Ascending, so `pop` yields the newest.
    pub(crate) remaining: Vec<SegNo>,
}

/// What an outstanding storage request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Purpose {
    ListEpochs,
    PutEpoch(Epoch),
    /// Resolves an `Ambiguous` epoch claim.
    GetEpoch(Epoch),
    ListCheckpoints,
    GetCheckpoint(SegNo),
    Probe(SegNo),
    /// A segment put at a slot: the fence during recovery, a batch while serving.
    PutSegment(SegNo),
    /// A content-addressed blob put, by SHA-256, ahead of the segment that references it.
    PutBlob([u8; 32]),
    /// The slot rule's Get after a non-`Created` segment put.
    GetSlot(SegNo),
    /// The checkpointer's put of `ckpt/<s>`, and the Get that settles it.
    PutCkpt(SegNo),
    VerifyCkpt(SegNo),
    /// Thinning's listing of `ckpt/`, and its delete of one older checkpoint.
    ListThin,
    DeleteCkpt(SegNo),
}

/// A request to (re)issue once `due` has passed.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Timer {
    pub(crate) due: Instant,
    pub(crate) purpose: Purpose,
    pub(crate) request: StorageRequest,
}

/// Retry delay: starts at `backoff_initial_us`, doubles up to `backoff_max_us`, and resets on
/// progress (a phase change, a replayed probe slot, a committed batch or an absorbed
/// predecessor segment), never merely on a successful response. One value is shared: at most
/// one segment put is being resolved at a time, and blob retries precede it.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Backoff {
    next_us: Option<u64>,
}

impl Backoff {
    pub(crate) fn new() -> Self {
        Backoff { next_us: None }
    }
    pub(crate) fn next(&mut self, cfg: &OwnerConfig) -> u64 {
        let d = self
            .next_us
            .unwrap_or(cfg.backoff_initial_us)
            .min(cfg.backoff_max_us)
            // A zero delay would double to zero forever: treat 0 as 1 us.
            .max(1);
        self.next_us = Some(d.saturating_mul(2).min(cfg.backoff_max_us));
        d
    }
    pub(crate) fn reset(&mut self) {
        self.next_us = None;
    }
}

/// The tail probe. Slots are segment numbers; `next_replay` (owned by the index, as
/// `last_segment + 1`) is the only slot that may be replayed next.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct ProbeState {
    /// Lowest slot never issued.
    pub(crate) next_issue: u64,
    /// Issued with no usable result yet, including slots waiting on a retry timer.
    pub(crate) outstanding: BTreeSet<u64>,
    /// Slots whose bytes arrived but were dropped to stay within `probe_bytes`.
    pub(crate) refetch: BTreeSet<u64>,
    /// Fetched, not yet replayed. Never contains `next_replay`.
    pub(crate) buffer: BTreeMap<u64, Bytes>,
    pub(crate) buffered_bytes: u64,
    /// Largest segment seen so far: the per-Get reservation against `probe_bytes`. `None`
    /// until the first segment arrives, so only `next_replay` is fetched until then.
    pub(crate) largest_seen: Option<u64>,
    /// Lowest slot that returned `None`. Nothing at or above it is issued or replayed.
    pub(crate) first_none: Option<u64>,
}

impl ProbeState {
    pub(crate) fn new(first_slot: u64) -> Self {
        ProbeState {
            next_issue: first_slot,
            outstanding: BTreeSet::new(),
            refetch: BTreeSet::new(),
            buffer: BTreeMap::new(),
            buffered_bytes: 0,
            largest_seen: None,
            first_none: None,
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_initial_backoff_still_grows() {
        let cfg = OwnerConfig {
            backoff_initial_us: 0,
            backoff_max_us: 8,
            ..OwnerConfig::default()
        };
        let mut b = Backoff::new();
        let got: Vec<u64> = (0..6).map(|_| b.next(&cfg)).collect();
        assert_eq!(got, vec![1, 2, 4, 8, 8, 8]);
    }
}
