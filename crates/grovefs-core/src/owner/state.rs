//! The owner's phases and the bookkeeping each one carries.
//!
//! Recovery walks `ClaimEpoch -> LoadCheckpoint -> ProbeTail -> WriteFence -> Serving`; any phase
//! may end in `Closed`, which is terminal. Entering a phase forgets every outstanding request and
//! retry timer of the previous one, so a late response to an abandoned request is ignored.
use crate::storage::StorageRequest;
use crate::types::*;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) enum Phase {
    /// S1: list `epoch/` and claim `max + 1`.
    ClaimEpoch,
    /// S2: list `ckpt/` and load the highest checkpoint.
    LoadCheckpoint,
    /// S3: windowed parallel Gets of the log tail, replayed in slot order.
    ProbeTail(ProbeState),
    /// S4: put our empty fence segment at the next slot.
    WriteFence(FenceState),
    // Read from Task 8 on (batching) and by the slot rule (Task 9).
    #[allow(dead_code)]
    Serving(ServingState),
    Closed,
}

impl Phase {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Phase::ClaimEpoch => "claim_epoch",
            Phase::LoadCheckpoint => "load_checkpoint",
            Phase::ProbeTail(_) => "probe_tail",
            Phase::WriteFence(_) => "write_fence",
            Phase::Serving(_) => "serving",
            Phase::Closed => "closed",
        }
    }
}

/// What an outstanding storage request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    ListEpochs,
    PutEpoch(Epoch),
    /// Resolves an `Ambiguous` epoch claim.
    GetEpoch(Epoch),
    ListCheckpoints,
    GetCheckpoint(SegNo),
    Probe(SegNo),
    /// A segment put at a slot (the fence, during recovery).
    PutSegment(SegNo),
    /// The slot rule's Get after a non-`Created` segment put.
    GetSlot(SegNo),
}

/// A request to (re)issue once `due` has passed.
pub(crate) struct Timer {
    pub(crate) due: Instant,
    pub(crate) purpose: Purpose,
    pub(crate) request: StorageRequest,
}

/// Retry delay: starts at `backoff_initial_us`, doubles up to `backoff_max_us`, and resets on
/// progress (a phase change or a replayed probe slot), never merely on a successful response.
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
            .min(cfg.backoff_max_us);
        self.next_us = Some(d.saturating_mul(2).min(cfg.backoff_max_us));
        d
    }
    pub(crate) fn reset(&mut self) {
        self.next_us = None;
    }
}

/// The tail probe. Slots are segment numbers; `next_replay` (owned by the index, as
/// `last_segment + 1`) is the only slot that may be replayed next.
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
pub(crate) struct FenceState {
    pub(crate) slot: SegNo,
    pub(crate) segment: Segment,
    pub(crate) bytes: Bytes,
    pub(crate) hash: [u8; 32],
}

/// Serving state. Task 8 adds batching; `fence_slot` lets the slot rule tell a zombie that won
/// a slot before our fence (absorb) from one after it (impossible).
pub(crate) struct ServingState {
    #[allow(dead_code)]
    pub(crate) fence_slot: SegNo,
}
