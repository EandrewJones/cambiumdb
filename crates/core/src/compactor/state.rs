//! The compactor's phases and the bookkeeping each one carries.
//!
//! `Waiting` and `Idle` hold no grant; `Load` and `Follow` are a build and hold one, which
//! ends with `Released`. Entering a phase forgets every outstanding request and retry timer of
//! the previous one, so a late response to an abandoned request is ignored.
use crate::checkpoint_policy::TriggerState;
use crate::index::Index;
use crate::storage::StorageRequest;
use crate::tail::TailReader;
use crate::types::*;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Phase {
    /// No grant; following the log by notices and the fallback poll.
    Idle,
    /// `WantGrant` sent, no grant yet; following by notices only.
    Waiting,
    /// Granted, with no resident index: list `ckpt/` and load the newest good checkpoint,
    /// falling back to older ones and finally to an empty index.
    Load(LoadState),
    /// Granted: the index being built, and the tail read after it.
    Follow(Box<Build>),
    Closed,
}

impl Phase {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Phase::Idle => "idle",
            Phase::Waiting => "waiting",
            Phase::Load(_) => "load",
            Phase::Follow(_) => "follow",
            Phase::Closed => "closed",
        }
    }

    /// Whether a grant is held.
    pub(crate) fn building(&self) -> bool {
        matches!(self, Phase::Load(_) | Phase::Follow(_))
    }
}

/// The listed checkpoints not yet tried.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LoadState {
    /// Ascending, so `pop` yields the newest.
    pub(crate) remaining: Vec<SegNo>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Build {
    pub(crate) index: Index,
    pub(crate) reader: TailReader,
}

/// What an outstanding storage request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Purpose {
    ListCheckpoints,
    GetCheckpoint(SegNo),
    /// A build's read of the tail.
    Tail(u64),
    /// A slot a notice named without bytes, for the resident index.
    Fetch(u64),
    /// The fallback poll's read past the known tail.
    Poll(u64),
}

/// A request to (re)issue once `due` has passed.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Timer {
    pub(crate) due: Instant,
    pub(crate) purpose: Purpose,
    pub(crate) request: StorageRequest,
}

/// The log past the last checkpoint, as far as the compactor knows it: what the checkpoint
/// trigger looks at.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Tail {
    /// The last segment the checkpoint covers (0 for none).
    covered: u64,
    /// The highest slot known to have landed.
    last: u64,
    /// Bytes of the slots counted since `covered`; a slot learnt without its bytes adds none.
    bytes: u64,
    /// C: the encoded size of that checkpoint (0 for none).
    checkpoint_bytes: u64,
}

impl Tail {
    /// A build starts from a checkpoint covering up to `covered`, of `checkpoint_bytes`.
    pub(crate) fn reset(&mut self, covered: u64, checkpoint_bytes: u64) {
        *self = Tail {
            covered,
            last: covered,
            bytes: 0,
            checkpoint_bytes,
        };
    }

    /// Slot `slot` has landed, `len` bytes if known. Counted once, and only past the known
    /// tail (slots skipped over count without bytes).
    pub(crate) fn landed(&mut self, slot: u64, len: Option<u64>) {
        if slot > self.last {
            self.last = slot;
            self.bytes = self.bytes.saturating_add(len.unwrap_or(0));
        }
    }

    pub(crate) fn last(&self) -> u64 {
        self.last
    }

    pub(crate) fn trigger(&self) -> TriggerState {
        TriggerState {
            tail_segments: self.last - self.covered,
            tail_bytes: self.bytes,
            last_checkpoint_bytes: self.checkpoint_bytes,
        }
    }
}
