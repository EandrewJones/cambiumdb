//! Transition coverage: which of its transitions, slot-rule cases and ack outcomes an owner
//! reached, and how often each transition followed another.
//!
//! Counting is behind the `coverage` feature. With it off, `Coverage` holds no data, every
//! recording call is an empty inline body, and every count is 0. Either way the core stays
//! sans-IO and deterministic (`BTreeMap` only). `Coverage` hashes nothing and compares equal to
//! every other `Coverage`, so it never splits a model checker's states.
//!
//! # Transitions
//!
//! The names are those of the slice 1 walkthrough's state machine, with the hardening's T26.
//! `ResolvingSlot`, `Batching`, `WritingBlobs`, `SegmentInFlight` and `AbsorbZombie` are not
//! `Phase`s of their own: they are the serving and fence phases' sub-states.
//!
//! | T | From -> to | Trigger |
//! |---|---|---|
//! | T1 | ClaimEpoch -> ClaimEpoch | epoch put -> AlreadyExists; relist and claim the next |
//! | T2 | ClaimEpoch -> LoadCheckpoint | epoch put -> Created, or Ambiguous and a Get shows our instance |
//! | T3 | LoadCheckpoint -> ProbeTail | a checkpoint loaded and verified, or none listed |
//! | T4 | ProbeTail -> ProbeTail | a tail segment replayed (epoch <= ours, CRC and hash link ok) |
//! | T5 | ProbeTail -> WriteFence | Get of the next slot -> None: end of log; put the fence |
//! | T6 | ProbeTail -> Closed | replayed segment has a higher epoch (Fenced), or CRC/hash link fails (Corrupt) |
//! | T7 | WriteFence -> Idle | fence put -> Created (or slot rule finds ours) |
//! | T8 | WriteFence -> ResolvingSlot | fence put -> AlreadyExists / Ambiguous / Transient |
//! | T9 | Idle -> Batching | first submit |
//! | T10 | Batching -> Batching | further submit |
//! | T11 | Batching -> WritingBlobs | batch closes with content over the inline limit |
//! | T12 | Batching -> SegmentInFlight | batch closes, no large content; segment put |
//! | T13 | WritingBlobs -> WritingBlobs | blob put -> Transient / Ambiguous; re-put |
//! | T14 | WritingBlobs -> SegmentInFlight | every blob stored; segment put |
//! | T15 | SegmentInFlight -> Batching | segment put -> Created, ops waiting |
//! | T16 | SegmentInFlight -> SegmentInFlight | submit while a segment is in flight |
//! | T17 | SegmentInFlight -> ResolvingSlot | segment put -> AlreadyExists / Ambiguous / Transient |
//! | T18 | ResolvingSlot -> SegmentInFlight | slot Get -> None; re-put identical bytes |
//! | T19 | ResolvingSlot -> ResolvingSlot | the slot Get itself fails; retry |
//! | T20 | ResolvingSlot -> Batching or Idle | slot Get -> our writer token; ack as committed |
//! | T21 | ResolvingSlot -> AbsorbZombie | slot Get -> older epoch while writing our fence |
//! | T22 | AbsorbZombie -> WriteFence | older segment replayed; retry fence one slot later |
//! | T23 | ResolvingSlot -> Closed | newer epoch (Fenced); our epoch other nonce, or older epoch while serving (Corrupt) |
//! | T24 | any -> Closed | a Permanent storage error (StoragePermanent), or any other close that is neither T6 nor T23 |
//! | T25 | SegmentInFlight -> Idle | segment put -> Created, nothing waiting |
//! | T26 | LoadCheckpoint -> LoadCheckpoint or ProbeTail | a listed checkpoint is bad (missing, CRC, decode); fall back to an older one or an empty index (`Notice::CheckpointSkipped`) |
//!
//! # Where each is recorded, and the calls made
//!
//! Each occurrence records exactly one T, chosen by its trigger, not its destination, at the
//! site where the owner commits to it (not where a request is merely sent).
//!
//! - **T1** also counts an `Ambiguous` epoch put whose Get shows a rival's record (the same
//!   lost race). A Get showing nothing re-lists after backoff and records nothing: a retry,
//!   like any `Transient` retry, is not a transition.
//! - **T3** is not recorded when the last listed checkpoint was bad and recovery falls back to
//!   an empty index: that occurrence is T26 alone.
//! - **T7** counts both a fence put answered `Created` and the slot rule finding our fence.
//!   **T20** is only for a batch found by the slot rule; it replaces T15/T25 for that batch.
//! - **T15 / T25** are decided after the batch is acked: T15 when the building batch or the
//!   submission queue holds ops, T25 otherwise.
//! - **T9 / T10 / T16** are recorded when an op is added to the building batch (a submission
//!   queued while the building batch is full is counted when it is admitted). With a batch in
//!   flight (writing blobs or its segment) it is T16; otherwise T9 into an empty building
//!   batch and T10 into a non-empty one. Duplicates, exactly-once replays and malformed ops
//!   change no state and record no transition.
//! - **T18** counts the slot rule's re-put for the fence as well as for a batch.
//! - **T19** is a slot Get answered `Transient` or `Ambiguous`; a `Permanent` one is T24.
//! - **T24** is recorded by `close` for every close that is not T6 or T23: a `Permanent`
//!   storage error in any phase, a response of the wrong kind, and the remaining `Corrupt` or
//!   `Fenced` closes (a checkpoint whose epoch is ours or newer, a hash-chain failure applying
//!   our own fence, batch or an absorbed predecessor, an exhausted epoch counter, the
//!   `CloseOnBadCheckpoint` mutation). The current code has no separate checkpoint `last_seq`
//!   check: a checkpoint whose `last_seq` disagrees with the tail fails the chain check when
//!   the tail is replayed, which is T6.
//!
//! # Slot cases
//!
//! Recorded by the slot rule (`classify_slot`) for each read of the awaited slot, and
//! `GetFailed` for each failed slot Get (including a `Permanent` one). A slot holding our
//! writer token with other bytes, or bytes that do not decode, closes `Corrupt` (T23) with no
//! slot case: neither is a row of the slot-rule table.
//!
//! # Outcomes
//!
//! One per ack actually emitted: in `Owner::ack` (a tag acked twice counts once) and for a
//! submission acked `NotCommitted` because the owner is already closed.
use crate::types::Outcome;
use std::fmt;
use std::hash::{Hash, Hasher};

#[cfg(feature = "coverage")]
use std::collections::BTreeMap;

/// An owner state-machine transition, numbered as in the module docs' table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Transition {
    T1,
    T2,
    T3,
    T4,
    T5,
    T6,
    T7,
    T8,
    T9,
    T10,
    T11,
    T12,
    T13,
    T14,
    T15,
    T16,
    T17,
    T18,
    T19,
    T20,
    T21,
    T22,
    T23,
    T24,
    T25,
    T26,
}

impl Transition {
    pub const ALL: [Transition; 26] = {
        use Transition::*;
        [
            T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19,
            T20, T21, T22, T23, T24, T25, T26,
        ]
    };

    /// The trigger, as in the module docs' table.
    pub fn describe(self) -> &'static str {
        use Transition::*;
        match self {
            T1 => "epoch put -> AlreadyExists; relist and claim the next",
            T2 => "epoch put -> Created, or Ambiguous and a Get shows our instance",
            T3 => "a checkpoint loaded and verified, or none listed",
            T4 => "a tail segment replayed (epoch <= ours, CRC and hash link ok)",
            T5 => "Get of the next slot -> None: end of log; put the fence",
            T6 => "replayed segment has a higher epoch (Fenced), or CRC/hash link fails (Corrupt)",
            T7 => "fence put -> Created (or slot rule finds ours)",
            T8 => "fence put -> AlreadyExists / Ambiguous / Transient",
            T9 => "first submit",
            T10 => "further submit",
            T11 => "batch closes with content over the inline limit",
            T12 => "batch closes, no large content; segment put",
            T13 => "blob put -> Transient / Ambiguous; re-put",
            T14 => "every blob stored; segment put",
            T15 => "segment put -> Created, ops waiting",
            T16 => "submit while a segment is in flight",
            T17 => "segment put -> AlreadyExists / Ambiguous / Transient",
            T18 => "slot Get -> None; re-put identical bytes",
            T19 => "the slot Get itself fails; retry",
            T20 => "slot Get -> our writer token; ack as committed",
            T21 => "slot Get -> older epoch while writing our fence",
            T22 => "older segment replayed; retry fence one slot later",
            T23 => {
                "newer epoch (Fenced); our epoch other nonce, or older epoch while serving \
                 (Corrupt)"
            }
            T24 => {
                "a Permanent storage error (StoragePermanent), or any other close that is \
                 neither T6 nor T23"
            }
            T25 => "segment put -> Created, nothing waiting",
            T26 => {
                "a listed checkpoint is bad (missing, CRC, decode); fall back to an older one \
                 or an empty index (Notice::CheckpointSkipped)"
            }
        }
    }
}

/// A row of the slot-rule table (see `owner/resolve.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SlotCase {
    /// Our writer token and our bytes.
    Ours,
    /// Nothing at the slot.
    Empty,
    /// A higher epoch.
    Newer,
    /// A lower epoch while writing our fence (absorbed).
    OlderWhileFencing,
    /// A lower epoch at a batch slot, above our fence.
    OlderAfterFence,
    /// Our epoch under another writer token.
    SameEpochOtherNonce,
    /// The slot Get failed.
    GetFailed,
}

impl SlotCase {
    pub const ALL: [SlotCase; 7] = [
        SlotCase::Ours,
        SlotCase::Empty,
        SlotCase::Newer,
        SlotCase::OlderWhileFencing,
        SlotCase::OlderAfterFence,
        SlotCase::SameEpochOtherNonce,
        SlotCase::GetFailed,
    ];
}

/// The kind of an acked `Outcome`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OutcomeKind {
    Committed,
    Conflict,
    NotCommitted,
    Unknown,
    Expired,
}

impl OutcomeKind {
    pub const ALL: [OutcomeKind; 5] = [
        OutcomeKind::Committed,
        OutcomeKind::Conflict,
        OutcomeKind::NotCommitted,
        OutcomeKind::Unknown,
        OutcomeKind::Expired,
    ];

    pub fn of(o: &Outcome) -> OutcomeKind {
        match o {
            Outcome::Committed { .. } => OutcomeKind::Committed,
            Outcome::Conflict { .. } => OutcomeKind::Conflict,
            Outcome::NotCommitted => OutcomeKind::NotCommitted,
            Outcome::Unknown => OutcomeKind::Unknown,
            Outcome::Expired => OutcomeKind::Expired,
        }
    }
}

/// Anything counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Item {
    Transition(Transition),
    SlotCase(SlotCase),
    Outcome(OutcomeKind),
}

impl Item {
    /// Every item: transitions, then slot cases, then outcome kinds.
    pub fn all() -> Vec<Item> {
        Transition::ALL
            .into_iter()
            .map(Item::Transition)
            .chain(SlotCase::ALL.into_iter().map(Item::SlotCase))
            .chain(OutcomeKind::ALL.into_iter().map(Item::Outcome))
            .collect()
    }
}

impl fmt::Display for Item {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Item::Transition(t) => write!(f, "{t:?}"),
            Item::SlotCase(c) => write!(f, "slot:{c:?}"),
            Item::Outcome(o) => write!(f, "outcome:{o:?}"),
        }
    }
}

/// Per-item counts and transition-pair counts for one owner (or, merged, many).
#[derive(Debug, Clone, Default)]
pub struct Coverage {
    #[cfg(feature = "coverage")]
    counts: BTreeMap<Item, u64>,
    #[cfg(feature = "coverage")]
    pairs: BTreeMap<(Transition, Transition), u64>,
    /// The last transition this owner recorded: the `from` of the next pair.
    #[cfg(feature = "coverage")]
    last: Option<Transition>,
}

impl Coverage {
    /// How often `item` was reached; always 0 with the feature off.
    pub fn count(&self, item: Item) -> u64 {
        #[cfg(feature = "coverage")]
        {
            self.counts.get(&item).copied().unwrap_or(0)
        }
        #[cfg(not(feature = "coverage"))]
        {
            let _ = item;
            0
        }
    }

    /// How often `to` was the transition recorded right after `from`.
    pub fn pair(&self, from: Transition, to: Transition) -> u64 {
        #[cfg(feature = "coverage")]
        {
            self.pairs.get(&(from, to)).copied().unwrap_or(0)
        }
        #[cfg(not(feature = "coverage"))]
        {
            let _ = (from, to);
            0
        }
    }

    /// Every pair taken at least once, in `(from, to)` order.
    pub fn pairs(&self) -> impl Iterator<Item = ((Transition, Transition), u64)> + '_ {
        #[cfg(feature = "coverage")]
        {
            self.pairs.iter().map(|(&p, &n)| (p, n))
        }
        #[cfg(not(feature = "coverage"))]
        {
            std::iter::empty()
        }
    }

    /// Adds `other`'s counts and pairs. The per-owner last transition is not merged.
    pub fn merge(&mut self, other: &Coverage) {
        #[cfg(feature = "coverage")]
        {
            for (&item, &n) in &other.counts {
                *self.counts.entry(item).or_default() += n;
            }
            for (&pair, &n) in &other.pairs {
                *self.pairs.entry(pair).or_default() += n;
            }
        }
        #[cfg(not(feature = "coverage"))]
        let _ = other;
    }

    /// Counts `t`, and the pair (previous transition, `t`).
    #[inline]
    pub(crate) fn record(&mut self, t: Transition) {
        #[cfg(feature = "coverage")]
        {
            *self.counts.entry(Item::Transition(t)).or_default() += 1;
            if let Some(last) = self.last {
                *self.pairs.entry((last, t)).or_default() += 1;
            }
            self.last = Some(t);
        }
        #[cfg(not(feature = "coverage"))]
        let _ = t;
    }

    #[inline]
    pub(crate) fn record_slot(&mut self, c: SlotCase) {
        #[cfg(feature = "coverage")]
        {
            *self.counts.entry(Item::SlotCase(c)).or_default() += 1;
        }
        #[cfg(not(feature = "coverage"))]
        let _ = c;
    }

    #[inline]
    pub(crate) fn record_outcome(&mut self, o: &Outcome) {
        #[cfg(feature = "coverage")]
        {
            *self
                .counts
                .entry(Item::Outcome(OutcomeKind::of(o)))
                .or_default() += 1;
        }
        #[cfg(not(feature = "coverage"))]
        let _ = o;
    }
}

/// Hashes nothing: coverage is an observation, not state.
impl Hash for Coverage {
    fn hash<H: Hasher>(&self, _state: &mut H) {}
}

/// Every `Coverage` is equal to every other: coverage is an observation, not state.
impl PartialEq for Coverage {
    fn eq(&self, _other: &Coverage) -> bool {
        true
    }
}

impl Eq for Coverage {}
