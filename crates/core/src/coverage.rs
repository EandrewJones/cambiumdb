//! Transition coverage: which of its transitions, slot-rule cases and ack outcomes an owner
//! reached, and how often each transition followed another; and which transitions a compactor
//! reached.
//!
//! Counting is behind the `coverage` feature. With it off, `Coverage` holds no data, every
//! recording call is an empty inline body, and every count is 0. Either way the core stays
//! sans-IO and deterministic (`BTreeMap` only). `Coverage` hashes nothing and compares equal to
//! every other `Coverage`, so it never splits a model checker's states.
//!
//! # Transitions
//!
//! The names are those of the slice 1 walkthrough's state machine, with the hardening's T26,
//! retention's T27 (the fence witness), T28 (the failure witness) and T29 (the floor moved
//! past every checkpoint at or above the restart floor), and the fence chase's T30 (the
//! successor check).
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
//! | T7 | WriteFence -> Idle | fence put -> Created (or slot rule finds ours), and the witness shows none |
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
//! | T24 | any -> Closed | a Permanent storage error (StoragePermanent), `HistoryTrimmed`, or any other close that is not T6, T23 or T30 |
//! | T25 | SegmentInFlight -> Idle | segment put -> Created, nothing waiting |
//! | T26 | LoadCheckpoint -> LoadCheckpoint or ProbeTail | a listed checkpoint is bad (missing, CRC, decode); fall back to an older one or an empty index (`Notice::CheckpointSkipped`) |
//! | T27 | CheckFence -> LoadCheckpoint | the fence slot is below the largest history marker's floor (the witness's `trim/` List); restart |
//! | T28 | CheckTrim -> LoadCheckpoint | a replay failure (tail probe or absorb) suspects a slot below the largest history marker's floor; restart |
//! | T29 | LoadCheckpoint -> LoadCheckpoint | no checkpoint at or above the restart floor loads, and a larger trim marker is listed; restart |
//! | T30 | Serving -> Closed | the successor check found `epoch/<e+1>`; Fenced |
//!
//! # Compactor transitions
//!
//! The compactor's phases are `Idle`, `Waiting`, `Load`, `Follow`, `Write`, `Gc` and
//! `Closed`. Its transitions are counted as items only: no pairs, and they do not move the
//! owner's previous-transition pointer.
//!
//! | C | From -> to | Trigger |
//! |---|---|---|
//! | C1 | Idle -> Waiting | trigger due (or first start); `WantGrant` |
//! | C2 | Waiting -> Load | `Grant` without a resident index |
//! | C3 | Waiting -> Follow | `Grant` with a resident index |
//! | C4 | Load -> Load | a listed checkpoint is bad; try older |
//! | C5 | Load -> Follow | checkpoint loaded or none |
//! | C6 | Follow -> Write | tail applied; encode, verify, List |
//! | C7 | Write -> Idle | checkpoint, read-back and summary done; `Released` |
//! | C8 | Write -> Load | a listed checkpoint at or above ours; reload |
//! | C9 | any -> Idle | chain or decode failure; `CompactorReloaded`; index dropped |
//! | C10 | Idle -> Idle | fallback poll found new slots |
//! | C11 | any -> Closed | `Permanent` storage error, or any other close |
//! | C12 | Write -> Gc | a finished write with `log_retention` set; garbage collection starts |
//! | C13 | Gc -> Idle | a floor was chosen and its plan carried out; `Notice::GcPass` |
//! | C14 | Gc -> Idle | nothing to trim (fewer eligible checkpoints than kept) or aborted (the floor's summary is not at hand) |
//!
//! Recorded by trigger, where the compactor commits to it:
//!
//! - **C1** is also the first start (`Compactor::new`), which asks for the first grant.
//! - **C2 / C3** are chosen by the `Grant`: with a resident index it is C3, even when that
//!   index is already complete and the build ends at once (no tail to read), and even when
//!   the grant then goes straight to writing.
//! - **C5** counts both a loaded checkpoint and an empty index after the listed ones failed.
//! - **C6** is recorded when the write starts, so a grant that finds a resident index
//!   complete and due records C3 then C6.
//! - **C7** is a finished write only. A write that gives up (the read-back differed, or an
//!   existing checkpoint was not equivalent) also returns to idle but records nothing; a
//!   read-back that differed emits `Notice::CheckpointSkipped` (`Damaged`).
//! - **C9** is recorded by every dropped index with a `CompactorReloaded` notice (a segment
//!   failing its checks, a notified slot found empty).
//! - **C10** is one per slot the poll finds.
//! - **C11** is recorded for every close, not only `Permanent`: a compactor also closes
//!   `Corrupt` on an encoding that does not decode to itself, and on a response of the wrong
//!   kind.
//! - **C12** follows C7: a finished write records C7, then C12 when log retention is on. A
//!   write that gives up or reloads (C8) runs no GC.
//! - **C13** counts a pass whose plan was empty too: it still reports `Notice::GcPass`.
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
//! - **T7** counts both a fence put answered `Created` and the slot rule finding our fence, once
//!   the fence witness lets it stand (`CheckFence` is the `WriteFence -> Idle` edge's last
//!   step, not a transition of its own). **T20** is only for a batch found by the slot rule; it
//!   replaces T15/T25 for that batch.
//! - **T27** is recorded when the fence witness restarts recovery: its `trim/` List showed a
//!   history marker whose floor is above our fence slot (a marker at or below it lets the
//!   fence stand, T7). Every restart (T27, T28, T29) emits `Notice::RecoveryRestarted` and
//!   counts toward `max_recovery_restarts`; the `HistoryTrimmed` close once they are used up
//!   is T24.
//! - **T28** is recorded when the failure witness restarts recovery: replay (the tail probe,
//!   or the slot rule absorbing a predecessor) met a failure that would close `Corrupt`, and
//!   the `trim/` List showed a history marker whose floor is above the suspect slot (for a
//!   `prev_hash` break, the slot before the one that broke). Without one the failure closes
//!   `Corrupt`, counted T6 in the probe and T24 in the absorb.
//! - **T29** is recorded when, after a restart, no checkpoint at or above the restart floor
//!   loads (each one T26) and the `trim/` List shows a history marker with a higher floor:
//!   GC moved past them. The same marker closes `Corrupt`, counted T24 (every checkpoint at
//!   or above the floor is damaged).
//! - **T15 / T25** are decided after the batch is acked: T15 when the building batch or the
//!   submission queue holds ops, T25 otherwise.
//! - **T9 / T10 / T16** are recorded when an op is added to the building batch (a submission
//!   queued while the building batch is full is counted when it is admitted). With a batch in
//!   flight (writing blobs or its segment) it is T16; otherwise T9 into an empty building
//!   batch and T10 into a non-empty one. Duplicates, exactly-once replays and malformed ops
//!   change no state and record no transition.
//! - **T18** counts the slot rule's re-put for the fence as well as for a batch.
//! - **T19** is a slot Get answered `Transient` or `Ambiguous`; a `Permanent` one is T24.
//! - **T30** is recorded when the owner closes `Fenced` because its successor check (a Get of
//!   `epoch/<e+1>` with every `epoch_check_every`th batch) found an object there: at once when
//!   no segment put is in flight (nothing in flight, or its blobs still pending), else right
//!   after that put settles as ours (following T15, T20 or T25). A put the slot rule finds
//!   holding the successor's fence closes T23 instead, as without the check.
//! - **T24** is recorded by `close` for every close that is not T6, T23 or T30: a `Permanent`
//!   storage error in any phase, a response of the wrong kind, `HistoryTrimmed`, and the
//!   remaining `Corrupt` or `Fenced` closes (a checkpoint whose epoch is ours or newer, a
//!   hash-chain failure applying our own fence, batch or an absorbed predecessor, an exhausted
//!   epoch counter, the `CloseOnBadCheckpoint` mutation). The current code has no separate
//!   checkpoint `last_seq` check: a checkpoint whose `last_seq` disagrees with the tail fails
//!   the chain check when the tail is replayed, which is T6.
//!
//! # Slot cases
//!
//! Recorded by the slot rule (`classify_slot`) for each read of the awaited slot, and
//! `GetFailed` for each failed slot Get (including a `Permanent` one). A slot holding our
//! writer token with other bytes, or bytes that do not decode, closes `Corrupt` (T23) with no
//! slot case: neither is a row of the slot-rule table. Undecodable bytes at the fence's slot
//! first go to the failure witness, which may restart instead (T28).
//!
//! # Outcomes
//!
//! One per ack actually emitted: in `Owner::ack` (a tag acked twice counts once) and for a
//! submission acked `NotCommitted` because the owner is already closed.
//!
//! # Reader items
//!
//! Counted by core's `reader` (spec section 3.6.6), each reader in its own `Coverage`:
//! `Retried` once per `state_at` attempt started after a re-list that differed; one of
//! `Trimmed` (clause 1), `Busy` (clause 2) or `Corrupt` (clause 3) per failed read that listed
//! `trim/` (a `state_at` or a value read). A read that ends on a storage error records nothing.
//!
//! # Damage items
//!
//! Counted by a harness that injects damage into the store on purpose (the simulator's damage
//! phase, spec section 3.6.10), never by core itself: `Reader` when a read after the damage
//! surfaced it as `Corrupt`, `Open` when an owner opened after the damage closed `Corrupt`.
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
    T27,
    T28,
    T29,
    T30,
}

impl Transition {
    pub const ALL: [Transition; 30] = {
        use Transition::*;
        [
            T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19,
            T20, T21, T22, T23, T24, T25, T26, T27, T28, T29, T30,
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
            T7 => "fence put -> Created (or slot rule finds ours), and the witness shows none",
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
                 not T6, T23 or T30"
            }
            T25 => "segment put -> Created, nothing waiting",
            T26 => {
                "a listed checkpoint is bad (missing, CRC, decode); fall back to an older one \
                 or an empty index (Notice::CheckpointSkipped)"
            }
            T27 => "the fence slot is below the largest history marker's floor; restart",
            T28 => {
                "a replay failure suspects a slot below the largest history marker's floor; restart"
            }
            T29 => {
                "no checkpoint at or above the restart floor loads, and a larger trim marker is \
                 listed; restart"
            }
            T30 => "the successor check found epoch/<e+1>; Fenced",
        }
    }
}

/// A compactor state-machine transition, numbered as in the module docs' table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CompactorTransition {
    C1,
    C2,
    C3,
    C4,
    C5,
    C6,
    C7,
    C8,
    C9,
    C10,
    C11,
    C12,
    C13,
    C14,
}

impl CompactorTransition {
    pub const ALL: [CompactorTransition; 14] = {
        use CompactorTransition::*;
        [C1, C2, C3, C4, C5, C6, C7, C8, C9, C10, C11, C12, C13, C14]
    };

    /// The trigger, as in the module docs' table.
    pub fn describe(self) -> &'static str {
        use CompactorTransition::*;
        match self {
            C1 => "trigger due (or first start); WantGrant",
            C2 => "Grant without a resident index",
            C3 => "Grant with a resident index",
            C4 => "a listed checkpoint is bad; try older",
            C5 => "checkpoint loaded or none",
            C6 => "tail applied; encode, verify, List",
            C7 => "checkpoint, read-back and summary done; Released",
            C8 => "a listed checkpoint at or above ours; reload",
            C9 => "chain or decode failure; CompactorReloaded; index dropped",
            C10 => "fallback poll found new slots",
            C11 => "a storage error that is Permanent (or another close)",
            C12 => "a finished write with log retention on; garbage collection starts",
            C13 => "a GC pass carried out its plan; GcPass",
            C14 => "a GC pass with nothing to trim, or aborted",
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

/// A reader event (module docs, "Reader items").
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReaderItem {
    /// A `state_at` attempt started after a re-list showed other qualifying checkpoints.
    Retried,
    /// A failed read below the largest marker's `last_seq`: `Trimmed` (clause 1).
    Trimmed,
    /// A `state_at` whose re-list differed after every attempt: `Busy` (clause 2).
    Busy,
    /// A failed read no marker explains: `Corrupt` (clause 3).
    Corrupt,
}

impl ReaderItem {
    pub const ALL: [ReaderItem; 4] = [
        ReaderItem::Retried,
        ReaderItem::Trimmed,
        ReaderItem::Busy,
        ReaderItem::Corrupt,
    ];
}

/// Injected damage surfaced as `Corrupt` (module docs, "Damage items").
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DamageItem {
    /// A read after the damage returned `Corrupt`.
    Reader,
    /// An owner that opened after the damage closed `Corrupt`.
    Open,
}

impl DamageItem {
    pub const ALL: [DamageItem; 2] = [DamageItem::Reader, DamageItem::Open];
}

/// Anything counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Item {
    Transition(Transition),
    SlotCase(SlotCase),
    Outcome(OutcomeKind),
    Compactor(CompactorTransition),
    Reader(ReaderItem),
    Damage(DamageItem),
}

impl Item {
    /// Every item: transitions, then slot cases, outcome kinds, compactor transitions, reader
    /// items, then damage items.
    pub fn all() -> Vec<Item> {
        Transition::ALL
            .into_iter()
            .map(Item::Transition)
            .chain(SlotCase::ALL.into_iter().map(Item::SlotCase))
            .chain(OutcomeKind::ALL.into_iter().map(Item::Outcome))
            .chain(CompactorTransition::ALL.into_iter().map(Item::Compactor))
            .chain(ReaderItem::ALL.into_iter().map(Item::Reader))
            .chain(DamageItem::ALL.into_iter().map(Item::Damage))
            .collect()
    }
}

impl fmt::Display for Item {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Item::Transition(t) => write!(f, "{t:?}"),
            Item::SlotCase(c) => write!(f, "slot:{c:?}"),
            Item::Outcome(o) => write!(f, "outcome:{o:?}"),
            Item::Compactor(c) => write!(f, "{c:?}"),
            Item::Reader(r) => write!(f, "reader:{r:?}"),
            Item::Damage(d) => write!(f, "damage:{d:?}"),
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
    pub(crate) fn record_compactor(&mut self, c: CompactorTransition) {
        #[cfg(feature = "coverage")]
        {
            *self.counts.entry(Item::Compactor(c)).or_default() += 1;
        }
        #[cfg(not(feature = "coverage"))]
        let _ = c;
    }

    #[inline]
    pub(crate) fn record_reader(&mut self, r: ReaderItem) {
        #[cfg(feature = "coverage")]
        {
            *self.counts.entry(Item::Reader(r)).or_default() += 1;
        }
        #[cfg(not(feature = "coverage"))]
        let _ = r;
    }

    /// Counts injected damage surfaced as `Corrupt`; for a harness that injects it (module
    /// docs, "Damage items").
    #[inline]
    pub fn record_damage(&mut self, d: DamageItem) {
        #[cfg(feature = "coverage")]
        {
            *self.counts.entry(Item::Damage(d)).or_default() += 1;
        }
        #[cfg(not(feature = "coverage"))]
        let _ = d;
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
