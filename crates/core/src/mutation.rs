//! Deliberate bugs for proving the simulator's invariant checker is not vacuous. Only built
//! with the `mutation-testing` feature; without it this module and every mutation point
//! compile to nothing.
//!
//! The switch is per thread, so tests running in parallel each choose their own, and it is
//! off (`None`) unless a test turns it on.
use crate::types::Epoch;
use std::cell::Cell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    /// Acks a batch's waiters as soon as its segment put is issued, before it is durable.
    AckBeforeDurable,
    /// The compactor writes checkpoints without the `outcomes` map (exactly-once state lost on
    /// recovery).
    CheckpointOmitsOutcomes,
    /// Issues the segment put alongside its blob puts instead of after them.
    SegmentBeforeBlobs,
    /// While serving, absorbs a higher epoch found at a batch slot instead of closing Fenced.
    HigherEpochAbsorbable,
    /// Closes Corrupt on a bad checkpoint instead of falling back.
    CloseOnBadCheckpoint,
    /// Computes a frozen segment's expiry cutoff without the `max` with the frozen cutoff, so
    /// a header may record a lower cutoff than the segment before it.
    ExpiryCutoffNotMonotone,
    /// Skips admission's expiry check: an op id below the frozen cutoff is evaluated and
    /// logged instead of acked `Expired`.
    ExpiryIgnoredOnAdmit,
    /// The compactor's thinning deletes every listed checkpoint, the newest included.
    ThinningDeletesNewest,
    /// The compactor puts its checkpoint without listing `ckpt/` first, so a lagging one
    /// writes behind a newer checkpoint.
    CompactorSkipsListBeforeCheckpoint,
    /// The compactor puts the summary before reading the checkpoint back, so a checkpoint that
    /// did not read back intact can be eligible.
    SummaryBeforeReadBack,
    /// GC planning forgets the kept fences: epoch-start segments at or below the floor are
    /// planned for deletion.
    GcDeletesFences,
    /// GC planning forgets the floor's pins: segments with live inline entries and live blobs
    /// at or below the floor are planned for deletion.
    GcIgnoresPins,
    /// GC eligibility counts every listed checkpoint, summarised or not, so a checkpoint
    /// whose pins are unknown can become the floor.
    GcUsesUnsummarisedFloor,
    /// The owner serves as soon as its fence lands, without the fence witness's `trim/` List,
    /// so a fence put into a hole that log retention made is served as history.
    SkipFenceWitness,
    /// Recovery closes `Corrupt` on a replay failure at once, without the failure witness's
    /// `trim/` List, so an owner that replayed a stale owner's junk fence in a GC hole closes
    /// instead of restarting.
    BreakClosesCorrupt,
    /// A GC pass never puts its history marker: it deletes with no marker covering the keys.
    SkipTrimMarker,
    /// A GC pass sends its deletes together with its marker put, not after the marker is
    /// confirmed.
    DeleteBeforeMarker,
    /// The core reader classifies every failed read `Corrupt`, whatever the `trim/` listing
    /// shows.
    ReaderIgnoresMarker,
    /// The core reader compares a read's seq with the largest history marker's segment `F_g`
    /// instead of its `last_seq` `q_g`, so a read at a seq in `[q_g, F_g)` that meets damage
    /// reads `Trimmed`.
    ReaderTrimmedAbove,
    /// The owner ignores a claim its successor check finds at `epoch/<e+1>` (as if the Get had
    /// found nothing), so a busy old owner keeps winning slots from its successor's fence.
    SkipSuccessorClose,
}

thread_local! {
    static ACTIVE: Cell<Option<Mutation>> = const { Cell::new(None) };
}

/// Turns one mutation on for the current thread, or all off with `None`.
pub fn set(m: Option<Mutation>) {
    ACTIVE.with(|a| a.set(m));
}

pub(crate) fn on(m: Mutation) -> bool {
    ACTIVE.with(|a| a.get() == Some(m))
}

/// `HigherEpochAbsorbable`'s condition: a slot that may not absorb a predecessor (a batch slot)
/// holds a `found` epoch above `ours`. Kept here, with the other deliberate bugs, so the
/// mutation sweep (which skips this file) does not mutate the injected bug itself.
pub(crate) fn absorbs_higher_epoch(found: Epoch, ours: Epoch, absorbable: bool) -> bool {
    on(Mutation::HigherEpochAbsorbable) && found > ours && !absorbable
}
