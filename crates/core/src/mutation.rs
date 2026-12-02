//! Deliberate bugs for proving the simulator's invariant checker is not vacuous. Only built
//! with the `mutation-testing` feature; without it this module and every mutation point
//! compile to nothing.
//!
//! The switch is per thread, so tests running in parallel each choose their own, and it is
//! off (`None`) unless a test turns it on.
use std::cell::Cell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    /// Acks a batch's waiters as soon as its segment put is issued, before it is durable.
    AckBeforeDurable,
    /// Writes checkpoints without the `outcomes` map (exactly-once state lost on recovery).
    CheckpointOmitsOutcomes,
    /// Issues the segment put alongside its blob puts instead of after them.
    SegmentBeforeBlobs,
    /// While serving, absorbs a higher epoch found at a batch slot instead of closing Fenced.
    HigherEpochAbsorbable,
    /// Closes Corrupt on a bad checkpoint instead of falling back.
    CloseOnBadCheckpoint,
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
