//! The checkpoint trigger (compaction-retention spec section 1.2), as a pure function.
//!
//! A checkpoint is due when the uncheckpointed tail has grown to `ratio` times the size of the
//! last checkpoint (and has at least `min_segments` segments), or when it reaches
//! `max_segments`. The owner's checkpointer uses this today; the compactor will use the same
//! function, so the policy lives apart from either.

/// When to write a checkpoint, and how many to keep.
///
/// The ratio is stored in per-mille so the struct can derive `Hash`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CheckpointPolicy {
    /// Tail bytes must reach `ratio_permille / 1000` times the last checkpoint's size.
    pub ratio_permille: u32,
    /// A tail this long is always due, whatever the ratio says.
    pub max_segments: u64,
    /// The ratio alone never fires on a shorter tail, so a small namespace does not
    /// checkpoint every other segment.
    pub min_segments: u64,
    /// How many of the newest checkpoints thinning keeps. 0 counts as 1: the newest is never
    /// deleted. `u32::MAX` turns thinning off (no listing, no deletes).
    pub keep_checkpoints: u32,
}

impl Default for CheckpointPolicy {
    fn default() -> Self {
        CheckpointPolicy {
            ratio_permille: 500,
            max_segments: 10_000,
            min_segments: 100,
            keep_checkpoints: 2,
        }
    }
}

/// What the trigger looks at.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct TriggerState {
    /// Segments since the last checkpoint (the whole uncheckpointed tail).
    pub tail_segments: u64,
    /// Encoded bytes of those segments.
    pub tail_bytes: u64,
    /// C: the encoded size of the last checkpoint written or loaded, 0 for none.
    pub last_checkpoint_bytes: u64,
}

/// Whether a checkpoint should be written now.
pub fn checkpoint_due(t: &TriggerState, p: &CheckpointPolicy) -> bool {
    // u128: neither product can overflow, whatever the sizes.
    let ratio_met = u128::from(t.tail_bytes) * 1000
        >= u128::from(p.ratio_permille) * u128::from(t.last_checkpoint_bytes);
    (ratio_met && t.tail_segments >= p.min_segments) || t.tail_segments >= p.max_segments
}
