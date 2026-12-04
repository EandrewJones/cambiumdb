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
    ///
    /// Unit: per-mille (500 is a ratio of 0.5). Default: 500. Safe range: 250 to 2,000.
    ///
    /// Trades: recovery tail against checkpoint bytes; write amplification is at most
    /// `1000 / ratio_permille`.
    pub ratio_permille: u32,
    /// A tail this long is always due, whatever the ratio says.
    ///
    /// Unit: segments. Default: 10,000. Safe range: 1,000 to 50,000.
    ///
    /// Trades: worst recovery tail against checkpoint rate.
    pub max_segments: u64,
    /// The ratio alone never fires on a shorter tail, so a small namespace does not
    /// checkpoint every other segment.
    ///
    /// Unit: segments. Default: 100. Safe range: 10 to 1,000.
    ///
    /// Trades: checkpoint PUTs on small namespaces against their tail.
    pub min_segments: u64,
    /// How many of the newest checkpoints thinning keeps. 0 counts as 1: the newest is never
    /// deleted. `u32::MAX` turns thinning off (no listing, no deletes).
    ///
    /// Unit: checkpoints. Default: 2. Safe range: 1 to 5.
    ///
    /// Trades: checkpoint storage against fallback depth and `state_at` speed.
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
