//! Garbage-collection planning from checkpoint summaries (spec sections 3.1 to 3.3). Pure:
//! the compactor lists and reads, these functions decide what to delete, and the compactor
//! issues the deletes in the order given.
//!
//! The floor F is the segment of the oldest of the newest `keep_checkpoints` eligible
//! checkpoints. Strictly below it, GC deletes a log slot unless the floor's summary pins it
//! (live inline entries) or it starts an epoch (a kept fence); the floor's own slot `log/F` is
//! always kept. At or below it, GC deletes a blob unless the floor's summary pins it.
//!
//! Why `log/F` stays: were it deleted, a stale recovering owner could fence a junk segment into it,
//! and another owner replaying from an older checkpoint would read that junk as history and fence
//! at F + 1, where no checkpoint at or above its fence witnesses the hole. With `log/F` kept, a
//! hole is always strictly below a checkpoint, so any fence in one, and any fence built on a replay
//! through one, is witnessed. Strictly below the floor's checkpoint it deletes checkpoints and
//! summaries, each checkpoint before its summary, and last the `trim/` markers of the checkpoints
//! it deleted (spec section 3.6.4). Nothing outside the namespace's `log/`, `blob/`, `ckpt/`,
//! `sum/` and `trim/` is ever planned, so `epoch/` objects are never deleted.
//!
//! **Trim markers** (spec section 3.6). The compactor puts the history marker `trim/F-q` of the
//! floor it chose, and has it confirmed, before it sends any delete of a plan. A plan never
//! deletes a marker at or above its own floor, so the largest marker of each kind is never
//! deleted. [`largest_markers`] reads a `trim/` listing as readers and recovery do.
use crate::keys::{self, MarkerKind};
use crate::storage::Key;
use crate::types::{CheckpointSummary, Namespace, SegNo, Seq};
use std::collections::BTreeSet;

/// `CompactorConfig::log_retention`: delete history below the floor while keeping at least
/// `keep_checkpoints` eligible checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LogRetention {
    pub keep_checkpoints: u32,
}

/// The largest marker of each kind in one `trim/` listing, as `(segment, last_seq)` pairs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Markers {
    /// G: the largest history marker, the floor of the highest GC pass that confirmed one.
    pub history: Option<(SegNo, Seq)>,
    /// K: the largest checkpoint marker, the highest cut of a thinning with log retention off.
    pub checkpoint: Option<(SegNo, Seq)>,
}

/// The maximum parsed pair of each kind in `listed`. Order-independent (S3 Express lists
/// unordered); keys that are not markers are ignored.
pub fn largest_markers(listed: &[Key]) -> Markers {
    let mut out = Markers::default();
    for (s, q, kind) in listed.iter().filter_map(keys::parse_trim) {
        let slot = match kind {
            MarkerKind::History => &mut out.history,
            MarkerKind::Checkpoint => &mut out.checkpoint,
        };
        *slot = (*slot).max(Some((s, q)));
    }
    out
}

/// The listed markers of either kind strictly below `floor`, in key order.
fn markers_below(ns: &Namespace, listed: &[Key], floor: (SegNo, Seq)) -> BTreeSet<Key> {
    let prefix = keys::trim_prefix(ns);
    listed
        .iter()
        .filter(|k| k.as_str().starts_with(prefix.as_str()))
        .filter(|k| keys::parse_trim(k).is_some_and(|(s, q, _)| (s, q) < floor))
        .cloned()
        .collect()
}

/// Both markers of each checkpoint in `deleted`, ascending: deleting a missing one is free.
fn markers_of(ns: &Namespace, deleted: impl IntoIterator<Item = (SegNo, Seq)>) -> Vec<Key> {
    deleted
        .into_iter()
        .flat_map(|(s, q)| [keys::trim(ns, s, q), keys::trim_ckpt(ns, s, q)])
        .collect()
}

/// The listed checkpoints that have a summary, newest first: the eligible ones, given that
/// the caller holds only summaries whose `checkpoint_sha256` it has checked. A checkpoint
/// without a summary (its compactor crashed between the two puts) has unknown pins and is
/// never eligible; a summary whose checkpoint is not listed is not eligible either.
pub fn eligible_newest_first(
    listed_ckpts: &[Key],
    summaries: &[CheckpointSummary],
) -> Vec<(SegNo, Seq)> {
    let summarised: BTreeSet<(SegNo, Seq)> =
        summaries.iter().map(|s| (s.segment, s.last_seq)).collect();
    #[cfg(feature = "mutation-testing")]
    let any_listed = crate::mutation::on(crate::mutation::Mutation::GcUsesUnsummarisedFloor);
    #[cfg(not(feature = "mutation-testing"))]
    let any_listed = false;
    let eligible: BTreeSet<(SegNo, Seq)> = listed_ckpts
        .iter()
        .filter_map(keys::parse_ckpt)
        .filter(|c| any_listed || summarised.contains(c))
        .collect();
    eligible.into_iter().rev().collect()
}

/// Eligible = a checkpoint key with a summary whose sha matches (the caller checked the sha).
///
/// The floor: the oldest of the newest `keep` eligible checkpoints, or `None` while fewer
/// than `keep` are eligible. `keep` 0 acts as 1, since the newest is never deleted. The input
/// order does not matter.
pub fn choose_floor(keep: u32, eligible_newest_first: &[(SegNo, Seq)]) -> Option<(SegNo, Seq)> {
    let newest_first: BTreeSet<(SegNo, Seq)> = eligible_newest_first.iter().copied().collect();
    let keep = usize::try_from(keep.max(1)).unwrap_or(usize::MAX);
    newest_first.into_iter().rev().nth(keep - 1)
}

/// What one GC pass deletes, in order, and what the floor's pins hold back.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcPlan {
    pub delete: Vec<Key>,
    /// Segments at or below the floor kept because they hold live inline entries.
    pub pinned_segments: u64,
    /// Bytes those pins hold. A summary carries no sizes, so the planners leave this 0 and
    /// the caller fills it from what it knows (the compactor: the pinned segments' sizes it
    /// has seen, a lower bound).
    pub pinned_bytes: u64,
}

/// What the floor's summary says may not be deleted at or below it.
struct Keep {
    floor: SegNo,
    segments: BTreeSet<SegNo>,
    blobs: BTreeSet<(SegNo, [u8; 32])>,
}

impl Keep {
    fn new(floor: &CheckpointSummary) -> Keep {
        #[cfg(feature = "mutation-testing")]
        let (no_fences, no_pins) = (
            crate::mutation::on(crate::mutation::Mutation::GcDeletesFences),
            crate::mutation::on(crate::mutation::Mutation::GcIgnoresPins),
        );
        #[cfg(not(feature = "mutation-testing"))]
        let (no_fences, no_pins) = (false, false);
        let mut segments = BTreeSet::new();
        if !no_fences {
            segments.extend(floor.epoch_starts.iter().copied());
        }
        let mut blobs = BTreeSet::new();
        if !no_pins {
            segments.extend(floor.pinned_segments.iter().copied());
            blobs.extend(floor.pinned_blobs.iter().copied());
        }
        Keep {
            floor: floor.segment,
            segments,
            blobs,
        }
    }

    fn may_delete_slot(&self, s: SegNo) -> bool {
        s.0 >= 1 && s < self.floor && !self.segments.contains(&s)
    }

    fn may_delete_blob(&self, b: &(SegNo, [u8; 32])) -> bool {
        b.0 .0 >= 1 && b.0 <= self.floor && !self.blobs.contains(b)
    }

    fn plan(&self, delete: Vec<Key>, floor: &CheckpointSummary) -> GcPlan {
        GcPlan {
            delete,
            pinned_segments: floor.pinned_segments.len() as u64,
            pinned_bytes: 0,
        }
    }
}

/// Steady state: slots in `[prev_floor, floor)` by number (the previous floor's own slot was
/// kept while it was the floor; this floor's is kept now), blobs from summaries'
/// `blobs_written` in `(prev_floor, floor]`, then checkpoints and summaries below the floor
/// (checkpoint before its summary), then both `trim/` markers of each checkpoint it deletes
/// (spec section 3.6.4: the previous floor's marker goes this way, with no listing).
///
/// `written` are the summaries whose `blobs_written` cover the range (the floor's own is read
/// too). Blobs orphaned by owners that lost their slot are in no summary; the sweep finds them.
/// Listed keys that are not this namespace's checkpoints or summaries are ignored.
///
/// `prev_pins` is the previous floor's summary, if known: the segments and blobs it pinned
/// that this floor no longer pins (their values were overwritten since) are deleted too, so
/// they do not wait for the next sweep. They are below the floor and unpinned by it, so the
/// same rule as for the range makes them safe.
pub fn plan_range(
    ns: &Namespace,
    prev_floor: SegNo,
    floor: &CheckpointSummary,
    written: &[CheckpointSummary],
    listed_ckpts: &[Key],
    listed_sums: &[Key],
    prev_pins: Option<&CheckpointSummary>,
) -> GcPlan {
    let keep = Keep::new(floor);
    let in_range = |s: SegNo| s > prev_floor;
    let unpinned = prev_pins.map_or(&[][..], |p| &p.pinned_segments[..]);
    let slots: BTreeSet<SegNo> = (prev_floor.0.max(1)..floor.segment.0)
        .map(SegNo)
        .chain(unpinned.iter().copied())
        .filter(|&s| keep.may_delete_slot(s))
        .collect();
    let mut delete: Vec<Key> = slots.into_iter().map(|s| keys::log(ns, s)).collect();
    let unpinned_blobs = prev_pins.map_or(&[][..], |p| &p.pinned_blobs[..]);
    let blobs: BTreeSet<(SegNo, [u8; 32])> = written
        .iter()
        .chain([floor])
        .flat_map(|s| s.blobs_written.iter().copied())
        .filter(|b| in_range(b.0))
        .chain(unpinned_blobs.iter().copied())
        .filter(|b| keep.may_delete_blob(b))
        .collect();
    delete.extend(blobs.iter().map(|(s, h)| keys::blob(ns, *s, h)));

    // Below the floor's checkpoint: (pair, is_summary), so each checkpoint sorts before its
    // summary.
    let below = |k: &Key, prefix: &Key, parse: fn(&Key) -> Option<(SegNo, Seq)>| {
        k.as_str()
            .starts_with(prefix.as_str())
            .then(|| parse(k))
            .flatten()
            .filter(|&c| c < (floor.segment, floor.last_seq))
    };
    let ckpt_prefix = keys::ckpt_prefix(ns);
    let sum_prefix = keys::sum_prefix(ns);
    let old: BTreeSet<((SegNo, Seq), bool)> = listed_ckpts
        .iter()
        .filter_map(|k| below(k, &ckpt_prefix, keys::parse_ckpt))
        .map(|c| (c, false))
        .chain(
            listed_sums
                .iter()
                .filter_map(|k| below(k, &sum_prefix, keys::parse_sum))
                .map(|c| (c, true)),
        )
        .collect();
    let deleted_ckpts: Vec<(SegNo, Seq)> = old
        .iter()
        .filter(|(_, is_sum)| !is_sum)
        .map(|(c, _)| *c)
        .collect();
    delete.extend(old.into_iter().map(|((s, q), is_sum)| {
        if is_sum {
            keys::sum(ns, s, q)
        } else {
            keys::ckpt(ns, s, q)
        }
    }));
    delete.extend(markers_of(ns, deleted_ckpts));
    keep.plan(delete, floor)
}

/// Sweep: every log slot listed below the floor, and every blob listed at or below it, that is
/// neither pinned nor an epoch start; then every listed marker of either kind strictly below
/// the floor's `(segment, last_seq)` (never the pass's own, nor a racing pass's higher one).
///
/// `listed_log` and `listed_blobs` are what Lists of [`prefixes_at_or_below`] on `log/` and
/// `blob/` returned, `listed_trim` a List of `trim/`. Log slots come first, then blobs, each
/// ascending, then the markers. Listed keys that are not this namespace's log slots, blobs or
/// markers are ignored.
pub fn plan_sweep(
    ns: &Namespace,
    floor: &CheckpointSummary,
    listed_log: &[Key],
    listed_blobs: &[Key],
    listed_trim: &[Key],
) -> GcPlan {
    let keep = Keep::new(floor);
    let log_prefix = keys::log_prefix(ns);
    let blob_prefix = keys::blob_prefix(ns);
    let slots: BTreeSet<SegNo> = listed_log
        .iter()
        .filter(|k| k.as_str().starts_with(log_prefix.as_str()))
        .filter_map(keys::parse_number)
        .map(SegNo)
        .filter(|&s| keep.may_delete_slot(s))
        .collect();
    let blobs: BTreeSet<(SegNo, [u8; 32])> = listed_blobs
        .iter()
        .filter(|k| k.as_str().starts_with(blob_prefix.as_str()))
        .filter_map(keys::parse_blob)
        .filter(|b| keep.may_delete_blob(b))
        .collect();
    let mut delete: Vec<Key> = slots.into_iter().map(|s| keys::log(ns, s)).collect();
    delete.extend(blobs.iter().map(|(s, h)| keys::blob(ns, *s, h)));
    delete.extend(markers_below(
        ns,
        listed_trim,
        (floor.segment, floor.last_seq),
    ));
    keep.plan(delete, floor)
}

/// Digit prefixes of 20-digit slot keys that cover exactly 1..=floor, for Lists below the floor
/// (the sweep keeps `log/<floor>` itself; blobs keyed to the floor slot may go).
///
/// Each is `base` followed by the leading digits of a block of `10^k` slots that lies wholly
/// in `1..=floor`; the blocks are disjoint and there are at most about `9 * 2 * 20` of them.
/// Empty when `floor` is 0.
pub fn prefixes_at_or_below(base: &Key, floor: SegNo) -> Vec<Key> {
    const DIGITS: u32 = 20;
    let mut out = Vec::new();
    let mut x: u64 = 1;
    while x <= floor.0 {
        // The largest block 10^k aligned at x that ends at or below the floor.
        // 10^20 overflows u64, which ends the loop before a block could need 21 digits.
        let mut k = 0;
        while let Some(size) = 10u64.checked_pow(k + 1) {
            let fits =
                x.is_multiple_of(size) && x.checked_add(size - 1).is_some_and(|end| end <= floor.0);
            if !fits {
                break;
            }
            k += 1;
        }
        let digits = format!("{x:020}");
        let prefix = format!("{}{}", base.as_str(), &digits[..(DIGITS - k) as usize]);
        out.push(Key::new(prefix).expect("a key under a valid base"));
        match x.checked_add(10u64.pow(k)) {
            Some(next) => x = next,
            None => break,
        }
    }
    out
}
