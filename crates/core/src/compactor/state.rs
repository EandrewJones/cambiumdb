//! The compactor's phases and the bookkeeping each one carries.
//!
//! `Waiting` and `Idle` hold no grant; `Load`, `Follow` and `Write` hold one, which ends with
//! `Released`. Entering a phase forgets every outstanding request and retry timer of
//! the previous one, so a late response to an abandoned request is ignored.
use crate::checkpoint_policy::TriggerState;
use crate::index::Index;
use crate::storage::{Key, StorageRequest};
use crate::tail::TailReader;
use crate::types::*;
use bytes::Bytes;
use std::collections::BTreeMap;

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
    /// Granted: writing a checkpoint of the built index, its summary, then (log retention off)
    /// thinning.
    Write(Box<Write>),
    /// No grant (released when the write finished): a garbage-collection pass, with log
    /// retention on (module `gc`).
    Gc(Box<Gc>),
    Closed,
}

impl Phase {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Phase::Idle => "idle",
            Phase::Waiting => "waiting",
            Phase::Load(_) => "load",
            Phase::Follow(_) => "follow",
            Phase::Write(_) => "write",
            Phase::Gc(_) => "gc",
            Phase::Closed => "closed",
        }
    }

    /// Whether a grant is held.
    pub(crate) fn building(&self) -> bool {
        matches!(self, Phase::Load(_) | Phase::Follow(_) | Phase::Write(_))
    }
}

/// The listed checkpoints not yet tried.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LoadState {
    /// Ascending, so `pop` yields the newest.
    pub(crate) remaining: Vec<(SegNo, Seq)>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Build {
    pub(crate) index: Index,
    pub(crate) reader: TailReader,
}

/// One checkpoint being written (spec section 2.1, steps 3 to 7).
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Write {
    /// The index the checkpoint is of; it becomes resident again afterwards.
    pub(crate) index: Index,
    /// `ckpt/<segment>-<last_seq>`: the index's last segment.
    pub(crate) segment: SegNo,
    /// What `ckpt/<segment>` holds or will hold: our encoding, or an equivalent one found
    /// there.
    pub(crate) bytes: Bytes,
    /// The previous checkpoint's segment (0 for none), for the summary.
    pub(crate) covers_from: SegNo,
    /// Blob refs in segments `(covers_from, segment]`, for the summary.
    pub(crate) blobs_written: Vec<(SegNo, [u8; 32])>,
    /// The tail bytes counted when it was encoded: subtracted once it is present.
    pub(crate) counted_bytes: u64,
    /// The checkpoint is stored and was read back equal to `bytes`.
    pub(crate) read_back: bool,
    /// The summary is stored.
    pub(crate) summarised: bool,
    /// The checkpoints step 3 listed, ascending; `None` if it did not list.
    pub(crate) listed: Option<Vec<(SegNo, Seq)>>,
    /// Thinning: the checkpoints to delete, ascending, and the checkpoint below which they
    /// are, whose marker `trim/<cut>-ckpt` is confirmed before the first delete.
    pub(crate) doomed: Vec<(SegNo, Seq)>,
    pub(crate) cut: (SegNo, Seq),
    /// Thinning's deletes not yet sent, in reverse order (so `pop` sends the next), and the
    /// number sent and not yet answered.
    pub(crate) to_delete: Vec<DeleteJob>,
    pub(crate) deleting: u32,
    /// The summary keys (by `last_seq`) to delete once their checkpoint's delete has landed.
    pub(crate) summaries_of: BTreeMap<SegNo, Vec<Seq>>,
}

/// One garbage-collection pass (spec sections 3.1 to 3.3 and 3.6): what it listed and loaded,
/// the floor it chose, its marker, and the deletes of its plan.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Gc {
    /// The `sum/` listing, taken before the `ckpt/` one.
    pub(crate) sums: Vec<Key>,
    /// The `ckpt/` listing.
    pub(crate) ckpts: Vec<Key>,
    /// Summaries to Get (not yet sent), and the number of Gets outstanding.
    pub(crate) to_load: Vec<(SegNo, Seq)>,
    pub(crate) loading: u32,
    /// The floor's summary, once chosen.
    pub(crate) floor: Option<CheckpointSummary>,
    /// Whether this pass is a sweep.
    pub(crate) sweep: bool,
    /// The floor's marker `trim/<F>-<q>` is confirmed (or, under a mutation, skipped): the
    /// pass has moved on to its Lists or deletes.
    pub(crate) marked: bool,
    /// A sweep's Lists not yet sent, the number outstanding, and the keys they found.
    pub(crate) to_list: Vec<Key>,
    pub(crate) listing: u32,
    pub(crate) found_log: Vec<Key>,
    pub(crate) found_blobs: Vec<Key>,
    pub(crate) found_trim: Vec<Key>,
    /// The plan's deletes not yet sent, in reverse order (so `pop` sends the next): log slots,
    /// blobs and checkpoints first; the summaries only once all of those have landed, so each
    /// checkpoint goes before its summary; the old markers last, once the summaries have.
    pub(crate) to_delete: Vec<Key>,
    pub(crate) then_delete: Vec<Key>,
    pub(crate) last_delete: Vec<Key>,
    pub(crate) deleting: u32,
    /// Deletes answered `Ok`.
    pub(crate) deleted: u64,
}

/// One delete of thinning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum DeleteJob {
    Checkpoint(SegNo, Seq),
    Summary(SegNo, Seq),
    /// The checkpoint marker `trim/<s>-<q>-ckpt` of a deleted checkpoint.
    Marker(SegNo, Seq),
}

/// What an outstanding storage request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Purpose {
    ListCheckpoints,
    GetCheckpoint(SegNo, Seq),
    /// A build's read of the tail.
    Tail(u64),
    /// A slot a notice named without bytes, for the resident index.
    Fetch(u64),
    /// The fallback poll's read past the known tail.
    Poll(u64),
    /// Step 3: the listing of `ckpt/` before the put.
    ListBeforePut,
    /// Step 4: the put of the checkpoint, and the Get that settles `AlreadyExists`.
    PutCheckpoint,
    CheckExisting,
    /// Step 5: the read-back.
    ReadBack,
    /// Step 6: the summary's put.
    PutSummary,
    /// Step 7: thinning's listing of `sum/` (only when a doomed checkpoint's summary key is
    /// not known), the put of its checkpoint marker `trim/<cut>-ckpt`, and its deletes of one
    /// checkpoint, one summary or one checkpoint marker.
    ThinSummaries,
    ThinPutMarker,
    DeleteCheckpoint(SegNo, Seq),
    DeleteSummary(SegNo, Seq),
    DeleteMarker(SegNo, Seq),
    /// Garbage collection: its Lists of `sum/` and `ckpt/`, a summary's Get, the put of its
    /// history marker `trim/<F>-<q>`, a sweep's List of one prefix of `log/` or `blob/` or of
    /// `trim/`, and one delete of its plan.
    GcListSummaries,
    GcListCheckpoints,
    GcGetSummary(SegNo, Seq),
    GcPutMarker,
    GcSweepList,
    GcDelete,
}

impl Purpose {
    pub(crate) fn is_gc(self) -> bool {
        matches!(
            self,
            Purpose::GcListSummaries
                | Purpose::GcListCheckpoints
                | Purpose::GcGetSummary(..)
                | Purpose::GcPutMarker
                | Purpose::GcSweepList
                | Purpose::GcDelete
        )
    }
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
    /// Blob refs in the segments applied since `covered`, for the next summary.
    blobs: Vec<(SegNo, [u8; 32])>,
}

impl Tail {
    /// A build starts from a checkpoint covering up to `covered`, of `checkpoint_bytes`.
    pub(crate) fn reset(&mut self, covered: u64, checkpoint_bytes: u64) {
        *self = Tail {
            covered,
            last: covered,
            bytes: 0,
            checkpoint_bytes,
            blobs: Vec::new(),
        };
    }

    /// A checkpoint of `checkpoint_bytes` covering up to `covered` is present; `counted_bytes`
    /// of the tail were counted when it was encoded. Slots counted since still count.
    pub(crate) fn checkpointed(&mut self, covered: u64, checkpoint_bytes: u64, counted_bytes: u64) {
        self.covered = covered;
        self.last = self.last.max(covered);
        self.bytes = self.bytes.saturating_sub(counted_bytes);
        self.checkpoint_bytes = checkpoint_bytes;
        self.blobs.retain(|(s, _)| s.0 > covered);
    }

    /// `seg` was applied to an index: note its blob refs.
    pub(crate) fn applied(&mut self, seg: &Segment) {
        let mut seen = std::collections::BTreeSet::new();
        for e in &seg.entries {
            for u in e.updates.values() {
                if let LoggedUpdate::Put {
                    content: Content::Blob { hash, .. },
                    ..
                } = u
                {
                    // One batch stores identical content once.
                    if seen.insert(*hash) {
                        self.blobs.push((seg.header.segment, *hash));
                    }
                }
            }
        }
    }

    pub(crate) fn covered(&self) -> u64 {
        self.covered
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Blob refs in applied segments up to `segment`.
    pub(crate) fn blobs_through(&self, segment: u64) -> Vec<(SegNo, [u8; 32])> {
        self.blobs
            .iter()
            .filter(|(s, _)| s.0 <= segment)
            .copied()
            .collect()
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

/// Segment bytes from notices or polls for slots past the resident index's next one, waiting
/// for it. At most `budget` bytes are held; a slot that does not fit is dropped and read by
/// a Get when its turn comes.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Ahead {
    slots: BTreeMap<u64, Bytes>,
    bytes: u64,
}

impl Ahead {
    pub(crate) fn insert(&mut self, slot: u64, b: Bytes, budget: u64) {
        let len = b.len() as u64;
        if self.slots.contains_key(&slot) || self.bytes.saturating_add(len) > budget {
            return;
        }
        self.bytes += len;
        self.slots.insert(slot, b);
    }

    /// Takes `next`'s bytes, dropping every slot below it.
    pub(crate) fn take(&mut self, next: u64) -> Option<Bytes> {
        let keep = self.slots.split_off(&next);
        let below = std::mem::replace(&mut self.slots, keep);
        self.bytes -= below.values().map(|b| b.len() as u64).sum::<u64>();
        let b = self.slots.remove(&next)?;
        self.bytes -= b.len() as u64;
        Some(b)
    }

    pub(crate) fn clear(&mut self) {
        *self = Ahead::default();
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}
