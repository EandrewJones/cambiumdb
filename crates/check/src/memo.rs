//! Per-thread memos for the decoding, replaying and hashing that the model and the properties
//! would otherwise redo in every state. Each memo caches a pure function of the bytes it is
//! keyed by, so it never changes a result and never enters [`crate::model::State`]: state
//! hashing and equality are untouched. The model's stored objects take few distinct values
//! (a handful of segments per slot, one checkpoint per log prefix), so the memos stay small.
use crate::model::namespace;
use bytes::Bytes;
use cambiumdb_core::encoding::{
    decode_checkpoint, decode_segment, decode_segment_at, encode_checkpoint, encode_summary,
    segment_hash,
};
use cambiumdb_core::index::{replay, Index};
use cambiumdb_core::keys;
use cambiumdb_core::storage::Key;
use cambiumdb_core::types::{CheckpointSummary, SegNo, Segment, Seq};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

/// What the compactor derives from a checkpoint's bytes.
#[derive(Clone)]
pub(crate) struct CheckpointFacts {
    /// The segment number the checkpoint records.
    pub segment: SegNo,
    pub last_seq: Seq,
    /// Where the compactor stores it: `ckpt/<segment>-<last_seq>`.
    pub key: Key,
    pub sha256: [u8; 32],
    /// The summary key and bytes the compactor writes for it.
    pub summary: (Key, Bytes),
    /// That summary, as the compactor holds it in memory.
    pub summary_value: CheckpointSummary,
}

thread_local! {
    static SEGMENTS: RefCell<HashMap<Bytes, Option<Rc<Segment>>>> = RefCell::default();
    static REPLAYS: RefCell<HashMap<Vec<Bytes>, Option<Bytes>>> = RefCell::default();
    static CHECKPOINTS: RefCell<HashMap<Bytes, Option<CheckpointFacts>>> = RefCell::default();
}

/// `decode_segment(bytes)`, `None` if it does not decode.
pub(crate) fn segment(bytes: &Bytes) -> Option<Rc<Segment>> {
    SEGMENTS.with_borrow_mut(|m| {
        m.entry(bytes.clone())
            .or_insert_with(|| decode_segment(bytes).ok().map(Rc::new))
            .clone()
    })
}

/// The encoded checkpoint the compactor writes after replaying `log` (`log/1..=n`, in slot
/// order), or `None` if a segment does not decode at its slot or the log does not replay.
pub(crate) fn checkpoint_of_log(log: Vec<Bytes>) -> Option<Bytes> {
    if let Some(hit) = REPLAYS.with_borrow(|m| m.get(&log).cloned()) {
        return hit;
    }
    let ns = namespace();
    let replayed = (|| {
        let mut segments = Vec::with_capacity(log.len());
        for (slot, bytes) in (1..).zip(&log) {
            let seg = decode_segment_at(&ns, slot, bytes).ok()?;
            segments.push((seg, segment_hash(bytes)));
        }
        let index = replay(None, segments).ok()?;
        Some(encode_checkpoint(&index.to_checkpoint(&ns)))
    })();
    REPLAYS.with_borrow_mut(|m| m.insert(log, replayed.clone()));
    replayed
}

/// The checkpoint's segment, sha256 and summary, or `None` if it does not decode.
pub(crate) fn checkpoint_facts(bytes: &Bytes) -> Option<CheckpointFacts> {
    CHECKPOINTS.with_borrow_mut(|m| {
        m.entry(bytes.clone())
            .or_insert_with(|| {
                let ck = decode_checkpoint(bytes).ok()?;
                let sha256: [u8; 32] = Sha256::digest(bytes).into();
                let summary = Index::from_checkpoint(&ck).summary(sha256, SegNo(0), Vec::new());
                Some(CheckpointFacts {
                    segment: ck.segment,
                    last_seq: ck.last_seq,
                    key: keys::ckpt(&namespace(), ck.segment, ck.last_seq),
                    sha256,
                    summary: (
                        keys::sum(&namespace(), summary.segment, summary.last_seq),
                        encode_summary(&summary),
                    ),
                    summary_value: summary,
                })
            })
            .clone()
    })
}
