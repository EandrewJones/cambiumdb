//! The committed-state index and the pure `replay` that builds it. See spec sections 5.3 and 5.4.
//!
//! Works on decoded `Segment` and `Checkpoint` values only; the caller supplies each
//! segment's SHA-256, so this module never touches bytes.
use crate::storage::Key;
use crate::types::*;
use std::collections::BTreeMap;
use std::ops::Range;

/// Current committed state: path to entry, plus the outcome of every op seen.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Index {
    entries: BTreeMap<Path, Entry>,
    outcomes: BTreeMap<OpId, Outcome>,
    last_seq: Seq,
    last_segment: SegNo,
    last_hash: [u8; 32],
    epoch_seen_max: Epoch,
    /// Live inline entries per segment. Derived from `entries`, so never encoded.
    inline_refs: BTreeMap<SegNo, u32>,
    /// First segment of each epoch, ascending.
    epoch_starts: Vec<SegNo>,
    /// Unix ms; outcomes with an older op id are forgotten. Never decreases.
    expiry_cutoff_ms: u64,
}

fn corrupt(reason: impl Into<String>) -> CorruptError {
    CorruptError {
        reason: reason.into(),
    }
}

impl Index {
    pub fn empty() -> Index {
        Index {
            entries: BTreeMap::new(),
            outcomes: BTreeMap::new(),
            last_seq: Seq(0),
            last_segment: SegNo(0),
            last_hash: [0; 32],
            epoch_seen_max: Epoch(0),
            inline_refs: BTreeMap::new(),
            epoch_starts: Vec::new(),
            expiry_cutoff_ms: 0,
        }
    }

    pub fn from_checkpoint(c: &Checkpoint) -> Index {
        let mut inline_refs = BTreeMap::new();
        for e in c.entries.values() {
            if let Location::Inline { segment, .. } = e.location {
                *inline_refs.entry(segment).or_insert(0) += 1;
            }
        }
        Index {
            inline_refs,
            epoch_starts: c.epoch_starts.clone(),
            entries: c.entries.clone(),
            outcomes: c.outcomes.clone(),
            last_seq: c.last_seq,
            last_segment: c.segment,
            last_hash: c.last_hash,
            epoch_seen_max: c.epoch,
            expiry_cutoff_ms: c.expiry_cutoff_ms,
        }
    }

    pub fn to_checkpoint(&self, ns: &Namespace) -> Checkpoint {
        Checkpoint {
            namespace: ns.clone(),
            segment: self.last_segment,
            last_seq: self.last_seq,
            last_hash: self.last_hash,
            epoch: self.epoch_seen_max,
            entries: self.entries.clone(),
            outcomes: self.outcomes.clone(),
            expiry_cutoff_ms: self.expiry_cutoff_ms,
            epoch_starts: self.epoch_starts.clone(),
        }
    }

    /// The summary for a checkpoint of this index (spec section 2.3). `blobs_written` is
    /// supplied by the caller; `pinned_blobs` lists the live blob entries.
    pub fn summary(
        &self,
        checkpoint_sha256: [u8; 32],
        covers_from: SegNo,
        blobs_written: Vec<(SegNo, [u8; 32])>,
    ) -> CheckpointSummary {
        CheckpointSummary {
            segment: self.last_segment,
            last_seq: self.last_seq,
            checkpoint_sha256,
            pinned_segments: self.pinned_segments().collect(),
            pinned_blobs: self.pinned_blobs(),
            epoch_starts: self.epoch_starts.clone(),
            blobs_written,
            covers_from,
        }
    }

    /// Segments holding at least one live inline entry, ascending.
    pub fn pinned_segments(&self) -> impl Iterator<Item = SegNo> + '_ {
        self.inline_refs.keys().copied()
    }

    /// Slot and hash of every live blob entry, ascending and deduplicated.
    pub fn pinned_blobs(&self) -> Vec<(SegNo, [u8; 32])> {
        let set: std::collections::BTreeSet<_> = self
            .entries
            .values()
            .filter_map(|e| match e.location {
                Location::Blob { segment, hash } => Some((segment, hash)),
                _ => None,
            })
            .collect();
        set.into_iter().collect()
    }

    /// The first segment of each epoch seen, ascending.
    pub fn epoch_starts(&self) -> &[SegNo] {
        &self.epoch_starts
    }

    fn unref(&mut self, e: &Entry) {
        if let Location::Inline { segment, .. } = e.location {
            let n = self.inline_refs.get_mut(&segment).expect("ref counted");
            *n -= 1;
            if *n == 0 {
                self.inline_refs.remove(&segment);
            }
        }
    }

    /// The bytes of every live value (tombstones excluded), inline or blob.
    pub fn live_bytes(&self) -> u64 {
        self.entries
            .values()
            .filter(|e| !matches!(e.location, Location::Tombstone))
            .map(|e| e.size)
            .sum()
    }

    /// Paths with an entry, tombstones included.
    pub fn path_count(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, path: &Path) -> Option<&Entry> {
        self.entries.get(path)
    }

    /// 0 when the path was never written; a tombstone reports its delete's seq.
    pub fn version(&self, path: &Path) -> Seq {
        self.entries.get(path).map_or(Seq(0), |e| e.version)
    }

    /// The path's version and whether it is live (written and not deleted).
    pub fn state(&self, path: &Path) -> (Seq, bool) {
        match self.entries.get(path) {
            None => (Seq(0), false),
            Some(e) => (e.version, e.location != Location::Tombstone),
        }
    }

    pub fn check(&self, path: &Path, req: &Requirement) -> Result<(), FailedRequirement> {
        let (actual, live) = self.state(path);
        check_requirement(path, req, actual, live)
    }

    /// Applies one segment. Only `Committed` entries change paths; every entry records an
    /// outcome. On error the index is unchanged.
    pub fn apply_segment(&mut self, seg: &Segment) -> Result<(), CorruptError> {
        let h = &seg.header;
        if h.segment.0 != self.last_segment.0 + 1 {
            return Err(corrupt(format!(
                "segment gap: have {}, got {}",
                self.last_segment.0, h.segment.0
            )));
        }
        if h.first_seq.0 != self.last_seq.0 + 1 {
            return Err(corrupt(format!(
                "seq gap: have {}, segment starts at {}",
                self.last_seq.0, h.first_seq.0
            )));
        }
        if h.epoch < self.epoch_seen_max {
            return Err(corrupt(format!(
                "epoch decreased: saw {}, segment has {}",
                self.epoch_seen_max.0, h.epoch.0
            )));
        }
        // Rejected entries consume no seq, so committed seqs must be exactly
        // first_seq, first_seq+1, ... and last_seq must be the final one (a fence has none).
        let mut next = h.first_seq.0;
        let mut seen = std::collections::BTreeSet::new();
        for e in &seg.entries {
            if e.op_id.unix_ms() < self.expiry_cutoff_ms {
                return Err(corrupt("expired op_id in log"));
            }
            if self.outcomes.contains_key(&e.op_id) || !seen.insert(e.op_id) {
                return Err(corrupt("duplicate op_id in log"));
            }
            if let LogStatus::Committed { seq } = &e.status {
                if seq.0 != next {
                    return Err(corrupt(format!(
                        "committed seq {} where {} expected",
                        seq.0, next
                    )));
                }
                next += 1;
            }
        }
        if h.last_seq.0 + 1 != next {
            return Err(corrupt(format!(
                "header last_seq {} does not match committed entries (expected {})",
                h.last_seq.0,
                next - 1
            )));
        }
        for e in &seg.entries {
            match &e.status {
                LogStatus::Committed { seq } => {
                    for (path, u) in &e.updates {
                        let new = entry_for(h.segment, *seq, u);
                        if let Location::Inline { segment, .. } = new.location {
                            *self.inline_refs.entry(segment).or_insert(0) += 1;
                        }
                        if let Some(old) = self.entries.insert(path.clone(), new) {
                            self.unref(&old);
                        }
                    }
                    self.outcomes
                        .insert(e.op_id, Outcome::Committed { seq: *seq });
                }
                LogStatus::Rejected { record } => {
                    self.outcomes.insert(
                        e.op_id,
                        Outcome::Conflict {
                            record: record.clone(),
                        },
                    );
                }
            }
        }
        if h.epoch > self.epoch_seen_max || h.segment.0 == 1 {
            self.epoch_starts.push(h.segment);
        }
        self.last_seq = h.last_seq;
        self.last_segment = h.segment;
        self.epoch_seen_max = self.epoch_seen_max.max(h.epoch);
        self.expiry_cutoff_ms = self.expiry_cutoff_ms.max(h.expiry_cutoff_ms);
        self.outcomes = self
            .outcomes
            .split_off(&OpId::min_at(self.expiry_cutoff_ms));
        Ok(())
    }

    /// Applies the next segment of the hash chain: its `prev_hash` must equal `last_hash`, and
    /// `hash` (the SHA-256 of its encoded bytes) becomes the new `last_hash`. On error the index
    /// is unchanged.
    pub fn apply_chained(&mut self, seg: &Segment, hash: [u8; 32]) -> Result<(), CorruptError> {
        if seg.header.prev_hash != self.last_hash {
            return Err(corrupt(format!(
                "prev_hash mismatch at segment {}",
                seg.header.segment.0
            )));
        }
        self.apply_segment(seg)?;
        self.last_hash = hash;
        Ok(())
    }

    pub fn last_seq(&self) -> Seq {
        self.last_seq
    }
    pub fn last_segment(&self) -> SegNo {
        self.last_segment
    }
    pub fn last_hash(&self) -> [u8; 32] {
        self.last_hash
    }
    pub fn epoch_seen_max(&self) -> Epoch {
        self.epoch_seen_max
    }
    pub fn expiry_cutoff_ms(&self) -> u64 {
        self.expiry_cutoff_ms
    }
    pub fn outcomes(&self) -> &BTreeMap<OpId, Outcome> {
        &self.outcomes
    }
}

/// Requirement semantics (spec section 5.3) for a path at `actual` that is `live` or not:
/// `Absent` holds for never-written or deleted paths, `Exists` only for live ones, and
/// `VersionIs(v)` compares by equality (0 for never written, a tombstone's own seq).
pub fn check_requirement(
    path: &Path,
    req: &Requirement,
    actual: Seq,
    live: bool,
) -> Result<(), FailedRequirement> {
    let holds = match req {
        Requirement::Absent => !live,
        Requirement::Exists => live,
        Requirement::VersionIs(v) => actual == *v,
    };
    if holds {
        Ok(())
    } else {
        Err(FailedRequirement {
            path: path.clone(),
            required: *req,
            actual,
            actual_live: live,
        })
    }
}

fn entry_for(segment: SegNo, seq: Seq, u: &LoggedUpdate) -> Entry {
    match u {
        LoggedUpdate::Put { content, metadata } => match content {
            Content::Inline { range, crc32c, .. } => Entry {
                version: seq,
                location: Location::Inline {
                    segment,
                    range: range.clone(),
                    crc32c: *crc32c,
                },
                metadata: metadata.clone(),
                size: u64::from(range.end.saturating_sub(range.start)),
            },
            Content::Blob { hash, size } => Entry {
                version: seq,
                location: Location::Blob {
                    segment,
                    hash: *hash,
                },
                metadata: metadata.clone(),
                size: *size,
            },
        },
        LoggedUpdate::Delete => Entry {
            version: seq,
            location: Location::Tombstone,
            metadata: Metadata::new(),
            size: 0,
        },
    }
}

/// Rebuilds the index from an optional checkpoint plus the segments after it, each with its
/// SHA-256. Checks segment/seq continuity and that each `prev_hash` matches the previous hash.
pub fn replay(
    checkpoint: Option<Checkpoint>,
    segments: impl IntoIterator<Item = (Segment, [u8; 32])>,
) -> Result<Index, CorruptError> {
    let mut index = checkpoint
        .as_ref()
        .map_or_else(Index::empty, Index::from_checkpoint);
    for (seg, hash) in segments {
        index.apply_chained(&seg, hash)?;
    }
    Ok(index)
}

/// The single layout-to-key mapping: where to fetch an entry's bytes, and which byte range.
/// `None` for a tombstone.
pub fn fetch_for(ns: &Namespace, entry: &Entry) -> Option<(Key, Option<Range<u64>>)> {
    let (key, range) = match &entry.location {
        Location::Inline { segment, range, .. } => (
            crate::keys::log(ns, *segment),
            Some(u64::from(range.start)..u64::from(range.end)),
        ),
        Location::Blob { segment, hash } => (crate::keys::blob(ns, *segment, hash), None),
        Location::Tombstone => return None,
    };
    Some((key, range))
}

impl Default for Index {
    fn default() -> Self {
        Index::empty()
    }
}
