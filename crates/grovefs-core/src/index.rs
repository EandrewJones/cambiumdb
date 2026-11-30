//! The committed-state index and the pure `replay` that builds it. See spec sections 5.3 and 5.4.
//!
//! Works on decoded `Segment` and `Checkpoint` values only; the caller supplies each
//! segment's SHA-256, so this module never touches bytes.
use crate::storage::Key;
use crate::types::*;
use std::collections::BTreeMap;
use std::ops::Range;

/// Current committed state: path to entry, plus the outcome of every op seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Index {
    entries: BTreeMap<Path, Entry>,
    outcomes: BTreeMap<OpId, Outcome>,
    last_seq: Seq,
    last_segment: SegNo,
    last_hash: [u8; 32],
    epoch_seen_max: Epoch,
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
        }
    }

    pub fn from_checkpoint(c: &Checkpoint) -> Index {
        Index {
            entries: c.entries.clone(),
            outcomes: c.outcomes.clone(),
            last_seq: c.last_seq,
            last_segment: c.segment,
            last_hash: c.last_hash,
            epoch_seen_max: c.epoch,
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
        }
    }

    pub fn get(&self, path: &Path) -> Option<&Entry> {
        self.entries.get(path)
    }

    /// 0 when the path was never written; a tombstone reports its delete's seq.
    pub fn version(&self, path: &Path) -> Seq {
        self.entries.get(path).map_or(Seq(0), |e| e.version)
    }

    pub fn check(&self, path: &Path, req: &Requirement) -> Result<(), FailedRequirement> {
        let actual = self.version(path);
        let live = self
            .entries
            .get(path)
            .is_some_and(|e| e.location != Location::Tombstone);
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
                        self.entries
                            .insert(path.clone(), entry_for(h.segment, *seq, u));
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
        self.last_seq = h.last_seq;
        self.last_segment = h.segment;
        self.epoch_seen_max = self.epoch_seen_max.max(h.epoch);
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
    pub fn set_last_hash(&mut self, hash: [u8; 32]) {
        self.last_hash = hash;
    }
    pub fn outcomes(&self) -> &BTreeMap<OpId, Outcome> {
        &self.outcomes
    }
}

fn entry_for(segment: SegNo, seq: Seq, u: &LoggedUpdate) -> Entry {
    match u {
        LoggedUpdate::Put { content, metadata } => match content {
            Content::Inline { range, .. } => Entry {
                version: seq,
                location: Location::Inline {
                    segment,
                    range: range.clone(),
                },
                metadata: metadata.clone(),
                size: u64::from(range.end.saturating_sub(range.start)),
            },
            Content::Blob { hash, size } => Entry {
                version: seq,
                location: Location::Blob { hash: *hash },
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
        if seg.header.prev_hash != index.last_hash() {
            return Err(corrupt(format!(
                "prev_hash mismatch at segment {}",
                seg.header.segment.0
            )));
        }
        index.apply_segment(&seg)?;
        index.set_last_hash(hash);
    }
    Ok(index)
}

// TODO(merge): use keys::log / keys::blob once Task 2 lands
fn log_key(ns: &Namespace, segment: SegNo) -> String {
    format!("ns/{}/log/{:020}", ns.as_str(), segment.0)
}

// TODO(merge): use keys::log / keys::blob once Task 2 lands
fn blob_key(ns: &Namespace, hash: &[u8; 32]) -> String {
    use std::fmt::Write;
    let mut s = format!("ns/{}/blob/", ns.as_str());
    for b in hash {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// The single layout-to-key mapping: where to fetch an entry's bytes, and which byte range.
/// `None` for a tombstone.
pub fn fetch_for(ns: &Namespace, entry: &Entry) -> Option<(Key, Option<Range<u64>>)> {
    let (key, range) = match &entry.location {
        Location::Inline { segment, range } => (
            log_key(ns, *segment),
            Some(u64::from(range.start)..u64::from(range.end)),
        ),
        Location::Blob { hash } => (blob_key(ns, hash), None),
        Location::Tombstone => return None,
    };
    // Namespace is validated, so the key is always within Key's limits.
    Key::new(key).ok().map(|k| (k, range))
}

impl Default for Index {
    fn default() -> Self {
        Index::empty()
    }
}
