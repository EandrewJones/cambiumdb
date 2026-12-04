//! Property tests for `replay` and requirement evaluation against a naive model written here.
//!
//! Case counts: `replay_matches_naive_model` 256 (proptest default), `requirement_table` 256.
//! The replay property counts committed and rejected ops over all cases and asserts both make up
//! a meaningful share, so it cannot pass with every op rejected (or every op committed).
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::{
    decode_checkpoint, encode_checkpoint, encode_segment_filled, segment_hash,
};
use cambiumdb_core::index::{check_requirement, fetch_for, replay, Index};
use cambiumdb_core::types::*;
use proptest::prelude::*;
use proptest::test_runner::{Config, RngSeed, TestRunner};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use support::arb;

const POOL: [&str; 6] = ["a", "b", "dir/c", "dir/d", "dir/sub/e", "f.txt"];

/// One path's state in the naive model: never written is simply missing from the map.
#[derive(Debug, Clone)]
struct ModelEntry {
    version: u64,
    live: bool,
    content: Bytes,
    metadata: Metadata,
}

#[derive(Default)]
struct Model {
    paths: BTreeMap<Path, ModelEntry>,
    last_seq: u64,
}

impl Model {
    /// The spec's three-state table, written out independently of `check_requirement`.
    fn holds(&self, path: &Path, req: &Requirement) -> bool {
        let (version, live) = self
            .paths
            .get(path)
            .map_or((0, false), |e| (e.version, e.live));
        match req {
            Requirement::Absent => !live,
            Requirement::Exists => live,
            Requirement::VersionIs(v) => v.0 == version,
        }
    }

    fn failed(&self, op: &Op) -> Vec<FailedRequirement> {
        op.requirements
            .iter()
            .filter(|(p, r)| !self.holds(p, r))
            .map(|(p, r)| {
                let e = self.paths.get(p);
                FailedRequirement {
                    path: p.clone(),
                    required: *r,
                    actual: Seq(e.map_or(0, |e| e.version)),
                    actual_live: e.is_some_and(|e| e.live),
                }
            })
            .collect()
    }

    /// Applies `op` and returns its log status.
    fn apply(&mut self, op: &Op) -> LogStatus {
        let failed = self.failed(op);
        if !failed.is_empty() {
            return LogStatus::Rejected {
                record: ConflictRecord { failed },
            };
        }
        self.last_seq += 1;
        for (path, u) in &op.updates {
            let e = match u {
                Update::Put { content, metadata } => ModelEntry {
                    version: self.last_seq,
                    live: true,
                    content: content.clone(),
                    metadata: metadata.clone(),
                },
                Update::Delete => ModelEntry {
                    version: self.last_seq,
                    live: false,
                    content: Bytes::new(),
                    metadata: Metadata::new(),
                },
            };
            self.paths.insert(path.clone(), e);
        }
        LogStatus::Committed {
            seq: Seq(self.last_seq),
        }
    }
}

/// `arb::op()` with `VersionIs` drawn from small seqs, so requirements hold often enough for a
/// mix of committed and rejected ops (a random u64 would almost never match).
fn op() -> impl Strategy<Value = Op> {
    arb::op().prop_map(|mut op| {
        for r in op.requirements.values_mut() {
            if let Requirement::VersionIs(v) = r {
                *v = Seq(v.0 % 12);
            }
        }
        op
    })
}

fn logged(u: &Update) -> LoggedUpdate {
    match u {
        Update::Put { content, metadata } => LoggedUpdate::Put {
            content: Content::Inline {
                bytes: content.clone(),
                range: 0..0,
                crc32c: 0,
            },
            metadata: metadata.clone(),
        },
        Update::Delete => LoggedUpdate::Delete,
    }
}

struct Built {
    model: Model,
    /// Each segment with its hash and its encoded bytes.
    segments: Vec<(Segment, [u8; 32], Bytes)>,
    statuses: Vec<(OpId, LogStatus)>,
}

/// Runs `ops` through the model and packs the resulting log entries into chained segments of
/// the given sizes (cycled), each encoded so its inline ranges and hash are real.
fn build(ns: &Namespace, ops: &[Op], sizes: &[usize]) -> Built {
    let mut model = Model::default();
    let mut statuses = Vec::new();
    let mut segments = Vec::new();
    let mut prev = [0u8; 32];
    let mut rest = ops;
    let mut i = 0;
    while !rest.is_empty() {
        let n = sizes[i % sizes.len()].min(rest.len());
        let (chunk, tail) = rest.split_at(n);
        rest = tail;
        let first_seq = model.last_seq + 1;
        let entries: Vec<LogEntry> = chunk
            .iter()
            .map(|op| {
                let status = model.apply(op);
                statuses.push((op.op_id, status.clone()));
                LogEntry {
                    op_id: op.op_id,
                    origin: op.origin.clone(),
                    status,
                    // Rejected entries carry their updates too; replay must ignore them.
                    updates: op
                        .updates
                        .iter()
                        .map(|(p, u)| (p.clone(), logged(u)))
                        .collect(),
                    reads: op.reads.clone(),
                }
            })
            .collect();
        let seg = Segment {
            header: SegmentHeader {
                namespace: ns.clone(),
                segment: SegNo(i as u64 + 1),
                epoch: Epoch(1),
                writer: WriterToken {
                    instance: InstanceId([7; 16]),
                    batch: i as u64,
                },
                first_seq: Seq(first_seq),
                last_seq: Seq(model.last_seq),
                prev_hash: prev,
            },
            entries,
        };
        let (bytes, filled) = encode_segment_filled(&seg);
        let hash = segment_hash(&bytes);
        prev = hash;
        segments.push((filled, hash, bytes));
        i += 1;
    }
    Built {
        model,
        segments,
        statuses,
    }
}

fn assert_agrees(index: &Index, built: &Built) -> Result<(), TestCaseError> {
    let model = &built.model;
    prop_assert_eq!(index.last_seq(), Seq(model.last_seq));
    for name in POOL {
        let path = Path::new(name).unwrap();
        let want = model
            .paths
            .get(&path)
            .map_or((Seq(0), false), |e| (Seq(e.version), e.live));
        prop_assert_eq!(index.state(&path), want, "path {}", name);
        if let Some(e) = model.paths.get(&path).filter(|e| e.live) {
            let entry = index.get(&path).expect("live path has an entry");
            prop_assert_eq!(&entry.metadata, &e.metadata);
            prop_assert_eq!(entry.size, e.content.len() as u64);
            let Location::Inline { segment, .. } = entry.location else {
                return Err(TestCaseError::fail("inline put indexed as non-inline"));
            };
            let (_, range) = fetch_for(&Namespace::new("n").unwrap(), entry).unwrap();
            let r = range.unwrap();
            let seg_bytes = &built.segments[segment.0 as usize - 1].2;
            prop_assert_eq!(&seg_bytes[r.start as usize..r.end as usize], &e.content[..]);
        }
    }
    for (id, status) in &built.statuses {
        let want = match status {
            LogStatus::Committed { seq } => Outcome::Committed { seq: *seq },
            LogStatus::Rejected { record } => Outcome::Conflict {
                record: record.clone(),
            },
        };
        prop_assert_eq!(index.outcomes().get(id), Some(&want));
    }
    Ok(())
}

#[test]
fn replay_matches_naive_model() {
    let committed = AtomicUsize::new(0);
    let rejected = AtomicUsize::new(0);
    let strategy = (
        proptest::collection::vec(op(), 1..=30),
        proptest::collection::vec(1usize..=4, 1..=4),
        any::<prop::sample::Index>(),
    );
    let mut runner = TestRunner::new(Config {
        // Fixed seed: deterministic in CI, and every failure (including the aggregate count
        // assertions below, which have no per-case input) reproduces by re-running the test.
        rng_seed: RngSeed::Fixed(0x5eed_cab1),
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&strategy, |(ops, sizes, cut)| {
            let ns = Namespace::new("n").unwrap();
            let built = build(&ns, &ops, &sizes);
            for (_, s) in &built.statuses {
                match s {
                    LogStatus::Committed { .. } => committed.fetch_add(1, Ordering::Relaxed),
                    LogStatus::Rejected { .. } => rejected.fetch_add(1, Ordering::Relaxed),
                };
            }
            let chain = || built.segments.iter().map(|(s, h, _)| (s.clone(), *h));
            let full = replay(None, chain()).map_err(|e| TestCaseError::fail(e.reason))?;
            assert_agrees(&full, &built)?;

            // A checkpoint after `k` segments (0..=all), round-tripped through its encoding,
            // plus the remaining segments must rebuild the same index.
            let k = cut.index(built.segments.len() + 1);
            let head = replay(None, chain().take(k)).map_err(|e| TestCaseError::fail(e.reason))?;
            let ck = decode_checkpoint(&encode_checkpoint(&head.to_checkpoint(&ns)))
                .map_err(|e| TestCaseError::fail(e.reason))?;
            let resumed =
                replay(Some(ck), chain().skip(k)).map_err(|e| TestCaseError::fail(e.reason))?;
            prop_assert_eq!(&resumed, &full);
            Ok(())
        })
        .unwrap();
    let (c, r) = (committed.into_inner(), rejected.into_inner());
    let total = c + r;
    assert!(
        c * 5 >= total && r * 5 >= total,
        "outcome mix too lopsided: {c} committed, {r} rejected"
    );
}

proptest! {
    /// Every (state, requirement) pair against the spec section 5.3 table, through both
    /// `check_requirement` and an `Index` holding the path in that state.
    #[test]
    fn requirement_table(v in 1u64..u64::MAX, path in arb::path()) {
        #[derive(Debug, Clone, Copy)]
        enum State { Never, Live, Deleted }
        for state in [State::Never, State::Live, State::Deleted] {
            let (actual, live) = match state {
                State::Never => (0, false),
                State::Live => (v, true),
                State::Deleted => (v, false),
            };
            let mut entries = BTreeMap::new();
            if !matches!(state, State::Never) {
                let location = if live {
                    Location::Blob { hash: [1; 32] }
                } else {
                    Location::Tombstone
                };
                entries.insert(path.clone(), Entry {
                    version: Seq(v),
                    location,
                    metadata: Metadata::new(),
                    size: 0,
                });
            }
            let index = Index::from_checkpoint(&Checkpoint {
                namespace: Namespace::new("n").unwrap(),
                segment: SegNo(0),
                last_seq: Seq(v),
                last_hash: [0; 32],
                epoch: Epoch(0),
                entries,
                outcomes: BTreeMap::new(),
            });
            let reqs = [
                Requirement::Absent,
                Requirement::Exists,
                Requirement::VersionIs(Seq(0)),
                Requirement::VersionIs(Seq(v)),
                Requirement::VersionIs(Seq(v + 1)),
            ];
            for req in reqs {
                let want = match (state, req) {
                    (State::Never, Requirement::Absent) => true,
                    (State::Never, Requirement::Exists) => false,
                    (State::Never, Requirement::VersionIs(x)) => x.0 == 0,
                    (State::Live, Requirement::Absent) => false,
                    (State::Live, Requirement::Exists) => true,
                    (State::Live, Requirement::VersionIs(x)) => x.0 == v,
                    (State::Deleted, Requirement::Absent) => true,
                    (State::Deleted, Requirement::Exists) => false,
                    (State::Deleted, Requirement::VersionIs(x)) => x.0 == v,
                };
                let got = check_requirement(&path, &req, Seq(actual), live);
                prop_assert_eq!(got.is_ok(), want, "{:?} {:?}", state, req);
                if let Err(f) = &got {
                    prop_assert_eq!(f, &FailedRequirement {
                        path: path.clone(),
                        required: req,
                        actual: Seq(actual),
                        actual_live: live,
                    });
                }
                prop_assert_eq!(index.check(&path, &req), got);
            }
        }
    }
}
