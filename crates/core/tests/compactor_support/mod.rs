//! The compactor tests' harness: an honest in-memory store driving one compactor, and the
//! logs, configs and keys the tests share (`compactor_test`, `compactor_gc_test`).
#![allow(dead_code)]

use super::support::{build_log, build_next, ns, Built, SegSpec};
use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::compactor::{
    Compactor, CompactorConfig, CompactorInput, CompactorOutput, CompactorSeed,
};
use cambiumdb_core::encoding::{encode_checkpoint, encode_summary};
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};

/// Answers a request instead of the store when it returns `Some`; may change the store first.
pub type Hook =
    Box<dyn FnMut(&mut BTreeMap<Key, Bytes>, &StorageRequest) -> Option<StorageResponse>>;

/// An honest store driving one compactor: it answers every request in order, grants at once on
/// `WantGrant`, and delivers `Tick` at each `WakeAt`.
pub struct Harness {
    pub objects: BTreeMap<Key, Bytes>,
    pub now: Instant,
    pub outstanding: VecDeque<(ReqId, StorageRequest)>,
    pub issued: Vec<StorageRequest>,
    pub notices: Vec<Notice>,
    pub released: Vec<u64>,
    pub want_grants: usize,
    pub grant_due: bool,
    pub closed: Option<CloseReason>,
    pub wake: Option<Instant>,
    /// Every output, in order.
    pub outputs: Vec<CompactorOutput>,
    /// The most deletes outstanding at once.
    pub max_deletes_outstanding: usize,
    pub hooks: Vec<Hook>,
}

impl Harness {
    pub fn new() -> Harness {
        Harness {
            objects: BTreeMap::new(),
            now: Instant(0),
            outstanding: VecDeque::new(),
            issued: Vec::new(),
            notices: Vec::new(),
            released: Vec::new(),
            want_grants: 0,
            grant_due: false,
            closed: None,
            wake: None,
            outputs: Vec::new(),
            max_deletes_outstanding: 0,
            hooks: Vec::new(),
        }
    }

    pub fn start(&mut self, config: CompactorConfig) -> Compactor {
        let (mut c, initial) = Compactor::new(config, ns(), self.now);
        for out in initial {
            self.accept(out);
        }
        self.settle(&mut c);
        c
    }

    pub fn start_seeded(&mut self, config: CompactorConfig, seed: CompactorSeed) -> Compactor {
        let (mut c, initial) = Compactor::new_seeded(config, ns(), self.now, seed);
        for out in initial {
            self.accept(out);
        }
        self.settle(&mut c);
        c
    }

    pub fn accept(&mut self, out: CompactorOutput) {
        self.outputs.push(out.clone());
        match out {
            CompactorOutput::Storage { req, request } => {
                self.issued.push(request.clone());
                self.outstanding.push_back((req, request));
                let deletes = self
                    .outstanding
                    .iter()
                    .filter(|(_, r)| matches!(r, StorageRequest::Delete { .. }))
                    .count();
                self.max_deletes_outstanding = self.max_deletes_outstanding.max(deletes);
            }
            CompactorOutput::WakeAt(t) => self.wake = Some(t),
            CompactorOutput::Notice(n) => self.notices.push(n),
            CompactorOutput::WantGrant => {
                self.want_grants += 1;
                self.grant_due = true;
            }
            CompactorOutput::Released { resident_bytes } => self.released.push(resident_bytes),
            CompactorOutput::Closed { reason } => self.closed = Some(reason),
        }
    }

    pub fn input(&mut self, c: &mut Compactor, input: CompactorInput) {
        c.handle(input, self.now);
        while let Some(out) = c.poll() {
            self.accept(out);
        }
    }

    /// Runs until quiescent without moving time.
    pub fn settle(&mut self, c: &mut Compactor) {
        let now = self.now.0;
        self.advance_to(c, now);
    }

    /// Answers requests, grants, and fires each wake-up due by `t` at its own instant.
    pub fn advance_to(&mut self, c: &mut Compactor, t: u64) {
        for _ in 0..1_000_000 {
            if self.grant_due {
                self.grant_due = false;
                self.input(c, CompactorInput::Grant);
                continue;
            }
            if let Some((req, request)) = self.outstanding.pop_front() {
                let resp = self.apply(&request);
                self.input(c, CompactorInput::Storage { req, resp });
                continue;
            }
            match self.wake {
                Some(w) if w.0 <= t => {
                    self.wake = None;
                    self.now = self.now.max(w);
                    self.input(c, CompactorInput::Tick);
                }
                _ => {
                    self.now = self.now.max(Instant(t));
                    return;
                }
            }
        }
        panic!("compactor did not quiesce");
    }

    pub fn apply(&mut self, request: &StorageRequest) -> StorageResponse {
        for hook in &mut self.hooks {
            if let Some(resp) = hook(&mut self.objects, request) {
                return resp;
            }
        }
        match request {
            StorageRequest::PutIfAbsent { key, bytes } => {
                if self.objects.contains_key(key) {
                    StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
                } else {
                    self.objects.insert(key.clone(), bytes.clone());
                    StorageResponse::Put(Ok(PutOutcome::Created))
                }
            }
            StorageRequest::Get { key, .. } => {
                StorageResponse::Get(Ok(self.objects.get(key).cloned()))
            }
            StorageRequest::Delete { key } => {
                self.objects.remove(key);
                StorageResponse::Delete(Ok(()))
            }
            StorageRequest::List { prefix } => {
                // Unordered by contract: reverse key order catches order assumptions.
                let mut keys: Vec<Key> = self
                    .objects
                    .keys()
                    .filter(|k| k.as_str().starts_with(prefix.as_str()))
                    .cloned()
                    .collect();
                keys.reverse();
                StorageResponse::List(Ok(keys))
            }
        }
    }

    pub fn store_log(&mut self, log: &[Built]) {
        for b in log {
            self.objects
                .insert(keys::log(&ns(), b.segment.header.segment), b.bytes.clone());
        }
    }

    /// Stores `ckpt/<s>-<last_seq>` as the replay of `log[..s]`; returns its encoded length.
    pub fn store_checkpoint(&mut self, log: &[Built], s: usize) -> u64 {
        let bytes = encode_checkpoint(&replay(&log[..s]).to_checkpoint(&ns()));
        let len = bytes.len() as u64;
        let last_seq = log[s - 1].segment.header.last_seq;
        self.objects
            .insert(keys::ckpt(&ns(), SegNo(s as u64), last_seq), bytes);
        len
    }

    pub fn gets_of(&self, key: &Key) -> usize {
        self.issued
            .iter()
            .filter(|r| matches!(r, StorageRequest::Get { key: k, .. } if k == key))
            .count()
    }

    pub fn log_get_slots(&self) -> Vec<u64> {
        self.issued
            .iter()
            .filter_map(|r| match r {
                StorageRequest::Get { key, .. } if key.as_str().contains("/log/") => {
                    keys::parse_number(key)
                }
                _ => None,
            })
            .collect()
    }
}

/// The build read slots from `first` on, every one up to the log's `end`, and nothing below.
pub fn assert_tail_read(slots: &[u64], first: u64, end: u64) {
    assert_eq!(slots.iter().min(), Some(&first), "{slots:?}");
    for s in first..=end {
        assert!(slots.contains(&s), "slot {s} unread: {slots:?}");
    }
}

pub fn replay(log: &[Built]) -> Index {
    cambiumdb_core::index::replay(None, log.iter().map(|b| (b.segment.clone(), b.hash)))
        .expect("test log replays")
}

/// `n` chained segments, each putting one path.
pub fn log_of(n: usize) -> Vec<Built> {
    const PATHS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
    let specs: Vec<SegSpec> = (0..n)
        .map(|i| SegSpec::puts(1, vec![(i as u8, PATHS[i % PATHS.len()], b"v")]))
        .collect();
    build_log(&ns(), &specs)
}

pub fn bytes_of(log: &[Built]) -> u64 {
    log.iter().map(|b| b.bytes.len() as u64).sum()
}

pub fn config() -> CompactorConfig {
    CompactorConfig::default()
}

pub fn committed(b: &Built, with_bytes: bool) -> CompactorInput {
    CompactorInput::Committed {
        segment: b.segment.header.segment,
        bytes: with_bytes.then(|| b.bytes.clone()),
    }
}

pub fn estimate(index: &Index) -> u64 {
    207 * index.path_count() as u64 + 78 * index.outcomes().len() as u64
}

/// A compactor built over a log of 6 segments with `ckpt/4`, left idle.
pub fn built_over_six(h: &mut Harness) -> (Compactor, Vec<Built>) {
    let log = log_of(12);
    h.store_log(&log[..6]);
    h.store_checkpoint(&log, 4);
    let c = h.start(config());
    assert_eq!(c.phase_name(), "idle");
    assert_eq!(c.index().map(|i| i.last_segment()), Some(SegNo(6)));
    (c, log)
}

// ---- writing checkpoints (spec section 2.1, steps 1 to 8) ---------------------------------

impl Harness {
    /// Answers, in order, every outstanding request that `pick` selects.
    pub fn answer_where(&mut self, c: &mut Compactor, pick: impl Fn(&StorageRequest) -> bool) {
        let (picked, rest): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.outstanding)
            .into_iter()
            .partition(|(_, r)| pick(r));
        self.outstanding = rest;
        for (req, request) in picked {
            let resp = self.apply(&request);
            self.input(c, CompactorInput::Storage { req, resp });
        }
    }

    /// Stores a summary for `ckpt/<s>` as stored.
    pub fn store_summary(&mut self, log: &[Built], s: usize) {
        let ckpt = self.objects[&ckpt_key(s as u64)].clone();
        let summary = replay(&log[..s]).summary(sha(&ckpt), SegNo(0), vec![]);
        self.objects
            .insert(sum_key(log, s as u64), encode_summary(&summary));
    }

    pub fn puts_under(&self, kind: &str) -> usize {
        self.issued
            .iter()
            .filter(|r| matches!(r, StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains(kind)))
            .count()
    }

    pub fn lists_of(&self, prefix: &Key) -> usize {
        self.issued
            .iter()
            .filter(|r| matches!(r, StorageRequest::List { prefix: p } if p == prefix))
            .count()
    }

    /// The checkpoint numbers deleted, ascending; panics on a delete of anything but a
    /// checkpoint, a summary or a checkpoint marker.
    pub fn deleted(&self) -> Vec<u64> {
        let mut out: Vec<u64> = self
            .issued
            .iter()
            .filter_map(|r| match r {
                StorageRequest::Delete { key } if key.as_str().contains("/sum/") => None,
                StorageRequest::Delete { key }
                    if keys::parse_trim(key)
                        .is_some_and(|(_, _, k)| k == keys::MarkerKind::Checkpoint) =>
                {
                    None
                }
                StorageRequest::Delete { key } => {
                    assert!(key.as_str().contains("/ckpt/"), "deleted {key:?}");
                    keys::parse_ckpt(key).map(|(s, _)| s.0)
                }
                _ => None,
            })
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// A trigger that fires on the segment count alone.
pub fn every(n: u64) -> CompactorConfig {
    CompactorConfig {
        checkpoint: CheckpointPolicy {
            min_segments: n,
            max_segments: n,
            ..CheckpointPolicy::default()
        },
        ..config()
    }
}

pub fn with_keep(n: u64, keep: u32) -> CompactorConfig {
    let mut c = every(n);
    c.checkpoint.keep_checkpoints = keep;
    c
}

pub fn sha(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}

/// The key of the checkpoint at segment `s` of `log_of`'s logs, one op per segment, so
/// `last_seq` is `s`.
pub fn ckpt_key(s: u64) -> Key {
    keys::ckpt(&ns(), SegNo(s), Seq(s))
}

/// The checkpoint marker of `ckpt_key(s)`.
pub fn ckpt_marker(s: u64) -> Key {
    keys::trim_ckpt(&ns(), SegNo(s), Seq(s))
}

pub fn sum_key(log: &[Built], s: u64) -> Key {
    keys::sum(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq)
}

pub fn expected_ckpt(log: &[Built], s: usize) -> Bytes {
    encode_checkpoint(&replay(&log[..s]).to_checkpoint(&ns()))
}

pub fn list(prefix: Key) -> StorageRequest {
    StorageRequest::List { prefix }
}

/// The requests other than log Gets, in issue order.
pub fn non_log(h: &Harness) -> Vec<StorageRequest> {
    h.issued
        .iter()
        .filter(|r| !matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/")))
        .cloned()
        .collect()
}

/// The segment after `prev`, putting a blob at path "blob".
pub fn blob_segment(prev: &Built, hash: [u8; 32]) -> Built {
    let h = &prev.segment.header;
    let mut b = build_next(
        &ns(),
        h.segment.0 + 1,
        h.last_seq.0,
        prev.hash,
        &SegSpec::puts(1, vec![(77, "blob", b"x")]),
        h.segment.0 + 1,
    );
    for e in &mut b.segment.entries {
        for u in e.updates.values_mut() {
            *u = LoggedUpdate::Put {
                content: Content::Blob {
                    hash,
                    size: 1 << 20,
                },
                metadata: Metadata::new(),
            };
        }
    }
    let (bytes, segment) = cambiumdb_core::encoding::encode_segment_filled(&b.segment);
    let hash = cambiumdb_core::encoding::segment_hash(&bytes);
    Built {
        segment,
        bytes,
        hash,
    }
}

pub fn ckpts_left(h: &Harness) -> Vec<u64> {
    h.objects
        .keys()
        .filter_map(keys::parse_ckpt)
        .map(|(s, _)| s.0)
        .collect()
}

pub fn summaries_left(h: &Harness) -> Vec<u64> {
    h.objects
        .keys()
        .filter_map(keys::parse_sum)
        .map(|(s, _)| s.0)
        .collect()
}

/// Lands `slots` with notices and lets the compactor act on them.
pub fn land(
    h: &mut Harness,
    c: &mut Compactor,
    log: &[Built],
    slots: std::ops::RangeInclusive<u64>,
) {
    for s in slots {
        let b = &log[s as usize - 1];
        h.store_log(std::slice::from_ref(b));
        h.input(c, committed(b, true));
        h.settle(c);
    }
}

/// `ckpt/1` and `ckpt/2` with summaries this compactor did not write, and a summary for a
/// segment 3 whose checkpoint is gone; the compactor loads `ckpt/2` and writes `ckpt/4`.
pub fn unknown_summaries_run(keep: u32) -> Harness {
    unknown_summaries_with(with_keep(2, keep))
}

pub fn unknown_summaries_with(config: CompactorConfig) -> Harness {
    let mut h = Harness::new();
    let log = log_of(4);
    h.store_log(&log);
    for s in [1, 2] {
        h.store_checkpoint(&log, s);
        h.store_summary(&log, s);
    }
    h.objects
        .insert(sum_key(&log, 3), Bytes::from_static(b"orphan"));
    h.start(config);
    assert!(h.objects.contains_key(&sum_key(&log, 4)));
    assert!(h.closed.is_none());
    h
}
