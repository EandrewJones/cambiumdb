//! The compactor: following, transient builds, and writing verified checkpoints, summaries
//! and thinning (compaction-retention spec sections 1.3, 2.1 and 2.3).
mod support;

use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::{CheckpointPolicy, TriggerState};
use cambiumdb_core::compactor::{
    Compactor, CompactorConfig, CompactorInput, CompactorOutput, CompactorSeed,
};
use cambiumdb_core::encoding::{
    decode_checkpoint, decode_summary, encode_checkpoint, encode_summary,
};
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice, SkipKind, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use support::{build_log, build_next, ns, Built, SegSpec};

/// Answers a request instead of the store when it returns `Some`; may change the store first.
type Hook = Box<dyn FnMut(&mut BTreeMap<Key, Bytes>, &StorageRequest) -> Option<StorageResponse>>;

/// An honest store driving one compactor: it answers every request in order, grants at once on
/// `WantGrant`, and delivers `Tick` at each `WakeAt`.
struct Harness {
    objects: BTreeMap<Key, Bytes>,
    now: Instant,
    outstanding: VecDeque<(ReqId, StorageRequest)>,
    issued: Vec<StorageRequest>,
    notices: Vec<Notice>,
    released: Vec<u64>,
    want_grants: usize,
    grant_due: bool,
    closed: Option<CloseReason>,
    wake: Option<Instant>,
    /// Every output, in order.
    outputs: Vec<CompactorOutput>,
    /// The most deletes outstanding at once.
    max_deletes_outstanding: usize,
    hooks: Vec<Hook>,
}

impl Harness {
    fn new() -> Harness {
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

    fn start(&mut self, config: CompactorConfig) -> Compactor {
        let (mut c, initial) = Compactor::new(config, ns(), self.now);
        for out in initial {
            self.accept(out);
        }
        self.settle(&mut c);
        c
    }

    fn start_seeded(&mut self, config: CompactorConfig, seed: CompactorSeed) -> Compactor {
        let (mut c, initial) = Compactor::new_seeded(config, ns(), self.now, seed);
        for out in initial {
            self.accept(out);
        }
        self.settle(&mut c);
        c
    }

    fn accept(&mut self, out: CompactorOutput) {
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

    fn input(&mut self, c: &mut Compactor, input: CompactorInput) {
        c.handle(input, self.now);
        while let Some(out) = c.poll() {
            self.accept(out);
        }
    }

    /// Runs until quiescent without moving time.
    fn settle(&mut self, c: &mut Compactor) {
        let now = self.now.0;
        self.advance_to(c, now);
    }

    /// Answers requests, grants, and fires each wake-up due by `t` at its own instant.
    fn advance_to(&mut self, c: &mut Compactor, t: u64) {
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

    fn apply(&mut self, request: &StorageRequest) -> StorageResponse {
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

    fn store_log(&mut self, log: &[Built]) {
        for b in log {
            self.objects
                .insert(keys::log(&ns(), b.segment.header.segment), b.bytes.clone());
        }
    }

    /// Stores `ckpt/<s>` as the replay of `log[..s]`; returns its encoded length.
    fn store_checkpoint(&mut self, log: &[Built], s: usize) -> u64 {
        let bytes = encode_checkpoint(&replay(&log[..s]).to_checkpoint(&ns()));
        let len = bytes.len() as u64;
        self.objects
            .insert(keys::ckpt(&ns(), SegNo(s as u64)), bytes);
        len
    }

    fn gets_of(&self, key: &Key) -> usize {
        self.issued
            .iter()
            .filter(|r| matches!(r, StorageRequest::Get { key: k, .. } if k == key))
            .count()
    }

    fn log_get_slots(&self) -> Vec<u64> {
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
fn assert_tail_read(slots: &[u64], first: u64, end: u64) {
    assert_eq!(slots.iter().min(), Some(&first), "{slots:?}");
    for s in first..=end {
        assert!(slots.contains(&s), "slot {s} unread: {slots:?}");
    }
}

fn replay(log: &[Built]) -> Index {
    cambiumdb_core::index::replay(None, log.iter().map(|b| (b.segment.clone(), b.hash)))
        .expect("test log replays")
}

/// `n` chained segments, each putting one path.
fn log_of(n: usize) -> Vec<Built> {
    const PATHS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
    let specs: Vec<SegSpec> = (0..n)
        .map(|i| SegSpec::puts(1, vec![(i as u8, PATHS[i % PATHS.len()], b"v")]))
        .collect();
    build_log(&ns(), &specs)
}

fn bytes_of(log: &[Built]) -> u64 {
    log.iter().map(|b| b.bytes.len() as u64).sum()
}

fn config() -> CompactorConfig {
    CompactorConfig::default()
}

fn committed(b: &Built, with_bytes: bool) -> CompactorInput {
    CompactorInput::Committed {
        segment: b.segment.header.segment,
        bytes: with_bytes.then(|| b.bytes.clone()),
    }
}

fn estimate(index: &Index) -> u64 {
    207 * index.path_count() as u64 + 78 * index.outcomes().len() as u64
}

/// A compactor built over a log of 6 segments with `ckpt/4`, left idle.
fn built_over_six(h: &mut Harness) -> (Compactor, Vec<Built>) {
    let log = log_of(12);
    h.store_log(&log[..6]);
    h.store_checkpoint(&log, 4);
    let c = h.start(config());
    assert_eq!(c.phase_name(), "idle");
    assert_eq!(c.index().map(|i| i.last_segment()), Some(SegNo(6)));
    (c, log)
}

#[test]
fn first_grant_loads_newest_good_checkpoint_and_tail() {
    let mut h = Harness::new();
    let log = log_of(6);
    h.store_log(&log);
    h.store_checkpoint(&log, 2);
    let c4 = h.store_checkpoint(&log, 4);

    let (mut c, initial) = Compactor::new(config(), ns(), h.now);
    assert!(initial.contains(&CompactorOutput::WantGrant), "{initial:?}");
    assert_eq!(c.phase_name(), "waiting");
    assert_eq!(c.resident_bytes(), 0);
    assert!(h.issued.is_empty());
    for out in initial {
        h.accept(out);
    }
    h.settle(&mut c);

    assert_eq!(h.want_grants, 1);
    assert_eq!(h.gets_of(&keys::ckpt(&ns(), SegNo(4))), 1);
    assert_eq!(
        h.gets_of(&keys::ckpt(&ns(), SegNo(2))),
        0,
        "older one unread"
    );
    assert_tail_read(&h.log_get_slots(), 5, 7);
    let index = c.index().expect("resident after the build");
    assert_eq!(
        index.to_checkpoint(&ns()),
        replay(&log).to_checkpoint(&ns())
    );
    assert_eq!(c.phase_name(), "idle");
    assert_eq!(c.resident_bytes(), estimate(index));
    assert!(c.resident_bytes() > 0);
    assert_eq!(h.released, vec![c.resident_bytes()]);
    assert_eq!(
        c.trigger_state(),
        TriggerState {
            tail_segments: 2,
            tail_bytes: bytes_of(&log[4..]),
            last_checkpoint_bytes: c4,
        }
    );
    assert!(h.notices.is_empty());
    assert!(h.closed.is_none());
}

#[test]
fn falls_back_on_bad_checkpoint() {
    let mut h = Harness::new();
    let log = log_of(6);
    h.store_log(&log);
    let c2 = h.store_checkpoint(&log, 2);
    h.objects.insert(
        keys::ckpt(&ns(), SegNo(4)),
        Bytes::from_static(b"not a checkpoint"),
    );

    let c = h.start(config());

    assert_eq!(h.gets_of(&keys::ckpt(&ns(), SegNo(4))), 1);
    assert_eq!(h.gets_of(&keys::ckpt(&ns(), SegNo(2))), 1);
    assert_tail_read(&h.log_get_slots(), 3, 7);
    let index = c.index().expect("resident");
    assert_eq!(
        index.to_checkpoint(&ns()),
        replay(&log).to_checkpoint(&ns())
    );
    assert_eq!(c.trigger_state().tail_segments, 4);
    assert_eq!(c.trigger_state().last_checkpoint_bytes, c2);
    match &h.notices[..] {
        [Notice::CheckpointSkipped {
            segment,
            kind,
            reason,
        }] => {
            assert_eq!(*segment, SegNo(4));
            assert_eq!(*kind, SkipKind::Damaged);
            assert!(
                reason.starts_with(keys::ckpt(&ns(), SegNo(4)).as_str()),
                "{reason}"
            );
        }
        other => panic!("expected one skip, got {other:?}"),
    }

    // With no good checkpoint at all, the build replays from log/1.
    let mut h = Harness::new();
    h.store_log(&log);
    h.objects
        .insert(keys::ckpt(&ns(), SegNo(4)), Bytes::from_static(b"junk"));
    let c = h.start(config());
    assert_tail_read(&h.log_get_slots(), 1, 7);
    assert_eq!(
        c.index().unwrap().to_checkpoint(&ns()),
        replay(&log).to_checkpoint(&ns())
    );
}

#[test]
fn notices_without_index_count_only() {
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    h.input(&mut c, CompactorInput::Evict);
    assert!(c.index().is_none());
    let before = c.trigger_state();
    let issued = h.issued.len();

    // Five notices: three with bytes, two without. None of them reads or decodes anything.
    h.store_log(&log[6..]);
    for (i, b) in log[6..].iter().take(5).enumerate() {
        h.input(&mut c, committed(b, i < 3));
    }
    h.settle(&mut c);

    assert_eq!(
        h.issued.len(),
        issued,
        "no request for {:?}",
        &h.issued[issued..]
    );
    assert!(c.index().is_none());
    assert_eq!(c.resident_bytes(), 0);
    assert_eq!(h.want_grants, 1);
    assert_eq!(
        c.trigger_state(),
        TriggerState {
            tail_segments: before.tail_segments + 5,
            tail_bytes: before.tail_bytes + bytes_of(&log[6..9]),
            last_checkpoint_bytes: before.last_checkpoint_bytes,
        }
    );

    // A notice must not be counted twice, nor one at or below the known tail.
    h.input(&mut c, committed(&log[8], true));
    h.input(&mut c, committed(&log[2], true));
    assert_eq!(c.trigger_state().tail_segments, before.tail_segments + 5);
}

#[test]
fn notice_bytes_applied_when_resident() {
    // Good bytes are applied without a Get.
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    let issued = h.issued.len();
    h.input(&mut c, committed(&log[6], true));
    assert_eq!(h.issued.len(), issued);
    assert_eq!(
        c.index().unwrap().to_checkpoint(&ns()),
        replay(&log[..7]).to_checkpoint(&ns())
    );
    assert_eq!(c.resident_bytes(), estimate(c.index().unwrap()));

    // A notice without bytes is applied from a Get of its slot.
    h.store_log(&log[7..8]);
    h.input(&mut c, committed(&log[7], false));
    h.settle(&mut c);
    assert_eq!(h.log_get_slots().last(), Some(&8));
    assert_eq!(c.index().unwrap().last_segment(), SegNo(8));

    // Bytes that fail their CRC: reload.
    let mut bad = log[8].bytes.to_vec();
    let mid = bad.len() / 2;
    bad[mid] ^= 0xFF;
    h.input(
        &mut c,
        CompactorInput::Committed {
            segment: SegNo(9),
            bytes: Some(Bytes::from(bad)),
        },
    );
    assert!(c.index().is_none(), "a CRC failure drops the index");
    assert_eq!(c.resident_bytes(), 0);
    assert!(
        matches!(h.notices.last(), Some(Notice::CompactorReloaded { .. })),
        "{:?}",
        h.notices
    );

    // A segment whose prev_hash breaks the chain: reload.
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    let last = &log[5].segment.header;
    let forged = build_next(
        &ns(),
        7,
        last.last_seq.0,
        [0xAB; 32],
        &SegSpec::puts(1, vec![(99, "z", b"x")]),
        77,
    );
    h.input(&mut c, committed(&forged, true));
    assert!(c.index().is_none(), "a broken chain drops the index");
    match h.notices.last() {
        Some(Notice::CompactorReloaded { reason }) => {
            assert!(reason.contains("prev_hash"), "{reason}")
        }
        other => panic!("expected CompactorReloaded, got {other:?}"),
    }
    // Following goes on by counting.
    assert_eq!(c.trigger_state().tail_segments, 3);
    assert!(h.closed.is_none());
}

#[test]
fn fallback_poll_after_silence() {
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    h.input(&mut c, CompactorInput::Evict);
    let poll = config().fallback_poll_us;
    let built_at = h.now.0;
    let before = c.trigger_state();

    // Segments 7 and 8 land, but their notices are lost.
    h.store_log(&log[6..8]);
    let read = h.log_get_slots().len();
    h.advance_to(&mut c, built_at + poll - 1);
    assert_eq!(
        h.log_get_slots().len(),
        read,
        "nothing before the poll is due"
    );

    h.advance_to(&mut c, built_at + poll);
    assert_eq!(
        h.log_get_slots()[read..],
        [7, 8, 9],
        "one slot at a time, to the end"
    );
    assert_eq!(c.trigger_state().tail_segments, before.tail_segments + 2);
    assert_eq!(
        c.trigger_state().tail_bytes,
        before.tail_bytes + bytes_of(&log[6..8])
    );
    assert!(
        c.index().is_none(),
        "polling without an index decodes nothing"
    );

    // A notice postpones the next poll by a full period.
    h.store_log(&log[8..9]);
    let noticed_at = h.now.0 + poll / 2;
    h.advance_to(&mut c, noticed_at);
    h.input(&mut c, committed(&log[8], true));
    h.advance_to(&mut c, noticed_at + poll - 1);
    assert_eq!(
        h.log_get_slots().len(),
        read + 3,
        "the notice reset the timer"
    );
    h.advance_to(&mut c, noticed_at + poll);
    assert_eq!(h.log_get_slots()[read + 3..], [10]);
    assert!(h.closed.is_none());
}

#[test]
fn fallback_poll_applies_when_resident() {
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    h.store_log(&log[6..8]);
    let poll = config().fallback_poll_us;
    let t = h.now.0 + poll;
    h.advance_to(&mut c, t);
    assert_eq!(
        c.index().unwrap().to_checkpoint(&ns()),
        replay(&log[..8]).to_checkpoint(&ns())
    );
}

#[test]
fn evict_drops_index() {
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    assert!(c.resident_bytes() > 0);

    h.input(&mut c, CompactorInput::Evict);
    assert!(c.index().is_none());
    assert_eq!(c.resident_bytes(), 0);
    assert_eq!(c.phase_name(), "idle");

    // The next grant builds afresh from storage.
    let lists = h
        .issued
        .iter()
        .filter(|r| matches!(r, StorageRequest::List { .. }))
        .count();
    h.store_log(&log[6..7]);
    h.input(&mut c, CompactorInput::Grant);
    h.settle(&mut c);
    let lists_after = h
        .issued
        .iter()
        .filter(|r| matches!(r, StorageRequest::List { .. }))
        .count();
    assert_eq!(lists_after, lists + 1, "a fresh build lists ckpt/");
    assert_eq!(c.index().unwrap().last_segment(), SegNo(7));
}

#[test]
fn grant_with_resident_index_reads_only_what_is_outstanding() {
    let mut h = Harness::new();
    let (mut c, _log) = built_over_six(&mut h);
    let issued = h.issued.len();
    h.input(&mut c, CompactorInput::Grant);
    h.settle(&mut c);
    assert_eq!(h.issued.len(), issued, "nothing outstanding, nothing read");
    assert_eq!(h.released.len(), 2);
}

#[test]
fn permanent_error_closes() {
    let mut h = Harness::new();
    let (mut c, initial) = Compactor::new(config(), ns(), h.now);
    for out in initial {
        h.accept(out);
    }
    h.input(&mut c, CompactorInput::Grant);
    let (req, _) = h.outstanding.pop_front().expect("the ckpt/ listing");
    h.input(
        &mut c,
        CompactorInput::Storage {
            req,
            resp: StorageResponse::List(Err(cambiumdb_core::storage::StorageError::Permanent(
                "gone".into(),
            ))),
        },
    );
    assert_eq!(c.phase_name(), "closed");
    assert!(matches!(h.closed, Some(CloseReason::StoragePermanent(_))));
    assert_eq!(h.released, vec![0], "the grant is handed back");
}

#[test]
fn transient_errors_retry_after_backoff() {
    let mut h = Harness::new();
    let log = log_of(3);
    h.store_log(&log);
    let (mut c, initial) = Compactor::new(config(), ns(), h.now);
    for out in initial {
        h.accept(out);
    }
    h.input(&mut c, CompactorInput::Grant);
    let (req, _) = h.outstanding.pop_front().expect("the ckpt/ listing");
    h.input(
        &mut c,
        CompactorInput::Storage {
            req,
            resp: StorageResponse::List(Err(cambiumdb_core::storage::StorageError::Transient)),
        },
    );
    assert!(h.outstanding.is_empty(), "not retried at once");
    assert_eq!(h.wake, Some(Instant(config().backoff_initial_us)));
    h.settle(&mut c);
    assert!(c.index().is_none(), "still waiting on the timer");
    h.advance_to(&mut c, config().backoff_initial_us);
    assert_eq!(c.index().map(|i| i.last_segment()), Some(SegNo(3)));
}

// ---- writing checkpoints (spec section 2.1, steps 1 to 8) ---------------------------------

impl Harness {
    /// Answers, in order, every outstanding request that `pick` selects.
    fn answer_where(&mut self, c: &mut Compactor, pick: impl Fn(&StorageRequest) -> bool) {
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
    fn store_summary(&mut self, log: &[Built], s: usize) {
        let ckpt = self.objects[&ckpt_key(s as u64)].clone();
        let summary = replay(&log[..s]).summary(sha(&ckpt), SegNo(0), vec![]);
        self.objects
            .insert(sum_key(log, s as u64), encode_summary(&summary));
    }

    fn puts_under(&self, kind: &str) -> usize {
        self.issued
            .iter()
            .filter(|r| matches!(r, StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains(kind)))
            .count()
    }

    fn lists_of(&self, prefix: &Key) -> usize {
        self.issued
            .iter()
            .filter(|r| matches!(r, StorageRequest::List { prefix: p } if p == prefix))
            .count()
    }

    /// The checkpoint numbers deleted, ascending; panics on a delete of anything but a
    /// checkpoint or a summary.
    fn deleted(&self) -> Vec<u64> {
        let mut out: Vec<u64> = self
            .issued
            .iter()
            .filter_map(|r| match r {
                StorageRequest::Delete { key } if key.as_str().contains("/sum/") => None,
                StorageRequest::Delete { key } => {
                    assert!(key.as_str().contains("/ckpt/"), "deleted {key:?}");
                    keys::parse_number(key)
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
fn every(n: u64) -> CompactorConfig {
    CompactorConfig {
        checkpoint: CheckpointPolicy {
            min_segments: n,
            max_segments: n,
            ..CheckpointPolicy::default()
        },
        ..config()
    }
}

fn with_keep(n: u64, keep: u32) -> CompactorConfig {
    let mut c = every(n);
    c.checkpoint.keep_checkpoints = keep;
    c
}

fn sha(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}

fn ckpt_key(s: u64) -> Key {
    keys::ckpt(&ns(), SegNo(s))
}

fn sum_key(log: &[Built], s: u64) -> Key {
    keys::sum(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq)
}

fn expected_ckpt(log: &[Built], s: usize) -> Bytes {
    encode_checkpoint(&replay(&log[..s]).to_checkpoint(&ns()))
}

fn list(prefix: Key) -> StorageRequest {
    StorageRequest::List { prefix }
}

/// The requests other than log Gets, in issue order.
fn non_log(h: &Harness) -> Vec<StorageRequest> {
    h.issued
        .iter()
        .filter(|r| !matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/")))
        .cloned()
        .collect()
}

/// The segment after `prev`, putting a blob at path "blob".
fn blob_segment(prev: &Built, hash: [u8; 32]) -> Built {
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

#[test]
fn writes_checkpoint_then_readback_then_summary() {
    let mut h = Harness::new();
    let log = log_of(4);
    h.store_log(&log);
    let c = h.start(every(4));

    let ours = expected_ckpt(&log, 4);
    let ckpt = ckpt_key(4);
    let sum = sum_key(&log, 4);
    assert_eq!(
        non_log(&h),
        vec![
            list(keys::ckpt_prefix(&ns())), // the build's load
            list(keys::ckpt_prefix(&ns())), // step 3
            StorageRequest::PutIfAbsent {
                key: ckpt.clone(),
                bytes: ours.clone(),
            },
            StorageRequest::Get {
                key: ckpt.clone(),
                range: None,
            },
            StorageRequest::PutIfAbsent {
                key: sum.clone(),
                bytes: h.objects[&sum].clone(),
            },
        ]
    );
    let released_at = h
        .outputs
        .iter()
        .position(|o| matches!(o, CompactorOutput::Released { .. }))
        .expect("released");
    let last_request = h
        .outputs
        .iter()
        .rposition(|o| matches!(o, CompactorOutput::Storage { .. }))
        .unwrap();
    assert!(released_at > last_request, "{:?}", h.outputs);
    assert_eq!(h.released, vec![c.resident_bytes()]);
    assert!(c.resident_bytes() > 0);
    assert_eq!(c.phase_name(), "idle");
    assert_eq!(h.objects[&ckpt], ours);
    assert_eq!(
        c.trigger_state(),
        TriggerState {
            tail_segments: 0,
            tail_bytes: 0,
            last_checkpoint_bytes: ours.len() as u64,
        }
    );
    assert_eq!(h.want_grants, 1);
    assert!(h.closed.is_none());
}

#[test]
fn checkpoint_equals_replay() {
    // Followed by notices with a resident index: no read at all to write it.
    let mut h = Harness::new();
    let mut log = log_of(7);
    let blob_hash = [0xB1; 32];
    log.push(blob_segment(&log[6], blob_hash));
    h.store_log(&log[..6]);
    h.store_checkpoint(&log, 4);
    let mut c = h.start(every(4));
    assert_eq!(h.want_grants, 1, "a tail of 2 is not due");
    assert!(!h.objects.contains_key(&ckpt_key(6)));

    h.store_log(&log[6..8]);
    h.input(&mut c, committed(&log[6], true));
    h.input(&mut c, committed(&log[7], true));
    assert_eq!(h.want_grants, 2, "a tail of 4 is due");
    assert_eq!(c.phase_name(), "waiting");
    let issued = h.issued.len();
    h.settle(&mut c);
    assert!(
        h.issued[issued..].iter().all(
            |r| !matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/"))
        ),
        "{:?}",
        &h.issued[issued..]
    );

    let stored = h.objects[&ckpt_key(8)].clone();
    let want = replay(&log);
    assert_eq!(
        decode_checkpoint(&stored).unwrap(),
        want.to_checkpoint(&ns())
    );
    let summary = decode_summary(&h.objects[&sum_key(&log, 8)]).unwrap();
    assert_eq!(
        summary,
        want.summary(sha(&stored), SegNo(4), vec![(SegNo(8), blob_hash)])
    );
    assert_eq!(
        summary.pinned_segments,
        want.pinned_segments().collect::<Vec<_>>()
    );

    // Built from storage alone, from log/1.
    let mut h = Harness::new();
    let log = log_of(5);
    h.store_log(&log);
    h.start(every(5));
    assert_eq!(
        decode_checkpoint(&h.objects[&ckpt_key(5)]).unwrap(),
        replay(&log).to_checkpoint(&ns())
    );
    let summary = decode_summary(&h.objects[&sum_key(&log, 5)]).unwrap();
    assert_eq!(summary.covers_from, SegNo(0));
    assert_eq!(summary.checkpoint_sha256, sha(&h.objects[&ckpt_key(5)]));
}

#[test]
fn readback_mismatch_writes_no_summary() {
    let mut h = Harness::new();
    let log = log_of(4);
    h.store_log(&log);
    let ckpt = ckpt_key(4);
    let k = ckpt.clone();
    h.hooks.push(Box::new(move |_, r| match r {
        StorageRequest::Get { key, .. } if *key == k => Some(StorageResponse::Get(Ok(Some(
            Bytes::from_static(b"other bytes"),
        )))),
        _ => None,
    }));
    let mut c = h.start(every(4));

    assert!(h.objects.contains_key(&ckpt), "the put landed");
    assert_eq!(h.gets_of(&ckpt), 1, "read back once");
    assert_eq!(h.puts_under("/sum/"), 0, "no summary");
    assert_eq!(h.lists_of(&keys::sum_prefix(&ns())), 0, "no thinning");
    assert_eq!(h.released.len(), 1);
    assert_eq!(c.phase_name(), "idle");
    assert!(c.index().is_some(), "the index stays resident");
    assert!(h.closed.is_none());

    // Not tried again until the tail passes it.
    h.input(&mut c, CompactorInput::Tick);
    assert_eq!(h.want_grants, 1);
}

#[test]
fn lists_before_put_and_reloads_if_ahead() {
    let mut h = Harness::new();
    let log = log_of(12);
    h.store_log(&log[..8]);
    h.store_checkpoint(&log, 4);
    // Another compactor writes ckpt/10, the log having reached 10, just before our listing.
    let later_log = log[8..10].to_vec();
    let later_ckpt = expected_ckpt(&log, 10);
    let later_len = later_ckpt.len() as u64;
    let mut lists = 0;
    h.hooks.push(Box::new(move |objs, r| {
        if matches!(r, StorageRequest::List { prefix } if prefix.as_str().ends_with("/ckpt/")) {
            lists += 1;
            if lists == 2 {
                for b in &later_log {
                    objs.insert(keys::log(&ns(), b.segment.header.segment), b.bytes.clone());
                }
                objs.insert(ckpt_key(10), later_ckpt.clone());
            }
        }
        None
    }));
    let c = h.start(every(4));

    assert_eq!(h.puts_under("/ckpt/"), 0, "{:?}", h.issued);
    assert_eq!(
        h.lists_of(&keys::ckpt_prefix(&ns())),
        3,
        "load, step 3, reload"
    );
    assert_eq!(
        h.gets_of(&ckpt_key(10)),
        1,
        "reloaded from the newer checkpoint"
    );
    let index = c.index().expect("resident");
    assert_eq!(
        index.to_checkpoint(&ns()),
        replay(&log[..10]).to_checkpoint(&ns())
    );
    assert_eq!(h.released.len(), 1, "one grant, one release");
    assert_eq!(c.trigger_state().last_checkpoint_bytes, later_len);
    assert_eq!(c.phase_name(), "idle");
    assert_eq!(h.want_grants, 1);
    assert!(h.closed.is_none());
}

#[test]
fn already_exists_same_or_decodable_is_present() {
    let log = log_of(4);
    let ours = expected_ckpt(&log, 4);
    let mut other = replay(&log).to_checkpoint(&ns());
    other.outcomes.clear();
    let other = encode_checkpoint(&other);
    assert_ne!(other, ours);
    let mut wrong_seq = replay(&log).to_checkpoint(&ns());
    wrong_seq.last_seq = Seq(99);
    let cases = [
        ("same bytes", ours.clone(), true),
        ("other bytes, same checkpoint", other, true),
        ("junk", Bytes::from_static(b"junk"), false),
        ("another last_seq", encode_checkpoint(&wrong_seq), false),
    ];
    for (label, stored, present) in cases {
        let mut h = Harness::new();
        h.store_log(&log);
        // A racing writer puts it between our listing and our put.
        let (k, s) = (ckpt_key(4), stored.clone());
        h.hooks.push(Box::new(move |objs, r| match r {
            StorageRequest::PutIfAbsent { key, .. } if *key == k && !objs.contains_key(&k) => {
                objs.insert(k.clone(), s.clone());
                Some(StorageResponse::Put(Ok(PutOutcome::AlreadyExists)))
            }
            _ => None,
        }));
        let c = h.start(every(4));

        assert_eq!(h.objects[&ckpt_key(4)], stored, "{label}");
        assert_eq!(
            h.gets_of(&ckpt_key(4)),
            1,
            "{label}: that Get is the read-back"
        );
        if present {
            let summary = decode_summary(&h.objects[&sum_key(&log, 4)]).unwrap();
            assert_eq!(summary.checkpoint_sha256, sha(&stored), "{label}");
            assert_eq!(c.trigger_state().last_checkpoint_bytes, stored.len() as u64);
        } else {
            assert_eq!(h.puts_under("/sum/"), 0, "{label}");
        }
        assert_eq!(h.released.len(), 1, "{label}");
        assert!(h.closed.is_none(), "{label}");
    }
}

fn ckpts_left(h: &Harness) -> Vec<u64> {
    h.objects
        .keys()
        .filter(|k| k.as_str().contains("/ckpt/"))
        .filter_map(keys::parse_number)
        .collect()
}

fn summaries_left(h: &Harness) -> Vec<u64> {
    h.objects
        .keys()
        .filter_map(keys::parse_sum)
        .map(|(s, _)| s.0)
        .collect()
}

/// Lands `slots` with notices and lets the compactor act on them.
fn land(h: &mut Harness, c: &mut Compactor, log: &[Built], slots: std::ops::RangeInclusive<u64>) {
    for s in slots {
        let b = &log[s as usize - 1];
        h.store_log(std::slice::from_ref(b));
        h.input(c, committed(b, true));
        h.settle(c);
    }
}

#[test]
fn thinning_in_compactor_keeps_newest_eligible() {
    let mut h = Harness::new();
    let log = log_of(8);
    // From before this compactor: ckpt/1, with no summary.
    h.store_log(&log[..2]);
    h.store_checkpoint(&log, 1);
    let mut c = h.start(with_keep(2, 2));
    land(&mut h, &mut c, &log, 3..=3);
    assert_eq!(
        ckpts_left(&h),
        vec![1, 3],
        "one eligible of two kept: nothing goes"
    );
    land(&mut h, &mut c, &log, 4..=5);
    assert_eq!(ckpts_left(&h), vec![3, 5], "below the kept 3 and 5");
    assert_eq!(
        h.lists_of(&keys::sum_prefix(&ns())),
        1,
        "ckpt/1's summary key is unknown: one listing"
    );
    land(&mut h, &mut c, &log, 6..=7);
    assert_eq!(ckpts_left(&h), vec![5, 7]);
    assert_eq!(
        summaries_left(&h),
        vec![5, 7],
        "ckpt/3's summary went with it"
    );
    assert_eq!(
        h.lists_of(&keys::sum_prefix(&ns())),
        1,
        "its summary key was known"
    );
    assert_eq!(
        h.lists_of(&keys::ckpt_prefix(&ns())),
        4,
        "the load, then one per checkpoint"
    );
    assert_eq!(h.deleted(), vec![1, 3]);
    let order: Vec<&str> = h
        .issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::Delete { key } => Some(key.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        order,
        vec![
            ckpt_key(1).as_str(),
            ckpt_key(3).as_str(),
            sum_key(&log, 3).as_str()
        ],
        "checkpoint first"
    );
    assert!(h.closed.is_none());
}

/// `ckpt/1` and `ckpt/2` with summaries this compactor did not write, and a summary for a
/// segment 3 whose checkpoint is gone; the compactor loads `ckpt/2` and writes `ckpt/4`.
fn unknown_summaries_run(keep: u32) -> Harness {
    let mut h = Harness::new();
    let log = log_of(4);
    h.store_log(&log);
    for s in [1, 2] {
        h.store_checkpoint(&log, s);
        h.store_summary(&log, s);
    }
    h.objects
        .insert(sum_key(&log, 3), Bytes::from_static(b"orphan"));
    h.start(with_keep(2, keep));
    assert!(h.objects.contains_key(&sum_key(&log, 4)));
    assert!(h.closed.is_none());
    h
}

#[test]
fn unknown_summaries_are_not_eligible() {
    // Counting ckpt/1 and ckpt/2 would cut at 2 and delete ckpt/1; unverified, they count
    // for nothing, so with one eligible of two kept nothing goes.
    let h = unknown_summaries_run(2);
    assert!(h.deleted().is_empty());
    assert_eq!(h.lists_of(&keys::sum_prefix(&ns())), 0);
    assert_eq!(ckpts_left(&h), vec![1, 2, 4]);

    // 0 counts as 1: everything below ours goes, with its summaries and the orphan.
    let h = unknown_summaries_run(0);
    assert_eq!(h.deleted(), vec![1, 2]);
    assert_eq!(ckpts_left(&h), vec![4]);
    assert_eq!(summaries_left(&h), vec![4]);

    // u32::MAX turns thinning off.
    let h = unknown_summaries_run(u32::MAX);
    assert!(h.deleted().is_empty());
    assert_eq!(summaries_left(&h), vec![1, 2, 3, 4]);

    // At most `probe_window` deletes at once.
    let mut h = Harness::new();
    let log = log_of(8);
    h.store_log(&log);
    for s in 1..=7 {
        h.store_checkpoint(&log, s);
        h.store_summary(&log, s);
    }
    h.start(CompactorConfig {
        probe_window: 2,
        ..with_keep(1, 1)
    });
    assert_eq!(h.deleted(), (1..=7).collect::<Vec<_>>());
    assert_eq!(summaries_left(&h), vec![8]);
    assert_eq!(h.max_deletes_outstanding, 2);
}

#[test]
fn write_errors_retry_and_permanent_closes() {
    // A Transient put and an Ambiguous delete (that did not happen) are retried after backoff.
    let mut h = Harness::new();
    let log = log_of(4);
    h.store_log(&log);
    for s in [1, 2] {
        h.store_checkpoint(&log, s);
        h.store_summary(&log, s);
    }
    let mut failed_put = false;
    let mut failed_delete = false;
    h.hooks.push(Box::new(move |_, r| match r {
        StorageRequest::PutIfAbsent { key, .. }
            if key.as_str().contains("/ckpt/") && !failed_put =>
        {
            failed_put = true;
            Some(StorageResponse::Put(Err(StorageError::Transient)))
        }
        StorageRequest::Delete { .. } if !failed_delete => {
            failed_delete = true;
            Some(StorageResponse::Delete(Err(StorageError::Ambiguous)))
        }
        _ => None,
    }));
    let mut c = h.start(with_keep(2, 1));
    assert!(h.released.is_empty(), "waiting on a retry");
    h.advance_to(&mut c, 10 * config().backoff_max_us);
    assert_eq!(h.puts_under("/ckpt/"), 2);
    assert!(h.objects.contains_key(&sum_key(&log, 4)));
    assert_eq!(h.deleted(), vec![1, 2]);
    assert_eq!(ckpts_left(&h), vec![4]);
    assert_eq!(h.released.len(), 1);
    assert!(h.closed.is_none());

    // A Permanent error closes, handing the grant back.
    let mut h = Harness::new();
    h.store_log(&log);
    h.hooks.push(Box::new(|_, r| match r {
        StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains("/sum/") => Some(
            StorageResponse::Put(Err(StorageError::Permanent("denied".into()))),
        ),
        _ => None,
    }));
    let c = h.start(every(4));
    assert_eq!(c.phase_name(), "closed");
    assert!(matches!(h.closed, Some(CloseReason::StoragePermanent(_))));
    assert_eq!(h.released, vec![0]);
}

/// The ratio trigger, with no segment bounds: C = 0 makes the first checkpoint due at once,
/// and each next one comes on exactly the notice that brings the tail's bytes to C.
#[test]
fn ratio_binds() {
    let cfg = CompactorConfig {
        checkpoint: CheckpointPolicy {
            ratio_permille: 1_000,
            min_segments: 1,
            max_segments: u64::MAX,
            keep_checkpoints: u32::MAX,
        },
        ..config()
    };
    let mut h = Harness::new();
    let log = log_of(60);
    h.store_log(&log[..1]);
    let mut c = h.start(cfg);
    assert!(h.objects.contains_key(&ckpt_key(1)), "C = 0: due at once");
    let mut c_bytes = h.objects[&ckpt_key(1)].len() as u64;
    let mut since = 0u64;
    let mut written = vec![1];
    for b in &log[1..] {
        h.store_log(std::slice::from_ref(b));
        h.input(&mut c, committed(b, true));
        h.settle(&mut c);
        since += b.bytes.len() as u64;
        let slot = b.segment.header.segment.0;
        let wrote = h.objects.contains_key(&ckpt_key(slot));
        assert_eq!(
            wrote,
            since >= c_bytes,
            "slot {slot}: tail {since} B, C {c_bytes} B"
        );
        if wrote {
            c_bytes = h.objects[&ckpt_key(slot)].len() as u64;
            since = 0;
            written.push(slot);
        }
    }
    assert!(written.len() >= 3, "{written:?}");
    assert_eq!(h.want_grants, written.len());
}

#[test]
fn fetch_empty_reloads() {
    let mut h = Harness::new();
    let (mut c, log) = built_over_six(&mut h);
    // Slot 7 is notified without bytes, but its Get finds nothing.
    h.input(&mut c, committed(&log[6], false));
    h.settle(&mut c);
    assert_eq!(
        h.gets_of(&keys::log(&ns(), SegNo(7))),
        2,
        "the build's probe, then the fetch"
    );
    assert!(c.index().is_none());
    match h.notices.last() {
        Some(Notice::CompactorReloaded { reason }) => {
            assert!(reason.contains("slot 7"), "{reason}")
        }
        other => panic!("expected CompactorReloaded, got {other:?}"),
    }
    assert_eq!(c.trigger_state().tail_segments, 3, "still counted");
    assert!(h.closed.is_none());
}

#[test]
fn bad_tail_segment_abandons_build() {
    let mut h = Harness::new();
    let log = log_of(6);
    h.store_log(&log);
    h.store_checkpoint(&log, 4);
    let mut bad = log[4].bytes.to_vec();
    let mid = bad.len() / 2;
    bad[mid] ^= 0xFF;
    h.objects
        .insert(keys::log(&ns(), SegNo(5)), Bytes::from(bad));

    let c = h.start(config());
    assert!(c.index().is_none());
    assert_eq!(
        h.released,
        vec![0],
        "the grant is handed back with nothing resident"
    );
    assert_eq!(c.phase_name(), "idle");
    match &h.notices[..] {
        [Notice::CompactorReloaded { reason }] => assert!(reason.contains("slot 5"), "{reason}"),
        other => panic!("expected one CompactorReloaded, got {other:?}"),
    }
    assert!(h.closed.is_none());
}

#[test]
fn grant_evict_and_notice_during_build() {
    let mut h = Harness::new();
    let log = log_of(8);
    h.store_log(&log[..6]);
    h.store_checkpoint(&log, 4);
    let (mut c, initial) = Compactor::new(config(), ns(), h.now);
    for out in initial {
        h.accept(out);
    }
    h.grant_due = false;
    h.input(&mut c, CompactorInput::Grant);
    let is_ckpt_io = |r: &StorageRequest| !matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/"));
    h.answer_where(&mut c, is_ckpt_io); // the listing
    h.answer_where(&mut c, is_ckpt_io); // ckpt/4
                                        // Only slot 5 is read until a segment's size is known; then the tail read finds the end
                                        // at 7 while slot 6 is still unanswered.
    let slot_is = |want: fn(u64) -> bool| {
        move |r: &StorageRequest| {
            matches!(r, StorageRequest::Get { key, .. }
                if key.as_str().contains("/log/") && keys::parse_number(key).is_some_and(want))
        }
    };
    h.answer_where(&mut c, slot_is(|n| n == 5));
    h.answer_where(&mut c, slot_is(|n| n > 6));
    assert_eq!(c.phase_name(), "follow");
    assert_eq!(h.outstanding.len(), 1, "slot 6");

    // Mid-build: a Grant and an Evict change nothing, and slot 7 lands with a notice.
    h.input(&mut c, CompactorInput::Grant);
    h.input(&mut c, CompactorInput::Evict);
    h.store_log(&log[6..7]);
    h.input(&mut c, committed(&log[6], true));
    assert_eq!(c.phase_name(), "follow");
    h.settle(&mut c);

    assert_eq!(h.lists_of(&keys::ckpt_prefix(&ns())), 1, "one build");
    assert_eq!(h.released.len(), 1);
    let index = c
        .index()
        .expect("resident: the Evict came during the build");
    assert_eq!(
        index.last_segment(),
        SegNo(7),
        "the notice is applied after the build"
    );
    assert_eq!(
        h.gets_of(&keys::log(&ns(), SegNo(7))),
        1,
        "from the notice's bytes: only the probe read slot 7"
    );
    assert_eq!(c.trigger_state().tail_segments, 3);
    assert!(h.notices.is_empty());
}

#[test]
fn ahead_buffer_is_bounded() {
    let mut h = Harness::new();
    let log = log_of(12);
    h.store_log(&log[..6]);
    h.store_checkpoint(&log, 4);
    let budget = 2 * log.iter().map(|b| b.bytes.len() as u64).max().unwrap();
    let mut c = h.start(CompactorConfig {
        probe_bytes: budget,
        ..config()
    });
    h.store_log(&log[6..]);
    // Slot 7's notice is lost; 8 to 12 arrive with their bytes while 7 is fetched.
    for b in &log[7..] {
        h.input(&mut c, committed(b, true));
    }
    let held = c.resident_bytes() - estimate(c.index().unwrap());
    assert!(
        held > 0 && held <= budget,
        "{held} B held, budget {budget} B"
    );

    h.settle(&mut c);
    assert_eq!(c.index().unwrap().last_segment(), SegNo(12));
    assert_eq!(
        c.index().unwrap().to_checkpoint(&ns()),
        replay(&log).to_checkpoint(&ns())
    );
    assert_eq!(
        c.resident_bytes(),
        estimate(c.index().unwrap()),
        "nothing held"
    );
    assert!(h.notices.is_empty());
    assert!(h.closed.is_none());
}

#[test]
fn poll_answered_while_waiting_arms_no_past_wake() {
    // A fallback poll still in flight when the trigger asks for a grant is answered while the
    // compactor waits for it. The poll timer must not restart then: it would be due in the
    // past once the wait outlasts it, and the compactor would ask for a wake-up at that past
    // instant after every tick, for as long as the grant took (the simulator spun on it).
    let mut h = Harness::new();
    let log = log_of(12);
    h.store_log(&log[..6]);
    h.store_checkpoint(&log, 4);
    let mut c = h.start(every(4));
    assert_eq!(c.phase_name(), "idle");
    let poll = config().fallback_poll_us;
    h.store_log(&log[6..8]);
    // The poll goes out; slot 7 and 8's notices arrive while it is in flight and make the
    // trigger due, so the compactor asks for a grant, which the pool does not give yet.
    h.now = Instant(h.now.0 + poll);
    h.input(&mut c, CompactorInput::Tick);
    assert_eq!(
        h.log_get_slots().last(),
        Some(&7),
        "the poll asks for slot 7"
    );
    h.input(&mut c, committed(&log[6], true));
    h.input(&mut c, committed(&log[7], true));
    assert_eq!(c.phase_name(), "waiting");
    h.grant_due = false;
    // The poll's answers: slot 7, then slot 9, which is empty.
    h.answer_where(&mut c, |r| matches!(r, StorageRequest::Get { .. }));
    h.answer_where(&mut c, |r| matches!(r, StorageRequest::Get { .. }));
    assert!(h.outstanding.is_empty());
    // Long after a poll period, still waiting: a tick leaves no wake-up due at or before now.
    h.now = Instant(h.now.0 + 3 * poll);
    let mark = h.outputs.len();
    h.input(&mut c, CompactorInput::Tick);
    let past: Vec<_> = h.outputs[mark..]
        .iter()
        .filter(|o| matches!(o, CompactorOutput::WakeAt(t) if *t <= h.now))
        .collect();
    assert!(past.is_empty(), "wake-ups in the past: {past:?}");
    assert_eq!(c.phase_name(), "waiting");
}

/// Seeded from the owner's recovery (checkpoint 2 of 1,000 bytes, head 4), a compactor with a
/// 5-segment trigger issues no request and asks for no grant until the trigger is due; then it
/// builds and writes as usual.
#[test]
fn seeded_compactor_waits_until_due() {
    let mut h = Harness::new();
    let log = log_of(8);
    h.store_log(&log[..4]);
    let ck = h.store_checkpoint(&log, 2);
    let seed = CompactorSeed {
        checkpoint: SegNo(2),
        checkpoint_bytes: ck,
        newest_listed: SegNo(2),
        head: SegNo(4),
        tail_bytes: bytes_of(&log[2..4]),
    };
    let config = CompactorConfig {
        checkpoint: CheckpointPolicy {
            ratio_permille: 1_000_000,
            min_segments: 5,
            max_segments: 5,
            ..CheckpointPolicy::default()
        },
        ..config()
    };
    let mut c = h.start_seeded(config, seed);
    assert_eq!(c.phase_name(), "idle");
    assert!(h.issued.is_empty(), "{:?}", h.issued);
    assert_eq!(h.want_grants, 0);
    assert_eq!(
        c.trigger_state(),
        TriggerState {
            tail_segments: 2,
            tail_bytes: bytes_of(&log[2..4]),
            last_checkpoint_bytes: ck,
        }
    );
    assert_eq!(c.known_tail(), SegNo(4));
    assert!(h.wake.is_some(), "the fallback poll is armed");

    // Notices at and below the head count nothing; 5 and 6 do, short of the trigger.
    h.store_log(&log[4..7]);
    h.input(&mut c, committed(&log[3], true));
    for b in &log[4..6] {
        h.input(&mut c, committed(b, true));
    }
    h.settle(&mut c);
    assert!(h.issued.is_empty(), "{:?}", h.issued);
    assert_eq!(h.want_grants, 0);
    assert_eq!(c.trigger_state().tail_segments, 4);

    // Slot 7 makes the tail 5: it asks, builds from storage and writes ckpt/7.
    h.input(&mut c, committed(&log[6], true));
    h.settle(&mut c);
    assert_eq!(h.want_grants, 1);
    assert!(h.objects.contains_key(&ckpt_key(7)), "{:?}", h.issued);
    assert!(h.closed.is_none());
}

/// A seed already past the trigger asks for a grant at once.
#[test]
fn seeded_compactor_due_at_start_asks_at_once() {
    let log = log_of(3);
    let seed = CompactorSeed {
        checkpoint: SegNo(0),
        checkpoint_bytes: 0,
        newest_listed: SegNo(0),
        head: SegNo(3),
        tail_bytes: bytes_of(&log),
    };
    let (_, initial) = Compactor::new_seeded(every(1), ns(), Instant(0), seed);
    assert!(initial.contains(&CompactorOutput::WantGrant), "{initial:?}");
    // Below a listed checkpoint nothing is due, whatever the tail.
    let seed = CompactorSeed {
        newest_listed: SegNo(5),
        ..seed
    };
    let (_, initial) = Compactor::new_seeded(every(1), ns(), Instant(0), seed);
    assert!(
        !initial.contains(&CompactorOutput::WantGrant),
        "{initial:?}"
    );
}
