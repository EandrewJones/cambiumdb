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
use cambiumdb_core::retention::LogRetention;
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

    /// Stores `ckpt/<s>-<last_seq>` as the replay of `log[..s]`; returns its encoded length.
    fn store_checkpoint(&mut self, log: &[Built], s: usize) -> u64 {
        let bytes = encode_checkpoint(&replay(&log[..s]).to_checkpoint(&ns()));
        let len = bytes.len() as u64;
        let last_seq = log[s - 1].segment.header.last_seq;
        self.objects
            .insert(keys::ckpt(&ns(), SegNo(s as u64), last_seq), bytes);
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
    assert_eq!(h.gets_of(&ckpt_key(4)), 1);
    assert_eq!(h.gets_of(&ckpt_key(2)), 0, "older one unread");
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
    h.objects
        .insert(ckpt_key(4), Bytes::from_static(b"not a checkpoint"));

    let c = h.start(config());

    assert_eq!(h.gets_of(&ckpt_key(4)), 1);
    assert_eq!(h.gets_of(&ckpt_key(2)), 1);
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
            assert!(reason.starts_with(ckpt_key(4).as_str()), "{reason}");
        }
        other => panic!("expected one skip, got {other:?}"),
    }

    // With no good checkpoint at all, the build replays from log/1.
    let mut h = Harness::new();
    h.store_log(&log);
    h.objects.insert(ckpt_key(4), Bytes::from_static(b"junk"));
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

/// The key of the checkpoint at segment `s` of `log_of`'s logs, one op per segment, so
/// `last_seq` is `s`.
fn ckpt_key(s: u64) -> Key {
    keys::ckpt(&ns(), SegNo(s), Seq(s))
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
        .filter_map(keys::parse_ckpt)
        .map(|(s, _)| s.0)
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
    unknown_summaries_with(with_keep(2, keep))
}

fn unknown_summaries_with(config: CompactorConfig) -> Harness {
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

#[test]
fn unknown_summaries_are_not_eligible() {
    // Counting ckpt/1 and ckpt/2 would cut at 2 and delete ckpt/1; unverified, they count
    // for nothing, so with one eligible of two kept nothing goes.
    let h = unknown_summaries_run(2);
    assert!(h.deleted().is_empty());
    assert_eq!(h.lists_of(&keys::sum_prefix(&ns())), 0);
    assert_eq!(ckpts_left(&h), vec![1, 2, 4]);

    // 0 counts as 1: everything below ours goes, with its summaries. The orphaned summary at
    // 3 stays: thinning's `sum/` listing follows its `ckpt/` one, so it cannot tell an orphan
    // from a racing compactor's new summary; GC can (below).
    let h = unknown_summaries_run(0);
    assert_eq!(h.deleted(), vec![1, 2]);
    assert_eq!(ckpts_left(&h), vec![4]);
    assert_eq!(summaries_left(&h), vec![3, 4]);

    // With log retention, GC deletes the orphan below its floor. Loading `ckpt/2` taught the
    // compactor its sha, so `sum/2` verifies: with 2 and 4 eligible and 1 kept, the floor is 4.
    let h = unknown_summaries_with(CompactorConfig {
        log_retention: Some(LogRetention {
            keep_checkpoints: 1,
        }),
        ..with_keep(2, u32::MAX)
    });
    assert_eq!(ckpts_left(&h), vec![4]);
    assert_eq!(summaries_left(&h), vec![4]);
    assert_eq!(gc_passes(&h.notices).first().map(|p| p.0), Some(SegNo(4)));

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

// ---- garbage collection (spec section 3) --------------------------------------------------

/// What a segment of a [`chain`] holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seg {
    /// One inline put of the path.
    Put(&'static str),
    /// An empty fence: the first segment of its epoch.
    Fence,
    /// One blob put of path "blob", content hash `[n; 32]`.
    Blob(u8),
}

fn blob_hash(n: u8) -> [u8; 32] {
    [n; 32]
}

/// A chained log from slot 1: `(epoch, what)` per segment.
fn chain(specs: &[(u64, Seg)]) -> Vec<Built> {
    let mut out: Vec<Built> = Vec::new();
    for (i, &(epoch, what)) in specs.iter().enumerate() {
        let no = i as u64 + 1;
        let (last_seq, prev) = out
            .last()
            .map_or((0, [0; 32]), |b| (b.segment.header.last_seq.0, b.hash));
        let spec = match what {
            Seg::Fence => SegSpec::puts(epoch, vec![]),
            Seg::Put(p) => SegSpec::puts(epoch, vec![(no as u8, p, b"v")]),
            Seg::Blob(_) => SegSpec::puts(epoch, vec![(no as u8, "blob", b"x")]),
        };
        let mut b = build_next(&ns(), no, last_seq, prev, &spec, no);
        if let Seg::Blob(n) = what {
            for e in &mut b.segment.entries {
                for u in e.updates.values_mut() {
                    *u = LoggedUpdate::Put {
                        content: Content::Blob {
                            hash: blob_hash(n),
                            size: 1 << 20,
                        },
                        metadata: Metadata::new(),
                    };
                }
            }
            let (bytes, segment) = cambiumdb_core::encoding::encode_segment_filled(&b.segment);
            let hash = cambiumdb_core::encoding::segment_hash(&bytes);
            b = Built {
                segment,
                bytes,
                hash,
            };
        }
        out.push(b);
    }
    out
}

/// A checkpoint every `n` segments, log retention keeping `keep`.
fn retaining(n: u64, keep: u32) -> CompactorConfig {
    CompactorConfig {
        log_retention: Some(LogRetention {
            keep_checkpoints: keep,
        }),
        ..every(n)
    }
}

fn log_key(s: u64) -> Key {
    keys::log(&ns(), SegNo(s))
}

fn blob_key(s: u64, n: u8) -> Key {
    keys::blob(&ns(), SegNo(s), &blob_hash(n))
}

/// The blob keys a segment of `log` refers to.
fn blobs_of(b: &Built) -> Vec<Key> {
    b.segment
        .entries
        .iter()
        .flat_map(|e| e.updates.values())
        .filter_map(|u| match u {
            LoggedUpdate::Put {
                content: Content::Blob { hash, .. },
                ..
            } => Some(keys::blob(&ns(), b.segment.header.segment, hash)),
            _ => None,
        })
        .collect()
}

/// The `GcPass` notices so far: floor, deleted, pinned segments, pinned bytes, live bytes.
fn gc_passes(notices: &[Notice]) -> Vec<(SegNo, u64, u64, u64, u64)> {
    notices
        .iter()
        .filter_map(|n| match n {
            Notice::GcPass {
                floor,
                deleted,
                pinned_segments,
                pinned_bytes,
                live_bytes,
            } => Some((
                *floor,
                *deleted,
                *pinned_segments,
                *pinned_bytes,
                *live_bytes,
            )),
            _ => None,
        })
        .collect()
}

fn is_log_list(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::List { prefix }
        if prefix.as_str().starts_with(keys::log_prefix(&ns()).as_str()))
}

impl Harness {
    /// Lands `slots` with notices, each segment's blobs stored first, as an owner would.
    fn land_blobs(
        &mut self,
        c: &mut Compactor,
        log: &[Built],
        slots: std::ops::RangeInclusive<u64>,
    ) {
        for s in slots {
            let b = &log[s as usize - 1];
            for k in blobs_of(b) {
                self.objects.insert(k, Bytes::from_static(b"blob"));
            }
            self.store_log(std::slice::from_ref(b));
            self.input(c, committed(b, true));
            self.settle(c);
        }
    }

    fn has(&self, k: &Key) -> bool {
        self.objects.contains_key(k)
    }

    /// For each GC pass, in order, whether it listed `log/` (a sweep).
    fn sweeps(&self) -> Vec<bool> {
        let mut out = Vec::new();
        let mut listed = false;
        for o in &self.outputs {
            match o {
                CompactorOutput::Storage { request, .. } if is_log_list(request) => listed = true,
                CompactorOutput::Notice(Notice::GcPass { .. }) => {
                    out.push(listed);
                    listed = false;
                }
                _ => {}
            }
        }
        out
    }
}

/// Slots 1 to 8. Epochs start at 1, 4 (an empty fence) and 8 (an empty fence). "a" is put at
/// 1, 2, 6 and 7; "blob" at 3 (blob 1) and 5 (blob 2, which overwrites it). At 8 the live
/// values are "a" at 7 (inline) and blob 2 at 5.
fn fenced_log() -> Vec<Built> {
    chain(&[
        (1, Seg::Put("a")),
        (1, Seg::Put("a")),
        (1, Seg::Blob(1)),
        (2, Seg::Fence),
        (2, Seg::Blob(2)),
        (2, Seg::Put("a")),
        (2, Seg::Put("a")),
        (3, Seg::Fence),
    ])
}

#[test]
fn gc_trims_below_floor_keeps_fences_and_pins() {
    let mut h = Harness::new();
    let log = fenced_log();
    let mut c = h.start(retaining(2, 1));
    h.land_blobs(&mut c, &log, 1..=8);
    assert!(h.closed.is_none(), "{:?}", h.closed);

    let ck = |s: u64| keys::ckpt(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq);
    let sm = |s: u64| keys::sum(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq);
    let present = [
        log_key(1), // fence
        log_key(4), // fence
        log_key(7), // pinned: "a"
        log_key(8), // the floor's own slot (and a fence)
        blob_key(5, 2),
        ck(8),
        sm(8),
    ];
    let absent = [
        log_key(2),
        log_key(3),
        log_key(5),
        log_key(6),
        blob_key(3, 1),
        ck(2),
        ck(4),
        ck(6),
        sm(2),
        sm(4),
        sm(6),
    ];
    for k in &present {
        assert!(h.has(k), "{} was deleted", k.as_str());
    }
    for k in &absent {
        assert!(!h.has(k), "{} is still there", k.as_str());
    }
    // Nothing but log slots, blobs, checkpoints and summaries is ever deleted, and never an
    // epoch record.
    for r in &h.issued {
        if let StorageRequest::Delete { key } = r {
            assert!(!key.as_str().contains("/epoch/"), "{key:?}");
        }
    }

    let passes = gc_passes(&h.notices);
    assert_eq!(passes.len(), 4, "a pass after each checkpoint: {passes:?}");
    let (floor, _, pinned_segments, pinned_bytes, live_bytes) = *passes.last().unwrap();
    assert_eq!(floor, SegNo(8));
    assert_eq!(pinned_segments, 1);
    assert_eq!(
        pinned_bytes,
        log[6].bytes.len() as u64,
        "slot 7's size came with its notice"
    );
    assert_eq!(live_bytes, 1 + (1 << 20), "\"a\" and blob 2");
    let deleted: u64 = passes.iter().map(|p| p.1).sum();
    assert_eq!(deleted, absent.len() as u64);
}

#[test]
fn gc_steady_state_issues_no_log_list() {
    let mut h = Harness::new();
    let log = log_of(12);
    let mut c = h.start(retaining(2, 1));
    land(&mut h, &mut c, &log, 1..=2);
    assert_eq!(gc_passes(&h.notices).len(), 1);
    assert!(
        h.issued.iter().any(is_log_list),
        "the first pass after start is a sweep"
    );
    let first = h.issued.len();
    land(&mut h, &mut c, &log, 3..=12);
    assert_eq!(gc_passes(&h.notices).len(), 6);
    let later: Vec<&StorageRequest> = h.issued[first..]
        .iter()
        .filter(|r| is_log_list(r))
        .collect();
    assert!(later.is_empty(), "{later:?}");
    // Each steady pass lists only `sum/` and `ckpt/`, besides the write's own `ckpt/` List.
    let lists = h.issued[first..]
        .iter()
        .filter(|r| matches!(r, StorageRequest::List { .. }))
        .count();
    assert_eq!(lists, 5 * 3);
    // By number: every slot below the floor 12 went (log_of's paths are overwritten every 6
    // segments, so 7 to 11 are pinned at 12).
    for s in 2..=6 {
        assert!(!h.has(&log_key(s)), "log/{s}");
    }
    for s in 7..=12 {
        assert!(h.has(&log_key(s)), "log/{s}");
    }
    assert!(h.has(&log_key(1)), "the first epoch's start is a fence");
}

#[test]
fn gc_sweep_every_n() {
    let mut h = Harness::new();
    let log = log_of(10);
    let mut c = h.start(CompactorConfig {
        gc_sweep_every: 2,
        ..retaining(2, 1)
    });
    land(&mut h, &mut c, &log, 1..=10);
    assert_eq!(h.sweeps(), vec![true, false, true, false, true]);
}

#[test]
fn gc_sweeps_stray_below_floor() {
    let mut h = Harness::new();
    // "a" again and again: below the floor only the first epoch's start is kept.
    let log = chain(&[(1, Seg::Put("a")); 10]);
    let mut c = h.start(CompactorConfig {
        gc_sweep_every: 2,
        ..retaining(2, 1)
    });
    land(&mut h, &mut c, &log, 1..=4);
    assert_eq!(h.sweeps(), vec![true, false]);
    assert!(!h.has(&log_key(2)) && !h.has(&log_key(3)));
    // A recovering owner's junk fence in the hole at 2, and a blob orphaned at slot 3 by an
    // owner that lost it: in no summary, below the floor (4), and listed only by a sweep.
    let junk = log_key(2);
    let orphan = blob_key(3, 9);
    h.objects.insert(junk.clone(), Bytes::from_static(b"junk"));
    h.objects
        .insert(orphan.clone(), Bytes::from_static(b"orphan"));
    land(&mut h, &mut c, &log, 5..=6);
    assert_eq!(h.sweeps(), vec![true, false, true]);
    assert!(!h.has(&junk) && !h.has(&orphan), "the sweep found both");

    // Planted again before a steady pass: it deletes by number only from the old floor up,
    // so both wait for the next sweep.
    h.objects.insert(junk.clone(), Bytes::from_static(b"junk"));
    h.objects
        .insert(orphan.clone(), Bytes::from_static(b"orphan"));
    land(&mut h, &mut c, &log, 7..=8);
    assert_eq!(h.sweeps(), vec![true, false, true, false]);
    assert!(h.has(&junk) && h.has(&orphan));
    land(&mut h, &mut c, &log, 9..=10);
    assert!(!h.has(&junk) && !h.has(&orphan));
    // A stray at or above the floor stays: the floor's slot is never listed by a sweep.
    assert!(h.has(&log_key(10)));
}

#[test]
fn no_log_retention_no_log_deletes() {
    let mut h = Harness::new();
    let log = chain(&[
        (1, Seg::Put("a")),
        (1, Seg::Blob(1)),
        (1, Seg::Put("a")),
        (1, Seg::Blob(2)),
        (2, Seg::Fence),
        (2, Seg::Put("a")),
        (2, Seg::Blob(3)),
        (2, Seg::Put("a")),
    ]);
    let mut c = h.start(every(2));
    h.land_blobs(&mut c, &log, 1..=8);
    let deletes: Vec<&Key> = h
        .issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::Delete { key } => Some(key),
            _ => None,
        })
        .collect();
    assert!(!deletes.is_empty(), "thinning still deletes checkpoints");
    for k in deletes {
        assert!(
            k.as_str().contains("/ckpt/") || k.as_str().contains("/sum/"),
            "{k:?}"
        );
    }
    assert!(gc_passes(&h.notices).is_empty());
    assert!(!h.issued.iter().any(is_log_list));
    for s in 1..=8 {
        assert!(h.has(&log_key(s)));
    }
}

/// Two compactors on one store, keeping 1 and 2, every request answered in a random order
/// across both, with notices delivered between: each deletes only below a floor a present
/// eligible checkpoint witnesses, so whatever the interleaving the newest checkpoint ever
/// written is present, every kept fence is, and every live entry of the log's replay resolves
/// to a present object.
#[test]
fn two_compactors_race() {
    let trimmed = (0..64u64).filter(|&seed| race(seed)).count();
    // GC follows a write, so a seed where one compactor wrote little may trim nothing (with
    // lost notices the other can write the only late checkpoint); most trim.
    assert!(
        trimmed >= 48,
        "only {trimmed} of 64 seeds deleted a log slot"
    );
}

/// One interleaving; whether any log slot was deleted.
fn race(seed: u64) -> bool {
    let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut next = move |n: usize| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        (rng % n as u64) as usize
    };
    let mut specs = Vec::new();
    let paths = ["a", "b", "c"];
    for i in 0..30u64 {
        let epoch = 1 + i / 10;
        let what = match i % 10 {
            0 if i > 0 => Seg::Fence,
            3 | 7 => Seg::Blob(i as u8),
            _ => Seg::Put(paths[(i as usize * 7 + seed as usize) % 3]),
        };
        specs.push((epoch, what));
    }
    let log = chain(&specs);

    let mut objects: BTreeMap<Key, Bytes> = BTreeMap::new();
    let configs = [
        CompactorConfig {
            gc_sweep_every: 3,
            probe_window: 2,
            ..retaining(2, 1)
        },
        CompactorConfig {
            gc_sweep_every: 2,
            probe_window: 3,
            ..retaining(3, 2)
        },
    ];
    let mut cs: Vec<Compactor> = Vec::new();
    let mut outstanding: Vec<Vec<(ReqId, StorageRequest)>> = vec![Vec::new(), Vec::new()];
    let mut wake: Vec<Option<Instant>> = vec![None, None];
    let mut grant: Vec<bool> = vec![false, false];
    let mut created: Vec<(SegNo, Seq)> = Vec::new();
    let mut now = Instant(0);
    let mut landed = 0usize;
    fn take(
        i: usize,
        c: &mut Compactor,
        outstanding: &mut [Vec<(ReqId, StorageRequest)>],
        wake: &mut [Option<Instant>],
        grant: &mut [bool],
    ) {
        while let Some(out) = c.poll() {
            match out {
                CompactorOutput::Storage { req, request } => outstanding[i].push((req, request)),
                CompactorOutput::WakeAt(t) => wake[i] = Some(t),
                CompactorOutput::WantGrant => grant[i] = true,
                CompactorOutput::Closed { reason } => panic!("compactor {i} closed: {reason:?}"),
                _ => {}
            }
        }
    }
    for (i, config) in configs.iter().enumerate() {
        let (c, initial) = Compactor::new(*config, ns(), now);
        cs.push(c);
        for out in initial {
            if out == CompactorOutput::WantGrant {
                grant[i] = true;
            }
        }
    }
    for _ in 0..200_000 {
        let busy: Vec<usize> = (0..2)
            .filter(|&i| grant[i] || !outstanding[i].is_empty())
            .collect();
        let land_now = landed < log.len() && (busy.is_empty() || next(4) == 0);
        if land_now {
            let b = &log[landed];
            for k in blobs_of(b) {
                objects.insert(k, Bytes::from_static(b"blob"));
            }
            objects.insert(log_key(landed as u64 + 1), b.bytes.clone());
            landed += 1;
            for (i, c) in cs.iter_mut().enumerate() {
                // A notice now and then goes missing; the fallback poll finds the slot.
                if next(5) > 0 {
                    c.handle(committed(b, next(2) == 0), now);
                    take(i, c, &mut outstanding, &mut wake, &mut grant);
                }
            }
            continue;
        }
        if let Some(&i) = busy.get(next(busy.len().max(1))) {
            if grant[i] && (outstanding[i].is_empty() || next(2) == 0) {
                grant[i] = false;
                cs[i].handle(CompactorInput::Grant, now);
            } else {
                let pick = next(outstanding[i].len());
                let (req, request) = outstanding[i].remove(pick);
                let resp = match &request {
                    StorageRequest::PutIfAbsent { key, bytes } => {
                        if objects.contains_key(key) {
                            StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
                        } else {
                            if let Some(c) = keys::parse_ckpt(key) {
                                created.push(c);
                            }
                            objects.insert(key.clone(), bytes.clone());
                            StorageResponse::Put(Ok(PutOutcome::Created))
                        }
                    }
                    StorageRequest::Get { key, .. } => {
                        StorageResponse::Get(Ok(objects.get(key).cloned()))
                    }
                    StorageRequest::Delete { key } => {
                        objects.remove(key);
                        StorageResponse::Delete(Ok(()))
                    }
                    StorageRequest::List { prefix } => StorageResponse::List(Ok(objects
                        .keys()
                        .filter(|k| k.as_str().starts_with(prefix.as_str()))
                        .rev()
                        .cloned()
                        .collect())),
                };
                cs[i].handle(CompactorInput::Storage { req, resp }, now);
            }
            take(i, &mut cs[i], &mut outstanding, &mut wake, &mut grant);
            continue;
        }
        // Quiet: wake the earliest timer, or stop once every slot has landed and both are
        // idle with the whole log seen.
        let due = (0..2).filter_map(|i| wake[i].map(|t| (t, i))).min();
        let settled = landed == log.len()
            && cs
                .iter()
                .all(|c| c.phase_name() == "idle" && c.known_tail().0 >= log.len() as u64);
        match due {
            Some(_) if settled => break,
            Some((t, i)) => {
                wake[i] = None;
                now = now.max(t);
                cs[i].handle(CompactorInput::Tick, now);
                take(i, &mut cs[i], &mut outstanding, &mut wake, &mut grant);
            }
            None => break,
        }
    }
    assert_eq!(landed, log.len(), "seed {seed}: the run stalled");

    let newest = created.iter().max().expect("a checkpoint was written");
    assert!(
        objects.contains_key(&keys::ckpt(&ns(), newest.0, newest.1)),
        "seed {seed}: the newest checkpoint ever written ({newest:?}) was deleted"
    );
    let index = replay(&log);
    for s in index.epoch_starts() {
        assert!(
            objects.contains_key(&log_key(s.0)),
            "seed {seed}: fence {s:?} deleted"
        );
    }
    for p in ["a", "b", "c", "blob"] {
        let Some(e) = index.get(&Path::new(p).unwrap()) else {
            continue;
        };
        let key = match e.location {
            Location::Inline { segment, .. } => log_key(segment.0),
            Location::Blob { segment, hash } => keys::blob(&ns(), segment, &hash),
            Location::Tombstone => continue,
        };
        assert!(
            objects.contains_key(&key),
            "seed {seed}: live {p} at {} is gone",
            key.as_str()
        );
    }
    let deleted_logs = (1..=log.len() as u64)
        .filter(|s| !objects.contains_key(&log_key(*s)))
        .count();
    deleted_logs > 0
}

#[cfg(feature = "mutation-testing")]
mod gc_mutations {
    use super::*;
    use cambiumdb_core::mutation::{self, Mutation};

    /// After a restart: `ckpt/8` and a summary for it that does not carry its sha and pins
    /// nothing (damaged in a way its CRC cannot see, or another checkpoint's). The compactor
    /// loads `ckpt/8` (so it knows its sha) and writes `ckpt/10` with a true summary.
    /// Keeping 2, only `ckpt/10` is eligible: no floor, nothing deleted. Counting every listed
    /// checkpoint makes `ckpt/8` the floor, and its empty pins delete the live "a" at 7 and
    /// the fences.
    fn restart_with_unverified_summary() -> Harness {
        let mut h = Harness::new();
        let log = chain(&[
            (1, Seg::Put("a")),
            (1, Seg::Put("a")),
            (1, Seg::Put("a")),
            (2, Seg::Fence),
            (2, Seg::Put("a")),
            (2, Seg::Put("a")),
            (2, Seg::Put("a")),
            (2, Seg::Put("b")),
            (2, Seg::Put("b")),
            (2, Seg::Put("b")),
        ]);
        h.store_log(&log[..8]);
        let bytes = encode_checkpoint(&replay(&log[..8]).to_checkpoint(&ns()));
        let last_seq = log[7].segment.header.last_seq;
        h.objects
            .insert(keys::ckpt(&ns(), SegNo(8), last_seq), bytes);
        let bogus = CheckpointSummary {
            segment: SegNo(8),
            last_seq,
            checkpoint_sha256: [0; 32],
            pinned_segments: vec![],
            pinned_blobs: vec![],
            epoch_starts: vec![],
            blobs_written: vec![],
            covers_from: SegNo(0),
        };
        h.objects
            .insert(keys::sum(&ns(), SegNo(8), last_seq), encode_summary(&bogus));
        let mut c = h.start(retaining(2, 2));
        land(&mut h, &mut c, &log, 9..=10);
        assert!(h.closed.is_none());
        h
    }

    #[test]
    fn unverified_summary_is_not_a_floor() {
        let h = restart_with_unverified_summary();
        assert!(h.has(&log_key(7)), "the live \"a\" at 7");
        assert!(h.has(&log_key(4)), "a fence");
        assert!(gc_passes(&h.notices).is_empty());
    }

    #[test]
    fn catches_gc_uses_unsummarised_floor() {
        mutation::set(Some(Mutation::GcUsesUnsummarisedFloor));
        let h = restart_with_unverified_summary();
        mutation::set(None);
        assert!(
            !h.has(&log_key(7)),
            "the mutation trims on the unverified floor"
        );
    }
}

#[test]
fn config_rejects_log_retention_keeping_none() {
    assert!(config().validate().is_ok());
    assert!(retaining(2, 1).validate().is_ok());
    let err = retaining(2, 0).validate().unwrap_err();
    assert!(err.to_string().contains("keep_checkpoints"), "{err}");
}
