//! The compactor's following and transient builds (compaction-retention spec section 2.1).
mod support;

use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::TriggerState;
use cambiumdb_core::compactor::{Compactor, CompactorConfig, CompactorInput, CompactorOutput};
use cambiumdb_core::encoding::encode_checkpoint;
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice, SkipKind, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::{BTreeMap, VecDeque};
use support::{build_log, build_next, ns, Built, SegSpec};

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

    fn accept(&mut self, out: CompactorOutput) {
        match out {
            CompactorOutput::Storage { req, request } => {
                self.issued.push(request.clone());
                self.outstanding.push_back((req, request));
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
