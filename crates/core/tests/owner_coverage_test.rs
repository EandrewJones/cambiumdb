//! Transition coverage (`coverage` feature): the owner counts the transitions (T1-T30), slot-rule
//! cases and ack outcomes it reaches, and the transition pairs it takes; the compactor counts
//! its transitions (C1-C14).
mod support;

use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::compactor::{Compactor, CompactorConfig, CompactorInput, CompactorOutput};
use cambiumdb_core::coverage::{
    CompactorTransition, Coverage, DamageItem, Item, OutcomeKind, ReaderItem, SlotCase, Transition,
};
use cambiumdb_core::encoding::encode_checkpoint;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{Owner, StateMachine};
use cambiumdb_core::retention::LogRetention;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use support::*;
use Transition::*;

fn put_op(n: u32) -> Op {
    let mut id = [0xC0; 10];
    id[..4].copy_from_slice(&n.to_le_bytes());
    Op {
        op_id: OpId::new(0, id),
        origin: "test".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(
            path("a"),
            Update::Put {
                content: Bytes::from_static(b"x"),
                metadata: Metadata::new(),
            },
        )]),
        reads: BTreeMap::new(),
    }
}

fn t(owner: &Owner, tr: Transition) -> u64 {
    owner.coverage().count(Item::Transition(tr))
}

/// Asserts the counts of `expected` and that every other transition is 0.
fn assert_transitions(cov: &Coverage, expected: &[(Transition, u64)]) {
    for tr in Transition::ALL {
        let want = expected
            .iter()
            .find(|(e, _)| *e == tr)
            .map_or(0, |(_, n)| *n);
        assert_eq!(cov.count(Item::Transition(tr)), want, "{tr:?}");
    }
}

fn serving() -> (ScriptedStorage, Owner) {
    let mut s = ScriptedStorage::new();
    let owner = s.start(OwnerConfig::default(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    (s, owner)
}

#[test]
fn clean_start_counts_recovery_transitions() {
    let (_s, owner) = serving();
    let cov = owner.coverage();
    assert_transitions(cov, &[(T2, 1), (T3, 1), (T5, 1), (T7, 1)]);
    assert_eq!(cov.pair(T2, T3), 1);
    assert_eq!(cov.pair(T3, T5), 1);
    assert_eq!(cov.pair(T5, T7), 1);
    assert_eq!(
        cov.pairs().collect::<Vec<_>>(),
        vec![((T2, T3), 1), ((T3, T5), 1), ((T5, T7), 1)]
    );
}

#[test]
fn one_op_counts_serving_transitions() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.acks.len(), 1);
    for tr in [T9, T12, T25] {
        assert_eq!(t(&owner, tr), 1, "{tr:?}");
    }
    assert_eq!(t(&owner, T15), 0);
    assert_eq!(owner.coverage().pair(T7, T9), 1);
    assert_eq!(owner.coverage().pair(T12, T25), 1);
    assert_eq!(
        owner
            .coverage()
            .count(Item::Outcome(OutcomeKind::Committed)),
        1
    );
}

#[test]
fn lost_response_counts_slot_ours() {
    let (mut s, mut owner) = serving();
    let k = keys::log(&ns(), SegNo(2));
    s.on(
        move |r| is_put_to(r, &k),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.submit(&mut owner, put_op(1), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(t(&owner, T17), 1);
    assert_eq!(t(&owner, T20), 1);
    assert_eq!(
        t(&owner, T25),
        0,
        "T20 replaces T25 when the slot rule commits"
    );
    assert_eq!(owner.coverage().count(Item::SlotCase(SlotCase::Ours)), 1);
}

/// A commit with ops waiting in the building batch is T15 even when nothing is queued; the last
/// commit, with nothing waiting, is T25.
#[test]
fn commit_with_a_building_batch_counts_t15() {
    let (mut s, mut owner) = serving();
    let k = keys::log(&ns(), SegNo(2));
    s.on(move |r| is_put_to(r, &k), Action::Hold);
    s.submit(&mut owner, put_op(1), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    s.submit(&mut owner, put_op(2), ClientTag(2));
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.acks.len(), 2);
    assert_eq!(t(&owner, T15), 1);
    assert_eq!(t(&owner, T25), 1);
}

/// A failed slot Get counts `GetFailed` either way, but only a retryable failure is T19; a
/// `Permanent` one closes the owner (T24).
#[test]
fn failed_slot_get_counts_t19_only_when_retried() {
    for (err, t19, t24) in [
        (StorageError::Transient, 1, 0),
        (StorageError::Permanent("gone".into()), 0, 1),
    ] {
        let (mut s, mut owner) = serving();
        let k = keys::log(&ns(), SegNo(2));
        s.on(
            move |r| is_put_to(r, &k),
            Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
        );
        let k = keys::log(&ns(), SegNo(2));
        s.on(
            move |r| is_get_of(r, &k),
            Action::Respond(StorageResponse::Get(Err(err.clone()))),
        );
        s.submit(&mut owner, put_op(1), ClientTag(1));
        s.run(&mut owner);
        assert_eq!(t(&owner, T19), t19, "{err:?}");
        assert_eq!(t(&owner, T24), t24, "{err:?}");
        assert_eq!(
            owner.coverage().count(Item::SlotCase(SlotCase::GetFailed)),
            1,
            "{err:?}"
        );
    }
}

#[test]
fn bad_checkpoint_counts_t26() {
    let log = build_log(
        &ns(),
        &[
            SegSpec::puts(1, vec![(1, "a", b"a1")]),
            SegSpec::puts(1, vec![(2, "b", b"b1")]),
            SegSpec::puts(1, vec![(3, "a", b"a2")]),
        ],
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let ck1 = replay_all(&log[..1]).to_checkpoint(&ns());
    s.insert(
        keys::ckpt(&ns(), SegNo(1), ck1.last_seq),
        encode_checkpoint(&ck1),
    );
    s.insert(
        keys::ckpt(&ns(), SegNo(3), Seq(3)),
        Bytes::from_static(b"CDBC garbage"),
    );
    let owner = s.start(OwnerConfig::default(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(s.notices.len(), 1);
    assert_eq!(t(&owner, T26), 1);
    assert_eq!(t(&owner, T3), 1);
    assert_eq!(owner.coverage().pair(T2, T26), 1);
    assert_eq!(owner.coverage().pair(T26, T3), 1);
    assert_eq!(t(&owner, T4), 2, "slots 2 and 3 replayed");
}

#[test]
fn merge_adds_counts_and_pairs() {
    let (_a, one) = serving();
    let (mut s, mut two) = serving();
    s.submit(&mut two, put_op(1), ClientTag(1));
    s.run(&mut two);

    let mut merged = one.coverage().clone();
    merged.merge(two.coverage());
    for item in Item::all() {
        assert_eq!(
            merged.count(item),
            one.coverage().count(item) + two.coverage().count(item),
            "{item}"
        );
    }
    for from in Transition::ALL {
        for to in Transition::ALL {
            assert_eq!(
                merged.pair(from, to),
                one.coverage().pair(from, to) + two.coverage().pair(from, to),
                "{from:?} -> {to:?}"
            );
        }
    }
    assert_eq!(merged.count(Item::Transition(T2)), 2);
    assert_eq!(merged.pair(T5, T7), 2);
    assert_eq!(merged.pair(T7, T9), 1);
}

#[test]
fn coverage_hash_and_eq_ignore_counts() {
    let empty = Coverage::default();
    let (_s, owner) = serving();
    let busy = owner.coverage().clone();
    assert_ne!(
        busy.count(Item::Transition(T2)),
        empty.count(Item::Transition(T2))
    );
    assert_eq!(empty, busy);
    let hash = |c: &Coverage| {
        let mut h = DefaultHasher::new();
        c.hash(&mut h);
        h.finish()
    };
    assert_eq!(hash(&empty), hash(&busy));
}

#[test]
fn items_list_and_display() {
    let all = Item::all();
    assert_eq!(all.len(), 30 + 7 + 5 + 14 + 4 + 2);
    assert_eq!(all[56], Item::Reader(ReaderItem::Retried));
    assert_eq!(Item::Reader(ReaderItem::Busy).to_string(), "reader:Busy");
    assert_eq!(all[60], Item::Damage(DamageItem::Reader));
    assert_eq!(Item::Damage(DamageItem::Open).to_string(), "damage:Open");
    assert_eq!(all[0], Item::Transition(T1));
    assert_eq!(all[26], Item::Transition(T27));
    assert_eq!(all[27], Item::Transition(T28));
    assert_eq!(all[28], Item::Transition(T29));
    assert_eq!(all[29], Item::Transition(T30));
    assert_eq!(all[30], Item::SlotCase(SlotCase::Ours));
    assert_eq!(all[37], Item::Outcome(OutcomeKind::Committed));
    assert_eq!(all[42], Item::Compactor(CompactorTransition::C1));
    assert_eq!(Item::Compactor(CompactorTransition::C10).to_string(), "C10");
    assert!(CompactorTransition::C8.describe().contains("reload"));
    assert_eq!(Item::Transition(T7).to_string(), "T7");
    assert_eq!(Item::SlotCase(SlotCase::Ours).to_string(), "slot:Ours");
    assert_eq!(
        Item::Outcome(OutcomeKind::Unknown).to_string(),
        "outcome:Unknown"
    );
    assert_eq!(
        OutcomeKind::of(&Outcome::NotCommitted),
        OutcomeKind::NotCommitted
    );
    assert!(T26.describe().contains("checkpoint"));
    assert!(T27.describe().contains("fence slot"));
    assert!(T28.describe().contains("replay failure"));
    assert!(T29.describe().contains("restart floor"));
    assert!(T30.describe().contains("successor check"));
}

/// GC deleted `log/2` under `ckpt/3` and its marker `trim/3`, which the owner's listing
/// missed: the fence lands in the hole, the witness lists `trim/` (T27), and the restart loads
/// `ckpt/3` and serves (T3 again).
#[test]
fn witness_restart_counts_t27() {
    let log = build_log(
        &ns(),
        &[
            SegSpec::puts(1, vec![(1, "a", b"a1")]),
            SegSpec::puts(1, vec![(2, "b", b"b1")]),
            SegSpec::puts(1, vec![(3, "a", b"a2")]),
        ],
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let ck3 = replay_all(&log[..3]).to_checkpoint(&ns());
    let (k3, b3, m3) = (
        keys::ckpt(&ns(), SegNo(3), ck3.last_seq),
        encode_checkpoint(&ck3),
        keys::trim(&ns(), SegNo(3), ck3.last_seq),
    );
    let prefix = keys::ckpt_prefix(&ns());
    s.on(
        move |r| is_list_of(r, &prefix),
        Action::Respond(StorageResponse::List(Ok(Vec::new()))),
    );
    let slot2 = keys::log(&ns(), SegNo(2));
    s.on(
        move |r| is_get_of(r, &slot2),
        Action::Before(Box::new(move |objs| {
            objs.insert(m3, Bytes::new());
            objs.insert(k3, b3);
            objs.remove(&keys::log(&ns(), SegNo(2)));
        })),
    );
    let owner = s.start(OwnerConfig::default(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(owner.index().last_segment(), SegNo(4));
    assert_transitions(
        owner.coverage(),
        &[(T2, 1), (T3, 2), (T4, 1), (T5, 2), (T7, 1), (T27, 1)],
    );
    assert_eq!(owner.coverage().pair(T5, T27), 1);
    assert_eq!(owner.coverage().pair(T27, T3), 1);
}

/// With no restarts allowed, the witness closes `HistoryTrimmed`, counted as T24.
#[test]
fn history_trimmed_counts_t24() {
    // ckpt/1 is damaged and log/1 is gone under GC's marker at 2: the fence lands at slot 1,
    // below the marker's floor.
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert(keys::trim(&ns(), SegNo(2), Seq(2)), Bytes::new());
    s.insert(
        keys::ckpt(&ns(), SegNo(1), Seq(1)),
        Bytes::from_static(b"CDBC garbage"),
    );
    let config = OwnerConfig {
        max_recovery_restarts: 0,
        ..OwnerConfig::default()
    };
    let owner = s.start(config, &ns(), US);
    assert_eq!(owner.phase_name(), "closed");
    assert_transitions(owner.coverage(), &[(T2, 1), (T5, 1), (T24, 1), (T26, 1)]);
    assert_eq!(owner.coverage().pair(T5, T24), 1);
}

#[test]
fn fence_collision_with_predecessor_counts_absorb() {
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let zombie = build_next(
        &ns(),
        2,
        1,
        log[0].hash,
        &SegSpec::puts(1, vec![(9, "z", b"zombie")]),
        2,
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let k = keys::log(&ns(), SegNo(2));
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Before(Box::new(move |objs| {
            objs.insert(k, zombie.bytes);
        })),
    );
    let owner = s.start(OwnerConfig::default(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    let cov = owner.coverage();
    assert_transitions(
        cov,
        &[
            (T2, 1),
            (T3, 1),
            (T4, 1),
            (T5, 1),
            (T8, 1),
            (T21, 1),
            (T22, 1),
            (T7, 1),
        ],
    );
    assert_eq!(cov.pair(T8, T21), 1);
    assert_eq!(cov.pair(T21, T22), 1);
    assert_eq!(cov.pair(T22, T7), 1);
    assert_eq!(cov.count(Item::SlotCase(SlotCase::OlderWhileFencing)), 1);
}

// ---- the compactor ------------------------------------------------------------------------

type Hook = Box<dyn FnMut(&mut BTreeMap<Key, Bytes>, &StorageRequest) -> Option<StorageResponse>>;

/// An honest store driving one compactor: it answers every request in order, grants at once
/// on `WantGrant`, and delivers `Tick` at each `WakeAt`.
struct Drive {
    objects: BTreeMap<Key, Bytes>,
    now: u64,
    outstanding: Vec<(ReqId, StorageRequest)>,
    grant_due: bool,
    wake: Option<Instant>,
    hook: Option<Hook>,
    c: Compactor,
}

impl Drive {
    fn start(objects: BTreeMap<Key, Bytes>, config: CompactorConfig, hook: Option<Hook>) -> Drive {
        let (c, initial) = Compactor::new(config, ns(), Instant(0), config.log_retention.is_some());
        let mut d = Drive {
            objects,
            now: 0,
            outstanding: Vec::new(),
            grant_due: false,
            wake: None,
            hook,
            c,
        };
        for out in initial {
            d.accept(out);
        }
        d.run_until(0);
        d
    }

    fn accept(&mut self, out: CompactorOutput) {
        match out {
            CompactorOutput::Storage { req, request } => self.outstanding.push((req, request)),
            CompactorOutput::WakeAt(t) => self.wake = Some(t),
            CompactorOutput::WantGrant => self.grant_due = true,
            _ => {}
        }
    }

    fn input(&mut self, input: CompactorInput) {
        self.c.handle(input, Instant(self.now));
        while let Some(out) = self.c.poll() {
            self.accept(out);
        }
    }

    /// Answers requests, grants and wake-ups due by `t`.
    fn run_until(&mut self, t: u64) {
        for _ in 0..100_000 {
            if self.grant_due {
                self.grant_due = false;
                self.input(CompactorInput::Grant);
            } else if !self.outstanding.is_empty() {
                let (req, request) = self.outstanding.remove(0);
                let resp = self.answer(&request);
                self.input(CompactorInput::Storage { req, resp });
            } else if let Some(w) = self.wake.filter(|w| w.0 <= t) {
                self.wake = None;
                self.now = self.now.max(w.0);
                self.input(CompactorInput::Tick);
            } else {
                self.now = self.now.max(t);
                return;
            }
        }
        panic!("compactor did not quiesce");
    }

    fn answer(&mut self, request: &StorageRequest) -> StorageResponse {
        if let Some(hook) = &mut self.hook {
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
            StorageRequest::List { prefix } => StorageResponse::List(Ok(self
                .objects
                .keys()
                .filter(|k| k.as_str().starts_with(prefix.as_str()))
                .cloned()
                .collect())),
        }
    }

    fn count(&self, c: CompactorTransition) -> u64 {
        self.c.coverage().count(Item::Compactor(c))
    }
}

fn log_of(n: usize) -> Vec<Built> {
    let specs: Vec<SegSpec> = (0..n)
        .map(|i| SegSpec::puts(1, vec![(i as u8, "a", b"v")]))
        .collect();
    build_log(&ns(), &specs)
}

fn store(objects: &mut BTreeMap<Key, Bytes>, log: &[Built]) {
    for b in log {
        objects.insert(keys::log(&ns(), b.segment.header.segment), b.bytes.clone());
    }
}

fn checkpoint_bytes(log: &[Built], s: usize) -> Bytes {
    encode_checkpoint(&replay_all(&log[..s]).to_checkpoint(&ns()))
}

/// A trigger that fires on the segment count alone.
fn every(n: u64) -> CompactorConfig {
    CompactorConfig {
        checkpoint: CheckpointPolicy {
            min_segments: n,
            max_segments: n,
            ..CheckpointPolicy::default()
        },
        ..CompactorConfig::default()
    }
}

#[test]
fn compactor_transitions_recorded() {
    use CompactorTransition::*;
    let mut total = Coverage::default();

    // First start, a build with no checkpoint, a write, and a fallback poll that finds a slot.
    let log = log_of(8);
    let mut objects = BTreeMap::new();
    store(&mut objects, &log[..6]);
    let mut d = Drive::start(objects, every(3), None);
    assert_eq!(d.c.phase_name(), "idle");
    for (c, n) in [
        (C1, 1),
        (C2, 1),
        (C5, 1),
        (C6, 1),
        (C7, 1),
        (C3, 0),
        (C10, 0),
    ] {
        assert_eq!(d.count(c), n, "{c:?}");
    }
    store(&mut d.objects, &log[6..7]);
    d.run_until(every(3).fallback_poll_us + 1);
    assert_eq!(d.count(C10), 1, "one slot found; the next was empty");
    total.merge(d.c.coverage());

    // A bad checkpoint: try an older one (here none is left).
    let mut objects = BTreeMap::new();
    store(&mut objects, &log[..6]);
    objects.insert(
        keys::ckpt(&ns(), SegNo(4), Seq(4)),
        Bytes::from_static(b"junk"),
    );
    let d = Drive::start(objects, CompactorConfig::default(), None);
    assert_eq!((d.count(C4), d.count(C5)), (1, 1));
    total.merge(d.c.coverage());

    // A resident index and a trigger that becomes due: want a grant, follow, write; then a
    // segment that fails its checks drops the index.
    let mut objects = BTreeMap::new();
    store(&mut objects, &log[..2]);
    let mut d = Drive::start(objects, every(3), None);
    assert_eq!((d.count(C1), d.count(C3), d.count(C6)), (1, 0, 0));
    d.input(CompactorInput::Committed {
        segment: SegNo(3),
        bytes: Some(log[2].bytes.clone()),
    });
    d.run_until(0);
    assert_eq!(d.count(C1), 2, "the trigger asked again");
    assert_eq!((d.count(C3), d.count(C6), d.count(C7)), (1, 1, 1));
    assert_eq!(d.count(C9), 0);
    d.input(CompactorInput::Committed {
        segment: SegNo(4),
        bytes: Some(Bytes::from_static(b"not a segment")),
    });
    assert_eq!(d.count(C9), 1);
    assert!(d.c.index().is_none());
    total.merge(d.c.coverage());

    // A checkpoint at or above ours appeared before step 3: reload.
    let log12 = log_of(12);
    let mut objects = BTreeMap::new();
    store(&mut objects, &log12[..8]);
    objects.insert(
        keys::ckpt(&ns(), SegNo(4), Seq(4)),
        checkpoint_bytes(&log12, 4),
    );
    let (later_log, later_ckpt) = (log12[8..10].to_vec(), checkpoint_bytes(&log12, 10));
    let mut lists = 0;
    let hook: Hook = Box::new(move |objs, r| {
        if matches!(r, StorageRequest::List { prefix } if prefix.as_str().ends_with("/ckpt/")) {
            lists += 1;
            if lists == 2 {
                store(objs, &later_log);
                objs.insert(keys::ckpt(&ns(), SegNo(10), Seq(10)), later_ckpt.clone());
            }
        }
        None
    });
    let d = Drive::start(objects, every(4), Some(hook));
    assert_eq!((d.count(C6), d.count(C8), d.count(C7)), (1, 1, 0));
    assert_eq!(d.c.phase_name(), "idle");
    total.merge(d.c.coverage());

    // Log retention: each finished write starts a GC pass. Keeping 2, the first pass finds one
    // eligible checkpoint, nothing to trim; the second chooses a floor and carries out its
    // plan.
    let config = CompactorConfig {
        log_retention: Some(LogRetention {
            keep_checkpoints: 2,
        }),
        ..every(2)
    };
    let mut objects = BTreeMap::new();
    store(&mut objects, &log[..4]);
    let mut d = Drive::start(objects, config, None);
    assert_eq!(
        (d.count(C7), d.count(C12), d.count(C14), d.count(C13)),
        (1, 1, 1, 0)
    );
    for b in &log[4..6] {
        store(&mut d.objects, std::slice::from_ref(b));
        d.input(CompactorInput::Committed {
            segment: b.segment.header.segment,
            bytes: Some(b.bytes.clone()),
        });
        d.run_until(0);
    }
    assert_eq!(
        (d.count(C7), d.count(C12), d.count(C14), d.count(C13)),
        (2, 2, 1, 1)
    );
    assert_eq!(d.c.phase_name(), "idle");
    total.merge(d.c.coverage());

    // A Permanent storage error closes.
    let hook: Hook = Box::new(|_, r| {
        matches!(r, StorageRequest::List { .. })
            .then(|| StorageResponse::List(Err(StorageError::Permanent("gone".into()))))
    });
    let d = Drive::start(BTreeMap::new(), CompactorConfig::default(), Some(hook));
    assert_eq!(d.c.phase_name(), "closed");
    assert_eq!(d.count(C11), 1);
    total.merge(d.c.coverage());

    for c in CompactorTransition::ALL {
        assert!(total.count(Item::Compactor(c)) >= 1, "{c:?} never reached");
    }
    // Compactor items do not touch the owner's.
    assert_transitions(&total, &[]);
}
