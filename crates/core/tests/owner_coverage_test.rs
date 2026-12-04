//! Transition coverage (`coverage` feature): the owner counts the transitions (T1-T26), slot-rule
//! cases and ack outcomes it reaches, and the transition pairs it takes.
mod support;

use bytes::Bytes;
use cambiumdb_core::coverage::{Coverage, Item, OutcomeKind, SlotCase, Transition};
use cambiumdb_core::encoding::encode_checkpoint;
use cambiumdb_core::keys;
use cambiumdb_core::owner::Owner;
use cambiumdb_core::storage::{StorageError, StorageResponse};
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
    s.insert(keys::ckpt(&ns(), SegNo(1)), encode_checkpoint(&ck1));
    s.insert(
        keys::ckpt(&ns(), SegNo(3)),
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
    assert_eq!(all.len(), 26 + 7 + 5);
    assert_eq!(all[0], Item::Transition(T1));
    assert_eq!(all[26], Item::SlotCase(SlotCase::Ours));
    assert_eq!(all[33], Item::Outcome(OutcomeKind::Committed));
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
