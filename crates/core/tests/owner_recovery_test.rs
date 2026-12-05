//! Owner recovery, S1-S4: epoch claim, checkpoint load, windowed tail probe, fence.
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::{decode_segment, encode_checkpoint, segment_hash};
use cambiumdb_core::index::replay;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice, Output, Owner, SkipKind};
use cambiumdb_core::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::{BTreeMap, BTreeSet};
use support::*;

fn cfg() -> OwnerConfig {
    OwnerConfig::default()
}

fn holds_instance(bytes: &[u8], id: InstanceId) -> bool {
    bytes.windows(16).any(|w| w == id.0)
}

fn fence_at(s: &ScriptedStorage, slot: u64) -> Segment {
    let b = s
        .objects
        .get(&keys::log(&ns(), SegNo(slot)))
        .unwrap_or_else(|| panic!("no segment at slot {slot}"));
    decode_segment(b).expect("fence decodes")
}

fn assert_serving(owner: &Owner, s: &ScriptedStorage) {
    assert_eq!(s.closed, None);
    assert_eq!(owner.phase_name(), "serving");
}

#[test]
fn fresh_namespace_claims_epoch_1_and_writes_fence_at_slot_1() {
    let mut s = ScriptedStorage::new();
    let (owner, initial) = Owner::new(cfg(), ns(), US, Instant(0));
    assert_eq!(owner.phase_name(), "claim_epoch");
    assert!(
        matches!(
            initial.as_slice(),
            [Output::Storage { request: StorageRequest::List { prefix }, .. }]
                if *prefix == keys::epoch_prefix(&ns())
        ),
        "first output lists epoch/: {initial:?}"
    );
    drop(owner);

    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);

    let ep = &s.objects[&keys::epoch(&ns(), Epoch(1))];
    assert!(holds_instance(ep, US), "epoch record names our instance");

    let fence = fence_at(&s, 1);
    assert!(fence.entries.is_empty());
    let h = &fence.header;
    assert_eq!(h.namespace, ns());
    assert_eq!(h.segment, SegNo(1));
    assert_eq!(h.epoch, Epoch(1));
    assert_eq!(h.writer.instance, US);
    assert_eq!(h.first_seq, Seq(1));
    assert_eq!(h.last_seq, Seq(0));
    assert_eq!(h.prev_hash, [0; 32]);

    let idx = owner.index();
    assert_eq!(idx.last_segment(), SegNo(1));
    assert_eq!(idx.last_seq(), Seq(0));
    let fence_bytes = &s.objects[&keys::log(&ns(), SegNo(1))];
    assert_eq!(idx.last_hash(), segment_hash(fence_bytes));
    assert!(!s.objects.contains_key(&keys::log(&ns(), SegNo(2))));
}

#[test]
fn lost_epoch_race_claims_next() {
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    let e2 = keys::epoch(&ns(), Epoch(2));
    let e2c = e2.clone();
    s.on(
        move |r| is_put_to(r, &e2c),
        Action::Before(Box::new(move |objs| {
            objs.insert(e2, Bytes::from_static(b"a rival got here first"));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);

    assert!(!holds_instance(
        &s.objects[&keys::epoch(&ns(), Epoch(2))],
        US
    ));
    assert!(holds_instance(
        &s.objects[&keys::epoch(&ns(), Epoch(3))],
        US
    ));
    assert_eq!(
        s.count_issued(|r| is_list_of(r, &keys::epoch_prefix(&ns()))),
        2,
        "re-listed after AlreadyExists"
    );
    assert_eq!(fence_at(&s, 1).header.epoch, Epoch(3));
}

#[test]
fn recovers_index_from_checkpoint_plus_tail() {
    let log = build_log(
        &ns(),
        &[
            SegSpec::puts(1, vec![(1, "a", b"a1"), (2, "b", b"b1")]),
            SegSpec::puts(1, vec![(3, "a", b"a2")]),
            SegSpec::puts(1, vec![(4, "c", b"c1")]),
            SegSpec::puts(1, vec![(5, "b", b"b2"), (6, "d", b"d1")]),
            SegSpec::puts(1, vec![(7, "a", b"a3")]),
        ],
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let ck1 = replay_all(&log[..1]).to_checkpoint(&ns());
    let ck3 = replay_all(&log[..3]).to_checkpoint(&ns());
    s.insert(
        keys::ckpt(&ns(), SegNo(1), ck1.last_seq),
        encode_checkpoint(&ck1),
    );
    s.insert(
        keys::ckpt(&ns(), SegNo(3), ck3.last_seq),
        encode_checkpoint(&ck3),
    );

    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);

    let want = replay_all(&log);
    let paths = BTreeSet::from(["a", "b", "c", "d"]);
    assert_same_entries(owner.index(), &want, &paths);
    assert_eq!(
        owner.index().last_segment(),
        SegNo(6),
        "fence follows the tail"
    );

    assert_eq!(
        s.count_issued(|r| is_get_of(r, &keys::ckpt(&ns(), SegNo(3), ck3.last_seq))),
        1
    );
    assert_eq!(
        s.count_issued(|r| is_get_of(r, &keys::ckpt(&ns(), SegNo(1), ck1.last_seq))),
        0
    );
    for slot in 1..=3 {
        assert_eq!(
            s.count_issued(|r| is_get_of(r, &keys::log(&ns(), SegNo(slot)))),
            0,
            "slot {slot} is covered by the checkpoint"
        );
    }
    let fence = fence_at(&s, 6);
    assert_eq!(fence.header.epoch, Epoch(2));
    assert_eq!(fence.header.prev_hash, log[4].hash);
    assert_eq!(fence.header.first_seq, Seq(want.last_seq().0 + 1));
    assert_eq!(fence.header.last_seq, want.last_seq());

    // The seed of the compactor started beside it: ckpt/3, the tail 4..=5 and the fence.
    let fence_bytes = s.objects[&keys::log(&ns(), SegNo(6))].len() as u64;
    let seed = owner.compactor_seed();
    assert_eq!(seed.checkpoint, SegNo(3));
    assert_eq!(seed.checkpoint_bytes, encode_checkpoint(&ck3).len() as u64);
    assert_eq!(seed.newest_listed, SegNo(3));
    assert_eq!(seed.head, SegNo(6));
    assert_eq!(
        seed.tail_bytes,
        log[3..].iter().map(|b| b.bytes.len() as u64).sum::<u64>() + fence_bytes
    );
}

fn many(n: usize) -> Vec<SegSpec> {
    const PATHS: [&str; 4] = ["p0", "p1", "p2", "p3"];
    (0..n)
        .map(|i| SegSpec::puts(1, vec![((i % 250) as u8, PATHS[i % 4], b"x")]))
        .collect()
}

#[test]
fn probe_replays_in_slot_order_when_gets_complete_reversed() {
    let log = build_log(&ns(), &many(70));
    let mut s = ScriptedStorage::new();
    s.order = Order::ReverseBatch;
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);

    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);

    let slots = s.answered_log_get_slots();
    assert!(
        slots.windows(2).any(|w| w[0] > w[1]),
        "storage answered out of order: {slots:?}"
    );
    let want = replay_all(&log);
    assert_same_entries(
        owner.index(),
        &want,
        &BTreeSet::from(["p0", "p1", "p2", "p3"]),
    );
    assert_eq!(owner.index().last_segment(), SegNo(71));
    assert_eq!(fence_at(&s, 71).header.prev_hash, log[69].hash);
}

#[test]
fn probe_never_exceeds_window_or_byte_budget() {
    // Window: many small segments.
    let log = build_log(&ns(), &many(200));
    let mut s = ScriptedStorage::new();
    s.order = Order::ReverseBatch;
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert!(
        s.max_outstanding_log_gets <= 32,
        "{}",
        s.max_outstanding_log_gets
    );
    assert_eq!(s.max_outstanding_log_gets, 32, "the window is used");
    assert_eq!(owner.index().last_segment(), SegNo(201));

    // Bytes: 8 MiB segments against the 64 MiB budget.
    const MIB: usize = 1 << 20;
    let big = Bytes::from(vec![7u8; 8 * MIB]);
    let specs: Vec<SegSpec> = (0..12)
        .map(|i| SegSpec {
            epoch: 1,
            writer: ZOMBIE,
            puts: vec![(i as u8, "big", big.clone())],
        })
        .collect();
    let log = build_log(&ns(), &specs);
    let mut s = ScriptedStorage::new();
    s.order = Order::ReverseBatch;
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(owner.index().last_segment(), SegNo(13));
    let peak = s.peak_reorder_bytes(&ns(), 0);
    assert!(peak <= 64 * MIB as u64, "buffered {peak} bytes");
    assert!(peak > 0, "the reverse order did force buffering");
    assert!(s.max_outstanding_log_gets <= 32);
}

#[test]
fn higher_epoch_in_tail_closes_fenced() {
    let log = build_log(
        &ns(),
        &[
            SegSpec::puts(1, vec![(1, "a", b"1")]),
            SegSpec::puts(7, vec![(2, "a", b"2")]),
        ],
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(owner.phase_name(), "closed");
    assert!(
        !s.objects.contains_key(&keys::log(&ns(), SegNo(3))),
        "no fence"
    );
}

#[test]
fn corrupt_segment_closes_corrupt() {
    let specs = || {
        vec![
            SegSpec::puts(1, vec![(1, "a", b"1")]),
            SegSpec::puts(1, vec![(2, "a", b"2")]),
        ]
    };
    // A flipped byte fails the CRC.
    let log = build_log(&ns(), &specs());
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let mut bad = log[1].bytes.to_vec();
    let last = bad.len() - 1;
    bad[last] ^= 0xFF;
    s.insert(keys::log(&ns(), SegNo(2)), Bytes::from(bad));
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert!(!s.objects.contains_key(&keys::log(&ns(), SegNo(3))));

    // A valid segment that does not chain onto its predecessor.
    let log = build_log(&ns(), &specs());
    let unchained = build_next(
        &ns(),
        2,
        1,
        [9; 32],
        &SegSpec::puts(1, vec![(2, "a", b"2")]),
        2,
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log[..1]);
    s.insert(keys::log(&ns(), SegNo(2)), unchained.bytes);
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");

    // A valid segment of this namespace stored under another slot's key is caught by the slot
    // check itself, before any replay.
    let log = build_log(&ns(), &specs());
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log[..1]);
    s.insert(keys::log(&ns(), SegNo(2)), log[0].bytes.clone());
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(
        s.closed,
        Some(CloseReason::Corrupt(
            "slot 2 holds namespace \"ws\" segment 1".into()
        ))
    );
    assert_eq!(owner.phase_name(), "closed");
}

/// The zombie (epoch 1) lands slot 2 just before our fence put.
fn zombie_lands(s: &mut ScriptedStorage, log: &[Built], zombie: Built) {
    let k = keys::log(&ns(), SegNo(log.len() as u64 + 1));
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Before(Box::new(move |objs| {
            objs.insert(k, zombie.bytes);
        })),
    );
}

#[test]
fn fence_collision_with_lower_epoch_absorbs_and_retries_next_slot() {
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
    zombie_lands(&mut s, &log, zombie.clone());

    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(
        s.objects[&keys::log(&ns(), SegNo(2))],
        zombie.bytes,
        "zombie kept"
    );
    let fence = fence_at(&s, 3);
    assert_eq!(fence.header.epoch, Epoch(2));
    assert_eq!(fence.header.writer.instance, US);
    assert_eq!(fence.header.prev_hash, zombie.hash);
    assert_eq!(fence.header.first_seq, Seq(3));
    assert_eq!(fence.header.last_seq, Seq(2));

    let mut all = log.clone();
    all.push(zombie);
    let want = replay_all(&all);
    assert_same_entries(owner.index(), &want, &BTreeSet::from(["a", "z"]));
    assert_eq!(owner.index().last_segment(), SegNo(3));
}

#[test]
fn fence_collision_with_higher_epoch_closes_fenced() {
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let newer = build_next(
        &ns(),
        2,
        1,
        log[0].hash,
        &SegSpec::puts(5, vec![(9, "z", b"newer")]),
        2,
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    zombie_lands(&mut s, &log, newer);
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(owner.phase_name(), "closed");
    assert!(!s.objects.contains_key(&keys::log(&ns(), SegNo(3))));
}

#[test]
fn fence_already_exists_with_our_token_serves() {
    // The fence lands but the put reports AlreadyExists (as a retried put would): the slot
    // Get finds our own writer token.
    let mut s = ScriptedStorage::new();
    let k = keys::log(&ns(), SegNo(1));
    s.on(
        move |r| is_put_to(r, &k),
        Action::ApplyThen(StorageResponse::Put(Ok(PutOutcome::AlreadyExists))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(owner.index().last_segment(), SegNo(1));
    assert_eq!(
        s.count_issued(|r| is_put_to(r, &keys::log(&ns(), SegNo(2)))),
        0,
        "our own fence is not mistaken for a rival"
    );
}

#[test]
fn fence_ambiguous_without_landing_reputs_identical_bytes() {
    let mut s = ScriptedStorage::new();
    let k = keys::log(&ns(), SegNo(1));
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    let puts: Vec<&Bytes> = s
        .issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::PutIfAbsent { key, bytes } if *key == k => Some(bytes),
            _ => None,
        })
        .collect();
    assert_eq!(puts.len(), 2);
    assert_eq!(puts[0], puts[1], "re-put is byte-identical");
    assert!(!s.wakes.is_empty(), "re-put waited for a backoff");
}

#[test]
fn ambiguous_epoch_claim_is_resolved_by_get() {
    // Landed: accepted as ours, no second claim.
    let mut s = ScriptedStorage::new();
    let k = keys::epoch(&ns(), Epoch(1));
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(s.count_issued(|r| is_get_of(r, &k)), 1);
    assert_eq!(fence_at(&s, 1).header.epoch, Epoch(1));
    assert!(!s.objects.contains_key(&keys::epoch(&ns(), Epoch(2))));

    // Not landed: claim again.
    let mut s = ScriptedStorage::new();
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert!(holds_instance(&s.objects[&k], US));
    assert_eq!(fence_at(&s, 1).header.epoch, Epoch(1));

    // A rival holds it: the Get sees their record, so re-list and claim the next.
    let mut s = ScriptedStorage::new();
    s.insert(k.clone(), Bytes::from_static(b"rival"));
    // List says nothing yet (rival not visible), the put is ambiguous, the Get sees the rival.
    s.on(
        |r| matches!(r, StorageRequest::List { prefix } if prefix.as_str().ends_with("/epoch/")),
        Action::Respond(StorageResponse::List(Ok(vec![]))),
    );
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(fence_at(&s, 1).header.epoch, Epoch(2));
    assert!(holds_instance(
        &s.objects[&keys::epoch(&ns(), Epoch(2))],
        US
    ));
}

#[test]
fn transient_errors_retry_after_backoff() {
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    let log = build_log(&ns(), &many(3));
    s.insert_log(&ns(), &log);
    s.on(
        |r| matches!(r, StorageRequest::List { .. }),
        Action::Respond(StorageResponse::List(Err(StorageError::Transient))),
    );
    let k2 = keys::log(&ns(), SegNo(2));
    s.on(
        move |r| is_get_of(r, &k2),
        Action::Respond(StorageResponse::Get(Err(StorageError::Transient))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert!(s.wakes.len() >= 2, "each retry waited: {:?}", s.wakes);
    assert!(s.wakes[0].0 >= cfg().backoff_initial_us);
    assert_eq!(owner.index().last_segment(), SegNo(4));
}

#[test]
fn permanent_error_closes() {
    let mut s = ScriptedStorage::new();
    s.on(
        |r| matches!(r, StorageRequest::List { .. }),
        Action::Respond(StorageResponse::List(Err(StorageError::Permanent(
            "access denied".into(),
        )))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(
        s.closed,
        Some(CloseReason::StoragePermanent("access denied".into()))
    );
    assert_eq!(owner.phase_name(), "closed");

    // Also during the probe.
    let mut s = ScriptedStorage::new();
    s.insert_log(&ns(), &build_log(&ns(), &many(2)));
    s.insert_epochs(&ns(), &[1]);
    s.on(
        is_log_get,
        Action::Respond(StorageResponse::Get(Err(StorageError::Permanent(
            "gone".into(),
        )))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::StoragePermanent("gone".into())));
    assert_eq!(owner.phase_name(), "closed");
}

#[test]
fn submit_during_recovery_is_acked_not_committed_on_close() {
    let mut s = ScriptedStorage::new();
    let k = keys::epoch_prefix(&ns());
    s.on(move |r| is_list_of(r, &k), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "claim_epoch");
    let op = Op {
        op_id: OpId::new(0, [3; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(path("a"), Update::Delete)]),
        reads: BTreeMap::new(),
    };
    s.submit(&mut owner, op, ClientTag(1));
    assert!(s.acks.is_empty(), "held until recovery decides");
    s.on(
        |r| matches!(r, StorageRequest::List { .. }),
        Action::Respond(StorageResponse::List(Err(StorageError::Permanent(
            "x".into(),
        )))),
    );
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::NotCommitted)]);
    assert!(s.closed.is_some());
}

#[test]
fn submit_after_close_is_acked_not_committed_at_once() {
    let mut s = ScriptedStorage::new();
    s.on(
        |r| matches!(r, StorageRequest::List { .. }),
        Action::Respond(StorageResponse::List(Err(StorageError::Permanent(
            "x".into(),
        )))),
    );
    let mut owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "closed");
    let op = Op {
        op_id: OpId::new(0, [4; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(path("a"), Update::Delete)]),
        reads: BTreeMap::new(),
    };
    s.submit(&mut owner, op, ClientTag(9));
    assert_eq!(s.acks, vec![(ClientTag(9), Outcome::NotCommitted)]);
    assert!(s
        .issued
        .iter()
        .all(|r| matches!(r, StorageRequest::List { .. })));
}

#[test]
fn checkpoint_from_higher_epoch_closes_fenced() {
    let log = build_log(&ns(), &[SegSpec::puts(9, vec![(1, "a", b"1")])]);
    let ck = replay(None, log.iter().map(|b| (b.segment.clone(), b.hash)))
        .unwrap()
        .to_checkpoint(&ns());
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    s.insert(
        keys::ckpt(&ns(), SegNo(1), ck.last_seq),
        encode_checkpoint(&ck),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(owner.phase_name(), "closed");
    assert!(s.notices.is_empty(), "{:?}", s.notices);
}

/// Gaps between successive `WakeAt`s, starting from time 0. Every storage answer is instant in
/// `ScriptedStorage`, so each gap is exactly one backoff delay.
fn wake_gaps_ms(s: &ScriptedStorage) -> Vec<u64> {
    let mut prev = 0;
    s.wakes
        .iter()
        .map(|w| {
            let gap = w.0 - prev;
            prev = w.0;
            gap / 1000
        })
        .collect()
}

#[test]
fn fence_put_always_ambiguous_backoff_doubles_to_cap() {
    let mut s = ScriptedStorage::new();
    let k = keys::log(&ns(), SegNo(1));
    s.on_times(
        move |r| is_put_to(r, &k),
        StorageResponse::Put(Err(StorageError::Ambiguous)),
        10,
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(
        wake_gaps_ms(&s),
        vec![10, 20, 40, 80, 160, 320, 640, 1000, 1000, 1000]
    );
    assert_eq!(
        s.count_issued(|r| is_put_to(r, &keys::log(&ns(), SegNo(1)))),
        11
    );
}

#[test]
fn epoch_claim_always_ambiguous_backs_off() {
    let mut s = ScriptedStorage::new();
    let k = keys::epoch(&ns(), Epoch(1));
    s.on_times(
        move |r| is_put_to(r, &k),
        StorageResponse::Put(Err(StorageError::Ambiguous)),
        6,
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(wake_gaps_ms(&s), vec![10, 20, 40, 80, 160, 320]);
    assert_eq!(
        s.count_issued(|r| is_list_of(r, &keys::epoch_prefix(&ns()))),
        7
    );
    assert_eq!(fence_at(&s, 1).header.epoch, Epoch(1));
}

#[test]
fn own_epoch_in_tail_is_corrupt() {
    // epoch/1 exists, so we claim 2; the tail already holds an epoch-2 segment.
    let log = build_log(
        &ns(),
        &[
            SegSpec::puts(1, vec![(1, "a", b"1")]),
            SegSpec::puts(2, vec![(2, "a", b"2")]),
        ],
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert!(!s.objects.contains_key(&keys::log(&ns(), SegNo(3))));
}

#[test]
fn fence_transient_reads_slot_then_reputs() {
    let mut s = ScriptedStorage::new();
    let k = keys::log(&ns(), SegNo(1));
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Respond(StorageResponse::Put(Err(StorageError::Transient))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    // One Get from the probe (slot 1 was empty), one from the slot rule.
    assert_eq!(
        s.count_issued(|r| is_get_of(r, &k)),
        2,
        "slot rule read the slot"
    );
    assert_eq!(s.count_issued(|r| is_put_to(r, &k)), 2);
    assert_eq!(wake_gaps_ms(&s), vec![10]);
    assert_eq!(owner.index().last_segment(), SegNo(1));
}

#[test]
fn growing_segments_under_reverse_order_drop_and_refetch_within_budget() {
    const KIB: usize = 1 << 10;
    let big = Bytes::from(vec![5u8; 20 * KIB]);
    let mut specs: Vec<SegSpec> = (0..5)
        .map(|i| SegSpec::puts(1, vec![(i as u8, "small", b"s")]))
        .collect();
    specs.extend((5..15).map(|i| SegSpec {
        epoch: 1,
        writer: ZOMBIE,
        puts: vec![(i as u8, "big", big.clone())],
    }));
    let log = build_log(&ns(), &specs);
    let mut s = ScriptedStorage::new();
    s.order = Order::ReverseBatch;
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let config = OwnerConfig {
        probe_bytes: 64 * KIB as u64,
        ..cfg()
    };
    // The owner's debug_assert checks the buffer bound at every admission.
    let owner = s.start(config, &ns(), US);
    assert_serving(&owner, &s);
    assert_same_entries(
        owner.index(),
        &replay_all(&log),
        &BTreeSet::from(["small", "big"]),
    );
    assert_eq!(owner.index().last_segment(), SegNo(16));
    let refetched = (1..=15)
        .filter(|&slot| s.count_issued(|r| is_get_of(r, &keys::log(&ns(), SegNo(slot)))) > 1)
        .count();
    assert!(
        refetched > 0,
        "the backstop dropped and refetched some slot"
    );
}

// ---- checkpoint fallback (issue #1) -----------------------------------------------------------

/// The 5-segment log of `recovers_index_from_checkpoint_plus_tail`, with its checkpoints after
/// segments 1 and 3. Nothing is stored yet except `epoch/1`.
struct CkptFixture {
    log: Vec<Built>,
    ck1: Checkpoint,
    ck3: Checkpoint,
    s: ScriptedStorage,
}

fn ckpt_fixture() -> CkptFixture {
    let log = build_log(
        &ns(),
        &[
            SegSpec::puts(1, vec![(1, "a", b"a1"), (2, "b", b"b1")]),
            SegSpec::puts(1, vec![(3, "a", b"a2")]),
            SegSpec::puts(1, vec![(4, "c", b"c1")]),
            SegSpec::puts(1, vec![(5, "b", b"b2"), (6, "d", b"d1")]),
            SegSpec::puts(1, vec![(7, "a", b"a3")]),
        ],
    );
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let ck1 = replay_all(&log[..1]).to_checkpoint(&ns());
    let ck3 = replay_all(&log[..3]).to_checkpoint(&ns());
    CkptFixture { log, ck1, ck3, s }
}

/// The key of the checkpoint after segment `n` of the fixture's log: its segments hold 2, 1,
/// 1, 2 and 1 ops, so `last_seq` is 2, 3, 4, 6 and 7 after segments 1 to 5.
fn ckpt_key(n: u64) -> cambiumdb_core::storage::Key {
    let last_seq = [0, 2, 3, 4, 6, 7][n as usize];
    keys::ckpt(&ns(), SegNo(n), Seq(last_seq))
}

fn flipped_last_byte(b: Bytes) -> Bytes {
    let mut v = b.to_vec();
    *v.last_mut().expect("non-empty") ^= 0xFF;
    Bytes::from(v)
}

fn skipped_segments(s: &ScriptedStorage) -> Vec<SegNo> {
    s.notices
        .iter()
        .map(|n| match n {
            Notice::CheckpointSkipped { segment, .. } => *segment,
            other => panic!("an owner emitted {other:?}"),
        })
        .collect()
}

fn assert_recovered(owner: &Owner, s: &ScriptedStorage, log: &[Built]) {
    assert_serving(owner, s);
    let paths = BTreeSet::from(["a", "b", "c", "d"]);
    assert_same_entries(owner.index(), &replay_all(log), &paths);
}

fn log_gets(s: &ScriptedStorage, slot: u64) -> usize {
    s.count_issued(|r| is_get_of(r, &keys::log(&ns(), SegNo(slot))))
}

#[test]
fn corrupt_newest_checkpoint_falls_back_to_older() {
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);

    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    let Notice::CheckpointSkipped { reason, kind, .. } = &s.notices[0] else {
        panic!("expected a skip, got {:?}", s.notices[0]);
    };
    assert_eq!(*kind, SkipKind::Damaged);
    assert!(
        reason.starts_with(&format!("{}: ", ckpt_key(3).as_str())),
        "reason names the key: {reason}"
    );
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(1))), 1);
    assert_eq!(log_gets(&s, 1), 0, "slot 1 is covered by ckpt/1");
    for slot in 2..=5 {
        assert_eq!(log_gets(&s, slot), 1, "slot {slot}");
    }
}

#[test]
fn all_checkpoints_bad_replays_from_log_1() {
    let CkptFixture { log, mut s, .. } = ckpt_fixture();
    s.insert(ckpt_key(1), Bytes::from_static(b"CDBC garbage"));
    s.insert(ckpt_key(3), Bytes::from_static(b"CDBC garbage"));
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);

    assert_eq!(skipped_segments(&s), vec![SegNo(3), SegNo(1)]);
    assert_eq!(log_gets(&s, 1), 1, "replayed from log/1");
}

#[test]
fn listed_checkpoint_missing_falls_back() {
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.insert(ckpt_key(3), encode_checkpoint(&ck3));
    s.on(
        |r| is_list_of(r, &keys::ckpt_prefix(&ns())),
        Action::Respond(StorageResponse::List(Ok(vec![
            ckpt_key(5),
            ckpt_key(3),
            ckpt_key(1),
        ]))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);

    assert_eq!(skipped_segments(&s), vec![SegNo(5)]);
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(3))), 1);
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(1))), 0);
    for slot in 1..=3 {
        assert_eq!(log_gets(&s, slot), 0, "slot {slot} is covered by ckpt/3");
    }
}

#[test]
fn checkpoint_with_wrong_segment_falls_back() {
    let CkptFixture {
        log, ck1, mut s, ..
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.insert(ckpt_key(3), encode_checkpoint(&ck1));
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);

    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    let Notice::CheckpointSkipped { reason, kind, .. } = &s.notices[0] else {
        panic!("expected a skip, got {:?}", s.notices[0]);
    };
    assert_eq!(*kind, SkipKind::Damaged);
    assert!(reason.contains("segment 1"), "{reason}");
}

#[test]
fn checkpoint_with_wrong_seq_in_key_is_bad() {
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
        ..
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    // The body is intact and names segment 3, but its key says another last_seq.
    s.insert(
        keys::ckpt(&ns(), SegNo(3), Seq(ck3.last_seq.0 + 1)),
        encode_checkpoint(&ck3),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);

    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    let Notice::CheckpointSkipped { reason, kind, .. } = &s.notices[0] else {
        panic!("expected a skip, got {:?}", s.notices[0]);
    };
    assert_eq!(*kind, SkipKind::Damaged);
    assert!(reason.contains("last_seq 4"), "{reason}");
}

#[test]
fn checkpoint_with_our_epoch_closes_corrupt() {
    // epoch/1 exists, so we claim 2; the checkpoint claims to be from epoch 2.
    let CkptFixture { mut ck3, mut s, .. } = ckpt_fixture();
    ck3.epoch = Epoch(2);
    s.insert(ckpt_key(3), encode_checkpoint(&ck3));
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert!(s.notices.is_empty(), "{:?}", s.notices);
}

#[test]
fn valid_checkpoint_with_wrong_chain_still_closes_corrupt() {
    let CkptFixture {
        ck1,
        mut ck3,
        mut s,
        ..
    } = ckpt_fixture();
    ck3.last_hash = [7; 32];
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.insert(ckpt_key(3), encode_checkpoint(&ck3));
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert!(s.notices.is_empty(), "{:?}", s.notices);
}

/// A Get other than `next_replay` is issued only while one largest-seen segment per outstanding
/// Get, its own included, fits `probe_bytes`, and a reservation that fits exactly is allowed.
/// With in-order answers nothing is buffered, so a budget of `k` segments allows `k` Gets in
/// flight.
#[test]
fn probe_reserves_the_largest_segment_per_get_up_to_the_exact_budget() {
    let log = build_log(&ns(), &many(12));
    let len = log[0].bytes.len() as u64;
    assert!(log.iter().all(|b| b.bytes.len() as u64 == len));
    for k in [2u64, 3, 5] {
        let mut s = ScriptedStorage::new();
        s.insert_epochs(&ns(), &[1]);
        s.insert_log(&ns(), &log);
        let config = OwnerConfig {
            probe_bytes: k * len,
            ..cfg()
        };
        let owner = s.start(config, &ns(), US);
        assert_serving(&owner, &s);
        assert_eq!(owner.index().last_segment(), SegNo(13));
        assert_eq!(
            s.max_outstanding_log_gets as u64, k,
            "budget of {k} segments"
        );
    }
}

/// A `None` below slots already buffered or awaiting a refetch ends the log there: the buffered
/// bytes above it are released and only the refetches below it are kept, so the probe still
/// replays every slot below the hole and fences at it.
#[test]
fn hole_in_the_tail_drops_what_lies_above_it() {
    const KIB: usize = 1 << 10;
    let big = Bytes::from(vec![5u8; 20 * KIB]);
    let mut specs: Vec<SegSpec> = (0..5)
        .map(|i| SegSpec::puts(1, vec![(i as u8, "small", b"s")]))
        .collect();
    specs.extend((5..15).map(|i| SegSpec {
        epoch: 1,
        writer: ZOMBIE,
        puts: vec![(i as u8, "big", big.clone())],
    }));
    let log = build_log(&ns(), &specs);
    for hole in [9u64, 12, 14] {
        let mut s = ScriptedStorage::new();
        s.order = Order::ReverseBatch;
        s.insert_epochs(&ns(), &[1]);
        s.insert_log(&ns(), &log);
        s.objects.remove(&keys::log(&ns(), SegNo(hole)));
        let config = OwnerConfig {
            probe_bytes: 64 * KIB as u64,
            ..cfg()
        };
        let owner = s.start(config, &ns(), US);
        assert_eq!(owner.phase_name(), "serving", "hole at {hole}");
        assert_eq!(
            owner.index().last_segment(),
            SegNo(hole),
            "fence at the hole"
        );
        assert_same_entries(
            owner.index(),
            &replay_all(&log[..hole as usize - 1]),
            &BTreeSet::from(["small", "big"]),
        );
    }
}

/// Probe byte accounting with the answers' order pinned by holding Gets: a buffered segment
/// counts against `probe_bytes` until it is replayed, a segment that brings the buffer exactly
/// to the budget is buffered (not dropped for a refetch), and replaying releases its bytes.
#[test]
fn probe_buffer_accounting_is_exact() {
    // Equal small segments, except slot 4, which is at least twice their size.
    let mut specs = many(8);
    specs[3] = SegSpec {
        epoch: 1,
        writer: ZOMBIE,
        puts: vec![(3, "p3", Bytes::from(vec![9u8; 1_000]))],
    };
    let log = build_log(&ns(), &specs);
    let len = log[0].bytes.len() as u64;
    let big = log[3].bytes.len() as u64;
    assert!(big >= 2 * len);
    assert!(log
        .iter()
        .enumerate()
        .all(|(i, b)| i == 3 || b.bytes.len() as u64 == len));
    let get_of = |slot: u64| {
        let k = keys::log(&ns(), SegNo(slot));
        move |r: &StorageRequest| is_get_of(r, &k)
    };
    let setup = |budget: u64| {
        let mut s = ScriptedStorage::new();
        s.insert_epochs(&ns(), &[1]);
        s.insert_log(&ns(), &log);
        s.on(get_of(2), Action::Hold);
        let config = OwnerConfig {
            probe_bytes: budget,
            ..cfg()
        };
        let owner = s.start(config, &ns(), US);
        assert_eq!(owner.phase_name(), "probe_tail");
        (s, owner)
    };

    // Budget `len + big`: with slot 2 held, slots from 3 on are issued against reservations of
    // `len` and answered in order. Slot 3 is buffered, and slot 4, larger than reserved, brings
    // the buffer exactly to the budget, so it is buffered too, not fetched again. (Later slots
    // no longer fit and are refetched.)
    let (mut s, mut owner) = setup(len + big);
    s.release_held();
    s.run(&mut owner);
    assert_serving(&owner, &s);
    for slot in 1..=4 {
        assert_eq!(s.count_issued(get_of(slot)), 1, "slot {slot} fetched once");
    }

    // Budget of two small segments: slot 3 is buffered behind held slot 2. Once both replay the
    // buffer is empty again, so slots 4 and 5 are both issued while 4 is held.
    let (mut s, mut owner) = setup(2 * len);
    assert_eq!(s.count_issued(get_of(4)), 0);
    s.on(get_of(4), Action::Hold);
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    assert_eq!(
        s.count_issued(get_of(5)),
        1,
        "the replayed bytes were released"
    );
    s.release_held();
    s.run(&mut owner);
    assert_serving(&owner, &s);
}

#[test]
fn awaits_only_requests_still_pending() {
    use cambiumdb_core::owner::{Input, StateMachine};
    let storage_reqs = |outs: Vec<Output>| -> Vec<ReqId> {
        outs.into_iter()
            .filter_map(|o| match o {
                Output::Storage { req, .. } => Some(req),
                _ => None,
            })
            .collect()
    };
    let (mut owner, initial) = Owner::new(cfg(), ns(), US, Instant(0));
    let list = storage_reqs(initial);
    assert_eq!(list.len(), 1);
    assert!(owner.awaits(list[0]));
    assert!(!owner.awaits(ReqId(list[0].0 + 100)));

    owner.handle(
        Input::Storage {
            req: list[0],
            resp: StorageResponse::List(Ok(vec![])),
        },
        Instant(0),
    );
    let put = storage_reqs(std::iter::from_fn(|| owner.poll()).collect());
    assert!(!owner.awaits(list[0]), "answered");
    assert!(owner.awaits(put[0]));

    // A transient answer moves the retry to a timer: the old id is no longer awaited.
    owner.handle(
        Input::Storage {
            req: put[0],
            resp: StorageResponse::Put(Err(StorageError::Transient)),
        },
        Instant(0),
    );
    assert!(!owner.awaits(put[0]));
}

#[test]
fn a_listed_checkpoint_that_is_gone_is_skipped_as_missing() {
    let CkptFixture {
        ck1,
        ck3,
        log,
        mut s,
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.insert(ckpt_key(3), encode_checkpoint(&ck3));
    // The Get of ckpt/3 finds nothing, as if a live owner's thinning deleted it after the
    // listing.
    s.on_times(
        |r| is_get_of(r, &ckpt_key(3)),
        StorageResponse::Get(Ok(None)),
        1,
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    let Notice::CheckpointSkipped { kind, .. } = &s.notices[0] else {
        panic!("expected a skip, got {:?}", s.notices[0]);
    };
    assert_eq!(*kind, SkipKind::Missing);
}

// ---- the fence witness (T27) ----------------------------------------------------------------

/// Matches the `n`th List of `ckpt/` (1-based): the first is recovery's, the second the fence
/// witness.
fn nth_ckpt_list(n: usize) -> impl FnMut(&StorageRequest) -> bool {
    let mut seen = 0;
    move |r| {
        if is_list_of(r, &keys::ckpt_prefix(&ns())) {
            seen += 1;
            seen == n
        } else {
            false
        }
    }
}

fn ckpt_lists(s: &ScriptedStorage) -> usize {
    s.count_issued(|r| is_list_of(r, &keys::ckpt_prefix(&ns())))
}

fn sum_lists(s: &ScriptedStorage) -> usize {
    s.count_issued(|r| is_list_of(r, &keys::sum_prefix(&ns())))
}

/// The summary key of a checkpoint key. The owner only lists summaries, so any bytes do.
fn sum_of(ckpt: &cambiumdb_core::storage::Key) -> cambiumdb_core::storage::Key {
    let (s, seq) = keys::parse_ckpt(ckpt).expect("a checkpoint key");
    keys::sum(&ns(), s, seq)
}

fn summarise(
    objs: &mut BTreeMap<cambiumdb_core::storage::Key, Bytes>,
    ckpt: &cambiumdb_core::storage::Key,
) {
    objs.insert(sum_of(ckpt), Bytes::from_static(b"a summary"));
}

fn committed_slots(s: &ScriptedStorage) -> Vec<SegNo> {
    s.committed.iter().map(|(slot, _)| *slot).collect()
}

fn delete_op(n: u8) -> Op {
    Op {
        op_id: OpId::new(0, [n; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(path("a"), Update::Delete)]),
        reads: BTreeMap::new(),
    }
}

#[test]
fn fence_created_lists_ckpt_before_serving() {
    let mut s = ScriptedStorage::new();
    s.on(nth_ckpt_list(2), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);

    // The fence landed, and the witness List is the very next request.
    assert_eq!(owner.phase_name(), "check_fence");
    let n = s.issued.len();
    assert!(is_put_to(&s.issued[n - 2], &keys::log(&ns(), SegNo(1))));
    assert!(is_list_of(&s.issued[n - 1], &keys::ckpt_prefix(&ns())));
    assert!(s.objects.contains_key(&keys::log(&ns(), SegNo(1))));
    // Nothing is served or forwarded from an unwitnessed view.
    assert!(s.committed.is_empty(), "{:?}", committed_slots(&s));
    assert_eq!(owner.index().last_segment(), SegNo(0));
    s.submit(&mut owner, delete_op(1), ClientTag(1));
    assert!(s.acks.is_empty(), "held until the witness answers");
    assert!(!s.objects.contains_key(&keys::log(&ns(), SegNo(2))));

    s.release_held();
    s.run(&mut owner);
    assert_serving(&owner, &s);
    assert_eq!(committed_slots(&s), vec![SegNo(1), SegNo(2)]);
    assert!(matches!(
        s.acks.as_slice(),
        [(ClientTag(1), Outcome::Committed { .. })]
    ));
    assert_eq!(ckpt_lists(&s), 2);
    assert_eq!(
        sum_lists(&s),
        0,
        "no checkpoint at or above the fence: no summary List"
    );
}

#[test]
fn stale_probe_hole_restarts() {
    // The owner lists ckpt/1 and loads it. Meanwhile a compactor writes ckpt/3 and its
    // summary, and GC deletes log/2 and log/3 below that floor, so the probe meets a hole at
    // slot 2 and the fence lands there: a junk fence in deleted history. The witness lists
    // ckpt/3 and sum/3, so the owner restarts from it.
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    let (k3, b3) = (ckpt_key(3), encode_checkpoint(&ck3));
    let k1 = ckpt_key(1);
    s.on(
        move |r| is_get_of(r, &k1),
        Action::Before(Box::new(move |objs| {
            summarise(objs, &k3);
            objs.insert(k3, b3);
            objs.remove(&keys::log(&ns(), SegNo(2)));
            objs.remove(&keys::log(&ns(), SegNo(3)));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);

    let junk = fence_at(&s, 2);
    assert_eq!(junk.header.epoch, Epoch(2));
    assert!(junk.entries.is_empty());
    let fence = fence_at(&s, 6);
    assert_eq!(fence.header.epoch, Epoch(2));
    assert_eq!(fence.header.prev_hash, log[4].hash);
    assert_eq!(owner.index().last_segment(), SegNo(6));
    // The stale view was never served: only the real fence reached the compactor.
    assert_eq!(committed_slots(&s), vec![SegNo(6)]);
    // The initial List, the junk fence's witness, the restart's List and the real fence's
    // witness; one summary List, for the junk fence.
    assert_eq!(ckpt_lists(&s), 4);
    assert_eq!(sum_lists(&s), 1);
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(3))), 1);
    assert_eq!(
        log_gets(&s, 2),
        1,
        "the hole is read once, before the restart"
    );
    let seed = owner.compactor_seed();
    assert_eq!(seed.checkpoint, SegNo(3));
    assert_eq!(seed.newest_listed, SegNo(3));
    assert_eq!(seed.head, SegNo(6));
}

#[test]
fn all_retained_bad_after_trim_closes_history_trimmed() {
    // GC deleted log/2 and log/3 below ckpt/3, the only checkpoint, which has since been
    // damaged (its summary says it was intact when written). The first pass replays from
    // log/1 and fences in the hole at slot 2; every restart finds only the damaged ckpt/3 at
    // or above it.
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.objects.remove(&keys::log(&ns(), SegNo(2)));
    s.objects.remove(&keys::log(&ns(), SegNo(3)));
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    s.insert(sum_of(&ckpt_key(3)), Bytes::from_static(b"a summary"));
    let mut owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(owner.phase_name(), "closed");

    // One pass and 3 restarts, each skipping ckpt/3.
    assert_eq!(skipped_segments(&s), vec![SegNo(3); 4]);
    // The initial List, the witness, then each restart's List.
    assert_eq!(ckpt_lists(&s), 5);
    assert_eq!(sum_lists(&s), 1);
    // Never fell back below the witnessed fence: log/1 read once, one fence put only.
    assert_eq!(log_gets(&s, 1), 1);
    let fence_puts = s.count_issued(
        |r| matches!(r, StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains("/log/")),
    );
    assert_eq!(fence_puts, 1);
    assert!(s.committed.is_empty());
    assert_eq!(s.objects[&keys::log(&ns(), SegNo(4))], log[3].bytes);
    s.submit(&mut owner, delete_op(2), ClientTag(2));
    assert_eq!(s.acks, vec![(ClientTag(2), Outcome::NotCommitted)]);
}

#[test]
fn no_restarts_left_closes_history_trimmed_at_the_witness() {
    let CkptFixture { ck3, mut s, .. } = ckpt_fixture();
    s.objects.remove(&keys::log(&ns(), SegNo(2)));
    s.objects.remove(&keys::log(&ns(), SegNo(3)));
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    s.insert(sum_of(&ckpt_key(3)), Bytes::from_static(b"a summary"));
    let config = OwnerConfig {
        max_recovery_restarts: 0,
        ..cfg()
    };
    let owner = s.start(config, &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(ckpt_lists(&s), 2, "the initial List and the witness");
    assert_eq!(sum_lists(&s), 1);
    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
}

#[test]
fn witness_transient_retries() {
    let mut s = ScriptedStorage::new();
    s.on(
        nth_ckpt_list(2),
        Action::Respond(StorageResponse::List(Err(StorageError::Transient))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(ckpt_lists(&s), 3, "the witness was retried");
    assert!(!s.wakes.is_empty(), "after backoff");
    assert_eq!(committed_slots(&s), vec![SegNo(1)]);
    assert_eq!(owner.index().last_segment(), SegNo(1));
}

#[test]
fn absorbed_then_created_also_checked() {
    // A predecessor wins slot 2; the owner absorbs it and its new fence lands at slot 3. That
    // fence is witnessed too before serving.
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
    zombie_lands(&mut s, &log, zombie);
    s.on(nth_ckpt_list(2), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);

    assert_eq!(owner.phase_name(), "check_fence");
    let n = s.issued.len();
    assert!(is_put_to(&s.issued[n - 2], &keys::log(&ns(), SegNo(3))));
    assert!(is_list_of(&s.issued[n - 1], &keys::ckpt_prefix(&ns())));
    assert_eq!(
        committed_slots(&s),
        vec![SegNo(2)],
        "only the absorbed slot"
    );

    s.release_held();
    s.run(&mut owner);
    assert_serving(&owner, &s);
    assert_eq!(committed_slots(&s), vec![SegNo(2), SegNo(3)]);
    assert_eq!(ckpt_lists(&s), 2);
}

/// Before the witness List of `ckpt/` runs, a compactor checkpoints history through our fence
/// at slot 6 (and, with `summarised`, puts its summary).
fn checkpoint_our_fence_before_the_witness(s: &mut ScriptedStorage, summarised: bool) {
    s.on(
        nth_ckpt_list(2),
        Action::Before(Box::new(move |objs| {
            let segs = (1..=6).map(|n| {
                let b = &objs[&keys::log(&ns(), SegNo(n))];
                (decode_segment(b).expect("decodes"), segment_hash(b))
            });
            let ck = replay(None, segs).expect("chains").to_checkpoint(&ns());
            assert_eq!(ck.epoch, Epoch(2), "ours");
            let key = keys::ckpt(&ns(), SegNo(6), ck.last_seq);
            if summarised {
                summarise(objs, &key);
            }
            objs.insert(key, encode_checkpoint(&ck));
        })),
    );
}

#[test]
fn unsummarised_checkpoint_of_our_fence_is_not_evidence() {
    // The checkpoint at our fence slot has no summary, so it cannot have been a GC floor:
    // the fence stands without a restart. (A damaged checkpoint put is never summarised.)
    let CkptFixture { log, mut s, .. } = ckpt_fixture();
    checkpoint_our_fence_before_the_witness(&mut s, false);
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(6));
    assert_eq!(committed_slots(&s), vec![SegNo(6)]);
    assert_eq!((ckpt_lists(&s), sum_lists(&s)), (2, 1));
    assert_eq!(owner.compactor_seed().newest_listed, SegNo(6));
}

#[test]
fn checkpoint_of_our_own_fence_is_not_a_trim() {
    // Summarised, the checkpoint at our fence slot cannot be told from a GC floor at slot 6,
    // so the owner restarts; it loads that checkpoint (our epoch, our fence's hash) as
    // history, fences at slot 7 and serves.
    let CkptFixture { log, mut s, .. } = ckpt_fixture();
    checkpoint_our_fence_before_the_witness(&mut s, true);
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(7));
    assert_eq!(fence_at(&s, 7).header.epoch, Epoch(2));
    assert_eq!(
        fence_at(&s, 7).header.prev_hash,
        segment_hash(&s.objects[&keys::log(&ns(), SegNo(6))])
    );
    assert_eq!(committed_slots(&s), vec![SegNo(7)]);
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(6));
}

#[test]
fn checkpoint_with_our_epoch_but_another_hash_still_closes_corrupt_after_restart() {
    // The same race, but the checkpoint at our fence slot holds our epoch with another hash:
    // not our fence, so still corrupt.
    let CkptFixture { mut s, .. } = ckpt_fixture();
    s.on(
        nth_ckpt_list(2),
        Action::Before(Box::new(|objs| {
            let segs = (1..=5).map(|n| {
                let b = &objs[&keys::log(&ns(), SegNo(n))];
                (decode_segment(b).expect("decodes"), segment_hash(b))
            });
            let mut ck = replay(None, segs).expect("chains").to_checkpoint(&ns());
            ck.segment = SegNo(6);
            ck.epoch = Epoch(2);
            let key = keys::ckpt(&ns(), SegNo(6), ck.last_seq);
            summarise(objs, &key);
            objs.insert(key, encode_checkpoint(&ck));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
}

/// Non-vacuity: GC deleted log/2 and log/3 below the summarised (later damaged) ckpt/3. The
/// unmutated owner never serves on its junk fence at slot 2 (it closes `HistoryTrimmed`); with
/// the witness skipped, it serves that stale view.
#[cfg(feature = "mutation-testing")]
#[test]
fn skip_fence_witness_serves_the_junk_fence() {
    use cambiumdb_core::mutation::{self, Mutation};
    let start = |m: Option<Mutation>| {
        let CkptFixture { ck3, mut s, .. } = ckpt_fixture();
        s.objects.remove(&keys::log(&ns(), SegNo(2)));
        s.objects.remove(&keys::log(&ns(), SegNo(3)));
        s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
        s.insert(sum_of(&ckpt_key(3)), Bytes::from_static(b"a summary"));
        mutation::set(m);
        let owner = s.start(cfg(), &ns(), US);
        mutation::set(None);
        (owner, s)
    };

    let (owner, s) = start(None);
    assert_eq!(s.closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(owner.phase_name(), "closed");
    assert!(s.committed.is_empty());

    let (owner, s) = start(Some(Mutation::SkipFenceWitness));
    assert_serving(&owner, &s);
    assert_eq!(
        owner.index().last_segment(),
        SegNo(2),
        "served on the junk fence"
    );
    assert_eq!(committed_slots(&s), vec![SegNo(2)]);
    assert_eq!((ckpt_lists(&s), sum_lists(&s)), (1, 0), "no witness");
}

/// The fixture's log with a stale owner's junk fence (epoch 2) at slot 2, which GC had
/// deleted, and our epoch 3. With `witnessed`, a compactor's `ckpt/3` and its summary appear
/// once the first `ckpt/` List has run (so replay starts from `log/1`): GC deleted slot 2
/// below that floor.
fn junk_in_hole(witnessed: bool) -> (Vec<Built>, ScriptedStorage) {
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.insert_epochs(&ns(), &[1, 2]);
    let junk = build_next(&ns(), 2, 2, log[0].hash, &SegSpec::puts(2, vec![]), 9);
    s.insert(keys::log(&ns(), SegNo(2)), junk.bytes);
    if witnessed {
        let (k3, b3) = (ckpt_key(3), encode_checkpoint(&ck3));
        let l1 = keys::log(&ns(), SegNo(1));
        s.on(
            move |r| is_get_of(r, &l1),
            Action::Before(Box::new(move |objs| {
                summarise(objs, &k3);
                objs.insert(k3, b3);
            })),
        );
    }
    (log, s)
}

#[test]
fn hash_break_below_a_witnessed_floor_restarts() {
    // Replay from log/1 reads the junk fence at 2 as history; log/3 does not chain onto it.
    // sum/3 witnesses a floor at the break, so recovery restarts from ckpt/3 instead of
    // closing Corrupt, and serves the real history.
    let (log, s) = junk_in_hole(true);
    let mut s = s;
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(fence_at(&s, 6).header.prev_hash, log[4].hash);
    assert_eq!(committed_slots(&s), vec![SegNo(6)]);
    // The first List, the restart's and the fence witness's; one summary List, at the break.
    assert_eq!((ckpt_lists(&s), sum_lists(&s)), (3, 1));
    assert_eq!(
        log_gets(&s, 2),
        1,
        "the junk is read once, before the restart"
    );
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(3));
    #[cfg(feature = "coverage")]
    {
        use cambiumdb_core::coverage::{Item, Transition};
        let cov = owner.coverage();
        assert_eq!(cov.count(Item::Transition(Transition::T28)), 1);
        assert_eq!(cov.count(Item::Transition(Transition::T27)), 0);
    }
}

#[test]
fn hash_break_in_the_slot_rules_absorb_restarts() {
    // GC deleted log/2 under ckpt/3 and its summary. The probe ends at the hole, and just
    // before our fence put there a stale owner's junk fence (epoch 2) lands in it. The slot
    // rule absorbs the junk (a lower epoch while fencing) and fences at 3, where the real
    // log/3 does not chain onto the junk: the break witness restarts from ckpt/3.
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.insert_epochs(&ns(), &[1, 2]);
    s.objects.remove(&keys::log(&ns(), SegNo(2)));
    let junk = build_next(&ns(), 2, 2, log[0].hash, &SegSpec::puts(2, vec![]), 9);
    let (k2, k3, b3) = (
        keys::log(&ns(), SegNo(2)),
        ckpt_key(3),
        encode_checkpoint(&ck3),
    );
    let k2c = k2.clone();
    s.on(
        move |r| is_put_to(r, &k2c),
        Action::Before(Box::new(move |objs| {
            objs.insert(k2, junk.bytes);
            summarise(objs, &k3);
            objs.insert(k3, b3);
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(fence_at(&s, 6).header.prev_hash, log[4].hash);
    // The absorbed junk was forwarded to the compactor before the break (it chain-checks
    // notices); only the real fence after it is served.
    assert_eq!(committed_slots(&s), vec![SegNo(2), SegNo(6)]);
    assert_eq!(sum_lists(&s), 1);
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(3));
}

#[test]
fn break_restarts_use_up_the_restarts_and_close_history_trimmed() {
    // The witnessed break of `junk_in_hole`, but ckpt/3 (summarised when written) is damaged:
    // the first pass skips it and meets the break; every restart finds only the damaged
    // ckpt/3 at or above the broken slot.
    let CkptFixture { ck3, mut s, .. } = ckpt_fixture();
    s.insert_epochs(&ns(), &[1, 2]);
    let junk = build_next(
        &ns(),
        2,
        2,
        s.objects
            .get(&keys::log(&ns(), SegNo(1)))
            .map(|b| segment_hash(b))
            .unwrap(),
        &SegSpec::puts(2, vec![]),
        9,
    );
    s.insert(keys::log(&ns(), SegNo(2)), junk.bytes);
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    s.insert(sum_of(&ckpt_key(3)), Bytes::from_static(b"a summary"));
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(owner.phase_name(), "closed");
    // The first pass and 3 restarts each skip ckpt/3; one break witness List.
    assert_eq!(skipped_segments(&s), vec![SegNo(3); 4]);
    assert_eq!(sum_lists(&s), 1);
    assert_eq!(log_gets(&s, 2), 1, "never replayed through the junk again");
    assert!(s.committed.is_empty());
}

#[test]
fn hash_break_with_no_witnessed_floor_closes_corrupt() {
    // The same break with no summary at or above it: the log itself is broken.
    let (_, mut s) = junk_in_hole(false);
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(
        s.closed,
        Some(CloseReason::Corrupt(
            "prev_hash mismatch at segment 3".into()
        ))
    );
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(sum_lists(&s), 1, "the break witness asked first");
    assert!(s.committed.is_empty());
}

/// Non-vacuity: without the break witness, the witnessed break closes Corrupt.
#[cfg(feature = "mutation-testing")]
#[test]
fn break_closes_corrupt_is_caught() {
    use cambiumdb_core::mutation::{self, Mutation};
    let (_, mut s) = junk_in_hole(true);
    mutation::set(Some(Mutation::BreakClosesCorrupt));
    let owner = s.start(cfg(), &ns(), US);
    mutation::set(None);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(sum_lists(&s), 0);
}

/// Before each of the first `cycles` fence witnesses (the 2nd, 4th, ... List of `ckpt/`), a
/// compactor checkpoints and summarises history through the owner's newest fence: every
/// restart is benign, since the checkpoint it loads ends at the fence it abandoned.
fn checkpoint_every_fence(s: &mut ScriptedStorage, cycles: usize) {
    let lists = std::rc::Rc::new(std::cell::Cell::new(0));
    let count = lists.clone();
    // Never matches: only counts the `ckpt/` Lists, for the hooks below.
    s.on(
        move |r| {
            if is_list_of(r, &keys::ckpt_prefix(&ns())) {
                count.set(count.get() + 1);
            }
            false
        },
        Action::Hold,
    );
    for k in 1..=cycles {
        let lists = lists.clone();
        s.on(
            move |r| is_list_of(r, &keys::ckpt_prefix(&ns())) && lists.get() == 2 * k,
            Action::Before(Box::new(|objs| {
                let last = (1..)
                    .take_while(|&n| objs.contains_key(&keys::log(&ns(), SegNo(n))))
                    .last()
                    .expect("a log");
                let segs = (1..=last).map(|n| {
                    let b = &objs[&keys::log(&ns(), SegNo(n))];
                    (decode_segment(b).expect("decodes"), segment_hash(b))
                });
                let ck = replay(None, segs).expect("chains").to_checkpoint(&ns());
                assert_eq!(ck.epoch, Epoch(2), "ours");
                let key = keys::ckpt(&ns(), SegNo(last), ck.last_seq);
                summarise(objs, &key);
                objs.insert(key, encode_checkpoint(&ck));
            })),
        );
    }
}

#[test]
fn benign_restarts_are_refunded() {
    // Three times in a row a compactor checkpoints and summarises our fence before its
    // witness List: each restart loads history ending at the fence it abandoned, so none
    // counts, and one allowed restart is enough to serve (ruling R47).
    let CkptFixture { log, mut s, .. } = ckpt_fixture();
    checkpoint_every_fence(&mut s, 3);
    let config = OwnerConfig {
        max_recovery_restarts: 1,
        ..cfg()
    };
    let owner = s.start(config, &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(9));
    assert_eq!(committed_slots(&s), vec![SegNo(9)]);
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(8));
    // Four witnesses, three restarts.
    assert_eq!((ckpt_lists(&s), sum_lists(&s)), (8, 3));
}

#[test]
fn refunds_stop_at_the_backstop() {
    // Eight benign restarts are refunded; the ninth counts, using up the one allowed, and
    // the tenth closes `HistoryTrimmed`.
    let run = |cycles| {
        let CkptFixture { mut s, .. } = ckpt_fixture();
        checkpoint_every_fence(&mut s, cycles);
        let config = OwnerConfig {
            max_recovery_restarts: 1,
            ..cfg()
        };
        let owner = s.start(config, &ns(), US);
        (s.closed, owner.phase_name(), owner.index().last_segment())
    };
    assert_eq!(run(9), (None, "serving", SegNo(15)));
    let (closed, phase, _) = run(10);
    assert_eq!(closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(phase, "closed");
}
