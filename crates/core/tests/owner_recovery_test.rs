//! Owner recovery, S1-S4: epoch claim, checkpoint load, windowed tail probe, fence.
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::{decode_segment, encode_checkpoint, segment_hash};
use cambiumdb_core::index::replay;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Output, Owner};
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
    s.insert(keys::ckpt(&ns(), SegNo(1)), encode_checkpoint(&ck1));
    s.insert(keys::ckpt(&ns(), SegNo(3)), encode_checkpoint(&ck3));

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
        s.count_issued(|r| is_get_of(r, &keys::ckpt(&ns(), SegNo(3)))),
        1
    );
    assert_eq!(
        s.count_issued(|r| is_get_of(r, &keys::ckpt(&ns(), SegNo(1)))),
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
}

#[test]
fn corrupt_checkpoint_closes_corrupt() {
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert(
        keys::ckpt(&ns(), SegNo(4)),
        Bytes::from_static(b"CDBC garbage"),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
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
        op_id: OpId([3; 16]),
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
fn checkpoint_from_higher_epoch_closes_fenced() {
    let log = build_log(&ns(), &[SegSpec::puts(9, vec![(1, "a", b"1")])]);
    let ck = replay(None, log.iter().map(|b| (b.segment.clone(), b.hash)))
        .unwrap()
        .to_checkpoint(&ns());
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    s.insert(keys::ckpt(&ns(), SegNo(1)), encode_checkpoint(&ck));
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(owner.phase_name(), "closed");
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
fn listed_checkpoint_missing_is_corrupt() {
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.on(
        |r| is_list_of(r, &keys::ckpt_prefix(&ns())),
        Action::Respond(StorageResponse::List(Ok(vec![keys::ckpt(&ns(), SegNo(5))]))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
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
