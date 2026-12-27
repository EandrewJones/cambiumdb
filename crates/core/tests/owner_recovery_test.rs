//! Owner recovery, S1-S4: epoch claim, checkpoint load, windowed tail probe, fence.
mod support;

use bytes::Bytes;
use cambiumdb_core::coverage::Transition;
use cambiumdb_core::encoding::{
    decode_epoch_record, decode_segment, encode_checkpoint, encode_summary, segment_hash,
};
use cambiumdb_core::index::replay;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice, Output, Owner, Retention, SkipKind};
use cambiumdb_core::retention::LogRetention;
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
    let (owner, initial) = Owner::new(cfg(), ns(), US, Retention::Compactor(None), Instant(0));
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
            objs.insert(e2, epoch_record(9, false));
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

// ---- whether the namespace runs log retention, fixed at its first open (spec 3.6.11) -------

fn keep(n: u32) -> Option<LogRetention> {
    Some(LogRetention {
        keep_checkpoints: n,
    })
}

fn epoch_setting(s: &ScriptedStorage, e: u64) -> bool {
    let b = &s.objects[&keys::epoch(&ns(), Epoch(e))];
    decode_epoch_record(b)
        .expect("epoch record decodes")
        .log_retention
}

fn epoch_gets(s: &ScriptedStorage) -> Vec<&cambiumdb_core::storage::Key> {
    s.issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::Get { key, .. } if key.as_str().contains("/epoch/") => Some(key),
            _ => None,
        })
        .collect()
}

#[test]
fn first_open_records_whether_it_runs_log_retention_in_epoch_1() {
    for setting in [None, keep(1), keep(3)] {
        let mut s = ScriptedStorage::new();
        let owner = s.start_retained(cfg(), &ns(), US, setting);
        assert_serving(&owner, &s);
        let record = decode_epoch_record(&s.objects[&keys::epoch(&ns(), Epoch(1))]).unwrap();
        assert_eq!(record.instance, US);
        assert_eq!(record.log_retention, setting.is_some());
        assert!(
            epoch_gets(&s).is_empty(),
            "a fresh namespace's open reads no epoch record"
        );
    }
}

/// The same setting claims the next epoch after one Get of the newest record; only on or off
/// counts, so another `keep_checkpoints` opens too.
#[test]
fn reopen_with_the_same_setting_reads_one_record_and_claims_the_next() {
    for ours in [keep(2), keep(5)] {
        let mut s = ScriptedStorage::new();
        s.insert(keys::epoch(&ns(), Epoch(1)), epoch_record(1, true));
        s.insert(keys::epoch(&ns(), Epoch(2)), epoch_record(2, true));
        let owner = s.start_retained(cfg(), &ns(), US, ours);
        assert_serving(&owner, &s);
        assert!(epoch_setting(&s, 3), "the claim copies the setting");
        assert_eq!(
            epoch_gets(&s),
            vec![&keys::epoch(&ns(), Epoch(2))],
            "one Get, of the newest listed record"
        );
    }
}

#[test]
fn reopen_with_another_setting_closes_invalid_config() {
    for (recorded, ours) in [(true, None), (false, keep(2))] {
        let mut s = ScriptedStorage::new();
        s.insert(keys::epoch(&ns(), Epoch(1)), epoch_record(1, recorded));
        let owner = s.start_retained(cfg(), &ns(), US, ours);
        assert!(
            matches!(&s.closed, Some(CloseReason::InvalidConfig(_))),
            "recorded {recorded}, ours {ours:?}: {:?}",
            s.closed
        );
        // The message names both settings, so an operator can tell which engine is wrong.
        let Some(CloseReason::InvalidConfig(m)) = &s.closed else {
            unreachable!()
        };
        let (was, is) = if recorded {
            ("on", "off")
        } else {
            ("off", "on")
        };
        assert!(
            m.contains(&format!("log retention {was};")) && m.contains(&format!("runs it {is} ")),
            "{m}"
        );
        assert_eq!(owner.phase_name(), "closed");
        assert_eq!(
            s.count_issued(|r| matches!(r, StorageRequest::PutIfAbsent { .. })),
            0,
            "nothing written"
        );
    }
}

/// Two first opens race: both list no epoch, a rival's `epoch/1` lands first. The loser
/// re-lists, reads the winner's record and closes `InvalidConfig` when the settings differ,
/// or claims `epoch/2` as before when they agree.
#[test]
fn racing_first_opens_one_winner_and_the_loser_checks_its_record() {
    for (rival, ours, serves) in [
        (true, None, false),
        (false, keep(1), false),
        (true, keep(1), true),
        (false, None, true),
    ] {
        let mut s = ScriptedStorage::new();
        let e1 = keys::epoch(&ns(), Epoch(1));
        let e1c = e1.clone();
        s.on(
            move |r| is_put_to(r, &e1c),
            Action::Before(Box::new(move |objs| {
                objs.insert(e1, epoch_record(9, rival));
            })),
        );
        let owner = s.start_retained(cfg(), &ns(), US, ours);
        assert_eq!(epoch_setting(&s, 1), rival, "the winner's record stands");
        if serves {
            assert_serving(&owner, &s);
            assert_eq!(epoch_setting(&s, 2), rival);
        } else {
            assert!(
                matches!(&s.closed, Some(CloseReason::InvalidConfig(_))),
                "{:?}",
                s.closed
            );
            assert!(!s.objects.contains_key(&keys::epoch(&ns(), Epoch(2))));
        }
    }
}

/// An `Ambiguous` put of `epoch/1` whose rival with the other setting had landed first: the
/// Get finds the rival's record, the owner re-lists, reads that record as its predecessor and
/// closes `InvalidConfig` with nothing written.
#[test]
fn ambiguous_first_claim_against_a_rival_of_the_other_setting_is_invalid_config() {
    let mut s = ScriptedStorage::new();
    let k = keys::epoch(&ns(), Epoch(1));
    s.insert(k.clone(), epoch_record(9, true));
    // The first List does not see the rival yet; the put is ambiguous and did not land.
    s.on(
        |r| matches!(r, StorageRequest::List { prefix } if prefix.as_str().ends_with("/epoch/")),
        Action::Respond(StorageResponse::List(Ok(vec![]))),
    );
    let kc = k.clone();
    s.on(
        move |r| is_put_to(r, &kc),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    let owner = s.start_retained(cfg(), &ns(), US, None);
    assert!(
        matches!(&s.closed, Some(CloseReason::InvalidConfig(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(
        epoch_gets(&s),
        vec![&k, &k],
        "the Ambiguous Get, then the predecessor's"
    );
    assert!(epoch_setting(&s, 1), "the rival's record stands");
    assert!(!s.objects.contains_key(&keys::epoch(&ns(), Epoch(2))));
}

/// An engine with no compactor deletes nothing, so its owner is exact on either kind of
/// namespace (ruling R77): it does not compare, it carries the newest record's setting
/// forward. A compactor engine with the other setting is still refused afterwards.
#[test]
fn an_owner_without_a_compactor_adopts_the_namespace_setting() {
    for recorded in [true, false] {
        let mut s = ScriptedStorage::new();
        s.insert(keys::epoch(&ns(), Epoch(1)), epoch_record(1, recorded));
        let owner = s.start_as(cfg(), &ns(), US, Retention::NoCompactor);
        assert_serving(&owner, &s);
        assert_eq!(
            epoch_setting(&s, 2),
            recorded,
            "the claim carries the setting"
        );
        assert_eq!(epoch_gets(&s), vec![&keys::epoch(&ns(), Epoch(1))]);
        assert_eq!(owner.compactor_seed().log_retention, recorded);

        let other = if recorded { None } else { keep(2) };
        s.closed = None;
        s.start_retained(cfg(), &ns(), InstanceId([5; 16]), other);
        assert!(
            matches!(&s.closed, Some(CloseReason::InvalidConfig(_))),
            "recorded {recorded}: {:?}",
            s.closed
        );
        assert!(!s.objects.contains_key(&keys::epoch(&ns(), Epoch(3))));
    }
}

/// A first open without a compactor (nothing listed) records retention off.
#[test]
fn a_first_open_without_a_compactor_records_off() {
    let mut s = ScriptedStorage::new();
    let owner = s.start_as(cfg(), &ns(), US, Retention::NoCompactor);
    assert_serving(&owner, &s);
    assert!(!epoch_setting(&s, 1));
    assert!(epoch_gets(&s).is_empty());
}

/// Without a compactor, the claim's `Ambiguous` Get compares against the adopted record, so a
/// put that landed is recognised as ours; and a lost first-open race adopts the winner's.
#[test]
fn an_owner_without_a_compactor_resolves_its_own_adopted_claim() {
    let mut s = ScriptedStorage::new();
    s.insert(keys::epoch(&ns(), Epoch(1)), epoch_record(1, true));
    let e2 = keys::epoch(&ns(), Epoch(2));
    let e2c = e2.clone();
    s.on(
        move |r| is_put_to(r, &e2c),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    let owner = s.start_as(cfg(), &ns(), US, Retention::NoCompactor);
    assert_serving(&owner, &s);
    assert!(epoch_setting(&s, 2));
    assert!(
        epoch_gets(&s).contains(&&e2),
        "the Ambiguous put was resolved by a Get"
    );

    let mut s = ScriptedStorage::new();
    let e1 = keys::epoch(&ns(), Epoch(1));
    let e1c = e1.clone();
    s.on(
        move |r| is_put_to(r, &e1c),
        Action::Before(Box::new(move |objs| {
            objs.insert(e1, epoch_record(9, true));
        })),
    );
    let owner = s.start_as(cfg(), &ns(), US, Retention::NoCompactor);
    assert_serving(&owner, &s);
    assert!(epoch_setting(&s, 1), "the winner's record stands");
    assert!(epoch_setting(&s, 2), "the loser adopts it");
}

/// A listed `epoch/0` (never written by an owner) is checked like any predecessor.
#[test]
fn a_listed_epoch_0_is_checked_too() {
    let mut s = ScriptedStorage::new();
    s.insert(keys::epoch(&ns(), Epoch(0)), epoch_record(1, true));
    s.start_retained(cfg(), &ns(), US, None);
    assert!(
        matches!(&s.closed, Some(CloseReason::InvalidConfig(_))),
        "{:?}",
        s.closed
    );
    let mut s = ScriptedStorage::new();
    s.insert(keys::epoch(&ns(), Epoch(0)), epoch_record(1, false));
    let owner = s.start_retained(cfg(), &ns(), US, None);
    assert_serving(&owner, &s);
    assert!(!epoch_setting(&s, 1));
}

#[test]
fn a_damaged_or_missing_epoch_record_is_corrupt_never_invalid_config() {
    let e1 = keys::epoch(&ns(), Epoch(1));
    let mut flipped = epoch_record(1, true).to_vec();
    *flipped.last_mut().unwrap() ^= 1;
    let mut bad_flag = epoch_record(1, true).to_vec();
    *bad_flag.last_mut().unwrap() = 7;
    for bytes in [
        Some(Bytes::from(flipped)),
        Some(Bytes::from(bad_flag)),
        Some(Bytes::from_static(b"not a record")),
        None,
    ] {
        let mut s = ScriptedStorage::new();
        s.insert(e1.clone(), epoch_record(1, true));
        let e1c = e1.clone();
        s.on(
            move |r| is_get_of(r, &e1c),
            Action::Respond(StorageResponse::Get(Ok(bytes.clone()))),
        );
        s.start_retained(cfg(), &ns(), US, keep(2));
        assert!(
            matches!(&s.closed, Some(CloseReason::Corrupt(m)) if m.contains("epoch/")),
            "{bytes:?}: {:?}",
            s.closed
        );
    }
}

#[test]
fn a_transient_epoch_record_read_retries() {
    let mut s = ScriptedStorage::new();
    s.insert(keys::epoch(&ns(), Epoch(1)), epoch_record(1, true));
    let e1 = keys::epoch(&ns(), Epoch(1));
    s.on_times(
        move |r| is_get_of(r, &e1),
        StorageResponse::Get(Err(StorageError::Transient)),
        2,
    );
    let owner = s.start_retained(cfg(), &ns(), US, keep(2));
    assert_serving(&owner, &s);
    assert!(epoch_setting(&s, 2));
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
    assert_eq!(owner.fence_absorbs(), 1);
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
    s.insert(k.clone(), epoch_record(9, false));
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
        .filter_map(|n| match n {
            Notice::CheckpointSkipped { segment, .. } => Some(*segment),
            Notice::RecoveryRestarted { .. } | Notice::RestartCapReached { .. } => None,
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
    let (mut owner, initial) = Owner::new(cfg(), ns(), US, Retention::Compactor(None), Instant(0));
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

// ---- the fence witness (T27) and the failure witness (T28, T29) -----------------------------

/// Matches the `n`th List of `trim/` (1-based).
fn nth_trim_list(n: usize) -> impl FnMut(&StorageRequest) -> bool {
    let mut seen = 0;
    move |r| {
        if is_list_of(r, &keys::trim_prefix(&ns())) {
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

fn trim_lists(s: &ScriptedStorage) -> usize {
    s.count_issued(|r| is_list_of(r, &keys::trim_prefix(&ns())))
}

/// The owner never lists `sum/` (spec section 3.6.7).
fn assert_no_sum_lists(s: &ScriptedStorage) {
    assert_eq!(
        s.count_issued(|r| is_list_of(r, &keys::sum_prefix(&ns()))),
        0
    );
}

/// The history marker of the fixture's checkpoint after segment `n`.
fn marker(n: u64) -> cambiumdb_core::storage::Key {
    let (s, q) = keys::parse_ckpt(&ckpt_key(n)).expect("a checkpoint key");
    keys::trim(&ns(), s, q)
}

fn mark(objs: &mut BTreeMap<cambiumdb_core::storage::Key, Bytes>, n: u64) {
    objs.insert(marker(n), Bytes::new());
}

fn pair(n: u64) -> (SegNo, Seq) {
    keys::parse_ckpt(&ckpt_key(n)).expect("a checkpoint key")
}

/// Every `RecoveryRestarted` notice: cause, suspect slot, proving marker.
fn restarts(s: &ScriptedStorage) -> Vec<(Transition, SegNo, (SegNo, Seq))> {
    s.notices
        .iter()
        .filter_map(|n| match n {
            Notice::RecoveryRestarted {
                cause,
                suspect,
                marker,
            } => Some((*cause, *suspect, *marker)),
            _ => None,
        })
        .collect()
}

/// The `RestartCapReached` notices: the restart the cap refused, before `HistoryTrimmed`.
fn cap_reached(s: &ScriptedStorage) -> Vec<(Transition, SegNo, (SegNo, Seq))> {
    s.notices
        .iter()
        .filter_map(|n| match n {
            Notice::RestartCapReached {
                cause,
                suspect,
                marker,
            } => Some((*cause, *suspect, *marker)),
            _ => None,
        })
        .collect()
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

fn assert_corrupt(s: &ScriptedStorage, owner: &Owner, contains: &str) {
    match &s.closed {
        Some(CloseReason::Corrupt(why)) => assert!(why.contains(contains), "{why}"),
        other => panic!("closed {other:?}, not Corrupt({contains})"),
    }
    assert_eq!(owner.phase_name(), "closed");
}

#[cfg(feature = "coverage")]
fn count(owner: &Owner, t: Transition) -> u64 {
    owner
        .coverage()
        .count(cambiumdb_core::coverage::Item::Transition(t))
}

#[test]
fn fence_created_lists_trim_before_serving() {
    let mut s = ScriptedStorage::new();
    s.on(nth_trim_list(1), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);

    // The fence landed, and the witness List of `trim/` is the very next request.
    assert_eq!(owner.phase_name(), "check_fence");
    let n = s.issued.len();
    assert!(is_put_to(&s.issued[n - 2], &keys::log(&ns(), SegNo(1))));
    assert!(is_list_of(&s.issued[n - 1], &keys::trim_prefix(&ns())));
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
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (1, 1));
    assert_no_sum_lists(&s);
}

/// The fixture with `ckpt/1` stored. Just before its Get, a compactor writes `ckpt/3` (damaged
/// when `damaged`) and GC, with its marker `trim/3-4` confirmed, deletes `log/2` (and `log/3`):
/// the probe meets a hole at slot 2, where the fence lands.
fn hole_under_marker(damaged: bool) -> (Vec<Built>, ScriptedStorage) {
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    let b3 = encode_checkpoint(&ck3);
    let b3 = if damaged { flipped_last_byte(b3) } else { b3 };
    let k1 = ckpt_key(1);
    s.on(
        move |r| is_get_of(r, &k1),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(3), b3);
            mark(objs, 3);
            objs.remove(&keys::log(&ns(), SegNo(2)));
            objs.remove(&keys::log(&ns(), SegNo(3)));
        })),
    );
    (log, s)
}

#[test]
fn stale_probe_hole_restarts() {
    // The owner lists ckpt/1 and loads it; meanwhile GC trims below ckpt/3. The junk fence at
    // slot 2 lies below the marker's floor 3, so the witness restarts recovery from ckpt/3.
    let (log, mut s) = hole_under_marker(false);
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
    // The initial List and the restart's; the junk fence's witness and the real fence's.
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (2, 2));
    assert_no_sum_lists(&s);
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
fn witness_lists_trim_and_restarts_below_marker() {
    let (_, mut s) = hole_under_marker(false);
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    // The List right after the junk fence's put is the witness's `trim/` List.
    let put = s
        .issued
        .iter()
        .position(|r| is_put_to(r, &keys::log(&ns(), SegNo(2))))
        .expect("the junk fence");
    assert!(is_list_of(&s.issued[put + 1], &keys::trim_prefix(&ns())));
    // Restarted at the marker's floor: ckpt/1, below it, is never fetched again.
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(1))), 1);
    assert_eq!(restarts(&s).len(), 1);
    #[cfg(feature = "coverage")]
    {
        assert_eq!(count(&owner, Transition::T27), 1);
        assert_eq!(count(&owner, Transition::T28), 0);
        assert_eq!(count(&owner, Transition::T29), 0);
    }
}

#[test]
fn restart_emits_recovery_restarted_notice() {
    let (_, mut s) = hole_under_marker(false);
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(
        restarts(&s),
        vec![(Transition::T27, SegNo(2), pair(3))],
        "the fence slot 2, proven by trim/3-4"
    );
}

#[test]
fn witness_serves_at_or_above_marker() {
    // A marker below the fence: an earlier pass's floor at 1. The fence at 6 stands.
    let CkptFixture {
        log, ck1, mut s, ..
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.insert(marker(1), Bytes::new());
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(6));
    assert!(restarts(&s).is_empty());
    assert_eq!(trim_lists(&s), 1);

    // A compactor checkpoints history through our own fence at 6, summarises it, and GC puts
    // its marker `trim/6-q`, all before the witness List: the floor is at the fence, not above
    // it, so nothing we read was deleted (ruling R47's benign restart cannot happen).
    let CkptFixture { log, mut s, .. } = ckpt_fixture();
    s.on(
        nth_trim_list(1),
        Action::Before(Box::new(move |objs| {
            let segs = (1..=6).map(|n| {
                let b = &objs[&keys::log(&ns(), SegNo(n))];
                (decode_segment(b).expect("decodes"), segment_hash(b))
            });
            let index = replay(None, segs).expect("chains");
            let ck = index.to_checkpoint(&ns());
            assert_eq!(ck.epoch, Epoch(2), "ours");
            let bytes = encode_checkpoint(&ck);
            let sha = <sha2::Sha256 as sha2::Digest>::digest(&bytes).into();
            objs.insert(
                keys::sum(&ns(), SegNo(6), ck.last_seq),
                encode_summary(&index.summary(sha, SegNo(0), vec![])),
            );
            objs.insert(keys::ckpt(&ns(), SegNo(6), ck.last_seq), bytes);
            objs.insert(keys::trim(&ns(), SegNo(6), ck.last_seq), Bytes::new());
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(6), "no restart");
    assert_eq!(committed_slots(&s), vec![SegNo(6)]);
    assert!(restarts(&s).is_empty());
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (1, 1));
}

#[test]
fn no_restarts_left_closes_history_trimmed_at_the_witness() {
    let CkptFixture { ck3, mut s, .. } = ckpt_fixture();
    s.objects.remove(&keys::log(&ns(), SegNo(2)));
    s.objects.remove(&keys::log(&ns(), SegNo(3)));
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    s.insert(marker(3), Bytes::new());
    let config = OwnerConfig {
        max_recovery_restarts: 0,
        ..cfg()
    };
    let owner = s.start(config, &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (1, 1));
    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    assert!(restarts(&s).is_empty(), "the cap closes instead");
    assert_eq!(
        cap_reached(&s),
        vec![(Transition::T27, SegNo(2), pair(3))],
        "with the evidence of the restart it refused"
    );
}

#[test]
fn witness_transient_retries() {
    let mut s = ScriptedStorage::new();
    s.on(
        nth_trim_list(1),
        Action::Respond(StorageResponse::List(Err(StorageError::Transient))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(trim_lists(&s), 2, "the witness was retried");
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
    s.on(nth_trim_list(1), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);

    assert_eq!(owner.phase_name(), "check_fence");
    let n = s.issued.len();
    assert!(is_put_to(&s.issued[n - 2], &keys::log(&ns(), SegNo(3))));
    assert!(is_list_of(&s.issued[n - 1], &keys::trim_prefix(&ns())));
    assert_eq!(
        committed_slots(&s),
        vec![SegNo(2)],
        "only the absorbed slot"
    );

    s.release_held();
    s.run(&mut owner);
    assert_serving(&owner, &s);
    assert_eq!(committed_slots(&s), vec![SegNo(2), SegNo(3)]);
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (1, 1));
}

#[test]
fn checkpoint_with_our_epoch_closes_corrupt_after_restart() {
    // After a restart, a checkpoint at or above the marker's floor that holds our own epoch
    // cannot be history: no own-epoch exception remains (ruling R47 superseded).
    let CkptFixture {
        ck1, ck3, mut s, ..
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    let mut ours = ck3;
    ours.epoch = Epoch(2);
    let b3 = encode_checkpoint(&ours);
    let k1 = ckpt_key(1);
    s.on(
        move |r| is_get_of(r, &k1),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(3), b3);
            mark(objs, 3);
            objs.remove(&keys::log(&ns(), SegNo(2)));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_corrupt(&s, &owner, "our epoch");
    assert_eq!(restarts(&s).len(), 1);
}

/// Non-vacuity: GC deleted log/2 and log/3 below the later damaged ckpt/3, under its marker.
/// The unmutated owner never serves on its junk fence at slot 2 (it restarts once, finds no
/// checkpoint at or above the floor that loads, and closes `Corrupt`); with the witness
/// skipped, it serves that stale view.
#[cfg(feature = "mutation-testing")]
#[test]
fn skip_fence_witness_serves_the_junk_fence() {
    use cambiumdb_core::mutation::{self, Mutation};
    let start = |m: Option<Mutation>| {
        let CkptFixture { ck3, mut s, .. } = ckpt_fixture();
        s.objects.remove(&keys::log(&ns(), SegNo(2)));
        s.objects.remove(&keys::log(&ns(), SegNo(3)));
        s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
        s.insert(marker(3), Bytes::new());
        mutation::set(m);
        let owner = s.start(cfg(), &ns(), US);
        mutation::set(None);
        (owner, s)
    };

    let (owner, s) = start(None);
    assert_corrupt(&s, &owner, "no checkpoint at or above segment 3");
    assert!(s.committed.is_empty());

    let (owner, s) = start(Some(Mutation::SkipFenceWitness));
    assert_serving(&owner, &s);
    assert_eq!(
        owner.index().last_segment(),
        SegNo(2),
        "served on the junk fence"
    );
    assert_eq!(committed_slots(&s), vec![SegNo(2)]);
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (1, 0), "no witness");
}

/// The fixture's log with a stale owner's junk fence (epoch 2) at slot 2, which GC had
/// deleted, and our epoch 3. With `marked`, a compactor's `ckpt/3` and GC's marker `trim/3-4`
/// appear once the first `ckpt/` List has run (so replay starts from `log/1`).
fn junk_in_hole(marked: bool) -> (Vec<Built>, ScriptedStorage) {
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.insert_epochs(&ns(), &[1, 2]);
    let junk = build_next(&ns(), 2, 2, log[0].hash, &SegSpec::puts(2, vec![]), 9);
    s.insert(keys::log(&ns(), SegNo(2)), junk.bytes);
    if marked {
        let (k3, b3) = (ckpt_key(3), encode_checkpoint(&ck3));
        let l1 = keys::log(&ns(), SegNo(1));
        s.on(
            move |r| is_get_of(r, &l1),
            Action::Before(Box::new(move |objs| {
                mark(objs, 3);
                objs.insert(k3, b3);
            })),
        );
    }
    (log, s)
}

#[test]
fn break_below_marker_restarts() {
    // The junk refill of ruling R39: replay from log/1 reads a stale owner's junk fence at
    // F - 1 = 2 as history, and the break is noticed reading log/F = 3. The suspect is the
    // earlier slot, 2, below the marker's floor 3, so recovery restarts from ckpt/3 instead of
    // closing Corrupt, and serves the real history.
    let (log, mut s) = junk_in_hole(true);
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(restarts(&s), vec![(Transition::T28, SegNo(2), pair(3))]);
    assert_eq!(fence_at(&s, 6).header.prev_hash, log[4].hash);
    assert_eq!(committed_slots(&s), vec![SegNo(6)]);
    // The first List and the restart's; the failure witness and the fence witness.
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (2, 2));
    assert_no_sum_lists(&s);
    assert_eq!(
        log_gets(&s, 2),
        1,
        "the junk is read once, before the restart"
    );
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(3));
    #[cfg(feature = "coverage")]
    {
        assert_eq!(count(&owner, Transition::T28), 1);
        assert_eq!(count(&owner, Transition::T27), 0);
    }
}

#[test]
fn break_at_or_above_marker_closes_corrupt() {
    // The same break with the largest marker's floor at 2: the suspect is not below it, so
    // the log itself is broken.
    let (_, mut s) = junk_in_hole(false);
    s.insert(marker(2), Bytes::new());
    s.insert(marker(1), Bytes::new());
    let owner = s.start(cfg(), &ns(), US);
    assert_corrupt(&s, &owner, "prev_hash mismatch at segment 3");
    assert_eq!(trim_lists(&s), 1, "the failure witness asked first");
    assert!(restarts(&s).is_empty());
    assert!(s.committed.is_empty());
}

/// GC deleted log/2 under ckpt/3 and its marker. The probe ends at the hole, and just before
/// our fence put there a stale owner's junk fence (epoch 2) lands in it. The slot rule absorbs
/// the junk (a lower epoch while fencing) and fences at 3, where the real log/3 does not chain
/// onto the junk.
fn junk_absorbed() -> (Vec<Built>, ScriptedStorage) {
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
            mark(objs, 3);
            objs.insert(k3, b3);
        })),
    );
    (log, s)
}

#[test]
fn hash_break_in_the_slot_rules_absorb_restarts() {
    let (log, mut s) = junk_absorbed();
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(fence_at(&s, 6).header.prev_hash, log[4].hash);
    // The absorbed junk was forwarded to the compactor before the break (it chain-checks
    // notices); only the real fence after it is served.
    assert_eq!(committed_slots(&s), vec![SegNo(2), SegNo(6)]);
    assert_eq!(
        trim_lists(&s),
        2,
        "the failure witness and the fence witness"
    );
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(3));
}

#[test]
fn absorbed_junk_break_restarts() {
    // The break the absorb meets at slot 3 suspects the absorbed junk at 2, below the floor.
    let (_, mut s) = junk_absorbed();
    let owner = s.start(cfg(), &ns(), US);
    assert_serving(&owner, &s);
    assert_eq!(restarts(&s), vec![(Transition::T28, SegNo(2), pair(3))]);
    // The junk was absorbed before the restart, and nothing after it: the restart reset the
    // count.
    assert_eq!(owner.fence_absorbs(), 0);
    #[cfg(feature = "coverage")]
    {
        // The slot rule found an older epoch twice: the junk at 2 (absorbed, T22), then the
        // real log/3 at the next fence slot, whose absorb breaks the chain.
        assert_eq!(count(&owner, Transition::T21), 2);
        assert_eq!(count(&owner, Transition::T22), 1);
        assert_eq!(count(&owner, Transition::T28), 1);
    }
}

#[test]
fn hash_break_with_no_witnessed_floor_closes_corrupt() {
    // The same break with no marker at all: the log itself is broken.
    let (_, mut s) = junk_in_hole(false);
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(
        s.closed,
        Some(CloseReason::Corrupt(
            "prev_hash mismatch at segment 3".into()
        ))
    );
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(trim_lists(&s), 1, "the failure witness asked first");
    assert_no_sum_lists(&s);
    assert!(s.committed.is_empty());
}

#[test]
fn bad_slot_below_marker_restarts() {
    // log/2 fails its CRC, but GC trimmed below ckpt/3 (its marker landed once replay began):
    // a failure at slot 2 is below the floor, so recovery restarts from ckpt/3.
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    let k2 = keys::log(&ns(), SegNo(2));
    let bad = flipped_last_byte(s.objects[&k2].clone());
    s.insert(k2, bad);
    let (k3, b3) = (ckpt_key(3), encode_checkpoint(&ck3));
    let l1 = keys::log(&ns(), SegNo(1));
    s.on(
        move |r| is_get_of(r, &l1),
        Action::Before(Box::new(move |objs| {
            mark(objs, 3);
            objs.insert(k3, b3);
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(restarts(&s), vec![(Transition::T28, SegNo(2), pair(3))]);
}

#[test]
fn bad_slot_above_marker_closes_corrupt() {
    // The same CRC failure with the floor at 1: damage at or above the floor is Corrupt.
    let CkptFixture { mut s, .. } = ckpt_fixture();
    let k2 = keys::log(&ns(), SegNo(2));
    let bad = flipped_last_byte(s.objects[&k2].clone());
    s.insert(k2, bad);
    s.insert(marker(1), Bytes::new());
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(trim_lists(&s), 1);
    assert!(restarts(&s).is_empty());
    #[cfg(feature = "coverage")]
    assert_eq!(count(&owner, Transition::T6), 1);
}

/// Non-vacuity: without the failure witness, the witnessed break closes Corrupt.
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
    assert_eq!(trim_lists(&s), 0);
}

#[test]
fn restart_tries_only_checkpoints_at_or_above_marker() {
    // ckpt/1 is good but below the floor 3; ckpt/3 is damaged. After the restart only ckpt/3
    // is tried: ckpt/1's tail leads back into the deleted range.
    let (_, mut s) = hole_under_marker(true);
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(1))), 1);
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(3))), 1);
    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    assert_eq!(log_gets(&s, 2), 1, "the hole only, before the restart");
}

#[test]
fn no_checkpoint_above_marker_loads_closes_corrupt() {
    // After the restart ckpt/3 is listed, but its Get finds nothing, and the re-list still
    // names it (a stable listing, ruling R54), and the marker has not moved: every checkpoint
    // at or above the floor is lost, which is damage.
    let (_, mut s) = hole_under_marker(false);
    let k3 = ckpt_key(3);
    s.on_times(
        move |r| is_get_of(r, &k3),
        StorageResponse::Get(Ok(None)),
        1,
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_corrupt(&s, &owner, "no checkpoint at or above segment 3");
    assert_eq!(restarts(&s).len(), 1);
    assert_eq!(trim_lists(&s), 2, "the fence witness, then the floor check");
    assert_eq!(
        ckpt_lists(&s),
        3,
        "the first List, the restart's, and the re-list after the missing one"
    );
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(3))), 1);
    assert!(matches!(
        s.notices.as_slice(),
        [
            Notice::RecoveryRestarted { .. },
            Notice::CheckpointSkipped {
                kind: SkipKind::Missing,
                ..
            }
        ]
    ));
}

#[test]
fn checkpoint_deleted_after_restart_relists_and_serves() {
    // After the restart proven by trim/3, a compactor writes ckpt/5 and a GC pass with its
    // floor there deletes ckpt/3 under its marker trim/5-7, between the owner's List and its
    // Get. Every listed checkpoint at or above the restart floor is then missing, but nothing
    // was damaged: the re-list differs, and recovery loads ckpt/5.
    let (log, mut s) = hole_under_marker(false);
    let b5 = encode_checkpoint(&replay_all(&log).to_checkpoint(&ns()));
    let k3 = ckpt_key(3);
    s.on(
        move |r| is_get_of(r, &k3),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(5), b5);
            let (c, q) = pair(5);
            objs.insert(keys::trim(&ns(), c, q), Bytes::new());
            objs.remove(&ckpt_key(3));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(6));
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(5));
    assert_eq!(restarts(&s), vec![(Transition::T27, SegNo(2), pair(3))]);
    assert_eq!(skipped_segments(&s), vec![SegNo(3)]);
    assert_eq!(ckpt_lists(&s), 3, "the re-list found the newer checkpoint");
    assert_eq!(trim_lists(&s), 2, "two fence witnesses; no floor check");
}

#[test]
fn first_load_relists_after_a_missing_checkpoint() {
    // The same rule before any restart: ckpt/3, the only one listed, is thinned before its Get
    // in favour of ckpt/5. The re-list finds ckpt/5, so recovery does not replay from log/1.
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.insert(ckpt_key(3), encode_checkpoint(&ck3));
    let b5 = encode_checkpoint(&replay_all(&log).to_checkpoint(&ns()));
    let k3 = ckpt_key(3);
    s.on(
        move |r| is_get_of(r, &k3),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(5), b5);
            objs.remove(&ckpt_key(3));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(5));
    assert_eq!(log_gets(&s, 1), 0, "no replay from log/1");
    assert_eq!(ckpt_lists(&s), 2);
    assert!(restarts(&s).is_empty());
}

#[test]
fn a_relist_adding_two_checkpoints_tries_them() {
    // As above, but the re-list adds two new checkpoints (ckpt/4 and ckpt/5). Each new key
    // counts toward "grew": recovery loads ckpt/5 and never replays from log/1.
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.insert(ckpt_key(3), encode_checkpoint(&ck3));
    let b4 = encode_checkpoint(&replay_all(&log[..4]).to_checkpoint(&ns()));
    let b5 = encode_checkpoint(&replay_all(&log).to_checkpoint(&ns()));
    let k3 = ckpt_key(3);
    s.on(
        move |r| is_get_of(r, &k3),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(4), b4);
            objs.insert(ckpt_key(5), b5);
            objs.remove(&ckpt_key(3));
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(5));
    assert_eq!(log_gets(&s, 1), 0, "no replay from log/1");
    assert_eq!(ckpt_lists(&s), 2);
}

/// A listing that flaps ({3}, {3,5}, {3}, ...), every listed checkpoint missing: stability is
/// judged against the union of every listing this attempt saw (ruling R78), so the third
/// List, which adds no key, is stable and recovery replays from `log/1` instead of re-listing
/// forever. Re-lists after the first wait a backoff on the timer path.
#[test]
fn a_flapping_checkpoint_listing_terminates() {
    let CkptFixture { log, mut s, .. } = ckpt_fixture();
    let lists = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let counter = lists.clone();
    let ckpt_list = |r: &StorageRequest| is_list_of(r, &keys::ckpt_prefix(&ns()));
    // Counts `ckpt/` Lists and never matches (an `on` matcher that does not match is asked
    // once per request); the overrides after it answer by the count.
    s.on(
        move |r| {
            if ckpt_list(r) {
                counter.set(counter.get() + 1);
            }
            false
        },
        Action::Hold,
    );
    let odd = lists.clone();
    s.on_times(
        move |r| ckpt_list(r) && odd.get() % 2 == 1,
        StorageResponse::List(Ok(vec![ckpt_key(3)])),
        1000,
    );
    s.on_times(
        move |r| ckpt_list(r),
        StorageResponse::List(Ok(vec![ckpt_key(3), ckpt_key(5)])),
        1000,
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(
        ckpt_lists(&s),
        3,
        "{{3}}, {{3,5}} (adds 5), {{3}} (adds nothing): stable"
    );
    assert_eq!(lists.get(), 3);
    assert_eq!(log_gets(&s, 1), 1, "replayed from log/1");
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(3))), 2);
    assert_eq!(s.count_issued(|r| is_get_of(r, &ckpt_key(5))), 1);
    assert!(
        s.now.0 >= cfg().backoff_initial_us,
        "the second re-list waited a backoff: now {:?}",
        s.now
    );
}

/// [`hole_under_marker`] with GC's marker at `floor`; just before the fence put at the hole
/// (slot 2), bytes that do not decode appear there, so the slot rule reads them.
fn garbage_at_fence_slot(floor: u64) -> (Vec<Built>, ScriptedStorage) {
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
    } = ckpt_fixture();
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    s.objects.remove(&keys::log(&ns(), SegNo(2)));
    if floor == 3 {
        s.insert(ckpt_key(3), encode_checkpoint(&ck3));
        s.objects.remove(&keys::log(&ns(), SegNo(3)));
    }
    s.insert(marker(floor), Bytes::new());
    let k2 = keys::log(&ns(), SegNo(2));
    let k2c = k2.clone();
    s.on(
        move |r| is_put_to(r, &k2c),
        Action::Before(Box::new(move |objs| {
            objs.insert(k2, Bytes::from_static(b"not a segment"));
        })),
    );
    (log, s)
}

#[test]
fn undecodable_fence_slot_below_marker_restarts() {
    // Ruling R55 (M1): a predecessor's bytes at the fence slot that do not decode are a replay
    // failure like any other. Below the floor 3 the failure witness restarts.
    let (log, mut s) = garbage_at_fence_slot(3);
    // The first load listing misses ckpt/3 (it is listed only after the restart).
    let prefix = keys::ckpt_prefix(&ns());
    let k1 = ckpt_key(1);
    s.on(
        move |r| is_list_of(r, &prefix),
        Action::Respond(StorageResponse::List(Ok(vec![k1.clone()]))),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(restarts(&s), vec![(Transition::T28, SegNo(2), pair(3))]);
}

#[test]
fn undecodable_fence_slot_above_marker_closes_corrupt() {
    // The same bytes with the floor at 1: damage at or above the floor closes Corrupt (T23).
    let (_, mut s) = garbage_at_fence_slot(1);
    let owner = s.start(cfg(), &ns(), US);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(owner.phase_name(), "closed");
    assert!(restarts(&s).is_empty());
    assert_eq!(trim_lists(&s), 1, "the failure witness asked first");
    #[cfg(feature = "coverage")]
    assert_eq!(count(&owner, Transition::T23), 1);
}

/// [`hole_under_marker`] with ckpt/3 damaged; at the floor check (the second `trim/` List) GC
/// has moved on: `ckpt/5` with its marker, `log/3` and `log/4` deleted.
fn floor_moves_past_damage() -> (Vec<Built>, ScriptedStorage) {
    let (log, mut s) = hole_under_marker(true);
    let ck5 = replay_all(&log).to_checkpoint(&ns());
    let b5 = encode_checkpoint(&ck5);
    s.on(
        nth_trim_list(2),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(5), b5);
            mark(objs, 5);
            objs.remove(&keys::log(&ns(), SegNo(4)));
        })),
    );
    (log, s)
}

#[test]
fn no_checkpoint_above_marker_loads_restarts_when_marker_moved() {
    let (log, mut s) = floor_moves_past_damage();
    let owner = s.start(cfg(), &ns(), US);
    assert_recovered(&owner, &s, &log);
    assert_eq!(owner.index().last_segment(), SegNo(6));
    assert_eq!(
        restarts(&s),
        vec![
            (Transition::T27, SegNo(2), pair(3)),
            (Transition::T29, SegNo(3), pair(5)),
        ]
    );
    assert_eq!(owner.compactor_seed().checkpoint, SegNo(5));
    #[cfg(feature = "coverage")]
    assert_eq!(count(&owner, Transition::T29), 1);
}

#[test]
fn history_trimmed_after_cap_of_proven_restarts() {
    // The same moving floor with one restart allowed: the first restart (proven by trim/3)
    // uses it, and the floor moving again (trim/5) closes `HistoryTrimmed`.
    let (_, mut s) = floor_moves_past_damage();
    let config = OwnerConfig {
        max_recovery_restarts: 1,
        ..cfg()
    };
    let owner = s.start(config, &ns(), US);
    assert_eq!(s.closed, Some(CloseReason::HistoryTrimmed));
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(restarts(&s), vec![(Transition::T27, SegNo(2), pair(3))]);
    assert_eq!(
        cap_reached(&s),
        vec![(Transition::T29, SegNo(3), pair(5))],
        "the refused restart's evidence"
    );
}

#[test]
fn restarts_need_rising_markers() {
    // After a restart proven by trim/3 the owner reads only at or above slot 3. Damage at
    // slot 4 (an empty epoch-2 segment replacing log/4; slot 4 is at or above the floor, so
    // never a hole, and no honest owner writes there) breaks the chain at 5: the suspect, 4,
    // is not below the same marker, so there is no second restart, only `Corrupt`.
    let CkptFixture {
        log,
        ck1,
        ck3,
        mut s,
    } = ckpt_fixture();
    s.insert_epochs(&ns(), &[1, 2]);
    s.insert(ckpt_key(1), encode_checkpoint(&ck1));
    let junk = build_next(&ns(), 4, 4, log[2].hash, &SegSpec::puts(2, vec![]), 9);
    let b3 = encode_checkpoint(&ck3);
    let k1 = ckpt_key(1);
    s.on(
        move |r| is_get_of(r, &k1),
        Action::Before(Box::new(move |objs| {
            objs.insert(ckpt_key(3), b3);
            mark(objs, 3);
            objs.remove(&keys::log(&ns(), SegNo(2)));
            objs.insert(keys::log(&ns(), SegNo(4)), junk.bytes);
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_corrupt(&s, &owner, "prev_hash mismatch at segment 5");
    assert_eq!(restarts(&s), vec![(Transition::T27, SegNo(2), pair(3))]);
    assert_eq!(
        trim_lists(&s),
        2,
        "the fence witness, then the failure witness"
    );
}

#[test]
fn all_retained_bad_after_trim_closes_corrupt_not_history_trimmed() {
    // GC deleted log/2 and log/3 below ckpt/3, the only checkpoint, which has since been
    // damaged. The first pass replays from log/1 and fences in the hole at slot 2; the one
    // restart finds only the damaged ckpt/3 at or above the floor, and the marker has not
    // moved: damage costs one restart, then `Corrupt`, never `HistoryTrimmed`.
    let CkptFixture {
        log, ck3, mut s, ..
    } = ckpt_fixture();
    s.objects.remove(&keys::log(&ns(), SegNo(2)));
    s.objects.remove(&keys::log(&ns(), SegNo(3)));
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    s.insert(marker(3), Bytes::new());
    let mut owner = s.start(cfg(), &ns(), US);
    assert_corrupt(&s, &owner, "no checkpoint at or above segment 3");

    assert_eq!(skipped_segments(&s), vec![SegNo(3); 2]);
    assert_eq!(restarts(&s), vec![(Transition::T27, SegNo(2), pair(3))]);
    assert_eq!((ckpt_lists(&s), trim_lists(&s)), (2, 2));
    // Never fell back below the floor: log/1 read once, one fence put only.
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
fn break_restart_then_damaged_floor_closes_corrupt() {
    // The marked break of `junk_in_hole`, but ckpt/3 is damaged: the first pass skips it and
    // meets the break (one restart, T28); the restart finds only the damaged ckpt/3 at or
    // above the floor, and the marker has not moved: `Corrupt`.
    let (_, mut s) = junk_in_hole(false);
    let CkptFixture { ck3, .. } = ckpt_fixture();
    s.insert(ckpt_key(3), flipped_last_byte(encode_checkpoint(&ck3)));
    s.insert(marker(3), Bytes::new());
    let owner = s.start(cfg(), &ns(), US);
    assert_corrupt(&s, &owner, "no checkpoint at or above segment 3");
    assert_eq!(skipped_segments(&s), vec![SegNo(3); 2]);
    assert_eq!(restarts(&s), vec![(Transition::T28, SegNo(2), pair(3))]);
    assert_eq!(log_gets(&s, 2), 1, "never replayed through the junk again");
    assert!(s.committed.is_empty());
}
