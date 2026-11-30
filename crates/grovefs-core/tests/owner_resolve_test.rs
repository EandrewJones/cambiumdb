//! Owner slot rule, backoff and op deadlines, S9-S10: resolving a segment put that was not
//! answered `Created` (spec section 5.5, the slot-rule table and "Deadlines").
mod support;

use bytes::Bytes;
use grovefs_core::encoding::{decode_segment, segment_hash};
use grovefs_core::keys;
use grovefs_core::owner::{CloseReason, Input, Output, Owner, StateMachine};
use grovefs_core::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use grovefs_core::types::*;
use std::collections::BTreeMap;
use support::*;

const MS: u64 = 1_000;
const WINDOW: u64 = 10 * MS;

fn cfg() -> OwnerConfig {
    OwnerConfig::default()
}

/// For tests that hold requests across long simulated time or count wake-ups: no op deadline,
/// so no deadline wake-ups interleave with retry wake-ups.
fn no_deadline() -> OwnerConfig {
    OwnerConfig {
        op_deadline_us: u64::MAX,
        ..cfg()
    }
}

fn oid(n: u32) -> OpId {
    let mut id = [0xA0; 16];
    id[..4].copy_from_slice(&n.to_le_bytes());
    OpId(id)
}

fn put(content: &[u8]) -> Update {
    Update::Put {
        content: Bytes::copy_from_slice(content),
        metadata: Metadata::new(),
    }
}

fn op_with_id(id: OpId, updates: Vec<(&str, Update)>, reqs: Vec<(&str, Requirement)>) -> Op {
    Op {
        op_id: id,
        origin: "test".into(),
        requirements: reqs.into_iter().map(|(p, r)| (path(p), r)).collect(),
        updates: updates.into_iter().map(|(p, u)| (path(p), u)).collect(),
        reads: BTreeMap::new(),
    }
}

fn op(n: u32, updates: Vec<(&str, Update)>, reqs: Vec<(&str, Requirement)>) -> Op {
    op_with_id(oid(n), updates, reqs)
}

fn put_op(n: u32, p: &str, content: &[u8]) -> Op {
    op(n, vec![(p, put(content))], vec![])
}

fn committed(seq: u64) -> Outcome {
    Outcome::Committed { seq: Seq(seq) }
}

fn log_key(slot: u64) -> grovefs_core::storage::Key {
    keys::log(&ns(), SegNo(slot))
}

fn is_seg_put(slot: u64) -> impl Fn(&StorageRequest) -> bool + 'static {
    let k = log_key(slot);
    move |r| is_put_to(r, &k)
}

fn is_seg_get(slot: u64) -> impl Fn(&StorageRequest) -> bool + 'static {
    let k = log_key(slot);
    move |r| is_get_of(r, &k)
}

fn seg_at(s: &ScriptedStorage, slot: u64) -> Segment {
    decode_segment(&s.objects[&log_key(slot)]).expect("segment decodes")
}

/// The bodies of every put issued to `slot`, in issue order.
fn put_bodies(s: &ScriptedStorage, slot: u64) -> Vec<Bytes> {
    let k = log_key(slot);
    s.issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::PutIfAbsent { key, bytes } if *key == k => Some(bytes.clone()),
            _ => None,
        })
        .collect()
}

/// Recovers a fresh namespace: epoch 1, fence at slot 1. Batches start at slot 2.
fn serving_with(config: OwnerConfig) -> (ScriptedStorage, Owner) {
    let mut s = ScriptedStorage::new();
    let owner = s.start(config, &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    (s, owner)
}

fn serving() -> (ScriptedStorage, Owner) {
    serving_with(cfg())
}

/// The segment a rival writer could put at `slot` right after our fence at slot 1.
fn rival_after_fence(s: &ScriptedStorage, epoch: u64, writer: InstanceId) -> Built {
    let mut spec = SegSpec::puts(epoch, vec![(7, "r", b"rival")]);
    spec.writer = writer;
    build_next(
        &ns(),
        2,
        0,
        segment_hash(&s.objects[&log_key(1)]),
        &spec,
        77,
    )
}

fn landing(b: Built, slot: u64) -> Action {
    let k = log_key(slot);
    Action::Before(Box::new(move |objs| {
        objs.insert(k, b.bytes);
    }))
}

// ---- one test per row of the slot-rule table -------------------------------------------

#[test]
fn lost_response_with_our_token_acks_committed() {
    for lost in [
        StorageResponse::Put(Err(StorageError::Ambiguous)),
        StorageResponse::Put(Ok(PutOutcome::AlreadyExists)),
    ] {
        let (mut s, mut owner) = serving();
        s.on(is_seg_put(2), Action::ApplyThen(lost.clone()));
        s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
        s.run(&mut owner);

        assert_eq!(s.closed, None, "{lost:?}");
        assert_eq!(s.acks, vec![(ClientTag(1), committed(1))], "{lost:?}");
        assert_eq!(s.count_issued(is_seg_put(2)), 1, "no re-put: {lost:?}");
        assert_eq!(s.count_issued(is_seg_get(2)), 1, "slot read once: {lost:?}");
        assert_eq!(owner.index().last_segment(), SegNo(2));
        assert_eq!(
            owner.index().last_hash(),
            segment_hash(&s.objects[&log_key(2)])
        );
        assert_eq!(owner.outcome(&oid(1)), Some(committed(1)));
    }
}

#[test]
fn nothing_landed_reputs_identical_bytes_after_backoff() {
    for failed in [StorageError::Ambiguous, StorageError::Transient] {
        let (mut s, mut owner) = serving_with(no_deadline());
        s.on(
            is_seg_put(2),
            Action::Respond(StorageResponse::Put(Err(failed.clone()))),
        );
        s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
        s.run(&mut owner);

        assert_eq!(s.closed, None);
        assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
        let bodies = put_bodies(&s, 2);
        assert_eq!(bodies.len(), 2, "{failed:?}: put, then one re-put");
        assert_eq!(bodies[0], bodies[1], "{failed:?}: the re-put is byte-equal");
        assert_eq!(s.objects[&log_key(2)], bodies[0]);
        assert_eq!(s.count_issued(is_seg_get(2)), 1);
        assert_eq!(
            s.wakes,
            vec![Instant(WINDOW), Instant(WINDOW + 10 * MS)],
            "{failed:?}: the re-put waits backoff_initial_us"
        );
    }
}

#[test]
fn same_epoch_other_nonce_closes_corrupt() {
    // Our epoch (1) under another writer token: impossible by construction.
    for writer in [ZOMBIE, US] {
        let (mut s, mut owner) = serving();
        let other = rival_after_fence(&s, 1, writer);
        s.on(is_seg_put(2), landing(other.clone(), 2));
        s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
        s.run(&mut owner);

        assert!(
            matches!(s.closed, Some(CloseReason::Corrupt(_))),
            "{:?}",
            s.closed
        );
        assert_eq!(s.objects[&log_key(2)], other.bytes);
        // Its put was issued, so the in-flight op may have landed as far as the client knows.
        assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);
    }
}

#[test]
fn higher_epoch_closes_fenced_and_acks_not_committed() {
    let config = OwnerConfig {
        max_batch_ops: 1,
        ..no_deadline()
    };
    let (mut s, mut owner) = serving_with(config);
    let newer = rival_after_fence(&s, 2, ZOMBIE);
    // Hold the put so the building batch and the queue fill up behind it.
    s.on(is_seg_put(2), Action::Hold);
    s.on(is_seg_put(2), landing(newer, 2));

    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1)); // in flight
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2)); // building (full)
    s.submit(&mut owner, put_op(3, "c", b"3"), ClientTag(3)); // queued
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(4)); // queued duplicate of op 1
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    assert!(s.acks.is_empty());

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), Outcome::NotCommitted),
            (ClientTag(2), Outcome::NotCommitted),
            (ClientTag(3), Outcome::NotCommitted),
            (ClientTag(4), Outcome::NotCommitted),
        ]
    );
    assert_eq!(s.count_issued(is_seg_put(3)), 0);
}

#[test]
fn zombie_segment_absorbed_and_batch_revalidated() {
    // The zombie (epoch 1) wrote slot 1; we serve under epoch 2 with no fence on record, so a
    // lower epoch at our slot is a predecessor that won it before our fence.
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let mut s = ScriptedStorage::new();
    s.insert_log(&ns(), &log);
    let config = OwnerConfig {
        max_batch_ops: 2,
        ..no_deadline()
    };
    let mut owner =
        Owner::new_serving_unfenced(config, ns(), US, replay_all(&log), Epoch(2), s.now);

    // In flight: A requires x absent (holds now), B requires y to exist (fails now).
    let a = op(
        1,
        vec![("x", put(b"ours"))],
        vec![("x", Requirement::Absent)],
    );
    let b = op(2, vec![("b", put(b"b"))], vec![("y", Requirement::Exists)]);
    // Building: C requires z to exist (fails now), D requires a at version 1 (holds now).
    let c = op(3, vec![("c", put(b"c"))], vec![("z", Requirement::Exists)]);
    let d = op(
        4,
        vec![("a", put(b"a2"))],
        vec![("a", Requirement::VersionIs(Seq(1)))],
    );
    // The zombie's segment at slot 2 writes x, y, z and a: seqs 2..=5.
    let zombie = build_next(
        &ns(),
        2,
        1,
        log[0].hash,
        &SegSpec::puts(
            1,
            vec![
                (9, "x", b"zx"),
                (10, "y", b"zy"),
                (11, "z", b"zz"),
                (12, "a", b"za"),
            ],
        ),
        2,
    );
    s.on(is_seg_put(2), Action::Hold);
    s.on(is_seg_put(2), landing(zombie.clone(), 2));

    s.submit(&mut owner, a, ClientTag(1));
    s.submit(&mut owner, b, ClientTag(2)); // full: frozen and put at slot 2 at once
    s.submit(&mut owner, c, ClientTag(3));
    s.submit(&mut owner, d, ClientTag(4));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1, "slot 2 put held");
    let first_put = put_bodies(&s, 2).remove(0);
    let first = decode_segment(&first_put).unwrap();
    assert!(matches!(
        first.entries[1].status,
        LogStatus::Rejected { .. }
    ));

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(s.objects[&log_key(2)], zombie.bytes, "zombie kept");

    // A flipped to Conflict, B to Committed (seq 6); C flipped to Committed (seq 7), D to
    // Conflict (a is now at version 5).
    let acks: BTreeMap<ClientTag, Outcome> = s.acks.iter().cloned().collect();
    assert_eq!(acks.len(), 4);
    match &acks[&ClientTag(1)] {
        Outcome::Conflict { record } => {
            assert_eq!(record.failed.len(), 1);
            assert_eq!(record.failed[0].path, path("x"));
            assert_eq!(record.failed[0].actual, Seq(2));
        }
        other => panic!("A: {other:?}"),
    }
    assert_eq!(acks[&ClientTag(2)], committed(6));
    assert_eq!(acks[&ClientTag(3)], committed(7));
    match &acks[&ClientTag(4)] {
        Outcome::Conflict { record } => assert_eq!(record.failed[0].actual, Seq(5)),
        other => panic!("D: {other:?}"),
    }

    // The in-flight batch was re-encoded at slot 3 under a new token, chained to the zombie.
    let s3 = seg_at(&s, 3);
    assert_eq!(s3.header.epoch, Epoch(2));
    assert_eq!(s3.header.writer.instance, US);
    assert_ne!(s3.header.writer, first.header.writer, "new batch counter");
    assert_eq!(s3.header.prev_hash, zombie.hash);
    assert_eq!((s3.header.first_seq, s3.header.last_seq), (Seq(6), Seq(6)));
    assert_eq!(
        s3.entries.iter().map(|e| e.op_id).collect::<Vec<_>>(),
        vec![oid(1), oid(2)]
    );
    // The building batch followed at slot 4.
    let s4 = seg_at(&s, 4);
    assert_eq!(s4.header.prev_hash, segment_hash(&s.objects[&log_key(3)]));
    assert_eq!(
        s4.entries.iter().map(|e| e.op_id).collect::<Vec<_>>(),
        vec![oid(3), oid(4)]
    );
    assert_eq!(owner.index().version(&path("x")), Seq(2));
    assert_eq!(owner.index().version(&path("b")), Seq(6));
    assert_eq!(owner.index().version(&path("c")), Seq(7));
    assert_eq!(owner.index().version(&path("a")), Seq(5));
    assert_eq!(owner.index().last_segment(), SegNo(4));
}

#[test]
fn lower_epoch_after_fence_closes_corrupt() {
    // A predecessor held epoch 1 and slot 1; we claim epoch 2 and fence at slot 2, so batches
    // start at slot 3. Epoch 1 at slot 3 would mean the zombie wrote past our fence.
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1]);
    s.insert_log(&ns(), &log);
    let mut owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    let fence = segment_hash(&s.objects[&log_key(2)]);
    let late = build_next(
        &ns(),
        3,
        1,
        fence,
        &SegSpec::puts(1, vec![(9, "z", b"z")]),
        3,
    );
    s.on(is_seg_put(3), landing(late, 3));

    s.submit(&mut owner, put_op(1, "q", b"x"), ClientTag(1));
    s.run(&mut owner);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);
}

#[test]
fn failing_get_retries_with_doubling_backoff_capped_at_1s() {
    let (mut s, mut owner) = serving_with(no_deadline());
    s.on(
        is_seg_put(2),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    // Ten failed reads of the slot (both retryable kinds), then it reads `None`.
    s.on_times(
        is_seg_get(2),
        StorageResponse::Get(Err(StorageError::Transient)),
        5,
    );
    s.on_times(
        is_seg_get(2),
        StorageResponse::Get(Err(StorageError::Ambiguous)),
        5,
    );
    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    assert_eq!(s.count_issued(is_seg_get(2)), 11);
    assert_eq!(s.wakes[0], Instant(WINDOW));
    let delays: Vec<u64> = s.wakes.windows(2).map(|w| (w[1].0 - w[0].0) / MS).collect();
    // Ten Get retries, then the re-put: the delay keeps growing (no progress yet), capped.
    assert_eq!(
        delays,
        vec![10, 20, 40, 80, 160, 320, 640, 1000, 1000, 1000, 1000]
    );

    // The commit was progress: the next batch's retry starts again from backoff_initial_us.
    s.on(
        is_seg_put(3),
        Action::Respond(StorageResponse::Put(Err(StorageError::Transient))),
    );
    let before = s.wakes.len();
    let t0 = s.now;
    s.submit(&mut owner, put_op(2, "b", b"y"), ClientTag(2));
    s.run(&mut owner);
    assert_eq!(s.acks[1], (ClientTag(2), committed(2)));
    assert_eq!(
        s.wakes[before..],
        [Instant(t0.0 + WINDOW), Instant(t0.0 + WINDOW + 10 * MS)]
    );
}

#[test]
fn deadline_acks_unknown_then_outcome_resolves() {
    let (mut s, mut owner) = serving();
    let deadline = cfg().op_deadline_us;
    // The put lands but its answer is lost, and the slot's Get hangs past the deadline.
    s.on(
        is_seg_put(2),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.on(is_seg_get(2), Action::Hold);

    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    assert_eq!(s.now, Instant(deadline), "woken exactly at the deadline");
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);
    assert_eq!(owner.outcome(&oid(1)), None, "not resolved yet");
    assert_eq!(s.closed, None);

    // A resubmission after the deadline attaches to the still-pending op.
    s.now = Instant(deadline + 5 * MS);
    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(2));

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(owner.outcome(&oid(1)), Some(committed(1)));
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), Outcome::Unknown),
            (ClientTag(2), committed(1)),
        ],
        "tag 1 is never acked twice"
    );
}

#[test]
fn next_slot_not_written_while_unresolved() {
    let (mut s, mut owner) = serving();
    s.on(
        is_seg_put(2),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.on(is_seg_get(2), Action::Hold);

    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.run(&mut owner);
    for (i, t) in [50 * MS, 2_000 * MS, 40_000 * MS].into_iter().enumerate() {
        s.now = Instant(s.now.0.max(t));
        s.submit(
            &mut owner,
            put_op(10 + i as u32, "b", b"y"),
            ClientTag(10 + i as u64),
        );
        s.run(&mut owner);
        assert_eq!(s.count_issued(is_seg_put(3)), 0, "slot 3 untouched at {t}");
    }
    assert_eq!(s.count_issued(is_seg_put(2)), 1);
    assert_eq!(s.held_count(), 1);

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    let last_slot2 = s
        .issued
        .iter()
        .rposition(|r| is_put_to(r, &log_key(2)))
        .unwrap();
    let first_slot3 = s
        .issued
        .iter()
        .position(|r| is_put_to(r, &log_key(3)))
        .expect("slot 3 written once slot 2 resolved");
    assert!(last_slot2 < first_slot3);
    assert_eq!(owner.outcome(&oid(1)), Some(committed(1)));
    assert_eq!(owner.outcome(&oid(12)), Some(committed(4)));
}

// ---- extra coverage ------------------------------------------------------------------

/// Handles `input` at `now` and returns everything the owner emits.
fn step(owner: &mut Owner, input: Input, now: u64) -> Vec<Output> {
    owner.handle(input, Instant(now));
    std::iter::from_fn(|| owner.poll()).collect()
}

fn only_storage(outs: &[Output]) -> (ReqId, StorageRequest) {
    let reqs: Vec<_> = outs
        .iter()
        .filter_map(|o| match o {
            Output::Storage { req, request } => Some((*req, request.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(reqs.len(), 1, "{outs:?}");
    reqs[0].clone()
}

#[test]
fn stale_created_for_superseded_put_is_dropped() {
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let zombie = build_next(
        &ns(),
        2,
        1,
        log[0].hash,
        &SegSpec::puts(1, vec![(9, "z", b"z")]),
        2,
    );
    let mut owner =
        Owner::new_serving_unfenced(cfg(), ns(), US, replay_all(&log), Epoch(2), Instant(0));
    let outs = step(
        &mut owner,
        Input::Submit {
            op: put_op(1, "q", b"x"),
            tag: ClientTag(1),
        },
        0,
    );
    assert_eq!(outs, vec![Output::WakeAt(Instant(WINDOW))]);
    let (r1, put1) = only_storage(&step(&mut owner, Input::Tick, WINDOW));
    assert!(is_put_to(&put1, &log_key(2)));
    let (r2, get) = only_storage(&step(
        &mut owner,
        Input::Storage {
            req: r1,
            resp: StorageResponse::Put(Err(StorageError::Ambiguous)),
        },
        WINDOW,
    ));
    assert!(is_get_of(&get, &log_key(2)));
    // The zombie holds slot 2: absorbed, and the batch is re-put at slot 3.
    let (r3, put3) = only_storage(&step(
        &mut owner,
        Input::Storage {
            req: r2,
            resp: StorageResponse::Get(Ok(Some(zombie.bytes.clone()))),
        },
        WINDOW,
    ));
    assert!(is_put_to(&put3, &log_key(3)));

    // A late `Created` for the superseded slot-2 put (a duplicate delivery) is dropped.
    let outs = step(
        &mut owner,
        Input::Storage {
            req: r1,
            resp: StorageResponse::Put(Ok(PutOutcome::Created)),
        },
        WINDOW,
    );
    assert!(outs.is_empty(), "{outs:?}");
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(owner.index().last_segment(), SegNo(2));

    let outs = step(
        &mut owner,
        Input::Storage {
            req: r3,
            resp: StorageResponse::Put(Ok(PutOutcome::Created)),
        },
        WINDOW,
    );
    assert_eq!(
        outs,
        vec![Output::Ack {
            tag: ClientTag(1),
            outcome: committed(3)
        }]
    );
    assert_eq!(owner.index().last_segment(), SegNo(3));
}

#[test]
fn zombie_committed_op_in_our_batch_gets_the_zombies_outcome() {
    // A client's op reached the zombie and then, resubmitted, us. The zombie's segment
    // commits it first: our batch must drop it and ack the zombie's outcome.
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let zombie = build_next(
        &ns(),
        2,
        1,
        log[0].hash,
        &SegSpec::puts(1, vec![(9, "z", b"z")]),
        2,
    );
    let shared = zombie.segment.entries[0].op_id;
    let mut s = ScriptedStorage::new();
    s.insert_log(&ns(), &log);
    let mut owner = Owner::new_serving_unfenced(cfg(), ns(), US, replay_all(&log), Epoch(2), s.now);
    s.on(is_seg_put(2), landing(zombie, 2));

    s.submit(
        &mut owner,
        op_with_id(shared, vec![("z", put(b"z"))], vec![]),
        ClientTag(1),
    );
    s.submit(&mut owner, put_op(2, "q", b"q"), ClientTag(2));
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(
        s.acks,
        vec![(ClientTag(1), committed(2)), (ClientTag(2), committed(3))]
    );
    let s3 = seg_at(&s, 3);
    assert_eq!(
        s3.entries.iter().map(|e| e.op_id).collect::<Vec<_>>(),
        vec![oid(2)]
    );
}

#[test]
fn deadline_applies_to_submissions_queued_during_recovery() {
    let mut s = ScriptedStorage::new();
    let deadline = cfg().op_deadline_us;
    s.on(|r| is_list_of(r, &keys::ckpt_prefix(&ns())), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "load_checkpoint");
    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.now, Instant(deadline));
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);

    s.release_held();
    s.run(&mut owner);
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(owner.outcome(&oid(1)), Some(committed(1)));
    assert_eq!(s.acks.len(), 1, "never acked twice");
}

#[test]
fn deadline_unknown_is_not_followed_by_a_close_ack() {
    let (mut s, mut owner) = serving();
    let newer = rival_after_fence(&s, 2, ZOMBIE);
    s.on(
        is_seg_put(2),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.on(is_seg_get(2), Action::Hold);
    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);

    s.insert(log_key(2), newer.bytes);
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);
}

#[test]
fn our_token_with_other_bytes_closes_corrupt() {
    let (mut s, mut owner) = serving();
    s.on(
        is_seg_put(2),
        Action::Respond(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    // Slot 2 answers with a segment carrying our exact writer token but different content.
    s.on(is_seg_get(2), Action::Hold);
    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.run(&mut owner);
    let ours = decode_segment(&put_bodies(&s, 2)[0]).unwrap();
    let mut spec = SegSpec::puts(1, vec![(7, "other", b"other")]);
    spec.writer = US;
    let mut forged = build_next(&ns(), 2, 0, segment_hash(&s.objects[&log_key(1)]), &spec, 5);
    let mut seg = forged.segment.clone();
    seg.header.writer = ours.header.writer;
    forged.bytes = grovefs_core::encoding::encode_segment(&seg);
    s.insert(log_key(2), forged.bytes);
    s.release_held();
    s.run(&mut owner);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
}
