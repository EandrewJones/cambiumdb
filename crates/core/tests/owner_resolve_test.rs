//! Owner slot rule, backoff and op deadlines, S9-S10: resolving a segment put that was not
//! answered `Created` (spec section 5.5, the slot-rule table and "Deadlines").
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::{decode_segment, segment_hash};
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Input, Output, Owner, StateMachine};
use cambiumdb_core::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::BTreeMap;
use support::*;

const MS: u64 = 1_000;
const WINDOW: u64 = 10 * MS;

fn cfg() -> OwnerConfig {
    OwnerConfig {
        window_us: WINDOW,
        ..OwnerConfig::default()
    }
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
    let mut id = [0xA0; 10];
    id[..4].copy_from_slice(&n.to_le_bytes());
    OpId::new(0, id)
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

fn log_key(slot: u64) -> cambiumdb_core::storage::Key {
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
fn lower_epoch_at_batch_slot_while_serving_closes_corrupt() {
    // A predecessor (epoch 1) wrote slot 1; we serve under epoch 2 as if our fence were slot 1.
    // Epoch 1 at a batch slot is never absorbed while serving: it closes Corrupt, the in-flight
    // op is acked Unknown (its put was issued), the building op NotCommitted, and nothing is put
    // at the next slot.
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let mut s = ScriptedStorage::new();
    s.insert_log(&ns(), &log);
    let config = OwnerConfig {
        max_batch_ops: 1,
        ..no_deadline()
    };
    let mut owner = Owner::new_serving(config, ns(), US, replay_all(&log), Epoch(2), s.now);
    let zombie = build_next(
        &ns(),
        2,
        1,
        log[0].hash,
        &SegSpec::puts(1, vec![(9, "z", b"z")]),
        2,
    );
    s.on(is_seg_put(2), Action::Hold);
    s.on(is_seg_put(2), landing(zombie.clone(), 2));

    s.submit(&mut owner, put_op(1, "x", b"x"), ClientTag(1)); // in flight
    s.submit(&mut owner, put_op(2, "y", b"y"), ClientTag(2)); // building
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    s.release_held();
    s.run(&mut owner);

    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), Outcome::Unknown),
            (ClientTag(2), Outcome::NotCommitted),
        ]
    );
    assert_eq!(s.objects[&log_key(2)], zombie.bytes);
    assert_eq!(owner.index().last_segment(), SegNo(1), "not replayed");
    assert_eq!(s.count_issued(is_seg_put(3)), 0);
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

/// `outs` without the successor check (the Get of `epoch/<next>` a batch's freeze may send
/// beside its put), which must be among them exactly once.
fn without_check(outs: Vec<Output>, next: Epoch) -> Vec<Output> {
    let k = keys::epoch(&ns(), next);
    let (checks, rest): (Vec<Output>, Vec<Output>) = outs
        .into_iter()
        .partition(|o| matches!(o, Output::Storage { request, .. } if is_get_of(request, &k)));
    assert_eq!(checks.len(), 1, "one successor check: {checks:?}");
    rest
}

#[test]
fn stale_created_for_superseded_put_is_dropped() {
    // Put r1 is answered Ambiguous, the slot reads None, and the identical bytes are re-put as
    // r3. A late duplicate `Created` for r1, and a duplicate of the slot read r2, are dropped by
    // ReqId: no ack, no close, nothing applied. Only r3's `Created` commits.
    let mut owner = Owner::new_serving(
        no_deadline(),
        ns(),
        US,
        cambiumdb_core::index::Index::empty(),
        Epoch(1),
        Instant(0),
    );
    let outs = step(
        &mut owner,
        Input::Submit {
            op: put_op(1, "q", b"x"),
            tag: ClientTag(1),
        },
        0,
    );
    assert_eq!(outs, vec![Output::WakeAt(Instant(WINDOW))]);
    let (r1, put1) = only_storage(&without_check(
        step(&mut owner, Input::Tick, WINDOW),
        Epoch(2),
    ));
    assert!(is_put_to(&put1, &log_key(1)));
    let (r2, get) = only_storage(&step(
        &mut owner,
        Input::Storage {
            req: r1,
            resp: StorageResponse::Put(Err(StorageError::Ambiguous)),
        },
        WINDOW,
    ));
    assert!(is_get_of(&get, &log_key(1)));
    let outs = step(
        &mut owner,
        Input::Storage {
            req: r2,
            resp: StorageResponse::Get(Ok(None)),
        },
        WINDOW,
    );
    assert_eq!(outs, vec![Output::WakeAt(Instant(WINDOW + 10 * MS))]);
    let (r3, put3) = only_storage(&step(&mut owner, Input::Tick, WINDOW + 10 * MS));
    assert_eq!(put3, put1, "identical re-put");
    assert_ne!(r3, r1);

    let stale = [
        (r1, StorageResponse::Put(Ok(PutOutcome::Created))),
        (
            r2,
            StorageResponse::Get(Ok(Some(Bytes::from_static(b"garbage")))),
        ),
    ];
    for (req, resp) in stale {
        let outs = step(&mut owner, Input::Storage { req, resp }, WINDOW + 10 * MS);
        assert!(outs.is_empty(), "{outs:?}");
        assert_eq!(owner.phase_name(), "serving");
        assert_eq!(owner.index().last_segment(), SegNo(0));
    }

    let outs = step(
        &mut owner,
        Input::Storage {
            req: r3,
            resp: StorageResponse::Put(Ok(PutOutcome::Created)),
        },
        WINDOW + 10 * MS,
    );
    let StorageRequest::PutIfAbsent { bytes, .. } = put3 else {
        panic!("a put: {put3:?}");
    };
    assert_eq!(
        outs,
        vec![
            Output::Ack {
                tag: ClientTag(1),
                outcome: committed(1)
            },
            Output::Committed {
                segment: SegNo(1),
                bytes
            }
        ]
    );
    assert_eq!(owner.index().last_segment(), SegNo(1));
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
    forged.bytes = cambiumdb_core::encoding::encode_segment(&seg);
    s.insert(log_key(2), forged.bytes);
    s.release_held();
    s.run(&mut owner);
    assert!(
        matches!(s.closed, Some(CloseReason::Corrupt(_))),
        "{:?}",
        s.closed
    );
}

#[test]
fn wall_clock_before_a_tick_does_not_double_the_wake() {
    // The driver sends `WallClock` before each `Tick`. The `WallClock` fires the due window and
    // re-arms for the op deadline; the `Tick` that follows must not arm it a second time, or
    // every tick would schedule two more and the timer queue would grow without bound.
    let mut owner = Owner::new_serving(
        cfg(),
        ns(),
        US,
        cambiumdb_core::index::Index::empty(),
        Epoch(1),
        Instant(0),
    );
    let outs = step(
        &mut owner,
        Input::Submit {
            op: put_op(1, "q", b"x"),
            tag: ClientTag(1),
        },
        0,
    );
    assert_eq!(outs, vec![Output::WakeAt(Instant(WINDOW))]);
    let mut wakes = Vec::new();
    for input in [Input::WallClock { unix_ms: 1 }, Input::Tick] {
        for out in step(&mut owner, input, WINDOW) {
            if let Output::WakeAt(t) = out {
                wakes.push(t);
            }
        }
    }
    let mut unique = wakes.clone();
    unique.dedup();
    assert_eq!(wakes, unique, "the same wake emitted twice: {wakes:?}");
}
