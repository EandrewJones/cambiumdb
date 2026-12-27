//! The successor check (fence-chase spec, "Check" and "Responses"): a serving owner GETs
//! `epoch/<e+1>` with every Nth batch it freezes, holds the next freeze until the check
//! answers, and once it sees a claim freezes nothing more and closes `Fenced` (T30) after its
//! in-flight batch settles through the slot rule.
//!
//! Every test serves under epoch 2 after a predecessor's segment at slot 1, so batch `b`
//! (counted from 1) is put at slot `b + 1`, and the successor's claim is `epoch/3`.
mod support;

use bytes::Bytes;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Owner, StateMachine};
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use support::*;

const WINDOW: u64 = 10_000;

/// One op per batch (each submit freezes at once when nothing is in flight), no deadlines, and
/// a check every `n` batches.
fn cfg(n: u32) -> OwnerConfig {
    OwnerConfig {
        window_us: WINDOW,
        max_batch_ops: 1,
        op_deadline_us: u64::MAX,
        epoch_check_every: NonZeroU32::new(n).unwrap(),
        ..OwnerConfig::default()
    }
}

/// An owner serving under epoch 2 after the predecessor's slot 1.
fn serving_with(config: OwnerConfig) -> (ScriptedStorage, Owner) {
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    let mut s = ScriptedStorage::new();
    s.insert_epochs(&ns(), &[1, 2]);
    s.insert_log(&ns(), &log);
    let owner = Owner::new_serving(config, ns(), US, replay_all(&log), Epoch(2), s.now);
    (s, owner)
}

fn serving(n: u32) -> (ScriptedStorage, Owner) {
    serving_with(cfg(n))
}

fn oid(n: u32) -> OpId {
    let mut id = [0xB0; 10];
    id[..4].copy_from_slice(&n.to_le_bytes());
    OpId::new(0, id)
}

fn put_op(n: u32, content: &[u8]) -> Op {
    Op {
        op_id: oid(n),
        origin: "test".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(
            path(&format!("p{n}")),
            Update::Put {
                content: Bytes::copy_from_slice(content),
                metadata: Metadata::new(),
            },
        )]),
        reads: BTreeMap::new(),
    }
}

/// Our `n`th op's outcome: the predecessor's slot 1 holds seq 1, so ours start at 2.
fn committed(n: u64) -> Outcome {
    Outcome::Committed { seq: Seq(n + 1) }
}

fn claim_key() -> Key {
    keys::epoch(&ns(), Epoch(3))
}

/// The successor's claim record.
fn claim() -> Bytes {
    epoch_record(3, false)
}

fn is_check(r: &StorageRequest) -> bool {
    is_get_of(r, &claim_key())
}

fn log_key(slot: u64) -> Key {
    keys::log(&ns(), SegNo(slot))
}

fn is_seg_put(slot: u64) -> impl Fn(&StorageRequest) -> bool + 'static {
    let k = log_key(slot);
    move |r| is_put_to(r, &k)
}

fn is_any_seg_put(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains("/log/"))
}

fn is_blob_put(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains("/blob/"))
}

/// For each check issued, the slot of the next segment put issued after it.
fn slots_after_checks(s: &ScriptedStorage) -> Vec<u64> {
    let mut out = Vec::new();
    let mut waiting = false;
    for r in &s.issued {
        if is_check(r) {
            assert!(!waiting, "two checks with no segment put between them");
            waiting = true;
        } else if let StorageRequest::PutIfAbsent { key, .. } = r {
            if waiting && key.as_str().contains("/log/") {
                out.push(keys::parse_number(key).expect("log key"));
                waiting = false;
            }
        }
    }
    out
}

/// A higher-epoch (3) fence at slot 2, as the successor would put it.
fn successor_fence_at_2() -> Built {
    let log = build_log(&ns(), &[SegSpec::puts(1, vec![(1, "a", b"1")])]);
    build_next(&ns(), 2, 1, log[0].hash, &SegSpec::puts(3, vec![]), 3)
}

fn insert_before(key: Key, bytes: Bytes) -> Action {
    Action::Before(Box::new(move |objs| {
        objs.insert(key, bytes);
    }))
}

#[cfg(feature = "coverage")]
fn count(owner: &Owner, t: cambiumdb_core::coverage::Transition) -> u64 {
    owner
        .coverage()
        .count(cambiumdb_core::coverage::Item::Transition(t))
}

#[test]
fn check_sent_every_nth_batch() {
    let (mut s, mut owner) = serving(4);
    for n in 1..=9 {
        s.submit(&mut owner, put_op(n, b"x"), ClientTag(n.into()));
        s.run(&mut owner);
    }
    assert_eq!(s.closed, None);
    assert_eq!(owner.phase_name(), "serving");
    let acks: Vec<(ClientTag, Outcome)> =
        (1..=9u64).map(|n| (ClientTag(n), committed(n))).collect();
    assert_eq!(s.acks, acks);
    assert_eq!(s.count_issued(is_check), 3);
    // Batches 1, 5 and 9 go to slots 2, 6 and 10.
    assert_eq!(slots_after_checks(&s), vec![2, 6, 10]);
    assert_eq!(owner.fence_absorbs(), 0);
}

#[test]
fn next_batch_waits_for_the_check() {
    let (mut s, mut owner) = serving(1);
    s.on(is_check, Action::Hold);
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(
        s.acks,
        vec![(ClientTag(1), committed(1))],
        "put answered first"
    );
    assert_eq!(s.held_count(), 1, "the check is still out");

    s.submit(&mut owner, put_op(2, b"y"), ClientTag(2));
    s.run(&mut owner);
    // Op 3 does not fit the full building batch: it waits too, rather than freezing it.
    s.submit(&mut owner, put_op(3, b"z"), ClientTag(3));
    s.run(&mut owner);
    assert_eq!(
        s.count_issued(is_any_seg_put),
        1,
        "nothing frozen while the check is out"
    );
    assert_eq!(s.acks.len(), 1);

    s.release_held();
    s.run(&mut owner);
    assert_eq!(
        s.count_issued(is_seg_put(3)),
        1,
        "frozen once the check answered None"
    );
    assert_eq!(s.count_issued(is_seg_put(4)), 1);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), committed(2)),
            (ClientTag(3), committed(3))
        ]
    );
    assert_eq!(s.closed, None);
}

#[test]
fn claim_with_nothing_in_flight_closes_fenced() {
    let (mut s, mut owner) = serving(1);
    s.on(is_check, Action::Hold);
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    s.submit(&mut owner, put_op(2, b"y"), ClientTag(2)); // building, held by the gate
    s.run(&mut owner);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);

    s.insert(claim_key(), claim());
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(owner.phase_name(), "closed");
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), Outcome::NotCommitted)
        ]
    );
    assert_eq!(s.count_issued(is_seg_put(3)), 0);
    #[cfg(feature = "coverage")]
    assert_eq!(count(&owner, cambiumdb_core::coverage::Transition::T30), 1);
}

#[test]
fn inflight_batch_that_lands_commits_then_fenced() {
    let (mut s, mut owner) = serving(1);
    s.insert(claim_key(), claim());
    s.on(is_seg_put(2), Action::Hold);
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.closed, None, "waits for the in-flight put");
    s.submit(&mut owner, put_op(2, b"y"), ClientTag(2));
    s.run(&mut owner);
    assert_eq!(s.acks, vec![]);

    s.release_held();
    s.run(&mut owner);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), Outcome::NotCommitted)
        ]
    );
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(s.committed.len(), 1);
    assert_eq!(s.committed[0].0, SegNo(2));
    assert_eq!(owner.outcome(&oid(1)), Some(committed(1)));
    assert_eq!(s.count_issued(is_any_seg_put), 1, "no further log/ put");
    #[cfg(feature = "coverage")]
    assert_eq!(count(&owner, cambiumdb_core::coverage::Transition::T30), 1);
}

#[test]
fn inflight_ambiguous_then_ours_commits_then_fenced() {
    let (mut s, mut owner) = serving(1);
    s.insert(claim_key(), claim());
    s.on(
        is_seg_put(2),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(
        s.count_issued(|r| is_get_of(r, &log_key(2))),
        1,
        "slot rule ran"
    );
    assert_eq!(s.count_issued(is_any_seg_put), 1);
    #[cfg(feature = "coverage")]
    {
        use cambiumdb_core::coverage::Transition::{T20, T30};
        assert_eq!(count(&owner, T20), 1);
        assert_eq!(count(&owner, T30), 1);
        assert_eq!(owner.coverage().pair(T20, T30), 1);
    }
}

#[test]
fn inflight_losing_slot_acks_not_committed() {
    let (mut s, mut owner) = serving(1);
    s.insert(claim_key(), claim());
    let fence = successor_fence_at_2();
    s.on(
        is_seg_put(2),
        insert_before(log_key(2), fence.bytes.clone()),
    );
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::NotCommitted)]);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(s.objects[&log_key(2)], fence.bytes);
    assert!(s.committed.is_empty());
    #[cfg(feature = "coverage")]
    {
        use cambiumdb_core::coverage::Transition::{T23, T30};
        assert_eq!(count(&owner, T23), 1);
        assert_eq!(count(&owner, T30), 0);
    }
}

#[test]
fn claim_while_blobs_pending_never_puts_segment() {
    let (mut s, mut owner) = serving(1);
    s.insert(claim_key(), claim());
    s.on(is_blob_put, Action::Hold);
    let big = vec![7u8; OwnerConfig::default().inline_threshold as usize + 1];
    s.submit(&mut owner, put_op(1, &big), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::NotCommitted)]);

    // The blob put answers after the close: ignored.
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.count_issued(is_any_seg_put), 0, "segment never put");
    assert_eq!(s.acks.len(), 1);
}

#[test]
fn failed_check_releases_gate() {
    let (mut s, mut owner) = serving(2);
    s.on(
        is_check,
        Action::Respond(StorageResponse::Get(Err(StorageError::Transient))),
    );
    s.on(
        is_check,
        Action::Respond(StorageResponse::Get(Err(StorageError::Ambiguous))),
    );
    for n in 1..=5 {
        s.submit(&mut owner, put_op(n, b"x"), ClientTag(n.into()));
        s.run(&mut owner);
    }
    assert_eq!(s.closed, None);
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(s.acks.len(), 5);
    assert!(s
        .acks
        .iter()
        .all(|(_, o)| matches!(o, Outcome::Committed { .. })));
    // No re-sent check: one with batches 1, 3 and 5 only.
    assert_eq!(s.count_issued(is_check), 3);
    assert_eq!(slots_after_checks(&s), vec![2, 4, 6]);
}

#[test]
fn permanent_check_closes_storage_permanent() {
    let (mut s, mut owner) = serving(1);
    s.on(
        is_check,
        Action::Respond(StorageResponse::Get(Err(StorageError::Permanent(
            "denied".into(),
        )))),
    );
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(
        s.closed,
        Some(CloseReason::StoragePermanent("denied".into()))
    );
    // The check is answered before the batch's put, which may still land: `Unknown`.
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::Unknown)]);
}

#[test]
fn wrong_kind_check_answer_closes_mismatched() {
    let (mut s, mut owner) = serving(1);
    s.on(
        is_check,
        Action::Respond(StorageResponse::Put(Ok(
            cambiumdb_core::storage::PutOutcome::Created,
        ))),
    );
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(
        s.closed,
        Some(CloseReason::StoragePermanent(
            "response kind does not match request".into()
        ))
    );
}

#[test]
fn undecodable_claim_is_fenced_not_corrupt() {
    let (mut s, mut owner) = serving(1);
    s.insert(claim_key(), Bytes::from_static(b"junk"));
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
}

#[test]
fn late_check_answer_after_close_is_ignored() {
    let (mut s, mut owner) = serving(1);
    s.on(is_check, Action::Hold);
    let fence = successor_fence_at_2();
    s.on(is_seg_put(2), insert_before(log_key(2), fence.bytes));
    s.submit(&mut owner, put_op(1, b"x"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(
        s.closed,
        Some(CloseReason::Fenced),
        "closed by the slot rule"
    );
    assert_eq!(s.held_count(), 1);
    let (issued, acks) = (s.issued.len(), s.acks.clone());

    s.insert(claim_key(), claim());
    s.release_held();
    s.run(&mut owner); // `ScriptedStorage` panics on a second `Closed`.
    assert_eq!(s.closed, Some(CloseReason::Fenced));
    assert_eq!(s.issued.len(), issued);
    assert_eq!(s.acks, acks);
    assert_eq!(owner.poll(), None);
    #[cfg(feature = "coverage")]
    assert_eq!(count(&owner, cambiumdb_core::coverage::Transition::T30), 0);
}

/// Serves `n` batches, then a successor claims `epoch/3` the moment the next batch's put is
/// executed, just after that batch's own check read nothing: the worst case. Submits keep
/// coming and every put lands. Returns how many segments landed from the claim on, and the
/// close, if any.
fn chase(n: u32) -> (usize, Option<CloseReason>) {
    let (mut s, mut owner) = serving(n);
    let k = n + 1; // a batch that carries a check
    let claim_slot = u64::from(k) + 1;
    s.on(is_seg_put(claim_slot), insert_before(claim_key(), claim()));
    for i in 1..=(3 * n + 4) {
        s.submit(&mut owner, put_op(i, b"x"), ClientTag(i.into()));
        s.run(&mut owner);
    }
    assert!(s.objects.contains_key(&claim_key()), "the claim was made");
    let landed = s
        .committed
        .iter()
        .filter(|(slot, _)| slot.0 >= claim_slot)
        .count();
    (landed, s.closed.clone())
}

#[test]
fn chase_bound_n_plus_one() {
    for n in [1, 4, 16] {
        let (landed, closed) = chase(n);
        assert_eq!(closed, Some(CloseReason::Fenced), "N = {n}");
        assert!(landed <= n as usize + 1, "N = {n}: {landed} landed");
        assert_eq!(landed, n as usize + 1, "N = {n}: the worst case is reached");
    }
}

#[cfg(feature = "mutation-testing")]
#[test]
fn skip_successor_close_is_caught() {
    use cambiumdb_core::mutation::{self, Mutation};
    mutation::set(Some(Mutation::SkipSuccessorClose));
    let (landed, closed) = chase(1);
    mutation::set(None);
    assert!(landed > 2, "{landed} landed");
    assert_eq!(closed, None);
}
