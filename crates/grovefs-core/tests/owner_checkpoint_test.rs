//! Owner checkpointer (S11): periodic `PutIfAbsent ckpt/<s>` off the commit path.
mod support;

use bytes::Bytes;
use grovefs_core::encoding::{decode_checkpoint, encode_checkpoint};
use grovefs_core::keys;
use grovefs_core::owner::{CloseReason, Owner};
use grovefs_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use grovefs_core::types::*;
use std::collections::BTreeMap;
use support::*;

fn cfg(every: u64) -> OwnerConfig {
    OwnerConfig {
        op_deadline_us: u64::MAX,
        checkpoint_every_segments: every,
        ..OwnerConfig::default()
    }
}

fn oid(n: u32) -> OpId {
    let mut id = [0xB0; 16];
    id[..4].copy_from_slice(&n.to_le_bytes());
    OpId(id)
}

fn put_op(n: u32, p: &str, content: &[u8]) -> Op {
    Op {
        op_id: oid(n),
        origin: "test".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(
            path(p),
            Update::Put {
                content: Bytes::copy_from_slice(content),
                metadata: Metadata::new(),
            },
        )]),
        reads: BTreeMap::new(),
    }
}

fn start(config: OwnerConfig) -> (ScriptedStorage, Owner) {
    let mut s = ScriptedStorage::new();
    let owner = s.start(config, &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    (s, owner)
}

/// Submits one op and runs until it is acked (one segment per call).
fn commit_one(s: &mut ScriptedStorage, owner: &mut Owner, n: u32) {
    s.submit(
        owner,
        put_op(n, "a", format!("v{n}").as_bytes()),
        ClientTag(n as u64),
    );
    s.run(owner);
}

fn ckpt_key(slot: u64) -> Key {
    keys::ckpt(&ns(), SegNo(slot))
}

fn is_ckpt_put(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains("/ckpt/"))
}

fn is_ckpt_get(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/ckpt/"))
}

fn ckpt_puts(s: &ScriptedStorage) -> usize {
    s.count_issued(is_ckpt_put)
}

fn put_resp(r: Result<PutOutcome, StorageError>) -> StorageResponse {
    StorageResponse::Put(r)
}

#[test]
fn checkpoint_written_after_1000_segments() {
    // The default is 1,000 segments; the override of 3 keeps the test small.
    assert_eq!(OwnerConfig::default().checkpoint_every_segments, 1_000);
    let (mut s, mut owner) = start(cfg(3));
    // Slot 1 is the fence; batches are slots 2, 3, 4.
    commit_one(&mut s, &mut owner, 1);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 0, "two segments are below the trigger");
    commit_one(&mut s, &mut owner, 3);
    assert_eq!(ckpt_puts(&s), 1);
    assert_eq!(s.closed, None);

    let bytes = s
        .objects
        .get(&ckpt_key(4))
        .expect("ckpt at the last segment");
    let ck = decode_checkpoint(bytes).expect("decodes");
    assert_eq!(ck, owner.index().to_checkpoint(&ns()));
    assert_eq!(*bytes, encode_checkpoint(&ck));
    assert_eq!(ck.segment, SegNo(4));
    assert_eq!(ck.epoch, Epoch(1));
    assert_eq!(ck.outcomes.len(), 3, "every op_id outcome is stored");

    // Counters were reset: the next two segments write nothing more.
    commit_one(&mut s, &mut owner, 4);
    commit_one(&mut s, &mut owner, 5);
    assert_eq!(ckpt_puts(&s), 1);
    commit_one(&mut s, &mut owner, 6);
    assert_eq!(ckpt_puts(&s), 2);
    assert!(s.objects.contains_key(&ckpt_key(7)));
}

#[test]
fn checkpoint_every_bytes_triggers() {
    let config = OwnerConfig {
        checkpoint_every_bytes: 1,
        ..cfg(1_000)
    };
    let (mut s, mut owner) = start(config);
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(ckpt_puts(&s), 1);
    assert!(s.objects.contains_key(&ckpt_key(2)));
}

#[test]
fn fence_and_replayed_segments_do_not_count() {
    // A previous owner's log of 5 segments: this owner committed none of them.
    let log = build_log(
        &ns(),
        &(0..5)
            .map(|i| SegSpec::puts(1, vec![(i as u8 + 1, "p", b"x")]))
            .collect::<Vec<_>>(),
    );
    let mut s = ScriptedStorage::new();
    s.insert_log(&ns(), &log);
    s.insert_epochs(&ns(), &[1]);
    let mut owner = s.start(cfg(3), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(ckpt_puts(&s), 0);
    commit_one(&mut s, &mut owner, 1);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 0);
    commit_one(&mut s, &mut owner, 3);
    assert_eq!(ckpt_puts(&s), 1);
}

#[test]
fn checkpoint_does_not_block_commit_in_flight() {
    let (mut s, mut owner) = start(cfg(1));
    s.on(is_ckpt_put, Action::Hold);
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(s.held_count(), 1, "the checkpoint put is outstanding");
    assert_eq!(s.acks.len(), 1);

    // Further commits proceed while the checkpoint is held, and start no second checkpoint.
    commit_one(&mut s, &mut owner, 2);
    commit_one(&mut s, &mut owner, 3);
    assert_eq!(s.acks.len(), 3, "segment puts were not delayed");
    assert!(s.objects.contains_key(&keys::log(&ns(), SegNo(4))));
    assert_eq!(ckpt_puts(&s), 1, "at most one checkpoint in flight");
    assert_eq!(s.closed, None);

    // Releasing it lands the (older) checkpoint; the next commit starts a new one.
    s.release_held();
    s.run(&mut owner);
    assert!(s.objects.contains_key(&ckpt_key(2)));
    commit_one(&mut s, &mut owner, 4);
    assert_eq!(ckpt_puts(&s), 2);
    assert!(s.objects.contains_key(&ckpt_key(5)));
}

#[test]
fn recovery_after_checkpoint_probes_only_tail() {
    let config = OwnerConfig {
        probe_window: 1,
        ..cfg(3)
    };
    let (mut s, mut owner) = start(config.clone());
    for n in 1..=4 {
        commit_one(&mut s, &mut owner, n);
    }
    // Segments 2..=5 committed; the checkpoint at slot 4 covers 1..=4.
    assert!(s.objects.contains_key(&ckpt_key(4)));
    let want = owner.index().clone();
    let first_run_issued = s.issued.len();

    let mut owner2 = s.start(config, &ns(), ZOMBIE);
    assert_eq!(owner2.phase_name(), "serving");
    assert_eq!(owner2.index().outcomes(), want.outcomes());
    let tail_gets: Vec<u64> = s.issued[first_run_issued..]
        .iter()
        .filter(|r| matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/")))
        .map(|r| match r {
            StorageRequest::Get { key, .. } => keys::parse_number(key).unwrap(),
            _ => unreachable!(),
        })
        .collect();
    // Slot 5 (the tail) and slot 6 (the end), nothing at or below the checkpoint.
    assert_eq!(tail_gets, vec![5, 6]);
    commit_one(&mut s, &mut owner2, 100);
    assert_eq!(s.closed, None);
}

#[test]
fn failed_checkpoint_retries_later() {
    let (mut s, mut owner) = start(cfg(2));
    s.on_times(is_ckpt_put, put_resp(Err(StorageError::Transient)), 1);
    commit_one(&mut s, &mut owner, 1);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 1);
    assert!(!s.objects.contains_key(&ckpt_key(3)));
    assert_eq!(s.closed, None);
    assert_eq!(owner.phase_name(), "serving");
    // Not a hot loop: nothing more was issued without a new trigger.
    assert_eq!(ckpt_puts(&s), 1);

    // The counters were kept, so the next segment retriggers, at the newer slot.
    commit_one(&mut s, &mut owner, 3);
    assert_eq!(ckpt_puts(&s), 2);
    assert!(s.objects.contains_key(&ckpt_key(4)));
    // Done: counters reset.
    commit_one(&mut s, &mut owner, 4);
    assert_eq!(ckpt_puts(&s), 2);
}

#[test]
fn permanent_failure_gives_up_without_closing() {
    let (mut s, mut owner) = start(cfg(1));
    s.on_times(
        is_ckpt_put,
        put_resp(Err(StorageError::Permanent("denied".into()))),
        1,
    );
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(s.closed, None);
    assert_eq!(owner.phase_name(), "serving");
    assert!(!s.objects.contains_key(&ckpt_key(2)));
    commit_one(&mut s, &mut owner, 2);
    assert!(s.objects.contains_key(&ckpt_key(3)));
    assert_eq!(s.acks.len(), 2);
}

#[test]
fn ambiguous_checkpoint_that_landed_is_done() {
    let (mut s, mut owner) = start(cfg(1));
    s.on(
        is_ckpt_put,
        Action::ApplyThen(put_resp(Err(StorageError::Ambiguous))),
    );
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(
        s.count_issued(is_ckpt_get),
        1,
        "ambiguity is settled by a Get"
    );
    assert!(s.objects.contains_key(&ckpt_key(2)));
    assert_eq!(ckpt_puts(&s), 1);
    assert_eq!(s.closed, None);
}

#[test]
fn ambiguous_checkpoint_that_did_not_land_retries_next_trigger() {
    let (mut s, mut owner) = start(cfg(2));
    s.on(
        is_ckpt_put,
        Action::Respond(put_resp(Err(StorageError::Ambiguous))),
    );
    commit_one(&mut s, &mut owner, 1);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(s.count_issued(is_ckpt_get), 1);
    assert_eq!(ckpt_puts(&s), 1, "no hot retry");
    commit_one(&mut s, &mut owner, 3);
    assert_eq!(ckpt_puts(&s), 2);
    assert!(s.objects.contains_key(&ckpt_key(4)));
}

#[test]
fn already_exists_is_done_only_if_the_bytes_are_ours() {
    // Foreign bytes at the key: not done, retried at the next trigger.
    let (mut s, mut owner) = start(cfg(1));
    s.insert(ckpt_key(2), Bytes::from_static(b"somebody else"));
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(s.count_issued(is_ckpt_get), 1);
    assert_eq!(
        s.objects[&ckpt_key(2)],
        Bytes::from_static(b"somebody else")
    );
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 2, "retried at the next trigger");
    assert!(s.objects.contains_key(&ckpt_key(3)));

    // Our own bytes (a lost reply to a put that landed): done, counters reset.
    let (mut s, mut owner) = start(cfg(2));
    s.on(
        is_ckpt_put,
        Action::ApplyThen(put_resp(Ok(PutOutcome::AlreadyExists))),
    );
    commit_one(&mut s, &mut owner, 1);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(s.count_issued(is_ckpt_get), 1);
    commit_one(&mut s, &mut owner, 3);
    assert_eq!(ckpt_puts(&s), 1, "counters were reset");
}

#[test]
fn failed_verification_get_retries_at_next_trigger() {
    let (mut s, mut owner) = start(cfg(1));
    s.on(
        is_ckpt_put,
        Action::Respond(put_resp(Err(StorageError::Ambiguous))),
    );
    s.on(
        is_ckpt_get,
        Action::Respond(StorageResponse::Get(Err(StorageError::Transient))),
    );
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(s.count_issued(is_ckpt_get), 1, "not retried in a loop");
    assert_eq!(s.closed, None);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 2);
    assert!(s.objects.contains_key(&ckpt_key(3)));
}

#[test]
fn checkpoint_in_flight_is_dropped_when_the_owner_closes() {
    let (mut s, mut owner) = start(cfg(1));
    s.on(is_ckpt_put, Action::Hold);
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(s.held_count(), 1);

    // A higher epoch takes slot 3: the next batch fences us.
    let rival = build_next(
        &ns(),
        3,
        0,
        [0; 32],
        &SegSpec::puts(9, vec![(1, "z", b"z")]),
        99,
    );
    let k = keys::log(&ns(), SegNo(3));
    s.on(
        move |r| is_put_to(r, &k),
        Action::Before(Box::new(move |objs| {
            objs.insert(keys::log(&ns(), SegNo(3)), rival.bytes.clone());
        })),
    );
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(s.closed, Some(CloseReason::Fenced));

    let acks_before = s.acks.len();
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.acks.len(), acks_before);
    assert_eq!(s.count_issued(is_ckpt_get), 0);
    assert_eq!(ckpt_puts(&s), 1);
}
