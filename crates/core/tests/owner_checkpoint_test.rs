//! Owner checkpointer (S11): periodic `PutIfAbsent ckpt/<s>` off the commit path.
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::{decode_checkpoint, encode_checkpoint};
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Owner};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::BTreeMap;
use support::*;

fn cfg(every: u64) -> OwnerConfig {
    OwnerConfig {
        op_deadline_us: u64::MAX,
        checkpoint_every_segments: every,
        ..OwnerConfig::default()
    }
}

/// A fresh owner's own fence segment counts toward the interval, so `cfgf(n)` checkpoints after
/// `n` batches.
fn cfgf(every: u64) -> OwnerConfig {
    cfg(every + 1)
}

fn oid(n: u32) -> OpId {
    let mut id = [0xB0; 10];
    id[..4].copy_from_slice(&n.to_le_bytes());
    OpId::new(0, id)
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
    let (mut s, mut owner) = start(cfgf(3));
    // Slot 1 is the fence (it counts); batches are slots 2, 3, 4.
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
    // The fence counted toward the first (4 segments), so the next needs 4 more batches.
    for n in 4..=6 {
        commit_one(&mut s, &mut owner, n);
    }
    assert_eq!(ckpt_puts(&s), 1);
    commit_one(&mut s, &mut owner, 7);
    assert_eq!(ckpt_puts(&s), 2);
    assert!(s.objects.contains_key(&ckpt_key(8)));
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
fn a_replayed_tail_above_the_interval_checkpoints_on_the_first_commit() {
    // A previous owner's log of 5 segments, never checkpointed: with ours (the fence) the tail
    // is 6, above the interval of 3, so the first commit writes a checkpoint.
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
    assert_eq!(ckpt_puts(&s), 0, "nothing is committed yet");
    commit_one(&mut s, &mut owner, 1);
    assert_eq!(ckpt_puts(&s), 1);
    assert!(s.objects.contains_key(&ckpt_key(7)), "fence is 6, batch 7");
    // Counters were reset by what the checkpoint covered.
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 1);
}

#[test]
fn replay_counts_only_the_tail_after_a_loaded_checkpoint() {
    let (mut s, mut owner) = start(cfgf(3));
    for n in 1..=3 {
        commit_one(&mut s, &mut owner, n);
    }
    assert_eq!(ckpt_puts(&s), 1);
    // A new owner replays nothing below the checkpoint: its tail is just its own fence.
    let mut owner2 = s.start(cfgf(3), &ns(), ZOMBIE);
    commit_one(&mut s, &mut owner2, 10);
    commit_one(&mut s, &mut owner2, 11);
    assert_eq!(ckpt_puts(&s), 1, "tail of 3 is below the interval of 4");
    commit_one(&mut s, &mut owner2, 12);
    assert_eq!(ckpt_puts(&s), 2);
}

#[test]
fn failed_checkpoint_retries_later() {
    let (mut s, mut owner) = start(cfgf(2));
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
    let (mut s, mut owner) = start(cfgf(1));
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
    let (mut s, mut owner) = start(cfgf(1));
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
    let (mut s, mut owner) = start(cfgf(2));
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
    let (mut s, mut owner) = start(cfgf(1));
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
    let (mut s, mut owner) = start(cfgf(2));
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
    let (mut s, mut owner) = start(cfgf(1));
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
    let (mut s, mut owner) = start(cfgf(1));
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

#[test]
fn replayed_tail_counts_toward_the_next_checkpoint() {
    // Interval 5; the first owner lives for 3 segments (fence + 2 batches) and never reaches it.
    let (mut s, mut owner) = start(cfg(5));
    commit_one(&mut s, &mut owner, 1);
    commit_one(&mut s, &mut owner, 2);
    assert_eq!(ckpt_puts(&s), 0);

    // The second owner replays 1..=3 and writes its fence at slot 4: the tail is already 4.
    let mut owner2 = s.start(cfg(5), &ns(), ZOMBIE);
    assert_eq!(owner2.phase_name(), "serving");
    assert_eq!(ckpt_puts(&s), 0, "4 segments are below the interval");
    // Its first commit (slot 5) brings the tail to the interval.
    commit_one(&mut s, &mut owner2, 3);
    assert_eq!(ckpt_puts(&s), 1);
    assert!(s.objects.contains_key(&ckpt_key(5)));
}

#[test]
fn short_lived_owners_keep_the_tail_bounded() {
    let every = 5u64;
    let mut s = ScriptedStorage::new();
    let mut max_tail_gets = 0usize;
    for i in 0..12u32 {
        let before = s.issued.len();
        let mut id = [0xC0; 16];
        id[..4].copy_from_slice(&i.to_le_bytes());
        let mut owner = s.start(
            OwnerConfig {
                probe_window: 1,
                ..cfg(every)
            },
            &ns(),
            InstanceId(id),
        );
        assert_eq!(owner.phase_name(), "serving");
        let tail_gets = s.issued[before..]
            .iter()
            .filter(
                |r| matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/")),
            )
            .count();
        max_tail_gets = max_tail_gets.max(tail_gets);
        // One batch per owner: each lives for 2 segments, far fewer than the interval.
        commit_one(&mut s, &mut owner, i);
        assert_eq!(s.closed, None);
    }
    assert!(
        s.objects.keys().any(|k| k.as_str().contains("/ckpt/")),
        "a checkpoint must exist"
    );
    // Tail replay plus the end-of-log probe: bounded by the interval, not by the log length.
    assert!(
        max_tail_gets as u64 <= every + 3,
        "cold start fetched {max_tail_gets} log objects"
    );
}

#[test]
fn checkpoint_does_not_block_commit_in_flight() {
    let (mut s, mut owner) = start(cfgf(1));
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

/// The byte trigger counts the whole uncheckpointed tail: the segments a new owner replayed, its
/// fence and its commits, and fires once the total reaches `checkpoint_every_bytes` exactly.
#[test]
fn byte_trigger_counts_the_replayed_tail_and_fires_at_the_exact_total() {
    // Two owners: the first writes its fence and two batches (slots 1-3), the second replays
    // them, writes its fence (slot 4) and commits one batch (slot 5).
    let scenario = |every_bytes: u64| {
        let config = OwnerConfig {
            checkpoint_every_bytes: every_bytes,
            ..cfg(1_000)
        };
        let (mut s, mut owner) = start(config.clone());
        commit_one(&mut s, &mut owner, 1);
        commit_one(&mut s, &mut owner, 2);
        let mut owner2 = s.start(config, &ns(), ZOMBIE);
        commit_one(&mut s, &mut owner2, 3);
        assert_eq!(s.closed, None);
        s
    };
    let s = scenario(u64::MAX);
    assert_eq!(ckpt_puts(&s), 0);
    let tail: u64 = (1..=5)
        .map(|slot| s.objects[&keys::log(&ns(), SegNo(slot))].len() as u64)
        .sum();

    let s = scenario(tail + 1);
    assert_eq!(ckpt_puts(&s), 0, "one byte short of the trigger");
    let s = scenario(tail);
    assert_eq!(ckpt_puts(&s), 1);
    assert!(s.objects.contains_key(&ckpt_key(5)));
}
