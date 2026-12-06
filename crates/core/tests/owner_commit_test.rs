//! Owner serving, S5-S8: group commit, immediate validation, blobs, segment commit, acks and
//! exactly-once delivery.
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::{decode_segment, segment_hash};
use cambiumdb_core::index::fetch_for;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Input, Owner, StateMachine};
use cambiumdb_core::storage::{PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use support::*;

const WINDOW: u64 = 10_000;

/// No op deadline: these tests hold requests across long simulated time, and deadlines (with
/// their wake-ups) are covered by `owner_resolve_test`.
fn cfg() -> OwnerConfig {
    OwnerConfig {
        window_us: WINDOW,
        op_deadline_us: u64::MAX,
        ..OwnerConfig::default()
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

/// An op that writes each `(path, update)` and requires each `(path, requirement)`.
fn op(n: u32, updates: Vec<(&str, Update)>, reqs: Vec<(&str, Requirement)>) -> Op {
    Op {
        op_id: oid(n),
        origin: "test".into(),
        requirements: reqs.into_iter().map(|(p, r)| (path(p), r)).collect(),
        updates: updates.into_iter().map(|(p, u)| (path(p), u)).collect(),
        reads: BTreeMap::new(),
    }
}

fn put_op(n: u32, p: &str, content: &[u8]) -> Op {
    op(n, vec![(p, put(content))], vec![])
}

/// Recovers a fresh namespace: epoch 1, fence at slot 1. Batches start at slot 2.
fn serving() -> (ScriptedStorage, Owner) {
    let mut s = ScriptedStorage::new();
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    (s, owner)
}

fn serving_with(config: OwnerConfig) -> (ScriptedStorage, Owner) {
    let mut s = ScriptedStorage::new();
    let owner = s.start(config, &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    (s, owner)
}

fn seg_at(s: &ScriptedStorage, slot: u64) -> Segment {
    let b = s
        .objects
        .get(&keys::log(&ns(), SegNo(slot)))
        .unwrap_or_else(|| panic!("no segment at slot {slot}"));
    decode_segment(b).expect("segment decodes")
}

fn log_key(slot: u64) -> cambiumdb_core::storage::Key {
    keys::log(&ns(), SegNo(slot))
}

fn segment_puts_issued(s: &ScriptedStorage, slot: u64) -> usize {
    let k = log_key(slot);
    s.count_issued(|r| is_put_to(r, &k))
}

fn committed(seq: u64) -> Outcome {
    Outcome::Committed { seq: Seq(seq) }
}

fn sha(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}

/// Reads the bytes an index entry points at, out of the scripted store.
fn read_entry(s: &ScriptedStorage, owner: &Owner, p: &str) -> Bytes {
    let e = owner.index().get(&path(p)).expect("entry");
    let (key, range) = fetch_for(&ns(), e).expect("not a tombstone");
    let obj = s.objects.get(&key).expect("object exists");
    match range {
        None => obj.clone(),
        Some(r) => obj.slice(r.start as usize..r.end as usize),
    }
}

#[test]
fn single_op_commits_after_window_with_seq_1() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"hello"), ClientTag(1));
    assert_eq!(
        segment_puts_issued(&s, 2),
        0,
        "nothing is put before the window"
    );
    assert!(s.acks.is_empty());
    assert_eq!(
        s.wakes.last(),
        Some(&Instant(WINDOW)),
        "the first op arms the window"
    );

    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    assert_eq!(s.now, Instant(WINDOW));

    let seg = seg_at(&s, 2);
    let h = &seg.header;
    assert_eq!(h.segment, SegNo(2));
    assert_eq!(h.epoch, Epoch(1));
    assert_eq!(h.writer.instance, US);
    assert_eq!((h.first_seq, h.last_seq), (Seq(1), Seq(1)));
    assert_eq!(h.prev_hash, segment_hash(&s.objects[&log_key(1)]));
    assert_eq!(seg.entries.len(), 1);
    assert_eq!(seg.entries[0].op_id, oid(1));
    assert_eq!(seg.entries[0].status, LogStatus::Committed { seq: Seq(1) });

    let idx = owner.index();
    assert_eq!(idx.last_seq(), Seq(1));
    assert_eq!(idx.last_segment(), SegNo(2));
    assert_eq!(idx.last_hash(), segment_hash(&s.objects[&log_key(2)]));
    assert_eq!(idx.version(&path("a")), Seq(1));
    assert_eq!(read_entry(&s, &owner, "a"), Bytes::from_static(b"hello"));
    assert!(!s.objects.contains_key(&log_key(3)));
}

#[test]
fn three_ops_in_window_share_one_segment() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.now = Instant(3_000);
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2));
    s.now = Instant(6_000);
    s.submit(&mut owner, put_op(3, "a", b"3"), ClientTag(3));
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(segment_puts_issued(&s, 2), 1);
    assert_eq!(segment_puts_issued(&s, 3), 0);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), committed(2)),
            (ClientTag(3), committed(3)),
        ]
    );
    let seg = seg_at(&s, 2);
    assert_eq!(
        (seg.header.first_seq, seg.header.last_seq),
        (Seq(1), Seq(3))
    );
    assert_eq!(seg.entries.len(), 3);
    assert_eq!(owner.index().version(&path("a")), Seq(3));
    assert_eq!(owner.index().version(&path("b")), Seq(2));
    assert_eq!(read_entry(&s, &owner, "a"), Bytes::from_static(b"3"));
    assert_eq!(read_entry(&s, &owner, "b"), Bytes::from_static(b"2"));
}

/// A submission is admitted before the window is checked: an op that arrives after the window
/// passed, but before the wake-up for it, still joins the batch, which then closes at once.
#[test]
fn op_arriving_past_the_window_before_its_wake_joins_the_batch() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.now = Instant(WINDOW + 1);
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2));
    assert_eq!(segment_puts_issued(&s, 2), 1, "the batch closed on arrival");
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(
        s.acks,
        vec![(ClientTag(1), committed(1)), (ClientTag(2), committed(2))]
    );
    assert_eq!(seg_at(&s, 2).entries.len(), 2);
    assert!(!s.objects.contains_key(&log_key(3)));
}

#[test]
fn cap_closes_batch_early_at_10000_ops() {
    let (mut s, mut owner) = serving();
    for n in 1..=10_000u32 {
        s.submit(&mut owner, put_op(n, "a", b"x"), ClientTag(u64::from(n)));
    }
    assert_eq!(s.now, Instant(0));
    assert_eq!(
        segment_puts_issued(&s, 2),
        1,
        "the 10,000th op closes the batch without waiting for the window"
    );
    s.submit(&mut owner, put_op(10_001, "a", b"y"), ClientTag(10_001));
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    let first = seg_at(&s, 2);
    assert_eq!(first.entries.len(), 10_000);
    assert_eq!(
        (first.header.first_seq, first.header.last_seq),
        (Seq(1), Seq(10_000))
    );
    let second = seg_at(&s, 3);
    assert_eq!(second.entries.len(), 1);
    assert_eq!(second.header.first_seq, Seq(10_001));
    assert_eq!(s.acks.len(), 10_001);
    for (i, (tag, outcome)) in s.acks.iter().enumerate() {
        assert_eq!(tag.0, i as u64 + 1);
        assert_eq!(*outcome, committed(i as u64 + 1));
    }
}

#[test]
fn byte_cap_closes_batch_before_it_would_be_exceeded() {
    let config = OwnerConfig {
        max_batch_bytes: 4_000,
        ..cfg()
    };
    let (mut s, mut owner) = serving_with(config);
    let body = [7u8; 1_500];
    for n in 1..=3 {
        s.submit(&mut owner, put_op(n, "a", &body), ClientTag(u64::from(n)));
    }
    assert_eq!(
        segment_puts_issued(&s, 2),
        1,
        "the third op would exceed 4,000 bytes, so the batch closes first"
    );
    s.run(&mut owner);
    assert_eq!(seg_at(&s, 2).entries.len(), 2);
    assert_eq!(seg_at(&s, 3).entries.len(), 1);
    assert_eq!(s.acks.len(), 3);
}

#[test]
fn multi_path_op_is_atomic() {
    let (mut s, mut owner) = serving();
    s.submit(
        &mut owner,
        op(1, vec![("a", put(b"A")), ("b", put(b"B"))], vec![]),
        ClientTag(1),
    );
    s.run(&mut owner);

    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    let seg = seg_at(&s, 2);
    assert_eq!(seg.entries.len(), 1);
    assert_eq!(seg.entries[0].updates.len(), 2);
    assert_eq!(
        (seg.header.first_seq, seg.header.last_seq),
        (Seq(1), Seq(1))
    );
    let idx = owner.index();
    assert_eq!(idx.version(&path("a")), Seq(1));
    assert_eq!(idx.version(&path("b")), Seq(1));
    assert_eq!(read_entry(&s, &owner, "a"), Bytes::from_static(b"A"));
    assert_eq!(read_entry(&s, &owner, "b"), Bytes::from_static(b"B"));
}

#[test]
fn stale_version_requirement_conflicts_and_is_logged_as_rejected() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"v1"), ClientTag(1));
    s.run(&mut owner);
    s.submit(&mut owner, put_op(2, "a", b"v2"), ClientTag(2));
    s.run(&mut owner);
    assert_eq!(owner.index().version(&path("a")), Seq(2));

    // Written against v1, which is stale.
    s.submit(
        &mut owner,
        op(
            3,
            vec![("a", put(b"v3"))],
            vec![("a", Requirement::VersionIs(Seq(1)))],
        ),
        ClientTag(3),
    );
    s.run(&mut owner);

    let record = ConflictRecord {
        failed: vec![FailedRequirement {
            path: path("a"),
            required: Requirement::VersionIs(Seq(1)),
            actual: Seq(2),
            actual_live: true,
        }],
    };
    assert_eq!(
        s.acks.last(),
        Some(&(
            ClientTag(3),
            Outcome::Conflict {
                record: record.clone()
            }
        ))
    );
    let seg = seg_at(&s, 4);
    assert_eq!(seg.entries.len(), 1);
    assert_eq!(seg.entries[0].op_id, oid(3));
    assert_eq!(
        seg.entries[0].status,
        LogStatus::Rejected {
            record: record.clone()
        }
    );
    // A rejected entry consumes no seq: first = prev last + 1, last = prev last.
    assert_eq!(
        (seg.header.first_seq, seg.header.last_seq),
        (Seq(3), Seq(2))
    );
    assert_eq!(owner.index().version(&path("a")), Seq(2));
    assert_eq!(read_entry(&s, &owner, "a"), Bytes::from_static(b"v2"));
    assert_eq!(owner.outcome(&oid(3)), Some(Outcome::Conflict { record }));
}

#[test]
fn requirement_sees_earlier_op_in_same_batch() {
    let (mut s, mut owner) = serving();
    // All five ops land in one window, so every check after the first sees earlier ops of
    // the building batch only.
    s.submit(
        &mut owner,
        op(1, vec![("a", put(b"1"))], vec![("a", Requirement::Absent)]),
        ClientTag(1),
    );
    s.submit(
        &mut owner,
        op(2, vec![("a", put(b"2"))], vec![("a", Requirement::Absent)]),
        ClientTag(2),
    );
    s.submit(
        &mut owner,
        op(
            3,
            vec![("a", put(b"3"))],
            vec![("a", Requirement::VersionIs(Seq(1)))],
        ),
        ClientTag(3),
    );
    s.submit(
        &mut owner,
        op(
            4,
            vec![("a", Update::Delete)],
            vec![("a", Requirement::Exists)],
        ),
        ClientTag(4),
    );
    s.submit(
        &mut owner,
        op(
            5,
            vec![("b", put(b"5"))],
            vec![("a", Requirement::VersionIs(Seq(3)))],
        ),
        ClientTag(5),
    );
    s.submit(
        &mut owner,
        op(6, vec![("c", put(b"6"))], vec![("a", Requirement::Exists)]),
        ClientTag(6),
    );
    s.run(&mut owner);

    let conflict = |actual: u64, live: bool, required: Requirement| Outcome::Conflict {
        record: ConflictRecord {
            failed: vec![FailedRequirement {
                path: path("a"),
                required,
                actual: Seq(actual),
                actual_live: live,
            }],
        },
    };
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            // op 1 made "a" live at seq 1.
            (ClientTag(2), conflict(1, true, Requirement::Absent)),
            // op 2 was rejected and consumed no seq.
            (ClientTag(3), committed(2)),
            (ClientTag(4), committed(3)),
            // The tombstone left by op 4 has version 3.
            (ClientTag(5), committed(4)),
            (ClientTag(6), conflict(3, false, Requirement::Exists)),
        ]
    );
    let seg = seg_at(&s, 2);
    assert_eq!(seg.entries.len(), 6);
    assert_eq!(
        (seg.header.first_seq, seg.header.last_seq),
        (Seq(1), Seq(4))
    );
    let idx = owner.index();
    assert_eq!(idx.version(&path("a")), Seq(3));
    assert_eq!(idx.get(&path("a")).unwrap().location, Location::Tombstone);
    assert_eq!(idx.version(&path("b")), Seq(4));
    assert!(idx.get(&path("c")).is_none());
}

#[test]
fn requirement_sees_inflight_batch() {
    let (mut s, mut owner) = serving();
    let k2 = log_key(2);
    s.on(move |r| is_put_to(r, &k2), Action::Hold);
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1, "op 1's segment is in flight");

    s.submit(
        &mut owner,
        op(2, vec![("a", put(b"2"))], vec![("a", Requirement::Absent)]),
        ClientTag(2),
    );
    s.submit(
        &mut owner,
        op(
            3,
            vec![("a", put(b"3"))],
            vec![("a", Requirement::VersionIs(Seq(1)))],
        ),
        ClientTag(3),
    );
    s.release_held();
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (
                ClientTag(2),
                Outcome::Conflict {
                    record: ConflictRecord {
                        failed: vec![FailedRequirement {
                            path: path("a"),
                            required: Requirement::Absent,
                            actual: Seq(1),
                            actual_live: true,
                        }],
                    },
                }
            ),
            (ClientTag(3), committed(2)),
        ]
    );
    assert_eq!(seg_at(&s, 3).entries.len(), 2);
}

#[test]
fn requirement_semantics_against_committed_state() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "live", b"x"), ClientTag(1));
    s.submit(&mut owner, put_op(2, "dead", b"x"), ClientTag(2));
    s.submit(
        &mut owner,
        op(3, vec![("dead", Update::Delete)], vec![]),
        ClientTag(3),
    );
    s.run(&mut owner);
    assert_eq!(s.acks.len(), 3);

    // Each op is checked against committed state only (one per batch, after the last commit).
    let cases: Vec<(&str, Requirement, bool)> = vec![
        ("never", Requirement::Absent, true),
        ("never", Requirement::Exists, false),
        ("never", Requirement::VersionIs(Seq(0)), true),
        ("dead", Requirement::Absent, true),
        ("dead", Requirement::Exists, false),
        ("dead", Requirement::VersionIs(Seq(3)), true),
        ("dead", Requirement::VersionIs(Seq(2)), false),
        ("live", Requirement::Absent, false),
        ("live", Requirement::Exists, true),
        ("live", Requirement::VersionIs(Seq(1)), true),
        ("live", Requirement::VersionIs(Seq(0)), false),
    ];
    // The ops write "z" only when they commit; a rejected op leaves it alone. Each case checks
    // a path that no other case changes.
    for (i, (p, req, holds)) in cases.into_iter().enumerate() {
        let n = 100 + i as u32;
        let before = owner.index().last_seq();
        s.submit(
            &mut owner,
            op(n, vec![("z", put(b"z"))], vec![(p, req)]),
            ClientTag(u64::from(n)),
        );
        s.run(&mut owner);
        let (_, outcome) = s.acks.last().unwrap();
        assert_eq!(
            matches!(outcome, Outcome::Committed { .. }),
            holds,
            "{req:?} on {p}: {outcome:?}"
        );
        if holds {
            assert_eq!(*outcome, committed(before.0 + 1));
        }
    }
}

#[test]
fn ops_during_inflight_go_to_next_segment() {
    let (mut s, mut owner) = serving();
    let k2 = log_key(2);
    s.on(move |r| is_put_to(r, &k2), Action::Hold);
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1, "segment 2 is in flight");

    s.submit(&mut owner, put_op(2, "a", b"2"), ClientTag(2));
    s.submit(&mut owner, put_op(3, "b", b"3"), ClientTag(3));
    s.now = Instant(s.now.0 + 5 * WINDOW);
    s.run(&mut owner);
    assert_eq!(
        segment_puts_issued(&s, 3),
        0,
        "only one segment put is in flight at a time"
    );
    assert!(s.acks.is_empty(), "nothing is acked before it is durable");

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), committed(2)),
            (ClientTag(3), committed(3)),
        ]
    );
    assert_eq!(seg_at(&s, 2).entries.len(), 1);
    let next = seg_at(&s, 3);
    assert_eq!(next.entries.len(), 2);
    assert_eq!(
        (next.header.first_seq, next.header.last_seq),
        (Seq(2), Seq(3))
    );
    assert_eq!(next.header.prev_hash, segment_hash(&s.objects[&log_key(2)]));
    assert_ne!(
        seg_at(&s, 2).header.writer,
        next.header.writer,
        "every batch gets a fresh token"
    );
    assert_eq!(owner.index().version(&path("a")), Seq(2));
}

#[test]
fn large_update_writes_blob_before_segment() {
    let (mut s, mut owner) = serving();
    let threshold = cfg().inline_threshold as usize;
    let big = vec![0xB1; threshold + 1];
    let edge = vec![0xE6; threshold];
    let hash = sha(&big);
    let blob_key = keys::blob(&ns(), SegNo(2), &hash);
    let bk = blob_key.clone();
    s.on(move |r| is_put_to(r, &bk), Action::Hold);

    // Two paths carry the same large content: one blob put serves both.
    s.submit(
        &mut owner,
        op(
            1,
            vec![
                ("big", put(&big)),
                ("big2", put(&big)),
                ("edge", put(&edge)),
            ],
            vec![],
        ),
        ClientTag(1),
    );
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1, "the blob put is outstanding");
    assert_eq!(segment_puts_issued(&s, 2), 0, "no segment before its blobs");

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    assert_eq!(s.count_issued(|r| is_put_to(r, &blob_key)), 1);
    let blob_at = s.issued.iter().position(|r| is_put_to(r, &blob_key));
    let seg_put_at = s.issued.iter().position(|r| is_put_to(r, &log_key(2)));
    assert!(blob_at < seg_put_at);
    assert_eq!(s.objects[&blob_key], Bytes::from(big.clone()));

    let seg = seg_at(&s, 2);
    let ups = &seg.entries[0].updates;
    match &ups[&path("big")] {
        LoggedUpdate::Put {
            content: Content::Blob { hash: h, size },
            ..
        } => {
            assert_eq!(*h, hash);
            assert_eq!(*size, big.len() as u64);
        }
        other => panic!("expected a blob reference, got {other:?}"),
    }
    assert!(matches!(
        &ups[&path("edge")],
        LoggedUpdate::Put {
            content: Content::Inline { .. },
            ..
        }
    ));
    let idx = owner.index();
    assert_eq!(
        idx.get(&path("big")).unwrap().location,
        Location::Blob {
            segment: SegNo(2),
            hash
        }
    );
    assert_eq!(idx.get(&path("big")).unwrap().size, big.len() as u64);
    assert_eq!(read_entry(&s, &owner, "big"), Bytes::from(big.clone()));
    assert_eq!(read_entry(&s, &owner, "big2"), Bytes::from(big));
    assert_eq!(read_entry(&s, &owner, "edge"), Bytes::from(edge));
}

#[test]
fn owner_puts_blob_under_inflight_slot() {
    let (mut s, mut owner) = serving();
    let big = vec![0x5A; cfg().inline_threshold as usize + 1];
    commit(&mut s, &mut owner, put_op(1, "big", &big), 1);
    assert_eq!(s.closed, None);
    let blob_key = keys::blob(&ns(), SegNo(2), &sha(&big));
    assert!(
        blob_key
            .as_str()
            .starts_with("ns/ws/blob/00000000000000000002/"),
        "{}",
        blob_key.as_str()
    );
    assert_eq!(s.objects[&blob_key], Bytes::from(big));
}

#[test]
fn same_content_two_batches_two_blobs() {
    let (mut s, mut owner) = serving();
    let big = vec![0x77; cfg().inline_threshold as usize + 1];
    commit(&mut s, &mut owner, put_op(1, "a", &big), 1);
    commit(&mut s, &mut owner, put_op(2, "b", &big), 2);
    assert_eq!(s.closed, None);
    let (k2, k3) = (
        keys::blob(&ns(), SegNo(2), &sha(&big)),
        keys::blob(&ns(), SegNo(3), &sha(&big)),
    );
    assert!(s.objects.contains_key(&k2) && s.objects.contains_key(&k3));
    assert_eq!(s.count_issued(|r| is_put_to(r, &k2)), 1);
    assert_eq!(s.count_issued(|r| is_put_to(r, &k3)), 1);
    let idx = owner.index();
    assert_eq!(
        idx.get(&path("a")).unwrap().location,
        Location::Blob {
            segment: SegNo(2),
            hash: sha(&big)
        }
    );
    assert_eq!(
        idx.get(&path("b")).unwrap().location,
        Location::Blob {
            segment: SegNo(3),
            hash: sha(&big)
        }
    );
}

#[test]
fn transient_blob_put_is_retried_after_backoff() {
    let (mut s, mut owner) = serving();
    let big = vec![1u8; cfg().inline_threshold as usize + 1];
    let blob_key = keys::blob(&ns(), SegNo(2), &sha(&big));
    let bk = blob_key.clone();
    s.on(
        move |r| is_put_to(r, &bk),
        Action::Respond(StorageResponse::Put(Err(StorageError::Transient))),
    );
    let bk = blob_key.clone();
    s.on(
        move |r| is_put_to(r, &bk),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.submit(&mut owner, put_op(1, "big", &big), ClientTag(1));
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    // Transient, then Ambiguous (landed), then AlreadyExists: stored.
    assert_eq!(s.count_issued(|r| is_put_to(r, &blob_key)), 3);
    assert!(s
        .wakes
        .contains(&Instant(WINDOW + cfg().backoff_initial_us)));
    assert!(s
        .wakes
        .contains(&Instant(WINDOW + 3 * cfg().backoff_initial_us)));
    assert_eq!(read_entry(&s, &owner, "big"), Bytes::from(big));
}

#[test]
fn duplicate_op_id_in_building_batch_is_not_logged_twice() {
    let (mut s, mut owner) = serving();
    let original = put_op(1, "a", b"original");
    s.submit(&mut owner, original.clone(), ClientTag(1));
    s.submit(&mut owner, original.clone(), ClientTag(2));
    // Same op_id, different body: still the same op as far as exactly-once is concerned.
    s.submit(&mut owner, put_op(1, "b", b"impostor"), ClientTag(3));

    // And a duplicate while the original's segment is in flight.
    let k2 = log_key(2);
    s.on(move |r| is_put_to(r, &k2), Action::Hold);
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    assert_eq!(owner.outcome(&oid(1)), None, "not durable yet");
    s.submit(&mut owner, original.clone(), ClientTag(4));
    s.now = Instant(s.now.0 + 5 * WINDOW);
    s.run(&mut owner);
    assert!(s.acks.is_empty());

    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), committed(1)),
            (ClientTag(3), committed(1)),
            (ClientTag(4), committed(1)),
        ]
    );
    let seg = seg_at(&s, 2);
    assert_eq!(seg.entries.len(), 1);
    assert_eq!(
        (seg.header.first_seq, seg.header.last_seq),
        (Seq(1), Seq(1))
    );
    assert!(owner.index().get(&path("b")).is_none());
    assert_eq!(
        segment_puts_issued(&s, 3),
        0,
        "a duplicate never enters a batch"
    );
}

#[test]
fn duplicate_op_id_after_commit_returns_stored_outcome() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.submit(
        &mut owner,
        op(2, vec![("a", put(b"2"))], vec![("a", Requirement::Absent)]),
        ClientTag(2),
    );
    s.run(&mut owner);
    let conflict = s.acks[1].1.clone();
    assert!(matches!(conflict, Outcome::Conflict { .. }));
    let issued_before = s.issued.len();

    // Acked at once from the index, with no window and no storage traffic.
    s.submit(&mut owner, put_op(1, "a", b"again"), ClientTag(11));
    s.submit(&mut owner, put_op(2, "a", b"again"), ClientTag(12));
    assert_eq!(
        s.acks[2..],
        [(ClientTag(11), committed(1)), (ClientTag(12), conflict)]
    );
    s.run(&mut owner);
    assert_eq!(s.issued.len(), issued_before);
    assert_eq!(owner.index().version(&path("a")), Seq(1));
}

#[test]
fn orphan_blob_then_resubmit_commits() {
    let mut s = ScriptedStorage::new();
    let mut first = s.start(cfg(), &ns(), US);
    let big = vec![0x0B; cfg().inline_threshold as usize + 100];
    let blob_key = keys::blob(&ns(), SegNo(2), &sha(&big));
    let big_op = put_op(1, "big", &big);

    // The blob lands, then the owner dies before its segment does.
    let k2 = log_key(2);
    s.on(
        move |r| is_put_to(r, &k2),
        Action::Respond(StorageResponse::Put(Err(StorageError::Permanent(
            "disk on fire".into(),
        )))),
    );
    s.submit(&mut first, big_op.clone(), ClientTag(1));
    s.run(&mut first);
    assert_eq!(
        s.closed,
        Some(CloseReason::StoragePermanent("disk on fire".into()))
    );
    assert!(s.objects.contains_key(&blob_key), "orphan blob left behind");
    assert!(!s.objects.contains_key(&log_key(2)));
    assert_eq!(s.acks.len(), 1);
    assert_eq!(
        s.acks[0].1,
        Outcome::Unknown,
        "the segment put was issued, so it may have landed"
    );

    // A new owner recovers past the orphan, and the client resubmits the same op.
    s.closed = None;
    s.acks.clear();
    let mut second = s.start(cfg(), &ns(), InstanceId([0x22; 16]));
    assert_eq!(second.phase_name(), "serving");
    assert_eq!(second.index().last_segment(), SegNo(2), "fence at slot 2");
    let answered_before = s.answered.len();
    s.submit(&mut second, big_op, ClientTag(2));
    s.run(&mut second);

    assert_eq!(s.closed, None);
    assert_eq!(s.acks, vec![(ClientTag(2), committed(1))]);
    // The blob is keyed by the slot it is written for, so the resubmit stores a fresh blob at
    // slot 3 and leaves the orphan at slot 2 for the sweep.
    let new_blob_key = keys::blob(&ns(), SegNo(3), &sha(&big));
    assert!(s.objects.contains_key(&blob_key), "orphan stays");
    let blob_answers: Vec<_> = s.answered[answered_before..]
        .iter()
        .filter(|(r, _)| is_put_to(r, &new_blob_key))
        .map(|(_, resp)| resp.clone())
        .collect();
    assert_eq!(
        blob_answers,
        vec![StorageResponse::Put(Ok(PutOutcome::Created))]
    );
    assert_eq!(seg_at(&s, 3).header.epoch, Epoch(2));
    assert_eq!(read_entry(&s, &second, "big"), Bytes::from(big));
}

#[test]
fn outcome_lookup_returns_committed_seq() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2));
    assert_eq!(owner.outcome(&oid(2)), None, "pending, not yet durable");
    s.run(&mut owner);
    assert_eq!(owner.outcome(&oid(1)), Some(committed(1)));
    assert_eq!(owner.outcome(&oid(2)), Some(committed(2)));
    assert_eq!(owner.outcome(&oid(99)), None);
}

#[test]
fn submit_during_recovery_is_served_after_fence() {
    let mut s = ScriptedStorage::new();
    let k1 = log_key(1);
    s.on(move |r| is_put_to(r, &k1), Action::Hold);
    let mut owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "write_fence");
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2));
    s.release_held();
    s.run(&mut owner);

    assert_eq!(s.closed, None);
    assert_eq!(
        s.acks,
        vec![(ClientTag(1), committed(1)), (ClientTag(2), committed(2))]
    );
    assert_eq!(seg_at(&s, 2).entries.len(), 2);
}

#[test]
fn invalid_op_is_acked_not_committed_and_not_logged() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, op(1, vec![], vec![]), ClientTag(1));
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::NotCommitted)]);
    s.run(&mut owner);
    assert_eq!(segment_puts_issued(&s, 2), 0);
    assert_eq!(owner.outcome(&oid(1)), None);
}

#[test]
fn malformed_resubmit_of_known_op_id_gets_original_outcome() {
    let (mut s, mut owner) = serving();
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.run(&mut owner);

    // Committed already: the malformed body (no updates) is irrelevant.
    s.submit(&mut owner, op(1, vec![], vec![]), ClientTag(2));
    assert_eq!(s.acks.last(), Some(&(ClientTag(2), committed(1))));

    // Pending in the building batch: attached to the original, acked when it commits.
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(3));
    let huge = Metadata::from([("k".to_string(), "v".repeat(5_000))]);
    s.submit(
        &mut owner,
        op(
            2,
            vec![(
                "b",
                Update::Put {
                    content: Bytes::new(),
                    metadata: huge,
                },
            )],
            vec![],
        ),
        ClientTag(4),
    );
    s.run(&mut owner);
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), committed(1)),
            (ClientTag(3), committed(2)),
            (ClientTag(4), committed(2)),
        ]
    );
    assert_eq!(seg_at(&s, 3).entries.len(), 1);
}

#[test]
fn close_during_blob_stage_acks_everything_not_committed_in_order() {
    let (mut s, mut owner) = serving();
    let big = vec![9u8; cfg().inline_threshold as usize + 1];
    let blob_key = keys::blob(&ns(), SegNo(2), &sha(&big));
    let bk = blob_key.clone();
    s.on(move |r| is_put_to(r, &bk), Action::Hold);
    s.submit(&mut owner, put_op(1, "big", &big), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1, "the batch is in its blob stage");

    // Building batch: two new ops and a duplicate of the in-flight op.
    s.submit(&mut owner, put_op(2, "a", b"2"), ClientTag(2));
    s.submit(&mut owner, put_op(1, "big", &big), ClientTag(3));
    s.submit(&mut owner, put_op(4, "b", b"4"), ClientTag(4));
    let bk = blob_key.clone();
    s.on(
        move |r| is_put_to(r, &bk),
        Action::Respond(StorageResponse::Put(Err(StorageError::Permanent(
            "gone".into(),
        )))),
    );
    s.release_held();
    s.run(&mut owner);

    assert_eq!(s.closed, Some(CloseReason::StoragePermanent("gone".into())));
    assert_eq!(segment_puts_issued(&s, 2), 0);
    // In-flight first (original, then its duplicate), then building in arrival order.
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), Outcome::NotCommitted),
            (ClientTag(3), Outcome::NotCommitted),
            (ClientTag(2), Outcome::NotCommitted),
            (ClientTag(4), Outcome::NotCommitted),
        ]
    );
}

#[test]
fn close_after_segment_put_acks_inflight_unknown_and_building_not_committed() {
    let (mut s, mut owner) = serving();
    let k2 = log_key(2);
    s.on(move |r| is_put_to(r, &k2), Action::Hold);
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.run(&mut owner);
    assert_eq!(s.held_count(), 1);
    s.submit(&mut owner, put_op(2, "a", b"2"), ClientTag(2));
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(3));
    let k2 = log_key(2);
    s.on(
        move |r| is_put_to(r, &k2),
        Action::Respond(StorageResponse::Put(Err(StorageError::Permanent(
            "gone".into(),
        )))),
    );
    s.release_held();
    s.run(&mut owner);

    assert_eq!(s.closed, Some(CloseReason::StoragePermanent("gone".into())));
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), Outcome::Unknown),
            (ClientTag(3), Outcome::Unknown),
            (ClientTag(2), Outcome::NotCommitted),
        ]
    );
}

#[test]
fn live_index_matches_recovered_index() {
    let (mut s, mut owner) = serving();
    let big = vec![0x5A; cfg().inline_threshold as usize + 7];
    s.submit(&mut owner, put_op(1, "a", b"inline"), ClientTag(1));
    s.submit(&mut owner, put_op(2, "big", &big), ClientTag(2));
    s.run(&mut owner);
    s.submit(
        &mut owner,
        op(3, vec![("a", Update::Delete), ("c", put(b"c"))], vec![]),
        ClientTag(3),
    );
    s.submit(
        &mut owner,
        op(4, vec![("d", put(b"d"))], vec![("a", Requirement::Exists)]),
        ClientTag(4),
    );
    s.run(&mut owner);
    s.submit(&mut owner, put_op(5, "big2", &big), ClientTag(5));
    s.submit(&mut owner, put_op(6, "c", b"c2"), ClientTag(6));
    s.run(&mut owner);
    assert_eq!(s.acks.len(), 6);
    assert_eq!(owner.index().last_segment(), SegNo(4));

    let fresh = s.start(cfg(), &ns(), InstanceId([0x33; 16]));
    assert_eq!(s.closed, None);
    assert_eq!(fresh.phase_name(), "serving");

    // The fresh owner's index is the live one plus its own fence at slot 5.
    let fence_bytes = s.objects[&log_key(5)].clone();
    let fence = decode_segment(&fence_bytes).unwrap();
    assert!(fence.entries.is_empty());
    assert_eq!(fence.header.prev_hash, owner.index().last_hash());
    let mut expected = owner.index().clone();
    expected
        .apply_chained(&fence, segment_hash(&fence_bytes))
        .expect("fence extends the live chain");
    assert_eq!(fresh.index(), &expected);
    assert_eq!(fresh.index().last_seq(), owner.index().last_seq());
    assert_eq!(fresh.index().outcomes(), owner.index().outcomes());
    for p in ["a", "big", "big2", "c", "d"] {
        assert_eq!(
            fresh.index().get(&path(p)),
            owner.index().get(&path(p)),
            "{p}"
        );
    }
}

/// Whether a fresh serving owner with `max_batch_bytes = cap` freezes the batch as soon as `o`
/// arrives: a batch closes at once when its estimated size reaches the cap.
fn closes_on_arrival(o: &Op, cap: u64) -> bool {
    let config = OwnerConfig {
        max_batch_bytes: cap,
        inline_threshold: 100,
        ..cfg()
    };
    let (mut s, mut owner) = serving_with(config);
    let before = s.issued.len();
    s.submit(&mut owner, o.clone(), ClientTag(1));
    s.issued.len() > before
}

/// Pins the batch size estimate term by term: it is exactly the cap at which the batch closes
/// on the op's arrival. Per entry 64 bytes plus the origin; per read path its length plus 16;
/// for a committed op, per updated path its length plus 16, the inline content's length or 40
/// for a blob reference (content above `inline_threshold`), and per metadata pair its key and
/// value lengths plus 16; for a rejected op, per failed requirement its path length plus 32.
#[test]
fn batch_size_estimate_is_exact_per_term() {
    let with_meta = |content: &[u8]| Update::Put {
        content: Bytes::copy_from_slice(content),
        metadata: Metadata::from([("key".to_string(), "value!".to_string())]),
    };
    let mut reads_op = op(1, vec![("upd", put(b"x"))], vec![]);
    reads_op.origin = "origin-7".into();
    reads_op.reads = BTreeMap::from([(path("r1"), Seq(0)), (path("read-2"), Seq(0))]);
    let cases: Vec<(&str, Op, u64)> = vec![
        // 64 + 4 ("test") + (3 + 16) + 1
        ("inline put", op(1, vec![("upd", put(b"x"))], vec![]), 88),
        // 64 + 8 + (2 + 16) + (6 + 16) + (3 + 16) + 1
        ("origin and reads", reads_op, 132),
        // at the threshold the content is inline: 64 + 4 + (1 + 16) + 100 + (3 + 6 + 16)
        (
            "metadata, inline at the threshold",
            op(1, vec![("a", with_meta(&[1; 100]))], vec![]),
            210,
        ),
        // above it, a 40-byte blob reference: 64 + 4 + (1 + 16) + 40 + (3 + 6 + 16)
        (
            "metadata, blob above the threshold",
            op(1, vec![("a", with_meta(&[1; 101]))], vec![]),
            150,
        ),
        // 64 + 4 + (2 + 16) + (3 + 16)
        (
            "delete",
            op(
                1,
                vec![("ab", Update::Delete), ("cde", Update::Delete)],
                vec![],
            ),
            105,
        ),
        // rejected: updates do not count. 64 + 4 + (4 + 16 + 16)
        (
            "rejected",
            op(
                1,
                vec![("upd", put(b"x"))],
                vec![("miss", Requirement::Exists)],
            ),
            104,
        ),
    ];
    for (name, o, est) in cases {
        assert!(closes_on_arrival(&o, est), "{name}: closes at {est}");
        assert!(
            !closes_on_arrival(&o, est + 1),
            "{name}: stays open below {}",
            est + 1
        );
    }
}

/// An op whose estimate brings the batch exactly to `max_batch_bytes` still joins it (the
/// batch is then full and closes at once); only one that would exceed the cap waits.
#[test]
fn op_that_exactly_fills_the_byte_cap_joins_the_batch() {
    // Each op is estimated at 88 bytes (see `batch_size_estimate_is_exact_per_term`).
    let config = OwnerConfig {
        max_batch_bytes: 176,
        ..cfg()
    };
    let (mut s, mut owner) = serving_with(config);
    s.submit(&mut owner, put_op(1, "upd", b"x"), ClientTag(1));
    assert_eq!(segment_puts_issued(&s, 2), 0);
    s.submit(&mut owner, put_op(2, "upd", b"y"), ClientTag(2));
    assert_eq!(segment_puts_issued(&s, 2), 1, "full at exactly the cap");
    s.run(&mut owner);
    assert_eq!(seg_at(&s, 2).entries.len(), 2);
    assert!(!s.objects.contains_key(&log_key(3)));
}

/// Every segment this owner freezes carries a fresh writer token: the fence takes batch 0 and
/// each batch the next number.
#[test]
fn each_frozen_segment_gets_a_fresh_writer_token() {
    let (mut s, mut owner) = serving();
    for n in 1..=3 {
        s.submit(&mut owner, put_op(n, "a", b"x"), ClientTag(u64::from(n)));
        s.run(&mut owner);
    }
    let tokens: Vec<WriterToken> = (1..=4).map(|slot| seg_at(&s, slot).header.writer).collect();
    assert!(tokens.iter().all(|t| t.instance == US));
    assert_eq!(
        tokens.iter().map(|t| t.batch).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
}

// ---- expiry: admission against the cutoff, max_outcomes ------------------------------------

/// Retention 1 s, ids at most 100 ms ahead of the owner's wall clock, at most 3 outcomes kept.
fn expiry_cfg() -> OwnerConfig {
    OwnerConfig {
        op_retention_ms: 1_000,
        max_future_ms: 100,
        max_outcomes: 3,
        ..cfg()
    }
}

/// Op id `n` stamped with Unix time `unix_ms`.
fn oid_at(unix_ms: u64, n: u32) -> OpId {
    let mut id = [0xB0; 10];
    id[..4].copy_from_slice(&n.to_le_bytes());
    OpId::new(unix_ms, id)
}

/// A put of `p` with op id `n` stamped `unix_ms`.
fn put_at(unix_ms: u64, n: u32, p: &str) -> Op {
    Op {
        op_id: oid_at(unix_ms, n),
        ..put_op(n, p, b"x")
    }
}

fn wall_clock(s: &mut ScriptedStorage, owner: &mut Owner, unix_ms: u64) {
    owner.handle(Input::WallClock { unix_ms }, s.now);
    s.drain(owner);
}

/// Submits `op` and runs the owner to quiescence, past the window.
fn commit(s: &mut ScriptedStorage, owner: &mut Owner, op: Op, tag: u64) {
    s.submit(owner, op, ClientTag(tag));
    s.run(owner);
}

/// Every log segment the owner put, decoded, in issue order.
fn segments_put(s: &ScriptedStorage) -> Vec<Segment> {
    let prefix = keys::log_prefix(&ns());
    s.issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::PutIfAbsent { key, bytes }
                if key.as_str().starts_with(prefix.as_str()) =>
            {
                Some(decode_segment(bytes).expect("segment decodes"))
            }
            _ => None,
        })
        .collect()
}

/// How many entries of the segments put carry `id` (a re-put of one segment counts again).
fn times_logged(s: &ScriptedStorage, id: OpId) -> usize {
    segments_put(s)
        .iter()
        .flat_map(|seg| &seg.entries)
        .filter(|e| e.op_id == id)
        .count()
}

/// Serving under `expiry_cfg`, with one op (`z`, id time 30_000, seq 1) committed in slot 2
/// before any wall clock. The wall term of the cutoff is clamped to the newest outcome's id
/// time, so this op lets wall clocks up to 31_000 set the cutoff in full. Scenarios start at
/// slot 3 and seq 2.
fn serving_primed() -> (ScriptedStorage, Owner) {
    let (mut s, mut owner) = serving_with(expiry_cfg());
    commit(&mut s, &mut owner, put_at(30_000, 1_000, "z"), 1_000);
    assert_eq!(s.acks, vec![(ClientTag(1_000), committed(1))]);
    assert_eq!(owner.index().expiry_cutoff_ms(), 0);
    s.acks.clear();
    (s, owner)
}

/// Commits op 1 at t = 9_500 under wall clock 10_000 (slot 3, cutoff 9_000), then, under wall
/// clock 20_000, submits op 2 at t = 20_000 and freezes it with its segment put (slot 4,
/// cutoff 19_000) held in flight.
fn with_raise_in_flight() -> (ScriptedStorage, Owner) {
    let (mut s, mut owner) = serving_primed();
    wall_clock(&mut s, &mut owner, 10_000);
    commit(&mut s, &mut owner, put_at(9_500, 1, "a"), 1);
    assert_eq!(owner.index().expiry_cutoff_ms(), 9_000);
    wall_clock(&mut s, &mut owner, 20_000);
    s.on(move |r| is_put_to(r, &log_key(4)), Action::Hold);
    commit(&mut s, &mut owner, put_at(20_000, 2, "b"), 2);
    assert_eq!(s.held_count(), 1, "slot 4 is in flight");
    let inflight = segments_put(&s).pop().expect("slot 4 put");
    assert_eq!(inflight.header.expiry_cutoff_ms, 19_000);
    assert_eq!(owner.index().expiry_cutoff_ms(), 9_000);
    (s, owner)
}

#[test]
fn wall_clock_sets_cutoff_in_next_segment() {
    let (mut s, mut owner) = serving_with(expiry_cfg());
    assert_eq!(
        seg_at(&s, 1).header.expiry_cutoff_ms,
        0,
        "no wall clock yet"
    );
    wall_clock(&mut s, &mut owner, 10_000);
    commit(&mut s, &mut owner, put_at(10_000, 1, "a"), 1);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(1))]);
    assert_eq!(
        seg_at(&s, 2).header.expiry_cutoff_ms,
        0,
        "no outcome yet to clamp the wall term to: it is skipped"
    );
    commit(&mut s, &mut owner, put_at(10_000, 2, "a"), 2);
    assert_eq!(seg_at(&s, 3).header.expiry_cutoff_ms, 9_000);
    assert_eq!(owner.index().expiry_cutoff_ms(), 9_000);

    // The owner keeps the largest wall clock it saw.
    wall_clock(&mut s, &mut owner, 5_000);
    commit(&mut s, &mut owner, put_at(10_000, 3, "a"), 3);
    assert_eq!(seg_at(&s, 4).header.expiry_cutoff_ms, 9_000);
}

#[test]
fn wild_wall_clock_cannot_expire_new_ops() {
    let (mut s, mut owner) = serving_with(expiry_cfg());
    wall_clock(&mut s, &mut owner, 10_000);
    commit(&mut s, &mut owner, put_at(10_000, 1, "a"), 1);
    commit(&mut s, &mut owner, put_at(10_050, 2, "a"), 2);
    // A bogus reading far in the future; the owner keeps it as its max.
    wall_clock(&mut s, &mut owner, u64::MAX);
    commit(&mut s, &mut owner, put_at(10_060, 3, "a"), 3);
    let h = seg_at(&s, 4).header.expiry_cutoff_ms;
    assert_eq!(h, 10_050, "clamped to the newest logged id time");
    // A fresh op stamped by a sane clock, just after the newest logged one, still commits.
    commit(&mut s, &mut owner, put_at(10_061, 4, "a"), 4);
    assert_eq!(s.acks.last(), Some(&(ClientTag(4), committed(4))));
    assert!(seg_at(&s, 5).header.expiry_cutoff_ms <= 10_060);
}

#[test]
fn old_id_acked_expired_and_not_logged() {
    let (mut s, mut owner) = serving_primed();
    wall_clock(&mut s, &mut owner, 10_000);
    commit(&mut s, &mut owner, put_at(10_000, 1, "a"), 1);
    assert_eq!(owner.index().expiry_cutoff_ms(), 9_000);

    s.submit(&mut owner, put_at(8_999, 2, "b"), ClientTag(2));
    assert_eq!(
        s.acks.last(),
        Some(&(ClientTag(2), Outcome::Expired)),
        "acked at once"
    );
    // At the cutoff itself the id is still admitted.
    commit(&mut s, &mut owner, put_at(9_000, 3, "c"), 3);
    assert_eq!(s.acks.last(), Some(&(ClientTag(3), committed(3))));

    assert_eq!(times_logged(&s, oid_at(8_999, 2)), 0);
    assert_eq!(owner.index().version(&path("b")), Seq(0));
    assert_eq!(owner.outcome(&oid_at(8_999, 2)), None);
}

#[test]
fn known_outcome_wins_over_expiry() {
    let (mut s, mut owner) = with_raise_in_flight();
    // Op 1 (t = 9_500) is below the in-flight cutoff, but its outcome is still known.
    s.submit(&mut owner, put_at(9_500, 1, "a"), ClientTag(3));
    assert_eq!(s.acks.last(), Some(&(ClientTag(3), committed(2))));

    // Once slot 4 lands its outcome is pruned, and the same id is expired.
    s.release_held();
    s.run(&mut owner);
    assert_eq!(owner.index().expiry_cutoff_ms(), 19_000);
    assert_eq!(owner.outcome(&oid_at(9_500, 1)), None);
    s.submit(&mut owner, put_at(9_500, 1, "a"), ClientTag(4));
    assert_eq!(s.acks.last(), Some(&(ClientTag(4), Outcome::Expired)));
    assert_eq!(times_logged(&s, oid_at(9_500, 1)), 1);
}

#[test]
fn inflight_cutoff_governs_admission() {
    let (mut s, mut owner) = with_raise_in_flight();
    // Above the index's cutoff (9_000) but below the in-flight segment's (19_000).
    s.submit(&mut owner, put_at(15_000, 3, "c"), ClientTag(3));
    assert_eq!(s.acks.last(), Some(&(ClientTag(3), Outcome::Expired)));
    // At the in-flight cutoff: admitted into the building batch.
    s.submit(&mut owner, put_at(19_000, 4, "d"), ClientTag(4));
    s.release_held();
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(s.acks.last(), Some(&(ClientTag(4), committed(4))));
    assert_eq!(times_logged(&s, oid_at(15_000, 3)), 0);
}

/// The first op of the in-flight batch is pending across the raise: it was admitted under the
/// old cutoff, is still logged and acked `Committed`, and a later resubmit is expired.
#[test]
fn pending_across_raise_commits_then_expires() {
    let (mut s, mut owner) = serving_primed();
    wall_clock(&mut s, &mut owner, 10_000);
    s.submit(&mut owner, put_at(9_500, 1, "a"), ClientTag(1));
    // The wall clock moves before the batch freezes: its segment records cutoff 19_000.
    wall_clock(&mut s, &mut owner, 20_000);
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(2))]);
    assert_eq!(seg_at(&s, 3).header.expiry_cutoff_ms, 19_000);
    s.submit(&mut owner, put_at(9_500, 1, "a"), ClientTag(2));
    assert_eq!(s.acks.last(), Some(&(ClientTag(2), Outcome::Expired)));
}

#[test]
fn far_future_id_not_committed() {
    let (mut s, mut owner) = serving_with(expiry_cfg());
    wall_clock(&mut s, &mut owner, 10_000);
    s.submit(&mut owner, put_at(10_101, 1, "a"), ClientTag(1));
    assert_eq!(s.acks, vec![(ClientTag(1), Outcome::NotCommitted)]);
    commit(&mut s, &mut owner, put_at(10_100, 2, "a"), 2);
    assert_eq!(s.acks.last(), Some(&(ClientTag(2), committed(1))));
    assert_eq!(times_logged(&s, oid_at(10_101, 1)), 0);
    assert_eq!(owner.outcome(&oid_at(10_101, 1)), None);
}

#[test]
fn slow_client_clock_expires_never_reapplies() {
    let (mut s, mut owner) = serving_primed();
    wall_clock(&mut s, &mut owner, 10_000);
    // A client clock 900 ms slow: its op is admitted and commits once.
    let x = put_at(9_100, 1, "a");
    commit(&mut s, &mut owner, x.clone(), 1);
    assert_eq!(s.acks, vec![(ClientTag(1), committed(2))]);
    wall_clock(&mut s, &mut owner, 10_200);
    commit(&mut s, &mut owner, put_at(10_200, 2, "b"), 2);
    assert_eq!(owner.index().expiry_cutoff_ms(), 9_200);

    // Its resubmit (the ack was lost, say) is expired, not applied again.
    commit(&mut s, &mut owner, x.clone(), 3);
    assert_eq!(s.acks.last(), Some(&(ClientTag(3), Outcome::Expired)));
    assert_eq!(times_logged(&s, x.op_id), 1);
    assert_eq!(owner.index().version(&path("a")), Seq(2));
    assert_eq!(owner.index().last_seq(), Seq(3));

    // A fresh op stamped by the slow clock is spuriously expired, and never logged.
    commit(&mut s, &mut owner, put_at(9_150, 4, "c"), 4);
    assert_eq!(s.acks.last(), Some(&(ClientTag(4), Outcome::Expired)));
    assert_eq!(times_logged(&s, oid_at(9_150, 4)), 0);
}

#[test]
fn no_wall_clock_never_expires() {
    let config = OwnerConfig {
        op_retention_ms: 1_000,
        max_future_ms: 100,
        ..cfg()
    };
    let (mut s, mut owner) = serving_with(config);
    let far = 1u64 << 47;
    let ids = [oid_at(0, 1), oid_at(far, 2), oid_at(5, 3)];
    for (i, id) in ids.iter().enumerate() {
        let op = Op {
            op_id: *id,
            ..put_op(i as u32 + 1, "a", b"x")
        };
        commit(&mut s, &mut owner, op, i as u64 + 1);
    }
    assert_eq!(
        s.acks,
        vec![
            (ClientTag(1), committed(1)),
            (ClientTag(2), committed(2)),
            (ClientTag(3), committed(3)),
        ]
    );
    assert!(segments_put(&s)
        .iter()
        .all(|seg| seg.header.expiry_cutoff_ms == 0));
    assert_eq!(owner.index().expiry_cutoff_ms(), 0);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(owner.outcome(id), Some(committed(i as u64 + 1)));
    }
}

#[test]
fn max_outcomes_caps_set() {
    let (mut s, mut owner) = serving_with(expiry_cfg());
    for t in 1..=5u64 {
        s.submit(&mut owner, put_at(t, t as u32, "a"), ClientTag(t));
    }
    s.run(&mut owner);
    assert_eq!(s.acks.len(), 5);
    assert_eq!(
        owner.index().outcomes().len(),
        5,
        "the cutoff is set at freeze"
    );

    // The next batch's segment drops all but the newest 3 earlier outcomes.
    commit(&mut s, &mut owner, put_at(6, 6, "a"), 6);
    assert_eq!(seg_at(&s, 3).header.expiry_cutoff_ms, 3);
    let kept: Vec<u64> = owner.index().outcomes().keys().map(OpId::unix_ms).collect();
    assert_eq!(kept, vec![3, 4, 5, 6]);
    s.submit(&mut owner, put_at(1, 1, "a"), ClientTag(7));
    assert_eq!(s.acks.last(), Some(&(ClientTag(7), Outcome::Expired)));

    // A successor's fence is a freeze too: it caps the set it recovered at 3.
    let next = s.start(expiry_cfg(), &ns(), InstanceId([0x22; 16]));
    assert_eq!(seg_at(&s, 4).header.expiry_cutoff_ms, 4);
    assert!(next.index().outcomes().len() <= 3);
}

// ---- adaptive group commit: max_put_rate and target_ops_per_segment ----------------------

/// Segment slots from 2 on, as entry counts.
fn segment_sizes(s: &ScriptedStorage) -> Vec<usize> {
    (2..)
        .take_while(|&slot| s.objects.contains_key(&log_key(slot)))
        .map(|slot| seg_at(s, slot).entries.len())
        .collect()
}

#[test]
fn max_put_rate_spaces_freezes() {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: 0,
        max_put_rate: Some(10),
        ..cfg()
    });
    s.advance_to(&mut owner, 1_000);
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.advance_to(&mut owner, 1_000);
    assert_eq!(segment_puts_issued(&s, 2), 1, "the first freeze is free");

    s.advance_to(&mut owner, 2_000);
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2));
    s.advance_to(&mut owner, 100_999);
    assert_eq!(
        segment_puts_issued(&s, 3),
        0,
        "spaced 1/rate after the last"
    );
    assert_eq!(s.wakes.last(), Some(&Instant(101_000)));
    s.advance_to(&mut owner, 101_000);
    assert_eq!(segment_puts_issued(&s, 3), 1);
    assert_eq!(s.acks.len(), 2);
}

#[test]
fn max_put_rate_gates_a_full_batch_too() {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: 0,
        max_batch_ops: 2,
        max_put_rate: Some(10),
        ..cfg()
    });
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.advance_to(&mut owner, 10);
    for n in 2..=5 {
        s.submit(&mut owner, put_op(n, "a", b"x"), ClientTag(n as u64));
    }
    s.advance_to(&mut owner, 99_999);
    assert_eq!(segment_puts_issued(&s, 3), 0);
    s.run(&mut owner);
    assert_eq!(s.closed, None);
    assert_eq!(segment_sizes(&s), vec![1, 2, 2]);
    assert!(s.now.0 >= 200_000, "three segments need two intervals");
}

#[test]
fn target_ops_waits_while_ops_arrive() {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: 1_000,
        target_ops_per_segment: Some(10),
        ..cfg()
    });
    for i in 0..200u64 {
        s.advance_to(&mut owner, i * 1_000);
        s.submit(&mut owner, put_op(i as u32, "a", b"x"), ClientTag(i));
    }
    s.advance_to(&mut owner, 1_000_000);
    assert_eq!(s.closed, None);
    let sizes = segment_sizes(&s);
    assert_eq!(sizes.iter().sum::<usize>(), 200);
    let (settled, _) = sizes[1..].split_at(sizes.len() - 2);
    assert!(
        settled.iter().all(|&n| (9..=11).contains(&n)),
        "about 10 ops per segment, got {sizes:?}"
    );
}

#[test]
fn target_ops_bounded_by_window_max() {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: 1_000,
        window_max_us: 300_000,
        target_ops_per_segment: Some(10),
        ..cfg()
    });
    for i in 0..3u64 {
        s.advance_to(&mut owner, i * 10_000_000);
        s.submit(&mut owner, put_op(i as u32, "a", b"x"), ClientTag(i));
    }
    assert_eq!(
        s.wakes.last(),
        Some(&Instant(20_000_000 + 300_000)),
        "1 op per 10 s would want 100 s; the cap wins"
    );
    s.advance_to(&mut owner, 20_299_999);
    assert_eq!(s.acks.len(), 2);
    s.advance_to(&mut owner, 20_300_000);
    assert_eq!(s.acks.len(), 3);
}

#[test]
fn defaults_unchanged_behaviour_when_none() {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: WINDOW,
        ..cfg()
    });
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    assert_eq!(s.wakes.last(), Some(&Instant(WINDOW)));
    s.advance_to(&mut owner, WINDOW);
    // Straight after a freeze, the next window is still just `window_us`.
    s.submit(&mut owner, put_op(2, "a", b"2"), ClientTag(2));
    assert_eq!(s.wakes.last(), Some(&Instant(2 * WINDOW)));
    s.advance_to(&mut owner, 2 * WINDOW);
    assert_eq!(segment_sizes(&s), vec![1, 1]);
}

/// Mean ops per segment (settled ones) for arrivals with the given repeating gaps.
fn mean_ops_per_segment(gaps: &[u64], n: u64) -> f64 {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: 1_000,
        target_ops_per_segment: Some(10),
        ..cfg()
    });
    let mut t = 0;
    for i in 0..n {
        s.advance_to(&mut owner, t);
        s.submit(&mut owner, put_op(i as u32, "a", b"x"), ClientTag(i));
        t += gaps[i as usize % gaps.len()];
    }
    s.advance_to(&mut owner, t + 2_000_000);
    let sizes = segment_sizes(&s);
    assert_eq!(sizes.iter().sum::<usize>(), n as usize);
    n as f64 / sizes.len() as f64
}

/// Irregular arrivals with a 1 ms mean gap: an estimator averaging instantaneous rates reads
/// the rate high and gets about 5 ops per segment; averaging gaps gets about 10.
#[test]
fn target_ops_holds_under_irregular_arrivals() {
    let alternating = mean_ops_per_segment(&[100, 1_900], 2_000);
    assert!(
        (9.0..=12.0).contains(&alternating),
        "alternating: {alternating}"
    );
    // A fixed exponential-ish sequence (inverse CDF at a stride through the unit interval).
    let gaps: Vec<u64> = (0..97u64)
        .map(|i| {
            let u = ((i * 61 + 7) % 97 + 1) as f64 / 98.0;
            (-(1.0 - u).ln() * 1_000.0).max(1.0) as u64
        })
        .collect();
    let mean = gaps.iter().sum::<u64>() as f64 / gaps.len() as f64;
    assert!((800.0..1_200.0).contains(&mean), "mean gap {mean}");
    let expo = mean_ops_per_segment(&gaps, 5_000);
    assert!((8.0..=13.0).contains(&expo), "exponential-ish: {expo}");
}

/// Resubmits acked at once do not count as arrivals.
#[test]
fn target_ops_ignores_ops_that_never_reach_the_batch() {
    let cfg = OwnerConfig {
        window_us: 1_000,
        target_ops_per_segment: Some(10),
        ..cfg()
    };
    let (mut s, mut owner) = serving_with(cfg.clone());
    s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(1));
    s.advance_to(&mut owner, 1_000);
    for i in 0..50u64 {
        s.advance_to(&mut owner, 2_000 + i);
        s.submit(&mut owner, put_op(1, "a", b"x"), ClientTag(100 + i));
    }
    // The gap is between the two real arrivals (0 and 10 ms), so the window is 10 gaps.
    s.advance_to(&mut owner, 10_000);
    s.submit(&mut owner, put_op(2, "a", b"y"), ClientTag(2));
    assert_eq!(s.wakes.last(), Some(&Instant(110_000)));
}

/// An op that overflows the byte cap while the rate cap holds the freeze does not wait out the
/// window: the batch freezes as soon as the cap allows.
#[test]
fn byte_overflow_under_rate_cap_freezes_at_the_gate() {
    let (mut s, mut owner) = serving_with(OwnerConfig {
        window_us: 500_000,
        max_put_rate: Some(10),
        max_batch_bytes: 1_000,
        ..cfg()
    });
    s.submit(&mut owner, put_op(1, "a", b"1"), ClientTag(1));
    s.advance_to(&mut owner, 500_000); // freezes; the next may freeze from 600,000
    s.advance_to(&mut owner, 510_000);
    s.submit(&mut owner, put_op(2, "b", b"2"), ClientTag(2));
    s.advance_to(&mut owner, 520_000);
    s.submit(&mut owner, put_op(3, "c", &[7u8; 900]), ClientTag(3));
    assert_eq!(
        s.wakes.last(),
        Some(&Instant(600_000)),
        "the gate, not the window"
    );
    s.advance_to(&mut owner, 600_000);
    assert_eq!(
        segment_sizes(&s),
        vec![1, 1],
        "op 2 froze alone at the gate"
    );
}

// ---- Committed notices (compaction-retention spec section 2.1) ----------------------------

/// The landed slots and their stored bytes, from `from` on.
fn stored_from(s: &ScriptedStorage, from: u64) -> Vec<(SegNo, Bytes)> {
    s.objects
        .iter()
        .filter(|(k, _)| k.as_str().contains("/log/"))
        .filter_map(|(k, b)| keys::parse_number(k).map(|n| (SegNo(n), b.clone())))
        .filter(|(n, _)| n.0 >= from)
        .collect()
}

/// One `Committed` per landed segment, in order, with the bytes that were put: the fence, each
/// batch (also when the slot rule learns it landed), and an absorbed predecessor.
#[test]
fn owner_emits_committed_notices() {
    let (mut s, mut owner) = serving();
    assert_eq!(s.committed, stored_from(&s, 1), "the fence");
    assert_eq!(s.committed.len(), 1);

    for n in 1..=2 {
        s.submit(&mut owner, put_op(n, "a", b"v"), ClientTag(n as u64));
        s.run(&mut owner);
    }
    // A put that landed but answered Ambiguous: the slot rule finds it ours.
    s.on(
        |r| is_put_to(r, &log_key(4)),
        Action::ApplyThen(StorageResponse::Put(Err(StorageError::Ambiguous))),
    );
    s.submit(&mut owner, put_op(3, "b", b"w"), ClientTag(3));
    s.run(&mut owner);
    assert_eq!(s.acks.len(), 3);
    assert_eq!(s.committed, stored_from(&s, 1), "fence and three batches");
    assert_eq!(s.committed.len(), 4);

    // A predecessor wins our fence's slot: it is absorbed, then our fence lands next.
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
    let k = log_key(2);
    let zb = zombie.bytes.clone();
    s.on(
        move |r| is_put_to(r, &log_key(2)),
        Action::Before(Box::new(move |objs| {
            objs.insert(k, zb);
        })),
    );
    let owner = s.start(cfg(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    assert_eq!(s.committed.len(), 2, "{:?}", s.committed);
    assert_eq!(s.committed[0], (SegNo(2), zombie.bytes));
    assert_eq!(s.committed, stored_from(&s, 2));
}
