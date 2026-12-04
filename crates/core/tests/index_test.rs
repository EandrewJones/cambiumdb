use bytes::Bytes;
use cambiumdb_core::index::{fetch_for, replay, Index};
use cambiumdb_core::types::*;
use std::collections::BTreeMap;

fn ns() -> Namespace {
    Namespace::new("n").unwrap()
}
fn p(s: &str) -> Path {
    Path::new(s).unwrap()
}
fn oid(n: u8) -> OpId {
    OpId::new(0, [n; 10])
}
fn at(t: u64, n: u8) -> OpId {
    OpId::new(t, [n; 10])
}
fn committed_at(id: OpId, seq: u64) -> LogEntry {
    LogEntry {
        op_id: id,
        origin: "t".into(),
        status: LogStatus::Committed { seq: Seq(seq) },
        updates: BTreeMap::from([(p("a"), put(0..1))]),
        reads: BTreeMap::new(),
    }
}
/// Segment `no` committing one entry per id (seqs follow `first`), declaring `cutoff`.
fn seg_cut(no: u64, first: u64, ids: &[OpId], cutoff: u64) -> Segment {
    let entries: Vec<LogEntry> = ids
        .iter()
        .zip(first..)
        .map(|(id, seq)| committed_at(*id, seq))
        .collect();
    let mut s = seg(no, first, first + ids.len() as u64 - 1, [0; 32], entries);
    s.header.expiry_cutoff_ms = cutoff;
    s
}
fn put(range: std::ops::Range<u32>) -> LoggedUpdate {
    LoggedUpdate::Put {
        content: Content::Inline {
            bytes: Bytes::from(vec![0u8; range.end as usize]),
            range,
            crc32c: 0,
        },
        metadata: Metadata::new(),
    }
}
fn committed(n: u8, seq: u64, ups: Vec<(&str, LoggedUpdate)>) -> LogEntry {
    LogEntry {
        op_id: oid(n),
        origin: "t".into(),
        status: LogStatus::Committed { seq: Seq(seq) },
        updates: ups.into_iter().map(|(k, v)| (p(k), v)).collect(),
        reads: BTreeMap::new(),
    }
}
fn seg(no: u64, first: u64, last: u64, prev: [u8; 32], entries: Vec<LogEntry>) -> Segment {
    Segment {
        header: SegmentHeader {
            namespace: ns(),
            segment: SegNo(no),
            epoch: Epoch(1),
            writer: WriterToken {
                instance: InstanceId([1; 16]),
                batch: no,
            },
            first_seq: Seq(first),
            last_seq: Seq(last),
            prev_hash: prev,
            expiry_cutoff_ms: 0,
        },
        entries,
    }
}
fn h(n: u8) -> [u8; 32] {
    [n; 32]
}

/// seq1 put a, seq2 put b, seq3 delete a
fn three() -> Vec<(Segment, [u8; 32])> {
    vec![
        (
            seg(
                1,
                1,
                2,
                [0; 32],
                vec![
                    committed(1, 1, vec![("a", put(0..3))]),
                    committed(2, 2, vec![("b", put(3..5))]),
                ],
            ),
            h(11),
        ),
        (
            seg(
                2,
                3,
                3,
                h(11),
                vec![committed(3, 3, vec![("a", LoggedUpdate::Delete)])],
            ),
            h(12),
        ),
    ]
}

fn index() -> Index {
    replay(None, three()).unwrap()
}

#[test]
fn absent_holds_for_never_written_and_tombstone() {
    let i = index();
    assert!(i.check(&p("never"), &Requirement::Absent).is_ok());
    assert!(i.check(&p("a"), &Requirement::Absent).is_ok());
    let e = i.check(&p("b"), &Requirement::Absent).unwrap_err();
    assert_eq!(e.actual, Seq(2));
    assert!(e.actual_live);
}

#[test]
fn exists_only_for_live() {
    let i = index();
    assert!(i.check(&p("b"), &Requirement::Exists).is_ok());
    let e = i.check(&p("a"), &Requirement::Exists).unwrap_err();
    assert_eq!(e.actual, Seq(3));
    assert!(!e.actual_live);
    let e = i.check(&p("never"), &Requirement::Exists).unwrap_err();
    assert_eq!(e.actual, Seq(0));
    assert!(!e.actual_live);
}

#[test]
fn version_is_matches_tombstone_seq_and_zero() {
    let i = index();
    assert!(i
        .check(&p("never"), &Requirement::VersionIs(Seq(0)))
        .is_ok());
    assert!(i.check(&p("a"), &Requirement::VersionIs(Seq(3))).is_ok());
    assert!(i.check(&p("b"), &Requirement::VersionIs(Seq(2))).is_ok());
    assert!(i.check(&p("b"), &Requirement::VersionIs(Seq(1))).is_err());
    assert_eq!(i.version(&p("a")), Seq(3));
    assert_eq!(i.version(&p("never")), Seq(0));
}

#[test]
fn rejected_entries_do_not_change_state_but_record_outcome() {
    let rec = ConflictRecord { failed: vec![] };
    let rejected = LogEntry {
        op_id: oid(9),
        origin: "t".into(),
        status: LogStatus::Rejected {
            record: rec.clone(),
        },
        updates: [(p("z"), put(0..1))].into_iter().collect(),
        reads: BTreeMap::new(),
    };
    let mut i = Index::empty();
    i.apply_segment(&seg(
        1,
        1,
        1,
        [0; 32],
        vec![committed(1, 1, vec![("a", put(0..1))]), rejected],
    ))
    .unwrap();
    assert!(i.get(&p("z")).is_none());
    assert_eq!(i.outcomes()[&oid(9)], Outcome::Conflict { record: rec });
    assert_eq!(i.outcomes()[&oid(1)], Outcome::Committed { seq: Seq(1) });
    assert_eq!(i.last_seq(), Seq(1));
    assert_eq!(i.last_segment(), SegNo(1));
}

#[test]
fn apply_rejects_seq_gap() {
    let mut i = Index::empty();
    assert!(i
        .apply_segment(&seg(
            1,
            2,
            2,
            [0; 32],
            vec![committed(1, 2, vec![("a", put(0..1))])]
        ))
        .is_err());
    assert_eq!(i, Index::empty());
}

#[test]
fn apply_rejects_segment_gap() {
    let mut i = Index::empty();
    assert!(i
        .apply_segment(&seg(
            2,
            1,
            1,
            [0; 32],
            vec![committed(1, 1, vec![("a", put(0..1))])]
        ))
        .is_err());
}

#[test]
fn replay_checks_hash_chain() {
    assert!(replay(None, three()).is_ok());
    let mut bad = three();
    bad[1].0.header.prev_hash = h(99);
    assert!(replay(None, bad).is_err());
    let mut bad = three();
    bad[0].0.header.prev_hash = h(1);
    assert!(replay(None, bad).is_err());
}

#[test]
fn replay_from_checkpoint_equals_replay_from_scratch() {
    let all = three();
    let first = replay(None, vec![all[0].clone()]).unwrap();
    let ck = first.to_checkpoint(&ns());
    assert_eq!(Index::from_checkpoint(&ck).to_checkpoint(&ns()), ck);
    let from_ck = replay(Some(ck), vec![all[1].clone()]).unwrap();
    assert_eq!(from_ck, replay(None, all).unwrap());
    assert_eq!(from_ck.last_hash(), h(12));
    assert_eq!(from_ck.epoch_seen_max(), Epoch(1));
}

#[test]
fn fetch_for_inline_gives_segment_key_and_range() {
    let i = index();
    let (k, r) = fetch_for(&ns(), i.get(&p("b")).unwrap()).unwrap();
    assert_eq!(k.as_str(), "ns/n/log/00000000000000000001");
    assert_eq!(r, Some(3..5));
}

#[test]
fn fetch_for_blob_gives_blob_key() {
    let e = Entry {
        version: Seq(1),
        location: Location::Blob {
            segment: SegNo(3),
            hash: [0xab; 32],
        },
        metadata: Metadata::new(),
        size: 9,
    };
    let (k, r) = fetch_for(&ns(), &e).unwrap();
    assert_eq!(
        k.as_str(),
        format!("ns/n/blob/00000000000000000003/{}", "ab".repeat(32))
    );
    assert_eq!(r, None);
}

#[test]
fn fetch_for_blob_uses_segment() {
    let at = |n: u64| Entry {
        version: Seq(1),
        location: Location::Blob {
            segment: SegNo(n),
            hash: [0xcd; 32],
        },
        metadata: Metadata::new(),
        size: 1,
    };
    let (k5, _) = fetch_for(&ns(), &at(5)).unwrap();
    let (k6, _) = fetch_for(&ns(), &at(6)).unwrap();
    assert_ne!(k5, k6);
    assert!(k5.as_str().contains("/blob/00000000000000000005/"));
    assert!(k6.as_str().contains("/blob/00000000000000000006/"));
}

#[test]
fn summary_lists_pinned_and_written_blobs() {
    let blob = |hash: u8, size: u64| LoggedUpdate::Put {
        content: Content::Blob {
            hash: h(hash),
            size,
        },
        metadata: Metadata::new(),
    };
    let segs = vec![
        (
            seg(
                1,
                1,
                2,
                [0; 32],
                vec![
                    committed(1, 1, vec![("a", blob(0xa1, 9)), ("c", blob(0xa1, 9))]),
                    committed(2, 2, vec![("b", blob(0xb2, 9))]),
                ],
            ),
            h(11),
        ),
        (
            seg(
                2,
                3,
                4,
                h(11),
                vec![
                    committed(3, 3, vec![("a", blob(0xa3, 9))]),
                    committed(4, 4, vec![("b", LoggedUpdate::Delete)]),
                ],
            ),
            h(12),
        ),
    ];
    let mut segs = segs;
    // Segment 3 overwrites c with an inline put: its blob leaves pinned_blobs.
    segs.push((
        seg(
            3,
            5,
            5,
            h(12),
            vec![committed(5, 5, vec![("c", put(0..3))])],
        ),
        h(13),
    ));
    let before = replay(None, segs[..2].to_vec()).unwrap();
    assert_eq!(
        before.pinned_blobs(),
        vec![(SegNo(1), h(0xa1)), (SegNo(2), h(0xa3))]
    );
    let idx = replay(None, segs).unwrap();
    // Live: a -> (2, a3). c -> (1, a1) was replaced inline; b was deleted; a's first blob was
    // overwritten. blobs_written still lists everything the segments wrote.
    let written = vec![
        (SegNo(1), h(0xa1)),
        (SegNo(1), h(0xb2)),
        (SegNo(2), h(0xa3)),
    ];
    let s = idx.summary([9; 32], SegNo(0), written.clone());
    assert_eq!(s.pinned_blobs, vec![(SegNo(2), h(0xa3))]);
    assert_eq!(s.blobs_written, written);
}

#[test]
fn fetch_for_tombstone_is_none() {
    let i = index();
    assert!(fetch_for(&ns(), i.get(&p("a")).unwrap()).is_none());
}

fn fence(no: u64, first: u64, last: u64, epoch: u64, prev: [u8; 32]) -> Segment {
    let mut s = seg(no, first, last, prev, vec![]);
    s.header.epoch = Epoch(epoch);
    s
}

#[test]
fn fence_segment_applies() {
    let mut i = index();
    i.apply_segment(&fence(3, 4, 3, 1, h(12))).unwrap();
    assert_eq!(i.last_seq(), Seq(3));
    assert_eq!(i.last_segment(), SegNo(3));
    let mut i = index();
    i.apply_segment(&fence(3, 4, 3, 7, h(12))).unwrap();
    assert_eq!(i.epoch_seen_max(), Epoch(7));
    // a fence whose last_seq claims seqs it does not carry is corrupt
    assert!(index().apply_segment(&fence(3, 4, 4, 1, h(12))).is_err());
}

#[test]
fn skipped_seq_is_corrupt() {
    let mut i = Index::empty();
    // last_seq 5 but only seq 1 committed
    let s = seg(
        1,
        1,
        5,
        [0; 32],
        vec![committed(1, 1, vec![("a", put(0..1))])],
    );
    assert!(i.apply_segment(&s).is_err());
    // seq 1 then 3
    let s = seg(
        1,
        1,
        3,
        [0; 32],
        vec![
            committed(1, 1, vec![("a", put(0..1))]),
            committed(2, 3, vec![("b", put(0..1))]),
        ],
    );
    assert!(i.apply_segment(&s).is_err());
    assert_eq!(i, Index::empty());
}

#[test]
fn duplicate_seq_is_corrupt() {
    let mut i = Index::empty();
    let s = seg(
        1,
        1,
        2,
        [0; 32],
        vec![
            committed(1, 1, vec![("a", put(0..1))]),
            committed(2, 1, vec![("b", put(0..1))]),
        ],
    );
    assert!(i.apply_segment(&s).is_err());
}

#[test]
fn duplicate_op_id_is_corrupt() {
    // within a segment
    let mut i = Index::empty();
    let s = seg(
        1,
        1,
        2,
        [0; 32],
        vec![
            committed(1, 1, vec![("a", put(0..1))]),
            committed(1, 2, vec![("b", put(0..1))]),
        ],
    );
    assert!(i.apply_segment(&s).is_err());
    assert_eq!(i, Index::empty());
    // across segments
    let mut dup = three();
    dup[1].0.entries = vec![committed(1, 3, vec![("a", LoggedUpdate::Delete)])];
    assert!(replay(None, dup).is_err());
    // against a checkpoint's outcomes
    let ck = replay(None, vec![three()[0].clone()])
        .unwrap()
        .to_checkpoint(&ns());
    let mut next = three()[1].clone();
    next.0.entries = vec![committed(2, 3, vec![("a", LoggedUpdate::Delete)])];
    assert!(replay(Some(ck), vec![next]).is_err());
}

#[test]
fn epoch_decrease_is_corrupt() {
    let mut i = Index::empty();
    let mut s1 = seg(
        1,
        1,
        1,
        [0; 32],
        vec![committed(1, 1, vec![("a", put(0..1))])],
    );
    s1.header.epoch = Epoch(5);
    i.apply_segment(&s1).unwrap();
    let mut s2 = seg(2, 2, 2, h(1), vec![committed(2, 2, vec![("b", put(0..1))])]);
    s2.header.epoch = Epoch(4);
    assert!(i.apply_segment(&s2).is_err());
    s2.header.epoch = Epoch(5);
    assert!(i.apply_segment(&s2).is_ok());
}

#[test]
fn apply_copies_inline_crc_into_location() {
    let mut put = put(0..3);
    if let LoggedUpdate::Put {
        content: Content::Inline { crc32c, .. },
        ..
    } = &mut put
    {
        *crc32c = 0xdead_beef;
    }
    let i = replay(
        None,
        vec![(
            seg(1, 1, 1, [0; 32], vec![committed(1, 1, vec![("a", put)])]),
            h(11),
        )],
    )
    .unwrap();
    match &i.get(&p("a")).unwrap().location {
        Location::Inline { crc32c, .. } => assert_eq!(*crc32c, 0xdead_beef),
        other => panic!("expected inline location, got {other:?}"),
    }
}

#[test]
fn cutoff_never_decreases() {
    let mut idx = Index::empty();
    idx.apply_segment(&seg_cut(1, 1, &[at(20, 1)], 10)).unwrap();
    assert_eq!(idx.expiry_cutoff_ms(), 10);
    idx.apply_segment(&seg_cut(2, 2, &[at(20, 2)], 5)).unwrap();
    assert_eq!(idx.expiry_cutoff_ms(), 10);
}

#[test]
fn prunes_outcomes_below_cutoff() {
    let mut idx = Index::empty();
    idx.apply_segment(&seg_cut(1, 1, &[at(1, 1), at(5, 2), at(9, 3)], 0))
        .unwrap();
    assert_eq!(idx.outcomes().len(), 3);
    // A raised cutoff with no new entries (a fence) prunes too.
    let mut fence = seg(2, 4, 3, [0; 32], vec![]);
    fence.header.expiry_cutoff_ms = 6;
    idx.apply_segment(&fence).unwrap();
    assert_eq!(
        idx.outcomes().keys().copied().collect::<Vec<_>>(),
        [at(9, 3)]
    );
    // The cutoff itself is kept: only strictly older ids go.
    let mut idx = Index::empty();
    idx.apply_segment(&seg_cut(1, 1, &[at(5, 1), at(6, 2)], 6))
        .unwrap();
    assert_eq!(
        idx.outcomes().keys().copied().collect::<Vec<_>>(),
        [at(6, 2)]
    );
}

#[test]
fn rejects_expired_id_in_log() {
    let mut idx = Index::empty();
    idx.apply_segment(&seg_cut(1, 1, &[at(9, 1)], 6)).unwrap();
    let before = idx.clone();
    let err = idx
        .apply_segment(&seg_cut(2, 2, &[at(3, 2)], 6))
        .unwrap_err();
    assert_eq!(err.reason, "expired op_id in log");
    assert_eq!(idx, before);
}

#[test]
fn same_segment_old_id_allowed() {
    let mut idx = Index::empty();
    idx.apply_segment(&seg_cut(1, 1, &[at(3, 1), at(9, 2)], 6))
        .unwrap();
    assert_eq!(
        idx.outcomes().keys().copied().collect::<Vec<_>>(),
        [at(9, 2)]
    );
    assert_eq!(idx.last_seq(), Seq(2));
}

#[test]
fn checkpoint_carries_cutoff() {
    let mut idx = Index::empty();
    idx.apply_segment(&seg_cut(1, 1, &[at(9, 1)], 6)).unwrap();
    let back = Index::from_checkpoint(&idx.to_checkpoint(&ns()));
    assert_eq!(back.expiry_cutoff_ms(), 6);
    assert_eq!(back, idx);
}

/// One segment per epoch in `epochs`, each committing one put, hash-chained.
fn epoch_chain(epochs: &[u64]) -> Vec<(Segment, [u8; 32])> {
    let mut prev = [0; 32];
    epochs
        .iter()
        .zip(1u64..)
        .map(|(e, no)| {
            let mut s = seg(
                no,
                no,
                no,
                prev,
                vec![committed(no as u8, no, vec![("a", put(0..1))])],
            );
            s.header.epoch = Epoch(*e);
            prev = h(no as u8 + 100);
            (s, prev)
        })
        .collect()
}

#[test]
fn epoch_starts_records_fences() {
    let idx = replay(None, epoch_chain(&[1, 1, 2, 2, 3])).unwrap();
    assert_eq!(idx.epoch_starts(), &[SegNo(1), SegNo(3), SegNo(5)]);
    // Survives a checkpoint round trip, and keeps growing after it.
    let mut resumed = Index::from_checkpoint(&idx.to_checkpoint(&ns()));
    assert_eq!(resumed.epoch_starts(), idx.epoch_starts());
    let mut s = seg(
        6,
        6,
        6,
        h(105),
        vec![committed(6, 6, vec![("a", put(0..1))])],
    );
    s.header.epoch = Epoch(4);
    resumed.apply_chained(&s, h(106)).unwrap();
    assert_eq!(
        resumed.epoch_starts(),
        &[SegNo(1), SegNo(3), SegNo(5), SegNo(6)]
    );
}

#[test]
fn pinned_segments_follow_overwrites_and_deletes() {
    // three(): a@1, b@1, then a deleted in segment 2.
    let idx = index();
    assert_eq!(idx.pinned_segments().collect::<Vec<_>>(), vec![SegNo(1)]);
    let mut idx = replay(None, epoch_chain(&[1, 1])).unwrap();
    // "a" was overwritten by segment 2, so segment 1 is no longer pinned.
    assert_eq!(idx.pinned_segments().collect::<Vec<_>>(), vec![SegNo(2)]);
    let del = seg(
        3,
        3,
        3,
        h(102),
        vec![committed(3, 3, vec![("a", LoggedUpdate::Delete)])],
    );
    idx.apply_chained(&del, h(103)).unwrap();
    assert_eq!(idx.pinned_segments().count(), 0);
}

#[test]
fn summary_reflects_index() {
    let idx = index();
    let s = idx.summary([9; 32], SegNo(0), vec![(SegNo(1), [5; 32])]);
    assert_eq!((s.segment, s.last_seq), (SegNo(2), Seq(3)));
    assert_eq!(s.checkpoint_sha256, [9; 32]);
    assert_eq!(s.pinned_segments, vec![SegNo(1)]);
    assert_eq!(s.epoch_starts, vec![SegNo(1)]);
    assert_eq!(s.blobs_written, vec![(SegNo(1), [5; 32])]);
    assert_eq!(s.covers_from, SegNo(0));
    assert!(s.pinned_blobs.is_empty());
}
