use bytes::Bytes;
use grovefs_core::index::{fetch_for, replay, Index};
use grovefs_core::types::*;
use std::collections::BTreeMap;

fn ns() -> Namespace {
    Namespace::new("n").unwrap()
}
fn p(s: &str) -> Path {
    Path::new(s).unwrap()
}
fn oid(n: u8) -> OpId {
    OpId([n; 16])
}
fn put(range: std::ops::Range<u32>) -> LoggedUpdate {
    LoggedUpdate::Put {
        content: Content::Inline {
            bytes: Bytes::from(vec![0u8; range.end as usize]),
            range,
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
        location: Location::Blob { hash: [0xab; 32] },
        metadata: Metadata::new(),
        size: 9,
    };
    let (k, r) = fetch_for(&ns(), &e).unwrap();
    assert_eq!(k.as_str(), format!("ns/n/blob/{}", "ab".repeat(32)));
    assert_eq!(r, None);
}

#[test]
fn fetch_for_tombstone_is_none() {
    let i = index();
    assert!(fetch_for(&ns(), i.get(&p("a")).unwrap()).is_none());
}
