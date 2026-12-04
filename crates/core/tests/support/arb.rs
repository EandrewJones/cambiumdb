//! proptest strategies for the data model. Every value is accepted by the encoders; inline
//! `range`/`crc32c` are left at 0 because the encoder fills them (compare against
//! `encode_segment_filled`).
#![allow(dead_code)]

use bytes::Bytes;
use cambiumdb_core::types::*;
use proptest::collection::{btree_map, vec};
use proptest::prelude::*;

const PATH_POOL: [&str; 6] = ["a", "b", "dir/c", "dir/d", "dir/sub/e", "f.txt"];

pub fn path() -> impl Strategy<Value = Path> {
    proptest::sample::select(PATH_POOL.to_vec()).prop_map(|s| Path::new(s).unwrap())
}

pub fn namespace() -> impl Strategy<Value = Namespace> {
    "[a-z0-9._-]{1,16}".prop_filter_map("namespace rules", |s| Namespace::new(&s).ok())
}

fn seq() -> impl Strategy<Value = Seq> {
    any::<u64>().prop_map(Seq)
}

pub fn op_id() -> impl Strategy<Value = OpId> {
    any::<[u8; 16]>().prop_map(OpId)
}

pub fn requirement() -> impl Strategy<Value = Requirement> {
    prop_oneof![
        seq().prop_map(Requirement::VersionIs),
        Just(Requirement::Absent),
        Just(Requirement::Exists),
    ]
}

pub fn metadata() -> impl Strategy<Value = Metadata> {
    btree_map("[a-z]{1,8}", ".{0,24}", 0..4)
}

fn bytes_0_64() -> impl Strategy<Value = Bytes> {
    vec(any::<u8>(), 0..=64).prop_map(Bytes::from)
}

pub fn update() -> impl Strategy<Value = Update> {
    prop_oneof![
        (bytes_0_64(), metadata())
            .prop_map(|(content, metadata)| Update::Put { content, metadata }),
        Just(Update::Delete),
    ]
}

/// A valid op: 1-4 updates over the path pool, any requirements and reads.
pub fn op() -> impl Strategy<Value = Op> {
    (
        op_id(),
        "[a-z]{0,8}",
        btree_map(path(), requirement(), 0..=4),
        btree_map(path(), update(), 1..=4),
        btree_map(path(), seq(), 0..=3),
    )
        .prop_map(|(op_id, origin, requirements, updates, reads)| {
            let op = Op {
                op_id,
                origin,
                requirements,
                updates,
                reads,
            };
            op.validate().expect("strategy yields valid ops");
            op
        })
}

fn content() -> impl Strategy<Value = Content> {
    prop_oneof![
        bytes_0_64().prop_map(|bytes| Content::Inline {
            bytes,
            range: 0..0,
            crc32c: 0
        }),
        (any::<[u8; 32]>(), any::<u64>()).prop_map(|(hash, size)| Content::Blob { hash, size }),
    ]
}

fn logged_update() -> impl Strategy<Value = LoggedUpdate> {
    prop_oneof![
        (content(), metadata())
            .prop_map(|(content, metadata)| LoggedUpdate::Put { content, metadata }),
        Just(LoggedUpdate::Delete),
    ]
}

fn conflict_record() -> impl Strategy<Value = ConflictRecord> {
    vec(
        (path(), requirement(), seq(), any::<bool>()).prop_map(
            |(path, required, actual, actual_live)| FailedRequirement {
                path,
                required,
                actual,
                actual_live,
            },
        ),
        0..=3,
    )
    .prop_map(|failed| ConflictRecord { failed })
}

pub fn log_entry() -> impl Strategy<Value = LogEntry> {
    (
        op_id(),
        "[a-z]{0,8}",
        prop_oneof![
            seq().prop_map(|seq| LogStatus::Committed { seq }),
            conflict_record().prop_map(|record| LogStatus::Rejected { record }),
        ],
        btree_map(path(), logged_update(), 0..=4),
        btree_map(path(), seq(), 0..=3),
    )
        .prop_map(|(op_id, origin, status, updates, reads)| LogEntry {
            op_id,
            origin,
            status,
            updates,
            reads,
        })
}

/// Committed and rejected entries (0-5; none makes a fence segment).
pub fn segment() -> impl Strategy<Value = Segment> {
    (
        namespace(),
        any::<u64>(),
        any::<u64>(),
        (any::<[u8; 16]>(), any::<u64>()),
        seq(),
        seq(),
        any::<[u8; 32]>(),
        vec(log_entry(), 0..=5),
        any::<u64>(),
    )
        .prop_map(
            |(
                namespace,
                segment,
                epoch,
                (instance, batch),
                first_seq,
                last_seq,
                prev_hash,
                entries,
                expiry_cutoff_ms,
            )| {
                Segment {
                    header: SegmentHeader {
                        namespace,
                        segment: SegNo(segment),
                        epoch: Epoch(epoch),
                        writer: WriterToken {
                            instance: InstanceId(instance),
                            batch,
                        },
                        first_seq,
                        last_seq,
                        prev_hash,
                        expiry_cutoff_ms,
                    },
                    entries,
                }
            },
        )
}

fn location() -> impl Strategy<Value = Location> {
    prop_oneof![
        (any::<u64>(), any::<u32>(), any::<u32>(), any::<u32>()).prop_map(|(s, a, b, crc32c)| {
            Location::Inline {
                segment: SegNo(s),
                range: a.min(b)..a.max(b),
                crc32c,
            }
        }),
        (any::<u64>(), any::<[u8; 32]>()).prop_map(|(s, hash)| Location::Blob {
            segment: SegNo(s),
            hash
        }),
        Just(Location::Tombstone),
    ]
}

fn entry() -> impl Strategy<Value = Entry> {
    (seq(), location(), metadata(), any::<u64>()).prop_map(|(version, location, metadata, size)| {
        Entry {
            version,
            location,
            metadata,
            size,
        }
    })
}

fn outcome() -> impl Strategy<Value = Outcome> {
    prop_oneof![
        seq().prop_map(|seq| Outcome::Committed { seq }),
        conflict_record().prop_map(|record| Outcome::Conflict { record }),
        Just(Outcome::NotCommitted),
        Just(Outcome::Unknown),
    ]
}

pub fn checkpoint() -> impl Strategy<Value = Checkpoint> {
    (
        namespace(),
        any::<u64>(),
        seq(),
        any::<[u8; 32]>(),
        any::<u64>(),
        btree_map(path(), entry(), 0..=6),
        btree_map(op_id(), outcome(), 0..=5),
        any::<u64>(),
        proptest::collection::vec(any::<u64>().prop_map(SegNo), 0..=4),
    )
        .prop_map(
            |(
                namespace,
                segment,
                last_seq,
                last_hash,
                epoch,
                entries,
                outcomes,
                expiry_cutoff_ms,
                epoch_starts,
            )| Checkpoint {
                namespace,
                segment: SegNo(segment),
                last_seq,
                last_hash,
                epoch: Epoch(epoch),
                entries,
                outcomes,
                expiry_cutoff_ms,
                epoch_starts,
            },
        )
}

pub fn summary() -> impl Strategy<Value = CheckpointSummary> {
    let segs = || proptest::collection::vec(any::<u64>().prop_map(SegNo), 0..=4);
    let blobs =
        || proptest::collection::vec((any::<u64>().prop_map(SegNo), any::<[u8; 32]>()), 0..=3);
    (
        any::<u64>(),
        seq(),
        any::<[u8; 32]>(),
        segs(),
        blobs(),
        segs(),
        blobs(),
        any::<u64>(),
    )
        .prop_map(
            |(
                segment,
                last_seq,
                sha,
                pinned_segments,
                pinned_blobs,
                epoch_starts,
                blobs_written,
                from,
            )| {
                CheckpointSummary {
                    segment: SegNo(segment),
                    last_seq,
                    checkpoint_sha256: sha,
                    pinned_segments,
                    pinned_blobs,
                    epoch_starts,
                    blobs_written,
                    covers_from: SegNo(from),
                }
            },
        )
}
