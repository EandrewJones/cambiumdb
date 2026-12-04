use bytes::Bytes;
use cambiumdb_core::encoding::*;
use cambiumdb_core::keys;
use cambiumdb_core::types::*;
use std::collections::BTreeMap;

fn ns() -> Namespace {
    Namespace::new("ns1").unwrap()
}
fn p(s: &str) -> Path {
    Path::new(s).unwrap()
}
fn header(first: u64, last: u64) -> SegmentHeader {
    SegmentHeader {
        namespace: ns(),
        segment: SegNo(7),
        epoch: Epoch(3),
        writer: WriterToken {
            instance: InstanceId([9; 16]),
            batch: 42,
        },
        first_seq: Seq(first),
        last_seq: Seq(last),
        prev_hash: [5; 32],
        expiry_cutoff_ms: 0,
    }
}
fn entry(id: u8, path: &str, payload: &[u8]) -> LogEntry {
    let mut updates = BTreeMap::new();
    updates.insert(
        p(path),
        LoggedUpdate::Put {
            content: Content::Inline {
                bytes: Bytes::copy_from_slice(payload),
                range: 0..0,
                crc32c: 0,
            },
            metadata: BTreeMap::from([("k".to_string(), "v".to_string())]),
        },
    );
    updates.insert(p("zz/gone"), LoggedUpdate::Delete);
    updates.insert(
        p("zz/blob"),
        LoggedUpdate::Put {
            content: Content::Blob {
                hash: [1; 32],
                size: 99,
            },
            metadata: BTreeMap::new(),
        },
    );
    LogEntry {
        op_id: OpId::new(0, [id; 10]),
        origin: "o".into(),
        status: LogStatus::Committed {
            seq: Seq(id as u64),
        },
        updates,
        reads: BTreeMap::from([(p("r"), Seq(1))]),
    }
}

#[test]
fn segment_round_trips_with_inline_ranges() {
    let seg = Segment {
        header: header(1, 2),
        entries: vec![entry(1, "a", b"hello"), entry(2, "b", b"world!!")],
    };
    let enc = encode_segment(&seg);
    let dec = decode_segment(&enc).unwrap();
    let mut seen = vec![];
    for (e_in, e_out) in seg.entries.iter().zip(&dec.entries) {
        for (path, u_in) in &e_in.updates {
            let u_out = &e_out.updates[path];
            if let (
                LoggedUpdate::Put {
                    content: Content::Inline { bytes, .. },
                    ..
                },
                LoggedUpdate::Put {
                    content:
                        Content::Inline {
                            bytes: b2, range, ..
                        },
                    ..
                },
            ) = (u_in, u_out)
            {
                assert_eq!(bytes, b2);
                assert_eq!(&enc[range.start as usize..range.end as usize], &bytes[..]);
                seen.push(range.clone());
            }
        }
    }
    assert_eq!(seen.len(), 2);
    // re-encoding the decoded segment is stable
    assert_eq!(encode_segment(&dec), enc);
    assert_eq!(segment_hash(&enc).len(), 32);
}

#[test]
fn fence_segment_round_trips_with_no_entries() {
    let seg = Segment {
        header: header(5, 4),
        entries: vec![],
    };
    let enc = encode_segment(&seg);
    assert_eq!(decode_segment(&enc).unwrap(), seg);
}

#[test]
fn flipped_body_byte_fails_crc() {
    let seg = Segment {
        header: header(1, 1),
        entries: vec![entry(1, "a", b"hello")],
    };
    let enc = encode_segment(&seg);
    for i in 9..enc.len() {
        let mut bad = enc.to_vec();
        bad[i] ^= 0x01;
        assert!(decode_segment(&bad).is_err(), "byte {i}");
    }
}

#[test]
fn wrong_magic_or_version_is_corrupt() {
    let seg = Segment {
        header: header(5, 4),
        entries: vec![],
    };
    let enc = encode_segment(&seg).to_vec();
    let mut m = enc.clone();
    m[0] = b'X';
    assert!(decode_segment(&m).is_err());
    let mut v = enc.clone();
    v[4] = 4;
    assert!(decode_segment(&v).is_err());
    assert!(decode_segment(&enc[..3]).is_err());
    assert!(decode_segment(&[]).is_err());
}

#[test]
fn checkpoint_round_trips_including_outcomes() {
    let mut entries = BTreeMap::new();
    entries.insert(
        p("a"),
        Entry {
            version: Seq(3),
            location: Location::Inline {
                segment: SegNo(2),
                range: 10..20,
                crc32c: 0,
            },
            metadata: BTreeMap::new(),
            size: 10,
        },
    );
    entries.insert(
        p("b"),
        Entry {
            version: Seq(4),
            location: Location::Tombstone,
            metadata: BTreeMap::new(),
            size: 0,
        },
    );
    let mut outcomes = BTreeMap::new();
    outcomes.insert(OpId::new(0, [1; 10]), Outcome::Committed { seq: Seq(3) });
    outcomes.insert(OpId::new(0, [2; 10]), Outcome::NotCommitted);
    outcomes.insert(
        OpId::new(0, [3; 10]),
        Outcome::Conflict {
            record: ConflictRecord {
                failed: vec![FailedRequirement {
                    path: p("a"),
                    required: Requirement::Absent,
                    actual: Seq(3),
                    actual_live: true,
                }],
            },
        },
    );
    let ck = Checkpoint {
        namespace: ns(),
        segment: SegNo(9),
        last_seq: Seq(4),
        last_hash: [7; 32],
        epoch: Epoch(1),
        entries,
        outcomes,
        expiry_cutoff_ms: 0,
        epoch_starts: vec![SegNo(1), SegNo(7)],
    };
    let enc = encode_checkpoint(&ck);
    assert_eq!(decode_checkpoint(&enc).unwrap(), ck);
    let mut bad = enc.to_vec();
    let last = bad.len() - 1;
    bad[last] ^= 1;
    assert!(decode_checkpoint(&bad).is_err());
}

#[test]
fn keys_are_zero_padded_to_20_digits() {
    let k = keys::log(&ns(), SegNo(7));
    assert_eq!(k.as_str(), "ns/ns1/log/00000000000000000007");
    assert_eq!(keys::parse_number(&k), Some(7));
    assert_eq!(
        keys::epoch(&ns(), Epoch(1)).as_str(),
        "ns/ns1/epoch/00000000000000000001"
    );
    assert_eq!(
        keys::ckpt(&ns(), SegNo(u64::MAX), Seq(3)).as_str(),
        "ns/ns1/ckpt/18446744073709551615-00000000000000000003"
    );
    assert!(k.as_str().starts_with(keys::log_prefix(&ns()).as_str()));
    assert_eq!(keys::epoch_prefix(&ns()).as_str(), "ns/ns1/epoch/");
    assert_eq!(keys::ckpt_prefix(&ns()).as_str(), "ns/ns1/ckpt/");
    assert_eq!(
        keys::parse_number(&keys::blob(&ns(), SegNo(1), &[0; 32])),
        None
    );
}

#[test]
fn blob_key_is_lowercase_hex() {
    let mut h = [0u8; 32];
    h[0] = 0xAB;
    h[31] = 0x0F;
    let k = keys::blob(&ns(), SegNo(7), &h);
    assert_eq!(
        k.as_str(),
        format!("ns/ns1/blob/00000000000000000007/ab{}0f", "00".repeat(30))
    );
    assert_eq!(keys::parse_blob(&k), Some((SegNo(7), h)));
}

#[test]
fn encode_filled_ranges_match_buffer() {
    let seg = Segment {
        header: header(1, 2),
        entries: vec![entry(1, "a", b"hello"), entry(2, "b", b"world!!")],
    };
    let (bytes, filled) = encode_segment_filled(&seg);
    assert_eq!(bytes, encode_segment(&seg));
    assert_eq!(decode_segment(&bytes).unwrap(), filled);
    let mut n = 0;
    for e in &filled.entries {
        for u in e.updates.values() {
            if let LoggedUpdate::Put {
                content:
                    Content::Inline {
                        bytes: payload,
                        range,
                        ..
                    },
                ..
            } = u
            {
                assert_eq!(
                    &bytes[range.start as usize..range.end as usize],
                    &payload[..]
                );
                n += 1;
            }
        }
    }
    assert_eq!(n, 2);
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn golden_inline_segment() -> Segment {
    let mut updates = BTreeMap::new();
    updates.insert(
        p("a"),
        LoggedUpdate::Put {
            content: Content::Inline {
                bytes: Bytes::from_static(b"hi"),
                range: 0..0,
                crc32c: 0,
            },
            metadata: BTreeMap::from([("k".to_string(), "v".to_string())]),
        },
    );
    let committed = LogEntry {
        op_id: OpId::new(0, [1; 10]),
        origin: "o".into(),
        status: LogStatus::Committed { seq: Seq(1) },
        updates,
        reads: BTreeMap::new(),
    };
    let rejected = LogEntry {
        op_id: OpId::new(0, [2; 10]),
        origin: "o".into(),
        status: LogStatus::Rejected {
            record: ConflictRecord {
                failed: vec![FailedRequirement {
                    path: p("a"),
                    required: Requirement::VersionIs(Seq(5)),
                    actual: Seq(1),
                    actual_live: true,
                }],
            },
        },
        updates: BTreeMap::from([(p("b"), LoggedUpdate::Delete)]),
        reads: BTreeMap::from([(p("a"), Seq(1))]),
    };
    Segment {
        header: header(1, 1),
        entries: vec![committed, rejected],
    }
}

fn golden_checkpoint() -> Checkpoint {
    Checkpoint {
        namespace: ns(),
        segment: SegNo(2),
        last_seq: Seq(3),
        last_hash: [4; 32],
        epoch: Epoch(1),
        entries: BTreeMap::from([(
            p("a"),
            Entry {
                version: Seq(3),
                location: Location::Inline {
                    segment: SegNo(2),
                    range: 10..12,
                    crc32c: crc32c::crc32c(b"hi"),
                },
                metadata: BTreeMap::new(),
                size: 2,
            },
        )]),
        outcomes: BTreeMap::from([(OpId::new(0, [1; 10]), Outcome::Committed { seq: Seq(3) })]),
        expiry_cutoff_ms: 0,
        epoch_starts: vec![],
    }
}

// Pinned on-disk bytes. If these fail, the stored format changed (field/variant order of a
// serde type, postcard, or the framing): that breaks every existing segment and checkpoint.
const GOLDEN_FENCE: &str = "4344424c03c7040c193b000000036e73310703090909090909090909090909090909092a050405050505050505050505050505050505050505050505050505050505050505050000";
const GOLDEN_INLINE: &str = "4344424c03743bca0784000000036e73310703090909090909090909090909090909092a01010505050505050505050505050505050505050505050505050505050505050505000200000000000001010101010101010101016f00010101610000000002c2b3f7ac0f01016b01760000000000000002020202020202020202016f010101610005010101016201010161016869";
const GOLDEN_CKPT: &str = "434442430394f567d7036e733102030404040404040404040404040404040404040404040404040404040404040404010101610300020a0cc2b3f7ac0f0002010000000000000101010101010101010100030000";

#[test]
fn golden_fence_segment_bytes() {
    let seg = Segment {
        header: header(5, 4),
        entries: vec![],
    };
    assert_eq!(hex(&encode_segment(&seg)), GOLDEN_FENCE);
    assert_eq!(decode_segment(&unhex(GOLDEN_FENCE)).unwrap(), seg);
}

#[test]
fn golden_inline_segment_bytes() {
    let seg = golden_inline_segment();
    let (bytes, filled) = encode_segment_filled(&seg);
    assert_eq!(hex(&bytes), GOLDEN_INLINE);
    assert_eq!(decode_segment(&unhex(GOLDEN_INLINE)).unwrap(), filled);
}

#[test]
fn golden_checkpoint_bytes() {
    let ck = golden_checkpoint();
    assert_eq!(hex(&encode_checkpoint(&ck)), GOLDEN_CKPT);
    assert_eq!(decode_checkpoint(&unhex(GOLDEN_CKPT)).unwrap(), ck);
}

fn refresh_frame_crc(buf: &mut [u8]) {
    let crc = crc32c::crc32c(&buf[9..]);
    buf[5..9].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn encode_fills_inline_crc32c() {
    let seg = Segment {
        header: header(1, 1),
        entries: vec![entry(1, "a", b"hello")],
    };
    let (bytes, filled) = encode_segment_filled(&seg);
    let want = crc32c::crc32c(b"hello");
    let crc_of = |s: &Segment| match &s.entries[0].updates[&p("a")] {
        LoggedUpdate::Put {
            content: Content::Inline { crc32c, .. },
            ..
        } => *crc32c,
        other => panic!("expected inline put, got {other:?}"),
    };
    assert_eq!(crc_of(&filled), want);
    assert_eq!(crc_of(&decode_segment(&bytes).unwrap()), want);
}

#[test]
fn empty_inline_payload_round_trips_with_crc() {
    let seg = Segment {
        header: header(1, 1),
        entries: vec![entry(1, "a", b"")],
    };
    let dec = decode_segment(&encode_segment(&seg)).unwrap();
    match &dec.entries[0].updates[&p("a")] {
        LoggedUpdate::Put {
            content: Content::Inline { range, crc32c, .. },
            ..
        } => {
            assert_eq!(*crc32c, 0);
            assert_eq!(range.start, range.end);
        }
        other => panic!("expected inline put, got {other:?}"),
    }
}

#[test]
fn decode_rejects_inline_payload_changed_with_frame_crc_recomputed() {
    let seg = Segment {
        header: header(1, 1),
        entries: vec![entry(1, "a", b"hello")],
    };
    let mut buf = encode_segment(&seg).to_vec();
    *buf.last_mut().unwrap() ^= 0xff;
    refresh_frame_crc(&mut buf);
    let err = decode_segment(&buf).unwrap_err();
    assert!(err.reason.contains("inline crc"), "{}", err.reason);
}

#[test]
fn version_1_is_rejected() {
    let seg = Segment {
        header: header(1, 1),
        entries: vec![entry(1, "a", b"hello")],
    };
    let mut buf = encode_segment(&seg).to_vec();
    buf[4] = 1;
    refresh_frame_crc(&mut buf);
    assert_eq!(
        decode_segment(&buf).unwrap_err().reason,
        "unsupported version"
    );

    let mut buf = encode_checkpoint(&golden_checkpoint()).to_vec();
    buf[4] = 1;
    refresh_frame_crc(&mut buf);
    assert_eq!(
        decode_checkpoint(&buf).unwrap_err().reason,
        "unsupported version"
    );
}

/// A frame with valid magic, version and CRC but a body too short for what follows is rejected
/// at the body, not as a truncated header: the header check is exactly the 9-byte prefix.
#[test]
fn short_bodies_are_rejected_past_the_header() {
    let framed = |magic: &[u8; 4], body: &[u8]| {
        let mut buf = magic.to_vec();
        buf.push(3);
        buf.extend_from_slice(&crc32c::crc32c(body).to_le_bytes());
        buf.extend_from_slice(body);
        buf
    };
    assert_eq!(
        decode_segment(&framed(b"CDBL", &[])[..8])
            .unwrap_err()
            .reason,
        "truncated header"
    );
    assert_eq!(
        decode_segment(&framed(b"CDBL", &[])).unwrap_err().reason,
        "truncated meta length"
    );
    assert_eq!(
        decode_segment(&framed(b"CDBL", &[0, 0, 0]))
            .unwrap_err()
            .reason,
        "truncated meta length"
    );
    assert_eq!(
        decode_segment(&framed(b"CDBL", &[0, 0, 0, 0]))
            .unwrap_err()
            .reason,
        "undecodable segment meta"
    );
    assert_eq!(
        decode_checkpoint(&framed(b"CDBC", &[])).unwrap_err().reason,
        "undecodable checkpoint"
    );
}

#[test]
fn summary_key_and_frame() {
    let k = keys::sum(&ns(), SegNo(7), Seq(9));
    assert_eq!(
        k.as_str(),
        "ns/ns1/sum/00000000000000000007-00000000000000000009"
    );
    assert_eq!(keys::parse_sum(&k), Some((SegNo(7), Seq(9))));
    assert_eq!(keys::parse_sum(&keys::ckpt(&ns(), SegNo(7), Seq(9))), None);
    assert_eq!(keys::parse_sum(&keys::epoch(&ns(), Epoch(7))), None);
    assert_eq!(
        keys::parse_ckpt(&keys::ckpt(&ns(), SegNo(7), Seq(9))),
        Some((SegNo(7), Seq(9)))
    );
    assert_eq!(keys::parse_ckpt(&k), None);
    let s = CheckpointSummary {
        segment: SegNo(7),
        last_seq: Seq(9),
        checkpoint_sha256: [1; 32],
        pinned_segments: vec![SegNo(2)],
        pinned_blobs: vec![],
        epoch_starts: vec![SegNo(1)],
        blobs_written: vec![],
        covers_from: SegNo(3),
    };
    let enc = encode_summary(&s);
    assert_eq!(&enc[..4], b"CDBS");
    assert_eq!(decode_summary(&enc).unwrap(), s);
    // A checkpoint's bytes are not a summary and vice versa.
    assert!(decode_checkpoint(&enc).is_err());
    assert!(decode_summary(&encode_checkpoint(&golden_checkpoint())).is_err());
}
