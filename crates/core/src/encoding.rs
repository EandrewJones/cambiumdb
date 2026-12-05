//! Versioned, checksummed encoding of segments and checkpoints.
//!
//! Segment layout:
//! `"CDBL" | version u8 | crc32c u32le | meta_len u32le | meta | data`.
//! The CRC covers everything after the CRC field. `meta` is the postcard encoding of the
//! `Segment` with every inline payload replaced by an empty `Bytes`, `range = 0..len` and the
//! payload's CRC32C, so meta keeps each payload's length and checksum.
//! `data` is the concatenation of all inline payloads in entry order, then path order,
//! so the exact byte range of each payload inside the object is known and stable.
//!
//! Checkpoint layout: `"CDBC" | version u8 | crc32c u32le | postcard(Checkpoint)`.
//! Summary layout: the same with magic `"CDBS"` and `postcard(CheckpointSummary)`.
//!
//! Epoch record layout (`epoch/<e>`): `"CDBE" | version u8 | crc32c u32le | instance [u8; 16] |
//! log retention u8 (0 off, 1 on)`, 26 bytes.
use crate::keys;
use crate::types::{
    Checkpoint, CheckpointSummary, Content, CorruptError, InstanceId, LoggedUpdate, Namespace,
    SegNo, Segment, Seq,
};
use bytes::Bytes;
use sha2::{Digest, Sha256};

const SEG_MAGIC: &[u8; 4] = b"CDBL";
const CKPT_MAGIC: &[u8; 4] = b"CDBC";
const SUM_MAGIC: &[u8; 4] = b"CDBS";
const EPOCH_MAGIC: &[u8; 4] = b"CDBE";
const VERSION: u8 = 3;
/// magic + version + crc
const PREFIX: usize = 9;

fn corrupt(reason: &str) -> CorruptError {
    CorruptError {
        reason: reason.to_string(),
    }
}

fn check_frame<'a>(buf: &'a [u8], magic: &[u8; 4]) -> Result<&'a [u8], CorruptError> {
    if buf.len() < PREFIX {
        return Err(corrupt("truncated header"));
    }
    if &buf[..4] != magic {
        return Err(corrupt("bad magic"));
    }
    if buf[4] != VERSION {
        return Err(corrupt("unsupported version"));
    }
    let crc = u32::from_le_bytes([buf[5], buf[6], buf[7], buf[8]]);
    if crc32c::crc32c(&buf[PREFIX..]) != crc {
        return Err(corrupt("crc mismatch"));
    }
    Ok(&buf[PREFIX..])
}

fn frame(magic: &[u8; 4], body_parts: &[&[u8]]) -> Vec<u8> {
    let body_len: usize = body_parts.iter().map(|p| p.len()).sum();
    let mut out = Vec::with_capacity(PREFIX + body_len);
    out.extend_from_slice(magic);
    out.push(VERSION);
    out.extend_from_slice(&[0; 4]);
    for p in body_parts {
        out.extend_from_slice(p);
    }
    let crc = crc32c::crc32c(&out[PREFIX..]);
    out[5..9].copy_from_slice(&crc.to_le_bytes());
    out
}

/// Encode a segment; see [`encode_segment_filled`]. The input `range`s are ignored.
///
/// Precondition: every inline payload, and the encoded meta, is smaller than 4 GiB (ranges are
/// `u32`). Violating it panics; the owner's batch cap (8 MiB) keeps it unreachable.
pub fn encode_segment(seg: &Segment) -> Bytes {
    encode_segment_filled(seg).0
}

/// Encode a segment and return, alongside the bytes, a copy of the segment in which every
/// `Content::Inline.range` is the exact byte range of that payload inside the returned buffer.
/// The input `range`s are ignored. Same >4 GiB precondition as [`encode_segment`].
pub fn encode_segment_filled(seg: &Segment) -> (Bytes, Segment) {
    let mut meta_seg = seg.clone();
    let mut data: Vec<u8> = Vec::new();
    for e in &mut meta_seg.entries {
        for u in e.updates.values_mut() {
            if let LoggedUpdate::Put {
                content:
                    Content::Inline {
                        bytes,
                        range,
                        crc32c,
                    },
                ..
            } = u
            {
                let len = u32::try_from(bytes.len()).expect("inline payload fits u32");
                *crc32c = crc32c::crc32c(bytes);
                data.extend_from_slice(bytes);
                *bytes = Bytes::new();
                *range = 0..len;
            }
        }
    }
    let meta = postcard::to_allocvec(&meta_seg).expect("segment serializes");
    let meta_len = u32::try_from(meta.len()).expect("segment meta fits u32");
    // Meta stores lengths only, so its size (and hence the data offset) is independent of the
    // absolute ranges assigned below.
    let mut filled = seg.clone();
    let mut off = PREFIX + 4 + meta.len();
    for e in &mut filled.entries {
        for u in e.updates.values_mut() {
            if let LoggedUpdate::Put {
                content:
                    Content::Inline {
                        bytes,
                        range,
                        crc32c,
                    },
                ..
            } = u
            {
                *crc32c = crc32c::crc32c(bytes);
                let start = u32::try_from(off).expect("range fits u32");
                off += bytes.len();
                *range = start..u32::try_from(off).expect("range fits u32");
            }
        }
    }
    let ml = meta_len.to_le_bytes();
    let out = frame(SEG_MAGIC, &[&ml, &meta, &data]);
    (Bytes::from(out), filled)
}

pub fn decode_segment(buf: &[u8]) -> Result<Segment, CorruptError> {
    let body = check_frame(buf, SEG_MAGIC)?;
    if body.len() < 4 {
        return Err(corrupt("truncated meta length"));
    }
    let meta_len = u32::from_le_bytes([body[0], body[1], body[2], body[3]]) as usize;
    let rest = &body[4..];
    if rest.len() < meta_len {
        return Err(corrupt("meta length exceeds segment"));
    }
    let (meta, data) = rest.split_at(meta_len);
    let (mut seg, tail): (Segment, &[u8]) =
        postcard::take_from_bytes(meta).map_err(|_| corrupt("undecodable segment meta"))?;
    if !tail.is_empty() {
        return Err(corrupt("trailing bytes in meta"));
    }
    let data_start = PREFIX + 4 + meta_len;
    let mut off = 0usize;
    for e in &mut seg.entries {
        for u in e.updates.values_mut() {
            if let LoggedUpdate::Put {
                content:
                    Content::Inline {
                        bytes,
                        range,
                        crc32c,
                    },
                ..
            } = u
            {
                if range.start != 0 {
                    return Err(corrupt("bad inline length"));
                }
                let len = range.end as usize;
                let end = off
                    .checked_add(len)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| corrupt("inline data out of bounds"))?;
                if crc32c::crc32c(&data[off..end]) != *crc32c {
                    return Err(corrupt("inline crc mismatch"));
                }
                *bytes = Bytes::copy_from_slice(&data[off..end]);
                *range = u32::try_from(data_start + off).map_err(|_| corrupt("range overflow"))?
                    ..u32::try_from(data_start + end).map_err(|_| corrupt("range overflow"))?;
                off = end;
            }
        }
    }
    if off != data.len() {
        return Err(corrupt("unaccounted inline data"));
    }
    Ok(seg)
}

/// SHA-256 of the full encoded segment.
pub fn segment_hash(encoded: &[u8]) -> [u8; 32] {
    Sha256::digest(encoded).into()
}

pub fn encode_checkpoint(ck: &Checkpoint) -> Bytes {
    let body = postcard::to_allocvec(ck).expect("checkpoint serializes");
    Bytes::from(frame(CKPT_MAGIC, &[&body]))
}

pub fn decode_checkpoint(buf: &[u8]) -> Result<Checkpoint, CorruptError> {
    let body = check_frame(buf, CKPT_MAGIC)?;
    postcard::from_bytes(body).map_err(|_| corrupt("undecodable checkpoint"))
}

pub fn encode_summary(s: &CheckpointSummary) -> Bytes {
    let body = postcard::to_allocvec(s).expect("summary serializes");
    Bytes::from(frame(SUM_MAGIC, &[&body]))
}

pub fn decode_summary(buf: &[u8]) -> Result<CheckpointSummary, CorruptError> {
    let body = check_frame(buf, SUM_MAGIC)?;
    postcard::from_bytes(body).map_err(|_| corrupt("undecodable summary"))
}

/// What an `epoch/<e>` object records: the owner that claimed the epoch, and whether the
/// namespace runs log retention. That is fixed when the namespace is created (its first open),
/// and every later claim copies it from its predecessor after checking that it opens with the
/// same (compaction-retention spec section 3.6.11). `keep_checkpoints` is not recorded: engines
/// may differ in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpochRecord {
    pub instance: InstanceId,
    pub log_retention: bool,
}

pub fn encode_epoch_record(r: &EpochRecord) -> Bytes {
    Bytes::from(frame(
        EPOCH_MAGIC,
        &[&r.instance.0, &[u8::from(r.log_retention)]],
    ))
}

pub fn decode_epoch_record(buf: &[u8]) -> Result<EpochRecord, CorruptError> {
    let body = check_frame(buf, EPOCH_MAGIC)?;
    let [instance @ .., retention] = body else {
        return Err(corrupt("truncated epoch record"));
    };
    let instance: [u8; 16] = instance
        .try_into()
        .map_err(|_| corrupt("epoch record has the wrong length"))?;
    let log_retention = match retention {
        0 => false,
        1 => true,
        _ => return Err(corrupt("bad retention flag in epoch record")),
    };
    Ok(EpochRecord {
        instance: InstanceId(instance),
        log_retention,
    })
}

/// Decodes the segment read from `log/<slot>` and checks that it names `ns` and `slot`. The
/// error says which slot.
pub fn decode_segment_at(ns: &Namespace, slot: u64, bytes: &[u8]) -> Result<Segment, String> {
    let seg = decode_segment(bytes).map_err(|e| format!("slot {slot}: {}", e.reason))?;
    if seg.header.namespace != *ns || seg.header.segment != SegNo(slot) {
        return Err(format!(
            "slot {slot} holds namespace {:?} segment {}",
            seg.header.namespace.as_str(),
            seg.header.segment.0
        ));
    }
    Ok(seg)
}

/// Decodes `ckpt/<s>-<last_seq>` as read (`None`: the Get found nothing) and checks that it
/// names `ns`, `s` and `last_seq`. Every failure means the checkpoint is bad: a reader skips
/// it and tries an older
/// one. The error starts with the checkpoint's full key.
pub fn classify_checkpoint(
    ns: &Namespace,
    s: SegNo,
    last_seq: Seq,
    got: Option<&[u8]>,
) -> Result<Checkpoint, String> {
    let key = keys::ckpt(ns, s, last_seq);
    let bad = |detail: String| format!("{}: {detail}", key.as_str());
    let bytes = got.ok_or_else(|| bad("listed but missing".into()))?;
    let ck = decode_checkpoint(bytes).map_err(|e| bad(e.reason))?;
    if ck.namespace != *ns || ck.segment != s || ck.last_seq != last_seq {
        return Err(bad(format!(
            "names namespace {:?} segment {} last_seq {}",
            ck.namespace.as_str(),
            ck.segment.0,
            ck.last_seq.0
        )));
    }
    Ok(ck)
}
