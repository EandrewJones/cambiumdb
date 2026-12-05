//! Object key naming. Numbers are zero-padded to 20 digits so lexicographic order is numeric order.
use crate::storage::Key;
use crate::types::{Epoch, Namespace, SegNo, Seq};

fn key(s: String) -> Key {
    // Namespace is validated (<=128 bytes, no ".."), so the key is always within Key's limits.
    Key::new(s).expect("key built from a validated namespace is valid")
}

fn numbered(ns: &Namespace, kind: &str, n: u64) -> Key {
    key(format!("ns/{}/{kind}/{n:020}", ns.as_str()))
}

pub fn epoch_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/epoch/", ns.as_str()))
}
pub fn log_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/log/", ns.as_str()))
}
pub fn blob_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/blob/", ns.as_str()))
}
pub fn ckpt_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/ckpt/", ns.as_str()))
}

pub fn epoch(ns: &Namespace, e: Epoch) -> Key {
    numbered(ns, "epoch", e.0)
}
pub fn log(ns: &Namespace, s: SegNo) -> Key {
    numbered(ns, "log", s.0)
}

/// `ns/<n>/ckpt/<20-digit segment>-<20-digit last_seq>`: the checkpoint of the log through
/// segment `s`, whose last operation has sequence number `last_seq`.
pub fn ckpt(ns: &Namespace, s: SegNo, last_seq: Seq) -> Key {
    key(format!(
        "ns/{}/ckpt/{:020}-{:020}",
        ns.as_str(),
        s.0,
        last_seq.0
    ))
}

/// `ns/<n>/sum/<20-digit segment>-<20-digit last_seq>`.
pub fn sum(ns: &Namespace, s: SegNo, last_seq: Seq) -> Key {
    key(format!(
        "ns/{}/sum/{:020}-{:020}",
        ns.as_str(),
        s.0,
        last_seq.0
    ))
}
pub fn sum_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/sum/", ns.as_str()))
}

/// The `(segment, last_seq)` of a `sum/` key; `None` for anything else.
pub fn parse_sum(key: &Key) -> Option<(SegNo, Seq)> {
    parse_pair(key, "/sum/")
}

/// The `(segment, last_seq)` of a `ckpt/` key; `None` for anything else.
pub fn parse_ckpt(key: &Key) -> Option<(SegNo, Seq)> {
    parse_pair(key, "/ckpt/")
}

fn parse_pair(key: &Key, kind: &str) -> Option<(SegNo, Seq)> {
    let last = key.as_str().rsplit('/').next()?;
    let (a, b) = last.split_once('-')?;
    let digits = |s: &str| s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit());
    if !digits(a) || !digits(b) || !key.as_str().contains(kind) {
        return None;
    }
    Some((SegNo(a.parse().ok()?), Seq(b.parse().ok()?)))
}

/// What a `trim/` marker records (compaction-retention spec section 3.6.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MarkerKind {
    /// `trim/<F>-<q>`: a GC pass with its floor at checkpoint `(F, q)` gave up the history
    /// below it. Put and confirmed before the pass's first delete.
    History,
    /// `trim/<F>-<q>-ckpt`: thinning with log retention off gave up the checkpoints below its
    /// cut `(F, q)`. Put and confirmed before thinning's first delete.
    Checkpoint,
}

/// `ns/<n>/trim/<20-digit segment>-<20-digit last_seq>`: a history marker. The body is empty:
/// the key is the record.
pub fn trim(ns: &Namespace, s: SegNo, last_seq: Seq) -> Key {
    key(format!(
        "ns/{}/trim/{:020}-{:020}",
        ns.as_str(),
        s.0,
        last_seq.0
    ))
}

/// `ns/<n>/trim/<20-digit segment>-<20-digit last_seq>-ckpt`: a checkpoint marker.
pub fn trim_ckpt(ns: &Namespace, s: SegNo, last_seq: Seq) -> Key {
    key(format!(
        "ns/{}/trim/{:020}-{:020}-ckpt",
        ns.as_str(),
        s.0,
        last_seq.0
    ))
}

pub fn trim_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/trim/", ns.as_str()))
}

/// The `(segment, last_seq, kind)` of a `trim/` key; `None` for anything else.
pub fn parse_trim(key: &Key) -> Option<(SegNo, Seq, MarkerKind)> {
    let mut parts = key.as_str().rsplit('/');
    let last = parts.next()?;
    if parts.next()? != "trim" {
        return None;
    }
    let (pair, kind) = match last.strip_suffix("-ckpt") {
        Some(pair) => (pair, MarkerKind::Checkpoint),
        None => (last, MarkerKind::History),
    };
    let (a, b) = pair.split_once('-')?;
    let digits = |s: &str| s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit());
    if !digits(a) || !digits(b) {
        return None;
    }
    Some((SegNo(a.parse().ok()?), Seq(b.parse().ok()?), kind))
}

/// `ns/<n>/blob/<20-digit slot>/<lowercase hex sha256>`: a blob is keyed by the log slot of
/// the segment that references it, so garbage collection can reason about it by slot.
pub fn blob(ns: &Namespace, slot: SegNo, hash: &[u8; 32]) -> Key {
    let mut hex = String::with_capacity(64);
    for b in hash {
        hex.push(char::from_digit((b >> 4) as u32, 16).expect("nibble"));
        hex.push(char::from_digit((b & 15) as u32, 16).expect("nibble"));
    }
    key(format!("ns/{}/blob/{:020}/{hex}", ns.as_str(), slot.0))
}

/// The `(slot, hash)` of a `blob/` key; `None` for anything else.
pub fn parse_blob(key: &Key) -> Option<(SegNo, [u8; 32])> {
    let mut parts = key.as_str().rsplit('/');
    let hex = parts.next()?;
    let slot = parts.next()?;
    if parts.next()? != "blob" {
        return None;
    }
    if slot.len() != 20 || !slot.bytes().all(|b| b.is_ascii_digit()) || hex.len() != 64 {
        return None;
    }
    let mut hash = [0u8; 32];
    for (i, o) in hash.iter_mut().enumerate() {
        let pair = hex.get(2 * i..2 * i + 2)?;
        if !pair
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return None;
        }
        *o = u8::from_str_radix(pair, 16).ok()?;
    }
    Some((SegNo(slot.parse().ok()?), hash))
}

/// The trailing 20-digit number of an epoch or log key; `None` for anything else.
pub fn parse_number(key: &Key) -> Option<u64> {
    let last = key.as_str().rsplit('/').next()?;
    if last.len() != 20 || !last.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    last.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ns() -> Namespace {
        Namespace::new("n").unwrap()
    }

    #[test]
    fn trim_round_trips() {
        let history = trim(&ns(), SegNo(7), Seq(42));
        let checkpoint = trim_ckpt(&ns(), SegNo(7), Seq(42));
        assert_eq!(history.as_str(), format!("ns/n/trim/{:020}-{:020}", 7, 42));
        assert_eq!(
            checkpoint.as_str(),
            format!("ns/n/trim/{:020}-{:020}-ckpt", 7, 42)
        );
        assert_eq!(trim_prefix(&ns()).as_str(), "ns/n/trim/");
        assert!(history.as_str().starts_with(trim_prefix(&ns()).as_str()));
        assert!(checkpoint.as_str().starts_with(trim_prefix(&ns()).as_str()));
        assert_eq!(
            parse_trim(&history),
            Some((SegNo(7), Seq(42), MarkerKind::History))
        );
        assert_eq!(
            parse_trim(&checkpoint),
            Some((SegNo(7), Seq(42), MarkerKind::Checkpoint))
        );
        for (s, q) in [(0, 0), (1, u64::MAX), (u64::MAX, 3)] {
            let (s, q) = (SegNo(s), Seq(q));
            assert_eq!(
                parse_trim(&trim(&ns(), s, q)),
                Some((s, q, MarkerKind::History))
            );
            assert_eq!(
                parse_trim(&trim_ckpt(&ns(), s, q)),
                Some((s, q, MarkerKind::Checkpoint))
            );
        }
        // Not markers: other kinds with the same shape, other suffixes, short numbers.
        let k = |s: &str| Key::new(s.to_owned()).unwrap();
        for other in [
            ckpt(&ns(), SegNo(7), Seq(42)),
            sum(&ns(), SegNo(7), Seq(42)),
            log(&ns(), SegNo(7)),
            k(&format!("ns/n/trim/{:020}-{:020}-sum", 7, 42)),
            k(&format!("ns/n/trim/{:019}-{:020}", 7, 42)),
            k(&format!("ns/n/trim/{:020}", 7)),
            k("ns/n/trim/"),
            k(&format!("ns/n/xtrim/{:020}-{:020}", 7, 42)),
        ] {
            assert_eq!(parse_trim(&other), None, "{}", other.as_str());
        }
    }
}
