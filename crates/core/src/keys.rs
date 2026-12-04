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
pub fn ckpt_prefix(ns: &Namespace) -> Key {
    key(format!("ns/{}/ckpt/", ns.as_str()))
}

pub fn epoch(ns: &Namespace, e: Epoch) -> Key {
    numbered(ns, "epoch", e.0)
}
pub fn log(ns: &Namespace, s: SegNo) -> Key {
    numbered(ns, "log", s.0)
}
pub fn ckpt(ns: &Namespace, s: SegNo) -> Key {
    numbered(ns, "ckpt", s.0)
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
    let last = key.as_str().rsplit('/').next()?;
    let (a, b) = last.split_once('-')?;
    let digits = |s: &str| s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit());
    if !digits(a) || !digits(b) || !key.as_str().contains("/sum/") {
        return None;
    }
    Some((SegNo(a.parse().ok()?), Seq(b.parse().ok()?)))
}

/// `ns/<n>/blob/<lowercase hex sha256>`.
pub fn blob(ns: &Namespace, hash: &[u8; 32]) -> Key {
    let mut hex = String::with_capacity(64);
    for b in hash {
        hex.push(char::from_digit((b >> 4) as u32, 16).expect("nibble"));
        hex.push(char::from_digit((b & 15) as u32, 16).expect("nibble"));
    }
    key(format!("ns/{}/blob/{hex}", ns.as_str()))
}

/// The trailing 20-digit number of an epoch, log or ckpt key; `None` for anything else.
pub fn parse_number(key: &Key) -> Option<u64> {
    let last = key.as_str().rsplit('/').next()?;
    if last.len() != 20 || !last.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    last.parse().ok()
}
