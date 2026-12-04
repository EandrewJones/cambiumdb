//! Property tests for the segment and checkpoint encodings.
mod support;

use cambiumdb_core::encoding::*;
use cambiumdb_core::keys;
use cambiumdb_core::types::{Namespace, OpId, SegNo, Seq};
use proptest::prelude::*;
use support::arb;

#[derive(Debug, Clone)]
enum Mutation {
    Flip { pos: prop::sample::Index, bit: u8 },
    Truncate { pos: prop::sample::Index },
    Extend { extra: Vec<u8> },
}

fn mutation() -> impl Strategy<Value = Mutation> {
    prop_oneof![
        (any::<prop::sample::Index>(), 0u8..8).prop_map(|(pos, bit)| Mutation::Flip { pos, bit }),
        any::<prop::sample::Index>().prop_map(|pos| Mutation::Truncate { pos }),
        proptest::collection::vec(any::<u8>(), 1..16).prop_map(|extra| Mutation::Extend { extra }),
    ]
}

fn apply(m: &Mutation, buf: &[u8]) -> Vec<u8> {
    let mut out = buf.to_vec();
    match m {
        Mutation::Flip { pos, bit } => out[pos.index(buf.len())] ^= 1 << bit,
        // Strictly shorter than the original.
        Mutation::Truncate { pos } => out.truncate(pos.index(buf.len())),
        Mutation::Extend { extra } => out.extend_from_slice(extra),
    }
    out
}

proptest! {
    #[test]
    fn segment_round_trips(s in arb::segment()) {
        let (_, filled) = encode_segment_filled(&s);
        prop_assert_eq!(decode_segment(&encode_segment(&s)), Ok(filled));
    }

    #[test]
    fn blob_key_round_trips(slot in any::<u64>(), hash in any::<[u8; 32]>()) {
        let ns = cambiumdb_core::types::Namespace::new("ns1").unwrap();
        let k = cambiumdb_core::keys::blob(&ns, SegNo(slot), &hash);
        prop_assert_eq!(cambiumdb_core::keys::parse_blob(&k), Some((SegNo(slot), hash)));
    }

    #[test]
    fn summary_round_trips(s in arb::summary()) {
        prop_assert_eq!(decode_summary(&encode_summary(&s)), Ok(s));
    }

    #[test]
    fn ckpt_key_round_trips(seg in any::<u64>(), seq in any::<u64>()) {
        let ns = Namespace::new("ns1").unwrap();
        let key = keys::ckpt(&ns, SegNo(seg), Seq(seq));
        prop_assert_eq!(keys::parse_ckpt(&key), Some((SegNo(seg), Seq(seq))));
        prop_assert!(key.as_str().starts_with(keys::ckpt_prefix(&ns).as_str()));
        // Neither a summary key nor a log or epoch number.
        prop_assert_eq!(keys::parse_sum(&key), None);
        prop_assert_eq!(keys::parse_number(&key), None);
        prop_assert_eq!(keys::parse_ckpt(&keys::sum(&ns, SegNo(seg), Seq(seq))), None);
        prop_assert_eq!(keys::parse_ckpt(&keys::log(&ns, SegNo(seg))), None);
    }

    #[test]
    fn checkpoint_round_trips(c in arb::checkpoint()) {
        prop_assert_eq!(decode_checkpoint(&encode_checkpoint(&c)), Ok(c));
    }

    #[test]
    fn segment_and_checkpoint_round_trip_with_cutoff(
        mut s in arb::segment(),
        mut c in arb::checkpoint(),
        cutoff in any::<u64>(),
    ) {
        s.header.expiry_cutoff_ms = cutoff;
        c.expiry_cutoff_ms = cutoff;
        let (_, filled) = encode_segment_filled(&s);
        let decoded = decode_segment(&encode_segment(&s)).unwrap();
        prop_assert_eq!(decoded.header.expiry_cutoff_ms, cutoff);
        prop_assert_eq!(decoded, filled);
        let decoded = decode_checkpoint(&encode_checkpoint(&c)).unwrap();
        prop_assert_eq!(decoded.expiry_cutoff_ms, cutoff);
        prop_assert_eq!(decoded, c);
    }

    #[test]
    fn op_id_time_round_trips(t in 0u64..1 << 48, random in any::<[u8; 10]>()) {
        let id = OpId::new(t, random);
        prop_assert_eq!(id.unix_ms(), t);
        prop_assert_eq!(&id.0[6..], &random[..]);
        prop_assert_eq!(OpId::min_at(t).unix_ms(), t);
    }

    #[test]
    fn op_id_order_is_time_order(
        t1 in 0u64..1 << 48,
        t2 in 0u64..1 << 48,
        r1 in any::<[u8; 10]>(),
        r2 in any::<[u8; 10]>(),
    ) {
        let (a, b) = (OpId::new(t1, r1), OpId::new(t2, r2));
        if t1 < t2 {
            prop_assert!(a < b);
        }
        prop_assert!(OpId::min_at(t1) <= a);
        // `min_at(t)` sorts before every id at or after t and after every id before t.
        prop_assert_eq!(a >= OpId::min_at(t2), t1 >= t2);
    }

}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]
    #[test]
    fn decode_never_panics_on_arbitrary_bytes(
        buf in proptest::collection::vec(any::<u8>(), 0..4096),
    ) {
        let _ = decode_segment(&buf);
        let _ = decode_checkpoint(&buf);
    }
}

proptest! {
    #[test]
    fn decode_never_panics_on_mutated_encodings(
        s in arb::segment(),
        c in arb::checkpoint(),
        ms in mutation(),
        mc in mutation(),
    ) {
        let (seg_bytes, filled) = encode_segment_filled(&s);
        let changed = apply(&ms, &seg_bytes);
        prop_assert_ne!(&changed[..], &seg_bytes[..]);
        if let Ok(got) = decode_segment(&changed) {
            prop_assert_ne!(got, filled);
        }
        let _ = decode_checkpoint(&changed);

        let ck_bytes = encode_checkpoint(&c);
        let changed = apply(&mc, &ck_bytes);
        prop_assert_ne!(&changed[..], &ck_bytes[..]);
        if let Ok(got) = decode_checkpoint(&changed) {
            prop_assert_ne!(got, c);
        }
        let _ = decode_segment(&changed);
    }
}
