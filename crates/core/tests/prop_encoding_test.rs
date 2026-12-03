//! Property tests for the segment and checkpoint encodings.
mod support;

use cambiumdb_core::encoding::*;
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
    fn checkpoint_round_trips(c in arb::checkpoint()) {
        prop_assert_eq!(decode_checkpoint(&encode_checkpoint(&c)), Ok(c));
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
