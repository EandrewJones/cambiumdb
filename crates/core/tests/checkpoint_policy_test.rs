//! The checkpoint trigger as a pure function (spec section 1.2).
use cambiumdb_core::checkpoint_policy::{checkpoint_due, CheckpointPolicy, TriggerState};
use proptest::prelude::*;

proptest! {
    #[test]
    fn due_matches_formula(
        tail_segments in 0u64..300,
        tail_bytes in 0u64..1_000_000,
        last_checkpoint_bytes in 0u64..1_000_000,
        ratio_permille in 0u32..5_000,
        max_segments in 0u64..300,
        min_segments in 0u64..300,
    ) {
        let t = TriggerState { tail_segments, tail_bytes, last_checkpoint_bytes };
        let p = CheckpointPolicy { ratio_permille, max_segments, min_segments, keep_checkpoints: 2 };
        let expected = (tail_bytes * 1000 >= u64::from(ratio_permille) * last_checkpoint_bytes
            && tail_segments >= min_segments)
            || tail_segments >= max_segments;
        prop_assert_eq!(checkpoint_due(&t, &p), expected);
    }
}

#[test]
fn first_checkpoint_after_min_segments() {
    let p = CheckpointPolicy::default();
    let at = |segs: u64| TriggerState {
        tail_segments: segs,
        tail_bytes: 1,
        last_checkpoint_bytes: 0,
    };
    assert!(!checkpoint_due(&at(p.min_segments - 1), &p));
    assert!(checkpoint_due(&at(p.min_segments), &p));
}

#[test]
fn extreme_sizes_do_not_overflow() {
    let p = CheckpointPolicy {
        ratio_permille: u32::MAX,
        max_segments: u64::MAX,
        min_segments: 0,
        keep_checkpoints: 2,
    };
    let t = TriggerState {
        tail_segments: 1,
        tail_bytes: u64::MAX,
        last_checkpoint_bytes: u64::MAX,
    };
    assert!(
        !checkpoint_due(&t, &p),
        "u64::MAX * 1000 < u32::MAX * u64::MAX"
    );
}

#[test]
fn defaults_match_spec() {
    let p = CheckpointPolicy::default();
    assert_eq!(
        (
            p.ratio_permille,
            p.max_segments,
            p.min_segments,
            p.keep_checkpoints
        ),
        (500, 10_000, 100, 2)
    );
}
