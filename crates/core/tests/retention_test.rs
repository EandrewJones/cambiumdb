//! GC planning from checkpoint summaries (spec sections 3.1 to 3.3): the floor, the
//! steady-state range plan and the stray sweep, on fixed examples.
use cambiumdb_core::keys;
use cambiumdb_core::retention::{
    choose_floor, eligible_newest_first, largest_markers, plan_range, plan_sweep, GcPlan, Markers,
};
use cambiumdb_core::storage::Key;
use cambiumdb_core::types::*;
use std::collections::BTreeSet;

fn ns() -> Namespace {
    Namespace::new("n").unwrap()
}
fn h(n: u8) -> [u8; 32] {
    [n; 32]
}
fn s(n: u64) -> SegNo {
    SegNo(n)
}

/// A summary at `segment` (last_seq `10 * segment`) with the given pins and fences.
fn summary(
    segment: u64,
    pinned_segments: &[u64],
    pinned_blobs: &[(u64, u8)],
    epoch_starts: &[u64],
    blobs_written: &[(u64, u8)],
) -> CheckpointSummary {
    CheckpointSummary {
        segment: s(segment),
        last_seq: Seq(10 * segment),
        checkpoint_sha256: [segment as u8; 32],
        pinned_segments: pinned_segments.iter().map(|&n| s(n)).collect(),
        pinned_blobs: pinned_blobs.iter().map(|&(n, b)| (s(n), h(b))).collect(),
        epoch_starts: epoch_starts.iter().map(|&n| s(n)).collect(),
        blobs_written: blobs_written.iter().map(|&(n, b)| (s(n), h(b))).collect(),
        covers_from: SegNo(0),
    }
}

/// The floor at segment 10: segments 3 and 7 hold live inline entries, epochs start at 1, 5
/// and 12, and the blobs at (4, 1) and (9, 2) are live.
fn floor() -> CheckpointSummary {
    summary(
        10,
        &[3, 7],
        &[(4, 1), (9, 2)],
        &[1, 5, 12],
        &[(8, 3), (9, 2)],
    )
}

/// An older summary whose range wrote blobs at slots 2, 4 and 6.
fn older() -> CheckpointSummary {
    summary(6, &[3], &[(4, 1)], &[1, 5], &[(2, 4), (4, 1), (6, 5)])
}

fn ckpt(n: u64) -> Key {
    keys::ckpt(&ns(), s(n), Seq(10 * n))
}
fn sum(n: u64) -> Key {
    keys::sum(&ns(), s(n), Seq(10 * n))
}
fn trim(n: u64) -> Key {
    keys::trim(&ns(), s(n), Seq(10 * n))
}
fn trim_ckpt(n: u64) -> Key {
    keys::trim_ckpt(&ns(), s(n), Seq(10 * n))
}
fn log(n: u64) -> Key {
    keys::log(&ns(), s(n))
}
fn blob(n: u64, b: u8) -> Key {
    keys::blob(&ns(), s(n), &h(b))
}

/// The log slots a plan deletes, in plan order.
fn logs(p: &GcPlan) -> Vec<u64> {
    p.delete
        .iter()
        .filter(|k| k.as_str().contains("/log/"))
        .map(|k| keys::parse_number(k).unwrap())
        .collect()
}
/// The blobs a plan deletes, as (slot, hash byte), in plan order.
fn blobs(p: &GcPlan) -> Vec<(u64, u8)> {
    p.delete
        .iter()
        .filter_map(keys::parse_blob)
        .map(|(n, hash)| (n.0, hash[0]))
        .collect()
}

#[test]
fn choose_floor_keeps_n() {
    let eligible = [(s(30), Seq(300)), (s(20), Seq(200)), (s(10), Seq(100))];
    assert_eq!(choose_floor(1, &eligible), Some((s(30), Seq(300))));
    assert_eq!(choose_floor(2, &eligible), Some((s(20), Seq(200))));
    assert_eq!(choose_floor(3, &eligible), Some((s(10), Seq(100))));
    // Fewer eligible checkpoints than `keep`: nothing may be trimmed yet.
    assert_eq!(choose_floor(4, &eligible), None);
    assert_eq!(choose_floor(1, &[]), None);
    // Keeping none still keeps the newest: it is never deleted.
    assert_eq!(choose_floor(0, &eligible), Some((s(30), Seq(300))));
    // The order the caller lists them in does not matter.
    let mut shuffled = eligible;
    shuffled.reverse();
    assert_eq!(choose_floor(2, &shuffled), Some((s(20), Seq(200))));
}

/// Checkpoints at 10, 20 and 30 are listed, but only 10 and 20 have summaries: 30's compactor
/// crashed between the checkpoint put and the summary put.
fn unsummarised_newest() -> ([Key; 3], [CheckpointSummary; 2]) {
    let listed = [ckpt(20), ckpt(30), ckpt(10)];
    let summaries = [
        summary(10, &[], &[], &[1], &[]),
        summary(20, &[], &[], &[1], &[]),
    ];
    (listed, summaries)
}

fn floor_with_unsummarised_newest(keep: u32) -> Option<(SegNo, Seq)> {
    let (listed, summaries) = unsummarised_newest();
    choose_floor(keep, &eligible_newest_first(&listed, &summaries))
}

#[test]
fn unsummarised_checkpoint_not_eligible() {
    let (listed, summaries) = unsummarised_newest();
    assert_eq!(
        eligible_newest_first(&listed, &summaries),
        vec![(s(20), Seq(200)), (s(10), Seq(100))]
    );
    // The newer, unsummarised checkpoint neither becomes the floor nor counts toward `keep`.
    assert_eq!(floor_with_unsummarised_newest(1), Some((s(20), Seq(200))));
    assert_eq!(floor_with_unsummarised_newest(2), Some((s(10), Seq(100))));
    assert_eq!(floor_with_unsummarised_newest(3), None);
    // A summary whose checkpoint is not listed (already deleted) is not eligible either.
    assert_eq!(
        eligible_newest_first(&[ckpt(10)], &summaries),
        vec![(s(10), Seq(100))]
    );
}

#[test]
fn range_keeps_fences_and_pins() {
    let p = plan_range(&ns(), SegNo(0), &floor(), &[older()], &[], &[], None);
    // 1..10 minus the pins {3, 7} and the fences {1, 5}, by number; the floor's own slot 10
    // stays.
    assert_eq!(logs(&p), vec![2, 4, 6, 8, 9]);
    assert_eq!(p.pinned_segments, 2);

    // Only the previous floor's slot and those above it (5 is a fence anyway).
    let p = plan_range(&ns(), SegNo(5), &floor(), &[older()], &[], &[], None);
    assert_eq!(logs(&p), vec![6, 8, 9]);
    let p = plan_range(&ns(), SegNo(4), &floor(), &[older()], &[], &[], None);
    assert_eq!(
        logs(&p),
        vec![4, 6, 8, 9],
        "the old floor's slot 4 goes now"
    );

    // Nothing new below the floor: nothing to delete.
    let p = plan_range(&ns(), SegNo(10), &floor(), &[older()], &[], &[], None);
    assert!(p.delete.is_empty(), "{:?}", p.delete);
}

#[test]
fn range_deletes_written_blobs_not_pinned() {
    let p = plan_range(&ns(), SegNo(0), &floor(), &[older()], &[], &[], None);
    // Written: (2,4) (4,1) (6,5) (8,3) (9,2); pinned: (4,1) (9,2).
    assert_eq!(blobs(&p), vec![(2, 4), (6, 5), (8, 3)]);

    let p = plan_range(&ns(), SegNo(5), &floor(), &[older()], &[], &[], None);
    assert_eq!(blobs(&p), vec![(6, 5), (8, 3)]);

    // A blob written above the floor stays.
    let above = summary(14, &[], &[], &[1], &[(13, 6)]);
    let p = plan_range(&ns(), SegNo(0), &floor(), &[older(), above], &[], &[], None);
    assert_eq!(blobs(&p), vec![(2, 4), (6, 5), (8, 3)]);
}

/// Ruling R34: what the previous floor pinned and this one does not (the values were
/// overwritten since) goes in a steady pass too, rather than waiting for the next sweep.
#[test]
fn range_deletes_what_the_previous_floor_pinned() {
    // The previous floor (6) pinned segments 2 and 3 and blobs (4,1) and (2,7). The floor
    // (10) still pins 3 and (4,1); 1 and 5 are fences.
    let prev = summary(6, &[1, 2, 3, 5], &[(4, 1), (2, 7)], &[1, 5], &[]);
    let p = plan_range(&ns(), SegNo(6), &floor(), &[], &[], &[], Some(&prev));
    assert_eq!(
        logs(&p),
        vec![2, 6, 8, 9],
        "2 is no longer pinned; 3, 1 and 5 stay"
    );
    assert_eq!(
        blobs(&p),
        vec![(2, 7), (8, 3)],
        "(2,7) unpinned; (4,1) still pinned"
    );

    // A previous floor above this one (the eligible set moved down) still adds only what is
    // below this floor and unpinned by it.
    let prev = summary(14, &[2, 11, 13], &[(12, 9)], &[1, 5, 12], &[]);
    let p = plan_range(&ns(), SegNo(14), &floor(), &[], &[], &[], Some(&prev));
    assert_eq!(logs(&p), vec![2]);
    assert!(blobs(&p).is_empty());
}

#[test]
fn range_deletes_checkpoints_below_floor_checkpoint_first() {
    let ckpts = [ckpt(20), ckpt(6), ckpt(10), ckpt(2)];
    // sum(3) has lost its checkpoint already.
    let sums = [sum(10), sum(3), sum(6), sum(20), sum(2)];
    let p = plan_range(&ns(), SegNo(10), &floor(), &[], &ckpts, &sums, None);
    assert_eq!(
        p.delete,
        vec![
            ckpt(2),
            sum(2),
            sum(3),
            ckpt(6),
            sum(6),
            trim(2),
            trim_ckpt(2),
            trim(6),
            trim_ckpt(6)
        ]
    );

    // Log slots and blobs come before checkpoints and summaries.
    let p = plan_range(&ns(), SegNo(0), &floor(), &[older()], &ckpts, &sums, None);
    let first_ckpt = p.delete.iter().position(|k| *k == ckpt(2)).unwrap();
    let last_data = p
        .delete
        .iter()
        .rposition(|k| k.as_str().contains("/log/") || k.as_str().contains("/blob/"))
        .unwrap();
    assert!(last_data < first_ckpt, "{:?}", p.delete);
}

#[test]
fn sweep_deletes_strays() {
    let other = Namespace::new("m").unwrap();
    let mut listed_log: Vec<Key> = (1..=12).rev().map(log).collect();
    listed_log.push(keys::epoch(&ns(), Epoch(1)));
    listed_log.push(keys::log(&other, s(2)));
    let listed_blobs = [
        blob(2, 4),
        blob(4, 1),
        blob(4, 9), // an orphan from an owner that lost slot 4
        blob(9, 2),
        blob(11, 7), // above the floor
        keys::blob(&other, s(2), &h(4)),
    ];
    let p = plan_sweep(&ns(), &floor(), &listed_log, &listed_blobs, &[]);
    assert_eq!(
        logs(&p),
        vec![2, 4, 6, 8, 9],
        "the floor's own slot 10 stays"
    );
    assert_eq!(blobs(&p), vec![(2, 4), (4, 9)]);
    assert_eq!(p.delete.len(), 7, "{:?}", p.delete);
    assert_eq!(p.pinned_segments, 2);
    let deleted: BTreeSet<&Key> = p.delete.iter().collect();
    assert!(!deleted.contains(&keys::epoch(&ns(), Epoch(1))));
}

// ---- trim markers (spec section 3.6) -------------------------------------------------------

#[test]
fn largest_markers_by_kind() {
    let listed = [
        trim(6),
        trim_ckpt(20),
        log(3),
        trim(10),
        trim_ckpt(2),
        ckpt(30),
        keys::trim_prefix(&ns()),
    ];
    assert_eq!(
        largest_markers(&listed),
        Markers {
            history: Some((s(10), Seq(100))),
            checkpoint: Some((s(20), Seq(200))),
        }
    );
    assert_eq!(
        largest_markers(&[ckpt(3), sum(3)]),
        Markers {
            history: None,
            checkpoint: None,
        }
    );
    // The pair decides, not the segment alone.
    let same_segment = [
        keys::trim(&ns(), s(5), Seq(9)),
        keys::trim(&ns(), s(5), Seq(11)),
    ];
    assert_eq!(
        largest_markers(&same_segment).history,
        Some((s(5), Seq(11)))
    );
}

/// The range plan deletes, after every summary, both markers of each checkpoint it deletes:
/// the previous floor's among them.
#[test]
fn range_deletes_the_markers_of_deleted_checkpoints_after_summaries() {
    let ckpts = [ckpt(20), ckpt(6), ckpt(10), ckpt(2)];
    let sums = [sum(10), sum(6), sum(20), sum(2)];
    let p = plan_range(&ns(), SegNo(6), &floor(), &[older()], &ckpts, &sums, None);
    let last_sum = p
        .delete
        .iter()
        .rposition(|k| keys::parse_sum(k).is_some())
        .unwrap();
    let markers: Vec<&Key> = p
        .delete
        .iter()
        .filter(|k| keys::parse_trim(k).is_some())
        .collect();
    assert_eq!(
        markers,
        vec![&trim(2), &trim_ckpt(2), &trim(6), &trim_ckpt(6)]
    );
    let first_marker = p.delete.iter().position(|k| *k == trim(2)).unwrap();
    assert!(last_sum < first_marker, "{:?}", p.delete);
    // Never the floor's own markers.
    assert!(!p.delete.contains(&trim(10)) && !p.delete.contains(&trim_ckpt(10)));
}

#[test]
fn sweep_deletes_markers_below_floor() {
    let other = Namespace::new("m").unwrap();
    let listed_trim = [
        trim(2),
        trim_ckpt(4),
        trim(10),      // the pass's own
        trim_ckpt(10), // at the floor
        trim(20),      // a racing compactor's, above
        trim_ckpt(30),
        keys::trim(&other, s(2), Seq(20)),
        log(2),
    ];
    let p = plan_sweep(&ns(), &floor(), &[], &[], &listed_trim);
    assert_eq!(p.delete, vec![trim(2), trim_ckpt(4)]);
}

#[test]
fn lower_floor_pass_never_deletes_higher_marker() {
    // A lagging compactor's pass with the floor at 10, while a higher pass's marker at 20
    // (and its floor checkpoint) exist: it deletes only below its own floor.
    let listed_trim = [trim(6), trim(20), trim_ckpt(20)];
    let ckpts = [ckpt(6), ckpt(10), ckpt(20)];
    let sums = [sum(6), sum(10), sum(20)];
    let sweep = plan_sweep(&ns(), &floor(), &[], &[], &listed_trim);
    let range = plan_range(&ns(), SegNo(6), &floor(), &[], &ckpts, &sums, None);
    for p in [&sweep, &range] {
        for k in &p.delete {
            if let Some((m, q, _)) = keys::parse_trim(k) {
                assert!((m, q) < (s(10), Seq(100)), "{}", k.as_str());
            }
        }
        assert!(!p.delete.contains(&trim(20)));
        assert!(!p.delete.contains(&trim_ckpt(20)));
    }
    assert_eq!(sweep.delete, vec![trim(6)]);
}

/// Non-vacuity: each GC mutation fails one of the tests above.
#[cfg(feature = "mutation-testing")]
mod mutations {
    use super::*;
    use cambiumdb_core::mutation::{self, Mutation};

    fn with<T>(m: Mutation, f: impl FnOnce() -> T) -> T {
        mutation::set(Some(m));
        let r = f();
        mutation::set(None);
        r
    }

    #[test]
    fn catches_gc_uses_unsummarised_floor() {
        // `unsummarised_checkpoint_not_eligible` expects the floor at 20.
        let floor = with(Mutation::GcUsesUnsummarisedFloor, || {
            floor_with_unsummarised_newest(1)
        });
        assert_eq!(floor, Some((s(30), Seq(300))));
    }

    #[test]
    fn catches_gc_deletes_fences() {
        // `range_keeps_fences_and_pins` and `sweep_deletes_strays` expect 1 and 5 kept.
        let (range, sweep) = with(Mutation::GcDeletesFences, || {
            let listed: Vec<Key> = (1..=12).map(log).collect();
            (
                plan_range(&ns(), SegNo(0), &floor(), &[older()], &[], &[], None),
                plan_sweep(&ns(), &floor(), &listed, &[], &[]),
            )
        });
        assert_eq!(logs(&range), vec![1, 2, 4, 5, 6, 8, 9]);
        assert_eq!(logs(&sweep), vec![1, 2, 4, 5, 6, 8, 9]);
    }

    #[test]
    fn catches_gc_ignores_pins() {
        // `range_keeps_fences_and_pins`, `range_deletes_written_blobs_not_pinned` and
        // `sweep_deletes_strays` expect 3, 7, (4,1) and (9,2) kept.
        let (range, sweep) = with(Mutation::GcIgnoresPins, || {
            let listed: Vec<Key> = (1..=12).map(log).collect();
            (
                plan_range(&ns(), SegNo(0), &floor(), &[older()], &[], &[], None),
                plan_sweep(&ns(), &floor(), &listed, &[blob(4, 1), blob(9, 2)], &[]),
            )
        });
        assert_eq!(logs(&range), vec![2, 3, 4, 6, 7, 8, 9]);
        assert_eq!(blobs(&range), vec![(2, 4), (4, 1), (6, 5), (8, 3), (9, 2)]);
        assert_eq!(logs(&sweep), vec![2, 3, 4, 6, 7, 8, 9]);
        assert_eq!(blobs(&sweep), vec![(4, 1), (9, 2)]);
    }
}
