//! Properties of GC planning: no plan deletes anything still needed, the sweep deletes every
//! stray, and the List prefixes below the floor cover exactly the slots `1..=floor`.
use cambiumdb_core::keys;
use cambiumdb_core::keys::MarkerKind;
use cambiumdb_core::retention::{
    largest_markers, plan_range, plan_sweep, prefixes_at_or_below, GcPlan, Markers,
};
use cambiumdb_core::storage::Key;
use cambiumdb_core::types::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

fn ns() -> Namespace {
    Namespace::new("n").unwrap()
}

/// One GC situation: the floor's summary, what the range plan is given, and what Lists show.
#[derive(Debug, Clone)]
struct World {
    floor: CheckpointSummary,
    prev_floor: SegNo,
    /// The previous floor's summary: what it pinned, for the range plan (ruling R34).
    prev_pins: CheckpointSummary,
    written: Vec<CheckpointSummary>,
    listed_ckpts: Vec<Key>,
    listed_sums: Vec<Key>,
    listed_log: Vec<Key>,
    listed_blobs: Vec<Key>,
    /// The `trim/` listing: markers of either kind, some above the floor (a racing pass's).
    listed_trim: Vec<Key>,
}

fn pair_key(f: fn(&Namespace, SegNo, Seq) -> Key, n: u64) -> Key {
    f(&ns(), SegNo(n), Seq(10 * n))
}

fn world() -> impl Strategy<Value = World> {
    (1u64..40).prop_flat_map(|f| {
        let top = f + 10;
        let slot = 1..=top;
        let blob = (1..=top, 0u8..4);
        (
            proptest::collection::btree_set(1..=f, 0..8), // pinned segments
            proptest::collection::btree_set((1..=f, 0u8..4), 0..6), // pinned blobs
            proptest::collection::btree_set(1..=top, 0..6), // epoch starts
            proptest::collection::vec(blob.clone(), 0..12), // blobs written
            0..=top,                                      // previous floor
            proptest::collection::btree_set(slot.clone(), 0..8), // checkpoints
            proptest::collection::btree_set(slot.clone(), 0..8), // summaries
            proptest::collection::btree_set(slot, 0..30), // listed log slots
            proptest::collection::vec(blob.clone(), 0..12), // listed strays
            proptest::collection::btree_set(1..=top, 0..8), // previously pinned segments
            proptest::collection::btree_set(blob, 0..6),  // previously pinned blobs
            proptest::collection::btree_set((1..=top, any::<bool>()), 0..8), // markers
        )
            .prop_map(
                move |(
                    pins,
                    pinned_blobs,
                    fences,
                    written,
                    prev,
                    ckpts,
                    sums,
                    log,
                    strays,
                    prev_pins,
                    prev_blobs,
                    markers,
                )| {
                    let floor = CheckpointSummary {
                        segment: SegNo(f),
                        last_seq: Seq(10 * f),
                        checkpoint_sha256: [0; 32],
                        pinned_segments: pins.into_iter().map(SegNo).collect(),
                        pinned_blobs: pinned_blobs
                            .iter()
                            .map(|&(n, b)| (SegNo(n), [b; 32]))
                            .collect(),
                        epoch_starts: fences.into_iter().map(SegNo).collect(),
                        blobs_written: Vec::new(),
                        covers_from: SegNo(0),
                    };
                    let written: Vec<(SegNo, [u8; 32])> = written
                        .iter()
                        .chain(&pinned_blobs)
                        .map(|&(n, b)| (SegNo(n), [b; 32]))
                        .collect();
                    let older = CheckpointSummary {
                        blobs_written: written.clone(),
                        ..floor.clone()
                    };
                    // The floor's own checkpoint and a newer one are always listed.
                    let mut listed_ckpts: Vec<Key> = ckpts
                        .into_iter()
                        .chain([f, top])
                        .map(|n| pair_key(keys::ckpt, n))
                        .collect();
                    listed_ckpts.push(keys::epoch(&ns(), Epoch(1)));
                    let mut listed_sums: Vec<Key> = sums
                        .into_iter()
                        .chain([f, top])
                        .map(|n| pair_key(keys::sum, n))
                        .collect();
                    listed_sums.push(keys::ckpt(&Namespace::new("m").unwrap(), SegNo(1), Seq(1)));
                    let mut listed_log: Vec<Key> = log
                        .into_iter()
                        .map(|n| keys::log(&ns(), SegNo(n)))
                        .collect();
                    listed_log.push(keys::epoch(&ns(), Epoch(2)));
                    listed_log.push(keys::log(&Namespace::new("m").unwrap(), SegNo(1)));
                    let mut listed_blobs: Vec<Key> = strays
                        .iter()
                        .map(|&(n, b)| (SegNo(n), [b; 32]))
                        .chain(written)
                        .map(|(n, hash)| keys::blob(&ns(), n, &hash))
                        .collect();
                    listed_blobs.push(keys::epoch(&ns(), Epoch(3)));
                    let prev_pins = CheckpointSummary {
                        segment: SegNo(prev),
                        pinned_segments: prev_pins.into_iter().map(SegNo).collect(),
                        pinned_blobs: prev_blobs
                            .into_iter()
                            .map(|(n, b)| (SegNo(n), [b; 32]))
                            .collect(),
                        ..floor.clone()
                    };
                    let mut listed_trim: Vec<Key> = markers
                        .into_iter()
                        .chain([(f, false)])
                        .map(|(n, ckpt)| {
                            pair_key(if ckpt { keys::trim_ckpt } else { keys::trim }, n)
                        })
                        .collect();
                    listed_trim.push(keys::trim(&Namespace::new("m").unwrap(), SegNo(1), Seq(1)));
                    listed_trim.push(keys::log(&ns(), SegNo(1)));
                    World {
                        floor,
                        prev_floor: SegNo(prev),
                        prev_pins,
                        written: vec![older],
                        listed_ckpts,
                        listed_sums,
                        listed_log,
                        listed_blobs,
                        listed_trim,
                    }
                },
            )
    })
}

fn plans(w: &World) -> [GcPlan; 2] {
    [
        plan_range(
            &ns(),
            w.prev_floor,
            &w.floor,
            &w.written,
            &w.listed_ckpts,
            &w.listed_sums,
            Some(&w.prev_pins),
        ),
        plan_sweep(
            &ns(),
            &w.floor,
            &w.listed_log,
            &w.listed_blobs,
            &w.listed_trim,
        ),
    ]
}

/// Every key in `p` that must not be deleted, with the reason: at or above the floor (log
/// slots at or above it, blob slots above it; checkpoints and summaries at or above it), a
/// kept fence, pinned, an
/// `epoch/` object, another namespace's, the newest checkpoint, unrecognised, a duplicate, or
/// a summary deleted before its checkpoint.
fn needed_violations(w: &World, p: &GcPlan) -> Vec<String> {
    let f = &w.floor;
    let floor_pair = (f.segment, f.last_seq);
    let newest = w.listed_ckpts.iter().filter_map(keys::parse_ckpt).max();
    let mut bad = Vec::new();
    let mut seen = BTreeSet::new();
    for (i, k) in p.delete.iter().enumerate() {
        let s = k.as_str();
        let why = if !seen.insert(k) {
            Some("duplicate")
        } else if !s.starts_with("ns/n/") {
            Some("another namespace")
        } else if s.contains("/epoch/") {
            Some("epoch object")
        } else if s.contains("/log/") {
            let n = SegNo(keys::parse_number(k).expect("a log key"));
            if n > f.segment {
                Some("log above the floor")
            } else if n == f.segment {
                Some("the floor's own slot")
            } else if f.epoch_starts.contains(&n) {
                Some("kept fence")
            } else if f.pinned_segments.contains(&n) {
                Some("pinned segment")
            } else {
                None
            }
        } else if let Some(b) = keys::parse_blob(k) {
            if b.0 > f.segment {
                Some("blob above the floor")
            } else if f.pinned_blobs.contains(&b) {
                Some("pinned blob")
            } else {
                None
            }
        } else if let Some(c) = keys::parse_ckpt(k) {
            if Some(c) == newest {
                Some("newest checkpoint")
            } else if c >= floor_pair {
                Some("checkpoint at or above the floor")
            } else {
                None
            }
        } else if let Some(c) = keys::parse_sum(k) {
            let ckpt = keys::ckpt(&ns(), c.0, c.1);
            if c >= floor_pair {
                Some("summary at or above the floor")
            } else if p.delete[i..].contains(&ckpt) {
                Some("summary before its checkpoint")
            } else {
                None
            }
        } else if let Some((m, q, _)) = keys::parse_trim(k) {
            let later = &p.delete[i..];
            if (m, q) >= floor_pair {
                Some("marker at or above the floor")
            } else if later.iter().any(|l| !l.as_str().contains("/trim/")) {
                Some("marker before another delete")
            } else {
                None
            }
        } else {
            Some("unrecognised key")
        };
        if let Some(why) = why {
            bad.push(format!("{s}: {why}"));
        }
    }
    bad
}

fn check_needed(w: &World) -> Result<(), TestCaseError> {
    for p in plans(w) {
        let bad = needed_violations(w, &p);
        prop_assert!(bad.is_empty(), "{bad:?}");
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn plans_never_delete_needed(w in world()) {
        check_needed(&w)?;
    }

    /// The sweep deletes every listed log slot below the floor and blob at or below it that is
    /// neither pinned nor a fence; the range plan does the same for the slots from
    /// `prev_floor` on, by number, for blobs the summaries say were written above it, and for
    /// what the previous floor pinned.
    #[test]
    fn plans_delete_everything_unneeded(w in world()) {
        let f = &w.floor;
        let keep_log = |n: u64| {
            n < f.segment.0
                && !f.epoch_starts.contains(&SegNo(n))
                && !f.pinned_segments.contains(&SegNo(n))
        };
        let keep_blob = |b: &(SegNo, [u8; 32])| b.0 <= f.segment && !f.pinned_blobs.contains(b);
        let [range, sweep] = plans(&w);

        let swept: BTreeSet<&Key> = sweep.delete.iter().collect();
        let mut want: BTreeSet<&Key> = BTreeSet::new();
        for k in &w.listed_log {
            if k.as_str().starts_with("ns/n/log/") && keep_log(keys::parse_number(k).unwrap()) {
                want.insert(k);
            }
        }
        for k in &w.listed_blobs {
            let ours = k.as_str().starts_with("ns/n/");
            if ours && keys::parse_blob(k).is_some_and(|b| keep_blob(&b)) {
                want.insert(k);
            }
        }
        for k in &w.listed_trim {
            let ours = k.as_str().starts_with("ns/n/");
            if ours && keys::parse_trim(k).is_some_and(|(m, q, _)| (m, q) < (f.segment, f.last_seq)) {
                want.insert(k);
            }
        }
        prop_assert_eq!(swept, want);

        let ranged: BTreeSet<&Key> = range.delete.iter().collect();
        let in_range = |n: SegNo| n > w.prev_floor;
        let unpinned = |n: SegNo| w.prev_pins.pinned_segments.contains(&n);
        let mut want: BTreeSet<Key> = (1..=f.segment.0)
            .filter(|&n| keep_log(n) && (SegNo(n) >= w.prev_floor || unpinned(SegNo(n))))
            .map(|n| keys::log(&ns(), SegNo(n)))
            .collect();
        for s in &w.written {
            for b in &s.blobs_written {
                if keep_blob(b) && in_range(b.0) {
                    want.insert(keys::blob(&ns(), b.0, &b.1));
                }
            }
        }
        for b in &w.prev_pins.pinned_blobs {
            if keep_blob(b) {
                want.insert(keys::blob(&ns(), b.0, &b.1));
            }
        }
        for k in w.listed_ckpts.iter().chain(&w.listed_sums) {
            if !k.as_str().starts_with("ns/n/") {
                continue;
            }
            let pair = keys::parse_ckpt(k).or_else(|| keys::parse_sum(k));
            if pair.is_some_and(|c| c < (f.segment, f.last_seq)) {
                want.insert(k.clone());
            }
            // Both markers of every checkpoint the pass deletes.
            if let Some((m, q)) = keys::parse_ckpt(k).filter(|&c| c < (f.segment, f.last_seq)) {
                want.insert(keys::trim(&ns(), m, q));
                want.insert(keys::trim_ckpt(&ns(), m, q));
            }
        }
        prop_assert_eq!(ranged, want.iter().collect::<BTreeSet<_>>());
        prop_assert_eq!(range.pinned_segments, f.pinned_segments.len() as u64);
        prop_assert_eq!(sweep.pinned_segments, f.pinned_segments.len() as u64);
    }

    /// The largest marker of each kind is the maximum of the parsed pairs: any order of the
    /// listing, with other keys mixed in, gives the same `Markers`.
    #[test]
    fn largest_marker_ignores_order(
        markers in proptest::collection::vec((0u64..50, 0u64..50, any::<bool>()), 0..12),
        foreign in proptest::collection::vec(0u64..50, 0..6),
        shuffle in proptest::collection::vec(any::<prop::sample::Index>(), 0..24),
    ) {
        let mut listed: Vec<Key> = markers
            .iter()
            .map(|&(m, q, ckpt)| {
                let k = if ckpt { keys::trim_ckpt } else { keys::trim };
                k(&ns(), SegNo(m), Seq(q))
            })
            .collect();
        for &n in &foreign {
            listed.push(keys::ckpt(&ns(), SegNo(n), Seq(n)));
            listed.push(keys::log(&ns(), SegNo(n)));
        }
        let want = Markers {
            history: markers
                .iter()
                .filter(|m| !m.2)
                .map(|&(m, q, _)| (SegNo(m), Seq(q)))
                .max(),
            checkpoint: markers
                .iter()
                .filter(|m| m.2)
                .map(|&(m, q, _)| (SegNo(m), Seq(q)))
                .max(),
        };
        prop_assert_eq!(largest_markers(&listed), want);
        let n = listed.len();
        if n > 1 {
            for (i, ix) in shuffle.iter().enumerate() {
                listed.swap(i % n, ix.index(n));
            }
        }
        prop_assert_eq!(largest_markers(&listed), want);
        listed.reverse();
        prop_assert_eq!(largest_markers(&listed), want);
        for k in &listed {
            if let Some((_, _, kind)) = keys::parse_trim(k) {
                prop_assert!(matches!(kind, MarkerKind::History | MarkerKind::Checkpoint));
            }
        }
    }

    /// A slot key matches one of the prefixes exactly when its slot is in `1..=floor`, and
    /// then exactly one.
    #[test]
    fn prefixes_cover_exactly(
        floor in prop_oneof![0u64..2_000, any::<u64>(), Just(u64::MAX)],
        probes in proptest::collection::vec(any::<u64>(), 0..16),
        near in proptest::collection::vec(0u64..2_000, 0..16),
    ) {
        let base = keys::log_prefix(&ns());
        let prefixes = prefixes_at_or_below(&base, SegNo(floor));
        prop_assert!(prefixes.len() <= 2 * 9 * 20, "{} prefixes", prefixes.len());
        for p in &prefixes {
            prop_assert!(p.as_str().starts_with(base.as_str()));
        }
        let mut candidates = vec![
            0,
            1,
            floor,
            floor.saturating_add(1),
            floor.saturating_sub(1),
            u64::MAX,
        ];
        candidates.extend(probes);
        candidates.extend(near.iter().map(|d| floor.saturating_sub(*d)));
        candidates.extend(near.iter().map(|d| floor.saturating_add(*d)));
        for n in candidates {
            let key = keys::log(&ns(), SegNo(n));
            let hits = prefixes.iter().filter(|p| key.as_str().starts_with(p.as_str())).count();
            let want = usize::from((1..=floor).contains(&n));
            prop_assert_eq!(hits, want, "slot {} floor {}", n, floor);
            // The same prefixes, on the blob base, cover the blobs keyed to those slots.
            let blob_base = keys::blob_prefix(&ns());
            let blob = keys::blob(&ns(), SegNo(n), &[7; 32]);
            let hits = prefixes_at_or_below(&blob_base, SegNo(floor))
                .iter()
                .filter(|p| blob.as_str().starts_with(p.as_str()))
                .count();
            prop_assert_eq!(hits, want, "blob slot {} floor {}", n, floor);
        }
    }
}

#[test]
fn prefixes_small_floors() {
    let base = keys::log_prefix(&ns());
    let digits = |p: &Key| p.as_str()[base.as_str().len()..].to_string();
    assert!(prefixes_at_or_below(&base, SegNo(0)).is_empty());
    let one: Vec<String> = prefixes_at_or_below(&base, SegNo(1))
        .iter()
        .map(digits)
        .collect();
    assert_eq!(one, vec![format!("{:020}", 1)]);
    // 1..=9 one by one, then 10..=99 as one 19-digit prefix per ten.
    let p: Vec<String> = prefixes_at_or_below(&base, SegNo(99))
        .iter()
        .map(digits)
        .collect();
    assert_eq!(p.len(), 9 + 9);
    assert_eq!(p[9], format!("{:019}", 1));
}

/// Non-vacuity: with a GC mutation on, `plans_never_delete_needed` finds a counterexample.
#[cfg(feature = "mutation-testing")]
mod mutations {
    use super::*;
    use cambiumdb_core::mutation::{self, Mutation};
    use proptest::test_runner::{Config, TestError, TestRunner};

    fn caught(m: Mutation) -> String {
        mutation::set(Some(m));
        let mut runner = TestRunner::new(Config {
            cases: 256,
            failure_persistence: None,
            ..Config::default()
        });
        let r = runner.run(&world(), |w| check_needed(&w));
        mutation::set(None);
        match r {
            Err(TestError::Fail(why, _)) => why.to_string(),
            other => panic!("{m:?} not caught: {other:?}"),
        }
    }

    #[test]
    fn plans_never_delete_needed_catches_gc_deletes_fences() {
        let why = caught(Mutation::GcDeletesFences);
        assert!(why.contains("kept fence"), "{why}");
    }

    #[test]
    fn plans_never_delete_needed_catches_gc_ignores_pins() {
        let why = caught(Mutation::GcIgnoresPins);
        assert!(why.contains("pinned"), "{why}");
    }
}
