//! Properties of the reader's classification (compaction-retention spec section 3.6.6):
//! `classify` is the spec's four clauses, and a reader interleaved with honest garbage
//! collection and thinning never reads `Corrupt`.
mod support;

use bytes::Bytes;
use cambiumdb_core::coverage::Coverage;
use cambiumdb_core::encoding::encode_checkpoint;
use cambiumdb_core::index::{replay, Index};
use cambiumdb_core::keys::{self, MarkerKind};
use cambiumdb_core::reader::{
    classify, Classification, ReadFailure, Reader, ReaderStep, StateReader,
};
use cambiumdb_core::retention::{largest_markers, Markers};
use cambiumdb_core::storage::{Key, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;
use std::collections::VecDeque;
use support::{build_log, ns, store_exec, Built, SegSpec, Store};

// ---- classify against a transcription of the spec ------------------------------------------

/// Spec section 3.6.6, clause by clause.
fn spec(
    seq: Seq,
    g: Option<(SegNo, Seq)>,
    k: Option<(SegNo, Seq)>,
    listing: Option<&[(SegNo, Seq)]>,
    every_relist_differed: bool,
) -> Classification {
    // 1. seq < q_g
    if let Some((_, q_g)) = g {
        if seq < q_g {
            return Classification::Trimmed {
                oldest: q_g,
                by: MarkerKind::History,
            };
        }
    }
    // 2. else, ckpt/F_g-q_g is not in the last listing and seq < q_k (state_at only)
    if let (Some(g), Some((_, q_k)), Some(listing)) = (g, k, listing) {
        if !listing.contains(&g) && seq < q_k {
            return Classification::Trimmed {
                oldest: q_k,
                by: MarkerKind::Checkpoint,
            };
        }
    }
    // 3. else, every re-list differed: Busy
    if every_relist_differed {
        return Classification::Busy;
    }
    // 4. else: Corrupt
    Classification::Corrupt
}

fn pair() -> impl Strategy<Value = (SegNo, Seq)> {
    (0u64..12, 0u64..40).prop_map(|(s, q)| (SegNo(s), Seq(q)))
}

/// History and checkpoint markers, as `(segment, last_seq)` pairs.
type MarkerPairs = (Vec<(SegNo, Seq)>, Vec<(SegNo, Seq)>);

fn markers() -> impl Strategy<Value = MarkerPairs> {
    (
        proptest::collection::vec(pair(), 0..4),
        proptest::collection::vec(pair(), 0..4),
    )
}

proptest! {
    #[test]
    fn classify_matches_spec(
        (history, checkpoint) in markers(),
        seq in 0u64..45,
        listing in proptest::collection::vec(pair(), 0..6),
        include_floor in any::<bool>(),
        value_read in any::<bool>(),
        changed in any::<bool>(),
    ) {
        let ns = ns();
        // A `trim/` listing in any order, with a key that is not a marker.
        let mut listed: Vec<Key> = history.iter().map(|&(s, q)| keys::trim(&ns, s, q))
            .chain(checkpoint.iter().map(|&(s, q)| keys::trim_ckpt(&ns, s, q)))
            .chain([keys::ckpt(&ns, SegNo(99), Seq(99))])
            .collect();
        listed.reverse();
        let m: Markers = largest_markers(&listed);
        prop_assert_eq!(m.history, history.iter().copied().max());
        prop_assert_eq!(m.checkpoint, checkpoint.iter().copied().max());

        let mut listing = listing;
        if let (true, Some(g)) = (include_floor, m.history) {
            listing.push(g);
        }
        listing.sort_unstable();
        listing.dedup();
        let last = if value_read { None } else { Some(&listing[..]) };
        let changed = changed && !value_read;
        let got = classify(Seq(seq), m, last, changed);
        prop_assert_eq!(got, spec(Seq(seq), m.history, m.checkpoint, last, changed));

        // Corollaries: no history marker, never Trimmed; at or above both markers, never.
        let trimmed = matches!(got, Classification::Trimmed { .. });
        if m.history.is_none() {
            prop_assert!(!trimmed, "trimmed without a history marker");
        }
        let top = m.history.map(|g| g.1).max(m.checkpoint.map(|k| k.1)).unwrap_or(Seq(0));
        if Seq(seq) >= top {
            prop_assert!(!trimmed, "trimmed at or above every marker");
        }
    }
}

// ---- a reader interleaved with honest GC and thinning --------------------------------------

/// A reader only reads.
fn exec(store: &mut Store, req: &StorageRequest) -> StorageResponse {
    assert!(
        matches!(
            req,
            StorageRequest::Get { .. } | StorageRequest::List { .. }
        ),
        "a reader sent {req:?}"
    );
    store_exec(store, req)
}

/// One store mutation of an honest compactor.
#[derive(Debug, Clone)]
enum Step {
    Put(Key),
    Delete(Key),
}

/// What a compactor does next, planned against the store when its turn comes.
#[derive(Debug, Clone, Copy)]
enum Pass {
    /// Write a checkpoint `n` slots above the newest listed one (at most the log's end).
    Checkpoint(u8),
    /// GC with its floor at the `n`-th listed checkpoint (mod count) at or above the largest
    /// history marker's floor: the marker, then the log below the floor except the floor's
    /// pins and slot 1 (the epoch start), then the checkpoints below it, then the markers of
    /// the checkpoints it deleted (spec section 3.6.4).
    Gc(u8),
    /// A lagging compactor's GC: like `Gc`, with its floor at a listed checkpoint strictly
    /// below the largest history marker's, so it writes a lower marker (spec section 3.6.3).
    LaggingGc(u8),
    /// A lagging compactor writes a checkpoint at the `n`-th slot (mod count) below the newest
    /// listed checkpoint that has none, then floors its GC there, marker first (re-review N1).
    LaggingCheckpoint(u8),
    /// Retention-off thinning cut at the `n`-th listed checkpoint (mod count) that is not the
    /// newest: the checkpoint marker, then the checkpoints below the cut.
    Thin(u8),
}

fn pass() -> impl Strategy<Value = Pass> {
    prop_oneof![
        (1u8..4).prop_map(Pass::Checkpoint),
        any::<u8>().prop_map(Pass::Gc),
        any::<u8>().prop_map(Pass::LaggingGc),
        any::<u8>().prop_map(Pass::LaggingCheckpoint),
        any::<u8>().prop_map(Pass::Thin),
    ]
}

struct World {
    log: Vec<Built>,
    store: Store,
}

impl World {
    fn new(segments: &[Vec<u8>], ckpts: &[usize]) -> World {
        const PATHS: [&str; 3] = ["a", "b", "c"];
        let specs: Vec<SegSpec> = segments
            .iter()
            .enumerate()
            .map(|(i, puts)| {
                SegSpec::puts(
                    1,
                    puts.iter()
                        .enumerate()
                        .map(|(j, p)| ((i * 4 + j) as u8, PATHS[*p as usize % 3], &b"v"[..]))
                        .collect(),
                )
            })
            .collect();
        let log = build_log(&ns(), &specs);
        let mut w = World {
            store: Store::new(),
            log,
        };
        for b in &w.log {
            w.store
                .insert(keys::log(&ns(), b.segment.header.segment), b.bytes.clone());
        }
        for &c in ckpts {
            let s = (c % w.log.len()) as u64 + 1;
            let (k, v) = w.checkpoint(s);
            w.store.insert(k, v);
        }
        w
    }

    fn index_through(&self, s: u64) -> Index {
        replay(
            None,
            self.log[..s as usize]
                .iter()
                .map(|b| (b.segment.clone(), b.hash)),
        )
        .unwrap()
    }

    fn q(&self, s: u64) -> Seq {
        self.log[s as usize - 1].segment.header.last_seq
    }

    fn checkpoint(&self, s: u64) -> (Key, Bytes) {
        let ck = self.index_through(s).to_checkpoint(&ns());
        (
            keys::ckpt(&ns(), SegNo(s), self.q(s)),
            encode_checkpoint(&ck),
        )
    }

    fn listed_ckpts(&self) -> Vec<(SegNo, Seq)> {
        self.store.keys().filter_map(keys::parse_ckpt).collect()
    }

    fn markers(&self) -> Markers {
        let trims: Vec<Key> = self.store.keys().cloned().collect();
        largest_markers(&trims)
    }

    /// The steps of `pass`, planned now; empty when it has nothing to do.
    fn plan(&self, pass: Pass) -> Vec<Step> {
        let ckpts = self.listed_ckpts();
        let n = self.log.len() as u64;
        match pass {
            Pass::Checkpoint(up) => {
                let s = ckpts.last().map_or(0, |c| c.0 .0) + u64::from(up);
                if s > n {
                    return vec![];
                }
                vec![Step::Put(keys::ckpt(&ns(), SegNo(s), self.q(s)))]
            }
            Pass::Gc(pick) | Pass::LaggingGc(pick) => {
                let g = self.markers().history;
                let lagging = matches!(pass, Pass::LaggingGc(_));
                let candidates: Vec<_> = ckpts
                    .iter()
                    .filter(|c| {
                        if lagging {
                            Some(**c) < g
                        } else {
                            Some(**c) >= g
                        }
                    })
                    .collect();
                if candidates.is_empty() {
                    return vec![];
                }
                let floor = *candidates[pick as usize % candidates.len()];
                self.gc_steps(&ckpts, floor)
            }
            Pass::LaggingCheckpoint(pick) => {
                // A slot below the newest checkpoint that has none: a lagging compactor
                // writes it there, then floors its GC at it.
                let Some(&(newest, _)) = ckpts.last() else {
                    return vec![];
                };
                let free: Vec<u64> = (1..newest.0)
                    .filter(|s| !ckpts.iter().any(|c| c.0 .0 == *s))
                    .collect();
                if free.is_empty() {
                    return vec![];
                }
                let s = free[pick as usize % free.len()];
                let floor = (SegNo(s), self.q(s));
                let mut steps = vec![Step::Put(keys::ckpt(&ns(), floor.0, floor.1))];
                steps.extend(self.gc_steps(&ckpts, floor));
                steps
            }
            Pass::Thin(pick) => {
                if ckpts.len() < 2 {
                    return vec![];
                }
                let below_newest = &ckpts[..ckpts.len() - 1];
                let (f, q) = below_newest[pick as usize % below_newest.len()];
                let mut steps = vec![Step::Put(keys::trim_ckpt(&ns(), f, q))];
                let deleted: Vec<_> = ckpts.iter().filter(|c| **c < (f, q)).copied().collect();
                for &(s, cq) in &deleted {
                    steps.push(Step::Delete(keys::ckpt(&ns(), s, cq)));
                }
                for &(s, cq) in &deleted {
                    steps.push(Step::Delete(keys::trim_ckpt(&ns(), s, cq)));
                }
                steps
            }
        }
    }

    /// A GC pass at `floor` given the listing `ckpts`: the marker, then the log below the
    /// floor except its pins and slot 1 (the epoch start), the checkpoints below it, and last
    /// those checkpoints' markers (spec section 3.6.4).
    fn gc_steps(&self, ckpts: &[(SegNo, Seq)], (f, q): (SegNo, Seq)) -> Vec<Step> {
        let pins: Vec<SegNo> = self.index_through(f.0).pinned_segments().collect();
        let mut steps = vec![Step::Put(keys::trim(&ns(), f, q))];
        for s in 2..f.0 {
            if !pins.contains(&SegNo(s)) {
                steps.push(Step::Delete(keys::log(&ns(), SegNo(s))));
            }
        }
        let deleted: Vec<_> = ckpts.iter().filter(|c| **c < (f, q)).copied().collect();
        for &(s, cq) in &deleted {
            steps.push(Step::Delete(keys::ckpt(&ns(), s, cq)));
        }
        for &(s, cq) in &deleted {
            steps.push(Step::Delete(keys::trim(&ns(), s, cq)));
            steps.push(Step::Delete(keys::trim_ckpt(&ns(), s, cq)));
        }
        steps
    }

    fn apply(&mut self, step: Step) {
        match step {
            Step::Put(k) => {
                let bytes = match keys::parse_ckpt(&k) {
                    Some((s, _)) => self.checkpoint(s.0).1,
                    None => Bytes::new(),
                };
                self.store.entry(k).or_insert(bytes);
            }
            Step::Delete(k) => {
                self.store.remove(&k);
            }
        }
    }
}

fn segments() -> impl Strategy<Value = Vec<Vec<u8>>> {
    // Some segments are fences (no puts).
    proptest::collection::vec(proptest::collection::vec(0u8..3, 0..3), 3..10)
}

/// One interleaving: a log, its first checkpoints, two compactors' passes (their steps
/// interleave), how many compactor steps run before the read starts, which of the reader
/// (0) and the two compactors (1, 2: one step; 3, 4: a whole pass) steps next, and the read's
/// seq.
type Case = (
    Vec<Vec<u8>>,
    Vec<usize>,
    [Vec<Pass>; 2],
    usize,
    Vec<u8>,
    u64,
);

fn case() -> impl Strategy<Value = Case> {
    (
        segments(),
        proptest::collection::vec(any::<usize>(), 0..4),
        [
            proptest::collection::vec(pass(), 0..8),
            proptest::collection::vec(pass(), 0..8),
        ],
        0usize..40,
        proptest::collection::vec(0u8..5, 0..100),
        any::<u64>(),
    )
}

/// Runs one interleaving; returns the read's result and the reader's coverage. Fails when an
/// `Ok` differs from the state the untouched store reads.
fn interleave(
    (segments, ckpts, passes, head, schedule, seq_pick): Case,
) -> Result<(Result<(), ReadFailure>, Coverage), TestCaseError> {
    let mut w = World::new(&segments, &ckpts);
    let last = w.q(w.log.len() as u64);
    let seq = Seq(seq_pick % (last.0 + 1));
    // The state at `seq` on the untouched store, for comparison.
    let want = drive_alone(&w.store, seq, last);

    let mut reader = StateReader::new(&ns(), seq, last);
    // Each compactor: its passes to come, and the steps of the one under way.
    let mut compactors: Vec<(VecDeque<Pass>, VecDeque<Step>)> = passes
        .into_iter()
        .map(|p| (p.into(), VecDeque::new()))
        .collect();
    let mut schedule = (0..head).map(|i| 1 + (i % 2) as u8).chain(schedule);
    let out = loop {
        // 1 or 2: one step of that compactor; 3 or 4: the rest of its pass (or the next whole
        // pass), between two reader requests; 0 (or the schedule ran out): one reader step.
        if let Some(c @ 1..=4) = schedule.next() {
            let (passes, steps) = &mut compactors[usize::from((c - 1) % 2)];
            if steps.is_empty() {
                if let Some(p) = passes.pop_front() {
                    *steps = w.plan(p).into();
                }
            }
            let n = if c <= 2 {
                steps.len().min(1)
            } else {
                steps.len()
            };
            for s in steps.drain(..n) {
                w.apply(s);
            }
            continue;
        }
        match reader.poll() {
            ReaderStep::Request(req) => {
                let resp = exec(&mut w.store, &req);
                reader.answer(resp);
            }
            ReaderStep::Done(out) => break out,
        }
    };
    let out = match out {
        // The same state; the last segment may differ (a checkpoint at a trailing fence).
        Ok(index) => {
            prop_assert_eq!(index.last_seq(), want.last_seq());
            prop_assert_eq!(index.outcomes(), want.outcomes());
            prop_assert_eq!(
                index.to_checkpoint(&ns()).entries,
                want.to_checkpoint(&ns()).entries
            );
            Ok(())
        }
        Err(e) => Err(e),
    };
    Ok((out, reader.coverage().clone()))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]
    #[test]
    fn reader_never_corrupt_on_honest_store(c in case()) {
        let (out, _) = interleave(c)?;
        if let Err(e) = out {
            prop_assert!(
                matches!(e, ReadFailure::Trimmed { .. } | ReadFailure::Busy { .. }),
                "honest store read {:?}",
                e
            );
        }
    }
}

/// Re-review N1 (ruling R60), aimed: GC and thinning run first, the read starts, and just
/// before its `trim/` List a lagging compactor writes a checkpoint below the newest and floors
/// its GC there. Returns the read's result; fails when an `Ok` differs from the untouched
/// store's state.
fn lagging_race(
    segments: &[Vec<u8>],
    ckpts: &[usize],
    (gc, thin, lag): (u8, u8, u8),
    seq_pick: u64,
) -> Result<Result<(), ReadFailure>, TestCaseError> {
    let mut w = World::new(segments, ckpts);
    let last = w.q(w.log.len() as u64);
    let seq = Seq(seq_pick % (last.0 + 1));
    let want = drive_alone(&w.store, seq, last);
    for pass in [Pass::Gc(gc), Pass::Thin(thin)] {
        for step in w.plan(pass) {
            w.apply(step);
        }
    }
    let mut reader = StateReader::new(&ns(), seq, last);
    let mut raced = false;
    let out = loop {
        match reader.poll() {
            ReaderStep::Request(req) => {
                if !raced
                    && matches!(&req, StorageRequest::List { prefix } if *prefix == keys::trim_prefix(&ns()))
                {
                    raced = true;
                    for step in w.plan(Pass::LaggingCheckpoint(lag)) {
                        w.apply(step);
                    }
                }
                let resp = exec(&mut w.store, &req);
                reader.answer(resp);
            }
            ReaderStep::Done(out) => break out,
        }
    };
    Ok(match out {
        Ok(index) => {
            prop_assert_eq!(index.last_seq(), want.last_seq());
            prop_assert_eq!(
                index.to_checkpoint(&ns()).entries,
                want.to_checkpoint(&ns()).entries
            );
            Ok(())
        }
        Err(e) => Err(e),
    })
}

/// A log, its first checkpoints, the picks of the GC, thinning and lagging passes, and the
/// read's seq.
type RaceCase = (Vec<Vec<u8>>, Vec<usize>, (u8, u8, u8), u64);

fn race_case() -> impl Strategy<Value = RaceCase> {
    (
        segments(),
        proptest::collection::vec(any::<usize>(), 2..6),
        (any::<u8>(), any::<u8>(), any::<u8>()),
        any::<u64>(),
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]
    #[test]
    fn lagging_checkpoint_race_never_corrupt((segments, ckpts, picks, seq) in race_case()) {
        if let Err(e) = lagging_race(&segments, &ckpts, picks, seq)? {
            prop_assert!(
                matches!(e, ReadFailure::Trimmed { .. } | ReadFailure::Busy { .. }),
                "honest store read {:?}",
                e
            );
        }
    }
}

/// The interleavings are not vacuous: over a fixed run they reach a retry and both `Trimmed`
/// clauses, and reads that succeed.
#[cfg(feature = "coverage")]
#[test]
fn interleavings_reach_every_clause() {
    use cambiumdb_core::coverage::{Item, ReaderItem};
    use proptest::strategy::ValueTree;
    use proptest::test_runner::{Config, TestRunner};
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        proptest::test_runner::TestRng::deterministic_rng(
            proptest::test_runner::RngAlgorithm::ChaCha,
        ),
    );
    let mut total = Coverage::default();
    let mut ok = 0;
    for _ in 0..4000 {
        let c = case().new_tree(&mut runner).unwrap().current();
        let (out, cov) = interleave(c).unwrap();
        ok += usize::from(out.is_ok());
        total.merge(&cov);
    }
    assert!(ok > 0);
    for item in [
        ReaderItem::Retried,
        ReaderItem::TrimmedByHistory,
        ReaderItem::TrimmedByCheckpoint,
    ] {
        assert!(
            total.count(Item::Reader(item)) > 0,
            "{item:?} never reached"
        );
    }
    assert_eq!(total.count(Item::Reader(ReaderItem::Corrupt)), 0);
}

/// `ReaderIgnoresMarker` makes honest trims read `Corrupt`: the property catches it.
#[cfg(feature = "mutation-testing")]
#[test]
fn ignoring_markers_is_caught() {
    use cambiumdb_core::mutation::{self, Mutation};
    use proptest::test_runner::TestRunner;
    mutation::set(Some(Mutation::ReaderIgnoresMarker));
    let mut runner = TestRunner::deterministic();
    let caught = runner.run(&case(), |c| {
        if let (Err(e), _) = interleave(c)? {
            prop_assert!(!matches!(e, ReadFailure::Corrupt(_)), "{:?}", e);
        }
        Ok(())
    });
    mutation::set(None);
    assert!(caught.is_err(), "the mutation survived");
}

fn drive_alone(store: &Store, seq: Seq, last: Seq) -> Index {
    let mut store = store.clone();
    let mut r = StateReader::new(&ns(), seq, last);
    loop {
        match r.poll() {
            ReaderStep::Request(req) => r.answer(exec(&mut store, &req)),
            ReaderStep::Done(out) => return out.expect("the untouched store reads"),
        }
    }
}
