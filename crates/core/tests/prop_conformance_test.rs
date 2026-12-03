//! Property test for `conformance::check` against a small reference checker written here.
//!
//! Traces are built from a script run against a sequential model of a create-only store with
//! three keys: puts that answer Created/AlreadyExists honestly, Ambiguous puts that either land
//! or not, Transient puts that do not land, Gets (some failing, some overlapping a Created put
//! and free to see it or not) and Lists. That trace is consistent; then zero to two corruptions
//! of three kinds are applied: a second `Created`, a stale Get or List after a `Created`, and a
//! Get after an Ambiguous put that disagrees with the others on whether it landed. The reference
//! checks only the three rules those corruptions break, and must agree with `check` on
//! pass/fail. Over all cases both verdicts and every corruption kind must occur often.
//!
//! Case count: `checker_agrees_with_reference` 512.
use bytes::Bytes;
use cambiumdb_core::conformance::{check, TraceEvent};
use cambiumdb_core::storage::{
    Key, PutOutcome, StorageError, StorageRequest as Rq, StorageResponse as Rs,
};
use cambiumdb_core::types::Instant;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{Config, RngSeed, TestRunner};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};

const KEYS: [&str; 3] = ["k/a", "k/b", "k/c"];
const PREFIXES: [&str; 5] = ["k/", "k/a", "k/b", "k/c", "x/"];

fn key(s: &str) -> Key {
    Key::new(s.to_string()).unwrap()
}

#[derive(Debug, Clone)]
enum PutKind {
    /// Created when the key is absent, AlreadyExists when present.
    Honest,
    Ambiguous {
        lands: bool,
    },
    Transient,
}

#[derive(Debug, Clone)]
enum Step {
    Put {
        key: usize,
        kind: PutKind,
    },
    /// `overlap`: when the previous step was a Created put on this key, run concurrently with
    /// it and return `see ? bytes : None` (both are allowed).
    Get {
        key: usize,
        overlap: bool,
        see: bool,
    },
    GetFails {
        key: usize,
    },
    List {
        prefix: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Corruption {
    DoubleCreated,
    Stale,
    FlipFlop,
}

/// Skewed towards the first key so one key sees enough traffic for ambiguous windows.
fn key_idx() -> impl Strategy<Value = usize> {
    prop_oneof![3 => Just(0usize), 1 => Just(1usize), 1 => Just(2usize)]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => (key_idx(), prop_oneof![
            3 => Just(PutKind::Honest),
            2 => any::<bool>().prop_map(|lands| PutKind::Ambiguous { lands }),
            1 => Just(PutKind::Transient),
        ]).prop_map(|(key, kind)| Step::Put { key, kind }),
        4 => (key_idx(), any::<bool>(), any::<bool>())
            .prop_map(|(key, overlap, see)| Step::Get { key, overlap, see }),
        1 => key_idx().prop_map(|key| Step::GetFails { key }),
        2 => (0..PREFIXES.len()).prop_map(|prefix| Step::List { prefix }),
    ]
}

const KINDS: [Corruption; 3] = [
    Corruption::DoubleCreated,
    Corruption::Stale,
    Corruption::FlipFlop,
];

fn corruption() -> impl Strategy<Value = (Corruption, Index)> {
    (
        // FlipFlop needs an ambiguous put with two Gets in its window, so it has the fewest
        // targets; ask for it most often (any kind falls back to the others).
        prop_oneof![
            1 => Just(Corruption::DoubleCreated),
            1 => Just(Corruption::Stale),
            3 => Just(Corruption::FlipFlop),
        ],
        any::<Index>(),
    )
}

fn ev(req: Rq, resp: Rs, start: u64, end: u64) -> TraceEvent {
    TraceEvent {
        req,
        resp,
        start: Instant(start),
        end: Instant(end),
    }
}

/// Runs the script against a sequential create-only store. Step `i` takes [10i, 10i+10], so
/// each call starts exactly when the previous one ends (the boundary counts as "after");
/// an overlapping Get sits inside the previous step's interval.
fn consistent_trace(steps: &[Step]) -> Vec<TraceEvent> {
    let mut store: [Option<Bytes>; 3] = [None, None, None];
    let mut trace: Vec<TraceEvent> = Vec::new();
    let mut prev_created: Option<(usize, Bytes)> = None;
    for (i, s) in steps.iter().enumerate() {
        let (start, end) = (10 * i as u64, 10 * i as u64 + 10);
        let mut created = None;
        match s {
            Step::Put { key: k, kind } => {
                let bytes = Bytes::from(format!("v{i}"));
                let outcome = match kind {
                    PutKind::Honest if store[*k].is_none() => {
                        store[*k] = Some(bytes.clone());
                        created = Some((*k, bytes.clone()));
                        Ok(PutOutcome::Created)
                    }
                    PutKind::Honest => Ok(PutOutcome::AlreadyExists),
                    PutKind::Ambiguous { lands } => {
                        if *lands && store[*k].is_none() {
                            store[*k] = Some(bytes.clone());
                        }
                        Err(StorageError::Ambiguous)
                    }
                    PutKind::Transient => Err(StorageError::Transient),
                };
                trace.push(ev(
                    Rq::PutIfAbsent {
                        key: key(KEYS[*k]),
                        bytes,
                    },
                    Rs::Put(outcome),
                    start,
                    end,
                ));
            }
            Step::Get {
                key: k,
                overlap,
                see,
            } => {
                let req = Rq::Get {
                    key: key(KEYS[*k]),
                    range: None,
                };
                match &prev_created {
                    Some((pk, bytes)) if *overlap && pk == k => {
                        let got = see.then(|| bytes.clone());
                        trace.push(ev(req, Rs::Get(Ok(got)), start - 9, start - 7));
                    }
                    _ => trace.push(ev(req, Rs::Get(Ok(store[*k].clone())), start, end)),
                }
            }
            Step::GetFails { key: k } => trace.push(ev(
                Rq::Get {
                    key: key(KEYS[*k]),
                    range: None,
                },
                Rs::Get(Err(StorageError::Transient)),
                start,
                end,
            )),
            Step::List { prefix } => {
                let p = PREFIXES[*prefix];
                let keys = KEYS
                    .iter()
                    .zip(&store)
                    .filter(|(k, b)| b.is_some() && k.starts_with(p))
                    .map(|(k, _)| key(k))
                    .collect();
                trace.push(ev(
                    Rq::List { prefix: key(p) },
                    Rs::List(Ok(keys)),
                    start,
                    end,
                ));
            }
        }
        prev_created = created;
    }
    trace
}

struct PutView<'a> {
    bytes: &'a Bytes,
    outcome: &'a Result<PutOutcome, StorageError>,
    start: Instant,
    end: Instant,
    idx: usize,
}

fn puts_of<'a>(trace: &'a [TraceEvent], k: &Key) -> Vec<PutView<'a>> {
    trace
        .iter()
        .enumerate()
        .filter_map(|(idx, e)| match (&e.req, &e.resp) {
            (Rq::PutIfAbsent { key, bytes }, Rs::Put(outcome)) if key == k => Some(PutView {
                bytes,
                outcome,
                start: e.start,
                end: e.end,
                idx,
            }),
            _ => None,
        })
        .collect()
}

fn successful_get<'a>(e: &'a TraceEvent, k: &Key) -> Option<&'a Option<Bytes>> {
    match (&e.req, &e.resp) {
        (Rq::Get { key, .. }, Rs::Get(Ok(got))) if key == k => Some(got),
        _ => None,
    }
}

/// Indexes of the successful Gets of `k` that fall in ambiguous put `a`'s window: starting after
/// it ended, ending before the next put to `k` that could change what Gets see started.
fn ambiguous_window(trace: &[TraceEvent], puts: &[PutView], a: &PutView, k: &Key) -> Vec<usize> {
    let window_end = puts
        .iter()
        .filter(|p| p.idx != a.idx && p.start >= a.end)
        .filter(|p| {
            matches!(
                p.outcome,
                Ok(PutOutcome::Created) | Err(StorageError::Ambiguous)
            )
        })
        .map(|p| p.start)
        .min();
    trace
        .iter()
        .enumerate()
        .filter(|(_, e)| successful_get(e, k).is_some())
        .filter(|(_, e)| e.start >= a.end && window_end.is_none_or(|w| e.end <= w))
        .map(|(i, _)| i)
        .collect()
}

/// The reference: per key, (R1) at most one Created; (R2) after a Created put ends, every Get
/// of the key returns its bytes and every List covering the key contains it; (R3) the Gets in
/// an Ambiguous put's window that return None or its bytes all agree on whether it landed.
fn reference_passes(trace: &[TraceEvent]) -> bool {
    KEYS.iter().all(|name| {
        let k = key(name);
        let puts = puts_of(trace, &k);
        let created: Vec<&PutView> = puts
            .iter()
            .filter(|p| matches!(p.outcome, Ok(PutOutcome::Created)))
            .collect();
        let r1 = created.len() <= 1;
        let r2 = created.iter().all(|c| {
            trace.iter().filter(|e| e.start >= c.end).all(|e| {
                if let Some(got) = successful_get(e, &k) {
                    return got.as_ref() == Some(c.bytes);
                }
                match (&e.req, &e.resp) {
                    (Rq::List { prefix }, Rs::List(Ok(keys)))
                        if name.starts_with(prefix.as_str()) =>
                    {
                        keys.contains(&k)
                    }
                    _ => true,
                }
            })
        });
        let r3 = puts
            .iter()
            .filter(|p| matches!(p.outcome, Err(StorageError::Ambiguous)))
            .all(|a| {
                let landed: BTreeSet<bool> = ambiguous_window(trace, &puts, a, &k)
                    .into_iter()
                    .filter_map(|i| match successful_get(&trace[i], &k).unwrap() {
                        None => Some(false),
                        Some(b) if b == a.bytes => Some(true),
                        Some(_) => None,
                    })
                    .collect();
                landed.len() <= 1
            });
        r1 && r2 && r3
    })
}

fn set_get(e: &mut TraceEvent, got: Option<Bytes>) {
    e.resp = Rs::Get(Ok(got));
}

/// Applies one corruption to a consistent trace, if it has a target. Each applied corruption
/// breaks one reference rule; `windows` keeps two FlipFlops from cancelling in one window.
fn corrupt(
    trace: &mut [TraceEvent],
    c: Corruption,
    sel: Index,
    windows: &mut BTreeSet<usize>,
) -> bool {
    // (event index, key index, extra) candidates, computed on the current trace.
    let mut targets: Vec<(usize, usize, Option<usize>)> = Vec::new();
    for (ki, name) in KEYS.iter().enumerate() {
        let k = key(name);
        let puts = puts_of(trace, &k);
        let created = puts
            .iter()
            .find(|p| matches!(p.outcome, Ok(PutOutcome::Created)));
        match c {
            Corruption::DoubleCreated => {
                if created.is_some() {
                    targets.extend(
                        puts.iter()
                            .filter(|p| matches!(p.outcome, Ok(PutOutcome::AlreadyExists)))
                            .map(|p| (p.idx, ki, None)),
                    );
                }
            }
            Corruption::Stale => {
                let Some(c) = created else { continue };
                for (i, e) in trace.iter().enumerate().filter(|(_, e)| e.start >= c.end) {
                    let stale_get = matches!(successful_get(e, &k), Some(Some(_)));
                    let listed = matches!((&e.req, &e.resp),
                        (Rq::List { .. }, Rs::List(Ok(keys))) if keys.contains(&k));
                    if stale_get || listed {
                        targets.push((i, ki, None));
                    }
                }
            }
            Corruption::FlipFlop => {
                for a in puts
                    .iter()
                    .filter(|p| matches!(p.outcome, Err(StorageError::Ambiguous)))
                {
                    if windows.contains(&a.idx) {
                        continue;
                    }
                    let relevant: Vec<usize> = ambiguous_window(trace, &puts, a, &k)
                        .into_iter()
                        .filter(|&i| match successful_get(&trace[i], &k).unwrap() {
                            None => true,
                            Some(b) => b == a.bytes,
                        })
                        .collect();
                    if relevant.len() >= 2 {
                        targets.extend(relevant.into_iter().map(|i| (i, ki, Some(a.idx))));
                    }
                }
            }
        }
    }
    if targets.is_empty() {
        return false;
    }
    let (i, ki, amb) = targets[sel.index(targets.len())];
    let k = key(KEYS[ki]);
    match c {
        Corruption::DoubleCreated => trace[i].resp = Rs::Put(Ok(PutOutcome::Created)),
        Corruption::Stale => match &mut trace[i].resp {
            Rs::List(Ok(keys)) => keys.retain(|x| x != &k),
            _ => set_get(&mut trace[i], None),
        },
        Corruption::FlipFlop => {
            let a = amb.unwrap();
            windows.insert(a);
            let Rq::PutIfAbsent { bytes, .. } = &trace[a].req else {
                unreachable!()
            };
            let a_bytes = bytes.clone();
            let flipped = match successful_get(&trace[i], &k).unwrap() {
                None => Some(a_bytes),
                Some(_) => None,
            };
            set_get(&mut trace[i], flipped);
        }
    }
    true
}

#[test]
fn checker_agrees_with_reference() {
    const CASES: u32 = 512;
    let passes = AtomicUsize::new(0);
    let fails = AtomicUsize::new(0);
    let applied = [
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    ];
    let strategy = (
        proptest::collection::vec(step(), 1..=32),
        prop_oneof![
            Just(Vec::new()),
            proptest::collection::vec(corruption(), 1..=2),
        ],
    );
    let mut runner = TestRunner::new(Config {
        cases: CASES,
        // Fixed seed: deterministic in CI, and every failure (including the aggregate count
        // assertions below, which have no per-case input) reproduces by re-running the test.
        rng_seed: RngSeed::Fixed(0x5eed_cab1),
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&strategy, |(steps, corruptions)| {
            let mut trace = consistent_trace(&steps);
            prop_assert!(
                reference_passes(&trace),
                "consistent trace fails the reference"
            );
            let mut windows = BTreeSet::new();
            // Each requested corruption falls back to the next kind when it has no target.
            for (c, sel) in corruptions {
                let start = KINDS.iter().position(|k| *k == c).unwrap();
                if let Some(k) = (0..3)
                    .map(|j| KINDS[(start + j) % 3])
                    .find(|k| corrupt(&mut trace, *k, sel, &mut windows))
                {
                    applied[k as usize].fetch_add(1, Ordering::Relaxed);
                }
            }
            let want = reference_passes(&trace);
            let got = check(&trace);
            prop_assert_eq!(got.is_ok(), want, "check returned {:?}", got);
            if want {
                passes.fetch_add(1, Ordering::Relaxed);
            } else {
                fails.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })
        .unwrap();
    let (p, f) = (passes.into_inner(), fails.into_inner());
    let n = CASES as usize;
    assert!(
        p * 5 >= n && f * 5 >= n,
        "verdicts too lopsided: {p} pass, {f} fail"
    );
    for (kind, count) in ["DoubleCreated", "Stale", "FlipFlop"].iter().zip(&applied) {
        let count = count.load(Ordering::Relaxed);
        assert!(count * 32 >= n, "{kind} applied only {count} times");
    }
}
