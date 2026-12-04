//! Property test for `conformance::check` against a small reference checker written here.
//!
//! Traces are built from a script run against a sequential model of a create-only store with
//! three keys: puts that answer Created/AlreadyExists honestly, Ambiguous puts that either land
//! or not, Transient puts that do not land, deletes (Ok, Ambiguous that either land or not, and
//! Transient), Gets (some failing, some overlapping a Created put and free to see it or not) and
//! Lists. That trace is consistent; then zero to two corruptions of four kinds are applied: a
//! second `Created`, a stale Get or List after a `Created`, a Get after an Ambiguous put that
//! disagrees with the others on whether it landed, and a Get that sees a key again after a
//! delete returned Ok. The reference cuts each key's history into intervals at the deletes that
//! took effect (trying both readings of every Ambiguous delete) and checks a handful of rules
//! inside each interval; it must agree with `check` on pass/fail. Over all cases both verdicts
//! and every corruption kind must occur often.
//!
//! Case count: `checker_agrees_with_reference` 512.
use bytes::Bytes;
use cambiumdb_core::conformance::{check, TraceEvent, MAX_AMBIGUOUS_DELETES};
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
enum DelKind {
    Honest,
    Ambiguous { lands: bool },
    Transient,
}

#[derive(Debug, Clone)]
enum Step {
    Delete {
        key: usize,
        kind: DelKind,
    },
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
    Resurrect,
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
        2 => (key_idx(), prop_oneof![
            3 => Just(DelKind::Honest),
            2 => any::<bool>().prop_map(|lands| DelKind::Ambiguous { lands }),
            1 => Just(DelKind::Transient),
        ]).prop_map(|(key, kind)| Step::Delete { key, kind }),
        4 => (key_idx(), any::<bool>(), any::<bool>())
            .prop_map(|(key, overlap, see)| Step::Get { key, overlap, see }),
        1 => key_idx().prop_map(|key| Step::GetFails { key }),
        2 => (0..PREFIXES.len()).prop_map(|prefix| Step::List { prefix }),
    ]
}

const KINDS: [Corruption; 4] = [
    Corruption::DoubleCreated,
    Corruption::Stale,
    Corruption::FlipFlop,
    Corruption::Resurrect,
];

fn corruption() -> impl Strategy<Value = (Corruption, Index)> {
    (
        // FlipFlop needs an ambiguous put with two Gets in its window, so it has the fewest
        // targets; ask for it most often (any kind falls back to the others).
        prop_oneof![
            1 => Just(Corruption::DoubleCreated),
            1 => Just(Corruption::Stale),
            3 => Just(Corruption::FlipFlop),
            3 => Just(Corruption::Resurrect),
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
    let mut ambiguous_deletes = [0usize; 3];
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
            Step::Delete { key: k, kind } => {
                // The checker enumerates the readings of at most `MAX_AMBIGUOUS_DELETES`
                // ambiguous deletes per key; beyond that a delete answers Ok.
                let kind = match kind {
                    DelKind::Ambiguous { .. } if ambiguous_deletes[*k] >= MAX_AMBIGUOUS_DELETES => {
                        &DelKind::Honest
                    }
                    other => other,
                };
                let outcome = match kind {
                    DelKind::Honest => {
                        store[*k] = None;
                        Ok(())
                    }
                    DelKind::Ambiguous { lands } => {
                        ambiguous_deletes[*k] += 1;
                        if *lands {
                            store[*k] = None;
                        }
                        Err(StorageError::Ambiguous)
                    }
                    DelKind::Transient => Err(StorageError::Transient),
                };
                trace.push(ev(
                    Rq::Delete { key: key(KEYS[*k]) },
                    Rs::Delete(outcome),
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
        .chain(
            trace
                .iter()
                .filter(|e| matches!(&e.req, Rq::Delete { key } if key == k) && e.start >= a.end)
                .map(|e| e.start),
        )
        .min();
    trace
        .iter()
        .enumerate()
        .filter(|(_, e)| successful_get(e, k).is_some())
        .filter(|(_, e)| e.start >= a.end && window_end.is_none_or(|w| e.end <= w))
        .map(|(i, _)| i)
        .collect()
}

/// One call on a key, with the interval it falls in (the number of deletes read as effective
/// that ended before it started). The generated traces are sequential, so this is exact.
struct Call<'a> {
    e: &'a TraceEvent,
    seg: usize,
}

/// The reference. Per key it tries every reading of the Ambiguous deletes (each landed or not),
/// cuts the key's calls into intervals at the deletes read as effective, and requires inside
/// each interval: (R1) at most one Created; (R2) after a Created or AlreadyExists put ends,
/// every Get returns bytes (the Created bytes, for a Created put) and every List covering the
/// key contains it; (R3) the Gets in an Ambiguous put's window that return None or its bytes
/// all agree on whether it landed; (R7) after a Get returned bytes or a List contained the key,
/// later calls see it; (R9) after a delete, reads see the key only if some put started in that
/// interval.
fn reference_passes(trace: &[TraceEvent]) -> bool {
    KEYS.iter().all(|name| {
        let k = key(name);
        let deletes: Vec<(&TraceEvent, bool)> = trace
            .iter()
            .filter_map(|e| match (&e.req, &e.resp) {
                (Rq::Delete { key }, Rs::Delete(r)) if *key == k => match r {
                    Ok(()) => Some((e, true)),
                    Err(StorageError::Ambiguous) => Some((e, false)),
                    Err(_) => None,
                },
                _ => None,
            })
            .collect();
        let uncertain: Vec<usize> = (0..deletes.len()).filter(|&i| !deletes[i].1).collect();
        (0u32..1 << uncertain.len()).any(|mask| {
            let effective: Vec<Instant> = deletes
                .iter()
                .enumerate()
                .filter(|(i, (_, sure))| {
                    *sure
                        || uncertain
                            .iter()
                            .position(|u| u == i)
                            .is_some_and(|bit| mask >> bit & 1 == 1)
                })
                .map(|(_, (e, _))| e.end)
                .collect();
            interval_rules_hold(trace, &k, name, &effective)
        })
    })
}

fn interval_rules_hold(trace: &[TraceEvent], k: &Key, name: &str, effective: &[Instant]) -> bool {
    let seg_of = |t: Instant| effective.iter().filter(|d| **d <= t).count();
    let calls: Vec<Call> = trace
        .iter()
        .filter(|e| match (&e.req, &e.resp) {
            (Rq::PutIfAbsent { key, .. }, _) | (Rq::Get { key, .. }, _) => key == k,
            (Rq::List { prefix }, _) => name.starts_with(prefix.as_str()),
            _ => false,
        })
        .map(|e| Call {
            e,
            seg: seg_of(e.start),
        })
        .collect();
    fn put_of<'a>(c: &Call<'a>) -> Option<(&'a Bytes, &'a Result<PutOutcome, StorageError>)> {
        match (&c.e.req, &c.e.resp) {
            (Rq::PutIfAbsent { bytes, .. }, Rs::Put(r)) => Some((bytes, r)),
            _ => None,
        }
    }
    // What a successful read says about the key: Some(Some(bytes)) / Some(None) for a Get,
    // and for a List whether it holds the key.
    let sees = |c: &Call| match (&c.e.req, &c.e.resp) {
        (Rq::Get { .. }, Rs::Get(Ok(got))) => Some(got.is_some()),
        (Rq::List { .. }, Rs::List(Ok(keys))) => Some(keys.contains(k)),
        _ => None,
    };
    let get_bytes = |c: &Call| match &c.e.resp {
        Rs::Get(Ok(got)) => got.clone(),
        _ => None,
    };
    let last_seg = effective.len();
    for seg in 0..=last_seg {
        let here: Vec<&Call> = calls.iter().filter(|c| c.seg == seg).collect();
        let puts: Vec<&&Call> = here.iter().filter(|c| put_of(c).is_some()).collect();
        // R1
        let created = |c: &&&Call| matches!(put_of(c), Some((_, Ok(PutOutcome::Created))));
        if puts.iter().filter(|c| created(c)).count() > 1 {
            return false;
        }
        for p in &puts {
            let (bytes, outcome) = put_of(p).unwrap();
            let exact = matches!(outcome, Ok(PutOutcome::Created));
            if !exact && !matches!(outcome, Ok(PutOutcome::AlreadyExists)) {
                continue;
            }
            // R2
            for c in here.iter().filter(|c| c.e.start >= p.e.end) {
                match sees(c) {
                    Some(false) => return false,
                    Some(true) if exact && matches!(c.e.req, Rq::Get { .. }) => {
                        if get_bytes(c).as_ref() != Some(bytes) {
                            return false;
                        }
                    }
                    _ => {}
                }
            }
        }
        // R3
        for a in puts
            .iter()
            .filter(|c| matches!(put_of(c), Some((_, Err(StorageError::Ambiguous)))))
        {
            let a_bytes = put_of(a).unwrap().0;
            let window_end = puts
                .iter()
                .filter(|p| p.e.start >= a.e.end)
                .filter(|p| {
                    matches!(
                        put_of(p),
                        Some((_, Ok(PutOutcome::Created) | Err(StorageError::Ambiguous)))
                    )
                })
                .map(|p| p.e.start)
                .chain(
                    trace
                        .iter()
                        .filter(|e| matches!(&e.req, Rq::Delete { key } if key == k))
                        .filter(|e| effective.contains(&e.end) && e.start >= a.e.end)
                        .map(|e| e.start),
                )
                .min();
            let landed: BTreeSet<bool> = here
                .iter()
                .filter(|c| matches!(c.e.req, Rq::Get { .. }) && sees(c).is_some())
                .filter(|c| c.e.start >= a.e.end && window_end.is_none_or(|w| c.e.end <= w))
                .filter_map(|c| match get_bytes(c) {
                    None => Some(false),
                    Some(b) if b == *a_bytes => Some(true),
                    Some(_) => None,
                })
                .collect();
            if landed.len() > 1 {
                return false;
            }
        }
        // R7
        for obs in here.iter().filter(|c| sees(c) == Some(true)) {
            if here
                .iter()
                .any(|c| c.e.start >= obs.e.end && sees(c) == Some(false))
            {
                return false;
            }
        }
        // R9
        if seg > 0 {
            for c in here.iter().filter(|c| sees(c) == Some(true)) {
                let put_started = puts.iter().any(|p| {
                    p.e.start <= c.e.end
                        && matches!(
                            put_of(p),
                            Some((
                                _,
                                Ok(PutOutcome::Created | PutOutcome::AlreadyExists)
                                    | Err(StorageError::Ambiguous)
                            ))
                        )
                });
                if !put_started {
                    return false;
                }
            }
        }
    }
    true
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
            Corruption::Resurrect => {
                // A successful full Get of None after an Ok delete, with no put to the key
                // that could explain the key coming back.
                let any_created = puts
                    .iter()
                    .any(|p| matches!(p.outcome, Ok(PutOutcome::Created)));
                for (i, e) in trace.iter().enumerate() {
                    if !any_created || !matches!(successful_get(e, &k), Some(None)) {
                        continue;
                    }
                    let Rq::Get { range: None, .. } = &e.req else {
                        continue;
                    };
                    let after_delete = trace.iter().filter(|d| {
                        matches!(&d.req, Rq::Delete { key } if *key == k)
                            && matches!(d.resp, Rs::Delete(Ok(())))
                            && d.end <= e.start
                    });
                    let explained = |d: &TraceEvent| {
                        puts.iter().any(|p| {
                            p.end > d.start
                                && p.start <= e.end
                                && matches!(
                                    p.outcome,
                                    Ok(PutOutcome::Created | PutOutcome::AlreadyExists)
                                        | Err(StorageError::Ambiguous)
                                )
                        })
                    };
                    if after_delete.into_iter().any(|d| !explained(d)) {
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
        Corruption::Resurrect => {
            let bytes = puts_of(trace, &k)
                .iter()
                .find(|p| matches!(p.outcome, Ok(PutOutcome::Created)))
                .map(|p| p.bytes.clone());
            set_get(&mut trace[i], bytes);
        }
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
                if let Some(k) = (0..KINDS.len())
                    .map(|j| KINDS[(start + j) % KINDS.len()])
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
    for (kind, count) in ["DoubleCreated", "Stale", "FlipFlop", "Resurrect"]
        .iter()
        .zip(&applied)
    {
        let count = count.load(Ordering::Relaxed);
        assert!(count * 32 >= n, "{kind} applied only {count} times");
    }
}
