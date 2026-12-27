//! The fence chase ends: a new owner that opens while the old one writes without pause lands
//! its fence within `epoch_check_every + 1` absorbed segments (spec
//! `2026-12-26-fence-chase-design.md`, "Bound"), because the old owner's successor check finds
//! the new claim and closes it `Fenced`.
use cambiumdb_core::coverage::{Item, Transition};
use cambiumdb_core::mutation::{self, Mutation};
use cambiumdb_core::owner::{CloseReason, Owner};
use cambiumdb_core::types::OwnerConfig;
use cambiumdb_sim::real::{self, FaultProfile, RealRun};
use cambiumdb_sim::{FaultRates, LatencyProfile};
use std::num::NonZeroU32;

/// Seeds per value of N.
const SEEDS: u64 = 50;

/// The zombie run's two owner slots: 0 starts the run and 1 opens later. With no crashes or
/// pauses no other slot starts until the final owner, after both.
const FIRST: usize = 0;
const SECOND: usize = 1;

/// A zombie run with no faults, crashes or pauses: owner 0 serves a steady stream of
/// submissions, and a second owner opens at a random time in the first half of the workload
/// while clients still send (submissions go to either live owner). 8 clients offer about
/// 800 ops/s for about a second, so the old owner freezes a batch every window (10 ms) until
/// it is fenced.
fn chase(seed: u64, n: u32) -> RealRun {
    let mut cfg = real::sim_config(
        seed,
        LatencyProfile::s3_standard(),
        true,
        FaultProfile::Standard,
    );
    cfg.faults = FaultRates::none();
    cfg.crash_rate = 0.0;
    cfg.pause_rate = 0.0;
    cfg.clients = 8;
    cfg.ops = 800;
    let owner = OwnerConfig {
        epoch_check_every: NonZeroU32::new(n).expect("nonzero"),
        ..real::owner_config()
    };
    real::simulate(cfg, owner)
}

/// The run's old and new owners and the old one's slot. The old owner is the one with the
/// lower epoch: slot 0, unless slot 1 opened so early that it won the first claim, and then
/// slot 0 is the new owner.
fn roles(run: &RealRun) -> (&Owner, &Owner, usize) {
    let first = run.sim.machine(FIRST).expect("never crashed");
    let second = run.sim.machine(SECOND).expect("never crashed");
    if first.epoch() < second.epoch() {
        (first, second, FIRST)
    } else {
        (second, first, SECOND)
    }
}

/// Runs [`SEEDS`] chases with N = `n` and checks each one.
fn bounded_chases(n: u32) {
    let mut absorbs = Vec::new();
    let mut t30 = 0;
    let mut slot_zero_old = 0;
    for seed in 0..SEEDS {
        let run = chase(seed, n);
        run.check()
            .unwrap_or_else(|v| panic!("N={n} seed {seed}: {}: {}", v.id, v.detail));
        assert!(!run.report.hit_step_cap, "N={n} seed {seed}: step cap");
        assert_eq!(run.report.crashes, 0, "N={n} seed {seed}");
        assert_eq!(run.report.pauses, 0, "N={n} seed {seed}");
        assert!(
            run.final_owner > SECOND,
            "N={n} seed {seed}: no second owner"
        );
        let (old, new, old_slot) = roles(&run);
        if old_slot == FIRST {
            slot_zero_old += 1;
        }
        assert_eq!(
            new.phase_name(),
            "serving",
            "N={n} seed {seed}: the new owner did not reach serving"
        );
        let fenced_old = run
            .report
            .closed
            .iter()
            .zip(run.sim.close_slots())
            .any(|(c, s)| *s == old_slot && *c == CloseReason::Fenced);
        assert!(
            fenced_old,
            "N={n} seed {seed}: the old owner (slot {old_slot}) did not close Fenced"
        );
        let a = new.fence_absorbs();
        assert!(
            a <= n + 1,
            "N={n} seed {seed}: the new owner absorbed {a} segments, over N + 1"
        );
        absorbs.push(a);
        t30 += old.coverage().count(Item::Transition(Transition::T30));
    }
    eprintln!(
        "N={n}: absorbs per seed {absorbs:?}, T30 in {t30} runs, slot 0 old in {slot_zero_old}"
    );
    // Not vacuous: the old owner was busy when the fence went in, so some chase ran at least
    // half the bound, and the successor check closed most old owners. Measured over seeds
    // 0..50: the largest chase was 1, 4 and 16 segments for N = 1, 4 and 16; T30 in 50, 49 and
    // 44 runs; slot 0 was the old owner in 49 runs.
    let longest = absorbs.iter().copied().max().unwrap_or(0);
    assert!(
        longest >= n.div_ceil(2),
        "N={n}: the longest chase was {longest} segments, under N / 2"
    );
    assert!(
        t30 * 10 >= SEEDS * 8,
        "N={n}: the successor check closed the old owner in only {t30} runs"
    );
    assert!(
        slot_zero_old * 10 >= SEEDS * 9,
        "N={n}: slot 0 was the old owner in only {slot_zero_old} seeds"
    );
}

#[test]
fn new_owner_fences_a_busy_owner_within_n_plus_one() {
    // One thread per N: each value's seeds are independent, and a debug run takes about a
    // second.
    std::thread::scope(|s| {
        for n in [1, 4, 16] {
            s.spawn(move || bounded_chases(n));
        }
    });
}

#[test]
fn skip_successor_close_breaks_the_bound() {
    // `Mutation::SkipSuccessorClose` breaks liveness, not safety: the slot rule still fences
    // the old owner, so every run passes the invariant check (which is why mutation_test.rs
    // cannot catch it), but the chase runs on past N + 1. Measured with N = 1 over seeds 0..50:
    // 40 chases over 2 segments, the longest 33.
    let n = 1;
    let mut over = 0;
    for seed in 0..10 {
        mutation::set(Some(Mutation::SkipSuccessorClose));
        let run = chase(seed, n);
        mutation::set(None);
        run.check()
            .unwrap_or_else(|v| panic!("seed {seed}: {}: {}", v.id, v.detail));
        let (_, new, _) = roles(&run);
        if new.fence_absorbs() > n + 1 {
            over += 1;
        }
    }
    assert!(
        over >= 5,
        "the mutated chase passed N + 1 in only {over}/10 seeds"
    );
}
