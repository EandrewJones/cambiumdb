//! Transition coverage in the simulator: summed over every owner of a run, and the sweep gate.
use cambiumdb_core::coverage::{Coverage, Item, Transition};
use cambiumdb_sim::coverage::{gate, unreachable, GATE_MIN_SEEDS};
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::LatencyProfile;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

fn run(seed: u64, zombie: bool, faults: FaultProfile) -> real::RealRun {
    real::simulate(
        real::sim_config(seed, LatencyProfile::s3_standard(), zombie, faults),
        faults.owner_config(),
    )
}

#[test]
fn coverage_includes_crashed_owners() {
    let run = (0..200)
        .map(|seed| run(seed, false, FaultProfile::Standard))
        .find(|r| r.report.crashes > 0)
        .expect("some seed in 0..200 crashes an owner");
    let alive = (0..run.sim.owner_count())
        .filter(|&i| run.sim.machine(i).is_some())
        .count() as u64;
    let claimed = run.coverage().count(Item::Transition(Transition::T2));
    assert!(
        claimed > alive,
        "T2 counted {claimed} times, but {alive} owners are alive at the end"
    );
}

/// Seeds `0..n` of one configuration on 4 threads, coverage summed.
fn sweep(n: u64, zombie: bool, faults: FaultProfile) -> Coverage {
    let next = AtomicU64::new(0);
    let total = Mutex::new(Coverage::default());
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= n {
                    break;
                }
                let cov = run(seed, zombie, faults).coverage();
                total.lock().unwrap().merge(&cov);
            });
        }
    });
    total.into_inner().unwrap()
}

/// The same gate as CI's five `run` sweeps, over the same seeds. 50000 seeds take minutes in a
/// debug build, so it is ignored there: `cargo test --release -p cambiumdb-sim --test
/// coverage_test -- --ignored`.
#[test]
#[ignore = "50000 seeds; CI's sweeps apply the same gate"]
fn sweep_reaches_every_expected_item() {
    for (zombie, faults) in [
        (false, FaultProfile::Standard),
        (true, FaultProfile::Standard),
        (false, FaultProfile::CheckpointDamage),
        (false, FaultProfile::Trim),
        (true, FaultProfile::Trim),
    ] {
        let cov = sweep(GATE_MIN_SEEDS, zombie, faults);
        let missing = gate(&cov, zombie, faults);
        assert!(
            missing.is_empty(),
            "zombie={zombie} {faults:?}: never reached {}",
            missing
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
}

#[test]
fn unreachable_items_have_reasons() {
    for zombie in [false, true] {
        for faults in [
            FaultProfile::Standard,
            FaultProfile::CheckpointDamage,
            FaultProfile::Trim,
        ] {
            let mut seen = BTreeSet::new();
            for (item, reason) in unreachable(zombie, faults) {
                assert!(!reason.trim().is_empty(), "{item} has no reason");
                assert!(seen.insert(item), "{item} is listed twice");
            }
        }
    }
}
