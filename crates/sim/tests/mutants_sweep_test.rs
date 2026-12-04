//! The simulator sweep that `cargo mutants` runs with the core's tests (see `.cargo/mutants.toml`).
//! It is ignored in normal runs; mutants passes `--include-ignored`.
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::LatencyProfile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

/// 125 seeds in each of the six configurations (the three fault profiles, with and without a
/// zombie): 750 in all.
const CASES: [(u64, bool, FaultProfile); 6] = [
    (125, false, FaultProfile::Standard),
    (125, true, FaultProfile::Standard),
    (125, false, FaultProfile::CheckpointDamage),
    (125, true, FaultProfile::CheckpointDamage),
    (125, false, FaultProfile::Trim),
    (125, true, FaultProfile::Trim),
];

/// Worker threads: `RUST_TEST_THREADS` (the mutants jobs set it to 2), else 2.
fn workers() -> usize {
    std::env::var("RUST_TEST_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(2)
}

#[test]
#[ignore = "run by cargo-mutants with --include-ignored"]
fn mutant_sweep() {
    let jobs: Vec<(u64, bool, FaultProfile)> = CASES
        .iter()
        .flat_map(|&(n, zombie, faults)| (0..n).map(move |seed| (seed, zombie, faults)))
        .collect();
    let next = AtomicUsize::new(0);
    let failure: Mutex<Option<String>> = Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..workers() {
            s.spawn(|| loop {
                if failure.lock().unwrap().is_some() {
                    break;
                }
                let Some(&(seed, zombie, faults)) = jobs.get(next.fetch_add(1, Ordering::Relaxed))
                else {
                    break;
                };
                let run = real::simulate(
                    real::sim_config(seed, LatencyProfile::s3_standard(), zombie, faults),
                    faults.owner_config(),
                );
                if let Err(v) = run.check() {
                    let mut f = failure.lock().unwrap();
                    f.get_or_insert(format!(
                        "seed {seed} zombie={zombie} faults={faults:?}: {v:?}"
                    ));
                    break;
                }
            });
        }
    });
    if let Some(msg) = failure.into_inner().unwrap() {
        panic!("invariant violation: {msg}");
    }
}
