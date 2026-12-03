//! The simulator sweep that `cargo mutants` runs with the core's tests (see `.cargo/mutants.toml`).
//! It is ignored in normal runs; mutants passes `--include-ignored`.
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::LatencyProfile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

/// 200 standard, 150 zombie, 150 checkpoint-damage seeds.
const CASES: [(u64, bool, FaultProfile); 3] = [
    (200, false, FaultProfile::Standard),
    (150, true, FaultProfile::Standard),
    (150, false, FaultProfile::CheckpointDamage),
];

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
        for _ in 0..4 {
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
