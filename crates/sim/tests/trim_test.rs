//! The trim profile's readers and damage phase (compaction-retention spec section 3.6.10):
//! readers classify exactly, and only injected damage reads `Corrupt`.
use cambiumdb_core::coverage::{Coverage, DamageItem, Item, ReaderItem, Transition};
use cambiumdb_core::owner::CloseReason;
use cambiumdb_sim::real::{self, FaultProfile, RealRun};
use cambiumdb_sim::LatencyProfile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

/// Trim seed `seed`; with `damage`, the damage phase forced on or off instead of drawn.
fn trim_run(seed: u64, damage: Option<bool>) -> RealRun {
    let mut cfg = real::sim_config(
        seed,
        LatencyProfile::s3_standard(),
        false,
        FaultProfile::Trim,
    );
    if let Some(d) = damage {
        cfg.damage = d;
    }
    real::simulate(cfg, FaultProfile::Trim.owner_config())
}

/// Runs `seeds` on 4 threads, checks each run and calls `each` on it; returns the summed
/// coverage.
fn sweep(
    seeds: std::ops::Range<u64>,
    damage: Option<bool>,
    each: impl Fn(u64, &RealRun) + Sync,
) -> Coverage {
    let next = Mutex::new(seeds);
    let total = Mutex::new(Coverage::default());
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| loop {
                let Some(seed) = next.lock().unwrap().next() else {
                    break;
                };
                let run = trim_run(seed, damage);
                if let Err(v) = run.check() {
                    panic!("seed {seed}: invariant {}: {}", v.id, v.detail);
                }
                each(seed, &run);
                total.lock().unwrap().merge(&run.coverage());
            });
        }
    });
    total.into_inner().unwrap()
}

#[test]
fn trim_profile_reads_and_damages() {
    let cov = sweep(0..500, None, |_, _| {});
    let n = |i| cov.count(i);
    eprintln!(
        "trimmed {} busy {} retried {} damage reader {} open {} T27 {}",
        n(Item::Reader(ReaderItem::TrimmedByHistory)),
        n(Item::Reader(ReaderItem::Busy)),
        n(Item::Reader(ReaderItem::Retried)),
        n(Item::Damage(DamageItem::Reader)),
        n(Item::Damage(DamageItem::Open)),
        n(Item::Transition(Transition::T27)),
    );
    assert!(n(Item::Reader(ReaderItem::TrimmedByHistory)) > 0);
    assert!(n(Item::Reader(ReaderItem::Busy)) + n(Item::Reader(ReaderItem::Retried)) > 0);
    assert!(n(Item::Damage(DamageItem::Reader)) > 0);
    assert!(n(Item::Damage(DamageItem::Open)) > 0);
    assert!(n(Item::Transition(Transition::T27)) > 0);
}

#[test]
fn no_corrupt_without_damage_in_trim() {
    let reads = AtomicUsize::new(0);
    let cov = sweep(0..2_000, Some(false), |seed, run| {
        assert!(
            !run.report
                .closed
                .iter()
                .any(|c| matches!(c, CloseReason::Corrupt(_))),
            "seed {seed}: an owner closed Corrupt without damage"
        );
        reads.fetch_add(run.sim.reads().len(), Ordering::Relaxed);
    });
    assert!(reads.into_inner() > 2_000, "readers ran");
    assert_eq!(cov.count(Item::Reader(ReaderItem::Corrupt)), 0);
    assert_eq!(cov.count(Item::Damage(DamageItem::Reader)), 0);
}
