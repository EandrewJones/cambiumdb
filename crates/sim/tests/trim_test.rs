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
        n(Item::Reader(ReaderItem::Trimmed)),
        n(Item::Reader(ReaderItem::Busy)),
        n(Item::Reader(ReaderItem::Retried)),
        n(Item::Damage(DamageItem::Reader)),
        n(Item::Damage(DamageItem::Open)),
        n(Item::Transition(Transition::T27)),
    );
    assert!(n(Item::Reader(ReaderItem::Trimmed)) > 0);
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

/// T29 through the simulator, scripted (ruling R63; no sweep or genome reaches it), and
/// judged by the run's invariants end to end. A fault-free trim run finishes; then its
/// compactors stop and every checkpoint is damaged through the damage-phase hook (so the
/// invariants excuse it as injected damage). One more owner opens:
///
/// 1. its first, unfiltered attempt finds every checkpoint bad, replays from `log/1` (a kept
///    fence) and fences into the first hole GC left below the floor `F_g`; the fence witness
///    restarts it (T27), filtered to checkpoints at or above `F_g`;
/// 2. a larger history marker G2 lands meanwhile, put through the store as compactor 0 (a GC
///    pass that moved the floor past every checkpoint the owner can try);
/// 3. none of those loads, its listing is stable, and its `trim/` List shows G2 above them:
///    it restarts again (T29) on G2's floor. Nothing at or above it exists, the same marker
///    is listed again, and the owner closes `Corrupt`, as damage at or above a floor must.
///
/// Invariant 17 then proves both restarts from the owner's own `trim/` Lists.
#[test]
fn scripted_restart_reaches_t29() {
    use bytes::Bytes;
    use cambiumdb_core::keys;
    use cambiumdb_core::owner::Notice;
    use cambiumdb_core::storage::StorageRequest;
    use cambiumdb_core::types::{SegNo, Seq};
    use cambiumdb_sim::invariants::marker_landed;
    use cambiumdb_sim::scheduler::Actor;
    use cambiumdb_sim::storage_model::DamageKind;
    use cambiumdb_sim::FaultRates;

    let ns = real::namespace();
    // A fault-free trim run whose GC deleted a log slot below its floor.
    let (mut run, f_g) = (0..50)
        .find_map(|seed| {
            let mut cfg = real::sim_config(
                seed,
                LatencyProfile::s3_standard(),
                false,
                FaultProfile::Trim,
            );
            cfg.faults = FaultRates::none();
            (cfg.crash_rate, cfg.pause_rate, cfg.readers, cfg.damage) = (0.0, 0.0, 0, false);
            let run = real::simulate(cfg, FaultProfile::Trim.owner_config());
            let (f_g, _) = marker_landed(run.sim.storage(), None)?;
            let objects = run.sim.storage().objects();
            let hole = (2..f_g.0).any(|s| !objects.contains_key(&keys::log(&ns, SegNo(s))));
            hole.then_some((run, f_g))
        })
        .expect("a trim seed below 50 deletes a log slot below its floor");
    run.check().expect("the base run passes");

    let ckpts: Vec<_> = run
        .sim
        .storage()
        .objects()
        .keys()
        .filter(|k| keys::parse_ckpt(k).is_some())
        .cloned()
        .collect();
    assert!(!ckpts.is_empty());
    run.sim.damage_these(&ckpts, DamageKind::Flip(0));
    let start = run.sim.now();
    let slot = run.sim.start_owner(start);
    let restarted = |run: &RealRun, cause: Transition| {
        run.sim.report().notices.iter().any(|(s, n)| {
            *s == slot && matches!(n, Notice::RecoveryRestarted { cause: c, .. } if *c == cause)
        })
    };
    while !restarted(&run, Transition::T27) {
        assert!(
            run.sim.advance(),
            "the owner never restarted on its fence (T27)"
        );
    }
    let g2 = (SegNo(f_g.0 + 1_000), Seq(1_000_000));
    run.sim.complete_as(
        Actor::Compactor(0),
        StorageRequest::PutIfAbsent {
            key: keys::trim(&ns, g2.0, g2.1),
            bytes: Bytes::new(),
        },
    );
    while run.sim.advance() {}
    let report = run.sim.report();
    assert!(
        report.notices.iter().any(|(s, n)| *s == slot
            && matches!(
                n,
                Notice::RecoveryRestarted { cause: Transition::T29, marker, .. } if *marker == g2
            )),
        "no T29 restart on the planted marker: {:?}",
        report.notices
    );
    let owner = run.sim.machine(slot).expect("the owner did not crash");
    assert!(owner.coverage().count(Item::Transition(Transition::T29)) > 0);
    let closes: Vec<_> = report
        .closed
        .iter()
        .zip(run.sim.close_slots())
        .filter(|(_, s)| **s == slot)
        .map(|(c, _)| c)
        .collect();
    assert!(
        matches!(closes.as_slice(), [CloseReason::Corrupt(_)]),
        "{closes:?}"
    );
    run.report = report;
    run.final_owner = slot;
    run.final_start = start;
    run.check()
        .expect("the invariants hold end to end, restart proofs included");
}
