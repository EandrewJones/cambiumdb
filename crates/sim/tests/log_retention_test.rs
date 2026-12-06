//! Whether a namespace runs log retention is fixed at its first open (compaction-retention spec
//! section 3.6.11), through the simulator's faulty scheduler: latency, ambiguous and transient
//! puts, stalls. Racing first opens with different settings leave exactly one owner serving
//! and the other closed `InvalidConfig`, in either order; a later open with another setting
//! closes `InvalidConfig` and writes nothing, one with the same setting serves (another
//! `keep_checkpoints` included). An owner without a compactor deletes nothing: it serves on
//! either kind of namespace and carries the setting forward (ruling R77).
use cambiumdb_core::encoding::decode_epoch_record;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Owner, Retention};
use cambiumdb_core::retention::LogRetention;
use cambiumdb_core::types::{InstanceId, Instant};
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::scheduler::CompactorSetup;
use cambiumdb_sim::{LatencyProfile, Sim, SimConfig};
use std::cell::RefCell;
use std::rc::Rc;

const KEEP_1: Retention = Retention::Compactor(Some(LogRetention {
    keep_checkpoints: 1,
}));
const KEEP_3: Retention = Retention::Compactor(Some(LogRetention {
    keep_checkpoints: 3,
}));
const OFF: Retention = Retention::Compactor(None);
const NO_COMPACTOR: Retention = Retention::NoCompactor;

/// The standard profile's faults and latency, no workload, no compactors, no crashes or
/// pauses: only the opens race.
fn opens_only(seed: u64) -> SimConfig {
    SimConfig {
        ops: 0,
        crash_rate: 0.0,
        pause_rate: 0.0,
        readers: 0,
        damage: false,
        compactors: CompactorSetup::none(),
        ..real::sim_config(
            seed,
            LatencyProfile::s3_standard(),
            false,
            FaultProfile::Standard,
        )
    }
}

/// A simulation whose owners open with the settings `next` yields, in start order.
fn sim_with(seed: u64, next: Rc<RefCell<Vec<Retention>>>) -> Sim<Owner> {
    let mut started = 0u8;
    Sim::new(opens_only(seed), move |now, _| {
        started += 1;
        let setting = next.borrow_mut().remove(0);
        Owner::new(
            FaultProfile::Standard.owner_config(),
            real::namespace(),
            InstanceId([started; 16]),
            setting,
            now,
        )
    })
}

/// Whether each of the store's `epoch/` objects records log retention on, by epoch.
fn recorded(sim: &Sim<Owner>) -> Vec<(u64, bool)> {
    sim.storage()
        .objects()
        .iter()
        .filter_map(|(k, b)| {
            let e = keys::parse_number(k).filter(|_| k.as_str().contains("/epoch/"))?;
            Some((e, decode_epoch_record(b).unwrap().log_retention))
        })
        .collect()
}

#[test]
fn racing_first_opens_with_different_settings_leave_one_owner() {
    let mut winners = [0usize; 2];
    for seed in 0..200 {
        let settings = [KEEP_1, OFF];
        let next = Rc::new(RefCell::new(settings.to_vec()));
        let mut sim = sim_with(seed, next);
        sim.start_owner(Instant(0));
        while sim.advance() {}
        let epochs = recorded(&sim);
        let [(1, on)] = epochs.as_slice() else {
            panic!("seed {seed}: one epoch claimed, got {epochs:?}");
        };
        let winner = usize::from(!*on);
        winners[winner] += 1;
        let report = sim.report();
        assert!(
            matches!(report.closed.as_slice(), [CloseReason::InvalidConfig(_)]),
            "seed {seed}: {:?}",
            report.closed
        );
        assert_eq!(
            sim.close_slots(),
            [1 - winner],
            "seed {seed}: the loser closed"
        );
        assert_eq!(
            sim.machine(winner).map(Owner::phase_name),
            Some("serving"),
            "seed {seed}"
        );
    }
    eprintln!(
        "epoch/1 won by owner 0: {}, owner 1: {}",
        winners[0], winners[1]
    );
    assert!(
        winners.iter().all(|&n| n > 0),
        "both orderings occur: {winners:?}"
    );
}

#[test]
fn later_opens_check_the_recorded_setting() {
    for seed in 0..50 {
        let next = Rc::new(RefCell::new(vec![KEEP_1, OFF, KEEP_3]));
        let mut sim = sim_with(seed, next);
        while sim.advance() {}
        let other = sim.start_owner(sim.now());
        while sim.advance() {}
        assert!(
            matches!(
                sim.report().closed.as_slice(),
                [CloseReason::InvalidConfig(_)]
            ),
            "seed {seed}: {:?}",
            sim.report().closed
        );
        assert_eq!(sim.close_slots(), [other]);
        assert_eq!(recorded(&sim), [(1, true)], "seed {seed}: nothing written");
        let same = sim.start_owner(sim.now());
        while sim.advance() {}
        assert_eq!(
            sim.machine(same).map(Owner::phase_name),
            Some("serving"),
            "seed {seed}"
        );
        assert_eq!(recorded(&sim), [(1, true), (2, true)], "seed {seed}");
    }
}

/// An owner without a compactor serves on a retention-on namespace and its claim records on;
/// a retention-off owner after it is still refused, and writes nothing. Racing a first open
/// against a retention-on owner, it never closes `InvalidConfig`: it adopts the winner's.
#[test]
fn an_owner_without_a_compactor_adopts_the_setting() {
    for seed in 0..50 {
        let next = Rc::new(RefCell::new(vec![KEEP_1, NO_COMPACTOR, OFF]));
        let mut sim = sim_with(seed, next);
        while sim.advance() {}
        let plain = sim.start_owner(sim.now());
        while sim.advance() {}
        assert_eq!(
            sim.machine(plain).map(Owner::phase_name),
            Some("serving"),
            "seed {seed}"
        );
        assert_eq!(recorded(&sim), [(1, true), (2, true)], "seed {seed}");
        let other = sim.start_owner(sim.now());
        while sim.advance() {}
        let refused: Vec<_> = sim
            .report()
            .closed
            .iter()
            .zip(sim.close_slots())
            .filter(|(c, _)| !matches!(c, CloseReason::Fenced))
            .map(|(c, &slot)| (matches!(c, CloseReason::InvalidConfig(_)), slot))
            .collect();
        assert_eq!(
            refused,
            [(true, other)],
            "seed {seed}: {:?}",
            sim.report().closed
        );
        assert_eq!(
            recorded(&sim),
            [(1, true), (2, true)],
            "seed {seed}: nothing written"
        );
    }
    let mut created = [0usize; 2];
    for seed in 0..200 {
        let next = Rc::new(RefCell::new(vec![NO_COMPACTOR, KEEP_1]));
        let mut sim = sim_with(seed, next);
        sim.start_owner(Instant(0));
        while sim.advance() {}
        let epochs = recorded(&sim);
        let Some(&(1, on)) = epochs.first() else {
            panic!("seed {seed}: no epoch/1: {epochs:?}");
        };
        created[usize::from(on)] += 1;
        assert!(
            epochs.iter().all(|&(_, e)| e == on),
            "seed {seed}: every record holds epoch/1's: {epochs:?}"
        );
        // The compactor-less owner (slot 0) never closes InvalidConfig; the retention-on one
        // does exactly when the compactor-less owner created the namespace (off).
        for (c, &slot) in sim.report().closed.iter().zip(sim.close_slots()) {
            match c {
                CloseReason::Fenced => {}
                CloseReason::InvalidConfig(_) if slot == 1 && !on => {}
                other => panic!("seed {seed}: slot {slot} closed {other:?}, epochs {epochs:?}"),
            }
        }
        if !on {
            assert!(
                sim.close_slots().contains(&1),
                "seed {seed}: the retention-on owner opened an off namespace"
            );
        }
    }
    eprintln!("epoch/1 created off: {}, on: {}", created[0], created[1]);
    assert!(
        created.iter().all(|&n| n > 0),
        "both orderings occur: {created:?}"
    );
}

/// The simulator builds its compactors through the namespace check too: a trim run (log
/// retention on) whose late compactor runs it off has that compactor close `InvalidConfig` at
/// once, before any request, and the run fails; the run's own late compactor (keeping 2)
/// joins and the run passes.
#[test]
fn a_compactor_with_the_other_setting_is_refused() {
    let base = || {
        let mut cfg = real::sim_config(3, LatencyProfile::s3_standard(), false, FaultProfile::Trim);
        cfg.damage = false;
        cfg
    };
    let ok = real::simulate(base(), FaultProfile::Trim.owner_config());
    ok.check().expect("the run's own late compactor joins");
    assert!(ok.report.compactor_closed.is_empty());

    let mut cfg = base();
    cfg.compactors.late = Some(real::compactor_config(FaultProfile::Standard));
    let refused = real::simulate(cfg, FaultProfile::Trim.owner_config());
    assert!(
        matches!(
            refused.report.compactor_closed.as_slice(),
            [CloseReason::InvalidConfig(_)]
        ),
        "{:?}",
        refused.report.compactor_closed
    );
    assert!(refused.check().is_err(), "a closed compactor fails the run");
}
