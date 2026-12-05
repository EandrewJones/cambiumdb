//! Whether a namespace runs log retention is fixed at its first open (compaction-retention spec
//! section 3.6.11), through the simulator's faulty scheduler: latency, ambiguous and transient
//! puts, stalls. Racing first opens with different settings leave exactly one owner serving
//! and the other closed `InvalidConfig`, in either order; a later open with another setting
//! closes `InvalidConfig` and writes nothing, one with the same setting serves (another
//! `keep_checkpoints` included).
use cambiumdb_core::encoding::decode_epoch_record;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Owner};
use cambiumdb_core::retention::LogRetention;
use cambiumdb_core::types::{InstanceId, Instant};
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::scheduler::CompactorSetup;
use cambiumdb_sim::{LatencyProfile, Sim, SimConfig};
use std::cell::RefCell;
use std::rc::Rc;

const KEEP_1: Option<LogRetention> = Some(LogRetention {
    keep_checkpoints: 1,
});
const KEEP_3: Option<LogRetention> = Some(LogRetention {
    keep_checkpoints: 3,
});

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
fn sim_with(seed: u64, next: Rc<RefCell<Vec<Option<LogRetention>>>>) -> Sim<Owner> {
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
        let settings = [KEEP_1, None];
        let next = Rc::new(RefCell::new(settings.to_vec()));
        let mut sim = sim_with(seed, next);
        sim.start_owner(Instant(0));
        while sim.advance() {}
        let epochs = recorded(&sim);
        let [(1, on)] = epochs.as_slice() else {
            panic!("seed {seed}: one epoch claimed, got {epochs:?}");
        };
        let winner = settings.iter().position(|s| s.is_some() == *on).unwrap();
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
        let next = Rc::new(RefCell::new(vec![KEEP_1, None, KEEP_3]));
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
