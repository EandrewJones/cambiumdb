//! A `Run` stepped to the end is `simulate()`: same fingerprint, stages in order.
use cambiumdb_core::mutation::{self, Mutation};
use cambiumdb_sim::real::{self, simulate, FaultProfile};
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::stepping::{CheckPoint, Event, QuiesceReason, Run, StartCause, Step};
use cambiumdb_sim::storage_model::LatencyProfile;

fn scenario(seed: u64, zombie: bool) -> Scenario {
    let profile = FaultProfile::Standard;
    Scenario::plain(
        real::sim_config(seed, LatencyProfile::s3_standard(), zombie, profile),
        profile.owner_config(),
    )
}

/// The golden fingerprint recorded for `label`.
fn golden(label: &str) -> u64 {
    let line = include_str!("golden/fingerprints.txt")
        .lines()
        .find(|l| l.split(' ').next() == Some(label))
        .unwrap_or_else(|| panic!("no golden line for {label}"));
    u64::from_str_radix(line.split(' ').nth(1).unwrap(), 16).unwrap()
}

/// Every step of `run` until `None`.
fn steps(run: &mut Run) -> Vec<Step> {
    std::iter::from_fn(|| run.step()).collect()
}

#[test]
fn stepping_to_end_equals_simulate() {
    for (name, zombie) in [("standard", false), ("zombie", true)] {
        for seed in 0..6 {
            let mut run = Run::new(scenario(seed, zombie));
            let last = steps(&mut run).pop().expect("at least one step");
            assert!(last
                .events
                .iter()
                .any(|e| matches!(e, Event::Finished { .. })));
            let got = run.finish().fingerprint();
            let s = scenario(seed, zombie);
            assert_eq!(got, simulate(s.cfg, s.owner).fingerprint(), "{name}/{seed}");
            assert_eq!(got, golden(&format!("{name}/s3_standard/{seed}")));
        }
    }
}

#[test]
fn partial_then_finish_equals_simulate() {
    for seed in 0..3 {
        let mut run = Run::new(scenario(seed, false));
        for _ in 0..100 {
            run.step().expect("runs are longer than 100 steps");
        }
        let got = run.finish().fingerprint();
        assert_eq!(got, golden(&format!("standard/s3_standard/{seed}")));
    }
}

#[test]
fn none_is_sticky() {
    let mut run = Run::new(scenario(0, false));
    steps(&mut run);
    for _ in 0..5 {
        assert!(run.step().is_none());
    }
}

#[test]
fn stages_in_order() {
    let mut run = Run::new(scenario(1, true));
    let all = steps(&mut run);
    for (i, s) in all.iter().enumerate() {
        assert_eq!(s.n, i as u64 + 1);
    }
    let quiesced: Vec<usize> = all
        .iter()
        .enumerate()
        .flat_map(|(i, s)| s.events.iter().map(move |e| (i, e)))
        .filter(|(_, e)| matches!(e, Event::Quiesced { .. }))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(quiesced.len(), 1);
    let q = &all[quiesced[0]].events;
    let at = q
        .iter()
        .position(|e| matches!(e, Event::Quiesced { .. }))
        .unwrap();
    assert!(q[at..].iter().any(|e| matches!(
        e,
        Event::OwnerStarted {
            cause: StartCause::Final,
            ..
        }
    )));
    let finished: Vec<usize> = all
        .iter()
        .enumerate()
        .filter(|(_, s)| s.events.iter().any(|e| matches!(e, Event::Finished { .. })))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(finished, [all.len() - 1]);
    assert!(matches!(
        all.last().unwrap().events.last(),
        Some(Event::Finished { ok: true, .. })
    ));
}

#[test]
fn violation_still_finishes() {
    mutation::set(Some(Mutation::AckBeforeDurable));
    let seed = (0..50)
        .find(|&s| {
            let sc = scenario(s, false);
            simulate(sc.cfg, sc.owner).report.violation.is_some()
        })
        .expect("a seed where the mutation trips the per-step check");
    let mut run = Run::new(scenario(seed, false));
    let events: Vec<Event> = steps(&mut run).into_iter().flat_map(|s| s.events).collect();
    let broken = events
        .iter()
        .position(|e| {
            matches!(
                e,
                Event::InvariantBroken {
                    at: CheckPoint::PerStep,
                    ..
                }
            )
        })
        .expect("invariant_broken{per_step}");
    let quiesced = events
        .iter()
        .position(|e| {
            matches!(
                e,
                Event::Quiesced {
                    reason: QuiesceReason::Violation
                }
            )
        })
        .expect("quiesced{violation}");
    assert!(broken < quiesced);
    assert!(matches!(
        events.last(),
        Some(Event::Finished { ok: false, .. })
    ));
    let sc = scenario(seed, false);
    assert_eq!(
        run.finish().fingerprint(),
        simulate(sc.cfg, sc.owner).fingerprint()
    );
    mutation::set(None);
}

#[test]
fn phase_changes_reach_serving() {
    let mut run = Run::new(scenario(1, false));
    let changes: Vec<(String, String)> = steps(&mut run)
        .into_iter()
        .flat_map(|s| s.events)
        .filter_map(|e| match e {
            Event::PhaseChanged {
                owner: 0, from, to, ..
            } => Some((from, to)),
            _ => None,
        })
        .collect();
    assert_eq!(changes[0].0, "claim_epoch");
    for w in changes.windows(2) {
        assert_eq!(w[0].1, w[1].0, "each change starts where the last ended");
    }
    assert!(changes.iter().any(|(_, to)| to == "serving"));
}

/// The owner started after a random crash is a `restart`.
#[test]
fn restart_after_crash_is_a_restart() {
    let restarted = (0..10).any(|seed| {
        let mut run = Run::new(scenario(seed, false));
        let events: Vec<Event> = steps(&mut run).into_iter().flat_map(|s| s.events).collect();
        let Some(crashed) = events
            .iter()
            .position(|e| matches!(e, Event::Crashed { .. }))
        else {
            return false;
        };
        let next = events[crashed..]
            .iter()
            .find(|e| matches!(e, Event::OwnerStarted { .. }));
        assert!(
            matches!(
                next,
                Some(Event::OwnerStarted {
                    cause: StartCause::Restart,
                    ..
                })
            ),
            "seed {seed}: {next:?}"
        );
        true
    });
    assert!(restarted, "no seed in 0..10 crashed an owner");
}
