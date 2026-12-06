//! A `Run` stepped to the end is `simulate()`: same fingerprint, stages in order.
use cambiumdb_core::encoding::decode_segment;
use cambiumdb_core::mutation::{self, Mutation};
use cambiumdb_sim::real::{self, simulate, FaultProfile};
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::stepping::{
    CheckPoint, EndCheck, Event, OverrideState, OverrideStatus, OwnerStatus, QuiesceReason, ReqOp,
    Run, Stage, StartCause, Step,
};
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

/// The numbers of the keys under `/{dir}/`, ascending; of a `ckpt/<segment>-<last_seq>` key,
/// its segment.
fn numbers(run: &real::RealRun, dir: &str) -> Vec<u64> {
    run.sim
        .storage()
        .objects()
        .keys()
        .filter(|k| k.as_str().contains(&format!("/{dir}/")))
        .map(|k| {
            let last = k.as_str().rsplit('/').next().unwrap();
            last.split('-').next().unwrap().parse().unwrap()
        })
        .collect()
}

#[test]
fn snapshot_every_step_changes_nothing() {
    for (name, zombie) in [("standard", false), ("zombie", true)] {
        for seed in 0..4 {
            let mut run = Run::new(scenario(seed, zombie));
            while run.step().is_some() {
                run.snapshot();
            }
            run.snapshot();
            assert_eq!(
                run.finish().fingerprint(),
                golden(&format!("{name}/s3_standard/{seed}")),
                "{name}/{seed}"
            );
        }
    }
}

#[test]
fn snapshot_agrees_with_storage() {
    let mut run = Run::new(scenario(3, false));
    steps(&mut run);
    let snap = run.snapshot();
    let done = run.finish();
    let segments: Vec<u64> = snap.log.iter().map(|l| l.segment).collect();
    assert_eq!(segments, numbers(&done, "log"));
    assert!(!segments.is_empty());
    // Each slot's cutoff is the one its segment's header records.
    for l in &snap.log {
        let (_, bytes) = done
            .sim
            .storage()
            .objects()
            .iter()
            .find(|(k, _)| k.as_str().ends_with(&format!("/log/{:020}", l.segment)))
            .unwrap();
        let header = decode_segment(bytes).unwrap().header;
        assert_eq!(
            l.expiry_cutoff_ms, header.expiry_cutoff_ms,
            "segment {}",
            l.segment
        );
    }
    let ckpts: Vec<u64> = snap.checkpoints.iter().map(|c| c.segment).collect();
    assert_eq!(ckpts, numbers(&done, "ckpt"));
    for c in &snap.checkpoints {
        let damaged = done
            .sim
            .storage()
            .corrupted()
            .iter()
            .any(|k| k.as_str().ends_with(&format!("{:020}", c.segment)));
        assert_eq!(c.damaged, damaged, "segment {}", c.segment);
    }
    assert_eq!(snap.epochs, numbers(&done, "epoch"));
    let a = &snap.acks;
    assert_eq!(
        (a.committed + a.conflict + a.not_committed + a.unknown + a.expired) as usize,
        done.report.acks.len()
    );
    assert!(a.recent.len() <= 20);
    assert_eq!(a.lost as usize, done.report.lost.len());
    assert_eq!(snap.schema, 1);
    assert_eq!(snap.stage, Stage::Finished);
    assert_eq!(snap.invariants.end, EndCheck::Ok);
    assert!(snap.owners.iter().any(|o| o.is_final));
    assert!(snap.inflight.is_empty());
}

/// Thinning deletes checkpoints; the snapshot lists only those still stored.
#[test]
fn snapshot_drops_thinned_checkpoints() {
    let mut thinned = 0;
    for seed in 0..6 {
        let mut run = Run::new(scenario(seed, false));
        steps(&mut run);
        let snap = run.snapshot();
        let done = run.finish();
        let listed: Vec<u64> = snap.checkpoints.iter().map(|c| c.segment).collect();
        assert_eq!(listed, numbers(&done, "ckpt"), "seed {seed}");
        let landed = done
            .sim
            .storage()
            .history()
            .keys()
            .filter(|k| k.as_str().contains("/ckpt/"))
            .count();
        thinned += landed - listed.len();
    }
    assert!(thinned > 0, "no seed in 0..6 thinned a checkpoint");
}

#[test]
fn inflight_matches_slots() {
    let mut run = Run::new(scenario(2, false));
    let mut saw_inflight = false;
    while run.step().is_some() {
        let snap = run.snapshot();
        saw_inflight |= !snap.inflight.is_empty();
        for o in &snap.owners {
            let n = snap.inflight.iter().filter(|r| r.owner == o.owner).count();
            assert_eq!(o.inflight as usize, n, "owner {} at {}", o.owner, snap.n);
        }
        let due: Vec<u64> = snap.inflight.iter().map(|r| r.due_us).collect();
        assert!(due.windows(2).all(|w| w[0] <= w[1]));
    }
    assert!(saw_inflight);
}

#[test]
fn crashed_owner_keeps_last_phase() {
    let mut checked = false;
    for seed in 0..10 {
        let mut run = Run::new(scenario(seed, false));
        steps(&mut run);
        let snap = run.snapshot();
        if run.finish().report.crashes == 0 {
            continue;
        }
        let crashed: Vec<_> = snap
            .owners
            .iter()
            .filter(|o| o.status == OwnerStatus::Crashed)
            .collect();
        assert!(!crashed.is_empty(), "seed {seed}");
        for o in crashed {
            assert!(!o.phase.is_empty(), "seed {seed} owner {}", o.owner);
        }
        checked = true;
    }
    assert!(checked, "no seed in 0..10 crashed an owner");
}

/// The page reads these shapes; a change to them bumps the schema version.
#[test]
fn override_status_json_shape() {
    let json = |s: OverrideStatus| serde_json::to_string(&s).unwrap();
    assert_eq!(
        json(OverrideStatus {
            index: 0,
            state: OverrideState::Pending
        }),
        r#"{"index":0,"state":"pending"}"#
    );
    assert_eq!(
        json(OverrideStatus {
            index: 1,
            state: OverrideState::Applied { sim_step: 7 }
        }),
        r#"{"index":1,"state":"applied","sim_step":7}"#
    );
    assert_eq!(
        json(OverrideStatus {
            index: 2,
            state: OverrideState::Inapplicable {
                sim_step: 9,
                why: "owner 0 is crashed".into()
            }
        }),
        r#"{"index":2,"state":"inapplicable","sim_step":9,"why":"owner 0 is crashed"}"#
    );
}

#[test]
fn snapshot_json_shape() {
    let mut run = Run::new(scenario(0, false));
    for _ in 0..30 {
        run.step().unwrap();
    }
    let v = serde_json::to_value(run.snapshot()).unwrap();
    assert_eq!(v["schema"], 1);
    assert_eq!(v["stage"], "main");
    assert_eq!(v["owners"][0]["status"]["state"], "live");
    assert_eq!(v["invariants"]["end"]["state"], "pending");
    assert!(v["invariants"]["per_step"].is_null());
    assert!(v["overrides"].as_array().unwrap().is_empty());
    // 30 steps in, no cutoff has been raised yet; each owner's clock is within the skew bound.
    assert_eq!(v["owners"][0]["expiry_cutoff_ms"], 0);
    assert_eq!(v["acks"]["expired"], 0);
    let skew = v["owners"][0]["clock_skew_ms"].as_i64().unwrap();
    assert!(skew.unsigned_abs() <= real::CLOCK_SKEW_MS, "{skew}");
}

#[test]
fn a_standard_run_reaches_a_cutoff_and_expired_acks() {
    // With the sim clock, op ids carry time and the owners' clocks run, so a real run raises a
    // cutoff and acks `expired`; the snapshot shows both, and the cutoff of a log slot.
    let snap = (0..50)
        .find_map(|seed| {
            let mut run = Run::new(scenario(seed, false));
            steps(&mut run);
            let snap = run.snapshot();
            (snap.acks.expired > 0).then_some(snap)
        })
        .expect("no seed in 0..50 acks anything expired");
    assert!(
        snap.owners.iter().any(|o| o.expiry_cutoff_ms > 0),
        "no owner raised its cutoff"
    );
    assert!(
        snap.log.iter().any(|l| l.expiry_cutoff_ms > 0),
        "no segment recorded a cutoff"
    );
    assert!(snap.owners.iter().any(|o| o.clock_skew_ms != 0));
}

#[test]
fn compactor_events_and_views() {
    // The compactor's work shows up as its own event kinds, and as `compactors` in the
    // snapshot; the owner events keep their meaning (no owner puts or deletes a checkpoint
    // or summary; owners still list and read checkpoints in recovery).
    let mut run = Run::new(scenario(42, false));
    let mut kinds = std::collections::BTreeSet::new();
    let mut owner_ckpt_puts = 0;
    let mut saw_granted_view = false;
    while let Some(step) = run.step() {
        for e in &step.events {
            kinds.insert(e.kind());
            if let Event::RequestSent { key, op, .. } = e {
                let writes = matches!(op, ReqOp::Put | ReqOp::Delete);
                if writes && (key.contains("/ckpt/") || key.contains("/sum/")) {
                    owner_ckpt_puts += 1;
                }
            }
        }
        saw_granted_view |= run.snapshot().compactors.iter().any(|c| c.granted);
    }
    for k in [
        "compactor_started",
        "compactor_request_sent",
        "compactor_reply",
        "notice_sent",
        "granted",
        "released",
        "compactor_phase_changed",
    ] {
        assert!(kinds.contains(k), "no {k} event");
    }
    assert_eq!(owner_ckpt_puts, 0, "an owner wrote a checkpoint or summary");
    assert!(
        saw_granted_view,
        "no snapshot showed a compactor holding the grant"
    );
    let snap = run.snapshot();
    assert!(
        snap.compactors
            .iter()
            .enumerate()
            .all(|(i, c)| c.compactor == i),
        "compactor views are by slot"
    );
    assert!(
        !snap.checkpoints.is_empty(),
        "compactor checkpoints reach the snapshot"
    );
    let json: serde_json::Value = serde_json::from_str(&snap.to_json()).unwrap();
    assert_eq!(json["compactors"][0]["compactor"], 0);
    assert_eq!(json["compactors"][0]["status"]["state"], "live");
}
