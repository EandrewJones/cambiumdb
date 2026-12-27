//! Scenario JSON: defaults, field overrides, error messages and the shipped examples.
use cambiumdb_sim::genome::{Genome, Latency};
use cambiumdb_sim::real::RealRun;
use cambiumdb_sim::real::{sim_config, FaultProfile};
use cambiumdb_sim::scenario::{Scenario, DEFAULT_STALL_US, PHASES};
use cambiumdb_sim::stepping::{
    AckOutcome, Event, KeyClass, OverrideState, OwnerStatus, ReplyResult, ReqOp, Run, Snapshot,
    StartCause, Step,
};

fn parse(text: &str) -> Scenario {
    Scenario::from_json(text).unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn rejects(text: &str, word: &str) {
    let e = Scenario::from_json(text).expect_err(text);
    assert!(e.contains(word), "{text}: error {e:?} lacks {word:?}");
}

#[test]
fn seed_only_equals_replay_seed() {
    let s = parse(r#"{"schema":1,"run":{"seed":42}}"#);
    let cfg = sim_config(
        42,
        Latency::S3Standard.profile(),
        false,
        FaultProfile::Standard,
    );
    assert_eq!(format!("{:?}", s.cfg), format!("{cfg:?}"));
    assert_eq!(
        format!("{:?}", s.owner),
        format!("{:?}", FaultProfile::Standard.owner_config())
    );
    assert!(s.overrides.is_empty());
}

#[test]
fn genome_form_equals_genome() {
    let text = include_str!("../corpus/0003.genome");
    let json = serde_json::json!({"schema": 1, "run": {"genome": text}}).to_string();
    let s = parse(&json);
    let (cfg, owner) = Genome::parse(text).unwrap().to_config();
    assert_eq!(format!("{:?}", s.cfg), format!("{cfg:?}"));
    assert_eq!(format!("{:?}", s.owner), format!("{owner:?}"));
}

#[test]
fn field_overrides_apply() {
    let base = parse(r#"{"schema":1,"run":{"seed":7}}"#);
    let s = parse(r#"{"schema":1,"run":{"seed":7,"ops":12,"crash_rate":0.0}}"#);
    let mut want = base.cfg.clone();
    want.ops = 12;
    want.crash_rate = 0.0;
    assert_eq!(format!("{:?}", s.cfg), format!("{want:?}"));
}

#[test]
fn rejects_bad_scenarios() {
    rejects(
        r#"{"schema":1,"run":{"seed":1},"extra":1}"#,
        "unknown field",
    );
    rejects(r#"{"schema":1,"run":{"ops":1}}"#, "seed");
    rejects(r#"{"schema":1,"run":{"seed":1,"genome":"x"}}"#, "genome");
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"class":"log","op":"put","nth":0},"force":"explode"}]}"#,
        "explode",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"owner":0,"req":1,"class":"log"},"force":"none"}]}"#,
        "req",
    );
    rejects(r#"{"schema":2,"run":{"seed":1}}"#, "schema");
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"when":{"phase":{"owner":0,"is":"fencing"}},"crash":{"owner":0}}]}"#,
        "fencing",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"when":{"step":3},"crash":{"owner":0},"pause":{"owner":0,"for_us":1}}]}"#,
        "exactly one",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"when":{"step":3}}]}"#,
        "exactly one",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"class":"log","op":"put","nth":0},"force":"transient","stall_us":5}]}"#,
        "stall_us",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"class":"log","op":"put","nth":0},"force":"stall","byte":5}]}"#,
        "byte",
    );
}

#[test]
fn example_files_parse() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/scenarios");
    let mut n = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|x| x == "json") {
            let text = std::fs::read_to_string(&path).unwrap();
            let s =
                Scenario::from_json(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert!(
                s.cfg.ops <= 20 && !s.overrides.is_empty(),
                "{}",
                path.display()
            );
            assert_eq!((s.cfg.crash_rate, s.cfg.pause_rate), (0.0, 0.0));
            n += 1;
        }
    }
    assert!(n >= 3);
}

#[test]
fn rejects_rates_outside_unit_interval() {
    rejects(
        r#"{"schema":1,"run":{"seed":1,"crash_rate":1.5}}"#,
        "crash_rate",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1,"pause_rate":-0.1}}"#,
        "pause_rate",
    );
    for field in [
        "put_lands_but_ambiguous",
        "put_ambiguous_not_landed",
        "transient",
        "stall",
        "corrupt_checkpoint",
    ] {
        let mut rates = serde_json::json!({
            "put_lands_but_ambiguous": 0.0,
            "put_ambiguous_not_landed": 0.0,
            "transient": 0.0,
            "stall": 0.0,
            "corrupt_checkpoint": 0.0,
        });
        rates[field] = serde_json::json!(2.0);
        let json =
            serde_json::json!({"schema": 1, "run": {"seed": 1, "fault_rates": rates}}).to_string();
        rejects(&json, &format!("fault_rates.{field}"));
    }
    // The bounds themselves are fine.
    parse(r#"{"schema":1,"run":{"seed":1,"crash_rate":1.0,"pause_rate":0.0}}"#);
}

#[test]
fn rejects_delays_over_a_day() {
    // Past a day, simulated time could overflow when the delay is added to it.
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"class":"log","op":"put","nth":0},"force":"stall","stall_us":18446744073709551615}]}"#,
        "stall_us",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"when":{"step":3},"pause":{"owner":0,"for_us":86400000001}}]}"#,
        "pause.for_us",
    );
    // A day itself is fine.
    parse(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"class":"log","op":"put","nth":0},"force":"stall","stall_us":86400000000},{"when":{"step":3},"pause":{"owner":0,"for_us":86400000000}}]}"#,
    );
}

#[test]
fn phase_names_are_triggerable() {
    // Every phase name the simulator reports (core's `Phase::name`, through
    // `Owner::phase_name`) must be one a trigger accepts, and every one a trigger accepts
    // must be reported by some run: a rename in core fails here.
    let mut seen = std::collections::BTreeSet::new();
    for (seed, zombie) in [(1, false), (5, false), (42, false), (91, true), (3, true)] {
        let json = serde_json::json!({"schema": 1, "run": {"seed": seed, "zombie": zombie}});
        let mut run = Run::new(parse(&json.to_string()));
        while let Some(step) = run.step() {
            for e in &step.events {
                if let Event::PhaseChanged { from, to, .. } = e {
                    seen.insert(from.clone());
                    seen.insert(to.clone());
                }
            }
        }
    }
    // `check_trim` (the failure witness) needs a stale owner replaying another's junk fence in a
    // GC hole: the corpus genome kept for it.
    let genome = include_str!("../corpus/0015.genome");
    let json = serde_json::json!({"schema": 1, "run": {"genome": genome}});
    let mut run = Run::new(parse(&json.to_string()));
    while let Some(step) = run.step() {
        for e in &step.events {
            if let Event::PhaseChanged { from, to, .. } = e {
                seen.insert(from.clone());
                seen.insert(to.clone());
            }
        }
    }
    let phases: std::collections::BTreeSet<String> =
        PHASES.iter().map(|p| (*p).to_owned()).collect();
    assert_eq!(seen, phases);
}

// Forced request faults. Every test uses a quiet seed-only run (no random faults, crashes or
// pauses), so whatever happens to the matched request is the override's doing.

/// A seed-only scenario with `ops: 20`, nothing random, and `overrides` (a JSON array).
fn forced(faults: &str, overrides: serde_json::Value) -> Scenario {
    forced_seed(1, faults, overrides)
}

/// As [`forced`], with another seed.
fn forced_seed(seed: u64, faults: &str, overrides: serde_json::Value) -> Scenario {
    let json = serde_json::json!({
        "schema": 1,
        "run": {
            "seed": seed,
            "faults": faults,
            "ops": 20,
            "crash_rate": 0.0,
            "pause_rate": 0.0,
            "fault_rates": {
                "put_lands_but_ambiguous": 0.0,
                "put_ambiguous_not_landed": 0.0,
                "transient": 0.0,
                "stall": 0.0,
                "corrupt_checkpoint": 0.0,
            },
        },
        "overrides": overrides,
    });
    parse(&json.to_string())
}

/// A run stepped to the end: every step, the final snapshot, and the finished run.
struct Done {
    steps: Vec<Step>,
    snap: Snapshot,
    real: RealRun,
}

fn run_all(s: Scenario) -> Done {
    let mut run = Run::new(s);
    let steps: Vec<Step> = std::iter::from_fn(|| run.step()).collect();
    let snap = run.snapshot();
    Done {
        steps,
        snap,
        real: run.finish(),
    }
}

impl Done {
    fn events(&self) -> impl Iterator<Item = &Event> {
        self.steps.iter().flat_map(|s| s.events.iter())
    }

    /// The `(owner, req)` of the one request sent with `forced: true`.
    fn forced_request(&self) -> (usize, u64) {
        let forced: Vec<(usize, u64)> = self
            .events()
            .filter_map(|e| match e {
                Event::RequestSent {
                    owner,
                    req,
                    forced: true,
                    ..
                } => Some((*owner, *req)),
                _ => None,
            })
            .collect();
        assert_eq!(forced.len(), 1, "{forced:?}");
        forced[0]
    }

    /// The reply to the forced request: its result and `created`.
    fn forced_reply(&self) -> (ReplyResult, bool) {
        let (o, r) = self.forced_request();
        self.events()
            .find_map(|e| match e {
                Event::Reply {
                    owner,
                    req,
                    result,
                    created,
                    ..
                } if (*owner, *req) == (o, r) => Some((result.clone(), *created)),
                _ => None,
            })
            .expect("the forced request got a reply")
    }

    fn statuses(&self) -> Vec<OverrideState> {
        let s = &self.snap.overrides;
        assert!(s.iter().enumerate().all(|(i, o)| o.index == i), "{s:?}");
        s.iter().map(|o| o.state.clone()).collect()
    }

    /// The scheduler step at which the run entered its final stage.
    fn final_stage_step(&self) -> u64 {
        self.steps
            .iter()
            .find(|s| s.events.iter().any(|e| matches!(e, Event::Quiesced { .. })))
            .expect("the run quiesces")
            .sim_step
    }

    fn applied_events(&self) -> Vec<usize> {
        self.events()
            .filter_map(|e| match e {
                Event::OverrideApplied { index } => Some(*index),
                _ => None,
            })
            .collect()
    }

    /// Every `request_sent`, with the time it was sent.
    fn sent(&self) -> Vec<(u64, Event)> {
        self.steps
            .iter()
            .flat_map(|s| {
                s.events
                    .iter()
                    .filter(|e| matches!(e, Event::RequestSent { .. }))
                    .map(move |e| (s.now_us, e.clone()))
            })
            .collect()
    }
}

fn first_log_put(owner: Option<usize>, force: &str) -> serde_json::Value {
    let mut request = serde_json::json!({"class": "log", "op": "put", "nth": 0});
    if let Some(o) = owner {
        request["owner"] = serde_json::json!(o);
    }
    serde_json::json!([{"request": request, "force": force}])
}

fn assert_applied(d: &Done) {
    assert!(
        matches!(d.statuses()[..], [OverrideState::Applied { .. }]),
        "{:?}",
        d.statuses()
    );
    assert_eq!(d.applied_events(), vec![0]);
    d.real.check().expect("invariants hold");
}

#[test]
fn forced_ambiguous_landed() {
    let d = run_all(forced(
        "standard",
        first_log_put(Some(0), "lands_but_ambiguous"),
    ));
    assert_eq!(
        d.forced_reply(),
        (ReplyResult::Ambiguous { landed: true }, true)
    );
    assert_applied(&d);
}

#[test]
fn forced_ambiguous_not_landed() {
    let d = run_all(forced(
        "standard",
        first_log_put(Some(0), "ambiguous_not_landed"),
    ));
    assert_eq!(
        d.forced_reply(),
        (ReplyResult::Ambiguous { landed: false }, false)
    );
    assert_applied(&d);
}

#[test]
fn forced_transient() {
    let d = run_all(forced("standard", first_log_put(Some(0), "transient")));
    assert_eq!(d.forced_reply().0, ReplyResult::Transient);
    assert_applied(&d);
}

#[test]
fn forced_stall_past_deadline() {
    let unknown = |d: &Done| {
        d.events().any(|e| {
            matches!(
                e,
                Event::Acked {
                    outcome: AckOutcome::Unknown,
                    ..
                }
            )
        })
    };
    // Without the stall the run has no unknown ack, so the forced one comes from it.
    assert!(!unknown(&run_all(forced(
        "standard",
        serde_json::json!([])
    ))));
    let d = run_all(forced("standard", first_log_put(Some(0), "stall")));
    assert!(unknown(&d));
    assert_applied(&d);
}

#[test]
fn forced_corrupt_checkpoint() {
    let d = run_all(forced(
        "checkpoint-damage",
        serde_json::json!([{"request": {"class": "ckpt", "op": "put", "nth": 0}, "force": "corrupt_checkpoint"}]),
    ));
    assert_eq!(d.real.sim.storage().corrupted().len(), 1);
    assert!(
        d.snap.checkpoints.iter().any(|c| c.damaged),
        "{:?}",
        d.snap.checkpoints
    );
    assert_applied(&d);
}

#[test]
fn forced_on_wrong_kind_is_inapplicable() {
    let d = run_all(forced(
        "standard",
        serde_json::json!([
            {"request": {"class": "epoch", "op": "list", "nth": 0}, "force": "lands_but_ambiguous"},
            {"request": {"class": "epoch", "op": "list", "nth": 9999}, "force": "lands_but_ambiguous"},
        ]),
    ));
    let s = d.statuses();
    assert!(matches!(s[0], OverrideState::Inapplicable { .. }), "{s:?}");
    assert_eq!(s[1], OverrideState::Pending);
    assert!(d.applied_events().is_empty());
    assert!(d
        .events()
        .all(|e| !matches!(e, Event::RequestSent { forced: true, .. })));
}

#[test]
fn draws_do_not_move() {
    let plain = run_all(forced("standard", serde_json::json!([])));
    let sent = plain.sent();
    let at = sent
        .iter()
        .position(|(_, e)| {
            matches!(
                e,
                Event::RequestSent {
                    owner: 0,
                    op: ReqOp::Put,
                    class: KeyClass::Log,
                    ..
                }
            )
        })
        .expect("owner 0 puts a log segment");
    let Event::RequestSent { req, .. } = sent[at].1 else {
        unreachable!()
    };
    let took = |(now, e): &(u64, Event)| match e {
        Event::RequestSent { due_us, .. } => due_us - now,
        _ => unreachable!(),
    };
    for force in [
        "none",
        "lands_but_ambiguous",
        "ambiguous_not_landed",
        "transient",
        "stall",
    ] {
        let d = run_all(forced(
            "standard",
            serde_json::json!([{"request": {"owner": 0, "req": req}, "force": force}]),
        ));
        let got = d.sent();
        assert_eq!(got[..at], sent[..at], "{force}: earlier requests moved");
        let Event::RequestSent {
            owner,
            req: r,
            forced,
            ..
        } = &got[at].1
        else {
            unreachable!()
        };
        assert_eq!((*owner, *r, *forced), (0, req, true), "{force}");
        let extra = if force == "stall" {
            DEFAULT_STALL_US
        } else {
            0
        };
        assert_eq!(took(&got[at]), took(&sent[at]) + extra, "{force}");
        assert_eq!(d.applied_events(), vec![0], "{force}");
        if force == "none" {
            // The drawn fault was none too, so forcing none changes nothing but the flag and
            // the override's own event.
            let unforced: Vec<Event> = d
                .events()
                .filter(|e| !matches!(e, Event::OverrideApplied { .. }))
                .cloned()
                .map(|mut e| {
                    if let Event::RequestSent { forced, .. } = &mut e {
                        *forced = false;
                    }
                    e
                })
                .collect();
            let want: Vec<Event> = plain.events().cloned().collect();
            assert_eq!(unforced, want);
            assert_eq!(d.real.fingerprint(), plain.real.fingerprint());
        }
    }
}

// Forced crashes and pauses.

#[test]
fn forced_crash_at_step() {
    // Seed 5's main run lasts past step 30, so the crash lands before the final owner starts.
    let d = run_all(forced_seed(
        5,
        "standard",
        serde_json::json!([{"when": {"step": 30}, "crash": {"owner": 0}}]),
    ));
    let step = d
        .steps
        .iter()
        .find(|s| s.sim_step == 30)
        .expect("the run reaches step 30");
    assert!(
        step.events.contains(&Event::Crashed {
            owner: 0,
            forced: true
        }),
        "{step:?}"
    );
    assert!(
        step.events.iter().any(|e| matches!(
            e,
            Event::OwnerStarted {
                cause: StartCause::Restart,
                ..
            }
        )),
        "{step:?}"
    );
    assert!(step.events.contains(&Event::OverrideApplied { index: 0 }));
    assert_eq!(d.statuses(), vec![OverrideState::Applied { sim_step: 30 }]);
    assert_eq!(d.real.report.crashes, 1);
    d.real.check().expect("invariants hold");
}

/// A zombie run whose owner 0 has a request in flight at the end of the step that first
/// leaves it serving, replying within 20 s (most runs have none then), with `overrides`. The
/// seed is the first from 0 for which `forced_pause_with_inflight_holds_replies` passes; it
/// was 166 until the successor check's Gets (#15) moved the shared random stream.
fn inflight_at_serving(overrides: serde_json::Value) -> Scenario {
    let json = serde_json::json!({
        "schema": 1,
        "run": {"seed": 346, "zombie": true, "ops": 20, "crash_rate": 0.0, "pause_rate": 0.0},
        "overrides": overrides,
    });
    parse(&json.to_string())
}

#[test]
fn forced_pause_with_inflight_holds_replies() {
    // First, without the override: owner 0 has requests in flight when it starts serving.
    let mut run = Run::new(inflight_at_serving(serde_json::json!([])));
    let serving = loop {
        let step = run.step().expect("owner 0 reaches serving");
        if step
            .events
            .iter()
            .any(|e| matches!(e, Event::PhaseChanged { owner: 0, to, .. } if to == "serving"))
        {
            break step;
        }
    };
    let inflight = run.snapshot().owners[0].inflight;
    assert!(inflight > 0, "no requests in flight at {serving:?}");

    let d = run_all(inflight_at_serving(
        serde_json::json!([{"when": {"phase": {"owner": 0, "is": "serving"}}, "pause": {"owner": 0, "for_us": 20_000_000}}]),
    ));
    let at = d
        .steps
        .iter()
        .position(|s| {
            s.sim_step == serving.sim_step
                && s.events.iter().any(|e| {
                    matches!(
                        e,
                        Event::Paused {
                            owner: 0,
                            forced: true,
                            ..
                        }
                    )
                })
        })
        .expect("the pause lands on the step that leaves owner 0 serving");
    let until = d.steps[at]
        .events
        .iter()
        .find_map(|e| match e {
            Event::Paused {
                owner: 0, until_us, ..
            } => Some(*until_us),
            _ => None,
        })
        .unwrap();
    assert_eq!(until, d.steps[at].now_us + 20_000_000);
    assert!(d.steps[at].events.iter().any(|e| matches!(
        e,
        Event::OwnerStarted {
            cause: StartCause::PauseReplacement,
            ..
        }
    )));
    let later: Vec<&Event> = d.steps[at + 1..].iter().flat_map(|s| &s.events).collect();
    // A reply to a request in flight when the pause landed (a paused owner issues nothing) is
    // held, not delivered.
    let held = later
        .windows(2)
        .position(|w| {
            matches!(
                w,
                [
                    Event::Reply {
                        owner: 0,
                        delivered: true,
                        ..
                    },
                    Event::Held { owner: 0, until_us },
                ] if *until_us == until
            )
        })
        .expect("a reply to owner 0 is held");
    let resumed = later
        .iter()
        .position(|e| matches!(e, Event::Resumed { owner: 0 }))
        .expect("owner 0 resumes");
    assert!(resumed > held);
    assert!(matches!(d.statuses()[..], [OverrideState::Applied { .. }]));
    assert_eq!(d.real.report.pauses, 1);
    d.real.check().expect("invariants hold");
}

const FINAL_WHY: &str = "the main stage ended before it fired";

#[test]
fn action_in_final_stage_is_inapplicable() {
    // Seed 1's main run ends before step 100 (at 64, with its compactor's steps), so the crash
    // would land on the final recovery.
    let d = run_all(forced(
        "standard",
        serde_json::json!([{"when": {"step": 100}, "crash": {"owner": 0}}]),
    ));
    assert!(d.final_stage_step() < 100);
    assert_eq!(
        d.statuses(),
        vec![OverrideState::Inapplicable {
            sim_step: d.final_stage_step(),
            why: FINAL_WHY.to_owned(),
        }]
    );
    assert!(d.applied_events().is_empty());
    assert!(d.events().all(|e| !matches!(e, Event::Crashed { .. })));
    assert_eq!(d.real.report.crashes, 0);
    d.real.check().expect("the end check passes");
}

#[test]
fn action_on_dead_owner_inapplicable() {
    let d = run_all(forced(
        "standard",
        serde_json::json!([
            {"when": {"step": 10}, "crash": {"owner": 0}},
            {"when": {"step": 20}, "crash": {"owner": 0}},
            {"when": {"step": 25}, "pause": {"owner": 0, "for_us": 1000}},
        ]),
    ));
    let s = d.statuses();
    assert_eq!(s[0], OverrideState::Applied { sim_step: 10 });
    for st in &s[1..] {
        assert!(
            matches!(st, OverrideState::Inapplicable { why, .. } if why == "not live"),
            "{s:?}"
        );
    }
    assert_eq!(d.applied_events(), vec![0]);
    assert_eq!(d.snap.owners[0].status, OwnerStatus::Crashed);
    d.real.check().expect("invariants hold");
}

#[test]
fn crash_while_paused_does_not_resume() {
    // A forced crash of a paused owner: its resumption later finds the slot dead, and must
    // report nothing. The pause outlasts step 6.
    let d = run_all(forced(
        "standard",
        serde_json::json!([
            {"when": {"step": 5}, "pause": {"owner": 0, "for_us": 100000}},
            {"when": {"step": 6}, "crash": {"owner": 0}},
        ]),
    ));
    assert_eq!(
        d.statuses(),
        vec![
            OverrideState::Applied { sim_step: 5 },
            OverrideState::Applied { sim_step: 6 },
        ]
    );
    assert!(d.events().any(|e| *e
        == Event::Crashed {
            owner: 0,
            forced: true
        }));
    assert!(
        d.events()
            .all(|e| !matches!(e, Event::Resumed { owner: 0 })),
        "a crashed slot resumed"
    );
    assert_eq!(d.snap.owners[0].status, OwnerStatus::Crashed);
    d.real.check().expect("invariants hold");
}

#[test]
fn request_and_action_statuses_merge_in_list_order() {
    let d = run_all(forced(
        "standard",
        serde_json::json!([
            {"when": {"step": 10}, "crash": {"owner": 0}},
            {"request": {"class": "epoch", "op": "list", "nth": 9999}, "force": "transient"},
            {"when": {"step": 99999999}, "crash": {"owner": 0}},
        ]),
    ));
    assert_eq!(
        d.statuses(),
        vec![
            OverrideState::Applied { sim_step: 10 },
            OverrideState::Pending,
            OverrideState::Inapplicable {
                sim_step: d.final_stage_step(),
                why: FINAL_WHY.to_owned(),
            },
        ]
    );
    let real: Vec<OverrideState> = d.real.overrides.iter().map(|o| o.state.clone()).collect();
    assert_eq!(real, d.statuses());
}

fn example(name: &str) -> Scenario {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/scenarios")
        .join(name);
    parse(&std::fs::read_to_string(path).unwrap())
}

#[test]
fn scenario_runs_are_reproducible() {
    let a = run_all(example("pause-before-fence.json"));
    let b = run_all(example("pause-before-fence.json"));
    assert_eq!(a.steps, b.steps);
    assert_eq!(a.real.fingerprint(), b.real.fingerprint());
    // The quiet path gives the same run.
    let quiet = Run::new(example("pause-before-fence.json")).finish();
    assert_eq!(quiet.fingerprint(), a.real.fingerprint());
    assert_eq!(quiet.overrides, a.real.overrides);
}

#[test]
fn example_files_apply() {
    for name in [
        "ambiguous-put.json",
        "corrupt-checkpoint.json",
        "pause-before-fence.json",
    ] {
        let s = example(name);
        let n = s.overrides.len();
        let d = run_all(s);
        assert_eq!(d.statuses().len(), n, "{name}");
        assert!(
            d.statuses()
                .iter()
                .all(|s| matches!(s, OverrideState::Applied { .. })),
            "{name}: {:?}",
            d.statuses()
        );
        d.real.check().unwrap_or_else(|v| panic!("{name}: {v:?}"));
    }
}
