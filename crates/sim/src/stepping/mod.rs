//! The steppable view of a simulation: a [`Run`] and the events it emits, as the page
//! consumes them.
pub mod event;
pub mod snapshot;

pub use event::{
    AckOutcome, CheckPoint, Event, FaultName, KeyClass, QuiesceReason, ReplyResult, ReqOp,
    StartCause, Step, SCHEMA_VERSION,
};
pub use snapshot::{
    AckSummary, CheckpointView, CompactorView, EndCheck, InflightView, InvariantStatus, LogSlot,
    OverrideState, OverrideStatus, OwnerStatus, OwnerView, Snapshot, Stage, Violation,
};

use crate::invariants::LogChecker;
use crate::real::{check_parts, namespace, RealRun};
use crate::scenario::{Action, Override, Scenario, Trigger};
use crate::scheduler::{CompactorSetup, Sim, SimReport};
use cambiumdb_core::owner::{Owner, Retention};
use cambiumdb_core::types::{InstanceId, Instant};
use rand_chacha::rand_core::RngCore;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::rc::Rc;

/// `simulate()` as a stepping session: each [`Run::step`] is one scheduler step, plus the
/// events it caused. Stepping to the end, or stopping anywhere and calling [`Run::finish`],
/// gives the same [`RealRun`] as [`crate::real::simulate`].
pub struct Run {
    sim: Sim<Owner>,
    /// Each slot's instance id, pushed by the owner factory.
    instances: Rc<RefCell<Vec<InstanceId>>>,
    stage: Stage,
    /// `Run::step` calls that returned a step.
    n: u64,
    /// Events on. Off, no event is built: no phase diffs, no stage events, no end check.
    recording: bool,
    /// Each slot's `(phase_name, epoch)` when last seen, for `phase_changed`; `None` for a
    /// slot that crashed before it was seen.
    phases: Vec<Option<(&'static str, u64)>>,
    /// Each compactor slot's phase when last seen, as `phases` is for owners.
    compactor_phases: Vec<Option<&'static str>>,
    final_owner: usize,
    final_start: Instant,
    report: Option<SimReport>,
    /// What the events taught it, for [`Run::snapshot`].
    book: snapshot::Book,
    /// The scenario's forced crashes and pauses, in list order.
    actions: Vec<ActionOverride>,
}

/// The `kind` tag of every [`Event`] variant, as serialised.
const EVENT_KINDS: [&str; 31] = [
    "owner_started",
    "submitted",
    "lost",
    "resubmit_scheduled",
    "request_sent",
    "reply",
    "timer_fired",
    "held",
    "phase_changed",
    "acked",
    "closed",
    "checkpoint_skipped",
    "crashed",
    "paused",
    "resumed",
    "override_applied",
    "invariant_broken",
    "quiesced",
    "finished",
    "compactor_started",
    "compactor_request_sent",
    "compactor_reply",
    "notice_sent",
    "granted",
    "released",
    "evicted",
    "compactor_checkpoint_skipped",
    "compactor_reloaded",
    "compactor_phase_changed",
    "compactor_crashed",
    "compactor_closed",
];

/// Where [`Run::run_until`] stops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stop {
    /// After the step numbered `n` (or the first past it).
    Step(u64),
    /// After the first step whose time is at least this many microseconds.
    TimeUs(u64),
    /// After the first step holding an event of this `kind` tag.
    Event(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum StopJson {
    Step(u64),
    TimeUs(u64),
    Event(String),
}

impl Stop {
    /// Parses `{"step":n}`, `{"time_us":t}` or `{"event":"kind"}`. An unknown event kind is
    /// an error.
    pub fn from_json(text: &str) -> Result<Stop, String> {
        match serde_json::from_str(text).map_err(|e| e.to_string())? {
            StopJson::Step(n) => Ok(Stop::Step(n)),
            StopJson::TimeUs(t) => Ok(Stop::TimeUs(t)),
            StopJson::Event(kind) if EVENT_KINDS.contains(&kind.as_str()) => Ok(Stop::Event(kind)),
            StopJson::Event(kind) => Err(format!("unknown event kind {kind:?}")),
        }
    }

    fn met(&self, step: &Step) -> bool {
        match self {
            Stop::Step(n) => step.n >= *n,
            Stop::TimeUs(t) => step.now_us >= *t,
            Stop::Event(kind) => step.events.iter().any(|e| e.kind() == kind),
        }
    }
}

/// Why [`Run::run_until`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    /// The stop condition held after the last step taken.
    Condition,
    /// The run ended first.
    Finished,
    /// `budget` steps were taken without the condition holding.
    Budget,
}

/// A scenario's forced crash or pause, and where it stands.
struct ActionOverride {
    /// Its position in the scenario's override list.
    index: usize,
    when: Trigger,
    action: Action,
    state: OverrideState,
}

impl Run {
    /// A run of `scenario` with events on.
    pub fn new(scenario: Scenario) -> Run {
        Run::build(scenario, true)
    }

    /// A run of `scenario` with events off, for [`crate::real::simulate`].
    pub(crate) fn quiet(scenario: Scenario) -> Run {
        Run::build(scenario, false)
    }

    fn build(scenario: Scenario, recording: bool) -> Run {
        let Scenario {
            cfg,
            owner,
            overrides,
        } = scenario;
        // Request overrides are the scheduler's to match; forced crashes and pauses are the
        // run's to fire between steps.
        let mut requests = Vec::new();
        let mut actions = Vec::new();
        for (index, o) in overrides.into_iter().enumerate() {
            match o {
                Override::Request { matcher, force } => requests.push((index, matcher, force)),
                Override::Action { when, action } => actions.push(ActionOverride {
                    index,
                    when,
                    action,
                    state: OverrideState::Pending,
                }),
            }
        }
        let instances = Rc::new(RefCell::new(Vec::new()));
        let ids = Rc::clone(&instances);
        let retention = owner_retention(&cfg.compactors);
        let sim = Sim::build(
            cfg,
            move |now, rng| {
                let mut id = [0u8; 16];
                rng.fill_bytes(&mut id);
                ids.borrow_mut().push(InstanceId(id));
                Owner::new(owner.clone(), namespace(), InstanceId(id), retention, now)
            },
            Some(Box::new(LogChecker::new(namespace()))),
            recording,
            requests,
        );
        let mut run = Run {
            sim,
            instances,
            stage: Stage::Main,
            n: 0,
            recording,
            phases: Vec::new(),
            compactor_phases: Vec::new(),
            final_owner: 0,
            final_start: Instant(0),
            report: None,
            book: snapshot::Book::default(),
            actions,
        };
        // The initial owner's starting phase; its `owner_started` is already recorded.
        run.phase_changes();
        run
    }

    /// Takes one step: one scheduler step, or a stage change. `None` once finished, every
    /// time after.
    pub fn step(&mut self) -> Option<Step> {
        let mut events = Vec::new();
        match self.stage {
            Stage::Finished => return None,
            Stage::Main => {
                if self.sim.advance() {
                    events = self.sim.take_events();
                    events.extend(self.phase_changes());
                    self.fire_actions(&mut events);
                } else {
                    // Whatever stopped the main run, the final owner recovers on what it left.
                    let reason = if self.sim.violation().is_some() {
                        QuiesceReason::Violation
                    } else if !self.sim.is_drained() {
                        QuiesceReason::StepCap
                    } else {
                        QuiesceReason::Drained
                    };
                    if self.recording {
                        events.push(Event::Quiesced { reason });
                    }
                    self.sim.set_crash_rate(0.0);
                    self.sim.set_pause_rate(0.0);
                    // On a quiet run only: a violation or a cap leaves nothing to judge.
                    if reason == QuiesceReason::Drained && self.sim.damage_planned() {
                        self.sim.damage_phase();
                    }
                    self.final_start = self.sim.now();
                    self.final_owner = self.sim.start_owner_as(self.final_start, StartCause::Final);
                    events.extend(self.sim.take_events());
                    events.extend(self.phase_changes());
                    self.stage = Stage::Final;
                    self.close_actions();
                }
            }
            Stage::Final => {
                if self.sim.advance() {
                    events = self.sim.take_events();
                    events.extend(self.phase_changes());
                } else {
                    let report = self.sim.report();
                    // Off, nobody reads the result; `RealRun::check` runs it on demand.
                    if self.recording {
                        let checked = check_parts(
                            &self.sim,
                            &report,
                            &self.instances.borrow(),
                            self.final_owner,
                            self.final_start,
                        );
                        if let Err(v) = &checked {
                            events.push(Event::InvariantBroken {
                                id: v.id,
                                detail: v.detail.clone(),
                                at: CheckPoint::End,
                            });
                        }
                        events.push(Event::Finished {
                            ok: checked.is_ok(),
                            hit_step_cap: report.hit_step_cap,
                        });
                    }
                    self.report = Some(report);
                    self.stage = Stage::Finished;
                }
            }
        }
        self.observe(&events);
        self.n += 1;
        Some(Step {
            n: self.n,
            sim_step: self.sim.steps(),
            now_us: self.sim.now().0,
            events,
        })
    }

    /// Steps until `stop` holds, the run finishes, or `budget` steps have been taken, and
    /// returns why, with the last step taken (`None` if none was). The condition is checked
    /// only after a step, so a positive budget always takes at least one step, even if the
    /// condition already holds.
    pub fn run_until(&mut self, stop: &Stop, budget: u64) -> (StopReason, Option<Step>) {
        let mut last = None;
        for _ in 0..budget {
            let Some(step) = self.step() else {
                return (StopReason::Finished, last);
            };
            if stop.met(&step) {
                return (StopReason::Condition, Some(step));
            }
            last = Some(step);
        }
        (StopReason::Budget, last)
    }

    /// Turns events off and steps to the end.
    pub fn finish(mut self) -> RealRun {
        self.recording = false;
        self.sim.set_recording(false);
        while self.step().is_some() {}
        let instances = self.instances.borrow().clone();
        let overrides = self.override_status();
        RealRun {
            report: self.report.expect("a finished run has its report"),
            sim: self.sim,
            instances,
            final_owner: self.final_owner,
            final_start: self.final_start,
            overrides,
        }
    }

    /// Every scenario override's status, request and action ones together, in list order.
    pub(crate) fn override_status(&self) -> Vec<OverrideStatus> {
        let mut all = self.sim.override_status();
        all.extend(self.actions.iter().map(|a| OverrideStatus {
            index: a.index,
            state: a.state.clone(),
        }));
        all.sort_by_key(|o| o.index);
        all
    }

    /// Ends every forced crash or pause still pending as the run enters its final stage:
    /// actions fire only in the main stage, since a replacement started during the final
    /// recovery check would outrun the owner it checks.
    fn close_actions(&mut self) {
        let sim_step = self.sim.steps();
        for a in &mut self.actions {
            if a.state == OverrideState::Pending {
                a.state = OverrideState::Inapplicable {
                    sim_step,
                    why: "the main stage ended before it fired".to_owned(),
                };
            }
        }
    }

    /// Fires the pending forced crashes and pauses whose trigger the step just taken (and its
    /// random draws) met, in list order, appending what they caused to `events`.
    ///
    /// A phase trigger reads each slot's phase from its machine, the same source as the phase
    /// diffs, not their cache: that cache is kept only while events are on, and a run must
    /// fire the same actions with events off.
    fn fire_actions(&mut self, events: &mut Vec<Event>) {
        let sim_step = self.sim.steps();
        for i in 0..self.actions.len() {
            let a = &self.actions[i];
            if a.state != OverrideState::Pending {
                continue;
            }
            let fire = match &a.when {
                Trigger::Step(n) => sim_step >= *n,
                Trigger::Phase { owner, is } => {
                    *owner < self.sim.owner_count()
                        && self
                            .sim
                            .machine(*owner)
                            .is_some_and(|m| m.phase_name() == is)
                }
            };
            if !fire {
                continue;
            }
            let done = match a.action {
                Action::Crash { owner } => self.sim.force_crash(owner),
                Action::Pause { owner, for_us } => self.sim.force_pause(owner, for_us),
            };
            let index = a.index;
            self.actions[i].state = match done {
                Ok(()) => OverrideState::Applied { sim_step },
                Err(why) => OverrideState::Inapplicable {
                    sim_step,
                    why: why.to_owned(),
                },
            };
            if done.is_ok() && self.recording {
                events.extend(self.sim.take_events());
                events.push(Event::OverrideApplied { index });
                // Starts the replacement's phase record; a crashed or paused slot's phase
                // does not move.
                events.extend(self.phase_changes());
            }
        }
    }

    /// `phase_changed` for each live slot whose phase or epoch moved since it was last seen,
    /// then `compactor_phase_changed` likewise for each live compactor.
    /// A slot is first seen at the end of the step that started it, in the phase it started
    /// in (starting an owner feeds it no input). Crashed slots keep their last phase.
    fn phase_changes(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        if !self.recording {
            return events;
        }
        self.phases.resize(self.sim.owner_count(), None);
        for (owner, seen) in self.phases.iter_mut().enumerate() {
            let Some(m) = self.sim.machine(owner) else {
                continue;
            };
            let now = (m.phase_name(), m.epoch().0);
            match seen {
                Some(was) if *was != now => {
                    events.push(Event::PhaseChanged {
                        owner,
                        from: was.0.to_owned(),
                        to: now.0.to_owned(),
                        epoch: now.1,
                    });
                    *was = now;
                }
                Some(_) => {}
                None => *seen = Some(now),
            }
        }
        self.compactor_phases
            .resize(self.sim.compactor_count(), None);
        for (compactor, seen) in self.compactor_phases.iter_mut().enumerate() {
            let Some(m) = self.sim.compactor(compactor) else {
                continue;
            };
            let now = m.phase_name();
            match seen {
                Some(was) if *was != now => {
                    events.push(Event::CompactorPhaseChanged {
                        compactor,
                        from: was.to_owned(),
                        to: now.to_owned(),
                    });
                    *was = now;
                }
                Some(_) => {}
                None => *seen = Some(now),
            }
        }
        events
    }
}

/// The retention every owner of a run opens with: the run's compactors' setting, which the
/// namespace records. A run that never starts a compactor (none at the start and no late one)
/// stands for engines that run none (ruling R77); with a late compactor the owners open with
/// the run's setting, so the late one is checked against it.
fn owner_retention(compactors: &CompactorSetup) -> Retention {
    if compactors.count == 0 && compactors.late.is_none() {
        Retention::NoCompactor
    } else {
        Retention::Compactor(compactors.config.log_retention)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One event of every variant. The exhaustive match makes a new variant a compile error
    /// here, a reminder to extend [`EVENT_KINDS`] and this list.
    fn one_of_each() -> Vec<Event> {
        let cause = StartCause::Initial;
        let events = vec![
            Event::OwnerStarted { owner: 0, cause },
            Event::Submitted {
                owner: 0,
                tag: 0,
                op_id: String::new(),
                paths: vec![],
                resubmit: false,
            },
            Event::Lost { tag: 0 },
            Event::ResubmitScheduled {
                tag: 0,
                new_tag: 1,
                at_us: 0,
            },
            Event::RequestSent {
                owner: 0,
                req: 0,
                op: ReqOp::Put,
                class: KeyClass::Log,
                number: None,
                key: String::new(),
                bytes: 0,
                due_us: 0,
                planned_fault: FaultName::None,
                forced: false,
            },
            Event::Reply {
                owner: 0,
                req: 0,
                key: String::new(),
                result: ReplyResult::Created,
                created: true,
                delivered: true,
            },
            Event::TimerFired {
                owner: 0,
                delivered: true,
            },
            Event::Held {
                owner: 0,
                until_us: 0,
            },
            Event::PhaseChanged {
                owner: 0,
                from: String::new(),
                to: String::new(),
                epoch: 0,
            },
            Event::Acked {
                owner: 0,
                tag: 0,
                op_id: String::new(),
                outcome: AckOutcome::Committed,
                seq: None,
            },
            Event::Closed {
                owner: 0,
                reason: String::new(),
            },
            Event::CheckpointSkipped {
                owner: 0,
                segment: 0,
                reason: String::new(),
            },
            Event::Crashed {
                owner: 0,
                forced: false,
            },
            Event::Paused {
                owner: 0,
                until_us: 0,
                forced: false,
            },
            Event::Resumed { owner: 0 },
            Event::OverrideApplied { index: 0 },
            Event::InvariantBroken {
                id: 1,
                detail: String::new(),
                at: CheckPoint::End,
            },
            Event::Quiesced {
                reason: QuiesceReason::Drained,
            },
            Event::Finished {
                ok: true,
                hit_step_cap: false,
            },
            Event::CompactorStarted {
                compactor: 0,
                cause,
            },
            Event::CompactorRequestSent {
                compactor: 0,
                req: 0,
                op: ReqOp::List,
                class: KeyClass::Ckpt,
                number: None,
                key: String::new(),
                bytes: 0,
                due_us: 0,
                planned_fault: FaultName::None,
                forced: false,
            },
            Event::CompactorReply {
                compactor: 0,
                req: 0,
                key: String::new(),
                result: ReplyResult::Listed { keys: vec![] },
                created: false,
                delivered: true,
            },
            Event::NoticeSent {
                owner: 0,
                compactor: 0,
                segment: 1,
                lost: false,
                due_us: 0,
            },
            Event::Granted { compactor: 0 },
            Event::Released {
                compactor: 0,
                resident_bytes: 0,
            },
            Event::Evicted { compactor: 0 },
            Event::CompactorCheckpointSkipped {
                compactor: 0,
                segment: 0,
                reason: String::new(),
            },
            Event::CompactorReloaded {
                compactor: 0,
                reason: String::new(),
            },
            Event::CompactorPhaseChanged {
                compactor: 0,
                from: String::new(),
                to: String::new(),
            },
            Event::CompactorCrashed { compactor: 0 },
            Event::CompactorClosed {
                compactor: 0,
                reason: String::new(),
            },
        ];
        for e in &events {
            match e {
                Event::OwnerStarted { .. }
                | Event::Submitted { .. }
                | Event::Lost { .. }
                | Event::ResubmitScheduled { .. }
                | Event::RequestSent { .. }
                | Event::Reply { .. }
                | Event::TimerFired { .. }
                | Event::Held { .. }
                | Event::PhaseChanged { .. }
                | Event::Acked { .. }
                | Event::Closed { .. }
                | Event::CheckpointSkipped { .. }
                | Event::Crashed { .. }
                | Event::Paused { .. }
                | Event::Resumed { .. }
                | Event::OverrideApplied { .. }
                | Event::InvariantBroken { .. }
                | Event::Quiesced { .. }
                | Event::Finished { .. }
                | Event::CompactorStarted { .. }
                | Event::CompactorRequestSent { .. }
                | Event::CompactorReply { .. }
                | Event::NoticeSent { .. }
                | Event::Granted { .. }
                | Event::Released { .. }
                | Event::Evicted { .. }
                | Event::CompactorCheckpointSkipped { .. }
                | Event::CompactorReloaded { .. }
                | Event::CompactorPhaseChanged { .. }
                | Event::CompactorCrashed { .. }
                | Event::CompactorClosed { .. } => {}
            }
        }
        events
    }

    #[test]
    fn event_kinds_are_the_serde_tags() {
        let events = one_of_each();
        for e in &events {
            assert_eq!(serde_json::to_value(e).unwrap()["kind"], e.kind());
        }
        let kinds: Vec<&str> = events.iter().map(Event::kind).collect();
        assert_eq!(kinds, EVENT_KINDS);
    }

    #[test]
    fn only_a_run_that_never_starts_a_compactor_opens_without_one() {
        use cambiumdb_core::retention::LogRetention;
        let mut setup = CompactorSetup::none();
        assert_eq!(owner_retention(&setup), Retention::NoCompactor);
        setup.config.log_retention = Some(LogRetention {
            keep_checkpoints: 1,
        });
        setup.late = Some(setup.config);
        assert_eq!(
            owner_retention(&setup),
            Retention::Compactor(setup.config.log_retention)
        );
        setup.late = None;
        setup.count = 1;
        assert_eq!(
            owner_retention(&setup),
            Retention::Compactor(setup.config.log_retention)
        );
    }
}
