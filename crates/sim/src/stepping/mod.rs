//! The steppable view of a simulation: a [`Run`] and the events it emits, as the page
//! consumes them.
pub mod event;
pub mod snapshot;

pub use event::{
    AckOutcome, CheckPoint, Event, FaultName, KeyClass, QuiesceReason, ReplyResult, ReqOp,
    StartCause, Step, SCHEMA_VERSION,
};
pub use snapshot::{
    AckSummary, CheckpointView, EndCheck, InflightView, InvariantStatus, LogSlot, OverrideState,
    OverrideStatus, OwnerStatus, OwnerView, Snapshot, Stage, Violation,
};

use crate::invariants::LogChecker;
use crate::real::{check_parts, namespace, RealRun};
use crate::scenario::{Action, Override, Scenario, Trigger};
use crate::scheduler::{Sim, SimReport};
use cambiumdb_core::owner::Owner;
use cambiumdb_core::types::{InstanceId, Instant};
use rand_chacha::rand_core::RngCore;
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
    final_owner: usize,
    final_start: Instant,
    report: Option<SimReport>,
    /// What the events taught it, for [`Run::snapshot`].
    book: snapshot::Book,
    /// The scenario's forced crashes and pauses, in list order.
    actions: Vec<ActionOverride>,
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
        let sim = Sim::build(
            cfg,
            move |now, rng| {
                let mut id = [0u8; 16];
                rng.fill_bytes(&mut id);
                ids.borrow_mut().push(InstanceId(id));
                Owner::new(owner.clone(), namespace(), InstanceId(id), now)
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
                    why: "the run is in its final recovery check".to_owned(),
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

    /// `phase_changed` for each live slot whose phase or epoch moved since it was last seen.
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
        events
    }
}
