//! The steppable view of a simulation: a [`Run`] and the events it emits, as the page
//! consumes them.
pub mod event;
pub mod snapshot;

pub use event::{
    AckOutcome, CheckPoint, Event, FaultName, KeyClass, QuiesceReason, ReplyResult, ReqOp,
    StartCause, Step, SCHEMA_VERSION,
};
pub use snapshot::{OverrideState, OverrideStatus};

use crate::invariants::LogChecker;
use crate::real::{check_parts, namespace, RealRun};
use crate::scenario::Scenario;
use crate::scheduler::{Sim, SimReport};
use cambiumdb_core::owner::Owner;
use cambiumdb_core::types::{InstanceId, Instant};
use rand_chacha::rand_core::RngCore;
use std::cell::RefCell;
use std::rc::Rc;

/// Where a [`Run`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// Each step is one `advance()`. The step where it returns false quiesces the run and
    /// starts the final owner.
    Main,
    /// The final owner recovers on the finished log. The step where `advance()` returns false
    /// builds the report and runs the end check.
    Final,
    /// `step()` returns `None`.
    Finished,
}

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
        // `Override` has no variants yet.
        if let Some(o) = overrides.into_iter().next() {
            match o {}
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
        RealRun {
            report: self.report.expect("a finished run has its report"),
            sim: self.sim,
            instances,
            final_owner: self.final_owner,
            final_start: self.final_start,
            overrides: Vec::new(),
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
