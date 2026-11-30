//! The discrete-event scheduler that drives a `StateMachine` against a `StorageModel`.
use crate::faults::{Fault, FaultRates};
use crate::storage_model::{LatencyProfile, StorageModel};
use crate::workload;
use grovefs_core::conformance::TraceEvent;
use grovefs_core::owner::{CloseReason, Input, Output, StateMachine};
use grovefs_core::storage::StorageRequest;
use grovefs_core::types::{ClientTag, Instant, Op, Outcome, ReqId};
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub seed: u64,
    pub latency: LatencyProfile,
    pub faults: FaultRates,
    pub clients: u32,
    pub ops: u32,
    pub paths: u32,
    /// Reserved for Task 14: run a second, stale owner. Ignored for now.
    pub zombie: bool,
    /// Reserved for Task 14: probability of a crash per step. Ignored for now.
    pub crash_rate: f64,
    /// `run` stops after this many steps and sets `SimReport::hit_step_cap`.
    pub max_steps: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SimReport {
    pub steps: u64,
    pub acks: Vec<(ClientTag, Outcome, Instant)>,
    pub closed: Vec<CloseReason>,
    pub trace_len: usize,
    pub hit_step_cap: bool,
}

/// Everything that can happen at a point in simulated time. Every event names the owner slot
/// it is addressed to and the generation that owner had when the event was scheduled; an event
/// whose generation is no longer current is dropped, except that a storage request still has
/// its effect applied (the request was already on the wire when its owner died).
#[derive(Debug)]
enum EventKind {
    /// A client submission. Addressed like any other event, so one aimed at a generation that
    /// has since crashed is dropped; Task 14 decides whether clients retry.
    Submit {
        tag: ClientTag,
        op: Op,
    },
    Tick,
    StorageDone {
        req: ReqId,
        request: StorageRequest,
        fault: Fault,
        start: Instant,
    },
}

struct Queued {
    time: Instant,
    seq: u64,
    owner: usize,
    generation: u32,
    kind: EventKind,
}

impl PartialEq for Queued {
    fn eq(&self, other: &Self) -> bool {
        (self.time, self.seq) == (other.time, other.seq)
    }
}
impl Eq for Queued {}
impl PartialOrd for Queued {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Queued {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.time, self.seq).cmp(&(other.time, other.seq))
    }
}

/// One owner's place in the simulation. `ReqId`s are only meaningful within a slot.
struct Slot<M> {
    machine: Option<M>,
    generation: u32,
}

type Factory<M> = Box<dyn FnMut(Instant) -> (M, Vec<Output>)>;

pub struct Sim<M: StateMachine> {
    rng: ChaCha8Rng,
    now: Instant,
    queue: BinaryHeap<Reverse<Queued>>,
    next_seq: u64,
    machines: Vec<Slot<M>>,
    make_machine: Factory<M>,
    max_steps: u64,
    storage: StorageModel,
    acks: Vec<(ClientTag, Outcome, Instant)>,
    closed: Vec<CloseReason>,
    steps: u64,
}

impl<M: StateMachine> Sim<M> {
    pub fn new(
        cfg: SimConfig,
        make_machine: impl FnMut(Instant) -> (M, Vec<Output>) + 'static,
    ) -> Self {
        debug_assert!(
            !cfg.zombie && cfg.crash_rate == 0.0,
            "zombie and crash_rate are not implemented until Task 14"
        );
        let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let submissions = workload::generate(&cfg, &mut rng);
        let mut sim = Sim {
            rng,
            now: Instant(0),
            queue: BinaryHeap::new(),
            next_seq: 0,
            machines: Vec::new(),
            make_machine: Box::new(make_machine),
            max_steps: cfg.max_steps,
            storage: StorageModel::new(cfg.latency, cfg.faults),
            acks: Vec::new(),
            closed: Vec::new(),
            steps: 0,
        };
        let primary = sim.start_owner(Instant(0));
        for s in submissions {
            sim.submit(primary, s.at, s.tag, s.op);
        }
        sim
    }

    /// Builds a new machine from the factory in a fresh slot and returns its index. A zombie,
    /// or a restarted owner, is another call to this.
    pub fn start_owner(&mut self, now: Instant) -> usize {
        self.now = self.now.max(now);
        let (machine, initial) = (self.make_machine)(self.now);
        let owner = self.machines.len();
        self.machines.push(Slot {
            machine: Some(machine),
            generation: 0,
        });
        self.process_outputs(owner, initial);
        owner
    }

    /// Kills an owner: drops the machine and bumps the generation, so its pending ticks and
    /// the responses to its in-flight requests are discarded. In-flight puts still take effect.
    pub fn crash(&mut self, owner: usize, now: Instant) {
        self.now = self.now.max(now);
        let slot = &mut self.machines[owner];
        slot.machine = None;
        slot.generation += 1;
    }

    /// Schedules a client submission to an owner's current generation.
    pub fn submit(&mut self, owner: usize, at: Instant, tag: ClientTag, op: Op) {
        self.schedule(owner, at, EventKind::Submit { tag, op });
    }

    pub fn storage(&self) -> &StorageModel {
        &self.storage
    }

    /// The owner's machine, or None once it has crashed.
    pub fn machine(&self, owner: usize) -> Option<&M> {
        self.machines[owner].machine.as_ref()
    }

    pub fn acks(&self) -> &[(ClientTag, Outcome, Instant)] {
        &self.acks
    }

    pub fn trace(&self) -> &[TraceEvent] {
        self.storage.trace()
    }

    pub fn now(&self) -> Instant {
        self.now
    }

    /// Processes the earliest event. Returns false when the queue is empty.
    pub fn step(&mut self) -> bool {
        let Some(Reverse(ev)) = self.queue.pop() else {
            return false;
        };
        self.now = self.now.max(ev.time);
        self.steps += 1;
        self.dispatch(ev);
        true
    }

    pub fn run(&mut self) -> SimReport {
        while self.steps < self.max_steps && self.step() {}
        SimReport {
            steps: self.steps,
            acks: self.acks.clone(),
            closed: self.closed.clone(),
            trace_len: self.storage.trace().len(),
            hit_step_cap: !self.queue.is_empty(),
        }
    }

    fn dispatch(&mut self, ev: Queued) {
        let now = self.now;
        let Queued {
            owner,
            generation,
            kind,
            ..
        } = ev;
        // The storage effect happens whether or not the requester is still alive.
        let input = match kind {
            EventKind::StorageDone {
                req,
                request,
                fault,
                start,
            } => {
                let resp = self.storage.complete(request, fault, start, now);
                Input::Storage { req, resp }
            }
            EventKind::Submit { tag, op } => Input::Submit { op, tag },
            EventKind::Tick => Input::Tick,
        };
        let slot = &mut self.machines[owner];
        if slot.generation != generation {
            return;
        }
        let Some(machine) = slot.machine.as_mut() else {
            return;
        };
        machine.handle(input, now);
        let mut outs = Vec::new();
        while let Some(out) = machine.poll() {
            outs.push(out);
        }
        self.process_outputs(owner, outs);
    }

    fn process_outputs(&mut self, owner: usize, outputs: Vec<Output>) {
        for out in outputs {
            match out {
                Output::Storage { req, request } => {
                    let issued = self.storage.issue(&mut self.rng, &request);
                    let at = Instant(self.now.0 + issued.latency_us);
                    self.schedule(
                        owner,
                        at,
                        EventKind::StorageDone {
                            req,
                            request,
                            fault: issued.fault,
                            start: self.now,
                        },
                    );
                }
                Output::Ack { tag, outcome } => self.acks.push((tag, outcome, self.now)),
                Output::Closed { reason } => self.closed.push(reason),
                Output::WakeAt(t) => self.schedule(owner, t.max(self.now), EventKind::Tick),
            }
        }
    }

    fn schedule(&mut self, owner: usize, time: Instant, kind: EventKind) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let generation = self.machines[owner].generation;
        self.queue.push(Reverse(Queued {
            time,
            seq,
            owner,
            generation,
            kind,
        }));
    }
}
