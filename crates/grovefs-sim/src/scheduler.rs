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
}

#[derive(Debug, Clone, PartialEq)]
pub struct SimReport {
    pub steps: u64,
    pub acks: Vec<(ClientTag, Outcome, Instant)>,
    pub closed: Vec<CloseReason>,
    pub trace_len: usize,
}

/// Everything that can happen at a point in simulated time. Task 14 adds crash and zombie
/// variants here and a branch in `Sim::dispatch`; nothing else in the scheduler changes.
#[derive(Debug)]
enum EventKind {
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

pub struct Sim<M: StateMachine> {
    rng: ChaCha8Rng,
    now: Instant,
    queue: BinaryHeap<Reverse<Queued>>,
    next_seq: u64,
    machine: M,
    storage: StorageModel,
    acks: Vec<(ClientTag, Outcome, Instant)>,
    closed: Vec<CloseReason>,
    steps: u64,
}

impl<M: StateMachine> Sim<M> {
    pub fn new(cfg: SimConfig, mut make_machine: impl FnMut(Instant) -> (M, Vec<Output>)) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let submissions = workload::generate(&cfg, &mut rng);
        let start = Instant(0);
        let (machine, initial) = make_machine(start);
        let mut sim = Sim {
            rng,
            now: start,
            queue: BinaryHeap::new(),
            next_seq: 0,
            machine,
            storage: StorageModel::new(cfg.latency, cfg.faults),
            acks: Vec::new(),
            closed: Vec::new(),
            steps: 0,
        };
        for s in submissions {
            sim.schedule(
                s.at,
                EventKind::Submit {
                    tag: s.tag,
                    op: s.op,
                },
            );
        }
        sim.process_outputs(initial);
        sim
    }

    pub fn storage(&self) -> &StorageModel {
        &self.storage
    }

    pub fn machine(&self) -> &M {
        &self.machine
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
        self.dispatch(ev.kind);
        true
    }

    pub fn run(&mut self) -> SimReport {
        while self.step() {}
        SimReport {
            steps: self.steps,
            acks: self.acks.clone(),
            closed: self.closed.clone(),
            trace_len: self.storage.trace().len(),
        }
    }

    fn dispatch(&mut self, kind: EventKind) {
        let now = self.now;
        match kind {
            EventKind::Submit { tag, op } => self.machine.handle(Input::Submit { op, tag }, now),
            EventKind::Tick => self.machine.handle(Input::Tick, now),
            EventKind::StorageDone {
                req,
                request,
                fault,
                start,
            } => {
                let resp = self.storage.complete(request, fault, start, now);
                self.machine.handle(Input::Storage { req, resp }, now);
            }
        }
        self.drain_machine();
    }

    fn drain_machine(&mut self) {
        while let Some(out) = self.machine.poll() {
            self.process_outputs(vec![out]);
        }
    }

    fn process_outputs(&mut self, outputs: Vec<Output>) {
        for out in outputs {
            match out {
                Output::Storage { req, request } => {
                    let issued = self.storage.issue(&mut self.rng, &request);
                    let at = Instant(self.now.0 + issued.latency_us);
                    self.schedule(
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
                Output::WakeAt(t) => self.schedule(t.max(self.now), EventKind::Tick),
            }
        }
    }

    fn schedule(&mut self, time: Instant, kind: EventKind) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.queue.push(Reverse(Queued { time, seq, kind }));
    }
}
