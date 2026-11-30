//! The discrete-event scheduler that drives a `StateMachine` against a `StorageModel`.
use crate::faults::{unit, Fault, FaultRates};
use crate::storage_model::{LatencyProfile, StorageModel};
use crate::workload;
use grovefs_core::conformance::TraceEvent;
use grovefs_core::owner::{CloseReason, Input, Output, StateMachine};
use grovefs_core::storage::StorageRequest;
use grovefs_core::types::{ClientTag, Instant, Op, OpId, Outcome, ReqId};
use rand_chacha::rand_core::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub seed: u64,
    pub latency: LatencyProfile,
    pub faults: FaultRates,
    pub clients: u32,
    pub ops: u32,
    pub paths: u32,
    /// Starts a second owner at a random time while the first keeps running. Client
    /// submissions are then spread over the live owners at random.
    pub zombie: bool,
    /// After each step, with this probability, one live owner crashes and a replacement starts.
    pub crash_rate: f64,
    /// Client retries. A submission acked `Unknown` or `NotCommitted`, lost to a crash, or sent
    /// when no owner is live is resubmitted with the same op (same `op_id`, new tag) to a live
    /// owner, at most this many times per `op_id`. 0 disables retries.
    pub max_resubmits: u32,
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
    pub crashes: u32,
    pub resubmits: u32,
    /// Submissions that never got an ack: their owner crashed first, or no owner was live.
    pub lost: Vec<ClientTag>,
}

/// Everything that can happen at a point in simulated time. Every event names the owner slot
/// it is addressed to and the generation that owner had when the event was scheduled; an event
/// whose generation is no longer current is dropped, except that a storage request still has
/// its effect applied (the request was already on the wire when its owner died).
#[derive(Debug)]
enum EventKind {
    /// A client submission. With `any`, or when the addressed owner is gone, it goes to a live
    /// owner chosen at delivery time; with none live, it is lost.
    Submit {
        tag: ClientTag,
        op: Op,
        any: bool,
    },
    Tick,
    StorageDone {
        req: ReqId,
        request: StorageRequest,
        fault: Fault,
        start: Instant,
    },
    /// Starts another owner (the zombie run's second owner). Not tied to any generation.
    StartOwner,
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
    /// The machine emitted `Closed`.
    closed: bool,
    /// Submissions delivered to this machine and not yet acked.
    open: BTreeSet<ClientTag>,
}

/// Builds a machine at the given time, drawing any randomness it needs (such as a fresh
/// instance id) from the simulation's RNG.
type Factory<M> = Box<dyn FnMut(Instant, &mut ChaCha8Rng) -> (M, Vec<Output>)>;

pub struct Sim<M: StateMachine> {
    rng: ChaCha8Rng,
    now: Instant,
    queue: BinaryHeap<Reverse<Queued>>,
    next_seq: u64,
    machines: Vec<Slot<M>>,
    make_machine: Factory<M>,
    max_steps: u64,
    crash_rate: f64,
    max_resubmits: u32,
    storage: StorageModel,
    acks: Vec<(ClientTag, Outcome, Instant)>,
    /// The slot that emitted each entry of `acks`.
    ack_owners: Vec<usize>,
    closed: Vec<CloseReason>,
    steps: u64,
    /// Every submission ever made, by tag.
    submissions: BTreeMap<ClientTag, Op>,
    resubmits_of: BTreeMap<OpId, u32>,
    next_tag: u64,
    dead: Vec<M>,
    crashes: u32,
    resubmits: u32,
    lost: Vec<ClientTag>,
}

/// Client retry delay: uniform in [1 ms, 50 ms).
const RESUBMIT_MIN_US: u64 = 1_000;
const RESUBMIT_SPREAD_US: u64 = 49_000;

impl<M: StateMachine> Sim<M> {
    pub fn new(
        cfg: SimConfig,
        make_machine: impl FnMut(Instant, &mut ChaCha8Rng) -> (M, Vec<Output>) + 'static,
    ) -> Self {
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
            crash_rate: cfg.crash_rate,
            max_resubmits: cfg.max_resubmits,
            storage: StorageModel::new(cfg.latency, cfg.faults),
            acks: Vec::new(),
            ack_owners: Vec::new(),
            closed: Vec::new(),
            steps: 0,
            submissions: BTreeMap::new(),
            resubmits_of: BTreeMap::new(),
            next_tag: 0,
            dead: Vec::new(),
            crashes: 0,
            resubmits: 0,
            lost: Vec::new(),
        };
        let primary = sim.start_owner(Instant(0));
        let last_at = submissions.iter().map(|s| s.at.0).max().unwrap_or(0);
        for s in submissions {
            if cfg.zombie {
                sim.register(s.tag, &s.op);
                sim.schedule(
                    primary,
                    s.at,
                    EventKind::Submit {
                        tag: s.tag,
                        op: s.op,
                        any: true,
                    },
                );
            } else {
                sim.submit(primary, s.at, s.tag, s.op);
            }
        }
        if cfg.zombie {
            // In the first half of the workload, so that it recovers while clients still send.
            let at = sim.rng.next_u64() % (last_at / 2 + 1);
            sim.schedule(primary, Instant(at), EventKind::StartOwner);
        }
        sim
    }

    /// Builds a new machine from the factory in a fresh slot and returns its index. A zombie,
    /// or a restarted owner, is another call to this.
    pub fn start_owner(&mut self, now: Instant) -> usize {
        self.now = self.now.max(now);
        let (machine, initial) = (self.make_machine)(self.now, &mut self.rng);
        let owner = self.machines.len();
        self.machines.push(Slot {
            machine: Some(machine),
            generation: 0,
            closed: false,
            open: BTreeSet::new(),
        });
        self.process_outputs(owner, initial);
        owner
    }

    /// Kills an owner: drops the machine (kept in `dead_machines`) and bumps the generation, so
    /// its pending ticks and the responses to its in-flight requests are discarded. In-flight
    /// puts still take effect. Its unacked submissions are lost, and retried if configured.
    pub fn crash(&mut self, owner: usize, now: Instant) {
        self.now = self.now.max(now);
        let slot = &mut self.machines[owner];
        let Some(machine) = slot.machine.take() else {
            return;
        };
        slot.generation += 1;
        let open = std::mem::take(&mut slot.open);
        self.dead.push(machine);
        self.crashes += 1;
        for tag in open {
            self.lose(tag);
        }
    }

    /// Schedules a client submission to an owner's current generation. If that owner is gone
    /// by then, the submission goes to a live owner instead.
    pub fn submit(&mut self, owner: usize, at: Instant, tag: ClientTag, op: Op) {
        self.register(tag, &op);
        self.schedule(
            owner,
            at,
            EventKind::Submit {
                tag,
                op,
                any: false,
            },
        );
    }

    /// Sets the crash probability for the rest of the run.
    pub fn set_crash_rate(&mut self, rate: f64) {
        self.crash_rate = rate;
    }

    pub fn storage(&self) -> &StorageModel {
        &self.storage
    }

    /// For tests that corrupt the store on purpose.
    pub fn storage_mut(&mut self) -> &mut StorageModel {
        &mut self.storage
    }

    /// The owner's machine, or None once it has crashed.
    pub fn machine(&self, owner: usize) -> Option<&M> {
        self.machines[owner].machine.as_ref()
    }

    /// The number of owner slots ever started.
    pub fn owner_count(&self) -> usize {
        self.machines.len()
    }

    /// The machines dropped by `crash`, in crash order, as they were when they died.
    pub fn dead_machines(&self) -> &[M] {
        &self.dead
    }

    pub fn acks(&self) -> &[(ClientTag, Outcome, Instant)] {
        &self.acks
    }

    /// The owner slot that emitted each ack, parallel to `acks`.
    pub fn ack_owners(&self) -> &[usize] {
        &self.ack_owners
    }

    /// Every submission made, by tag, including resubmissions.
    pub fn submissions(&self) -> &BTreeMap<ClientTag, Op> {
        &self.submissions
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

    /// Steps until the queue is empty or the step cap is reached, crashing owners at
    /// `crash_rate` along the way.
    pub fn run(&mut self) -> SimReport {
        while self.steps < self.max_steps && self.step() {
            // No draw when crashes are off, so crash-free runs keep their random stream.
            if self.crash_rate > 0.0 && unit(&mut self.rng) < self.crash_rate {
                self.crash_and_restart();
            }
        }
        SimReport {
            steps: self.steps,
            acks: self.acks.clone(),
            closed: self.closed.clone(),
            trace_len: self.storage.trace().len(),
            hit_step_cap: !self.queue.is_empty(),
            crashes: self.crashes,
            resubmits: self.resubmits,
            lost: self.lost.clone(),
        }
    }

    fn crash_and_restart(&mut self) {
        let Some(victim) = self.pick_live() else {
            return;
        };
        let now = self.now;
        self.crash(victim, now);
        self.start_owner(now);
    }

    /// Live owners are those not crashed and not closed. Draws from the RNG only when there
    /// is a choice.
    fn pick_live(&mut self) -> Option<usize> {
        let live: Vec<usize> = (0..self.machines.len())
            .filter(|&i| self.is_live(i))
            .collect();
        match live.len() {
            0 => None,
            1 => Some(live[0]),
            n => Some(live[(self.rng.next_u64() % n as u64) as usize]),
        }
    }

    fn is_live(&self, owner: usize) -> bool {
        let slot = &self.machines[owner];
        slot.machine.is_some() && !slot.closed
    }

    fn register(&mut self, tag: ClientTag, op: &Op) {
        self.submissions.insert(tag, op.clone());
        self.next_tag = self.next_tag.max(tag.0 + 1);
    }

    fn lose(&mut self, tag: ClientTag) {
        self.lost.push(tag);
        self.resubmit(tag);
    }

    /// The client retries `tag`'s op under a new tag, if retries are on and not used up.
    fn resubmit(&mut self, tag: ClientTag) {
        if self.max_resubmits == 0 {
            return;
        }
        let op = self.submissions[&tag].clone();
        let used = self.resubmits_of.entry(op.op_id).or_insert(0);
        if *used >= self.max_resubmits {
            return;
        }
        *used += 1;
        self.resubmits += 1;
        let tag = ClientTag(self.next_tag);
        let delay = RESUBMIT_MIN_US + self.rng.next_u64() % RESUBMIT_SPREAD_US;
        let at = Instant(self.now.0 + delay);
        self.register(tag, &op);
        self.schedule(0, at, EventKind::Submit { tag, op, any: true });
    }

    fn dispatch(&mut self, ev: Queued) {
        let now = self.now;
        let Queued {
            owner,
            generation,
            kind,
            ..
        } = ev;
        let current = |sim: &Self| sim.machines[owner].generation == generation;
        // The storage effect happens whether or not the requester is still alive.
        let (owner, input) = match kind {
            EventKind::StorageDone {
                req,
                request,
                fault,
                start,
            } => {
                let resp = self.storage.complete(request, fault, start, now);
                if !current(self) {
                    return;
                }
                (owner, Input::Storage { req, resp })
            }
            EventKind::Tick => {
                if !current(self) {
                    return;
                }
                (owner, Input::Tick)
            }
            EventKind::StartOwner => {
                self.start_owner(now);
                return;
            }
            EventKind::Submit { tag, op, any } => {
                let target = if !any && current(self) && self.machines[owner].machine.is_some() {
                    Some(owner)
                } else {
                    self.pick_live()
                };
                let Some(target) = target else {
                    self.lose(tag);
                    return;
                };
                self.machines[target].open.insert(tag);
                (target, Input::Submit { op, tag })
            }
        };
        let Some(machine) = self.machines[owner].machine.as_mut() else {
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
                Output::Ack { tag, outcome } => {
                    self.machines[owner].open.remove(&tag);
                    let retry = matches!(outcome, Outcome::Unknown | Outcome::NotCommitted);
                    self.acks.push((tag, outcome, self.now));
                    self.ack_owners.push(owner);
                    if retry {
                        self.resubmit(tag);
                    }
                }
                Output::Closed { reason } => {
                    self.machines[owner].closed = true;
                    self.closed.push(reason);
                }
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
