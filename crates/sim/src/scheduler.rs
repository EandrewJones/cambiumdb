//! The discrete-event scheduler that drives a `StateMachine` against a `StorageModel`.
use crate::faults::{clock_ms, skew_ms, unit, Clock, Fault, FaultRates};
use crate::invariants::InvariantViolation;
use crate::scenario::{ForcedFault, RequestMatch};
use crate::stepping::event::hex;
use crate::stepping::{
    AckOutcome, CheckPoint, Event, FaultName, KeyClass, OverrideState, OverrideStatus, ReplyResult,
    ReqOp, StartCause,
};
use crate::storage_model::{classify, FaultCounts, Issued, LatencyProfile, StorageModel};
use crate::workload;
use bytes::Bytes;
use cambiumdb_core::compactor::{Compactor, CompactorConfig, CompactorInput, CompactorOutput};
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::owner::{CloseReason, Input, Notice, Output, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{ClientTag, Instant, Op, OpId, Outcome, ReqId};
use rand_chacha::rand_core::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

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
    /// After each step, with this probability, one live owner with nothing in flight and no
    /// open submissions is paused (frozen) for 5-60 s while a replacement starts; when it
    /// resumes, clients send it traffic (old and fresh ops), so it acts as a zombie on a stale
    /// view and must be fenced when it writes.
    pub pause_rate: f64,
    /// Client retries. A submission acked `Unknown` or `NotCommitted`, lost to a crash, or sent
    /// when no owner is live is resubmitted with the same op (same `op_id`, new tag) to a live
    /// owner, at most this many times per `op_id`. 0 disables retries. A malformed op (one
    /// that fails `Op::validate`) is never retried.
    pub max_resubmits: u32,
    /// `run` stops after this many steps and sets `SimReport::hit_step_cap`.
    pub max_steps: u64,
    /// The compactors that follow the owners' notices and write checkpoints.
    pub compactors: CompactorSetup,
    /// Once the run is quiet (see [`Sim::advance`]) for the first time, it stays idle this much
    /// longer before it stops, firing only the compactors' timers. 0 stops at once.
    pub idle_tail_us: u64,
}

/// The compactors of a run: actors beside the owners, sharing a modelled worker pool.
///
/// - **The pool** has one worker. `WantGrant` requests queue FIFO and a compactor re-queues
///   behind the others after each grant, so compactors are served round-robin. After each
///   `Released`, the least recently granted compactors with a resident index are sent `Evict`
///   until the resident total is within `memory_bytes`; with a budget of 0, the compactor that
///   released is always sent `Evict`.
/// - **Notices.** Each owner's `Output::Committed` goes, with its bytes, to every live
///   compactor after a short delay, or is lost at the run's `notice_loss` rate.
/// - **Crashes.** At the run's `crash_rate` per step, a live compactor crashes (its requests
///   in flight still take effect) and a replacement starts.
#[derive(Debug, Clone, Copy)]
pub struct CompactorSetup {
    /// How many run at once; 0 runs none. All serve the run's one namespace, so two race.
    pub count: u32,
    pub config: CompactorConfig,
    /// The pool's budget for resident indexes (the engine's `compactor_memory_bytes`).
    pub memory_bytes: u64,
}

impl CompactorSetup {
    /// No compactors.
    pub fn none() -> CompactorSetup {
        CompactorSetup {
            count: 0,
            config: CompactorConfig::default(),
            memory_bytes: 0,
        }
    }
}

/// Who issued a storage request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Actor {
    /// Owner slot `n`.
    Owner(usize),
    /// Compactor slot `n`.
    Compactor(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SimReport {
    pub steps: u64,
    pub acks: Vec<(ClientTag, Outcome, Instant)>,
    pub closed: Vec<CloseReason>,
    /// Every notice, with the owner slot that emitted it, in emission order.
    pub notices: Vec<(usize, Notice)>,
    pub trace_len: usize,
    /// The faults the storage model injected over the whole run.
    pub fault_counts: FaultCounts,
    pub hit_step_cap: bool,
    pub crashes: u32,
    pub pauses: u32,
    pub resubmits: u32,
    /// Submissions that never got an ack: their owner crashed first, or no owner was live.
    pub lost: Vec<ClientTag>,
    /// The first violation the per-step monitor reported, if any. The run stops there.
    pub violation: Option<InvariantViolation>,
    /// Every compactor notice, with the compactor slot that emitted it, in emission order.
    pub compactor_notices: Vec<(usize, Notice)>,
    /// Why each compactor that closed did so.
    pub compactor_closed: Vec<CloseReason>,
    pub compactor_crashes: u32,
    /// Owner notices to compactors that the `notice_loss` fault dropped.
    pub notices_lost: u32,
    /// When the idle tail (`SimConfig::idle_tail_us`) began, if the run had one.
    pub idle_from: Option<Instant>,
}

/// Checks run as the simulation goes, after the step that caused each event.
pub trait Monitor {
    /// A client is about to submit `op` (also for each resubmission).
    fn on_submit(&mut self, op: &Op) -> Result<(), InvariantViolation>;
    /// A put issued at `issued` created `key` in `storage`, which already holds it, at `now`.
    fn on_landed(
        &mut self,
        key: &Key,
        storage: &StorageModel,
        issued: Instant,
        now: Instant,
    ) -> Result<(), InvariantViolation>;
    /// An owner acked a submission of `op`. `frozen_cutoff_ms` is that owner's expiry cutoff
    /// (`StateMachine::frozen_cutoff_ms`) at the ack.
    fn on_ack(
        &mut self,
        op: &Op,
        outcome: &Outcome,
        frozen_cutoff_ms: u64,
    ) -> Result<(), InvariantViolation>;
}

/// Everything that can happen at a point in simulated time. Every event names the owner slot
/// it is addressed to and the generation that owner had when the event was scheduled; an event
/// whose generation is no longer current is dropped, except that a storage request still has
/// its effect applied (the request was already on the wire when its owner died).
#[derive(Debug)]
enum EventKind {
    /// A client submission. With `any`, or when the addressed owner is not live (crashed,
    /// closed or paused), it goes to a live owner chosen at delivery time; with none live, it
    /// is lost.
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
        /// The scenario index of the override that set `fault`, if one did.
        forced: Option<usize>,
    },
    /// An input held back while its owner was paused, delivered when it resumes.
    Deliver(Input),
    /// Starts another owner (the zombie run's second owner). Not tied to any generation.
    StartOwner,
    /// Ends the addressed owner's pause and sends it traffic.
    Resume,
    /// A compactor's storage request completes. As for an owner, the effect happens even if
    /// the compactor crashed since.
    CompactorStorageDone {
        compactor: usize,
        req: ReqId,
        request: StorageRequest,
        fault: Fault,
        start: Instant,
        forced: Option<usize>,
    },
    CompactorTick {
        compactor: usize,
    },
    /// A notice, grant or eviction for a compactor; dropped if it crashed first.
    ToCompactor {
        compactor: usize,
        input: CompactorInput,
    },
}

impl EventKind {
    /// A compactor's timer: the only kind of event an idle, caught-up run still queues.
    fn is_compactor_tick(&self) -> bool {
        matches!(self, EventKind::CompactorTick { .. })
    }

    fn is_for_compactor(&self) -> bool {
        matches!(
            self,
            EventKind::CompactorStorageDone { .. }
                | EventKind::CompactorTick { .. }
                | EventKind::ToCompactor { .. }
        )
    }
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
    /// Storage requests issued and not yet completed.
    inflight: u32,
    /// Frozen until then: inputs addressed to it are held back.
    paused_until: Option<Instant>,
}

/// One compactor's place in the simulation. A crashed compactor's slot keeps no machine; its
/// replacement gets a new slot.
struct CompactorSlot {
    machine: Option<Compactor>,
    closed: bool,
    /// Storage requests issued and not yet completed, stale ones included.
    inflight: u32,
}

/// A compactor slot's bookkeeping, as [`Sim::compactor_view`] reports it.
pub(crate) struct CompactorSlotView {
    pub closed: bool,
    pub inflight: u32,
    pub live_machine: bool,
    /// It holds the pool's worker.
    pub granted: bool,
    /// The resident bytes it last reported to the pool (0 once evicted).
    pub resident_bytes: u64,
}

/// The compactor pool: one worker, FIFO grants, an LRU budget for resident indexes.
#[derive(Default)]
struct Pool {
    waiting: VecDeque<usize>,
    holder: Option<usize>,
    /// Resident bytes by compactor, as last reported by `Released`.
    resident: BTreeMap<usize, u64>,
    /// The grant number each compactor last received, for LRU eviction.
    granted_at: BTreeMap<usize, u64>,
    grants: u64,
    memory_bytes: u64,
}

impl Pool {
    fn want(&mut self, c: usize) {
        if self.holder != Some(c) && !self.waiting.contains(&c) {
            self.waiting.push_back(c);
        }
    }

    /// `c` handed its grant back with `resident_bytes` kept. Returns the compactors to evict,
    /// least recently granted first.
    fn release(&mut self, c: usize, resident_bytes: u64) -> Vec<usize> {
        if self.holder == Some(c) {
            self.holder = None;
        }
        self.resident.insert(c, resident_bytes);
        // A budget of 0 is pure transient: drop every index, even one that estimates 0 bytes
        // (an empty namespace's), which the loop below would keep.
        if self.memory_bytes == 0 {
            self.resident.insert(c, 0);
            return vec![c];
        }
        let mut evict = Vec::new();
        let mut total: u64 = self.resident.values().sum();
        while total > self.memory_bytes {
            let Some(&victim) = self
                .resident
                .iter()
                .filter(|(_, b)| **b > 0)
                .map(|(c, _)| c)
                .min_by_key(|c| self.granted_at.get(c).copied().unwrap_or(0))
            else {
                break;
            };
            total -= self.resident.insert(victim, 0).unwrap_or(0);
            evict.push(victim);
        }
        evict
    }

    /// `c` crashed or closed: it holds and wants nothing.
    fn forget(&mut self, c: usize) {
        self.waiting.retain(|w| *w != c);
        if self.holder == Some(c) {
            self.holder = None;
        }
        self.resident.remove(&c);
    }

    /// Hands the free worker to the next waiting compactor `live` accepts.
    fn next_grant(&mut self, live: impl Fn(usize) -> bool) -> Option<usize> {
        if self.holder.is_some() {
            return None;
        }
        while let Some(c) = self.waiting.pop_front() {
            if live(c) {
                self.holder = Some(c);
                self.grants += 1;
                self.granted_at.insert(c, self.grants);
                return Some(c);
            }
        }
        None
    }
}

/// One slot's bookkeeping, as [`Sim::slot_view`] reports it.
pub(crate) struct SlotView {
    pub closed: bool,
    /// Submissions delivered and not yet acked.
    pub open: usize,
    /// Storage requests issued and not yet completed, stale ones included: `dispatch`
    /// decrements it on every `StorageDone`.
    pub inflight: u32,
    pub paused_until: Option<Instant>,
    /// False once the slot crashed.
    pub live_machine: bool,
}

/// A storage request in the queue, as [`Sim::pending_requests`] reports it.
pub(crate) struct PendingRequest<'a> {
    pub owner: usize,
    pub req: u64,
    pub request: &'a StorageRequest,
    pub issued: Instant,
    pub due: Instant,
    /// Its owner crashed since it was issued.
    pub stale: bool,
    pub fault: Fault,
    pub forced: bool,
}

/// A scenario's forced fault for one storage request, and where it stands.
struct RequestOverride {
    /// Its position in the scenario's override list.
    index: usize,
    matcher: RequestMatch,
    force: ForcedFault,
    state: OverrideState,
    /// Matched by a forced `corrupt_checkpoint` put still in flight: it no longer matches
    /// anything, and its state is decided when the put completes.
    awaiting: bool,
}

/// Builds a machine at the given time, drawing any randomness it needs (such as a fresh
/// instance id) from the simulation's RNG.
type Factory<M> = Box<dyn FnMut(Instant, &mut ChaCha8Rng) -> (M, Vec<Output>)>;

pub struct Sim<M: StateMachine<Input = Input, Output = Output>> {
    rng: ChaCha8Rng,
    now: Instant,
    queue: BinaryHeap<Reverse<Queued>>,
    next_seq: u64,
    machines: Vec<Slot<M>>,
    make_machine: Factory<M>,
    max_steps: u64,
    crash_rate: f64,
    pause_rate: f64,
    max_resubmits: u32,
    /// The seed and skew bound that fix every owner's clock; see [`Sim::wall_ms`].
    seed: u64,
    clock_skew_ms: u64,
    /// The client index behind each `Op::origin` the workload uses.
    client_of_origin: BTreeMap<String, u32>,
    storage: StorageModel,
    acks: Vec<(ClientTag, Outcome, Instant)>,
    /// The slot that emitted each entry of `acks`.
    ack_owners: Vec<usize>,
    closed: Vec<CloseReason>,
    notices: Vec<(usize, Notice)>,
    steps: u64,
    /// Every submission ever made, by tag.
    submissions: BTreeMap<ClientTag, Op>,
    resubmits_of: BTreeMap<OpId, u32>,
    next_tag: u64,
    dead: Vec<M>,
    crashes: u32,
    pauses: u32,
    resubmits: u32,
    lost: Vec<ClientTag>,
    monitor: Option<Box<dyn Monitor>>,
    violation: Option<InvariantViolation>,
    /// Tags made by a client retry or by a resumed owner's traffic, for `Submitted::resubmit`.
    resubmit_tags: BTreeSet<ClientTag>,
    recording: bool,
    events: Vec<Event>,
    /// The scenario's request overrides, in list order.
    request_overrides: Vec<RequestOverride>,
    /// Requests issued so far by `(owner slot, class, op)`, and by `(class, op)` over every
    /// owner and compactor. Counted only when there are request overrides.
    issued_by_slot: BTreeMap<(usize, KeyClass, ReqOp), u32>,
    issued_all: BTreeMap<(KeyClass, ReqOp), u32>,
    /// Who issued each storage trace event, parallel to the trace.
    trace_actors: Vec<Actor>,
    compactor_setup: CompactorSetup,
    compactors: Vec<CompactorSlot>,
    dead_compactors: Vec<Compactor>,
    pool: Pool,
    compactor_notices: Vec<(usize, Notice)>,
    compactor_closed: Vec<CloseReason>,
    compactor_crashes: u32,
    notice_loss: f64,
    notices_lost: u32,
    /// Queued events other than compactor ticks.
    busy_events: usize,
    idle_tail_us: u64,
    idle_from: Option<Instant>,
    idle_until: Option<Instant>,
}

/// Client retry delay: uniform in [1 ms, 50 ms).
const RESUBMIT_MIN_US: u64 = 1_000;
const RESUBMIT_SPREAD_US: u64 = 49_000;
/// A pause lasts uniformly 5-60 s.
const PAUSE_MIN_US: u64 = 5_000_000;
const PAUSE_SPREAD_US: u64 = 55_000_000;
/// A run that starts more owner slots than this, or queues more events, is a runaway (a
/// feedback loop of owners, or of timers): it fails invariant 9 at once instead of using memory
/// until the process dies. Far above any run the sweeps make.
const MAX_OWNER_SLOTS: usize = 400;
const MAX_QUEUED_EVENTS: usize = 200_000;
/// A resumed owner is sent this many ops, 1 ms apart.
const RESUME_TRAFFIC: u64 = 8;
/// An owner's notice reaches a compactor uniformly 0.1-1.1 ms after the segment landed (they
/// share a process, but not a thread).
const NOTICE_MIN_US: u64 = 100;
const NOTICE_SPREAD_US: u64 = 1_000;

impl<M: StateMachine<Input = Input, Output = Output>> Sim<M> {
    pub fn new(
        cfg: SimConfig,
        make_machine: impl FnMut(Instant, &mut ChaCha8Rng) -> (M, Vec<Output>) + 'static,
    ) -> Self {
        Self::with_monitor(cfg, make_machine, None)
    }

    /// As `new`, with a monitor that sees every submission, landed object and ack as it
    /// happens. It is installed before the workload is scheduled, so it sees every op.
    pub fn with_monitor(
        cfg: SimConfig,
        make_machine: impl FnMut(Instant, &mut ChaCha8Rng) -> (M, Vec<Output>) + 'static,
        monitor: Option<Box<dyn Monitor>>,
    ) -> Self {
        Self::build(cfg, make_machine, monitor, false, Vec::new())
    }

    /// As `with_monitor`; with `recording`, the construction itself (the first owner and its
    /// first requests) is recorded too, which `set_recording` after the fact cannot do. The
    /// request overrides are in place before the first owner issues anything.
    pub(crate) fn build(
        cfg: SimConfig,
        make_machine: impl FnMut(Instant, &mut ChaCha8Rng) -> (M, Vec<Output>) + 'static,
        monitor: Option<Box<dyn Monitor>>,
        recording: bool,
        request_overrides: Vec<(usize, RequestMatch, ForcedFault)>,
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
            pause_rate: cfg.pause_rate,
            max_resubmits: cfg.max_resubmits,
            seed: cfg.seed,
            clock_skew_ms: cfg.faults.clock_skew_ms,
            client_of_origin: (0..cfg.clients.max(1))
                .map(|c| (format!("client-{c}"), c))
                .collect(),
            storage: StorageModel::new(cfg.latency, cfg.faults),
            acks: Vec::new(),
            ack_owners: Vec::new(),
            closed: Vec::new(),
            notices: Vec::new(),
            steps: 0,
            submissions: BTreeMap::new(),
            resubmits_of: BTreeMap::new(),
            next_tag: 0,
            dead: Vec::new(),
            crashes: 0,
            pauses: 0,
            resubmits: 0,
            lost: Vec::new(),
            monitor,
            violation: None,
            resubmit_tags: BTreeSet::new(),
            recording,
            events: Vec::new(),
            request_overrides: Vec::new(),
            issued_by_slot: BTreeMap::new(),
            issued_all: BTreeMap::new(),
            trace_actors: Vec::new(),
            compactor_setup: cfg.compactors,
            compactors: Vec::new(),
            dead_compactors: Vec::new(),
            pool: Pool {
                memory_bytes: cfg.compactors.memory_bytes,
                ..Pool::default()
            },
            compactor_notices: Vec::new(),
            compactor_closed: Vec::new(),
            compactor_crashes: 0,
            notice_loss: cfg.faults.notice_loss,
            notices_lost: 0,
            busy_events: 0,
            idle_tail_us: cfg.idle_tail_us,
            idle_from: None,
            idle_until: None,
        };
        sim.request_overrides = request_overrides
            .into_iter()
            .map(|(index, matcher, force)| RequestOverride {
                index,
                matcher,
                force,
                state: OverrideState::Pending,
                awaiting: false,
            })
            .collect();
        let primary = sim.start_owner_as(Instant(0), StartCause::Initial);
        for _ in 0..cfg.compactors.count {
            sim.start_compactor(StartCause::Initial);
        }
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
        self.start_owner_as(now, StartCause::Restart)
    }

    pub(crate) fn start_owner_as(&mut self, now: Instant, cause: StartCause) -> usize {
        self.now = self.now.max(now);
        let (machine, initial) = (self.make_machine)(self.now, &mut self.rng);
        let owner = self.machines.len();
        self.machines.push(Slot {
            machine: Some(machine),
            generation: 0,
            closed: false,
            open: BTreeSet::new(),
            inflight: 0,
            paused_until: None,
        });
        self.emit(|| Event::OwnerStarted { owner, cause });
        self.process_outputs(owner, initial);
        owner
    }

    /// Kills an owner: drops the machine (kept in `dead_machines`) and bumps the generation, so
    /// its pending ticks and the responses to its in-flight requests are discarded. In-flight
    /// puts still take effect. Its unacked submissions are lost, and retried if configured.
    pub fn crash(&mut self, owner: usize, now: Instant) {
        self.crash_as(owner, now, false);
    }

    /// `crash`, recorded as forced by a scenario or not.
    fn crash_as(&mut self, owner: usize, now: Instant, forced: bool) {
        self.now = self.now.max(now);
        let slot = &mut self.machines[owner];
        let Some(machine) = slot.machine.take() else {
            return;
        };
        slot.generation += 1;
        let open = std::mem::take(&mut slot.open);
        self.dead.push(machine);
        self.crashes += 1;
        self.emit(|| Event::Crashed { owner, forced });
        for tag in open {
            self.lose(tag);
        }
    }

    /// Schedules a client submission to an owner's current generation. If that owner is not
    /// live by then, the submission goes to a live owner instead.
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

    /// Sets the pause probability for the rest of the run.
    pub fn set_pause_rate(&mut self, rate: f64) {
        self.pause_rate = rate;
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

    /// The number of compactor slots ever started.
    pub fn compactor_count(&self) -> usize {
        self.compactors.len()
    }

    /// Compactor slot `c`'s machine, or None once it has crashed.
    pub fn compactor(&self, c: usize) -> Option<&Compactor> {
        self.compactors[c].machine.as_ref()
    }

    /// The compactors dropped by a crash, in crash order, as they were when they died.
    pub fn dead_compactors(&self) -> &[Compactor] {
        &self.dead_compactors
    }

    /// Who issued each event of [`Sim::trace`], parallel to it.
    pub fn trace_actors(&self) -> &[Actor] {
        &self.trace_actors
    }

    /// How compactor slot `c` stands. Panics on a slot that was never started.
    pub(crate) fn compactor_view(&self, c: usize) -> CompactorSlotView {
        let s = &self.compactors[c];
        CompactorSlotView {
            closed: s.closed,
            inflight: s.inflight,
            live_machine: s.machine.is_some(),
            granted: self.pool.holder == Some(c),
            resident_bytes: self.pool.resident.get(&c).copied().unwrap_or(0),
        }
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

    /// Scheduler steps taken so far.
    pub(crate) fn steps(&self) -> u64 {
        self.steps
    }

    /// True when the run is quiet (see [`Sim::advance`]).
    pub(crate) fn is_drained(&self) -> bool {
        self.quiet()
    }

    /// Nothing is left to happen but idle compactors' timers: no request in flight, no owner
    /// input or timer queued, the pool idle, and every live compactor idle and aware of the
    /// whole log. Without compactors, the queue is empty.
    fn quiet(&self) -> bool {
        if self.busy_events > 0 || self.pool.holder.is_some() || !self.pool.waiting.is_empty() {
            return false;
        }
        let live = || {
            self.compactors
                .iter()
                .filter(|s| !s.closed)
                .filter_map(|s| s.machine.as_ref())
        };
        if live().next().is_none() {
            return true;
        }
        let last = self.storage.last_log_slot(&crate::real::namespace());
        live().all(|m| m.phase_name() == "idle" && m.known_tail().0 >= last)
    }

    /// The time of the earliest queued event.
    fn next_time(&self) -> Option<Instant> {
        self.queue.peek().map(|Reverse(q)| q.time)
    }

    /// The first violation the monitor reported, if any.
    pub(crate) fn violation(&self) -> Option<&InvariantViolation> {
        self.violation.as_ref()
    }

    /// How slot `owner` stands. Panics on a slot that was never started.
    pub(crate) fn slot_view(&self, owner: usize) -> SlotView {
        let s = &self.machines[owner];
        SlotView {
            closed: s.closed,
            open: s.open.len(),
            inflight: s.inflight,
            paused_until: s.paused_until,
            live_machine: s.machine.is_some(),
        }
    }

    /// Owner slot `owner`'s clock now, in Unix milliseconds: true time plus its fixed skew.
    pub(crate) fn wall_ms(&self, owner: usize) -> u64 {
        clock_ms(
            self.seed,
            Clock::Owner(owner),
            self.clock_skew_ms,
            self.now.0,
        )
    }

    /// How far slot `owner`'s clock is from true time, in milliseconds.
    pub(crate) fn clock_skew_of(&self, owner: usize) -> i64 {
        skew_ms(self.seed, Clock::Owner(owner), self.clock_skew_ms)
    }

    /// Every storage request still in the queue, in the order the queue will deliver them.
    /// Includes stale ones: the reply is dropped, the effect still happens.
    pub(crate) fn pending_requests(&self) -> Vec<PendingRequest<'_>> {
        let mut out: Vec<(u64, PendingRequest<'_>)> = self
            .queue
            .iter()
            .filter_map(|Reverse(q)| match &q.kind {
                EventKind::StorageDone {
                    req,
                    request,
                    fault,
                    start,
                    forced,
                } => Some((
                    q.seq,
                    PendingRequest {
                        owner: q.owner,
                        req: req.0,
                        request,
                        issued: *start,
                        due: q.time,
                        stale: self.machines[q.owner].generation != q.generation,
                        fault: *fault,
                        forced: forced.is_some(),
                    },
                )),
                _ => None,
            })
            .collect();
        out.sort_by_key(|(seq, p)| (p.due, *seq));
        out.into_iter().map(|(_, p)| p).collect()
    }

    /// Where each request override stands, in list order.
    pub(crate) fn override_status(&self) -> Vec<OverrideStatus> {
        self.request_overrides
            .iter()
            .map(|o| OverrideStatus {
                index: o.index,
                state: o.state.clone(),
            })
            .collect()
    }

    /// Counts a request just issued by `actor`, then applies the first pending override that
    /// matches it, if any, to `issued`. The draws are already made: only the outcome changes.
    /// Returns the override's scenario index when it set the fault. A forced
    /// `corrupt_checkpoint` is not yet applied then: [`Self::settle_corrupt`] decides it.
    ///
    /// A matcher naming an owner (`req`, or `nth` with an `owner`) matches only that owner's
    /// requests; `nth` without one counts every owner's and compactor's requests together.
    fn force_request(
        &mut self,
        actor: Actor,
        req: ReqId,
        request: &StorageRequest,
        issued: &mut Issued,
    ) -> Option<usize> {
        if self.request_overrides.is_empty() {
            return None;
        }
        let class = classify(request_key(request)).0;
        let op = request_op(request);
        let owner = match actor {
            Actor::Owner(o) => Some(o),
            Actor::Compactor(_) => None,
        };
        let nth_slot = owner.map(|o| {
            let by_slot = self.issued_by_slot.entry((o, class, op)).or_insert(0);
            let n = *by_slot;
            *by_slot += 1;
            n
        });
        let all = self.issued_all.entry((class, op)).or_insert(0);
        let nth_all = *all;
        *all += 1;
        let sim_step = self.steps;
        let o = self.request_overrides.iter_mut().find(|o| {
            o.state == OverrideState::Pending
                && !o.awaiting
                && match o.matcher {
                    RequestMatch::Req {
                        owner: want_owner,
                        req: want_req,
                    } => (Some(want_owner), want_req) == (owner, req.0),
                    RequestMatch::Nth {
                        owner: slot,
                        class: c,
                        op: p,
                        nth,
                    } => {
                        (c, p) == (class, op)
                            && match slot {
                                Some(s) => owner == Some(s) && Some(nth) == nth_slot,
                                None => nth == nth_all,
                            }
                    }
                }
        })?;
        match forced_outcome(&o.force, request, class, issued.base_latency_us) {
            Ok((fault, latency_us)) => {
                issued.fault = fault;
                issued.latency_us = latency_us;
                if matches!(fault, Fault::CorruptCheckpoint { .. }) {
                    o.awaiting = true;
                } else {
                    o.state = OverrideState::Applied { sim_step };
                }
                Some(o.index)
            }
            Err(why) => {
                o.state = OverrideState::Inapplicable { sim_step, why };
                None
            }
        }
    }

    /// Decides the forced `corrupt_checkpoint` of scenario override `index` once its put
    /// completed: applied if the put stored damaged bytes, otherwise inapplicable, since
    /// nothing was damaged.
    fn settle_corrupt(&mut self, index: usize, damaged: bool, empty: bool) {
        let sim_step = self.steps;
        let Some(o) = self
            .request_overrides
            .iter_mut()
            .find(|o| o.index == index && o.awaiting)
        else {
            return;
        };
        o.awaiting = false;
        o.state = if damaged {
            OverrideState::Applied { sim_step }
        } else {
            let why = if empty {
                "the checkpoint was empty"
            } else {
                "the checkpoint already existed"
            };
            OverrideState::Inapplicable {
                sim_step,
                why: why.to_owned(),
            }
        };
        if damaged {
            self.emit(|| Event::OverrideApplied { index });
        }
    }

    /// A scenario's forced crash: crashes `owner` and starts a replacement, as a random crash
    /// does. Errors, changing nothing, when the slot has no machine or has closed. A paused
    /// owner can be crashed.
    pub(crate) fn force_crash(&mut self, owner: usize) -> Result<(), &'static str> {
        let slot = self.machines.get(owner).ok_or("no such owner")?;
        if slot.machine.is_none() || slot.closed {
            return Err("not live");
        }
        let now = self.now;
        self.crash_as(owner, now, true);
        self.start_owner_as(now, StartCause::Restart);
        Ok(())
    }

    /// A scenario's forced pause: freezes `owner` for `for_us` and starts a replacement, as a
    /// random pause does, except that the owner need not be idle and no duration is drawn.
    /// Inputs that reach it while frozen, replies to requests in flight included, are held
    /// until it resumes. Errors, changing nothing, unless the slot is live and unpaused.
    pub(crate) fn force_pause(&mut self, owner: usize, for_us: u64) -> Result<(), &'static str> {
        if owner >= self.machines.len() {
            return Err("no such owner");
        }
        if !self.is_live(owner) {
            return Err("not live");
        }
        self.pause_until(owner, Instant(self.now.0.saturating_add(for_us)), true);
        Ok(())
    }

    /// Submissions that never got an ack so far.
    pub(crate) fn lost_count(&self) -> usize {
        self.lost.len()
    }

    /// Turns event recording on or off. Off, no event is built.
    pub(crate) fn set_recording(&mut self, on: bool) {
        self.recording = on;
    }

    /// The events recorded since the last call.
    pub(crate) fn take_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }

    /// The only way an event is recorded; does nothing, and builds nothing, when off.
    fn emit(&mut self, e: impl FnOnce() -> Event) {
        if self.recording {
            self.events.push(e());
        }
    }

    /// Processes the earliest event. Returns `None` when the queue is empty, else whether
    /// the event was addressed to a compactor.
    fn step(&mut self) -> Option<bool> {
        let Reverse(ev) = self.queue.pop()?;
        if !ev.kind.is_compactor_tick() {
            self.busy_events -= 1;
        }
        let compactor = ev.kind.is_for_compactor();
        self.now = self.now.max(ev.time);
        self.steps += 1;
        self.dispatch(ev);
        Some(compactor)
    }

    /// Takes one step, then, after a step of an owner (or a client), crashes and pauses owners
    /// at their rates, or, after a compactor's step, crashes a compactor at the crash rate; so
    /// compactor activity does not change how often owners crash or pause. Returns false, doing nothing, once the run is quiet (nothing left but idle
    /// compactors' timers, see [`Sim::is_drained`]; after the idle tail, the first time), the
    /// step cap is reached or the monitor has reported a violation.
    pub fn advance(&mut self) -> bool {
        if self.violation.is_some() || self.steps >= self.max_steps {
            return false;
        }
        if self.quiet() {
            if self.idle_tail_us > 0 && self.idle_from.is_none() {
                self.idle_from = Some(self.now);
                self.idle_until = Some(Instant(self.now.0.saturating_add(self.idle_tail_us)));
            }
            match self.idle_until {
                Some(until) if self.next_time().is_some_and(|t| t <= until) => {}
                Some(until) => {
                    self.now = self.now.max(until);
                    self.idle_until = None;
                    return false;
                }
                None => return false,
            }
        }
        let Some(compactor_step) = self.step() else {
            return false;
        };
        if self.machines.len() > MAX_OWNER_SLOTS
            || self.compactors.len() > MAX_OWNER_SLOTS
            || self.queue.len() > MAX_QUEUED_EVENTS
        {
            let detail = format!(
                "runaway: {} owner slots, {} compactor slots, {} queued events",
                self.machines.len(),
                self.compactors.len(),
                self.queue.len()
            );
            self.observe(Err(InvariantViolation { id: 9, detail }));
            return false;
        }
        if compactor_step {
            if self.crash_rate > 0.0 && unit(&mut self.rng) < self.crash_rate {
                self.crash_and_restart_compactor();
            }
            return true;
        }
        // No draw when a fault is off, so runs without it keep their random stream.
        if self.crash_rate > 0.0 && unit(&mut self.rng) < self.crash_rate {
            self.crash_and_restart();
        }
        if self.pause_rate > 0.0 && unit(&mut self.rng) < self.pause_rate {
            self.pause_and_replace();
        }
        true
    }

    /// Advances until the queue is empty, the step cap is reached or the monitor reports a
    /// violation.
    pub fn run(&mut self) -> SimReport {
        while self.advance() {}
        self.report()
    }

    pub fn report(&self) -> SimReport {
        SimReport {
            steps: self.steps,
            acks: self.acks.clone(),
            closed: self.closed.clone(),
            notices: self.notices.clone(),
            trace_len: self.storage.trace().len(),
            fault_counts: self.storage.fault_counts(),
            hit_step_cap: self.violation.is_none() && !self.quiet(),
            crashes: self.crashes,
            pauses: self.pauses,
            resubmits: self.resubmits,
            lost: self.lost.clone(),
            violation: self.violation.clone(),
            compactor_notices: self.compactor_notices.clone(),
            compactor_closed: self.compactor_closed.clone(),
            compactor_crashes: self.compactor_crashes,
            notices_lost: self.notices_lost,
            idle_from: self.idle_from,
        }
    }

    /// Starts a compactor in a fresh slot.
    fn start_compactor(&mut self, cause: StartCause) -> usize {
        let (machine, initial) = Compactor::new(
            self.compactor_setup.config,
            crate::real::namespace(),
            self.now,
        );
        let compactor = self.compactors.len();
        self.compactors.push(CompactorSlot {
            machine: Some(machine),
            closed: false,
            inflight: 0,
        });
        self.emit(|| Event::CompactorStarted { compactor, cause });
        self.process_compactor_outputs(compactor, initial);
        compactor
    }

    /// Crashes a live compactor, chosen at random, and starts a replacement. Its requests in
    /// flight still take effect; the pool forgets it.
    fn crash_and_restart_compactor(&mut self) {
        let live: Vec<usize> = (0..self.compactors.len())
            .filter(|&c| self.compactor_live(c))
            .collect();
        let victim = match live.len() {
            0 => return,
            1 => live[0],
            n => live[(self.rng.next_u64() % n as u64) as usize],
        };
        let machine = self.compactors[victim]
            .machine
            .take()
            .expect("a live compactor has a machine");
        self.dead_compactors.push(machine);
        self.compactor_crashes += 1;
        self.emit(|| Event::CompactorCrashed { compactor: victim });
        self.pool.forget(victim);
        self.start_compactor(StartCause::Restart);
        self.grant_next();
    }

    fn compactor_live(&self, c: usize) -> bool {
        let s = &self.compactors[c];
        s.machine.is_some() && !s.closed
    }

    /// Gives the pool's free worker to the next waiting compactor.
    fn grant_next(&mut self) {
        let live: Vec<bool> = (0..self.compactors.len())
            .map(|c| self.compactor_live(c))
            .collect();
        if let Some(c) = self.pool.next_grant(|c| live[c]) {
            self.emit(|| Event::Granted { compactor: c });
            let now = self.now;
            self.schedule_compactor(
                now,
                EventKind::ToCompactor {
                    compactor: c,
                    input: CompactorInput::Grant,
                },
            );
        }
    }

    /// Sends an owner's landed segment to every live compactor, after a short delay, unless
    /// the `notice_loss` fault drops it.
    fn notify_compactors(&mut self, owner: usize, segment: u64, bytes: &Bytes) {
        for c in 0..self.compactors.len() {
            if !self.compactor_live(c) {
                continue;
            }
            if self.notice_loss > 0.0 && unit(&mut self.rng) < self.notice_loss {
                self.notices_lost += 1;
                let now = self.now.0;
                self.emit(|| Event::NoticeSent {
                    owner,
                    compactor: c,
                    segment,
                    lost: true,
                    due_us: now,
                });
                continue;
            }
            let at = Instant(self.now.0 + NOTICE_MIN_US + self.rng.next_u64() % NOTICE_SPREAD_US);
            self.emit(|| Event::NoticeSent {
                owner,
                compactor: c,
                segment,
                lost: false,
                due_us: at.0,
            });
            self.schedule_compactor(
                at,
                EventKind::ToCompactor {
                    compactor: c,
                    input: CompactorInput::Committed {
                        segment: cambiumdb_core::types::SegNo(segment),
                        bytes: Some(bytes.clone()),
                    },
                },
            );
        }
    }

    /// Hands `input` to compactor `c`, if it is still alive, and processes what it outputs.
    fn feed_compactor(&mut self, c: usize, input: CompactorInput) {
        let now = self.now;
        let Some(machine) = self.compactors[c].machine.as_mut() else {
            return;
        };
        machine.handle(input, now);
        let mut outs = Vec::new();
        while let Some(out) = machine.poll() {
            outs.push(out);
        }
        self.process_compactor_outputs(c, outs);
    }

    fn process_compactor_outputs(&mut self, c: usize, outputs: Vec<CompactorOutput>) {
        for out in outputs {
            match out {
                CompactorOutput::Storage { req, request } => {
                    let mut issued = self.storage.issue(&mut self.rng, &request);
                    let forced =
                        self.force_request(Actor::Compactor(c), req, &request, &mut issued);
                    let at = Instant(self.now.0 + issued.latency_us);
                    self.compactors[c].inflight += 1;
                    self.emit(|| {
                        let (op, class, number, key, bytes) = request_summary(&request);
                        Event::CompactorRequestSent {
                            compactor: c,
                            req: req.0,
                            op,
                            class,
                            number,
                            key,
                            bytes,
                            due_us: at.0,
                            planned_fault: FaultName::from(issued.fault),
                            forced: forced.is_some(),
                        }
                    });
                    if let (Some(index), false) = (
                        forced,
                        matches!(issued.fault, Fault::CorruptCheckpoint { .. }),
                    ) {
                        self.emit(|| Event::OverrideApplied { index });
                    }
                    self.schedule_compactor(
                        at,
                        EventKind::CompactorStorageDone {
                            compactor: c,
                            req,
                            request,
                            fault: issued.fault,
                            start: self.now,
                            forced,
                        },
                    );
                }
                CompactorOutput::WakeAt(t) => {
                    let at = t.max(self.now);
                    self.schedule_compactor(at, EventKind::CompactorTick { compactor: c });
                }
                CompactorOutput::Notice(n) => {
                    match &n {
                        Notice::CheckpointSkipped {
                            segment, reason, ..
                        } => self.emit(|| Event::CompactorCheckpointSkipped {
                            compactor: c,
                            segment: segment.0,
                            reason: reason.clone(),
                        }),
                        Notice::CompactorReloaded { reason } => {
                            self.emit(|| Event::CompactorReloaded {
                                compactor: c,
                                reason: reason.clone(),
                            })
                        }
                        // No profile turns log retention on yet, so no pass happens; the
                        // notice is kept with the others below.
                        Notice::GcPass { .. } => {}
                    }
                    self.compactor_notices.push((c, n));
                }
                CompactorOutput::WantGrant => {
                    self.pool.want(c);
                    self.grant_next();
                }
                CompactorOutput::Released { resident_bytes } => {
                    self.emit(|| Event::Released {
                        compactor: c,
                        resident_bytes,
                    });
                    for victim in self.pool.release(c, resident_bytes) {
                        self.emit(|| Event::Evicted { compactor: victim });
                        let now = self.now;
                        self.schedule_compactor(
                            now,
                            EventKind::ToCompactor {
                                compactor: victim,
                                input: CompactorInput::Evict,
                            },
                        );
                    }
                    self.grant_next();
                }
                CompactorOutput::Closed { reason } => {
                    self.compactors[c].closed = true;
                    self.pool.forget(c);
                    self.emit(|| Event::CompactorClosed {
                        compactor: c,
                        reason: close_reason(&reason),
                    });
                    self.compactor_closed.push(reason);
                    self.grant_next();
                }
            }
        }
    }

    fn crash_and_restart(&mut self) {
        let Some(victim) = self.pick_live() else {
            return;
        };
        let now = self.now;
        self.crash(victim, now);
        self.start_owner_as(now, StartCause::Restart);
    }

    /// Freezes an idle owner (nothing in flight, nothing open) and starts a replacement, as
    /// if the owner had died; it comes back later on its stale state.
    fn pause_and_replace(&mut self) {
        let idle: Vec<usize> = (0..self.machines.len())
            .filter(|&i| {
                let s = &self.machines[i];
                self.is_live(i) && s.inflight == 0 && s.open.is_empty()
            })
            .collect();
        let victim = match idle.len() {
            0 => return,
            1 => idle[0],
            n => idle[(self.rng.next_u64() % n as u64) as usize],
        };
        let until = Instant(self.now.0 + PAUSE_MIN_US + self.rng.next_u64() % PAUSE_SPREAD_US);
        self.pause_until(victim, until, false);
    }

    /// Freezes `owner` until `until`, schedules its resumption and starts a replacement.
    fn pause_until(&mut self, owner: usize, until: Instant, forced: bool) {
        self.machines[owner].paused_until = Some(until);
        self.pauses += 1;
        self.emit(|| Event::Paused {
            owner,
            until_us: until.0,
            forced,
        });
        self.schedule(owner, until, EventKind::Resume);
        let now = self.now;
        self.start_owner_as(now, StartCause::PauseReplacement);
    }

    /// Ends a pause, then sends the owner traffic: alternately an earlier op again (same
    /// `op_id`, new tag) and a copy of one under a fresh `op_id`. A slot crashed while paused
    /// (only a forced crash can do that) stays dead: no `resumed`, no traffic.
    fn resume(&mut self, owner: usize) {
        self.machines[owner].paused_until = None;
        if self.machines[owner].machine.is_none() {
            return;
        }
        self.emit(|| Event::Resumed { owner });
        if self.submissions.is_empty() {
            return;
        }
        let tags: Vec<ClientTag> = self.submissions.keys().copied().collect();
        for i in 0..RESUME_TRAFFIC {
            let tag = tags[(self.rng.next_u64() % tags.len() as u64) as usize];
            let mut op = self.submissions[&tag].clone();
            let at = Instant(self.now.0 + 1_000 * (i + 1));
            if i % 2 == 1 {
                // A fresh op (new op_id), which the resumed owner can only answer by writing:
                // stamped by its client's clock when it is sent, so it is neither expired nor
                // from the future.
                let mut fresh = [0u8; 16];
                self.rng.fill_bytes(&mut fresh);
                let client = self.client_of_origin.get(&op.origin).copied().unwrap_or(0);
                let ms = clock_ms(self.seed, Clock::Client(client), self.clock_skew_ms, at.0);
                op.op_id = OpId::new(ms, fresh[6..].try_into().expect("10 bytes"));
            }
            let new_tag = ClientTag(self.next_tag);
            self.resubmit_tags.insert(new_tag);
            self.submit(owner, at, new_tag, op);
        }
    }

    /// Live owners are those not crashed, closed or paused. Draws from the RNG only when there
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
        slot.machine.is_some() && !slot.closed && slot.paused_until.is_none()
    }

    fn register(&mut self, tag: ClientTag, op: &Op) {
        self.submissions.insert(tag, op.clone());
        self.next_tag = self.next_tag.max(tag.0 + 1);
        if let Some(m) = self.monitor.as_mut() {
            let r = m.on_submit(op);
            self.observe(r);
        }
    }

    /// Keeps the first violation, stamped with the step and time it was seen.
    fn observe(&mut self, r: Result<(), InvariantViolation>) {
        if let (Err(v), None) = (r, &self.violation) {
            let violation = InvariantViolation {
                id: v.id,
                detail: format!("step {} at {}us: {}", self.steps, self.now.0, v.detail),
            };
            self.emit(|| Event::InvariantBroken {
                id: violation.id,
                detail: violation.detail.clone(),
                at: CheckPoint::PerStep,
            });
            self.violation = Some(violation);
        }
    }

    fn lose(&mut self, tag: ClientTag) {
        self.lost.push(tag);
        self.emit(|| Event::Lost { tag: tag.0 });
        self.resubmit(tag);
    }

    /// The client retries `tag`'s op under a new tag, if retries are on and not used up.
    fn resubmit(&mut self, tag: ClientTag) {
        if self.max_resubmits == 0 {
            return;
        }
        let op = self.submissions[&tag].clone();
        // A malformed op is rejected however often it is sent.
        if op.validate().is_err() {
            return;
        }
        let used = self.resubmits_of.entry(op.op_id).or_insert(0);
        if *used >= self.max_resubmits {
            return;
        }
        *used += 1;
        self.resubmits += 1;
        let new_tag = ClientTag(self.next_tag);
        let delay = RESUBMIT_MIN_US + self.rng.next_u64() % RESUBMIT_SPREAD_US;
        let at = Instant(self.now.0 + delay);
        self.resubmit_tags.insert(new_tag);
        self.emit(|| Event::ResubmitScheduled {
            tag: tag.0,
            new_tag: new_tag.0,
            at_us: at.0,
        });
        let tag = new_tag;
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
        let (owner, input) = match kind {
            EventKind::StorageDone {
                req,
                request,
                fault,
                start,
                forced,
            } => {
                // The storage effect happens whether or not the requester is still alive.
                self.machines[owner].inflight = self.machines[owner].inflight.saturating_sub(1);
                let delivered = current(self);
                let resp = self.complete_request(
                    Actor::Owner(owner),
                    req,
                    request,
                    fault,
                    start,
                    forced,
                    delivered,
                );
                if !delivered {
                    return;
                }
                (owner, Input::Storage { req, resp })
            }
            EventKind::CompactorStorageDone {
                compactor,
                req,
                request,
                fault,
                start,
                forced,
            } => {
                let slot = &mut self.compactors[compactor];
                slot.inflight = slot.inflight.saturating_sub(1);
                let delivered = slot.machine.is_some();
                let resp = self.complete_request(
                    Actor::Compactor(compactor),
                    req,
                    request,
                    fault,
                    start,
                    forced,
                    delivered,
                );
                self.feed_compactor(compactor, CompactorInput::Storage { req, resp });
                return;
            }
            EventKind::CompactorTick { compactor } => {
                self.feed_compactor(compactor, CompactorInput::Tick);
                return;
            }
            EventKind::ToCompactor { compactor, input } => {
                self.feed_compactor(compactor, input);
                return;
            }
            EventKind::Tick => {
                let delivered = current(self);
                self.emit(|| Event::TimerFired { owner, delivered });
                if !delivered {
                    return;
                }
                (owner, Input::Tick)
            }
            EventKind::Deliver(input) => {
                if !current(self) {
                    return;
                }
                (owner, input)
            }
            EventKind::StartOwner => {
                self.start_owner_as(now, StartCause::Zombie);
                return;
            }
            EventKind::Resume => {
                self.resume(owner);
                return;
            }
            EventKind::Submit { tag, op, any } => {
                let target = if !any && current(self) && self.is_live(owner) {
                    Some(owner)
                } else {
                    self.pick_live()
                };
                let Some(target) = target else {
                    self.lose(tag);
                    return;
                };
                self.machines[target].open.insert(tag);
                let resubmit = self.resubmit_tags.contains(&tag);
                self.emit(|| Event::Submitted {
                    owner: target,
                    tag: tag.0,
                    op_id: hex(&op.op_id.0),
                    paths: op_paths(&op),
                    resubmit,
                });
                (target, Input::Submit { op, tag })
            }
        };
        if let Some(until) = self.machines[owner].paused_until {
            // Frozen: hold the input until the owner resumes.
            self.emit(|| Event::Held {
                owner,
                until_us: until.0,
            });
            self.schedule(owner, until, EventKind::Deliver(input));
            return;
        }
        // A submit or a timer is when an owner would read its clock: it learns the wall time
        // first, from a clock that is off by this owner's skew.
        let wall =
            (matches!(input, Input::Submit { .. } | Input::Tick)).then(|| Input::WallClock {
                unix_ms: self.wall_ms(owner),
            });
        let Some(machine) = self.machines[owner].machine.as_mut() else {
            return;
        };
        if let Some(wall) = wall {
            machine.handle(wall, now);
        }
        machine.handle(input, now);
        let mut outs = Vec::new();
        while let Some(out) = machine.poll() {
            outs.push(out);
        }
        self.process_outputs(owner, outs);
    }

    /// Applies a completed request to storage (whether or not its requester is still alive),
    /// records who issued it, reports the reply and what landed, and returns the response.
    #[allow(clippy::too_many_arguments)]
    fn complete_request(
        &mut self,
        actor: Actor,
        req: ReqId,
        request: StorageRequest,
        fault: Fault,
        start: Instant,
        forced: Option<usize>,
        delivered: bool,
    ) -> StorageResponse {
        let now = self.now;
        let corrupt = match (&request, forced, fault) {
            (
                StorageRequest::PutIfAbsent { bytes, .. },
                Some(index),
                Fault::CorruptCheckpoint { .. },
            ) => Some((index, bytes.is_empty())),
            _ => None,
        };
        let damaged_before = self.storage.fault_counts().corrupt_checkpoint;
        let created = match &request {
            StorageRequest::PutIfAbsent { key, .. } if !self.storage.contains(key) => {
                Some(key.clone())
            }
            _ => None,
        };
        let reply_key = self
            .recording
            .then(|| request_key(&request).as_str().to_owned());
        let resp = self.storage.complete(request, fault, start, now);
        self.trace_actors.push(actor);
        let created = created.filter(|k| self.storage.contains(k));
        let damaged = self.storage.fault_counts().corrupt_checkpoint > damaged_before;
        self.emit(|| {
            let (key, result, created) = (
                reply_key.unwrap_or_default(),
                reply_result(&resp, fault),
                created.is_some(),
            );
            match actor {
                Actor::Owner(owner) => Event::Reply {
                    owner,
                    req: req.0,
                    key,
                    result,
                    created,
                    delivered,
                },
                Actor::Compactor(compactor) => Event::CompactorReply {
                    compactor,
                    req: req.0,
                    key,
                    result,
                    created,
                    delivered,
                },
            }
        });
        if let Some(key) = created {
            if let Some(m) = self.monitor.as_mut() {
                let r = m.on_landed(&key, &self.storage, start, now);
                self.observe(r);
            }
        }
        if let Some((index, empty)) = corrupt {
            self.settle_corrupt(index, damaged, empty);
        }
        resp
    }

    fn process_outputs(&mut self, owner: usize, outputs: Vec<Output>) {
        for out in outputs {
            match out {
                Output::Storage { req, request } => {
                    let mut issued = self.storage.issue(&mut self.rng, &request);
                    let forced =
                        self.force_request(Actor::Owner(owner), req, &request, &mut issued);
                    let at = Instant(self.now.0 + issued.latency_us);
                    self.machines[owner].inflight += 1;
                    self.emit(|| {
                        let (op, class, number, key, bytes) = request_summary(&request);
                        Event::RequestSent {
                            owner,
                            req: req.0,
                            op,
                            class,
                            number,
                            key,
                            bytes,
                            due_us: at.0,
                            planned_fault: FaultName::from(issued.fault),
                            forced: forced.is_some(),
                        }
                    });
                    // A forced corrupt checkpoint applies when its put lands damaged.
                    if let (Some(index), false) = (
                        forced,
                        matches!(issued.fault, Fault::CorruptCheckpoint { .. }),
                    ) {
                        self.emit(|| Event::OverrideApplied { index });
                    }
                    self.schedule(
                        owner,
                        at,
                        EventKind::StorageDone {
                            req,
                            request,
                            fault: issued.fault,
                            start: self.now,
                            forced,
                        },
                    );
                }
                Output::Ack { tag, outcome } => {
                    self.machines[owner].open.remove(&tag);
                    if let Some(m) = self.monitor.as_mut() {
                        let cutoff = self.machines[owner]
                            .machine
                            .as_ref()
                            .map_or(0, StateMachine::frozen_cutoff_ms);
                        let r = m.on_ack(&self.submissions[&tag], &outcome, cutoff);
                        self.observe(r);
                    }
                    let retry = matches!(outcome, Outcome::Unknown | Outcome::NotCommitted);
                    let op_id = self.submissions[&tag].op_id;
                    self.emit(|| {
                        let (outcome, seq) = match &outcome {
                            Outcome::Committed { seq } => (AckOutcome::Committed, Some(seq.0)),
                            Outcome::Conflict { .. } => (AckOutcome::Conflict, None),
                            Outcome::NotCommitted => (AckOutcome::NotCommitted, None),
                            Outcome::Unknown => (AckOutcome::Unknown, None),
                            Outcome::Expired => (AckOutcome::Expired, None),
                        };
                        Event::Acked {
                            owner,
                            tag: tag.0,
                            op_id: hex(&op_id.0),
                            outcome,
                            seq,
                        }
                    });
                    self.acks.push((tag, outcome, self.now));
                    self.ack_owners.push(owner);
                    if retry {
                        self.resubmit(tag);
                    }
                }
                Output::Closed { reason } => {
                    self.machines[owner].closed = true;
                    self.emit(|| Event::Closed {
                        owner,
                        reason: close_reason(&reason),
                    });
                    self.closed.push(reason);
                }
                Output::WakeAt(t) => self.schedule(owner, t.max(self.now), EventKind::Tick),
                Output::Committed { segment, bytes } => {
                    self.notify_compactors(owner, segment.0, &bytes);
                }
                Output::Notice(n) => {
                    // Only a compactor emits `CompactorReloaded`; see `process_compactor_outputs`.
                    if let Notice::CheckpointSkipped {
                        segment, reason, ..
                    } = &n
                    {
                        self.emit(|| Event::CheckpointSkipped {
                            owner,
                            segment: segment.0,
                            reason: reason.clone(),
                        });
                    }
                    self.notices.push((owner, n));
                }
            }
        }
    }

    fn schedule(&mut self, owner: usize, time: Instant, kind: EventKind) {
        let generation = self.machines[owner].generation;
        self.push(owner, generation, time, kind);
    }

    /// Queues an event addressed to a compactor; its slot is in `kind`.
    fn schedule_compactor(&mut self, time: Instant, kind: EventKind) {
        self.push(0, 0, time, kind);
    }

    fn push(&mut self, owner: usize, generation: u32, time: Instant, kind: EventKind) {
        let seq = self.next_seq;
        self.next_seq += 1;
        if !kind.is_compactor_tick() {
            self.busy_events += 1;
        }
        self.queue.push(Reverse(Queued {
            time,
            seq,
            owner,
            generation,
            kind,
        }));
    }
}

/// How a close reason reads in events: `fenced`, `corrupt: <why>`, `storage_permanent: <why>`
/// or `history_trimmed`.
fn close_reason(reason: &CloseReason) -> String {
    match reason {
        CloseReason::Fenced => "fenced".to_owned(),
        CloseReason::Corrupt(why) => format!("corrupt: {why}"),
        CloseReason::StoragePermanent(why) => format!("storage_permanent: {why}"),
        CloseReason::HistoryTrimmed => "history_trimmed".to_owned(),
    }
}

/// A request as `request_sent` describes it: op, key class and number, key, payload size.
fn request_summary(request: &StorageRequest) -> (ReqOp, KeyClass, Option<u64>, String, u32) {
    let key = request_key(request);
    let (class, number) = classify(key);
    let bytes = match request {
        StorageRequest::PutIfAbsent { bytes, .. } => u32::try_from(bytes.len()).unwrap_or(u32::MAX),
        _ => 0,
    };
    (
        request_op(request),
        class,
        number,
        key.as_str().to_owned(),
        bytes,
    )
}

/// The key a request names: a list's prefix stands in for it.
pub(crate) fn request_key(request: &StorageRequest) -> &Key {
    match request {
        StorageRequest::PutIfAbsent { key, .. }
        | StorageRequest::Get { key, .. }
        | StorageRequest::Delete { key } => key,
        StorageRequest::List { prefix } => prefix,
    }
}

/// The kind of a request.
pub(crate) fn request_op(request: &StorageRequest) -> ReqOp {
    match request {
        StorageRequest::PutIfAbsent { .. } => ReqOp::Put,
        StorageRequest::Get { .. } => ReqOp::Get,
        StorageRequest::List { .. } => ReqOp::List,
        StorageRequest::Delete { .. } => ReqOp::Delete,
    }
}

/// The fault and latency `force` gives a request of `class` whose drawn base latency is
/// `base_latency_us`, or why it cannot apply to that request.
fn forced_outcome(
    force: &ForcedFault,
    request: &StorageRequest,
    class: KeyClass,
    base_latency_us: u64,
) -> Result<(Fault, u64), String> {
    let ambiguous_ok = matches!(
        request,
        StorageRequest::PutIfAbsent { .. } | StorageRequest::Delete { .. }
    );
    let is_ckpt_put = matches!(request, StorageRequest::PutIfAbsent { .. });
    let fault = match *force {
        ForcedFault::None => Fault::None,
        ForcedFault::Transient => Fault::Transient,
        ForcedFault::Stall { stall_us } => {
            return Ok((Fault::Stall, base_latency_us.saturating_add(stall_us)));
        }
        ForcedFault::LandsButAmbiguous if ambiguous_ok => Fault::LandsButAmbiguous,
        ForcedFault::AmbiguousNotLanded if ambiguous_ok => Fault::AmbiguousNotLanded,
        ForcedFault::LandsButAmbiguous | ForcedFault::AmbiguousNotLanded => {
            return Err(format!(
                "an ambiguous outcome cannot be forced on a {}",
                op_name(request)
            ));
        }
        ForcedFault::CorruptCheckpoint { byte } if is_ckpt_put && class == KeyClass::Ckpt => {
            Fault::CorruptCheckpoint { pick: byte }
        }
        ForcedFault::CorruptCheckpoint { .. } => {
            return Err(format!(
                "a corrupt checkpoint needs a checkpoint put, not a {} {}",
                class_name(class),
                op_name(request)
            ));
        }
    };
    Ok((fault, base_latency_us))
}

fn op_name(request: &StorageRequest) -> &'static str {
    match request_op(request) {
        ReqOp::Put => "put",
        ReqOp::Get => "get",
        ReqOp::List => "list",
        ReqOp::Delete => "delete",
    }
}

fn class_name(class: KeyClass) -> &'static str {
    match class {
        KeyClass::Epoch => "epoch",
        KeyClass::Log => "log",
        KeyClass::Ckpt => "ckpt",
        KeyClass::Blob => "blob",
        KeyClass::Other => "other",
    }
}

/// Every path an op touches, sorted.
fn op_paths(op: &Op) -> Vec<String> {
    let all: BTreeSet<&str> = op
        .requirements
        .keys()
        .chain(op.updates.keys())
        .chain(op.reads.keys())
        .map(|p| p.as_str())
        .collect();
    all.into_iter().map(str::to_owned).collect()
}

fn reply_result(resp: &StorageResponse, fault: Fault) -> ReplyResult {
    match resp {
        StorageResponse::Put(Ok(PutOutcome::Created)) => ReplyResult::Created,
        StorageResponse::Put(Ok(PutOutcome::AlreadyExists)) => ReplyResult::AlreadyExists,
        StorageResponse::Put(Err(StorageError::Ambiguous))
        | StorageResponse::Delete(Err(StorageError::Ambiguous)) => ReplyResult::Ambiguous {
            landed: fault == Fault::LandsButAmbiguous,
        },
        StorageResponse::Get(Ok(Some(b))) => ReplyResult::Found {
            bytes: u32::try_from(b.len()).unwrap_or(u32::MAX),
        },
        StorageResponse::Get(Ok(None)) => ReplyResult::NotFound,
        StorageResponse::List(Ok(keys)) => ReplyResult::Listed {
            keys: keys.iter().map(|k| k.as_str().to_owned()).collect(),
        },
        StorageResponse::Delete(Ok(())) => ReplyResult::Deleted,
        // The model injects no permanent errors.
        StorageResponse::Delete(Err(_))
        | StorageResponse::Put(Err(_))
        | StorageResponse::Get(Err(_))
        | StorageResponse::List(Err(_)) => ReplyResult::Transient,
    }
}

#[cfg(test)]
mod tests;
