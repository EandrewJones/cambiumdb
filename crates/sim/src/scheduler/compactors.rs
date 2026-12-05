//! The compactors of a run: their slots, the modelled worker pool, the notices owners send
//! them, and how the scheduler feeds them inputs and carries out their outputs.
use super::{close_reason, request_summary, Actor, EventKind, Sim};
use crate::faults::{unit, Fault};
use crate::stepping::{Event, FaultName, StartCause};
use bytes::Bytes;
use cambiumdb_core::compactor::{Compactor, CompactorConfig, CompactorInput, CompactorOutput};
use cambiumdb_core::owner::{Input, Notice, Output, StateMachine};
use cambiumdb_core::types::{Instant, Namespace};
use rand_chacha::rand_core::RngCore;
use std::collections::{BTreeMap, VecDeque};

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
///   in flight still take effect) and a replacement with the same config starts.
/// - **A late one.** With `late`, one more compactor with that config starts at a time drawn
///   uniformly from the first half of the workload, as a zombie run's second owner does.
/// - **A mixed one.** With `mixed`, one more (the trim profile's: log retention off, so it
///   thins under checkpoint markers) starts at a time drawn uniformly over the workload from
///   the run's second random stream.
#[derive(Debug, Clone)]
pub struct CompactorSetup {
    /// The namespace they serve: the run's one namespace.
    pub namespace: Namespace,
    /// How many run at once; 0 runs none. All serve the one namespace, so two race.
    pub count: u32,
    pub config: CompactorConfig,
    /// The pool's budget for resident indexes (the engine's `compactor_memory_bytes`).
    pub memory_bytes: u64,
    /// The config of one more compactor that starts at a random time, if any.
    pub late: Option<CompactorConfig>,
    /// The config of one more that starts at a random time drawn from the second stream.
    pub mixed: Option<CompactorConfig>,
}

impl CompactorSetup {
    /// No compactors (the namespace is a placeholder: nothing serves it).
    pub fn none() -> CompactorSetup {
        CompactorSetup {
            namespace: Namespace::new("none").expect("valid namespace"),
            count: 0,
            config: CompactorConfig::default(),
            memory_bytes: 0,
            late: None,
            mixed: None,
        }
    }
}

/// One compactor's place in the simulation. A crashed compactor's slot keeps no machine; its
/// replacement gets a new slot.
pub(super) struct CompactorSlot {
    pub(super) machine: Option<Compactor>,
    /// Its config, which a replacement after a crash keeps.
    config: CompactorConfig,
    pub(super) closed: bool,
    /// Storage requests issued and not yet completed, stale ones included.
    pub(super) inflight: u32,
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
pub(super) struct Pool {
    pub(super) waiting: VecDeque<usize>,
    pub(super) holder: Option<usize>,
    /// Resident bytes by compactor, as last reported by `Released`.
    resident: BTreeMap<usize, u64>,
    /// The grant number each compactor last received, for LRU eviction.
    granted_at: BTreeMap<usize, u64>,
    grants: u64,
    memory_bytes: u64,
}

impl Pool {
    /// An idle pool with this budget for resident indexes.
    pub(super) fn new(memory_bytes: u64) -> Pool {
        Pool {
            memory_bytes,
            ..Pool::default()
        }
    }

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

/// An owner's notice reaches a compactor uniformly 0.1-1.1 ms after the segment landed (they
/// share a process, but not a thread).
const NOTICE_MIN_US: u64 = 100;
const NOTICE_SPREAD_US: u64 = 1_000;

impl<M: StateMachine<Input = Input, Output = Output>> Sim<M> {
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

    /// Compactor slot `c`'s config. Panics on a slot that was never started.
    pub fn compactor_config(&self, c: usize) -> &CompactorConfig {
        &self.compactors[c].config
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

    /// Starts a compactor with `config` in a fresh slot.
    pub(super) fn start_compactor(&mut self, cause: StartCause, config: CompactorConfig) -> usize {
        let (machine, initial) =
            Compactor::new(config, self.compactor_setup.namespace.clone(), self.now);
        let compactor = self.compactors.len();
        self.compactors.push(CompactorSlot {
            config,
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
    pub(super) fn crash_and_restart_compactor(&mut self) {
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
        let config = self.compactors[victim].config;
        self.start_compactor(StartCause::Restart, config);
        self.grant_next();
    }

    /// Stops every compactor for good, as the damage phase does: each machine is dropped
    /// (kept with the crashed ones) without a replacement, and the pool forgets it. Called on
    /// a quiet run, so none has a request in flight.
    pub(super) fn stop_compactors(&mut self) {
        for c in 0..self.compactors.len() {
            if let Some(machine) = self.compactors[c].machine.take() {
                self.dead_compactors.push(machine);
                self.pool.forget(c);
            }
        }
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
    pub(super) fn notify_compactors(&mut self, owner: usize, segment: u64, bytes: &Bytes) {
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
    pub(super) fn feed_compactor(&mut self, c: usize, input: CompactorInput) {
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
                        // The page has no GC event yet; the notice is kept with the others
                        // below, and the invariants read its floor. Only owners restart
                        // recovery.
                        Notice::GcPass { .. }
                        | Notice::RecoveryRestarted { .. }
                        | Notice::RestartCapReached { .. } => {}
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
}
