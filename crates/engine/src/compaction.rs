//! The compaction pool (compaction-retention spec section 2.2): runs one core `Compactor` per
//! open namespace and decides when each may build.
//!
//! - **Workers.** `compactor_workers` OS threads, each running a current-thread tokio runtime.
//!   A namespace's compactor task runs on one of them, picked round-robin when it starts. With
//!   0 workers the compactors run as tasks on the runtime that opens the namespace instead,
//!   with one grant at a time (tests use this with tokio's paused clock).
//! - **Grants.** `WantGrant` enters a FIFO queue. A worker holds at most one grant, so at most
//!   `compactor_workers` are outstanding; the first queued compactor whose worker is free gets
//!   it. A compactor re-queues behind the others when it next asks, so namespaces are served
//!   round-robin and a large one cannot starve the rest.
//! - **Memory.** After `Released { resident_bytes }`, the pool sends `Evict` to the least
//!   recently granted compactors holding an index until the total is within
//!   `compactor_memory_bytes`. A budget of 0 is pure transient: the compactor that released is
//!   always evicted, even when its index estimates 0 bytes.
//! - **Starting.** A compactor starts once its owner serves, seeded from the owner's recovery
//!   (`Owner::compactor_seed`), so an open costs no second recovery: it asks for a grant only
//!   when its checkpoint trigger is due. Notices the owner commits before then wait in the
//!   handle's channel.
//! - **Storage.** The workers use their own client (`Storage::independent_client`, a second
//!   S3 connection pool), so the owner's requests never ride a connection that a worker's
//!   runtime drives while it is busy building. If that client cannot be built, the pool logs
//!   a warning and shares the owner's.
//! - **Lifetime.** A compactor stops when its handle is dropped or stopped (the owner's driver
//!   owns the handle, so the compactor stops with the owner). A stopped or closed compactor
//!   gives back its grant and leaves the queue.
//!
//! The task is mechanical, like the owner's driver: it executes each storage request once,
//! feeds the response back and sleeps until the compactor's next wake-up.
use crate::driver::{panic_message, Clock, CommittedSink, SystemClock};
use bytes::Bytes;
use cambiumdb_core::compactor::{
    Compactor, CompactorConfig, CompactorInput, CompactorOutput, CompactorSeed,
};
use cambiumdb_core::owner::{Notice, StateMachine};
use cambiumdb_core::storage::StorageResponse;
use cambiumdb_core::types::{Instant, Namespace, ReqId, SegNo};
use cambiumdb_storage::Storage;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// What the pool has done so far, for monitoring and tests.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionStats {
    /// Compactors running (one per open namespace).
    pub compactors: usize,
    /// Compactors waiting for a grant.
    pub queued: usize,
    /// Grants outstanding.
    pub granted: usize,
    /// Grants handed out in total.
    pub grants: u64,
    /// `Released` reports in total.
    pub releases: u64,
    /// `Evict`s sent in total.
    pub evictions: u64,
    /// The resident index bytes the compactors last reported, summed.
    pub resident_bytes: u64,
    /// The largest `resident_bytes` seen right after a release and its evictions.
    pub max_resident_after_release: u64,
    /// Compactors that closed on their own (a permanent storage error, a bad encoding). They
    /// are not restarted: the namespace writes no checkpoints until it is reopened.
    pub closed: u64,
}

enum Msg {
    Committed(SegNo, Bytes),
    Grant,
    Evict,
    Stop,
}

type CompactorId = u64;

struct Member {
    tx: mpsc::UnboundedSender<Msg>,
    worker: usize,
}

/// The pool's bookkeeping: pure, so the unit tests below drive it directly. Each method returns
/// the messages to send.
struct PoolState {
    /// Grant slots, one per worker; `Some` holds the compactor granted.
    slots: Vec<Option<CompactorId>>,
    memory_bytes: u64,
    members: BTreeMap<CompactorId, Member>,
    queue: VecDeque<CompactorId>,
    /// Resident bytes by compactor, as last reported by `Released`.
    resident: BTreeMap<CompactorId, u64>,
    /// The grant number each compactor last received, for LRU eviction.
    granted_at: BTreeMap<CompactorId, u64>,
    next_id: CompactorId,
    stats: CompactionStats,
}

type Sends = Vec<(CompactorId, Msg)>;

impl PoolState {
    fn new(slots: usize, memory_bytes: u64) -> PoolState {
        PoolState {
            slots: vec![None; slots.max(1)],
            memory_bytes,
            members: BTreeMap::new(),
            queue: VecDeque::new(),
            resident: BTreeMap::new(),
            granted_at: BTreeMap::new(),
            next_id: 0,
            stats: CompactionStats::default(),
        }
    }

    fn join(&mut self, tx: mpsc::UnboundedSender<Msg>, worker: usize) -> CompactorId {
        let id = self.next_id;
        self.next_id += 1;
        self.members.insert(id, Member { tx, worker });
        id
    }

    fn holds(&self, id: CompactorId) -> bool {
        self.slots.contains(&Some(id))
    }

    fn want(&mut self, id: CompactorId) -> Sends {
        if self.members.contains_key(&id) && !self.holds(id) && !self.queue.contains(&id) {
            self.queue.push_back(id);
        }
        self.dispatch()
    }

    /// Grants to the first queued compactors whose worker slot is free.
    fn dispatch(&mut self) -> Sends {
        let mut sends = vec![];
        let mut i = 0;
        while i < self.queue.len() {
            let id = self.queue[i];
            let slot = self.members[&id].worker % self.slots.len();
            if self.slots[slot].is_some() {
                i += 1;
                continue;
            }
            self.queue.remove(i);
            self.slots[slot] = Some(id);
            self.stats.grants += 1;
            self.granted_at.insert(id, self.stats.grants);
            sends.push((id, Msg::Grant));
        }
        sends
    }

    fn free_slot_of(&mut self, id: CompactorId) {
        for s in &mut self.slots {
            if *s == Some(id) {
                *s = None;
            }
        }
    }

    /// `id` handed its grant back keeping `resident_bytes`: evict to the budget, then grant on.
    fn release(&mut self, id: CompactorId, resident_bytes: u64) -> Sends {
        self.free_slot_of(id);
        self.stats.releases += 1;
        self.resident.insert(id, resident_bytes);
        let mut sends = vec![];
        if self.memory_bytes == 0 {
            // Pure transient: drop every index, even one that estimates 0 bytes (an empty
            // namespace's), which the loop below would keep.
            self.resident.insert(id, 0);
            sends.push((id, Msg::Evict));
        }
        while self.total_resident() > self.memory_bytes {
            // A compactor holding a grant is building: its index is not resident, whatever
            // it last reported.
            let Some(&victim) = self
                .resident
                .iter()
                .filter(|(c, b)| **b > 0 && !self.slots.contains(&Some(**c)))
                .map(|(c, _)| c)
                .min_by_key(|c| self.granted_at.get(c).copied().unwrap_or(0))
            else {
                break;
            };
            self.resident.insert(victim, 0);
            sends.push((victim, Msg::Evict));
        }
        self.stats.evictions += sends.len() as u64;
        let total = self.total_resident();
        self.stats.max_resident_after_release = self.stats.max_resident_after_release.max(total);
        sends.extend(self.dispatch());
        sends
    }

    /// `id` stopped or closed: it gives back its grant and leaves the queue.
    fn leave(&mut self, id: CompactorId) -> Sends {
        self.members.remove(&id);
        self.queue.retain(|c| *c != id);
        self.resident.remove(&id);
        self.granted_at.remove(&id);
        self.free_slot_of(id);
        self.dispatch()
    }

    fn total_resident(&self) -> u64 {
        self.resident.values().sum()
    }

    fn stats(&self) -> CompactionStats {
        CompactionStats {
            compactors: self.members.len(),
            queued: self.queue.len(),
            granted: self.slots.iter().filter(|s| s.is_some()).count(),
            resident_bytes: self.total_resident(),
            ..self.stats.clone()
        }
    }
}

/// A worker thread's runtime. Dropping it ends the thread (its runtime drops with any task
/// still on it).
struct Worker {
    handle: tokio::runtime::Handle,
    _stop: oneshot::Sender<()>,
}

struct Shared {
    state: Mutex<PoolState>,
    storage: Arc<dyn Storage>,
    /// Empty: compactors run on the caller's runtime.
    workers: Vec<Worker>,
    next_worker: Mutex<usize>,
}

impl Shared {
    fn send(&self, sends: Sends) {
        let state = self.state.lock().unwrap();
        for (id, msg) in sends {
            if let Some(m) = state.members.get(&id) {
                // A closed channel means the task already ended; it leaves on its own.
                let _ = m.tx.send(msg);
            }
        }
    }

    fn update(&self, f: impl FnOnce(&mut PoolState) -> Sends) {
        let sends = f(&mut self.state.lock().unwrap());
        self.send(sends);
    }
}

/// The engine's pool of compactors. Clones share it; the worker threads end once the pool and
/// every compactor are dropped.
#[derive(Clone)]
pub(crate) struct CompactionPool {
    shared: Arc<Shared>,
}

impl CompactionPool {
    /// A pool of `workers` threads (0: run on the caller's runtime, one grant at a time) with
    /// `memory_bytes` of resident index budget.
    pub(crate) fn new(
        workers: usize,
        memory_bytes: u64,
        storage: Arc<dyn Storage>,
    ) -> CompactionPool {
        let workers: Vec<Worker> = (0..workers).map(spawn_worker).collect();
        // Worker threads get their own client; on the caller's runtime the owner's will do.
        let storage = match workers.is_empty() {
            true => storage,
            false => match storage.independent_client() {
                Ok(independent) => independent.unwrap_or(storage),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "no independent storage client for the compaction workers; \
                         sharing the owner's"
                    );
                    storage
                }
            },
        };
        CompactionPool {
            shared: Arc::new(Shared {
                state: Mutex::new(PoolState::new(workers.len(), memory_bytes)),
                storage,
                workers,
                next_worker: Mutex::new(0),
            }),
        }
    }

    /// Starts the compactor of `inbox`'s handle for `ns`, seeded from its owner's recovery
    /// (which carries the namespace's `log_retention`: a `config` that differs closes the
    /// compactor at once). Must be called within a tokio runtime when the pool has no worker
    /// threads.
    pub(crate) fn start(
        &self,
        ns: Namespace,
        config: CompactorConfig,
        seed: CompactorSeed,
        inbox: Inbox,
    ) {
        let Inbox { tx, rx } = inbox;
        let worker = {
            let mut next = self.shared.next_worker.lock().unwrap();
            let w = *next;
            *next = (w + 1) % self.shared.workers.len().max(1);
            w
        };
        let id = self.shared.state.lock().unwrap().join(tx, worker);
        let task = Task {
            id,
            ns: ns.clone(),
            pool: self.shared.clone(),
            storage: self.shared.storage.clone(),
            rx,
            in_flight: FuturesUnordered::new(),
            wake: None,
        };
        let run = task.run(config, seed);
        match self.shared.workers.get(worker) {
            Some(w) => drop(w.handle.spawn(run)),
            None => drop(tokio::spawn(run)),
        }
    }

    pub(crate) fn stats(&self) -> CompactionStats {
        self.shared.state.lock().unwrap().stats()
    }
}

fn spawn_worker(i: usize) -> Worker {
    let (handle_tx, handle_rx) = std::sync::mpsc::channel();
    let (stop, stopped) = oneshot::channel::<()>();
    std::thread::Builder::new()
        .name(format!("cambiumdb-compactor-{i}"))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build a compactor worker runtime");
            let _ = handle_tx.send(rt.handle().clone());
            // Runs the compactor tasks until the pool drops `stop`.
            let _ = rt.block_on(stopped);
        })
        .expect("spawn a compactor worker thread");
    Worker {
        handle: handle_rx.recv().expect("compactor worker runtime"),
        _stop: stop,
    }
}

/// One namespace's compactor, as its owner sees it: committed segments go in over a channel.
/// Dropping the handle stops the compactor.
pub(crate) struct CompactorHandle {
    tx: mpsc::UnboundedSender<Msg>,
}

/// The receiving end of a [`CompactorHandle`], until `CompactionPool::start` runs a compactor
/// on it. Messages sent before then wait in the channel; dropped unstarted, they are dropped.
pub(crate) struct Inbox {
    tx: mpsc::UnboundedSender<Msg>,
    rx: mpsc::UnboundedReceiver<Msg>,
}

impl CompactorHandle {
    /// A handle whose compactor starts later, on the returned inbox.
    pub(crate) fn new() -> (CompactorHandle, Inbox) {
        let (tx, rx) = mpsc::unbounded_channel();
        (CompactorHandle { tx: tx.clone() }, Inbox { tx, rx })
    }

    /// Slot `segment` landed holding `bytes`.
    pub(crate) fn notify(&self, segment: SegNo, bytes: Bytes) {
        let _ = self.tx.send(Msg::Committed(segment, bytes));
    }

    pub(crate) fn stop(&self) {
        let _ = self.tx.send(Msg::Stop);
    }
}

impl CommittedSink for CompactorHandle {
    fn committed(&mut self, segment: SegNo, bytes: Bytes) {
        self.notify(segment, bytes);
    }
}

impl Drop for CompactorHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

type StorageFuture = Pin<Box<dyn Future<Output = (ReqId, Result<StorageResponse, String>)> + Send>>;

/// Leaves the pool however the task ends, a panic included, so a grant is never stranded.
struct LeaveGuard {
    id: CompactorId,
    pool: Arc<Shared>,
}

impl Drop for LeaveGuard {
    fn drop(&mut self) {
        let id = self.id;
        self.pool.update(|s| s.leave(id));
    }
}

struct Task {
    id: CompactorId,
    ns: Namespace,
    pool: Arc<Shared>,
    storage: Arc<dyn Storage>,
    rx: mpsc::UnboundedReceiver<Msg>,
    in_flight: FuturesUnordered<StorageFuture>,
    wake: Option<Instant>,
}

/// Whether the task goes on after an output or an input.
enum Flow {
    Go,
    Stop,
}

impl Task {
    async fn run(mut self, config: CompactorConfig, seed: CompactorSeed) {
        let leave = LeaveGuard {
            id: self.id,
            pool: self.pool.clone(),
        };
        let clock = SystemClock::new();
        let (mut machine, initial) =
            Compactor::new_seeded(config, self.ns.clone(), clock.now(), seed);
        let mut flow = Flow::Go;
        for out in initial {
            flow = self.apply(out);
        }
        if matches!(flow, Flow::Go) {
            flow = self.drain(&mut machine);
        }
        while matches!(flow, Flow::Go) {
            let sleep = self.wake.map(|t| {
                let micros = t.0.saturating_sub(clock.now().0);
                Box::pin(tokio::time::sleep(Duration::from_micros(micros)))
            });
            let input = tokio::select! {
                msg = self.rx.recv() => match msg {
                    None | Some(Msg::Stop) => break,
                    Some(Msg::Committed(segment, bytes)) => CompactorInput::Committed {
                        segment,
                        bytes: Some(bytes),
                    },
                    Some(Msg::Grant) => CompactorInput::Grant,
                    Some(Msg::Evict) => CompactorInput::Evict,
                },
                Some((req, res)) = self.in_flight.next(), if !self.in_flight.is_empty() => {
                    match res {
                        Ok(resp) => CompactorInput::Storage { req, resp },
                        Err(msg) => {
                            tracing::error!(
                                ns = self.ns.as_str(),
                                %msg,
                                "compactor storage call panicked"
                            );
                            break;
                        }
                    }
                }
                _ = async { sleep.unwrap().await }, if sleep.is_some() => {
                    self.wake = None;
                    CompactorInput::Tick
                }
            };
            let now = clock.now();
            if let Err(p) = catch_unwind(AssertUnwindSafe(|| machine.handle(input, now))) {
                tracing::error!(
                    ns = self.ns.as_str(),
                    panic = %panic_message(p),
                    "compactor panicked"
                );
                break;
            }
            flow = self.drain(&mut machine);
            // A backend that answers at once (memory) would never make this task wait, and the
            // other compactors on this worker's thread would not run (not even to ask for a
            // grant) until its build ended: yield after every input.
            tokio::task::yield_now().await;
        }
        // Leave the pool first so the grant passes on, then let requests already sent finish:
        // none is cancelled mid-request.
        drop(leave);
        while self.in_flight.next().await.is_some() {}
    }

    fn drain(&mut self, machine: &mut Compactor) -> Flow {
        loop {
            match catch_unwind(AssertUnwindSafe(|| machine.poll())) {
                Ok(Some(out)) => {
                    if let Flow::Stop = self.apply(out) {
                        return Flow::Stop;
                    }
                }
                Ok(None) => return Flow::Go,
                Err(p) => {
                    tracing::error!(
                        ns = self.ns.as_str(),
                        panic = %panic_message(p),
                        "compactor panicked"
                    );
                    return Flow::Stop;
                }
            }
        }
    }

    fn apply(&mut self, out: CompactorOutput) -> Flow {
        let id = self.id;
        match out {
            CompactorOutput::Storage { req, request } => {
                let storage = self.storage.clone();
                self.in_flight.push(Box::pin(async move {
                    let r = AssertUnwindSafe(storage.execute(request))
                        .catch_unwind()
                        .await;
                    (req, r.map_err(panic_message))
                }));
            }
            CompactorOutput::WakeAt(t) => self.wake = Some(t),
            CompactorOutput::Notice(Notice::CheckpointSkipped {
                segment, reason, ..
            }) => tracing::warn!(
                ns = self.ns.as_str(),
                segment = segment.0,
                %reason,
                "compactor skipped a bad checkpoint"
            ),
            CompactorOutput::Notice(Notice::CompactorReloaded { reason }) => {
                tracing::warn!(ns = self.ns.as_str(), %reason, "compactor reloaded its index")
            }
            CompactorOutput::Notice(Notice::GcPass {
                floor,
                deleted,
                pinned_segments,
                pinned_bytes,
                live_bytes,
            }) => tracing::info!(
                ns = self.ns.as_str(),
                floor = floor.0,
                deleted,
                pinned_segments,
                pinned_bytes,
                live_bytes,
                "garbage collection pass"
            ),
            // Only owners restart recovery.
            CompactorOutput::Notice(
                Notice::RecoveryRestarted { .. } | Notice::RestartCapReached { .. },
            ) => {}
            CompactorOutput::WantGrant => self.pool.update(|s| s.want(id)),
            CompactorOutput::Released { resident_bytes } => {
                self.pool.update(|s| s.release(id, resident_bytes))
            }
            CompactorOutput::Closed { reason } => {
                // The owner goes on; this namespace writes no checkpoints until it reopens.
                tracing::error!(ns = self.ns.as_str(), ?reason, "compactor closed");
                self.pool.update(|s| {
                    s.stats.closed += 1;
                    vec![]
                });
                return Flow::Stop;
            }
        }
        Flow::Go
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(slots: usize, memory: u64, workers: &[usize]) -> (PoolState, Vec<CompactorId>) {
        let mut p = PoolState::new(slots, memory);
        let ids = workers
            .iter()
            .map(|w| p.join(mpsc::unbounded_channel().0, *w))
            .collect();
        (p, ids)
    }

    fn grants(sends: &Sends) -> Vec<CompactorId> {
        sends
            .iter()
            .filter(|(_, m)| matches!(m, Msg::Grant))
            .map(|(id, _)| *id)
            .collect()
    }

    fn evicts(sends: &Sends) -> Vec<CompactorId> {
        sends
            .iter()
            .filter(|(_, m)| matches!(m, Msg::Evict))
            .map(|(id, _)| *id)
            .collect()
    }

    #[test]
    fn one_slot_serves_fifo_and_requeues_behind_others() {
        let (mut p, ids) = pool(1, 0, &[0, 0, 0]);
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        assert_eq!(grants(&p.want(a)), vec![a]);
        assert!(grants(&p.want(b)).is_empty());
        assert!(grants(&p.want(c)).is_empty());
        // `a` asks again while holding: no second queue entry.
        assert!(grants(&p.want(a)).is_empty());
        assert_eq!(p.stats().queued, 2);
        // `a` releases and asks again: it goes behind `b` and `c`.
        assert_eq!(grants(&p.release(a, 0)), vec![b]);
        p.want(a);
        assert_eq!(grants(&p.release(b, 0)), vec![c]);
        assert_eq!(grants(&p.release(c, 0)), vec![a]);
    }

    #[test]
    fn at_most_one_grant_per_worker() {
        // a and c share worker 0, b is on worker 1.
        let (mut p, ids) = pool(2, 0, &[0, 1, 0]);
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        assert_eq!(grants(&p.want(a)), vec![a]);
        assert!(grants(&p.want(c)).is_empty(), "worker 0 is busy");
        assert_eq!(
            grants(&p.want(b)),
            vec![b],
            "b skips past c to free worker 1"
        );
        assert_eq!(p.stats().granted, 2);
        assert_eq!(grants(&p.release(a, 0)), vec![c]);
    }

    #[test]
    fn zero_budget_evicts_the_releaser_even_at_zero_bytes() {
        let (mut p, ids) = pool(1, 0, &[0]);
        p.want(ids[0]);
        assert_eq!(evicts(&p.release(ids[0], 0)), vec![ids[0]]);
        p.want(ids[0]);
        assert_eq!(evicts(&p.release(ids[0], 500)), vec![ids[0]]);
        assert_eq!(p.stats().resident_bytes, 0);
        assert_eq!(p.stats().evictions, 2);
    }

    #[test]
    fn evicts_least_recently_granted_to_the_budget() {
        let (mut p, ids) = pool(1, 250, &[0, 0, 0]);
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        p.want(a);
        assert!(evicts(&p.release(a, 100)).is_empty());
        p.want(b);
        assert!(evicts(&p.release(b, 100)).is_empty());
        p.want(c);
        // 300 > 250: `a`, granted longest ago, goes.
        assert_eq!(evicts(&p.release(c, 100)), vec![a]);
        assert_eq!(p.stats().resident_bytes, 200);
        // `a` rebuilds with a bigger index: `b` then `c` go, `a` (just granted) stays.
        p.want(a);
        assert_eq!(evicts(&p.release(a, 240)), vec![b, c]);
        assert_eq!(p.stats().resident_bytes, 240);
        // An index alone over the budget is evicted too.
        p.want(b);
        assert_eq!(evicts(&p.release(b, 300)), vec![a, b]);
        assert_eq!(p.stats().max_resident_after_release, 240);
    }

    #[test]
    fn eviction_skips_a_compactor_holding_a_grant() {
        // a on worker 0, b on worker 1; budget 250.
        let (mut p, ids) = pool(2, 250, &[0, 1]);
        let (a, b) = (ids[0], ids[1]);
        p.want(b);
        p.release(b, 100);
        p.want(b); // b builds again, still reported at 100 bytes
        p.want(a);
        // 300 > 250. b was granted longest ago but is building: a, the only idle index, goes.
        assert_eq!(evicts(&p.release(a, 200)), vec![a]);
        assert_eq!(p.stats().resident_bytes, 100);
    }

    #[test]
    fn leaving_frees_the_grant_and_the_queue() {
        let (mut p, ids) = pool(1, 0, &[0, 0, 0]);
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        p.want(a);
        p.want(b);
        p.want(c);
        assert!(grants(&p.leave(b)).is_empty(), "a still holds the slot");
        assert_eq!(grants(&p.leave(a)), vec![c]);
        assert_eq!(p.stats().compactors, 1);
        // A late want from a compactor that left is ignored.
        assert!(grants(&p.want(a)).is_empty());
        assert_eq!(p.stats().queued, 0);
    }
}
