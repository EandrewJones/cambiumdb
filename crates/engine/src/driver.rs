//! Mechanical tokio driver: pumps a `StateMachine`, executes its storage
//! requests, delivers its wake-ups and resolves client calls. It makes no
//! decisions: no retries, no backoff, no interpretation of responses.
use bytes::Bytes;
use cambiumdb_core::owner::{CloseReason, Input, Notice, Output, StateMachine};
use cambiumdb_core::storage::StorageResponse;
use cambiumdb_core::types::{ClientTag, Instant, Op, Outcome, ReqId, SegNo};
use cambiumdb_storage::Storage;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
// Wall-clock time for timings; `Instant` here is the state machine's own clock type.
use std::time::Instant as WallInstant;
use tokio::sync::{mpsc, oneshot};

/// Source of monotonic time for the state machine.
pub trait Clock: Send + Sync {
    fn now(&self) -> Instant;
    /// Wall-clock Unix milliseconds, fed to the state machine as `Input::WallClock`.
    fn unix_ms(&self) -> u64;
}

/// Monotonic microseconds since construction, on tokio's clock so paused-time
/// tests are deterministic.
///
/// Wall time is read from `SystemTime` once, at construction, and advanced by the monotonic
/// elapsed time, so it never steps backwards.
pub struct SystemClock {
    start: tokio::time::Instant,
    start_unix_ms: u64,
}

impl SystemClock {
    pub fn new() -> Self {
        SystemClock {
            start: tokio::time::Instant::now(),
            start_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant(self.start.elapsed().as_micros() as u64)
    }

    fn unix_ms(&self) -> u64 {
        self.start_unix_ms + self.start.elapsed().as_millis() as u64
    }
}

/// Why the driver stopped serving calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClosedBy {
    /// The state machine decided to close.
    Owner(CloseReason),
    /// The driver itself stopped: a panic, or shutdown after the last handle dropped.
    Driver(String),
}

/// The driver closed; every pending and future call fails with this.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Closed {
    pub reason: ClosedBy,
}

impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "engine closed: {:?}", self.reason)
    }
}

impl std::error::Error for Closed {}

/// Why a `query` failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    Closed(Closed),
    /// The query closure panicked; the driver keeps running.
    Panicked(String),
}

impl std::fmt::Display for QueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryError::Closed(c) => c.fmt(f),
            QueryError::Panicked(m) => write!(f, "query panicked: {m}"),
        }
    }
}

impl std::error::Error for QueryError {}

type QueryFn<M> = Box<dyn FnOnce(&M) + Send>;

enum Command<M> {
    Submit {
        op: Op,
        tag: ClientTag,
        reply: oneshot::Sender<Outcome>,
    },
    Query(QueryFn<M>),
}

/// Time spent in one recovery phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhaseSpan {
    pub phase: &'static str,
    /// Wall time from entering the phase to leaving it.
    pub wall: Duration,
    /// The part of `wall` spent inside `StateMachine::handle` (decoding, indexing); the
    /// rest is mostly waiting on storage.
    pub in_handle: Duration,
}

/// Per-phase timings of recovery, in the order the phases ran.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryTimings {
    pub phases: Vec<PhaseSpan>,
}

impl RecoveryTimings {
    pub fn total(&self) -> Duration {
        self.phases.iter().map(|p| p.wall).sum()
    }

    pub fn get(&self, phase: &str) -> Option<&PhaseSpan> {
        self.phases.iter().find(|p| p.phase == phase)
    }
}

/// Watches `phase_of` after every feed and records a span per recovery phase.
struct PhaseTracker<M> {
    phase_of: fn(&M) -> &'static str,
    current: &'static str,
    entered: WallInstant,
    in_handle: Duration,
    spans: Vec<PhaseSpan>,
}

impl<M> PhaseTracker<M> {
    fn new(phase_of: fn(&M) -> &'static str, machine: &M) -> Self {
        PhaseTracker {
            phase_of,
            current: phase_of(machine),
            entered: WallInstant::now(),
            in_handle: Duration::ZERO,
            spans: Vec::new(),
        }
    }

    fn is_final(phase: &str) -> bool {
        phase == "serving" || phase == "closed"
    }

    /// Closes the current span if the phase changed; `Some` once recovery is over.
    fn observe(&mut self, machine: &M) -> Option<RecoveryTimings> {
        let next = (self.phase_of)(machine);
        if next == self.current {
            return None;
        }
        let now = WallInstant::now();
        self.spans.push(PhaseSpan {
            phase: self.current,
            wall: now - self.entered,
            in_handle: self.in_handle,
        });
        self.current = next;
        self.entered = now;
        self.in_handle = Duration::ZERO;
        if Self::is_final(next) {
            return Some(RecoveryTimings {
                phases: std::mem::take(&mut self.spans),
            });
        }
        None
    }
}

struct Shared {
    closed: Mutex<Option<ClosedBy>>,
    timings: Mutex<Option<RecoveryTimings>>,
    next_tag: AtomicU64,
}

impl Shared {
    /// Records the first close reason; later ones are ignored.
    fn set_closed(&self, reason: ClosedBy) {
        let mut g = self.closed.lock().unwrap();
        if g.is_none() {
            *g = Some(reason);
        }
    }

    fn closed_err(&self) -> Closed {
        let reason = self
            .closed
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| ClosedBy::Driver("driver task ended".into()));
        Closed { reason }
    }
}

pub(crate) fn panic_message(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic".to_string()
    }
}

/// Where the driver sends the owner's `Output::Committed`: the namespace's compactor. The
/// driver drops it when it stops, before draining its in-flight requests.
pub trait CommittedSink: Send {
    /// Slot `segment` landed holding `bytes`.
    fn committed(&mut self, segment: SegNo, bytes: Bytes);
}

/// Dropping the last handle shuts the driver down: it stops accepting
/// commands and lets in-flight storage requests finish.
pub struct DriverHandle<M> {
    tx: mpsc::UnboundedSender<Command<M>>,
    shared: Arc<Shared>,
    _m: PhantomData<fn() -> M>,
}

impl<M> DriverHandle<M> {
    pub fn closed(&self) -> Option<ClosedBy> {
        self.shared.closed.lock().unwrap().clone()
    }

    /// Per-phase recovery timings; `None` until recovery finishes, or if the driver was
    /// spawned without `spawn_with_phases`.
    pub fn recovery_timings(&self) -> Option<RecoveryTimings> {
        self.shared.timings.lock().unwrap().clone()
    }

    pub fn submit(&self, op: Op) -> impl Future<Output = Result<Outcome, Closed>> + 'static {
        let tag = ClientTag(self.shared.next_tag.fetch_add(1, Ordering::Relaxed));
        let (reply, rx) = oneshot::channel();
        let sent = self.tx.send(Command::Submit { op, tag, reply }).is_ok();
        let shared = self.shared.clone();
        async move {
            if !sent {
                return Err(shared.closed_err());
            }
            rx.await.map_err(|_| shared.closed_err())
        }
    }

    /// Run `f` against the machine inside the driver task. A panic in `f`
    /// fails only this call.
    pub fn query<R: Send + 'static>(
        &self,
        f: impl FnOnce(&M) -> R + Send + 'static,
    ) -> impl Future<Output = Result<R, QueryError>> + 'static {
        let (reply, rx) = oneshot::channel();
        let cmd = Command::Query(Box::new(move |m: &M| {
            let r = catch_unwind(AssertUnwindSafe(|| f(m))).map_err(panic_message);
            let _ = reply.send(r);
        }));
        let sent = self.tx.send(cmd).is_ok();
        let shared = self.shared.clone();
        async move {
            if !sent {
                return Err(QueryError::Closed(shared.closed_err()));
            }
            match rx.await {
                Ok(Ok(r)) => Ok(r),
                Ok(Err(msg)) => Err(QueryError::Panicked(msg)),
                Err(_) => Err(QueryError::Closed(shared.closed_err())),
            }
        }
    }
}

pub struct Driver;

type StorageFuture = Pin<Box<dyn Future<Output = (ReqId, Result<StorageResponse, String>)> + Send>>;

impl Driver {
    pub fn spawn<M: StateMachine<Input = Input, Output = Output> + Send + 'static>(
        machine: M,
        initial: Vec<Output>,
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
    ) -> DriverHandle<M> {
        Self::spawn_inner(machine, initial, storage, clock, None, None)
    }

    /// Like `spawn`, and also records wall and in-`handle` time per phase, as named by
    /// `phase_of`, until it first returns `"serving"` or `"closed"`.
    pub fn spawn_with_phases<M: StateMachine<Input = Input, Output = Output> + Send + 'static>(
        machine: M,
        initial: Vec<Output>,
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        phase_of: fn(&M) -> &'static str,
    ) -> DriverHandle<M> {
        Self::spawn_inner(machine, initial, storage, clock, Some(phase_of), None)
    }

    /// Like `spawn_with_phases`, and also hands every `Output::Committed` to `sink`. Without a
    /// sink the driver drops them.
    pub fn spawn_with_sink<M: StateMachine<Input = Input, Output = Output> + Send + 'static>(
        machine: M,
        initial: Vec<Output>,
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        phase_of: fn(&M) -> &'static str,
        sink: Box<dyn CommittedSink>,
    ) -> DriverHandle<M> {
        Self::spawn_inner(machine, initial, storage, clock, Some(phase_of), Some(sink))
    }

    fn spawn_inner<M: StateMachine<Input = Input, Output = Output> + Send + 'static>(
        machine: M,
        initial: Vec<Output>,
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        phase_of: Option<fn(&M) -> &'static str>,
        sink: Option<Box<dyn CommittedSink>>,
    ) -> DriverHandle<M> {
        let (tx, rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            closed: Mutex::new(None),
            timings: Mutex::new(None),
            next_tag: AtomicU64::new(1),
        });
        let tracker = phase_of.map(|f| PhaseTracker::new(f, &machine));
        let task = Task {
            tracker,
            machine,
            storage,
            clock,
            shared: shared.clone(),
            rx,
            pending: HashMap::new(),
            in_flight: FuturesUnordered::new(),
            wake: None,
            sink,
        };
        tokio::spawn(task.run(initial));
        DriverHandle {
            tx,
            shared,
            _m: PhantomData,
        }
    }
}

/// Fallback for an unexpected unwind (e.g. a panicking `Clock`): records the
/// close reason before the task's pending replies are dropped.
struct CloseGuard(Arc<Shared>);

impl Drop for CloseGuard {
    fn drop(&mut self) {
        let why = if std::thread::panicking() {
            "panic in driver task"
        } else {
            "driver task ended"
        };
        self.0.set_closed(ClosedBy::Driver(why.into()));
    }
}

struct Task<M> {
    tracker: Option<PhaseTracker<M>>,
    machine: M,
    storage: Arc<dyn Storage>,
    clock: Arc<dyn Clock>,
    shared: Arc<Shared>,
    rx: mpsc::UnboundedReceiver<Command<M>>,
    pending: HashMap<ClientTag, oneshot::Sender<Outcome>>,
    in_flight: FuturesUnordered<StorageFuture>,
    wake: Option<Instant>,
    sink: Option<Box<dyn CommittedSink>>,
}

impl<M: StateMachine<Input = Input, Output = Output> + Send + 'static> Task<M> {
    /// Handles one output. `Some(reason)` means the driver must stop.
    fn apply(&mut self, out: Output) -> Option<ClosedBy> {
        match out {
            Output::Storage { req, request } => {
                let storage = self.storage.clone();
                self.in_flight.push(Box::pin(async move {
                    let r = AssertUnwindSafe(storage.execute(request))
                        .catch_unwind()
                        .await;
                    (req, r.map_err(panic_message))
                }));
            }
            Output::Ack { tag, outcome } => {
                if let Some(reply) = self.pending.remove(&tag) {
                    let _ = reply.send(outcome);
                }
            }
            Output::WakeAt(t) => self.wake = Some(t),
            Output::Closed { reason } => return Some(ClosedBy::Owner(reason)),
            Output::Notice(Notice::CheckpointSkipped {
                segment, reason, ..
            }) => {
                tracing::warn!(segment = segment.0, %reason, "skipped a bad checkpoint")
            }
            // Only compactors emit these two; their own task logs them (`compaction`).
            Output::Notice(Notice::CompactorReloaded { reason }) => {
                tracing::warn!(%reason, "compactor reloaded its index")
            }
            Output::Notice(Notice::GcPass { .. }) => {}
            Output::Notice(Notice::RecoveryRestarted {
                cause,
                suspect,
                marker,
            }) => tracing::info!(
                ?cause,
                suspect = suspect.0,
                floor = marker.0 .0,
                "recovery restarted: history it read was trimmed"
            ),
            Output::Notice(Notice::RestartCapReached {
                cause,
                suspect,
                marker,
            }) => tracing::warn!(
                ?cause,
                suspect = suspect.0,
                floor = marker.0 .0,
                "recovery gave up: history trimmed under it max_recovery_restarts times"
            ),
            Output::Committed { segment, bytes } => {
                if let Some(sink) = &mut self.sink {
                    sink.committed(segment, bytes);
                }
            }
        }
        None
    }

    fn drain(&mut self) -> Option<ClosedBy> {
        loop {
            let out = match catch_unwind(AssertUnwindSafe(|| self.machine.poll())) {
                Ok(Some(out)) => out,
                Ok(None) => return None,
                Err(p) => return Some(ClosedBy::Driver(format!("panic: {}", panic_message(p)))),
            };
            if let Some(r) = self.apply(out) {
                return Some(r);
            }
        }
    }

    /// Feeds `Input::WallClock` and then `input`, so the machine sees the current wall time
    /// before every `Submit` and `Tick`. It keeps the maximum wall time it has seen.
    fn feed_timed(&mut self, input: Input) -> Option<ClosedBy> {
        let unix_ms = self.clock.unix_ms();
        self.feed(Input::WallClock { unix_ms })
            .or_else(|| self.feed(input))
    }

    fn feed(&mut self, input: Input) -> Option<ClosedBy> {
        let now = self.clock.now();
        let started = WallInstant::now();
        let handled = catch_unwind(AssertUnwindSafe(|| self.machine.handle(input, now)));
        if let Some(t) = &mut self.tracker {
            t.in_handle += started.elapsed();
        }
        if let Err(p) = handled {
            return Some(ClosedBy::Driver(format!("panic: {}", panic_message(p))));
        }
        let stop = self.drain();
        self.observe_phase();
        stop
    }

    /// Publishes the timings the moment recovery ends, before any later command runs.
    fn observe_phase(&mut self) {
        if let Some(t) = &mut self.tracker {
            if let Some(timings) = t.observe(&self.machine) {
                *self.shared.timings.lock().unwrap() = Some(timings);
                // Recovery is over: later feeds are not timed.
                self.tracker = None;
            }
        }
    }

    /// Publishes the reason, fails every pending call, stops accepting
    /// commands, then lets in-flight storage requests finish. A put is never
    /// cancelled mid-request; its response is discarded.
    async fn shutdown(&mut self, reason: ClosedBy) {
        self.shared.set_closed(reason);
        // The compactor stops with the owner.
        self.sink = None;
        self.pending.clear();
        self.rx.close();
        // Commands already buffered would otherwise wait out the drain; dropping
        // them fails their callers with the reason published above.
        while self.rx.try_recv().is_ok() {}
        while self.in_flight.next().await.is_some() {}
    }

    async fn run(mut self, initial: Vec<Output>) {
        let _guard = CloseGuard(self.shared.clone());
        let mut stop = None;
        for out in initial {
            if let Some(r) = self.apply(out) {
                stop = Some(r);
                break;
            }
        }
        if stop.is_none() {
            stop = self.drain();
        }
        self.observe_phase();
        while stop.is_none() {
            let sleep = self.wake.map(|t| {
                let micros = t.0.saturating_sub(self.clock.now().0);
                Box::pin(tokio::time::sleep(Duration::from_micros(micros)))
            });
            stop = tokio::select! {
                cmd = self.rx.recv() => match cmd {
                    None => Some(ClosedBy::Driver("shut down".into())),
                    Some(Command::Submit { op, tag, reply }) => {
                        self.pending.insert(tag, reply);
                        self.feed_timed(Input::Submit { op, tag })
                    }
                    Some(Command::Query(f)) => {
                        f(&self.machine);
                        None
                    }
                },
                Some((req, res)) = self.in_flight.next(), if !self.in_flight.is_empty() => {
                    match res {
                        Ok(resp) => self.feed(Input::Storage { req, resp }),
                        Err(msg) => Some(ClosedBy::Driver(format!("panic: {msg}"))),
                    }
                }
                _ = async { sleep.unwrap().await }, if sleep.is_some() => {
                    self.wake = None;
                    self.feed_timed(Input::Tick)
                }
            };
        }
        if let Some(reason) = stop {
            self.shutdown(reason).await;
        }
    }
}
