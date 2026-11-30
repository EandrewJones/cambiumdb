//! Mechanical tokio driver: pumps a `StateMachine`, executes its storage
//! requests, delivers its wake-ups and resolves client calls. It makes no
//! decisions: no retries, no backoff, no interpretation of responses.
use futures::stream::{FuturesUnordered, StreamExt};
use grovefs_core::owner::{CloseReason, Input, Output, StateMachine};
use grovefs_core::types::{ClientTag, Instant, Op, Outcome, ReqId};
use grovefs_storage::Storage;
use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// Source of monotonic time for the state machine.
pub trait Clock: Send + Sync {
    fn now(&self) -> Instant;
}

/// Monotonic microseconds since construction, on tokio's clock so paused-time
/// tests are deterministic.
pub struct SystemClock {
    start: tokio::time::Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        SystemClock {
            start: tokio::time::Instant::now(),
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
}

/// The state machine closed; every pending and future call fails with this.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Closed {
    pub reason: CloseReason,
}

impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "engine closed: {:?}", self.reason)
    }
}

impl std::error::Error for Closed {}

type QueryFn<M> = Box<dyn FnOnce(&M) + Send>;

enum Command<M> {
    Submit {
        op: Op,
        tag: ClientTag,
        reply: oneshot::Sender<Outcome>,
    },
    Query(QueryFn<M>),
}

struct Shared {
    closed: Mutex<Option<CloseReason>>,
    next_tag: AtomicU64,
}

pub struct DriverHandle<M> {
    tx: mpsc::UnboundedSender<Command<M>>,
    shared: Arc<Shared>,
    _m: PhantomData<fn() -> M>,
}

impl Shared {
    fn closed_err(&self) -> Closed {
        let reason = self
            .closed
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| CloseReason::StoragePermanent("driver task ended".into()));
        Closed { reason }
    }
}

impl<M> DriverHandle<M> {
    pub fn closed(&self) -> Option<CloseReason> {
        self.shared.closed.lock().unwrap().clone()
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

    /// Run `f` against the machine inside the driver task.
    pub fn query<R: Send + 'static>(
        &self,
        f: impl FnOnce(&M) -> R + Send + 'static,
    ) -> impl Future<Output = Result<R, Closed>> + 'static {
        let (reply, rx) = oneshot::channel();
        let cmd = Command::Query(Box::new(move |m: &M| {
            let _ = reply.send(f(m));
        }));
        let sent = self.tx.send(cmd).is_ok();
        let shared = self.shared.clone();
        async move {
            if !sent {
                return Err(shared.closed_err());
            }
            rx.await.map_err(|_| shared.closed_err())
        }
    }
}

pub struct Driver;

type StorageFuture =
    Pin<Box<dyn Future<Output = (ReqId, grovefs_core::storage::StorageResponse)> + Send>>;

impl Driver {
    pub fn spawn<M: StateMachine + Send + 'static>(
        machine: M,
        initial: Vec<Output>,
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
    ) -> DriverHandle<M> {
        let (tx, rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            closed: Mutex::new(None),
            next_tag: AtomicU64::new(1),
        });
        let task = Task {
            machine,
            storage,
            clock,
            shared: shared.clone(),
            rx,
            pending: HashMap::new(),
            in_flight: FuturesUnordered::new(),
            wake: None,
        };
        tokio::spawn(task.run(initial));
        DriverHandle {
            tx,
            shared,
            _m: PhantomData,
        }
    }
}

struct Task<M> {
    machine: M,
    storage: Arc<dyn Storage>,
    clock: Arc<dyn Clock>,
    shared: Arc<Shared>,
    rx: mpsc::UnboundedReceiver<Command<M>>,
    pending: HashMap<ClientTag, oneshot::Sender<Outcome>>,
    in_flight: FuturesUnordered<StorageFuture>,
    wake: Option<Instant>,
}

impl<M: StateMachine + Send + 'static> Task<M> {
    /// Handles one output. Returns false once the machine has closed.
    fn apply(&mut self, out: Output) -> bool {
        match out {
            Output::Storage { req, request } => {
                let storage = self.storage.clone();
                self.in_flight.push(Box::pin(
                    async move { (req, storage.execute(request).await) },
                ));
            }
            Output::Ack { tag, outcome } => {
                if let Some(reply) = self.pending.remove(&tag) {
                    let _ = reply.send(outcome);
                }
            }
            Output::WakeAt(t) => self.wake = Some(t),
            Output::Closed { reason } => {
                *self.shared.closed.lock().unwrap() = Some(reason);
                return false;
            }
        }
        true
    }

    /// Drains the machine's outputs. Returns false once it has closed.
    fn drain(&mut self) -> bool {
        while let Some(out) = self.machine.poll() {
            if !self.apply(out) {
                return false;
            }
        }
        true
    }

    fn feed(&mut self, input: Input) -> bool {
        let now = self.clock.now();
        self.machine.handle(input, now);
        self.drain()
    }

    async fn run(mut self, initial: Vec<Output>) {
        for out in initial {
            if !self.apply(out) {
                return;
            }
        }
        if !self.drain() {
            return;
        }
        loop {
            let sleep = self.wake.map(|t| {
                let micros = t.0.saturating_sub(self.clock.now().0);
                Box::pin(tokio::time::sleep(Duration::from_micros(micros)))
            });
            let alive = tokio::select! {
                cmd = self.rx.recv() => match cmd {
                    None => return,
                    Some(Command::Submit { op, tag, reply }) => {
                        self.pending.insert(tag, reply);
                        self.feed(Input::Submit { op, tag })
                    }
                    Some(Command::Query(f)) => {
                        f(&self.machine);
                        true
                    }
                },
                Some((req, resp)) = self.in_flight.next(), if !self.in_flight.is_empty() => {
                    self.feed(Input::Storage { req, resp })
                }
                _ = async { sleep.unwrap().await }, if sleep.is_some() => {
                    self.wake = None;
                    self.feed(Input::Tick)
                }
            };
            if !alive {
                return;
            }
        }
    }
}
