use async_trait::async_trait;
use bytes::Bytes;
use cambiumdb_core::owner::{CloseReason, Input, Output, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use cambiumdb_engine::driver::{
    Clock, ClosedBy, CommittedSink, Driver, DriverHandle, QueryError, SystemClock,
};
use cambiumdb_storage::Storage;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

type Script = Box<dyn FnMut(&Input, &mut VecDeque<Output>) + Send>;

struct MockMachine {
    inputs: Vec<Input>,
    queue: VecDeque<Output>,
    script: Script,
}

impl MockMachine {
    fn new(script: Script) -> Self {
        MockMachine {
            inputs: vec![],
            queue: VecDeque::new(),
            script,
        }
    }
}

impl StateMachine for MockMachine {
    type Input = Input;
    type Output = Output;

    fn handle(&mut self, input: Input, _now: Instant) {
        (self.script)(&input, &mut self.queue);
        self.inputs.push(input);
    }
    fn poll(&mut self) -> Option<Output> {
        self.queue.pop_front()
    }
}

struct CountingStorage {
    calls: AtomicUsize,
}

#[async_trait]
impl Storage for CountingStorage {
    async fn execute(&self, _req: StorageRequest) -> StorageResponse {
        self.calls.fetch_add(1, Ordering::SeqCst);
        StorageResponse::Put(Ok(PutOutcome::Created))
    }
}

fn storage() -> Arc<CountingStorage> {
    Arc::new(CountingStorage {
        calls: AtomicUsize::new(0),
    })
}

fn clock() -> Arc<dyn Clock> {
    Arc::new(SystemClock::new())
}

fn put(n: u8) -> StorageRequest {
    StorageRequest::PutIfAbsent {
        key: Key::new(format!("k{n}")).unwrap(),
        bytes: Bytes::from_static(b"x"),
    }
}

fn op(n: u8) -> Op {
    Op {
        op_id: OpId::new(0, [n; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::new(),
        reads: BTreeMap::new(),
    }
}

#[tokio::test]
async fn each_storage_output_executes_exactly_once() {
    let st = storage();
    let initial = (0..5)
        .map(|i| Output::Storage {
            req: ReqId(i),
            request: put(i as u8),
        })
        .collect();
    let h = Driver::spawn(
        MockMachine::new(Box::new(|_, _| {})),
        initial,
        st.clone(),
        clock(),
    );
    // Wait until all five responses have been fed back.
    wait_for_inputs(&h, 5).await;
    assert_eq!(st.calls.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn storage_response_is_fed_back_with_same_req_id() {
    let initial = vec![Output::Storage {
        req: ReqId(42),
        request: put(1),
    }];
    let h = Driver::spawn(
        MockMachine::new(Box::new(|_, _| {})),
        initial,
        storage(),
        clock(),
    );
    wait_for_inputs(&h, 1).await;
    let inputs = h.query(|m: &MockMachine| m.inputs.clone()).await.unwrap();
    assert_eq!(
        inputs,
        vec![Input::Storage {
            req: ReqId(42),
            resp: StorageResponse::Put(Ok(PutOutcome::Created))
        }]
    );
}

#[tokio::test]
async fn ack_resolves_the_matching_submit() {
    // Hold the first submit; when the second arrives, ack second then first.
    let mut held: Option<ClientTag> = None;
    let script: Script = Box::new(move |input, q| {
        if let Input::Submit { tag, .. } = input {
            match held.take() {
                None => held = Some(*tag),
                Some(first) => {
                    q.push_back(Output::Ack {
                        tag: *tag,
                        outcome: Outcome::Committed { seq: Seq(2) },
                    });
                    q.push_back(Output::Ack {
                        tag: first,
                        outcome: Outcome::Committed { seq: Seq(1) },
                    });
                }
            }
        }
    });
    let h = Driver::spawn(MockMachine::new(script), vec![], storage(), clock());
    assert_eq!(h.recovery_timings(), None);
    let a = h.submit(op(1));
    let b = h.submit(op(2));
    let (a, b) = tokio::join!(a, b);
    assert_eq!(a.unwrap(), Outcome::Committed { seq: Seq(1) });
    assert_eq!(b.unwrap(), Outcome::Committed { seq: Seq(2) });
}

#[tokio::test(start_paused = true)]
async fn wake_at_produces_one_tick_after_deadline() {
    let c = clock();
    let initial = vec![Output::WakeAt(Instant(1_000_000))];
    let h = Driver::spawn(MockMachine::new(Box::new(|_, _| {})), initial, storage(), c);
    let ticks = |h: &cambiumdb_engine::driver::DriverHandle<MockMachine>| {
        h.query(|m: &MockMachine| m.inputs.iter().filter(|i| **i == Input::Tick).count())
    };
    tokio::time::sleep(Duration::from_millis(999)).await;
    assert_eq!(ticks(&h).await.unwrap(), 0);
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(ticks(&h).await.unwrap(), 1);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(ticks(&h).await.unwrap(), 1);
}

#[tokio::test]
async fn closed_fails_pending_and_future_submits() {
    let script: Script = Box::new(|input, q| {
        if let Input::Submit { .. } = input {
            q.push_back(Output::Closed {
                reason: CloseReason::Fenced,
            });
        }
    });
    let h = Driver::spawn(MockMachine::new(script), vec![], storage(), clock());
    let fenced = ClosedBy::Owner(CloseReason::Fenced);
    let err = within(h.submit(op(1))).await.unwrap_err();
    assert_eq!(err.reason, fenced);
    assert_eq!(h.closed(), Some(fenced.clone()));
    assert_eq!(within(h.submit(op(2))).await.unwrap_err().reason, fenced);
    assert_eq!(
        within(h.query(|_m: &MockMachine| 1)).await.unwrap_err(),
        QueryError::Closed(cambiumdb_engine::driver::Closed { reason: fenced })
    );
}

#[tokio::test]
async fn query_sees_machine_state() {
    let script: Script = Box::new(|_, _| {});
    let h = Driver::spawn(MockMachine::new(script), vec![], storage(), clock());
    let _ = h.query(|_m: &MockMachine| ()).await;
    let n = h.query(|m: &MockMachine| m.inputs.len()).await.unwrap();
    assert_eq!(n, 0);
}

const LIMIT: Duration = Duration::from_secs(5);

async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(LIMIT, f).await.expect("timed out")
}

async fn wait_for_inputs(h: &DriverHandle<MockMachine>, n: usize) {
    tokio::time::timeout(LIMIT, async {
        while h.query(|m: &MockMachine| m.inputs.len()).await.unwrap() < n {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for inputs");
}

async fn eventually(what: &str, f: impl Fn() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !f() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// Each request announces itself, then waits for the gate before completing.
struct GatedStorage {
    started: AtomicUsize,
    completed: AtomicUsize,
    gate: tokio::sync::Semaphore,
}

impl GatedStorage {
    fn new() -> Arc<Self> {
        Arc::new(GatedStorage {
            started: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            gate: tokio::sync::Semaphore::new(0),
        })
    }
}

#[async_trait]
impl Storage for GatedStorage {
    async fn execute(&self, _req: StorageRequest) -> StorageResponse {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.gate.acquire().await.unwrap().forget();
        self.completed.fetch_add(1, Ordering::SeqCst);
        StorageResponse::Put(Ok(PutOutcome::Created))
    }
}

fn puts(n: u64) -> Vec<Output> {
    (0..n)
        .map(|i| Output::Storage {
            req: ReqId(i),
            request: put(i as u8),
        })
        .collect()
}

#[tokio::test]
async fn storage_requests_run_concurrently() {
    // Every request blocks until all N have started; serial execution deadlocks.
    struct BarrierStorage(tokio::sync::Barrier);
    #[async_trait]
    impl Storage for BarrierStorage {
        async fn execute(&self, _req: StorageRequest) -> StorageResponse {
            self.0.wait().await;
            StorageResponse::Put(Ok(PutOutcome::Created))
        }
    }
    let st = Arc::new(BarrierStorage(tokio::sync::Barrier::new(4)));
    let h = Driver::spawn(MockMachine::new(Box::new(|_, _| {})), puts(4), st, clock());
    wait_for_inputs(&h, 4).await;
}

#[tokio::test]
async fn handle_drop_drains_inflight_then_closes() {
    let st = GatedStorage::new();
    let h = Driver::spawn(
        MockMachine::new(Box::new(|_, _| {})),
        puts(3),
        st.clone(),
        clock(),
    );
    eventually("requests to start", || {
        st.started.load(Ordering::SeqCst) == 3
    })
    .await;
    drop(h);
    // Shutdown must not cancel the puts: releasing the gate lets all finish.
    tokio::task::yield_now().await;
    assert_eq!(st.completed.load(Ordering::SeqCst), 0);
    st.gate.add_permits(3);
    eventually("in-flight puts to complete", || {
        st.completed.load(Ordering::SeqCst) == 3
    })
    .await;
}

#[tokio::test]
async fn owner_close_drains_inflight_and_fails_callers_promptly() {
    let st = GatedStorage::new();
    let script: Script = Box::new(|input, q| {
        if let Input::Submit { .. } = input {
            q.push_back(Output::Closed {
                reason: CloseReason::Fenced,
            });
        }
    });
    let h = Driver::spawn(MockMachine::new(script), puts(2), st.clone(), clock());
    eventually("requests to start", || {
        st.started.load(Ordering::SeqCst) == 2
    })
    .await;
    // The caller fails while the puts are still blocked.
    let err = tokio::time::timeout(LIMIT, h.submit(op(1)))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.reason, ClosedBy::Owner(CloseReason::Fenced));
    assert_eq!(st.completed.load(Ordering::SeqCst), 0);
    st.gate.add_permits(2);
    eventually("in-flight puts to complete", || {
        st.completed.load(Ordering::SeqCst) == 2
    })
    .await;
}

#[tokio::test]
async fn machine_panic_sets_driver_closed_reason() {
    let script: Script = Box::new(|input, _| {
        if let Input::Submit { .. } = input {
            panic!("boom");
        }
    });
    let h = Driver::spawn(MockMachine::new(script), vec![], storage(), clock());
    let err = within(h.submit(op(1))).await.unwrap_err();
    assert_eq!(err.reason, ClosedBy::Driver("panic: boom".into()));
    assert_eq!(h.closed(), Some(ClosedBy::Driver("panic: boom".into())));
    assert_eq!(
        within(h.submit(op(2))).await.unwrap_err().reason,
        ClosedBy::Driver("panic: boom".into())
    );
}

#[tokio::test]
async fn storage_panic_sets_driver_closed_reason() {
    struct PanicStorage;
    #[async_trait]
    impl Storage for PanicStorage {
        async fn execute(&self, _req: StorageRequest) -> StorageResponse {
            panic!("disk on fire");
        }
    }
    let h = Driver::spawn(
        MockMachine::new(Box::new(|_, _| {})),
        puts(1),
        Arc::new(PanicStorage),
        clock(),
    );
    let err = tokio::time::timeout(LIMIT, h.submit(op(1)))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.reason, ClosedBy::Driver("panic: disk on fire".into()));
}

#[tokio::test]
async fn query_panic_does_not_kill_loop() {
    let h = Driver::spawn(
        MockMachine::new(Box::new(|_, _| {})),
        vec![],
        storage(),
        clock(),
    );
    let err = within(h.query(|_m: &MockMachine| -> u8 { panic!("bad query") }))
        .await
        .unwrap_err();
    assert_eq!(err, QueryError::Panicked("bad query".into()));
    assert_eq!(h.closed(), None);
    assert_eq!(
        within(h.query(|m: &MockMachine| m.inputs.len()))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn later_wake_at_replaces_earlier() {
    let initial = vec![
        Output::WakeAt(Instant(1_000_000)),
        Output::WakeAt(Instant(5_000_000)),
    ];
    let h = Driver::spawn(
        MockMachine::new(Box::new(|_, _| {})),
        initial,
        storage(),
        clock(),
    );
    let ticks = |h: &DriverHandle<MockMachine>| {
        h.query(|m: &MockMachine| m.inputs.iter().filter(|i| **i == Input::Tick).count())
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(ticks(&h).await.unwrap(), 0);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(ticks(&h).await.unwrap(), 1);
}

#[tokio::test]
async fn many_concurrent_submits_all_resolve() {
    let script: Script = Box::new(|input, q| {
        if let Input::Submit { op, tag } = input {
            let n = op.op_id.0[0] as u64 | (op.op_id.0[1] as u64) << 8;
            q.push_back(Output::Ack {
                tag: *tag,
                outcome: Outcome::Committed { seq: Seq(n) },
            });
        }
    });
    let h = Arc::new(Driver::spawn(
        MockMachine::new(script),
        vec![],
        storage(),
        clock(),
    ));
    let tasks: Vec<_> = (0..300u64)
        .map(|n| {
            let h = h.clone();
            tokio::spawn(async move {
                let mut o = op(0);
                o.op_id.0[0] = n as u8;
                o.op_id.0[1] = (n >> 8) as u8;
                (n, h.submit(o).await)
            })
        })
        .collect();
    for t in tasks {
        let (n, r) = tokio::time::timeout(LIMIT, t).await.unwrap().unwrap();
        assert_eq!(r.unwrap(), Outcome::Committed { seq: Seq(n) });
    }
}

#[tokio::test]
async fn buffered_commands_fail_promptly_during_drain() {
    let st = GatedStorage::new();
    let script: Script = Box::new(|input, q| {
        if let Input::Submit { .. } = input {
            q.push_back(Output::Closed {
                reason: CloseReason::Fenced,
            });
        }
    });
    let h = Driver::spawn(MockMachine::new(script), puts(1), st.clone(), clock());
    eventually("put to start", || st.started.load(Ordering::SeqCst) == 1).await;
    // All three are sent before the driver task can run (current-thread
    // runtime), so the late ones sit in the channel behind the trigger.
    let trigger = h.submit(op(1));
    let late_submit = h.submit(op(2));
    let late_query = h.query(|m: &MockMachine| m.inputs.len());
    let fenced = ClosedBy::Owner(CloseReason::Fenced);
    assert_eq!(within(trigger).await.unwrap_err().reason, fenced);
    assert_eq!(within(late_submit).await.unwrap_err().reason, fenced);
    assert!(matches!(
        within(late_query).await.unwrap_err(),
        QueryError::Closed(_)
    ));
    // The put is still blocked: failure did not wait for the drain.
    assert_eq!(st.completed.load(Ordering::SeqCst), 0);
    st.gate.add_permits(1);
    eventually("put to complete", || {
        st.completed.load(Ordering::SeqCst) == 1
    })
    .await;
}

/// Records what the driver hands it, and when it is dropped.
struct RecordingSink {
    got: Arc<std::sync::Mutex<Vec<(SegNo, Bytes)>>>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}

impl CommittedSink for RecordingSink {
    fn committed(&mut self, segment: SegNo, bytes: Bytes) {
        self.got.lock().unwrap().push((segment, bytes));
    }
}

impl Drop for RecordingSink {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn committed_goes_to_the_sink_which_drops_with_the_driver() {
    let got = Arc::new(std::sync::Mutex::new(vec![]));
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let initial = vec![
        Output::Committed {
            segment: SegNo(1),
            bytes: Bytes::from_static(b"one"),
        },
        Output::Committed {
            segment: SegNo(2),
            bytes: Bytes::from_static(b"two"),
        },
    ];
    let h = Driver::spawn_with_sink(
        MockMachine::new(Box::new(|_, _| {})),
        initial,
        storage(),
        clock(),
        |_: &MockMachine| "serving",
        Box::new(RecordingSink {
            got: got.clone(),
            dropped: dropped.clone(),
        }),
    );
    h.query(|_: &MockMachine| ()).await.unwrap();
    assert_eq!(
        *got.lock().unwrap(),
        vec![
            (SegNo(1), Bytes::from_static(b"one")),
            (SegNo(2), Bytes::from_static(b"two"))
        ]
    );
    assert!(!dropped.load(Ordering::SeqCst));
    drop(h);
    for _ in 0..100 {
        if dropped.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the sink outlived the driver");
}
