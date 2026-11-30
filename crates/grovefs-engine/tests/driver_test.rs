use async_trait::async_trait;
use bytes::Bytes;
use grovefs_core::owner::{CloseReason, Input, Output, StateMachine};
use grovefs_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use grovefs_core::types::*;
use grovefs_engine::driver::{Clock, Driver, SystemClock};
use grovefs_storage::Storage;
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
        op_id: OpId([n; 16]),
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
    for _ in 0..100 {
        let n = h.query(|m: &MockMachine| m.inputs.len()).await.unwrap();
        if n == 5 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(h.query(|m: &MockMachine| m.inputs.len()).await.unwrap(), 5);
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
    let inputs = loop {
        let i = h.query(|m: &MockMachine| m.inputs.clone()).await.unwrap();
        if !i.is_empty() {
            break i;
        }
        tokio::task::yield_now().await;
    };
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
    let ticks = |h: &grovefs_engine::driver::DriverHandle<MockMachine>| {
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
    let err = h.submit(op(1)).await.unwrap_err();
    assert_eq!(err.reason, CloseReason::Fenced);
    assert_eq!(h.closed(), Some(CloseReason::Fenced));
    assert_eq!(
        h.submit(op(2)).await.unwrap_err().reason,
        CloseReason::Fenced
    );
    assert_eq!(
        h.query(|_m: &MockMachine| 1).await.unwrap_err().reason,
        CloseReason::Fenced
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
