//! The conformance suite runner: drives a backend through the spec section 5.2 scenarios and
//! returns the recorded trace for `cambiumdb_core::conformance::check`.
use crate::Storage;
use bytes::Bytes;
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::storage::{Key, StorageRequest, StorageResponse};
use cambiumdb_core::types::Instant;
use std::sync::{Arc, Mutex};
use std::time::Instant as Clock;

/// Wraps any `Storage` and records every call as a `TraceEvent`, stamped in microseconds
/// from a monotonic clock that starts when the wrapper is created.
pub struct RecordingStorage<S> {
    inner: S,
    origin: Clock,
    events: Mutex<Vec<TraceEvent>>,
}

impl<S: Storage> RecordingStorage<S> {
    pub fn new(inner: S) -> Self {
        RecordingStorage {
            inner,
            origin: Clock::now(),
            events: Mutex::new(Vec::new()),
        }
    }

    fn now(&self) -> Instant {
        Instant(self.origin.elapsed().as_micros() as u64)
    }

    /// The events recorded so far, in completion order.
    pub fn trace(&self) -> Vec<TraceEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl<S: Storage> Storage for RecordingStorage<S> {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        let start = self.now();
        let resp = self.inner.execute(req.clone()).await;
        let end = self.now();
        self.events.lock().unwrap().push(TraceEvent {
            req,
            resp: resp.clone(),
            start,
            end,
        });
        resp
    }
}

#[async_trait::async_trait]
impl Storage for Arc<dyn Storage> {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        (**self).execute(req).await
    }
}

fn key(prefix: &str, name: &str) -> Key {
    Key::new(format!("{prefix}{name}")).expect("valid suite key")
}

/// Run the spec section 5.2 scenarios against `storage`, with every key under `prefix`
/// (which should end in `/`). Returns the trace; callers assert `check(&trace)` is Ok.
///
/// Panics if any call returns an error: a healthy backend never does in these scenarios,
/// and the checker ignores errored calls, so they must not pass unnoticed.
pub async fn run_suite(storage: Arc<dyn Storage>, prefix: &str) -> Vec<TraceEvent> {
    let rec = Arc::new(RecordingStorage::new(storage));
    let put = |name: &str, bytes: Vec<u8>| {
        let rec = rec.clone();
        let req = StorageRequest::PutIfAbsent {
            key: key(prefix, name),
            bytes: Bytes::from(bytes),
        };
        async move { rec.execute(req).await }
    };
    let get = |name: &str, range: Option<std::ops::Range<u64>>| {
        let rec = rec.clone();
        let req = StorageRequest::Get {
            key: key(prefix, name),
            range,
        };
        async move { rec.execute(req).await }
    };

    // 5: a missing key.
    get("missing", None).await;
    get("missing", Some(0..4)).await;

    // 2 and 4: put, then full and range reads.
    put("obj/a", b"hello world".to_vec()).await;
    get("obj/a", None).await;
    for r in [0..5, 6..11, 3..4, 0..0, 6..100, 50..60, 11..11] {
        get("obj/a", Some(r)).await;
    }
    // Create-only: a second put must not replace it.
    put("obj/a", b"different".to_vec()).await;
    get("obj/a", None).await;

    // An empty object.
    put("obj/empty", Vec::new()).await;
    get("obj/empty", None).await;

    // 1: N writers race on one key, several times.
    for round in 0..5 {
        let name = format!("race/{round}");
        let mut tasks = Vec::new();
        for i in 0..8u8 {
            tasks.push(tokio::spawn(put(&name, vec![i; 1024])));
        }
        for t in tasks {
            t.await.expect("racing put task");
        }
        get(&name, None).await;
        get(&name, Some(10..20)).await;
    }

    // 3: list sees everything put, across nested prefixes.
    for i in 0..20 {
        put(&format!("list/{i:03}"), vec![i as u8; 8]).await;
    }
    rec.execute(StorageRequest::List {
        prefix: key(prefix, "list/"),
    })
    .await;
    rec.execute(StorageRequest::List {
        prefix: key(prefix, ""),
    })
    .await;
    rec.execute(StorageRequest::List {
        prefix: key(prefix, "obj/"),
    })
    .await;

    let trace = rec.trace();
    for e in &trace {
        let err = match &e.resp {
            StorageResponse::Put(Err(x)) => Some(x),
            StorageResponse::Get(Err(x)) => Some(x),
            StorageResponse::List(Err(x)) => Some(x),
            _ => None,
        };
        assert!(
            err.is_none(),
            "backend error in suite: {:?} -> {:?}",
            e.req,
            e.resp
        );
    }
    trace
}
