//! The engine's compaction pool: compactors write the checkpoints, off the owner's runtime,
//! served round-robin by a bounded worker pool, with an LRU budget for resident indexes, no
//! requests while idle, and idle namespaces closed and reopened on demand.
use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::compactor::CompactorConfig;
use cambiumdb_core::encoding::{decode_checkpoint, decode_segment};
use cambiumdb_core::keys;
use cambiumdb_core::storage::{Key, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use cambiumdb_engine::api::{Engine, EngineConfig, OpBuilder};
use cambiumdb_storage::{MemoryStorage, Storage};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// One request as `Recording` saw it.
#[derive(Debug, Clone)]
struct Seen {
    kind: &'static str,
    key: String,
    thread: String,
    /// Which client sent it: "" for the one the engine was given, "independent" for the one
    /// `Split::independent_client` hands out.
    client: &'static str,
}

/// MemoryStorage that counts every request and records each one's kind, key and thread.
#[derive(Default)]
struct Recording {
    inner: MemoryStorage,
    count: AtomicU64,
    seen: Mutex<Vec<Seen>>,
}

impl Recording {
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    async fn keys(&self, prefix: Key) -> Vec<String> {
        match self.inner.execute(StorageRequest::List { prefix }).await {
            StorageResponse::List(Ok(k)) => {
                let mut v: Vec<String> = k.iter().map(|k| k.as_str().to_string()).collect();
                v.sort();
                v
            }
            other => panic!("list failed: {other:?}"),
        }
    }

    async fn get(&self, key: &Key) -> Bytes {
        match self
            .inner
            .execute(StorageRequest::Get {
                key: key.clone(),
                range: None,
            })
            .await
        {
            StorageResponse::Get(Ok(Some(b))) => b,
            other => panic!("get failed: {other:?}"),
        }
    }
}

impl Recording {
    async fn execute_as(&self, client: &'static str, req: StorageRequest) -> StorageResponse {
        let (kind, key) = match &req {
            StorageRequest::Get { key, .. } => ("get", key.as_str()),
            StorageRequest::PutIfAbsent { key, .. } => ("put", key.as_str()),
            StorageRequest::List { prefix } => ("list", prefix.as_str()),
            StorageRequest::Delete { key } => ("delete", key.as_str()),
        };
        self.count.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push(Seen {
            kind,
            key: key.to_string(),
            thread: std::thread::current().name().unwrap_or("").to_string(),
            client,
        });
        self.inner.execute(req).await
    }
}

#[async_trait::async_trait]
impl Storage for Recording {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        self.execute_as("", req).await
    }
}

/// A client over one `Recording` that hands out an independent second client, like S3.
struct Split {
    rec: Arc<Recording>,
    name: &'static str,
}

#[async_trait::async_trait]
impl Storage for Split {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        self.rec.execute_as(self.name, req).await
    }

    fn independent_client(&self) -> Result<Option<Arc<dyn Storage>>, String> {
        Ok(Some(Arc::new(Split {
            rec: self.rec.clone(),
            name: "independent",
        })))
    }
}

/// A client that needs an independent second one but cannot build it.
struct Unbuildable(Arc<Recording>);

#[async_trait::async_trait]
impl Storage for Unbuildable {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        self.0.execute(req).await
    }

    fn independent_client(&self) -> Result<Option<Arc<dyn Storage>>, String> {
        Err("no second client today".into())
    }
}

/// A `tracing` writer into a shared buffer.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Every segment due a checkpoint as soon as it lands.
fn every_segment(keep_checkpoints: u32) -> CompactorConfig {
    CompactorConfig {
        checkpoint: CheckpointPolicy {
            min_segments: 1,
            max_segments: 1,
            keep_checkpoints,
            ..CheckpointPolicy::default()
        },
        ..CompactorConfig::default()
    }
}

fn put(path: &str, v: &str) -> OpBuilder {
    OpBuilder::new("t").put(path, Bytes::from(v.to_string()), Metadata::new())
}

/// The key of the stored checkpoint at segment `segment`, if there is one.
async fn ckpt_key_at(storage: &Recording, name: &Namespace, segment: u64) -> Option<Key> {
    storage
        .keys(keys::ckpt_prefix(name))
        .await
        .into_iter()
        .map(|k| Key::new(k).unwrap())
        .find(|k| keys::parse_ckpt(k).is_some_and(|(s, _)| s.0 == segment))
}

fn ns(name: &str) -> Namespace {
    Namespace::new(name).unwrap()
}

/// Waits (real time) until `cond` holds, failing after `secs`.
async fn wait_for(secs: u64, what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while !cond().await {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out after {secs} s waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compactor_writes_checkpoints_off_the_owner() {
    let storage = Arc::new(Recording::default());
    let engine = Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor: Some(every_segment(2)),
            ..EngineConfig::default()
        },
    );
    let h = engine.open("off-owner").await.unwrap();
    for i in 0..4 {
        h.submit(put("a", &format!("v{i}"))).await.unwrap();
    }
    let name = ns("off-owner");
    let last = storage.keys(keys::log_prefix(&name)).await.len() as u64;
    wait_for(30, "a checkpoint of the newest segment", async || {
        ckpt_key_at(&storage, &name, last).await.is_some()
    })
    .await;

    // The checkpoint is the state at the end of its log segment, and its key says so.
    let key = ckpt_key_at(&storage, &name, last).await.unwrap();
    let ck = decode_checkpoint(&storage.get(&key).await).unwrap();
    let seg = decode_segment(&storage.get(&keys::log(&name, SegNo(last))).await).unwrap();
    assert_eq!(ck.last_seq, seg.header.last_seq);
    assert_eq!(
        keys::parse_ckpt(&key),
        Some((SegNo(last), seg.header.last_seq))
    );

    // Checkpoints and summaries are written by the compaction workers, never by the owner's
    // runtime; log segments only by the owner.
    let seen = storage.seen();
    let writes = |part: &str| -> Vec<Seen> {
        seen.iter()
            .filter(|s| s.kind == "put" && s.key.contains(part))
            .cloned()
            .collect()
    };
    let compactor_writes: Vec<Seen> = writes("/ckpt/")
        .into_iter()
        .chain(writes("/sum/"))
        .collect();
    assert!(!writes("/sum/").is_empty(), "{seen:?}");
    for s in &compactor_writes {
        assert!(s.thread.starts_with("cambiumdb-compactor"), "{s:?}");
    }
    for s in writes("/log/") {
        assert!(!s.thread.starts_with("cambiumdb-compactor"), "{s:?}");
    }
    let stats = engine.compaction_stats().unwrap();
    assert_eq!(stats.compactors, 1);
    assert!(stats.grants >= 2, "{stats:?}");
}

#[tokio::test(start_paused = true)]
async fn no_compaction_writes_no_checkpoints() {
    let storage = Arc::new(Recording::default());
    let engine = Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor: None,
            ..EngineConfig::default()
        },
    );
    let h = engine.open("none").await.unwrap();
    for i in 0..5 {
        h.submit(put("a", &format!("v{i}"))).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let name = ns("none");
    assert!(storage.keys(keys::ckpt_prefix(&name)).await.is_empty());
    assert!(storage.keys(keys::sum_prefix(&name)).await.is_empty());
    assert!(engine.compaction_stats().is_none());
    // The owner's open never lists `sum/`, and nothing else ran.
    assert!(!storage.seen().iter().any(|s| s.key.contains("/sum/")));
}

/// One worker; a namespace with 200,000 paths holds the grant for its first build while five
/// small ones queue. Every small one gets its checkpoint before the big one's second.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn round_robin_does_not_starve() {
    const BIG_PATHS: u64 = 200_000;
    const BATCH: u64 = 10_000;
    let storage = Arc::new(Recording::default());
    let smalls: Vec<String> = (0..5).map(|i| format!("small-{i}")).collect();

    // Seed with compaction off.
    {
        let engine = Engine::with_config(
            storage.clone(),
            EngineConfig {
                compactor: None,
                ..EngineConfig::default()
            },
        );
        let big = engine.open("big").await.unwrap();
        for b in 0..BIG_PATHS / BATCH {
            let mut op = OpBuilder::new("seed");
            for i in b * BATCH..(b + 1) * BATCH {
                op = op.put(
                    &format!("p/{i:07}"),
                    Bytes::from_static(b"v"),
                    Metadata::new(),
                );
            }
            big.submit(op).await.unwrap();
        }
        for s in &smalls {
            let h = engine.open(s).await.unwrap();
            h.submit(put("a", "1")).await.unwrap();
        }
    }

    let engine = Arc::new(Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor: Some(every_segment(u32::MAX)),
            compactor_workers: 1,
            ..EngineConfig::default()
        },
    ));
    let big = engine.open("big").await.unwrap();
    // The big namespace's compactor asked for its first grant at start and holds it.
    wait_for(30, "the big namespace's first grant", async || {
        engine.compaction_stats().unwrap().granted == 1
    })
    .await;
    let mut handles = vec![];
    for s in &smalls {
        handles.push(engine.open(s).await.unwrap());
    }
    // Keep the big namespace due: a new segment every 20 ms.
    let writer = tokio::spawn(async move {
        for i in 0.. {
            if big.submit(put("w", &i.to_string())).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    let ckpt_puts = || -> Vec<String> {
        storage
            .seen()
            .into_iter()
            .filter(|s| s.kind == "put" && s.key.contains("/ckpt/"))
            .map(|s| s.key)
            .collect()
    };
    let big_prefix = keys::ckpt_prefix(&ns("big")).as_str().to_string();
    wait_for(300, "the big namespace's second checkpoint", async || {
        ckpt_puts()
            .iter()
            .filter(|k| k.starts_with(&big_prefix))
            .count()
            >= 2
    })
    .await;
    writer.abort();

    let puts = ckpt_puts();
    let second_big = puts
        .iter()
        .enumerate()
        .filter(|(_, k)| k.starts_with(&big_prefix))
        .nth(1)
        .unwrap()
        .0;
    for s in &smalls {
        let prefix = keys::ckpt_prefix(&ns(s)).as_str().to_string();
        assert!(
            puts[..second_big].iter().any(|k| k.starts_with(&prefix)),
            "{s} has no checkpoint before the big namespace's second: {puts:?}"
        );
    }
}

/// A budget that fits one resident index, three namespaces taking turns: after every release
/// the total resident is within the budget, so the pool evicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lru_evicts_to_budget() {
    // 200 paths and 10 ops per namespace: about 207 B per path and 78 B per op id.
    const PATHS: u64 = 200;
    let one_index = 207 * PATHS + 78 * 10;
    let budget = one_index * 3 / 2;
    let storage = Arc::new(Recording::default());
    let engine = Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor: Some(every_segment(2)),
            compactor_memory_bytes: budget,
            ..EngineConfig::default()
        },
    );
    let names = ["lru-a", "lru-b", "lru-c"];
    let mut hs = vec![];
    for n in names {
        hs.push(engine.open(n).await.unwrap());
    }
    for round in 0..10u64 {
        for h in &hs {
            let mut op = OpBuilder::new("t");
            for i in 0..PATHS / 10 {
                op = op.put(
                    &format!("p/{}", round * (PATHS / 10) + i),
                    Bytes::from_static(b"v"),
                    Metadata::new(),
                );
            }
            h.submit(op).await.unwrap();
        }
    }
    wait_for(
        60,
        "every namespace checkpointed and the pool idle",
        async || {
            let s = engine.compaction_stats().unwrap();
            let mut all = true;
            for n in names {
                all &= !storage.keys(keys::ckpt_prefix(&ns(n))).await.is_empty();
            }
            all && s.granted == 0 && s.queued == 0
        },
    )
    .await;
    let s = engine.compaction_stats().unwrap();
    assert!(s.releases >= 3, "{s:?}");
    assert!(s.evictions >= 1, "{s:?}");
    assert!(
        s.max_resident_after_release <= budget,
        "{s:?} budget {budget}"
    );
    assert!(s.resident_bytes <= budget, "{s:?} budget {budget}");
    assert!(s.resident_bytes > 0, "one index stays resident: {s:?}");
}

/// With the memory budget at 0 every build is transient: the compactor that releases is
/// evicted even when its index estimates 0 bytes (an empty namespace).
#[tokio::test(start_paused = true)]
async fn zero_budget_evicts_every_release() {
    let storage = Arc::new(Recording::default());
    let engine = Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor: Some(every_segment(2)),
            compactor_workers: 0,
            ..EngineConfig::default()
        },
    );
    // Its fence makes the tail 1 segment: due at once, so it builds an index of 0 bytes.
    let _h = engine.open("empty").await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    let s = engine.compaction_stats().unwrap();
    assert!(s.releases >= 1, "{s:?}");
    assert_eq!(s.evictions, s.releases, "{s:?}");
    assert_eq!(s.resident_bytes, 0, "{s:?}");
}

/// Caught up and idle, a namespace issues no request until its fallback poll is due.
#[tokio::test(start_paused = true)]
async fn idle_namespace_issues_no_requests() {
    let storage = Arc::new(Recording::default());
    let engine = Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor_workers: 0,
            ..EngineConfig::default()
        },
    );
    assert_eq!(
        EngineConfig::default().compactor.unwrap().fallback_poll_us,
        300_000_000
    );
    let h = engine.open("idle").await.unwrap();
    for i in 0..3 {
        h.submit(put("a", &i.to_string())).await.unwrap();
    }
    // Let the compactor's first build finish.
    tokio::time::sleep(Duration::from_secs(10)).await;
    let s = engine.compaction_stats().unwrap();
    assert_eq!((s.granted, s.queued), (0, 0), "{s:?}");

    let before = storage.count.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(60)).await;
    let during: Vec<Seen> = storage.seen()[before as usize..].to_vec();
    assert!(during.is_empty(), "requests while idle: {during:?}");

    // The fallback poll does run on this clock: past 300 s it Gets the next log slot.
    tokio::time::sleep(Duration::from_secs(300)).await;
    let polls = storage.seen()[before as usize..]
        .iter()
        .filter(|s| s.kind == "get" && s.key.contains("/log/"))
        .count();
    assert!(polls >= 1, "no fallback poll after 360 s idle");
}

#[tokio::test(start_paused = true)]
async fn idle_close_after_closes_and_reopens() {
    let storage = Arc::new(Recording::default());
    let engine = Engine::with_config(
        storage.clone(),
        EngineConfig {
            compactor_workers: 0,
            idle_close_after: Some(Duration::from_secs(10)),
            ..EngineConfig::default()
        },
    );
    let name = ns("sleepy");
    let h = engine.open("sleepy").await.unwrap();
    let first = h.submit(put("a", "1")).await.unwrap();
    assert_eq!(storage.keys(keys::epoch_prefix(&name)).await.len(), 1);

    // Calls keep it open.
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(h.read("a").await.unwrap().is_some());
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(storage.keys(keys::epoch_prefix(&name)).await.len(), 1);
    assert_eq!(engine.compaction_stats().unwrap().compactors, 1);

    // No calls for longer than `idle_close_after`: the owner and compactor stop and issue
    // nothing more.
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert_eq!(engine.compaction_stats().unwrap().compactors, 0);
    assert_eq!(h.closed(), None, "an idle close is not a close");
    let before = storage.count.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(3600)).await;
    assert_eq!(storage.count.load(Ordering::SeqCst), before);

    // The next call reopens: a new owner (a second epoch) with the state intact.
    let again = h.submit(put("b", "2")).await.unwrap();
    assert!(matches!(again, Outcome::Committed { .. }), "{again:?}");
    assert_eq!(storage.keys(keys::epoch_prefix(&name)).await.len(), 2);
    let a = h.read("a").await.unwrap().unwrap();
    assert_eq!(a.content, Bytes::from_static(b"1"));
    assert_eq!(Outcome::Committed { seq: a.version }, first);
    assert_eq!(engine.compaction_stats().unwrap().compactors, 1);
    // `Engine::open` shares the reopened handle.
    let h2 = engine.open("sleepy").await.unwrap();
    assert!(h2.read("b").await.unwrap().is_some());
    assert_eq!(storage.keys(keys::epoch_prefix(&name)).await.len(), 2);
}

/// The workers use the storage's independent client (a second connection pool on S3); the
/// owner keeps the one the engine was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workers_use_an_independent_client() {
    let rec = Arc::new(Recording::default());
    let engine = Engine::with_config(
        Arc::new(Split {
            rec: rec.clone(),
            name: "",
        }),
        EngineConfig {
            compactor: Some(every_segment(2)),
            ..EngineConfig::default()
        },
    );
    let h = engine.open("split").await.unwrap();
    for i in 0..3 {
        h.submit(put("a", &i.to_string())).await.unwrap();
    }
    let name = ns("split");
    wait_for(30, "a checkpoint", async || {
        !rec.keys(keys::sum_prefix(&name)).await.is_empty()
    })
    .await;
    let seen = rec.seen();
    assert!(!seen.is_empty());
    for s in &seen {
        let by_worker = s.thread.starts_with("cambiumdb-compactor");
        assert_eq!(by_worker, s.client == "independent", "{s:?}");
    }
}

/// A second client that fails to build is logged, and the workers fall back to the shared
/// one: compaction still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unbuildable_independent_client_warns_and_shares() {
    let rec = Arc::new(Recording::default());
    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let engine = tracing::subscriber::with_default(subscriber, || {
        Engine::with_config(
            Arc::new(Unbuildable(rec.clone())),
            EngineConfig {
                compactor: Some(every_segment(2)),
                ..EngineConfig::default()
            },
        )
    });
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(text.contains("WARN"), "{text}");
    assert!(text.contains("no second client today"), "{text}");

    let h = engine.open("unbuildable").await.unwrap();
    for i in 0..3 {
        h.submit(put("a", &i.to_string())).await.unwrap();
    }
    let name = ns("unbuildable");
    wait_for(30, "a checkpoint", async || {
        !rec.keys(keys::sum_prefix(&name)).await.is_empty()
    })
    .await;
}

/// Opening a namespace whose tail is below the trigger costs one recovery, not two: the
/// compactor, seeded from the owner's recovery, sends nothing (no List or Get of `ckpt/`, no
/// tail reads) through the open, a commit and the close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_below_the_trigger_issues_no_compactor_request() {
    let storage = Arc::new(Recording::default());
    // A history with a checkpoint: three commits, each checkpointed.
    {
        let engine = Engine::with_config(
            storage.clone(),
            EngineConfig {
                compactor: Some(every_segment(2)),
                ..EngineConfig::default()
            },
        );
        let h = engine.open("seeded").await.unwrap();
        for i in 0..3 {
            h.submit(put("a", &i.to_string())).await.unwrap();
        }
        let name = ns("seeded");
        let last = storage.keys(keys::log_prefix(&name)).await.len() as u64;
        wait_for(30, "the newest checkpoint", async || {
            ckpt_key_at(&storage, &name, last).await.is_some()
        })
        .await;
        wait_for(30, "the pool idle", async || {
            let s = engine.compaction_stats().unwrap();
            s.granted == 0 && s.queued == 0
        })
        .await;
    }
    let before = storage.seen().len();

    // The default trigger (100 segments) is far away.
    let engine = Engine::new(storage.clone());
    let h = engine.open("seeded").await.unwrap();
    h.submit(put("b", "1")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stats = engine.compaction_stats().unwrap();
    assert_eq!((stats.compactors, stats.grants), (1, 0), "{stats:?}");
    drop(h);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let after: Vec<Seen> = storage.seen()[before..].to_vec();
    let by_compactor: Vec<&Seen> = after
        .iter()
        .filter(|s| s.thread.starts_with("cambiumdb-compactor"))
        .collect();
    assert!(by_compactor.is_empty(), "{by_compactor:?}");
    let ckpt_gets = after
        .iter()
        .filter(|s| s.kind == "get" && s.key.contains("/ckpt/"))
        .count();
    assert_eq!(ckpt_gets, 1, "the owner's recovery only: {after:?}");
    assert_eq!(engine.compaction_stats().unwrap().compactors, 0);
}
