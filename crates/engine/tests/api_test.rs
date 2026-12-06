use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::encoding::{decode_checkpoint, decode_segment, encode_checkpoint};
use cambiumdb_core::keys;
use cambiumdb_core::owner::CloseReason;
use cambiumdb_core::storage::{StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use cambiumdb_engine::api::{
    BucketKind, CompactorConfig, Engine, EngineConfig, LogRetention, NamespaceHandle, OpBuilder,
    OpenError, Preset, ReadError, SubmitError, Value, ValueInfo,
};
use cambiumdb_engine::driver::ClosedBy;
use cambiumdb_storage::{MemoryStorage, Storage};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// MemoryStorage that records Get keys, can fail the next N Gets with `Transient`, and can
/// delay log-segment puts.
#[derive(Default)]
struct TestStorage {
    inner: MemoryStorage,
    gets: Mutex<Vec<String>>,
    fail_gets: AtomicUsize,
    slow_log_puts: AtomicBool,
    corrupt_keys: Mutex<BTreeSet<String>>,
    replaced: Mutex<BTreeMap<String, Bytes>>,
    /// While set, before every List of a `ckpt/` prefix this key is put (with junk bytes) if
    /// absent, else deleted: a qualifying checkpoint that comes and goes (checkpoint churn).
    churn_ckpt: Mutex<Option<cambiumdb_core::storage::Key>>,
    /// `ckpt/` Lists answered while `churn_ckpt` was set.
    churned_lists: AtomicUsize,
}

impl TestStorage {
    fn gets_containing(&self, part: &str) -> usize {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.contains(part))
            .count()
    }
    fn clear_gets(&self) {
        self.gets.lock().unwrap().clear();
    }
    /// While `key` is corrupt, every Get of it that finds bytes returns them with the last
    /// byte XOR 0x01.
    fn corrupt(&self, key: &str) {
        self.corrupt_keys.lock().unwrap().insert(key.to_string());
    }
    /// Every Get of `key` returns `bytes`, whatever is stored.
    fn replace(&self, key: &str, bytes: Bytes) {
        self.replaced.lock().unwrap().insert(key.to_string(), bytes);
    }
    fn heal(&self, key: &str) {
        self.corrupt_keys.lock().unwrap().remove(key);
    }
}

#[async_trait::async_trait]
impl Storage for TestStorage {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        match &req {
            StorageRequest::Get { key, .. } => {
                self.gets.lock().unwrap().push(key.as_str().to_string());
                let failed = self
                    .fail_gets
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
                if failed {
                    return StorageResponse::Get(Err(StorageError::Transient));
                }
            }
            StorageRequest::PutIfAbsent { key, .. }
                if key.as_str().contains("/log/") && self.slow_log_puts.load(Ordering::SeqCst) =>
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            StorageRequest::List { prefix } if prefix.as_str().ends_with("/ckpt/") => {
                let churn = self.churn_ckpt.lock().unwrap().clone();
                if let Some(key) = churn {
                    self.churned_lists.fetch_add(1, Ordering::SeqCst);
                    let got = self
                        .inner
                        .execute(StorageRequest::Delete { key: key.clone() })
                        .await;
                    assert!(matches!(got, StorageResponse::Delete(Ok(()))));
                    // MemoryStorage deletes a missing key as Ok: put it back when it was
                    // absent, which the churn tracks by parity.
                    if self.churned_lists.load(Ordering::SeqCst) % 2 == 1 {
                        self.inner
                            .execute(StorageRequest::PutIfAbsent {
                                key,
                                bytes: Bytes::from_static(b"x"),
                            })
                            .await;
                    }
                }
            }
            _ => {}
        }
        if let StorageRequest::Get { key, .. } = &req {
            if let Some(b) = self.replaced.lock().unwrap().get(key.as_str()) {
                return StorageResponse::Get(Ok(Some(b.clone())));
            }
        }
        let corrupt_key = matches!(&req, StorageRequest::Get { key, .. }
            if self.corrupt_keys.lock().unwrap().contains(key.as_str()));
        let resp = self.inner.execute(req).await;
        match resp {
            StorageResponse::Get(Ok(Some(b))) if corrupt_key && !b.is_empty() => {
                let mut v = b.to_vec();
                *v.last_mut().unwrap() ^= 0x01;
                StorageResponse::Get(Ok(Some(Bytes::from(v))))
            }
            other => other,
        }
    }
}

fn engine_with(config: OwnerConfig) -> (Engine, Arc<TestStorage>) {
    let storage = Arc::new(TestStorage::default());
    (
        Engine::with_config(
            storage.clone(),
            EngineConfig {
                owner: config,
                ..EngineConfig::default()
            },
        ),
        storage,
    )
}

/// An engine whose compactors checkpoint by `checkpoint`.
fn engine_checkpointing(checkpoint: CheckpointPolicy) -> (Engine, Arc<TestStorage>) {
    let storage = Arc::new(TestStorage::default());
    (
        Engine::with_config(storage.clone(), config_checkpointing(checkpoint)),
        storage,
    )
}

fn config_checkpointing(checkpoint: CheckpointPolicy) -> EngineConfig {
    EngineConfig {
        compactor: Some(CompactorConfig {
            checkpoint,
            ..CompactorConfig::default()
        }),
        ..EngineConfig::default()
    }
}

fn engine() -> (Engine, Arc<TestStorage>) {
    engine_with(OwnerConfig::default())
}

/// Every log entry in namespace `ns`, in log order.
async fn log_entries(storage: &TestStorage, ns: &str) -> Vec<LogEntry> {
    let ns = Namespace::new(ns).unwrap();
    let mut out = vec![];
    for key in list(&storage.inner, keys::log_prefix(&ns)).await {
        out.extend(
            decode_segment(&get(&storage.inner, &key).await)
                .unwrap()
                .entries,
        );
    }
    out
}

fn meta() -> Metadata {
    BTreeMap::from([("content-type".to_string(), "text/plain".to_string())])
}

fn put(path: &str, v: &'static [u8]) -> OpBuilder {
    OpBuilder::new("test").put(path, Bytes::from_static(v), Metadata::new())
}

fn seq_of(o: &Outcome) -> Seq {
    match o {
        Outcome::Committed { seq } => *seq,
        other => panic!("expected Committed, got {other:?}"),
    }
}

async fn list(storage: &MemoryStorage, prefix: cambiumdb_core::storage::Key) -> Vec<String> {
    match storage.execute(StorageRequest::List { prefix }).await {
        StorageResponse::List(Ok(keys)) => {
            let mut k: Vec<String> = keys.iter().map(|k| k.as_str().to_string()).collect();
            k.sort();
            k
        }
        other => panic!("list failed: {other:?}"),
    }
}

async fn get(storage: &MemoryStorage, key: &str) -> Bytes {
    let key = cambiumdb_core::storage::Key::new(key.to_string()).unwrap();
    match storage
        .execute(StorageRequest::Get { key, range: None })
        .await
    {
        StorageResponse::Get(Ok(Some(b))) => b,
        other => panic!("get failed: {other:?}"),
    }
}

#[tokio::test]
async fn open_submit_read_round_trip() {
    let (engine, storage) = engine();
    let ns = engine.open("workspace-a").await.unwrap();

    let out = ns
        .submit(OpBuilder::new("alice").put("a/b", Bytes::from_static(b"hello"), meta()))
        .await
        .unwrap();
    let seq = seq_of(&out);
    assert_eq!(seq, Seq(1));

    let value = ns.read("a/b").await.unwrap().unwrap();
    assert_eq!(value.version, seq);
    assert_eq!(value.metadata, meta());
    assert_eq!(value.content, Bytes::from_static(b"hello"));
    // Served again from the cache: same bytes, no storage Get.
    storage.clear_gets();
    assert_eq!(
        ns.read("a/b").await.unwrap().unwrap().content,
        value.content
    );
    assert_eq!(storage.gets_containing("/log/"), 0);

    // Content over the inline threshold goes to a blob.
    let big = Bytes::from(vec![7u8; 20 << 10]);
    let out = ns
        .submit(OpBuilder::new("alice").put("big", big.clone(), Metadata::new()))
        .await
        .unwrap();
    storage.clear_gets();
    let value = ns.read("big").await.unwrap().unwrap();
    assert_eq!(storage.gets_containing("/blob/"), 1);
    assert_eq!(value.version, seq_of(&out));
    assert_eq!(value.content, big);

    // Never written, and deleted, both read as None.
    assert_eq!(ns.read("nope").await.unwrap(), None);
    let out = ns
        .submit(OpBuilder::new("alice").delete("a/b"))
        .await
        .unwrap();
    seq_of(&out);
    assert_eq!(ns.read("a/b").await.unwrap(), None);

    // Paths are validated at submit.
    let err = ns.submit(put("/abs", b"x")).await.unwrap_err();
    assert!(matches!(err, SubmitError::Invalid(_)), "{err:?}");

    // A supplied op_id is used, and outcome() finds it.
    let id = OpId::new(system_now_ms(), [9; 10]);
    let out = ns.submit(put("c", b"x").op_id(id)).await.unwrap();
    assert_eq!(ns.outcome(id).await.unwrap(), Some(out));
    assert_eq!(ns.outcome(OpId::new(0, [1; 10])).await.unwrap(), None);
}

#[tokio::test]
async fn txn_records_reads_into_op() {
    let (engine, storage) = engine();
    let ns = engine.open("txn").await.unwrap();
    let a_seq = seq_of(&ns.submit(put("a", b"one")).await.unwrap());

    let mut tx = ns.txn();
    let value = tx.read("a").await.unwrap().unwrap();
    assert_eq!(value.version, a_seq);
    assert_eq!(value.content, Bytes::from_static(b"one"));
    assert_eq!(tx.read("missing").await.unwrap(), None);
    tx.require("a", Requirement::VersionIs(a_seq)).unwrap();
    tx.put("b", Bytes::from_static(b"two"), Metadata::new())
        .unwrap();
    let out = tx.commit().await.unwrap();
    let b_seq = seq_of(&out);

    let e = log_entries(&storage, "txn")
        .await
        .into_iter()
        .find(|e| e.status == (LogStatus::Committed { seq: b_seq }))
        .expect("txn op is in the log");
    assert_eq!(
        e.reads,
        BTreeMap::from([
            (Path::new("a").unwrap(), a_seq),
            (Path::new("missing").unwrap(), Seq(0)),
        ])
    );
    assert!(e.updates.contains_key(&Path::new("b").unwrap()));
}

#[tokio::test]
async fn conflict_outcome_names_failed_path() {
    let (engine, _) = engine();
    let ns = engine.open("conflict").await.unwrap();
    let id = OpId::new(system_now_ms(), [3; 10]);
    let out = ns
        .submit(
            put("x", b"v")
                .require("needed", Requirement::Exists)
                .op_id(id),
        )
        .await
        .unwrap();
    let Outcome::Conflict { record } = &out else {
        panic!("expected Conflict, got {out:?}");
    };
    assert_eq!(record.failed.len(), 1);
    let f = &record.failed[0];
    assert_eq!(f.path, Path::new("needed").unwrap());
    assert_eq!(f.required, Requirement::Exists);
    assert_eq!(f.actual, Seq(0));
    assert!(!f.actual_live);
    assert_eq!(ns.outcome(id).await.unwrap(), Some(out));
    assert_eq!(ns.read("x").await.unwrap(), None);
}

#[tokio::test]
async fn retry_after_conflict_needs_a_fresh_op_id() {
    let (engine, _) = engine();
    let ns = engine.open("conflict-retry").await.unwrap();
    let wants_a = put("x", b"v").require("a", Requirement::Exists);
    let first = ns.submit(wants_a.clone()).await.unwrap();
    assert!(matches!(first, Outcome::Conflict { .. }));

    // Make the requirement true, then retry.
    ns.submit(put("a", b"1")).await.unwrap();

    // Same id: the stored Conflict is returned, the requirement is not re-evaluated.
    let same = ns.submit(wants_a.clone()).await.unwrap();
    assert_eq!(same, first);
    assert_eq!(ns.read("x").await.unwrap(), None);

    // A fresh id re-evaluates, and commits.
    let fresh = wants_a.clone().with_new_id();
    assert_ne!(fresh.id(), wants_a.id());
    let out = ns.submit(fresh).await.unwrap();
    assert!(matches!(out, Outcome::Committed { .. }), "got {out:?}");
    assert!(ns.read("x").await.unwrap().is_some());
}

#[tokio::test]
async fn state_at_returns_past_value_after_overwrite() {
    let (engine, storage) = engine_checkpointing(CheckpointPolicy {
        min_segments: 2,
        max_segments: 2,
        ..CheckpointPolicy::default()
    });
    let ns = engine.open("history").await.unwrap();
    let values: [&'static [u8]; 5] = [b"v1", b"v2", b"v3", b"v4", b"v5"];
    let mut seqs = vec![];
    for v in values {
        seqs.push(seq_of(&ns.submit(put("a", v)).await.unwrap()));
    }
    // Two concurrent overwrites share a batch, so state_at must cut a segment short.
    let (o1, o2) = futures::join!(ns.submit(put("b", b"x1")), ns.submit(put("b", b"x2")));
    let (s1, s2) = (seq_of(&o1.unwrap()), seq_of(&o2.unwrap()));
    let (first, first_val, second_val): (Seq, &[u8], &[u8]) = if s1 < s2 {
        (s1, b"x1", b"x2")
    } else {
        (s2, b"x2", b"x1")
    };

    // x1 and x2 landed in one segment (two entries touching "b"), so the snapshot at `first`
    // really is cut mid-segment.
    let name = Namespace::new("history").unwrap();
    let mut b_segments = vec![];
    for key in list(&storage.inner, keys::log_prefix(&name)).await {
        let seg = decode_segment(&get(&storage.inner, &key).await).unwrap();
        let n = seg
            .entries
            .iter()
            .filter(|e| e.updates.keys().any(|p| p.as_str() == "b"))
            .count();
        if n > 0 {
            b_segments.push(n);
        }
    }
    assert_eq!(b_segments, vec![2], "x1 and x2 must share one segment");

    // Wait for the periodic checkpoint so state_at starts from one.
    let ckpt_prefix = keys::ckpt_prefix(&Namespace::new("history").unwrap());
    for _ in 0..200 {
        if !list(&storage.inner, ckpt_prefix.clone()).await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!list(&storage.inner, ckpt_prefix).await.is_empty());

    for (seq, v) in seqs.iter().zip(values) {
        let snap = ns.state_at(*seq).await.unwrap();
        let info = snap.get("a").unwrap();
        assert_eq!((info.version, info.deleted), (*seq, false));
        assert_eq!(
            snap.read("a").await.unwrap().unwrap().content,
            Bytes::from(v)
        );
        assert_eq!(snap.get("b"), None);
    }

    let snap = ns.state_at(first).await.unwrap();
    let value = snap.read("b").await.unwrap().unwrap();
    assert_eq!(value.version, first);
    assert_eq!(value.content, Bytes::from(first_val));
    let now = ns.read("b").await.unwrap().unwrap();
    assert_eq!(now.content, Bytes::from(second_val));

    let empty = ns.state_at(Seq(0)).await.unwrap();
    assert_eq!(empty.get("a"), None);
    let last = seqs.iter().max().unwrap().max(&s1).max(&s2).0;
    assert!(ns.state_at(Seq(last + 1)).await.is_err());
}

#[tokio::test]
async fn reopen_after_drop_recovers_state() {
    let (engine, _) = engine();
    let ns = engine.open("durable").await.unwrap();
    let id = OpId::new(system_now_ms(), [5; 10]);
    let out = ns.submit(put("k", b"kept").op_id(id)).await.unwrap();
    drop(ns);

    let ns = engine.open("durable").await.unwrap();
    let value = ns.read("k").await.unwrap().unwrap();
    assert_eq!(value.version, seq_of(&out));
    assert_eq!(value.content, Bytes::from_static(b"kept"));
    assert_eq!(ns.outcome(id).await.unwrap(), Some(out.clone()));
    // Exactly-once across owners: resubmitting returns the stored outcome.
    assert_eq!(ns.submit(put("k", b"again").op_id(id)).await.unwrap(), out);
}

#[tokio::test]
async fn invalid_namespace_name_is_open_error() {
    let (engine, _) = engine();
    for bad in ["", "Upper", "a/b", "..", &"x".repeat(129)] {
        assert!(
            matches!(engine.open(bad).await, Err(OpenError::InvalidName(_))),
            "{bad:?}"
        );
    }
}

#[tokio::test]
async fn closed_namespace_rejects_submit() {
    let storage = Arc::new(MemoryStorage::new());
    let e1 = Engine::new(storage.clone());
    let e2 = Engine::new(storage.clone());
    let first = e1.open("shared").await.unwrap();
    seq_of(&first.submit(put("a", b"1")).await.unwrap());

    let second = e2.open("shared").await.unwrap();
    seq_of(&second.submit(put("a", b"2")).await.unwrap());

    // The first owner learns it is fenced on its next write: that op is not committed (or the
    // call already fails), and every later call fails with Closed.
    match first.submit(put("a", b"3")).await {
        Ok(Outcome::NotCommitted) | Err(SubmitError::Closed(_)) => {}
        other => panic!("unexpected {other:?}"),
    }
    let err = first.submit(put("a", b"4")).await.unwrap_err();
    let SubmitError::Closed(c) = err else {
        panic!("expected Closed, got {err:?}");
    };
    assert_eq!(c.reason, ClosedBy::Owner(CloseReason::Fenced));
    assert!(first.outcome(OpId::new(0, [1; 10])).await.is_err());

    // The second owner is unaffected.
    assert_eq!(
        second.read("a").await.unwrap().unwrap().content,
        Bytes::from_static(b"2")
    );

    // Opening again from the first engine starts a new owner instead of returning the
    // closed handle.
    let reopened = e1.open("shared").await.unwrap();
    assert_eq!(reopened.closed(), None);
    seq_of(&reopened.submit(put("a", b"5")).await.unwrap());
}

#[tokio::test]
async fn txn_read_of_tombstone_records_delete_seq() {
    let (engine, storage) = engine();
    let ns = engine.open("tomb").await.unwrap();
    seq_of(&ns.submit(put("a", b"x")).await.unwrap());
    let del = seq_of(&ns.submit(OpBuilder::new("t").delete("a")).await.unwrap());

    let mut tx = ns.txn();
    assert_eq!(tx.read("a").await.unwrap(), None);
    tx.put("b", Bytes::from_static(b"y"), Metadata::new())
        .unwrap();
    let seq = seq_of(&tx.commit().await.unwrap());
    let e = log_entries(&storage, "tomb")
        .await
        .into_iter()
        .find(|e| e.status == (LogStatus::Committed { seq }))
        .unwrap();
    assert_eq!(e.reads, BTreeMap::from([(Path::new("a").unwrap(), del)]));
}

#[tokio::test]
async fn txn_validates_eagerly_and_offers_a_resubmittable_copy() {
    let (engine, storage) = engine();
    let ns = engine.open("txn-copy").await.unwrap();
    let mut tx = ns.txn();
    assert!(tx.put("/abs", Bytes::new(), Metadata::new()).is_err());
    let huge = BTreeMap::from([("k".to_string(), "v".repeat(5000))]);
    assert!(tx.put("ok", Bytes::new(), huge).is_err());
    tx.put("ok", Bytes::from_static(b"v"), Metadata::new())
        .unwrap();
    let copy = tx.to_op_builder();
    assert_eq!(copy.id(), tx.op_id());
    let out = tx.commit().await.unwrap();
    // The copy is the same op: exactly-once returns the original outcome.
    assert_eq!(ns.submit(copy).await.unwrap(), out);
    let n = log_entries(&storage, "txn-copy")
        .await
        .iter()
        .filter(|e| e.updates.contains_key(&Path::new("ok").unwrap()))
        .count();
    assert_eq!(n, 1);
}

#[tokio::test]
async fn resubmitting_a_clone_after_unknown_dedups() {
    let config = OwnerConfig {
        op_deadline_us: 20_000,
        ..OwnerConfig::default()
    };
    let (engine, storage) = engine_with(config);
    let ns = engine.open("unknown").await.unwrap();
    storage.slow_log_puts.store(true, Ordering::SeqCst);

    let op = put("k", b"v");
    let id = op.id();
    assert_eq!(op.clone().id(), id, "clones share the op id");
    assert_eq!(ns.submit(op.clone()).await.unwrap(), Outcome::Unknown);

    // The slow put lands later; the resubmitted clone gets the original outcome.
    tokio::time::sleep(Duration::from_millis(400)).await;
    storage.slow_log_puts.store(false, Ordering::SeqCst);
    let out = ns.submit(op.clone()).await.unwrap();
    seq_of(&out);
    assert_eq!(ns.outcome(id).await.unwrap(), Some(out));
    let n = log_entries(&storage, "unknown")
        .await
        .iter()
        .filter(|e| e.op_id == id)
        .count();
    assert_eq!(n, 1, "one log entry for the op id");
}

#[tokio::test]
async fn reads_retry_transient_errors() {
    let (engine, storage) = engine();
    let ns = engine.open("flaky").await.unwrap();
    seq_of(&ns.submit(put("a", b"1")).await.unwrap());
    let s2 = seq_of(&ns.submit(put("b", b"2")).await.unwrap());

    // Two failures, then success on the third attempt.
    storage.fail_gets.store(2, Ordering::SeqCst);
    assert_eq!(
        ns.read("a").await.unwrap().unwrap().content,
        Bytes::from_static(b"1")
    );
    assert_eq!(storage.fail_gets.load(Ordering::SeqCst), 0);

    // Three failures exhaust the attempts; the error says it was transient.
    storage.fail_gets.store(3, Ordering::SeqCst);
    assert_eq!(
        ns.read("b").await.unwrap_err(),
        ReadError::Storage(StorageError::Transient)
    );

    // state_at's Gets retry too.
    storage.fail_gets.store(2, Ordering::SeqCst);
    let snap = ns.state_at(s2).await.unwrap();
    assert_eq!(
        snap.read("b").await.unwrap().unwrap().content,
        Bytes::from_static(b"2")
    );
}

#[tokio::test]
async fn same_engine_double_open_shares_handle() {
    let (engine, _) = engine();
    let h1 = engine.open("dup").await.unwrap();
    let h2 = engine.open("dup").await.unwrap();
    seq_of(&h1.submit(put("a", b"1")).await.unwrap());
    seq_of(&h2.submit(put("a", b"2")).await.unwrap());
    seq_of(&h1.submit(put("a", b"3")).await.unwrap());
    assert_eq!(h1.closed(), None);
    assert_eq!(h2.closed(), None);
    assert_eq!(
        h2.read("a").await.unwrap().unwrap().content,
        Bytes::from_static(b"3")
    );
}

/// Eight single-segment commits, each given a checkpoint. Returns the engine, storage, handle,
/// the commit seqs, and every checkpoint's number with its `last_seq`.
async fn ckpt_fixture() -> (
    Engine,
    Arc<TestStorage>,
    NamespaceHandle,
    Vec<Seq>,
    Vec<(u64, Seq)>,
) {
    // Thinning off, so every checkpoint is there for the tests to choose among.
    ckpt_fixture_keeping(u32::MAX).await
}

async fn ckpt_fixture_keeping(
    keep_checkpoints: u32,
) -> (
    Engine,
    Arc<TestStorage>,
    NamespaceHandle,
    Vec<Seq>,
    Vec<(u64, Seq)>,
) {
    let (engine, storage) = engine_checkpointing(CheckpointPolicy {
        min_segments: 1,
        max_segments: 1,
        keep_checkpoints,
        ..CheckpointPolicy::default()
    });
    let ns = engine.open("ckpts").await.unwrap();
    let mut seqs = vec![];
    for i in 0..8u8 {
        let op = OpBuilder::new("t").put("a", Bytes::from(vec![i]), Metadata::new());
        seqs.push(seq_of(&ns.submit(op).await.unwrap()));
        // Let the checkpointer keep up, so most segments get one.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let name = Namespace::new("ckpts").unwrap();
    let mut ckpts = vec![];
    for key in list(&storage.inner, keys::ckpt_prefix(&name)).await {
        let (n, last_seq) =
            keys::parse_ckpt(&cambiumdb_core::storage::Key::new(key).unwrap()).unwrap();
        ckpts.push((n.0, last_seq));
    }
    (engine, storage, ns, seqs, ckpts)
}

#[tokio::test]
async fn state_at_fetches_only_the_chosen_checkpoint() {
    let (_engine, storage, ns, seqs, ckpts) = ckpt_fixture().await;
    let target = seqs[4];
    assert!(
        ckpts.iter().any(|(_, l)| *l <= target)
            && ckpts.iter().filter(|(_, l)| *l > target).count() >= 2,
        "need checkpoints on both sides of the target: {ckpts:?}"
    );

    storage.clear_gets();
    let snap = ns.state_at(target).await.unwrap();
    assert_eq!(
        snap.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![4u8])
    );
    assert_eq!(storage.gets_containing("/ckpt/"), 1);
}

/// A checkpoint is located by its key alone: no segment at or below the chosen checkpoint is
/// read, neither to pick the checkpoint nor to verify it.
#[tokio::test]
async fn state_at_reads_no_segment_headers() {
    let (_engine, storage, ns, seqs, ckpts) = ckpt_fixture().await;
    let target = seqs[4];
    let chosen = ckpts
        .iter()
        .filter(|(_, l)| *l <= target)
        .map(|(n, _)| *n)
        .max()
        .expect("a qualifying checkpoint");

    storage.clear_gets();
    ns.state_at(target).await.unwrap();
    let name = Namespace::new("ckpts").unwrap();
    for n in 1..=chosen {
        assert_eq!(
            storage.gets_containing(keys::log(&name, SegNo(n)).as_str()),
            0,
            "log/{n} was read although ckpt/{chosen} covers it"
        );
    }
}

/// Thinning leaves two checkpoints; a target below the oldest of them replays from `log/1`.
#[tokio::test]
async fn state_at_below_oldest_kept_replays_from_log_1() {
    let (_engine, storage, ns, seqs, ckpts) = ckpt_fixture_keeping(2).await;
    assert_eq!(ckpts.len(), 2, "thinning kept the newest two: {ckpts:?}");
    let target = seqs[1];
    assert!(
        ckpts.iter().all(|(_, l)| *l > target),
        "the target is below every kept checkpoint: {ckpts:?}"
    );

    storage.clear_gets();
    let snap = ns.state_at(target).await.unwrap();
    assert_eq!(
        snap.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![1u8])
    );
    assert_eq!(storage.gets_containing("/ckpt/"), 0);
    let name = Namespace::new("ckpts").unwrap();
    assert!(storage.gets_containing(keys::log(&name, SegNo(1)).as_str()) >= 1);
}

#[tokio::test]
async fn state_at_falls_back_past_a_corrupt_checkpoint() {
    let (_engine, storage, ns, seqs, ckpts) = ckpt_fixture().await;
    let target = seqs[4];
    let qualifying: Vec<u64> = ckpts
        .iter()
        .filter(|(_, l)| *l <= target)
        .map(|(n, _)| *n)
        .collect();
    assert!(
        qualifying.len() >= 2,
        "need a checkpoint below the chosen one: {ckpts:?}"
    );
    let chosen = *qualifying.iter().max().unwrap();
    let name = Namespace::new("ckpts").unwrap();
    storage.corrupt(ckpt_key_of(&name, &ckpts, chosen).as_str());

    storage.clear_gets();
    let snap = ns.state_at(target).await.unwrap();
    assert_eq!(
        snap.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![4u8])
    );
    assert_eq!(storage.gets_containing("/ckpt/"), 2);
}

#[tokio::test]
async fn state_at_with_every_checkpoint_bad_replays_from_log_1() {
    let (_engine, storage, ns, seqs, ckpts) = ckpt_fixture().await;
    let name = Namespace::new("ckpts").unwrap();
    for (n, _) in &ckpts {
        storage.corrupt(ckpt_key_of(&name, &ckpts, *n).as_str());
    }
    let target = seqs[4];

    storage.clear_gets();
    let snap = ns.state_at(target).await.unwrap();
    assert_eq!(
        snap.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![4u8])
    );
    assert!(
        storage.gets_containing(keys::log(&name, SegNo(1)).as_str()) >= 1,
        "log/…01 should have been fetched"
    );
}

/// A checkpoint whose body disagrees with its key about `last_seq` is bad like any other
/// damage: `state_at` skips it and uses the next older one.
#[tokio::test]
async fn state_at_skips_a_checkpoint_whose_last_seq_disagrees_with_its_key() {
    let (_engine, storage, ns, seqs, ckpts) = ckpt_fixture().await;
    let target = seqs[4];
    let qualifying: Vec<u64> = ckpts
        .iter()
        .filter(|(_, l)| *l <= target)
        .map(|(n, _)| *n)
        .collect();
    assert!(
        qualifying.len() >= 2,
        "need a checkpoint below the chosen one: {ckpts:?}"
    );
    let chosen = *qualifying.iter().max().unwrap();
    let name = Namespace::new("ckpts").unwrap();
    let key = ckpt_key_of(&name, &ckpts, chosen);
    let mut ck = decode_checkpoint(&get(&storage.inner, key.as_str()).await).unwrap();
    ck.last_seq = Seq(ck.last_seq.0 + 1);
    storage.replace(key.as_str(), encode_checkpoint(&ck));

    storage.clear_gets();
    let snap = ns.state_at(target).await.unwrap();
    assert_eq!(
        snap.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![4u8])
    );
    assert_eq!(storage.gets_containing("/ckpt/"), 2);
}

/// The key of the checkpoint at segment `n`, from the fixture's (segment, last_seq) pairs.
fn ckpt_key_of(name: &Namespace, ckpts: &[(u64, Seq)], n: u64) -> cambiumdb_core::storage::Key {
    let (_, last) = ckpts
        .iter()
        .find(|(m, _)| *m == n)
        .expect("a stored checkpoint");
    keys::ckpt(name, SegNo(n), *last)
}

#[tokio::test]
async fn txn_commit_without_updates_is_invalid_like_submit() {
    let (engine, _) = engine();
    let ns = engine.open("empty-txn").await.unwrap();
    let from_txn = ns.txn().commit().await.unwrap_err();
    let from_submit = ns.submit(OpBuilder::new("t")).await.unwrap_err();
    assert!(matches!(from_txn, SubmitError::Invalid(_)));
    assert_eq!(from_txn, from_submit);
}

#[tokio::test]
async fn inline_read_with_flipped_byte_is_corrupt_and_not_cached() {
    let (engine, storage) = engine();
    let ns = engine.open("workspace-a").await.unwrap();
    ns.submit(put("a", b"hello")).await.unwrap();

    let ns_id = Namespace::new("workspace-a").unwrap();
    let mut with_entries = vec![];
    for key in list(&storage.inner, keys::log_prefix(&ns_id)).await {
        if !decode_segment(&get(&storage.inner, &key).await)
            .unwrap()
            .entries
            .is_empty()
        {
            with_entries.push(key);
        }
    }
    assert_eq!(with_entries.len(), 1);
    let log_key = &with_entries[0];
    storage.corrupt(log_key);

    match ns.read("a").await {
        Err(ReadError::Corrupt(m)) => assert!(m.contains("CRC32C"), "{m}"),
        other => panic!("expected Corrupt, got {other:?}"),
    }

    storage.heal(log_key);
    storage.clear_gets();
    let value = ns.read("a").await.unwrap().unwrap();
    assert_eq!(value.content, Bytes::from_static(b"hello"));
    assert_eq!(storage.gets_containing("/log/"), 1);
}

#[tokio::test]
async fn read_returns_value_with_version_and_metadata() {
    let (engine, _) = engine();
    let ns = engine.open("value").await.unwrap();
    let op = OpBuilder::new("t").put("a", Bytes::from_static(b"v"), meta());
    let seq = seq_of(&ns.submit(op).await.unwrap());
    assert_eq!(
        ns.read("a").await.unwrap(),
        Some(Value {
            version: seq,
            metadata: meta(),
            content: Bytes::from_static(b"v"),
        })
    );
}

#[tokio::test]
async fn snapshot_get_reports_tombstone_as_deleted() {
    let (engine, _) = engine();
    let ns = engine.open("tomb").await.unwrap();
    let put_seq = seq_of(&ns.submit(put("a", b"v")).await.unwrap());
    let del_seq = seq_of(&ns.submit(OpBuilder::new("t").delete("a")).await.unwrap());
    assert_eq!(
        ns.state_at(del_seq).await.unwrap().get("a"),
        Some(ValueInfo {
            version: del_seq,
            metadata: Metadata::new(),
            size: 0,
            deleted: true,
        })
    );
    let live = ns.state_at(put_seq).await.unwrap().get("a").unwrap();
    assert!(!live.deleted);
    assert_eq!(live.size, 1);
}

#[tokio::test]
async fn recovery_timings_cover_each_recovery_phase() {
    let (engine, _storage) = engine();
    let ns = engine.open("workspace-a").await.unwrap();

    let timings = ns.recovery_timings().unwrap();
    let names: Vec<&str> = timings.phases.iter().map(|p| p.phase).collect();
    assert_eq!(
        names,
        [
            "claim_epoch",
            "load_checkpoint",
            "probe_tail",
            "write_fence",
            "check_fence"
        ]
    );
    for span in &timings.phases {
        assert!(span.in_handle <= span.wall, "{span:?}");
    }
    let sum: Duration = timings.phases.iter().map(|p| p.wall).sum();
    assert_eq!(timings.total(), sum);
}

#[tokio::test]
async fn recovery_timings_with_a_checkpoint_has_one_load_checkpoint_span() {
    let checkpoint = CheckpointPolicy {
        min_segments: 1,
        max_segments: 1,
        ..CheckpointPolicy::default()
    };
    let (engine, storage) = engine_checkpointing(checkpoint);
    let ns = engine.open("cold").await.unwrap();
    for v in [&b"v1"[..], b"v2", b"v3"] {
        ns.submit(put("a", v)).await.unwrap();
    }
    let ckpt_prefix = keys::ckpt_prefix(&Namespace::new("cold").unwrap());
    for _ in 0..200 {
        if !list(&storage.inner, ckpt_prefix.clone()).await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!list(&storage.inner, ckpt_prefix).await.is_empty());
    drop(ns);
    drop(engine);

    let engine = Engine::with_config(storage.clone(), config_checkpointing(checkpoint));
    let ns = engine.open("cold").await.unwrap();
    let timings = ns.recovery_timings().unwrap();
    let names: Vec<&str> = timings.phases.iter().map(|p| p.phase).collect();
    assert_eq!(
        names,
        [
            "claim_epoch",
            "load_checkpoint",
            "probe_tail",
            "write_fence",
            "check_fence"
        ]
    );
    assert_eq!(
        timings
            .phases
            .iter()
            .filter(|p| p.phase == "load_checkpoint")
            .count(),
        1
    );
}

fn system_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[test]
fn builder_ids_carry_now() {
    let now = system_now_ms();
    for id in [
        OpBuilder::new("a").id(),
        cambiumdb_engine::new_op_id(),
        OpBuilder::new("a").with_new_id().id(),
    ] {
        assert!(
            id.unix_ms().abs_diff(now) < 1_000,
            "{} vs {now}",
            id.unix_ms()
        );
    }
}

#[tokio::test]
async fn old_supplied_id_is_expired() {
    let (engine, _s) = engine_with(OwnerConfig {
        op_retention_ms: 1_000,
        ..OwnerConfig::default()
    });
    let ns = engine.open("expiry").await.unwrap();
    // The wall term of the cutoff is clamped to the newest logged id, so commit two fresh ops
    // first: the second one's segment carries the raised cutoff.
    ns.submit(put("a", b"1")).await.unwrap();
    ns.submit(put("b", b"2")).await.unwrap();
    let old = OpBuilder::new("late")
        .op_id(OpId::new(system_now_ms() - 10_000, [1; 10]))
        .put("c", Bytes::from("3"), meta());
    assert_eq!(ns.submit(old).await.unwrap(), Outcome::Expired);
    assert!(ns.read("c").await.unwrap().is_none());
}

#[tokio::test]
async fn far_future_supplied_id_invalid() {
    let (engine, _s) = engine();
    let ns = engine.open("future").await.unwrap();
    let far = OpBuilder::new("x")
        .op_id(OpId::new(system_now_ms() + 3_600_000, [2; 10]))
        .put("c", Bytes::from("3"), meta());
    assert!(matches!(
        ns.submit(far.clone()).await,
        Err(SubmitError::Invalid(_))
    ));
    // Nothing was sent: the namespace is still empty.
    assert!(ns.read("c").await.unwrap().is_none());
}

#[test]
fn balanced_is_default() {
    assert_eq!(
        EngineConfig::preset(Preset::Balanced, BucketKind::Standard).owner,
        OwnerConfig::default()
    );
    assert_eq!(
        EngineConfig::preset(Preset::Balanced, BucketKind::Express),
        EngineConfig::default()
    );
}

#[test]
fn latency_first_express_caps_rate() {
    let c = EngineConfig::preset(Preset::LatencyFirst, BucketKind::Express).owner;
    assert_eq!(c.window_us, 0);
    assert_eq!(c.max_put_rate, Some(140));
    let s = EngineConfig::preset(Preset::LatencyFirst, BucketKind::Standard).owner;
    assert_eq!((s.window_us, s.max_put_rate), (10_000, None));
}

#[test]
fn cost_first_values() {
    let c = EngineConfig::preset(Preset::CostFirst, BucketKind::Standard).owner;
    assert_eq!(c.window_us, 500_000);
    assert_eq!(c.op_retention_ms, 600_000);
    let p = Preset::CostFirst.checkpoint_policy();
    assert_eq!(p.ratio_permille, 1_000);
    assert_eq!(p.max_segments, 50_000);
    assert_eq!(p.keep_checkpoints, 1);
}

#[test]
fn presets_configure_the_compaction_pool() {
    let d = EngineConfig::default();
    assert_eq!(d.compactor, Some(CompactorConfig::default()));
    assert_eq!(
        (
            d.compactor_workers,
            d.compactor_memory_bytes,
            d.idle_close_after
        ),
        (1, 0, None)
    );
    for b in [BucketKind::Standard, BucketKind::Express] {
        let lf = EngineConfig::preset(Preset::LatencyFirst, b);
        assert_eq!(lf.compactor, Some(Preset::LatencyFirst.compactor_config()));
        assert_eq!(lf.compactor.unwrap().fallback_poll_us, 60_000_000);
        assert!(
            lf.compactor_memory_bytes > 0,
            "latency-first keeps indexes resident"
        );
        assert_eq!(lf.compactor_workers, 1);
        let cf = EngineConfig::preset(Preset::CostFirst, b);
        assert_eq!(cf.compactor, Some(Preset::CostFirst.compactor_config()));
        assert_eq!(cf.compactor_memory_bytes, 0);
    }
}

// ---- log retention (spec section 3.5) ------------------------------------------------------

/// An engine whose compactors checkpoint every segment, with log retention keeping `keep`.
fn engine_retaining(keep: u32) -> (Engine, Arc<TestStorage>) {
    let mut config = config_checkpointing(CheckpointPolicy {
        min_segments: 1,
        max_segments: 1,
        ..CheckpointPolicy::default()
    });
    if let Some(c) = config.compactor.as_mut() {
        c.log_retention = Some(LogRetention {
            keep_checkpoints: keep,
        });
    }
    let storage = Arc::new(TestStorage::default());
    (Engine::with_config(storage.clone(), config), storage)
}

/// Waits up to 10 s for GC to delete `log/<slot>` of `ns`.
async fn wait_trimmed(storage: &TestStorage, ns: &str, slot: u64) {
    let key = keys::log(&Namespace::new(ns).unwrap(), SegNo(slot));
    for _ in 0..1000 {
        if !list(
            &storage.inner,
            keys::log_prefix(&Namespace::new(ns).unwrap()),
        )
        .await
        .contains(&key.as_str().to_string())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} was never trimmed", key.as_str());
}

/// Commits "a" = `i` for each `i` in `values`, one segment each; returns the seqs.
async fn put_a(ns: &NamespaceHandle, values: std::ops::Range<u8>) -> Vec<Seq> {
    let mut seqs = vec![];
    for i in values {
        let op = OpBuilder::new("t").put("a", Bytes::from(vec![i]), Metadata::new());
        seqs.push(seq_of(&ns.submit(op).await.unwrap()));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    seqs
}

#[tokio::test]
async fn state_at_below_floor_trimmed() {
    let (engine, storage) = engine_retaining(1);
    let ns = engine_open(&engine, "trim").await;
    let seqs = put_a(&ns, 0..8).await;
    // Slot 1 is the owner's fence (kept); slot 2 holds the first "a", long overwritten.
    wait_trimmed(&storage, "trim", 2).await;

    match ns.state_at(seqs[0]).await {
        Err(ReadError::Trimmed { oldest }) => assert!(oldest > seqs[0], "{oldest:?}"),
        Err(e) => panic!("expected Trimmed, got {e:?}"),
        Ok(_) => panic!("expected Trimmed, got a snapshot"),
    }
    // At the end of the log everything is there.
    let last = *seqs.last().unwrap();
    let snap = ns.state_at(last).await.unwrap();
    assert_eq!(
        snap.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![7u8])
    );
}

#[tokio::test]
async fn snapshot_overtaken_by_floor_is_trimmed() {
    let (engine, storage) = engine_retaining(1);
    let ns = engine_open(&engine, "overtaken").await;
    let first = put_a(&ns, 0..1).await[0];
    // Nothing above `first` is committed yet, so nothing it needs can be trimmed yet.
    let snap = ns.state_at(first).await.unwrap();
    put_a(&ns, 1..8).await;
    wait_trimmed(&storage, "overtaken", 2).await;

    // What the snapshot knows is in memory; the value itself is gone.
    assert_eq!(snap.get("a").unwrap().version, first);
    match snap.read("a").await {
        Err(ReadError::Trimmed { oldest }) => assert!(oldest > first, "{oldest:?}"),
        other => panic!("expected Trimmed, got {other:?}"),
    }
}

#[tokio::test]
async fn live_read_unaffected_by_trim() {
    let (engine, storage) = engine_retaining(1);
    let ns = engine_open(&engine, "live").await;
    seq_of(&ns.submit(put("keep", b"k")).await.unwrap());
    let last = *put_a(&ns, 0..8).await.last().unwrap();
    // Slot 3 held the first "a"; slot 2 holds "keep", still live, so it is pinned.
    wait_trimmed(&storage, "live", 3).await;
    let name = Namespace::new("live").unwrap();
    assert!(list(&storage.inner, keys::log_prefix(&name))
        .await
        .contains(&keys::log(&name, SegNo(2)).as_str().to_string()));

    assert_eq!(
        ns.read("keep").await.unwrap().unwrap().content,
        Bytes::from_static(b"k")
    );
    assert_eq!(
        ns.read("a").await.unwrap().unwrap().content,
        Bytes::from(vec![7u8])
    );
    // So does a snapshot at the end of the log, and a reopen recovers it all.
    let snap = ns.state_at(last).await.unwrap();
    assert_eq!(
        snap.read("keep").await.unwrap().unwrap().content,
        Bytes::from_static(b"k")
    );
    drop(snap);
    drop(ns);
    let ns = engine_open(&engine, "live").await;
    assert_eq!(
        ns.read("keep").await.unwrap().unwrap().content,
        Bytes::from_static(b"k")
    );
}

/// Damage at or above the floor is not trimming: keeping 2, a slot of the floor's own
/// checkpoint range that goes missing reads `Corrupt`, though a newer summarised checkpoint
/// exists.
#[tokio::test]
async fn missing_slot_at_floor_is_corrupt_not_trimmed() {
    let (engine, storage) = engine_retaining(2);
    let ns = engine_open(&engine, "damaged").await;
    let seqs = put_a(&ns, 0..8).await;
    let name = Namespace::new("damaged").unwrap();
    // Settled: the newest two checkpoints, 8 and 9 (slot 1 is the fence), and GC below 8.
    let settled = || async {
        let ckpts = list(&storage.inner, keys::ckpt_prefix(&name)).await;
        ckpts.len() == 2 && ckpts[1] == keys::ckpt(&name, SegNo(9), seqs[7]).as_str()
    };
    let mut waited = 0;
    while !settled().await {
        waited += 1;
        assert!(waited < 1000, "checkpoints never settled at 8 and 9");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_trimmed(&storage, "damaged", 7).await;
    // The floor is ckpt/8 (last_seq seqs[6]); its "a" lives in slot 8. Damage it.
    let floor_seq = seqs[6];
    let key = keys::log(&name, SegNo(8));
    assert!(matches!(
        storage.inner.execute(StorageRequest::Delete { key }).await,
        StorageResponse::Delete(Ok(()))
    ));
    let snap = ns.state_at(floor_seq).await.unwrap();
    match snap.read("a").await {
        Err(ReadError::Corrupt(_)) => {}
        other => panic!("expected Corrupt, got {other:?}"),
    }
    // Below the floor it is trimming.
    assert!(matches!(
        ns.state_at(seqs[0]).await,
        Err(ReadError::Trimmed { oldest }) if oldest == floor_seq
    ));
}

/// An engine whose compactor (if `compactor`) checkpoints every segment with `log_retention`
/// keeping `keep` (or off).
fn engine_on(storage: &Arc<TestStorage>, keep: Option<u32>, compactor: bool) -> Engine {
    let mut config = config_checkpointing(CheckpointPolicy {
        min_segments: 1,
        max_segments: 1,
        ..CheckpointPolicy::default()
    });
    match config.compactor.as_mut() {
        Some(c) if compactor => {
            c.log_retention = keep.map(|keep_checkpoints| LogRetention { keep_checkpoints })
        }
        _ => config.compactor = None,
    }
    Engine::with_config(storage.clone(), config)
}

/// A keep-1 trimmer commits "a" eight times and trims, then closes; returns the seqs.
async fn trimmed_by_keep_1(storage: &Arc<TestStorage>, name: &str) -> Vec<Seq> {
    let trimmer = engine_on(storage, Some(1), true);
    let ns = engine_open(&trimmer, name).await;
    let seqs = put_a(&ns, 0..8).await;
    // Slot 1 is the fence; slots 2..9 hold the eight "a"s. Slot 7 holds seqs[5].
    wait_trimmed(storage, name, 7).await;
    drop(ns);
    drop(trimmer);
    seqs
}

/// The largest marker's `last_seq`, from the store.
async fn history_floor(storage: &TestStorage, name: &str) -> Seq {
    let ns = Namespace::new(name).unwrap();
    list(&storage.inner, keys::trim_prefix(&ns))
        .await
        .iter()
        .filter_map(|k| keys::parse_trim(&cambiumdb_core::storage::Key::new(k.clone()).unwrap()))
        .map(|(_, q)| q)
        .max()
        .expect("a history marker")
}

/// Whether a namespace runs log retention is fixed at its first open (spec section 3.6.11):
/// an engine whose compactor runs it off fails `InvalidConfig` on a retention-on namespace and
/// writes nothing; one with it on opens, whatever its `keep_checkpoints`, and classifies the
/// trim by its marker. An engine with no compactor deletes nothing, so it opens too and
/// carries the namespace's setting forward (ruling R77); the off compactor is still refused
/// after it.
#[tokio::test]
async fn open_with_another_log_retention_is_invalid_config() {
    let storage = Arc::new(TestStorage::default());
    let seqs = trimmed_by_keep_1(&storage, "fixed").await;
    let floor = history_floor(&storage, "fixed").await;
    let epochs = || async {
        list(
            &storage.inner,
            keys::epoch_prefix(&Namespace::new("fixed").unwrap()),
        )
        .await
    };
    let refused = || async {
        let before = epochs().await;
        match engine_on(&storage, None, true).open("fixed").await {
            Err(OpenError::InvalidConfig(m)) => assert!(m.contains("fixed at creation"), "{m}"),
            Err(e) => panic!("retention off: {e:?}"),
            Ok(_) => panic!("retention off: opened"),
        }
        assert_eq!(epochs().await, before, "the refused open claimed no epoch");
    };
    refused().await;
    let plain = engine_on(&storage, None, false);
    let ns = engine_open(&plain, "fixed").await;
    assert!(matches!(
        ns.state_at(seqs[0]).await,
        Err(ReadError::Trimmed { .. })
    ));
    drop(ns);
    drop(plain);
    let newest = epochs().await.into_iter().max().expect("an epoch");
    let record =
        cambiumdb_core::encoding::decode_epoch_record(&get(&storage.inner, &newest).await).unwrap();
    assert!(record.log_retention, "the compactor-less claim keeps on");
    refused().await;
    for keep in [1, 5] {
        let same = engine_on(&storage, Some(keep), true);
        let ns = engine_open(&same, "fixed").await;
        match ns.state_at(seqs[0]).await {
            Err(ReadError::Trimmed { oldest }) => assert!(oldest >= floor, "{oldest:?}"),
            Err(e) => panic!("keep {keep}: expected Trimmed, got {e:?}"),
            Ok(_) => panic!("keep {keep}: expected Trimmed, got a snapshot"),
        }
    }
}

/// A reader keeping 5 reads the band between a keep-1 trimmer's floor and where its own
/// floor would be as `Trimmed`: classification uses the marker, not the reader's own keep.
#[tokio::test]
async fn reader_with_other_keep_classifies_by_marker() {
    let storage = Arc::new(TestStorage::default());
    let seqs = trimmed_by_keep_1(&storage, "band").await;
    let floor = history_floor(&storage, "band").await;
    assert!(seqs[5] < floor);
    let reader = engine_on(&storage, Some(5), true);
    let ns = engine_open(&reader, "band").await;
    match ns.state_at(seqs[5]).await {
        Err(ReadError::Trimmed { oldest }) => assert!(oldest >= floor, "{oldest:?}"),
        Err(e) => panic!("expected Trimmed, got {e:?}"),
        Ok(_) => panic!("expected Trimmed, got a snapshot"),
    }
}

/// Storage for one of two engines whose first opens of a namespace race: each engine's first
/// `epoch/` List is answered only once both have listed (so both see no epoch), and the
/// `second` engine's first epoch put is sent only after the first engine's has landed.
struct RacingOpen {
    inner: Arc<MemoryStorage>,
    second: bool,
    both_listed: Arc<tokio::sync::Barrier>,
    first_put: Arc<tokio::sync::Notify>,
    listed: AtomicBool,
    put: AtomicBool,
}

#[async_trait::async_trait]
impl Storage for RacingOpen {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        match &req {
            StorageRequest::List { prefix }
                if prefix.as_str().ends_with("/epoch/")
                    && !self.listed.swap(true, Ordering::SeqCst) =>
            {
                let resp = self.inner.execute(req).await;
                self.both_listed.wait().await;
                resp
            }
            StorageRequest::PutIfAbsent { key, .. }
                if key.as_str().contains("/epoch/") && !self.put.swap(true, Ordering::SeqCst) =>
            {
                if self.second {
                    self.first_put.notified().await;
                    self.inner.execute(req).await
                } else {
                    let resp = self.inner.execute(req).await;
                    self.first_put.notify_one();
                    resp
                }
            }
            _ => self.inner.execute(req).await,
        }
    }
}

/// Two engines open a fresh namespace at once, both seeing no epoch; the one whose `epoch/1`
/// lands first wins. Returns (the winner's open, the loser's open, whether the namespace
/// records log retention on).
async fn race_first_opens(
    winner: Option<u32>,
    loser: Option<u32>,
) -> (
    Result<NamespaceHandle, OpenError>,
    Result<NamespaceHandle, OpenError>,
    bool,
) {
    let inner = Arc::new(MemoryStorage::new());
    let both_listed = Arc::new(tokio::sync::Barrier::new(2));
    let first_put = Arc::new(tokio::sync::Notify::new());
    let engine = |keep: Option<u32>, second: bool| {
        let storage = Arc::new(RacingOpen {
            inner: inner.clone(),
            second,
            both_listed: both_listed.clone(),
            first_put: first_put.clone(),
            listed: AtomicBool::new(false),
            put: AtomicBool::new(false),
        });
        let mut config = EngineConfig::default();
        if let Some(c) = config.compactor.as_mut() {
            c.log_retention = keep.map(|keep_checkpoints| LogRetention { keep_checkpoints });
        }
        Engine::with_config(storage, config)
    };
    let (w, l) = (engine(winner, false), engine(loser, true));
    let (won, lost) = tokio::join!(w.open("race"), l.open("race"));
    let epoch1 = keys::epoch(&Namespace::new("race").unwrap(), Epoch(1));
    let record =
        cambiumdb_core::encoding::decode_epoch_record(&get(&inner, epoch1.as_str()).await).unwrap();
    (won, lost, record.log_retention)
}

/// Racing first opens with different settings: exactly one serves (whichever `epoch/1` lands
/// first, in either order), and the other fails `InvalidConfig`, not `Busy` or `Corrupt`.
#[tokio::test]
async fn racing_first_opens_with_different_log_retention_one_serves() {
    for (winner, loser) in [(Some(1), None), (None, Some(1))] {
        let (won, lost, recorded) = race_first_opens(winner, loser).await;
        assert!(won.is_ok(), "{winner:?} won epoch/1: {:?}", won.err());
        assert!(
            matches!(lost, Err(OpenError::InvalidConfig(_))),
            "{loser:?} lost: {:?}",
            lost.err()
        );
        assert_eq!(recorded, winner.is_some());
    }
}

/// Racing first opens with the same setting behave as before (another `keep_checkpoints`
/// included): the loser claims `epoch/2` and serves; the winner serves or is fenced by it.
#[tokio::test]
async fn racing_first_opens_with_the_same_log_retention_both_proceed() {
    for (keep, other) in [(None, None), (Some(1), Some(1)), (Some(1), Some(2))] {
        let (won, lost, recorded) = race_first_opens(keep, other).await;
        assert!(lost.is_ok(), "{:?}", lost.err());
        assert!(
            matches!(won, Ok(_) | Err(OpenError::Fenced)),
            "{:?}",
            won.err()
        );
        assert_eq!(recorded, keep.is_some());
    }
}

/// A stale serving owner whose view the floor has overtaken reads `Trimmed`: a live read is
/// classified at the owner's index `last_seq`.
#[tokio::test]
async fn stale_live_read_below_floor_is_trimmed() {
    let storage = Arc::new(TestStorage::default());
    let stale = engine_on(&storage, Some(1), true);
    let old = engine_open(&stale, "stale").await;
    let first = seq_of(&old.submit(put("a", b"old")).await.unwrap());
    // Another engine opens the namespace (fencing `old`, which does not know yet), overwrites
    // "a" and trims the slot that held the old value.
    let trimmer = engine_on(&storage, Some(1), true);
    let new = engine_open(&trimmer, "stale").await;
    put_a(&new, 0..8).await;
    wait_trimmed(&storage, "stale", 2).await;
    assert!(history_floor(&storage, "stale").await > first);
    match old.read("a").await {
        Err(ReadError::Trimmed { oldest }) => assert!(oldest > first, "{oldest:?}"),
        other => panic!("expected Trimmed, got {other:?}"),
    }
    let mut txn = old.txn();
    assert!(matches!(
        txn.read("a").await,
        Err(ReadError::Trimmed { .. })
    ));
}

/// Checkpoints that change between every List make a failing `state_at` `Busy`, never
/// `Corrupt`.
#[tokio::test]
async fn state_at_busy_under_checkpoint_churn() {
    let storage = Arc::new(TestStorage::default());
    let engine = engine_on(&storage, None, false);
    let ns = engine_open(&engine, "churn").await;
    let seqs = put_a(&ns, 0..3).await;
    let name = Namespace::new("churn").unwrap();
    // The read fails every attempt (slot 2 is gone), and a qualifying checkpoint comes and
    // goes before every List.
    let gone = keys::log(&name, SegNo(2));
    assert!(matches!(
        storage
            .inner
            .execute(StorageRequest::Delete { key: gone })
            .await,
        StorageResponse::Delete(Ok(()))
    ));
    *storage.churn_ckpt.lock().unwrap() = Some(keys::ckpt(&name, SegNo(1), Seq(0)));
    match ns.state_at(seqs[2]).await {
        Err(ReadError::Busy { seq, attempts }) => {
            assert_eq!(seq, seqs[2]);
            assert_eq!(attempts, 3);
        }
        Err(e) => panic!("expected Busy, got {e:?}"),
        Ok(_) => panic!("expected Busy, got a snapshot"),
    }
    assert_eq!(storage.churned_lists.load(Ordering::SeqCst), 4);
    assert_eq!(
        ReadError::Busy {
            seq: Seq(7),
            attempts: 3
        }
        .to_string(),
        "state at seq 7 changed under 3 attempts; retry"
    );
}

/// An invalid config starts no compaction workers: every open fails anyway.
#[tokio::test]
async fn invalid_config_starts_no_pool() {
    let (engine, _) = engine_retaining(0);
    assert!(engine.compaction_stats().is_none());
    let (engine, _) = engine_retaining(1);
    assert!(engine.compaction_stats().is_some());
}

#[tokio::test]
async fn log_retention_keeping_none_is_rejected() {
    let (engine, _) = engine_retaining(0);
    let config = EngineConfig {
        compactor: Some(CompactorConfig {
            log_retention: Some(LogRetention {
                keep_checkpoints: 0,
            }),
            ..CompactorConfig::default()
        }),
        ..EngineConfig::default()
    };
    assert!(config.validate().is_err());
    assert!(matches!(
        engine.open("zero").await,
        Err(OpenError::InvalidConfig(_))
    ));
}

async fn engine_open(engine: &Engine, name: &str) -> NamespaceHandle {
    engine.open(name).await.unwrap()
}
