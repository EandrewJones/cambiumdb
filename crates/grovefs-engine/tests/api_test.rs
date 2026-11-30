use bytes::Bytes;
use grovefs_core::encoding::decode_segment;
use grovefs_core::keys;
use grovefs_core::owner::CloseReason;
use grovefs_core::storage::{StorageRequest, StorageResponse};
use grovefs_core::types::*;
use grovefs_engine::api::{Engine, OpBuilder, OpenError, SubmitError};
use grovefs_engine::driver::ClosedBy;
use grovefs_storage::{MemoryStorage, Storage};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn engine_with(config: OwnerConfig) -> (Engine, Arc<MemoryStorage>) {
    let storage = Arc::new(MemoryStorage::new());
    (Engine::new(storage.clone(), config), storage)
}

fn engine() -> (Engine, Arc<MemoryStorage>) {
    engine_with(OwnerConfig::default())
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

async fn list(storage: &MemoryStorage, prefix: grovefs_core::storage::Key) -> Vec<String> {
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
    let key = grovefs_core::storage::Key::new(key.to_string()).unwrap();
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
    let (engine, _) = engine();
    let ns = engine.open("workspace-a").await.unwrap();

    let out = ns
        .submit(OpBuilder::new("alice").put("a/b", Bytes::from_static(b"hello"), meta()))
        .await
        .unwrap();
    let seq = seq_of(&out);
    assert_eq!(seq, Seq(1));

    let (entry, bytes) = ns.read("a/b").await.unwrap().unwrap();
    assert_eq!(entry.version, seq);
    assert_eq!(entry.metadata, meta());
    assert_eq!(bytes, Bytes::from_static(b"hello"));
    // Served again (from the cache this time) with the same bytes.
    assert_eq!(ns.read("a/b").await.unwrap().unwrap().1, bytes);

    // Content over the inline threshold goes to a blob.
    let big = Bytes::from(vec![7u8; 20 << 10]);
    let out = ns
        .submit(OpBuilder::new("alice").put("big", big.clone(), Metadata::new()))
        .await
        .unwrap();
    let (entry, bytes) = ns.read("big").await.unwrap().unwrap();
    assert_eq!(entry.version, seq_of(&out));
    assert!(matches!(entry.location, Location::Blob { .. }));
    assert_eq!(bytes, big);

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
    let id = OpId([9; 16]);
    let out = ns.submit(put("c", b"x").op_id(id)).await.unwrap();
    assert_eq!(ns.outcome(id).await.unwrap(), Some(out));
    assert_eq!(ns.outcome(OpId([1; 16])).await.unwrap(), None);
}

#[tokio::test]
async fn txn_records_reads_into_op() {
    let (engine, storage) = engine();
    let ns = engine.open("txn").await.unwrap();
    let a_seq = seq_of(&ns.submit(put("a", b"one")).await.unwrap());

    let mut tx = ns.txn();
    let (entry, bytes) = tx.read("a").await.unwrap().unwrap();
    assert_eq!(entry.version, a_seq);
    assert_eq!(bytes, Bytes::from_static(b"one"));
    assert_eq!(tx.read("missing").await.unwrap(), None);
    tx.require("a", Requirement::VersionIs(a_seq)).unwrap();
    tx.put("b", Bytes::from_static(b"two"), Metadata::new())
        .unwrap();
    let out = tx.commit().await.unwrap();
    let b_seq = seq_of(&out);

    let ns_name = Namespace::new("txn").unwrap();
    let mut found = None;
    for key in list(&storage, keys::log_prefix(&ns_name)).await {
        let seg = decode_segment(&get(&storage, &key).await).unwrap();
        for e in seg.entries {
            if e.status == (LogStatus::Committed { seq: b_seq }) {
                found = Some(e);
            }
        }
    }
    let e = found.expect("txn op is in the log");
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
    let id = OpId([3; 16]);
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
async fn state_at_returns_past_value_after_overwrite() {
    let config = OwnerConfig {
        checkpoint_every_segments: 2,
        ..OwnerConfig::default()
    };
    let (engine, storage) = engine_with(config);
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

    // Wait for the periodic checkpoint so state_at starts from one.
    let ckpt_prefix = keys::ckpt_prefix(&Namespace::new("history").unwrap());
    for _ in 0..200 {
        if !list(&storage, ckpt_prefix.clone()).await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!list(&storage, ckpt_prefix).await.is_empty());

    for (seq, v) in seqs.iter().zip(values) {
        let snap = ns.state_at(*seq).await.unwrap();
        assert_eq!(snap.get("a").unwrap().version, *seq);
        assert_eq!(snap.read("a").await.unwrap().unwrap().1, Bytes::from(v));
        assert_eq!(snap.get("b"), None);
    }

    let snap = ns.state_at(first).await.unwrap();
    let (entry, bytes) = snap.read("b").await.unwrap().unwrap();
    assert_eq!(entry.version, first);
    assert_eq!(bytes, Bytes::from(first_val));
    let (now, now_bytes) = ns.read("b").await.unwrap().unwrap();
    assert_eq!(now_bytes, Bytes::from(second_val));
    // Same segment: the snapshot really was truncated mid-segment.
    assert_eq!(
        std::mem::discriminant(&entry.location),
        std::mem::discriminant(&now.location)
    );
    if let (Location::Inline { segment: s0, .. }, Location::Inline { segment: s1, .. }) =
        (&entry.location, &now.location)
    {
        assert_eq!(s0, s1);
    }

    let empty = ns.state_at(Seq(0)).await.unwrap();
    assert_eq!(empty.get("a"), None);
    let last = seqs.iter().max().unwrap().max(&s1).max(&s2).0;
    assert!(ns.state_at(Seq(last + 1)).await.is_err());
}

#[tokio::test]
async fn reopen_after_drop_recovers_state() {
    let (engine, _) = engine();
    let ns = engine.open("durable").await.unwrap();
    let id = OpId([5; 16]);
    let out = ns.submit(put("k", b"kept").op_id(id)).await.unwrap();
    drop(ns);

    let ns = engine.open("durable").await.unwrap();
    let (entry, bytes) = ns.read("k").await.unwrap().unwrap();
    assert_eq!(entry.version, seq_of(&out));
    assert_eq!(bytes, Bytes::from_static(b"kept"));
    assert_eq!(ns.outcome(id).await.unwrap(), Some(out.clone()));
    // Exactly-once across owners: resubmitting returns the stored outcome.
    assert_eq!(ns.submit(put("k", b"again").op_id(id)).await.unwrap(), out);
}

#[tokio::test]
async fn invalid_namespace_name_is_open_error() {
    let (engine, _) = engine();
    for bad in ["", "Upper", "a/b", "..", &"x".repeat(129)] {
        assert!(
            matches!(engine.open(bad).await, Err(OpenError::InvalidName)),
            "{bad:?}"
        );
    }
}

#[tokio::test]
async fn closed_namespace_rejects_submit() {
    let storage = Arc::new(MemoryStorage::new());
    let e1 = Engine::new(storage.clone(), OwnerConfig::default());
    let e2 = Engine::new(storage.clone(), OwnerConfig::default());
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
    assert!(first.outcome(OpId([1; 16])).await.is_err());

    // The second owner is unaffected.
    assert_eq!(
        second.read("a").await.unwrap().unwrap().1,
        Bytes::from_static(b"2")
    );
}
