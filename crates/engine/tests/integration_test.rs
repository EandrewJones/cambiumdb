//! End-to-end tests of the engine over real backends: SeaweedFS (S3) and the local filesystem.
use bytes::Bytes;
use cambiumdb_core::types::*;
use cambiumdb_engine::api::{Engine, OpBuilder};
use cambiumdb_engine::demo;
use cambiumdb_storage::s3::{S3Config, S3Storage};
use cambiumdb_storage::{LocalFsStorage, MemoryStorage, Storage};
use std::sync::Arc;
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const BUCKET: &str = "cambiumdb-test";

struct Seaweed {
    _container: ContainerAsync<GenericImage>,
    storage: Arc<dyn Storage>,
}

/// Create the bucket with a bare HTTP PUT; SeaweedFS without an identity config is open.
async fn create_bucket(port: u16) -> bool {
    let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)).await else {
        return false;
    };
    let req = format!(
        "PUT /{BUCKET} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return false;
    }
    let mut buf = Vec::new();
    let _ = s.read_to_end(&mut buf).await;
    String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 200")
}

async fn start_seaweed() -> Seaweed {
    let container = GenericImage::new("chrislusf/seaweedfs", "4.55")
        .with_exposed_port(8333.tcp())
        .with_wait_for(WaitFor::Nothing)
        .with_cmd(["server", "-s3", "-dir=/data", "-ip.bind=0.0.0.0"])
        .start()
        .await
        .expect("start seaweedfs");
    let port = container.get_host_port_ipv4(8333).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !create_bucket(port).await {
        assert!(
            std::time::Instant::now() < deadline,
            "seaweedfs not ready in 60s"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let storage = S3Storage::new(S3Config {
        bucket: BUCKET.into(),
        region: "us-east-1".into(),
        endpoint: Some(format!("http://127.0.0.1:{port}")),
        allow_http: true,
        access_key: Some("test".into()),
        secret_key: Some("test".into()),
        session_token: None,
        express: false,
        request_timeout: Duration::from_secs(10),
    })
    .unwrap();
    Seaweed {
        _container: container,
        storage: Arc::new(storage),
    }
}

fn put(origin: &str, path: &str, content: &'static [u8]) -> OpBuilder {
    OpBuilder::new(origin).put(path, Bytes::from_static(content), Metadata::new())
}

/// Commit a multi-path op, drop the engine, then recover with a new one over the same storage:
/// content, versions and the committed outcome must all survive.
async fn commit_and_recover(storage: Arc<dyn Storage>) {
    let engine = Engine::new(storage.clone());
    let ns = engine.open("e2e").await.unwrap();
    let op =
        put("t", "a.txt", b"alpha").put("dir/b.txt", Bytes::from_static(b"beta"), Metadata::new());
    let id = op.id();
    let Outcome::Committed { seq } = ns.submit(op).await.unwrap() else {
        panic!("expected commit")
    };
    assert_eq!(ns.read("a.txt").await.unwrap().unwrap().content, "alpha");
    drop(ns);
    drop(engine);

    let engine = Engine::new(storage);
    let ns = engine.open("e2e").await.unwrap();
    let value = ns.read("dir/b.txt").await.unwrap().unwrap();
    assert_eq!(value.content, "beta");
    assert_eq!(value.version, seq);
    assert_eq!(
        ns.outcome(id).await.unwrap(),
        Some(Outcome::Committed { seq })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn seaweedfs_end_to_end_commit_and_recover() {
    let sw = start_seaweed().await;
    commit_and_recover(sw.storage.clone()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn localfs_end_to_end_commit_and_recover() {
    let dir = tempfile::tempdir().unwrap();
    commit_and_recover(Arc::new(
        LocalFsStorage::new(dir.path().to_path_buf()).unwrap(),
    ))
    .await;
}

/// Sizes around the 16 KiB inline threshold (0 is valid) round-trip, before and after recovery.
async fn threshold_round_trip(storage: Arc<dyn Storage>, label: &str) {
    let sizes = [0usize, 16384, 16385];
    let engine = Engine::new(storage.clone());
    let ns = engine.open("thresh").await.unwrap();
    for n in sizes {
        let content = Bytes::from(vec![n as u8 ^ 0x5a; n]);
        let path = format!("f{n}");
        let out = ns
            .submit(OpBuilder::new("t").put(&path, content.clone(), Metadata::new()))
            .await
            .unwrap();
        assert!(matches!(out, Outcome::Committed { .. }), "{label} {n}");
    }
    drop(ns);
    drop(engine);
    let engine = Engine::new(storage);
    let ns = engine.open("thresh").await.unwrap();
    for n in sizes {
        let value = ns.read(&format!("f{n}")).await.unwrap().unwrap();
        assert_eq!(value.content.len(), n, "{label} {n}");
        assert_eq!(value.content, vec![n as u8 ^ 0x5a; n], "{label} {n}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_threshold_boundaries_round_trip() {
    threshold_round_trip(Arc::new(MemoryStorage::default()), "memory").await;
    let dir = tempfile::tempdir().unwrap();
    threshold_round_trip(
        Arc::new(LocalFsStorage::new(dir.path().to_path_buf()).unwrap()),
        "localfs",
    )
    .await;
    let sw = start_seaweed().await;
    threshold_round_trip(sw.storage.clone(), "seaweedfs").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn demo_walkthrough_runs_on_memory() {
    let mut out = Vec::new();
    demo::run(&["walkthrough", "--backend", "memory"], &mut out)
        .await
        .unwrap();
    let text = String::from_utf8(out).unwrap();
    let line = |prefix: &str| {
        text.lines()
            .find(|l| l.starts_with(prefix))
            .unwrap_or_else(|| panic!("no line starting {prefix:?} in:\n{text}"))
    };
    assert!(line("outcome(").contains("Conflict"), "{text}");
    assert!(line("state_at(").contains("\"a, first draft\""), "{text}");
    assert!(line("now:").contains("\"a, rewritten by bob\""), "{text}");
    assert!(
        text.contains("failed: notes/a.txt required VersionIs"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demo_bench_runs_on_memory() {
    let mut out = Vec::new();
    demo::run(
        &[
            "bench",
            "--backend",
            "memory",
            "--rate",
            "200",
            "--secs",
            "1",
            "--window-ms",
            "5",
            "--checkpoint-ratio",
            "0.5",
            "--checkpoint-max-segments",
            "50",
        ],
        &mut out,
    )
    .await
    .unwrap();
    let text = String::from_utf8(out).unwrap();
    assert!(text.contains("ack p99"), "{text}");
    assert!(text.contains("max schedule slip"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_start_reports_phase_split_and_median() {
    let mut out = Vec::new();
    let r = demo::run(
        &[
            "cold-start",
            "--backend",
            "memory",
            "--paths",
            "3000",
            "--tail-segments",
            "5",
            "--tail-bytes",
            "65536",
            "--repeats",
            "2",
            "--batch",
            "500",
        ],
        &mut out,
    )
    .await;
    let text = String::from_utf8(out).unwrap();
    assert!(r.is_ok(), "{r:?}\n{text}");
    for want in [
        "median",
        "ckpt list+get",
        "ckpt decode",
        "probe_tail",
        "checkpoint gets: 1",
        "tail segments read: ",
    ] {
        assert!(text.contains(want), "missing {want:?} in:\n{text}");
    }
    let median = text
        .lines()
        .find(|l| l.starts_with("| median |"))
        .unwrap_or_else(|| panic!("no median row in:\n{text}"));
    let cells: Vec<&str> = median
        .trim_matches('|')
        .split('|')
        .map(str::trim)
        .skip(1)
        .collect();
    assert_eq!(cells.len(), 8, "{median}");
    // check_break (the 7th column) is empty: no open here meets a broken hash chain.
    assert_eq!(cells[6], "-", "{median}");
    for (i, c) in cells.into_iter().enumerate().filter(|(i, _)| *i != 6) {
        assert!(
            c.parse::<f64>().is_ok(),
            "non-numeric cell {i} {c:?} in {median}"
        );
    }
}

#[tokio::test]
async fn demo_rejects_unknown_flags() {
    let mut out = Vec::new();
    let cases: [&[&str]; 3] = [
        &[
            "cold-start",
            "--backend",
            "memory",
            "--paths",
            "10",
            "--ckpt-every",
            "5",
        ],
        &["walkthrough", "--backend", "memory", "--paths", "10"],
        &[
            "bench",
            "--backend",
            "memory",
            "--rate",
            "1",
            "--secs",
            "1",
            "--window-ms",
            "0",
            "--paths",
            "1",
        ],
    ];
    for args in cases {
        let err = demo::run(args, &mut out).await.unwrap_err();
        assert!(err.contains("unknown option"), "{args:?}: {err}");
        assert!(err.contains("usage:"), "{args:?}: {err}");
    }
}
