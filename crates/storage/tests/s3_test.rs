use bytes::Bytes;
use cambiumdb_core::conformance::check;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_storage::conformance::run_suite;
use cambiumdb_storage::s3::{S3Config, S3Storage};
use cambiumdb_storage::Storage;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const BUCKET: &str = "cambiumdb-test";

struct Seaweed {
    _container: ContainerAsync<GenericImage>,
    endpoint: String,
}

fn cfg(endpoint: &str) -> S3Config {
    S3Config {
        bucket: BUCKET.into(),
        region: "us-east-1".into(),
        endpoint: Some(endpoint.into()),
        allow_http: true,
        access_key: Some("test".into()),
        secret_key: Some("test".into()),
        session_token: None,
        express: false,
        request_timeout: Duration::from_secs(10),
    }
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
    Seaweed {
        _container: container,
        endpoint: format!("http://127.0.0.1:{port}"),
    }
}

fn k(s: &str) -> Key {
    Key::new(s.to_string()).unwrap()
}

fn put_req(key: &str) -> StorageRequest {
    StorageRequest::PutIfAbsent {
        key: k(key),
        bytes: Bytes::from_static(b"x"),
    }
}

/// A listener that accepts connections and never answers.
async fn silent_server() -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            if let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        }
    });
    format!("http://{addr}")
}

/// A listener that answers every request with the given canned status line.
async fn canned_server(status: &'static str) -> (String, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                continue;
            };
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let _ = s.read(&mut buf).await;
                let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>X</Code><Message>m</Message></Error>";
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), hits)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seaweedfs_passes_conformance_suite() {
    let sw = start_seaweed().await;
    let s = S3Storage::new(cfg(&sw.endpoint)).unwrap();
    let trace = run_suite(Arc::new(s), "suite/s3/").await;
    assert!(!trace.is_empty());
    assert_eq!(check(&trace), Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seaweedfs_racing_creators_one_winner() {
    let sw = start_seaweed().await;
    let clients: Vec<Arc<S3Storage>> = (0..4)
        .map(|_| Arc::new(S3Storage::new(cfg(&sw.endpoint)).unwrap()))
        .collect();
    for i in 0..50 {
        let key = format!("race/{i:03}");
        let mut handles = Vec::new();
        for c in &clients {
            let c = c.clone();
            let req = put_req(&key);
            handles.push(tokio::spawn(async move { c.execute(req).await }));
        }
        let mut created = 0;
        for h in handles {
            match h.await.unwrap() {
                StorageResponse::Put(Ok(PutOutcome::Created)) => created += 1,
                StorageResponse::Put(Ok(PutOutcome::AlreadyExists)) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(created, 1, "key {key}");
    }
}

#[tokio::test]
async fn put_timeout_maps_to_ambiguous() {
    let endpoint = silent_server().await;
    let mut c = cfg(&endpoint);
    c.request_timeout = Duration::from_millis(200);
    let s = S3Storage::new(c).unwrap();
    assert_eq!(
        s.execute(put_req("a")).await,
        StorageResponse::Put(Err(StorageError::Ambiguous))
    );
}

#[tokio::test]
async fn get_timeout_maps_to_transient() {
    let endpoint = silent_server().await;
    let mut c = cfg(&endpoint);
    c.request_timeout = Duration::from_millis(200);
    let s = S3Storage::new(c).unwrap();
    let r = s
        .execute(StorageRequest::Get {
            key: k("a"),
            range: None,
        })
        .await;
    assert_eq!(r, StorageResponse::Get(Err(StorageError::Transient)));
    let r = s.execute(StorageRequest::List { prefix: k("a") }).await;
    assert_eq!(r, StorageResponse::List(Err(StorageError::Transient)));
}

#[tokio::test]
async fn wrong_credentials_are_permanent() {
    let (endpoint, _) = canned_server("403 Forbidden").await;
    let s = S3Storage::new(cfg(&endpoint)).unwrap();
    assert!(matches!(
        s.execute(put_req("a")).await,
        StorageResponse::Put(Err(StorageError::Permanent(_)))
    ));
}

#[tokio::test]
async fn server_errors_on_put_are_ambiguous_and_on_get_transient() {
    for status in ["500 Internal Server Error", "503 Slow Down"] {
        let (endpoint, hits) = canned_server(status).await;
        let s = S3Storage::new(cfg(&endpoint)).unwrap();
        assert_eq!(
            s.execute(put_req("a")).await,
            StorageResponse::Put(Err(StorageError::Ambiguous)),
            "{status}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1, "put must make one attempt");
        let r = s
            .execute(StorageRequest::Get {
                key: k("a"),
                range: None,
            })
            .await;
        assert_eq!(
            r,
            StorageResponse::Get(Err(StorageError::Transient)),
            "{status}"
        );
    }
}

#[tokio::test]
async fn put_409_conflict_is_transient() {
    let (endpoint, hits) = canned_server("409 Conflict").await;
    let s = S3Storage::new(cfg(&endpoint)).unwrap();
    assert_eq!(
        s.execute(put_req("a")).await,
        StorageResponse::Put(Err(StorageError::Transient))
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn put_412_is_already_exists_and_408_timeouts_classify() {
    let (e, _) = canned_server("412 Precondition Failed").await;
    let s = S3Storage::new(cfg(&e)).unwrap();
    assert_eq!(
        s.execute(put_req("a")).await,
        StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
    );
    let (e, _) = canned_server("408 Request Timeout").await;
    let s = S3Storage::new(cfg(&e)).unwrap();
    assert_eq!(
        s.execute(put_req("a")).await,
        StorageResponse::Put(Err(StorageError::Ambiguous))
    );
    let r = s
        .execute(StorageRequest::Get {
            key: k("a"),
            range: None,
        })
        .await;
    assert_eq!(r, StorageResponse::Get(Err(StorageError::Transient)));
}
