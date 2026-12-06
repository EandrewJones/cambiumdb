use bytes::Bytes;
use cambiumdb_core::conformance::check;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_storage::conformance as suite;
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

/// Racing creators: at most one `Created`, and the stored object is a writer's payload.
///
/// SeaweedFS sometimes holds a losing conditional put open until the client times out
/// (measured 2026-12-03: 81 of 320 puts with 16 clients), so a loser may report `Ambiguous`,
/// or `Transient` for a 409 conflict. Neither may hide a second winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seaweedfs_racing_creators_one_winner() {
    let sw = start_seaweed().await;
    let clients: Vec<Arc<S3Storage>> = (0..4)
        .map(|_| {
            let mut c = cfg(&sw.endpoint);
            c.request_timeout = Duration::from_secs(3);
            Arc::new(S3Storage::new(c).unwrap())
        })
        .collect();
    // SeaweedFS grows its volumes on the first write, which can outlast a short timeout.
    let warm = S3Storage::new(cfg(&sw.endpoint)).unwrap();
    assert_eq!(
        warm.execute(put_req("race/warm")).await,
        StorageResponse::Put(Ok(PutOutcome::Created))
    );
    for round in 0..50 {
        let key = format!("race/{round:03}");
        let mut handles = Vec::new();
        for (i, c) in clients.iter().enumerate() {
            let c = c.clone();
            let req = StorageRequest::PutIfAbsent {
                key: k(&key),
                bytes: Bytes::from(vec![i as u8; 64]),
            };
            handles.push(tokio::spawn(async move { c.execute(req).await }));
        }
        let mut winner = None;
        let mut unknown = Vec::new();
        for (i, h) in handles.into_iter().enumerate() {
            match h.await.unwrap() {
                StorageResponse::Put(Ok(PutOutcome::Created)) => {
                    assert!(winner.is_none(), "two winners for {key}");
                    winner = Some(i as u8);
                }
                StorageResponse::Put(Ok(PutOutcome::AlreadyExists)) => {}
                StorageResponse::Put(Err(StorageError::Ambiguous)) => unknown.push(i as u8),
                StorageResponse::Put(Err(StorageError::Transient)) => {}
                other => panic!("unexpected {other:?} for {key}"),
            }
        }
        let stored = match clients[0]
            .execute(StorageRequest::Get {
                key: k(&key),
                range: None,
            })
            .await
        {
            StorageResponse::Get(Ok(b)) => b,
            other => panic!("read back {key}: {other:?}"),
        };
        match (winner, stored) {
            (Some(w), Some(b)) => assert_eq!(b, Bytes::from(vec![w; 64]), "{key}"),
            (Some(w), None) => panic!("{key}: writer {w} was told Created but nothing is stored"),
            (None, Some(b)) => {
                let w = b[0];
                assert_eq!(b, Bytes::from(vec![w; 64]), "{key}");
                assert!(
                    unknown.contains(&w),
                    "{key}: stored by {w}, who was told it lost"
                );
            }
            // Every writer that could have won timed out without applying.
            (None, None) => assert!(!unknown.is_empty(), "{key}: nobody won"),
        }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seaweedfs_delete_scenarios_conform() {
    let sw = start_seaweed().await;
    let s: Arc<dyn Storage> = Arc::new(S3Storage::new(cfg(&sw.endpoint)).unwrap());
    for trace in [
        suite::delete_then_get_none(s.clone(), "d/then/").await,
        suite::delete_missing_ok(s.clone(), "d/missing/").await,
        suite::recreate_after_delete_created(s.clone(), "d/recreate/").await,
        suite::delete_leaves_neighbours(s.clone(), "d/neighbours/").await,
    ] {
        assert!(!trace.is_empty());
        assert_eq!(check(&trace), Ok(()));
    }
}

fn delete_req(key: &str) -> StorageRequest {
    StorageRequest::Delete { key: k(key) }
}

#[tokio::test]
async fn delete_timeout_maps_to_ambiguous() {
    let endpoint = silent_server().await;
    let mut c = cfg(&endpoint);
    c.request_timeout = Duration::from_millis(200);
    let s = S3Storage::new(c).unwrap();
    assert_eq!(
        s.execute(delete_req("a")).await,
        StorageResponse::Delete(Err(StorageError::Ambiguous))
    );
}

#[tokio::test]
async fn delete_statuses_classify_with_one_attempt() {
    for (status, want) in [
        ("500 Internal Server Error", Err(StorageError::Ambiguous)),
        ("503 Slow Down", Err(StorageError::Ambiguous)),
        ("404 Not Found", Ok(())),
    ] {
        let (endpoint, hits) = canned_server(status).await;
        let s = S3Storage::new(cfg(&endpoint)).unwrap();
        assert_eq!(
            s.execute(delete_req("a")).await,
            StorageResponse::Delete(want),
            "{status}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1, "{status}: one attempt");
    }
    let (endpoint, _) = canned_server("403 Forbidden").await;
    let s = S3Storage::new(cfg(&endpoint)).unwrap();
    assert!(matches!(
        s.execute(delete_req("a")).await,
        StorageResponse::Delete(Err(StorageError::Permanent(_)))
    ));
}
