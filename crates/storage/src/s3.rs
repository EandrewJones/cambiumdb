//! S3 backend on `object_store`: one attempt per request, create-only puts, and honest errors.
//!
//! The core resolves an ambiguous put by reading the slot back, which only works if this
//! backend never retries on its own (a retry of a landed-but-unacknowledged put would come
//! back as `AlreadyExists`) and reports an unknown outcome as `Ambiguous`.
use crate::Storage;
use bytes::Bytes;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use futures::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::client::HttpError;
use object_store::path::Path;
use object_store::{
    ClientOptions, Error as OsError, GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode,
    PutOptions, PutPayload, RetryConfig,
};
use std::error::Error as StdError;
use std::ops::Range;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub allow_http: bool,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    /// Session token for temporary credentials (SSO or assumed-role keys).
    pub session_token: Option<String>,
    /// Use S3 Express One Zone session authentication.
    pub express: bool,
    /// Per-request timeout; a put or delete that hits it is `Ambiguous`.
    pub request_timeout: Duration,
}

/// A directory bucket (S3 Express One Zone) is named `<base>--<zone>--x-s3`.
pub fn is_directory_bucket(bucket: &str) -> bool {
    bucket.ends_with("--x-s3")
}

impl S3Config {
    /// Settings for `bucket` from the environment.
    ///
    /// Region: `CAMBIUMDB_S3_REGION`, then `AWS_REGION`, else `us-east-1`. Endpoint:
    /// `CAMBIUMDB_S3_ENDPOINT`. `allow_http`: `CAMBIUMDB_S3_ALLOW_HTTP=1` or an `http://`
    /// endpoint. Keys: `CAMBIUMDB_S3_ACCESS_KEY` / `AWS_ACCESS_KEY_ID`,
    /// `CAMBIUMDB_S3_SECRET_KEY` / `AWS_SECRET_ACCESS_KEY`. The session token follows the
    /// access key's source: `CAMBIUMDB_S3_SESSION_TOKEN` (optional) with `CAMBIUMDB_S3_ACCESS_KEY`,
    /// `AWS_SESSION_TOKEN` with `AWS_ACCESS_KEY_ID`, and none when there is no access key.
    /// `express` follows the bucket name.
    pub fn from_env(bucket: &str) -> S3Config {
        let env = |k: &str| std::env::var(k).ok();
        let endpoint = env("CAMBIUMDB_S3_ENDPOINT");
        let allow_http = env("CAMBIUMDB_S3_ALLOW_HTTP").as_deref() == Some("1")
            || endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("http://"));
        let (access_key, session_token) = match env("CAMBIUMDB_S3_ACCESS_KEY") {
            Some(k) => (Some(k), env("CAMBIUMDB_S3_SESSION_TOKEN")),
            None => match env("AWS_ACCESS_KEY_ID") {
                Some(k) => (Some(k), env("AWS_SESSION_TOKEN")),
                None => (None, None),
            },
        };
        S3Config {
            bucket: bucket.into(),
            region: env("CAMBIUMDB_S3_REGION")
                .or_else(|| env("AWS_REGION"))
                .unwrap_or_else(|| "us-east-1".into()),
            endpoint,
            allow_http,
            access_key,
            secret_key: env("CAMBIUMDB_S3_SECRET_KEY").or_else(|| env("AWS_SECRET_ACCESS_KEY")),
            session_token,
            express: is_directory_bucket(bucket),
            request_timeout: Duration::from_secs(10),
        }
    }
}

pub struct S3Storage {
    store: AmazonS3,
    /// Kept to build an independent client (`Storage::independent_client`).
    cfg: S3Config,
}

impl S3Storage {
    pub fn new(cfg: S3Config) -> Result<Self, StorageError> {
        let kept = cfg.clone();
        let express = cfg.express || is_directory_bucket(&cfg.bucket);
        let mut b = AmazonS3Builder::new()
            .with_bucket_name(cfg.bucket)
            .with_region(cfg.region)
            .with_s3_express(express)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_client_options(
                // `with_client_options` replaces all client options, so allow_http lives here.
                ClientOptions::new()
                    .with_allow_http(cfg.allow_http)
                    .with_timeout(cfg.request_timeout)
                    .with_connect_timeout(cfg.request_timeout),
            );
        if let Some(e) = cfg.endpoint {
            b = b.with_endpoint(e);
        }
        if let Some(a) = cfg.access_key {
            b = b.with_access_key_id(a);
        }
        if let Some(s) = cfg.secret_key {
            b = b.with_secret_access_key(s);
        }
        if let Some(t) = cfg.session_token {
            b = b.with_token(t);
        }
        let store = b
            .build()
            .map_err(|e| StorageError::Permanent(e.to_string()))?;
        Ok(S3Storage { store, cfg: kept })
    }
}

fn path(key: &Key) -> Result<Path, StorageError> {
    Path::parse(key.as_str().trim_end_matches('/'))
        .map_err(|e| StorageError::Permanent(format!("key not representable: {e}")))
}

/// What the wire told us, found by walking the error's source chain.
enum Cause {
    /// The server answered with this HTTP status.
    Status(u16),
    /// The request failed at the transport level (timeout, reset, connect, ...).
    Transport,
    Unknown,
}

/// `object_store` keeps its retry-layer error types private, so the status code is read from
/// the stable text of `RequestError::Status`: "Server returned non-2xx status code: 503 ...".
fn status_in(msg: &str) -> Option<u16> {
    let rest = msg.split("non-2xx status code: ").nth(1)?;
    rest.get(..3)?.parse().ok()
}

fn cause(e: &OsError) -> Cause {
    let mut cur: Option<&(dyn StdError + 'static)> = Some(e);
    while let Some(err) = cur {
        if err.downcast_ref::<HttpError>().is_some() {
            return Cause::Transport;
        }
        if let Some(s) = status_in(&err.to_string()) {
            return Cause::Status(s);
        }
        cur = err.source();
    }
    Cause::Unknown
}

/// A put or delete that failed: the server may have applied it.
fn write_error(e: &OsError) -> StorageError {
    match cause(e) {
        Cause::Status(s) if (400..500).contains(&s) && s != 429 && s != 408 => {
            StorageError::Permanent(e.to_string())
        }
        // Timeout, reset, 5xx, throttling, or something we cannot classify: the server may
        // have applied the put, so the caller must read the slot back.
        _ => StorageError::Ambiguous,
    }
}

fn read_error(e: &OsError) -> StorageError {
    match cause(e) {
        Cause::Transport => StorageError::Transient,
        Cause::Status(s) if s >= 500 || s == 429 || s == 408 => StorageError::Transient,
        _ => StorageError::Permanent(e.to_string()),
    }
}

impl S3Storage {
    async fn put(&self, key: &Key, bytes: Bytes) -> Result<PutOutcome, StorageError> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self
            .store
            .put_opts(&path(key)?, PutPayload::from(bytes), opts)
            .await
        {
            Ok(_) => Ok(PutOutcome::Created),
            // object_store maps 412, 304 and 409 all to AlreadyExists. Only 412/304 mean the
            // slot is occupied; a 409 ConditionalRequestConflict means a concurrent conditional
            // write is in flight and this request did not apply.
            Err(e @ OsError::AlreadyExists { .. }) => match cause(&e) {
                Cause::Status(409) => Err(StorageError::Transient),
                _ => Ok(PutOutcome::AlreadyExists),
            },
            Err(e) => Err(write_error(&e)),
        }
    }

    /// A missing key is `Ok`. One attempt (retries are off), and any failure that leaves the
    /// outcome unknown, a timeout above all, is `Ambiguous`; deleting again is safe.
    async fn delete(&self, key: &Key) -> Result<(), StorageError> {
        match self.store.delete(&path(key)?).await {
            Ok(()) | Err(OsError::NotFound { .. }) => Ok(()),
            Err(e) => Err(write_error(&e)),
        }
    }

    async fn get(
        &self,
        key: &Key,
        range: Option<Range<u64>>,
    ) -> Result<Option<Bytes>, StorageError> {
        let p = path(key)?;
        let range = match range {
            // A bounded empty range is invalid on the wire; an empty read of anything is empty.
            Some(r) if r.start >= r.end => {
                return match self.store.head(&p).await {
                    Ok(_) => Ok(Some(Bytes::new())),
                    Err(OsError::NotFound { .. }) => Ok(None),
                    Err(e) => Err(read_error(&e)),
                };
            }
            Some(r) => Some(GetRange::Bounded(r)),
            None => None,
        };
        let opts = GetOptions {
            range,
            ..Default::default()
        };
        match self.store.get_opts(&p, opts).await {
            Ok(r) => r.bytes().await.map(Some).map_err(|e| read_error(&e)),
            Err(OsError::NotFound { .. }) => Ok(None),
            // The range starts at or past the end of the object: nothing to read.
            Err(e) if matches!(cause(&e), Cause::Status(416)) => Ok(Some(Bytes::new())),
            Err(e) => Err(read_error(&e)),
        }
    }

    async fn list(&self, prefix: &Key) -> Result<Vec<Key>, StorageError> {
        // `object_store` lists by directory; list the directory containing the prefix and
        // filter on the exact string prefix.
        let s = prefix.as_str();
        let dir = s.rfind('/').map(|i| &s[..i]).unwrap_or("");
        let dir_path =
            if dir.is_empty() {
                None
            } else {
                Some(Path::parse(dir).map_err(|e| {
                    StorageError::Permanent(format!("prefix not representable: {e}"))
                })?)
            };
        let metas: Vec<_> = self
            .store
            .list(dir_path.as_ref())
            .try_collect()
            .await
            .map_err(|e| read_error(&e))?;
        metas
            .into_iter()
            .filter(|m| m.location.as_ref().starts_with(s))
            .map(|m| {
                Key::new(m.location.as_ref().to_string())
                    .map_err(|e| StorageError::Permanent(e.to_string()))
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl Storage for S3Storage {
    /// A second `S3Storage` from the same config: its own HTTP client and connection pool.
    fn independent_client(&self) -> Result<Option<std::sync::Arc<dyn Storage>>, String> {
        let s = S3Storage::new(self.cfg.clone()).map_err(|e| format!("{e:?}"))?;
        Ok(Some(std::sync::Arc::new(s)))
    }

    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        match req {
            StorageRequest::PutIfAbsent { key, bytes } => {
                StorageResponse::Put(self.put(&key, bytes).await)
            }
            StorageRequest::Get { key, range } => StorageResponse::Get(self.get(&key, range).await),
            StorageRequest::List { prefix } => StorageResponse::List(self.list(&prefix).await),
            StorageRequest::Delete { key } => StorageResponse::Delete(self.delete(&key).await),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    /// Serve one canned response on a loopback port; returns the endpoint.
    fn canned(status: &'static str) -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        std::thread::spawn(move || {
            for s in l.incoming() {
                let mut s = s.unwrap();
                let mut buf = [0u8; 8192];
                let _ = s.read(&mut buf);
                let _ = s.write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                );
            }
        });
        format!("http://{addr}")
    }

    #[test]
    fn independent_client_is_a_second_client() {
        let s = S3Storage::new(S3Config {
            bucket: "b".into(),
            region: "us-east-1".into(),
            endpoint: Some("http://127.0.0.1:1".into()),
            allow_http: true,
            access_key: Some("k".into()),
            secret_key: Some("s".into()),
            session_token: None,
            express: false,
            request_timeout: Duration::from_secs(1),
        })
        .unwrap();
        assert!(matches!(s.independent_client(), Ok(Some(_))));
        assert!(matches!(
            crate::MemoryStorage::new().independent_client(),
            Ok(None)
        ));
    }

    #[test]
    fn directory_bucket_names() {
        assert!(is_directory_bucket("b--usw2-az1--x-s3"));
        for b in ["b", "x-s3", "b--x-s3-old"] {
            assert!(!is_directory_bucket(b), "{b}");
        }
    }

    /// Guards the text-parsing of statuses against an upstream object_store rewording: real
    /// errors from a real client must still yield their status.
    #[tokio::test]
    async fn status_parser_reads_real_object_store_errors() {
        for (line, code) in [
            ("503 Slow Down", 503u16),
            ("409 Conflict", 409),
            ("412 Precondition Failed", 412),
            ("403 Forbidden", 403),
            ("408 Request Timeout", 408),
        ] {
            let s = S3Storage::new(S3Config {
                bucket: "b".into(),
                region: "us-east-1".into(),
                endpoint: Some(canned(line)),
                allow_http: true,
                access_key: Some("a".into()),
                secret_key: Some("b".into()),
                session_token: None,
                express: false,
                request_timeout: Duration::from_secs(5),
            })
            .unwrap();
            let e = s
                .store
                .put_opts(
                    &Path::from("k"),
                    PutPayload::from_static(b"x"),
                    PutOptions {
                        mode: PutMode::Create,
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(cause(&e), Cause::Status(c) if c == code),
                "{line}: {e:?}"
            );
        }
    }
}
