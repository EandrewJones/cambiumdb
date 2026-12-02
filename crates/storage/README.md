# cambiumdb-storage

The async `Storage` trait and its backends for the log engine. The contract is three operations from `cambiumdb-core`: `PutIfAbsent`, `Get` (optionally a byte range) and `List`. A backend makes one attempt per request, reports `Ambiguous` when a put's effect is unknown, and never retries or resolves ambiguity itself. That logic lives in the core.

Backends:

- `MemoryStorage`: a map behind a mutex.
- `LocalFsStorage`: `O_CREAT|O_EXCL` plus fsync of the file and its directory.
- `s3::S3Storage`: built on `object_store` with create-only puts. Works with AWS S3 (Standard and Express One Zone) and SeaweedFS 4.55 or later.

`conformance` holds the suite every backend must pass. The S3 tests in `tests/s3_test.rs` need docker (SeaweedFS). Opt-in tests in `tests/s3_aws_test.rs` run against real AWS buckets listed in `CAMBIUMDB_AWS_TEST_BUCKETS` (comma-separated); bucket names come only from the environment and are never committed.

## Example

```rust
use bytes::Bytes;
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use cambiumdb_storage::{MemoryStorage, Storage};

#[tokio::main]
async fn main() {
let storage = MemoryStorage::new();
let key = Key::new("ns/demo/log/00000000000000000001".to_string()).unwrap();
let put = |bytes: &'static [u8]| StorageRequest::PutIfAbsent {
    key: key.clone(),
    bytes: Bytes::from_static(bytes),
};
// The first create wins; the second sees the key already there.
assert!(matches!(
    storage.execute(put(b"one")).await,
    StorageResponse::Put(Ok(PutOutcome::Created))
));
assert!(matches!(
    storage.execute(put(b"two")).await,
    StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
));
}
```
