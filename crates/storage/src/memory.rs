//! In-memory backend: a map behind a mutex.
use crate::Storage;
use bytes::Bytes;
use cambiumdb_core::conformance::slice_range;
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Default)]
pub struct MemoryStorage {
    objects: Mutex<BTreeMap<Key, Bytes>>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl Storage for MemoryStorage {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        let mut objects = self.objects.lock().unwrap();
        match req {
            StorageRequest::PutIfAbsent { key, bytes } => match objects.entry(key) {
                Entry::Occupied(_) => StorageResponse::Put(Ok(PutOutcome::AlreadyExists)),
                Entry::Vacant(v) => {
                    v.insert(bytes);
                    StorageResponse::Put(Ok(PutOutcome::Created))
                }
            },
            StorageRequest::Get { key, range } => StorageResponse::Get(Ok(objects
                .get(&key)
                .map(|b| b.slice_ref(slice_range(b, &range))))),
            StorageRequest::Delete { key } => {
                objects.remove(&key);
                StorageResponse::Delete(Ok(()))
            }
            StorageRequest::List { prefix } => StorageResponse::List(Ok(objects
                .keys()
                .filter(|k| k.as_str().starts_with(prefix.as_str()))
                .cloned()
                .collect())),
        }
    }
}
