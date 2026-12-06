//! Storage vocabulary shared by the owner, the driver, backends and the simulator.
use crate::types::NameError;
use bytes::Bytes;
use std::ops::Range;

/// An object key: UTF-8, at most 1024 bytes, no "..".
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(String);

impl Key {
    pub fn new(s: String) -> Result<Key, NameError> {
        if s.len() > 1024 {
            return Err(NameError("key longer than 1024 bytes".into()));
        }
        if s.contains("..") {
            return Err(NameError("key contains \"..\"".into()));
        }
        Ok(Key(s))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StorageRequest {
    PutIfAbsent {
        key: Key,
        bytes: Bytes,
    },
    Get {
        key: Key,
        range: Option<Range<u64>>,
    },
    List {
        prefix: Key,
    },
    /// Remove an object. A missing key is `Ok`; `Ambiguous` means the delete may or may not
    /// have taken effect and is safe to retry.
    Delete {
        key: Key,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    Created,
    AlreadyExists,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// Safe to retry; the request did not take effect.
    Transient,
    /// A put or delete whose effect is unknown.
    Ambiguous,
    Permanent(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageResponse {
    Put(Result<PutOutcome, StorageError>),
    Get(Result<Option<Bytes>, StorageError>),
    /// Complete and unordered.
    List(Result<Vec<Key>, StorageError>),
    Delete(Result<(), StorageError>),
}
