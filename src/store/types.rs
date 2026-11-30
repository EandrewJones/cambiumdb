//! Domain types shared across the storage layer.
//!
//! These types are the internal vocabulary of CambiumDB. Transport
//! layers (HTTP, gRPC) convert to/from these types at the boundary.
//!
//! ## `Bytes` (for non-Rust readers)
//!
//! [`Bytes`] (from the `bytes` crate) is a reference-counted byte buffer —
//! think of it like a `Buffer` in Node.js or `ByteString` in Python. Cloning
//! a `Bytes` value is cheap (it just bumps a reference count, no copy).

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// Content object with metadata and raw bytes.
#[derive(Debug, Clone)]
pub struct Object {
    /// The raw content payload. Cloning is cheap — `Bytes` is reference-counted.
    pub content: Bytes,
    pub meta: ObjectMeta,
}

/// Metadata about a stored object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectMeta {
    /// Logical path (e.g. `"agents/memory/notes.md"`). Used as the S3 key and
    /// Redis key suffix.
    pub path: String,
    /// MIME type (e.g. `"application/json"`).
    pub content_type: String,
    /// Monotonically increasing version counter, incremented on every write.
    /// Used for optimistic concurrency (`if_version`).
    pub version: u64,
    /// Last-modified timestamp in **milliseconds** since Unix epoch.
    pub updated_at: i64,
    /// Content size in bytes (uncompressed).
    pub size: u64,
}

/// Write mode for content operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteMode {
    /// Write to L1, L2, and L3 synchronously before responding.
    /// Strongest durability — the client knows S3 has the data.
    #[default]
    WriteThrough,
    /// Write to L1 and L2 immediately; queue the S3 write for the background
    /// flush worker. Lower latency, but a crash before flush loses the S3 copy.
    WriteBehind,
}

/// Options for write operations.
#[derive(Debug, Clone)]
pub struct WriteOpts {
    pub content_type: String,
    /// Optional L2 (Redis) TTL override. Falls back to the global
    /// `default_ttl_seconds` from config.
    pub ttl_seconds: Option<u32>,
    /// Hard limit on payload size. Writes exceeding this return 413.
    pub max_size_bytes: Option<u32>,
    /// Optimistic concurrency: the write succeeds only if the current version
    /// matches this value. `None` means "don't check".
    pub if_version: Option<u64>,
    pub write_mode: WriteMode,
}

impl Default for WriteOpts {
    fn default() -> Self {
        Self {
            content_type: "application/octet-stream".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: WriteMode::default(),
        }
    }
}

/// Options for read operations.
#[derive(Debug, Clone, Default)]
pub struct ReadOpts {
    /// When `true`, skip L1 and L2, read directly from L3 (S3).
    pub no_cache: bool,
    /// Accept a cached value up to this many seconds past its TTL.
    /// Reserved for future use.
    pub max_stale_seconds: Option<u32>,
}

/// Flag bits for the CacheEntry binary format.
const FLAG_COMPRESSED: u8 = 0x01;
/// Magic byte to distinguish new format (with flags) from legacy format.
const FORMAT_MAGIC: u8 = 0xFF;

/// Outcome of a version-guarded cache write (L1, L2 or the metadata index).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheWrite {
    /// The entry was stored.
    Stored,
    /// Not stored: the tier already holds this version.
    SameVersion,
    /// Not stored: the tier holds the strictly newer version `cached`. That
    /// entry may be legitimate (a later commit cached first, or a reader
    /// backfilled it) or stale (deleted content: S3 restarts at version 1 after
    /// a delete). The write path tells them apart by a HEAD on S3: only when S3
    /// still holds the version just committed does it remove the entry, by a
    /// compare-and-delete on `cached`, and re-cache once.
    NewerCached { cached: u64 },
    /// Not attempted: the tier's circuit breaker is open.
    Skipped,
}

impl CacheWrite {
    /// Map a version-guarded Lua script's reply `{code, cached}`: code 1
    /// stored, 0 same version, -1 newer version cached, where `cached` is the
    /// tier's version as a decimal string (only read for -1).
    pub(crate) fn from_script_reply(
        (code, cached): (i64, String),
    ) -> Result<Self, redis::RedisError> {
        let unexpected = |detail: String| {
            redis::RedisError::from((
                redis::ErrorKind::TypeError,
                "unexpected cache script reply",
                detail,
            ))
        };
        match code {
            1 => Ok(Self::Stored),
            0 => Ok(Self::SameVersion),
            -1 => cached
                .parse()
                .map(|cached| Self::NewerCached { cached })
                .map_err(|_| unexpected(format!("cached version {cached:?}"))),
            other => Err(unexpected(other.to_string())),
        }
    }
}

/// A cache entry serialized for Redis (L2).
///
/// Binary format v2: [magic: 0xFF][flags: u8][meta_len: u32][meta_json: bytes][content: bytes]
/// Legacy format:    [meta_len: u32][meta_json: bytes][content: bytes]
///
/// When `flags & FLAG_COMPRESSED`, `content` is LZ4-compressed.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub meta: ObjectMeta,
    pub content: Bytes,
    /// Whether the content is stored compressed. Set during serialization,
    /// transparent on deserialization (from_bytes returns decompressed content).
    compressed: bool,
}

impl CacheEntry {
    pub fn new(meta: ObjectMeta, content: Bytes) -> Self {
        Self {
            meta,
            content,
            compressed: false,
        }
    }

    /// Create a new entry with LZ4-compressed content.
    pub fn new_compressed(meta: ObjectMeta, content: Bytes) -> Self {
        Self {
            meta,
            content,
            compressed: true,
        }
    }

    /// Whether this entry's content will be compressed when serialized.
    pub fn is_compressed(&self) -> bool {
        self.compressed
    }

    /// Serialize to binary format for Redis storage.
    pub fn to_bytes(&self) -> Vec<u8> {
        let meta_bytes = serde_json::to_vec(&self.meta).expect("meta serialization cannot fail");
        let meta_len = meta_bytes.len() as u32;

        let (content_bytes, flags) = if self.compressed {
            let compressed = lz4_flex::compress_prepend_size(&self.content);
            (compressed, FLAG_COMPRESSED)
        } else {
            (self.content.to_vec(), 0u8)
        };

        // v2 format: [magic][flags][meta_len:u32][meta_json][content]
        let mut buf = Vec::with_capacity(2 + 4 + meta_bytes.len() + content_bytes.len());
        buf.push(FORMAT_MAGIC);
        buf.push(flags);
        buf.extend_from_slice(&meta_len.to_le_bytes());
        buf.extend_from_slice(&meta_bytes);
        buf.extend_from_slice(&content_bytes);
        buf
    }

    /// Deserialize from binary format. Handles both v2 (with magic+flags) and legacy format.
    pub fn from_bytes(data: &[u8]) -> Result<Self, CacheEntryError> {
        if data.len() < 4 {
            return Err(CacheEntryError::TooShort);
        }

        // Detect format: v2 starts with 0xFF magic byte
        if data[0] == FORMAT_MAGIC {
            Self::from_bytes_v2(data)
        } else {
            Self::from_bytes_legacy(data)
        }
    }

    fn from_bytes_v2(data: &[u8]) -> Result<Self, CacheEntryError> {
        if data.len() < 6 {
            return Err(CacheEntryError::TooShort);
        }

        let flags = data[1];
        let meta_len = u32::from_le_bytes(data[2..6].try_into().unwrap()) as usize;

        if data.len() < 6 + meta_len {
            return Err(CacheEntryError::InvalidMetaLength);
        }

        let meta: ObjectMeta =
            serde_json::from_slice(&data[6..6 + meta_len]).map_err(CacheEntryError::InvalidJson)?;

        let raw_content = &data[6 + meta_len..];

        let content = if flags & FLAG_COMPRESSED != 0 {
            let decompressed = lz4_flex::decompress_size_prepended(raw_content)
                .map_err(|e| CacheEntryError::DecompressError(e.to_string()))?;
            Bytes::from(decompressed)
        } else {
            Bytes::copy_from_slice(raw_content)
        };

        Ok(Self {
            meta,
            content,
            compressed: flags & FLAG_COMPRESSED != 0,
        })
    }

    fn from_bytes_legacy(data: &[u8]) -> Result<Self, CacheEntryError> {
        let meta_len = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
        if data.len() < 4 + meta_len {
            return Err(CacheEntryError::InvalidMetaLength);
        }
        let meta: ObjectMeta =
            serde_json::from_slice(&data[4..4 + meta_len]).map_err(CacheEntryError::InvalidJson)?;
        let content = Bytes::copy_from_slice(&data[4 + meta_len..]);
        Ok(Self {
            meta,
            content,
            compressed: false,
        })
    }

    pub fn into_content_object(self) -> Object {
        Object {
            content: self.content,
            meta: self.meta,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CacheEntryError {
    #[error("data too short for cache entry")]
    TooShort,
    #[error("invalid metadata length")]
    InvalidMetaLength,
    #[error("invalid metadata JSON: {0}")]
    InvalidJson(serde_json::Error),
    #[error("decompression error: {0}")]
    DecompressError(String),
}

/// Returns true if the content type is compressible (text or JSON).
pub fn is_compressible(content_type: &str) -> bool {
    content_type.starts_with("text/")
        || content_type == "application/json"
        || content_type == "application/x-markdown"
}

/// Generate current timestamp in milliseconds.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time before epoch")
        .as_millis() as i64
}
