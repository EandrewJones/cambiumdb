//! Shared data model. See spec sections 5.3 and 5.4.
use bytes::Bytes;
use core::num::NonZeroU32;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Range;

pub const MAX_METADATA_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid name: {0}")]
pub struct NameError(pub String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("corrupt data: {reason}")]
pub struct CorruptError {
    pub reason: String,
}

macro_rules! id_newtype {
    ($($(#[$m:meta])* $name:ident($inner:ty);)*) => {$(
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub $inner);
    )*};
}

id_newtype! {
    /// Microseconds, monotonic, supplied by the caller.
    Instant(u64);
    /// 0 means never written.
    Seq(u64);
    SegNo(u64);
    Epoch(u64);
    OpId([u8; 16]);
    InstanceId([u8; 16]);
    ReqId(u64);
    ClientTag(u64);
}

impl OpId {
    /// Bytes 0..6 hold `unix_ms` big-endian (48 bits), bytes 6..16 the random part, so
    /// ids order by time.
    pub fn new(unix_ms: u64, random: [u8; 10]) -> OpId {
        debug_assert!(unix_ms < 1 << 48, "unix_ms must fit in 48 bits");
        let mut b = [0u8; 16];
        b[..6].copy_from_slice(&unix_ms.to_be_bytes()[2..]);
        b[6..].copy_from_slice(&random);
        OpId(b)
    }

    pub fn unix_ms(&self) -> u64 {
        let mut t = [0u8; 8];
        t[2..].copy_from_slice(&self.0[..6]);
        u64::from_be_bytes(t)
    }

    /// The smallest id with the given time.
    pub fn min_at(unix_ms: u64) -> OpId {
        OpId::new(unix_ms, [0; 10])
    }
}

/// `[a-z0-9._-]`, 1..=128 bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Namespace(String);

impl TryFrom<String> for Namespace {
    type Error = NameError;
    fn try_from(s: String) -> Result<Self, NameError> {
        Namespace::new(&s)
    }
}

impl Namespace {
    pub fn new(s: &str) -> Result<Self, NameError> {
        if s.is_empty() || s.len() > 128 {
            return Err(NameError("namespace must be 1..=128 bytes".into()));
        }
        if s == "." || s.contains("..") {
            return Err(NameError(
                "namespace may not be \".\" or contain \"..\"".into(),
            ));
        }
        if !s
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
        {
            return Err(NameError("namespace allows only [a-z0-9._-]".into()));
        }
        Ok(Namespace(s.to_string()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// 1..=1024 bytes, no "..", no leading '/'.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Path(String);

impl TryFrom<String> for Path {
    type Error = NameError;
    fn try_from(s: String) -> Result<Self, NameError> {
        Path::new(&s)
    }
}

impl Path {
    pub fn new(s: &str) -> Result<Self, NameError> {
        if s.is_empty() || s.len() > 1024 {
            return Err(NameError("path must be 1..=1024 bytes".into()));
        }
        if s.contains("..") {
            return Err(NameError("path contains \"..\"".into()));
        }
        if s.starts_with('/') {
            return Err(NameError("path starts with '/'".into()));
        }
        Ok(Path(s.to_string()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// At most 4 KiB encoded, checked by `Op::validate`.
pub type Metadata = BTreeMap<String, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum Requirement {
    VersionIs(Seq),
    Absent,
    Exists,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum Update {
    Put { content: Bytes, metadata: Metadata },
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct Op {
    pub op_id: OpId,
    pub origin: String,
    pub requirements: BTreeMap<Path, Requirement>,
    pub updates: BTreeMap<Path, Update>,
    pub reads: BTreeMap<Path, Seq>,
}

impl Op {
    /// Non-empty updates; each Put's metadata (keys plus values) at most 4 KiB.
    pub fn validate(&self) -> Result<(), NameError> {
        if self.updates.is_empty() {
            return Err(NameError("op has no updates".into()));
        }
        for u in self.updates.values() {
            if let Update::Put { metadata, .. } = u {
                let n: usize = metadata.iter().map(|(k, v)| k.len() + v.len()).sum();
                if n > MAX_METADATA_BYTES {
                    return Err(NameError("metadata exceeds 4 KiB".into()));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct FailedRequirement {
    pub path: Path,
    pub required: Requirement,
    pub actual: Seq,
    pub actual_live: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct ConflictRecord {
    pub failed: Vec<FailedRequirement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum Outcome {
    Committed {
        seq: Seq,
    },
    /// A requirement failed. Like `Committed`, this is the op id's stored outcome: resubmitting
    /// the same id returns this `Conflict` again, so a retry after updating the requirements
    /// needs a fresh op id (`OpBuilder::with_new_id` in the engine).
    Conflict {
        record: ConflictRecord,
    },
    NotCommitted,
    Unknown,
    /// The op id is older than the namespace remembers: its time is below the expiry cutoff,
    /// so its outcome, if it had one, was forgotten. It may have committed; inspect state
    /// rather than resubmit. Not logged.
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum Location {
    Inline {
        segment: SegNo,
        range: Range<u32>,
        /// CRC32C of the payload; the encoder fills it when the segment is written.
        crc32c: u32,
    },
    Blob {
        /// The log slot the blob was written for: the segment that first referenced it.
        segment: SegNo,
        hash: [u8; 32],
    },
    Tombstone,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct Entry {
    pub version: Seq,
    pub location: Location,
    pub metadata: Metadata,
    pub size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WriterToken {
    pub instance: InstanceId,
    pub batch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum Content {
    Inline {
        bytes: Bytes,
        range: Range<u32>,
        /// CRC32C of `bytes`; callers pass 0 and the encoder fills it, as it fills `range`.
        crc32c: u32,
    },
    Blob {
        hash: [u8; 32],
        size: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum LoggedUpdate {
    Put {
        content: Content,
        metadata: Metadata,
    },
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum LogStatus {
    Committed { seq: Seq },
    Rejected { record: ConflictRecord },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct LogEntry {
    pub op_id: OpId,
    pub origin: String,
    pub status: LogStatus,
    pub updates: BTreeMap<Path, LoggedUpdate>,
    pub reads: BTreeMap<Path, Seq>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct SegmentHeader {
    pub namespace: Namespace,
    pub segment: SegNo,
    pub epoch: Epoch,
    pub writer: WriterToken,
    pub first_seq: Seq,
    pub last_seq: Seq,
    pub prev_hash: [u8; 32],
    /// Op ids older than this (Unix ms) are no longer remembered. Raised, never lowered, by
    /// replay.
    pub expiry_cutoff_ms: u64,
}

/// A fence segment has no entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct Segment {
    pub header: SegmentHeader,
    pub entries: Vec<LogEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub namespace: Namespace,
    pub segment: SegNo,
    pub last_seq: Seq,
    pub last_hash: [u8; 32],
    pub epoch: Epoch,
    pub entries: BTreeMap<Path, Entry>,
    pub outcomes: BTreeMap<OpId, Outcome>,
    /// See `SegmentHeader::expiry_cutoff_ms`.
    pub expiry_cutoff_ms: u64,
    /// The first segment of each epoch, ascending (the fences GC keeps). Last field, so the
    /// encoding of everything before it is unchanged.
    pub epoch_starts: Vec<SegNo>,
}

/// What GC needs to know about one checkpoint without reading it (spec section 2.3). Stored
/// at `sum/<segment>-<last_seq>`; the checkpoint is eligible only while this exists and
/// `checkpoint_sha256` matches.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CheckpointSummary {
    pub segment: SegNo,
    pub last_seq: Seq,
    pub checkpoint_sha256: [u8; 32],
    /// Segments with at least one live inline entry, ascending.
    pub pinned_segments: Vec<SegNo>,
    /// Live `Location::Blob` entries, ascending.
    pub pinned_blobs: Vec<(SegNo, [u8; 32])>,
    pub epoch_starts: Vec<SegNo>,
    /// Blob refs in segments `(covers_from, segment]`. Filled by the caller.
    pub blobs_written: Vec<(SegNo, [u8; 32])>,
    pub covers_from: SegNo,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OwnerConfig {
    /// Batching window: how long the first op of a batch waits for company.
    ///
    /// Unit: microseconds. Default: 50,000. Safe range: 5,000 to 1,000,000; 0 only together
    /// with `max_put_rate`.
    ///
    /// Trades: ack latency for PUT cost; a batch holds about `1 + rate * window` ops, and PUTs
    /// per second are at most `1 / max(window, put latency)`.
    pub window_us: u64,
    /// The most segments per second this namespace may freeze: a batch freezes no sooner than
    /// `1 / max_put_rate` after the last one. A hard PUT ceiling whatever the backend's latency
    /// (with `window_us: 0` it is the only bound). Never changes what commits or in what order.
    ///
    /// Unit: segments per second. Default: `None` (no cap). Safe range: 1 to 100 on Standard;
    /// up to about 140, the measured Express ceiling, on Express.
    ///
    /// Trades: latency under load for a hard PUT cap.
    pub max_put_rate: Option<u32>,
    /// Aim for this many ops per segment: while ops are arriving, the window stretches to
    /// `target / arrival rate`, clamped to `window_us..=window_max_us`.
    ///
    /// Unit: ops. Default: `None` (the fixed `window_us`). Safe range: 1 to 100.
    ///
    /// Trades: latency at low load for fewer PUTs per op.
    pub target_ops_per_segment: Option<u32>,
    /// The longest the adaptive window may wait. Only used with `target_ops_per_segment`. A
    /// lone op at a low arrival rate waits this long too, since its window is computed from
    /// the rate, not from whether more ops follow.
    ///
    /// Unit: microseconds. Default: 1,000,000. Safe range: at least `window_us`, at most
    /// 1,000,000.
    ///
    /// Trades: the most that adaptive batching may add to an ack, for its PUT savings.
    pub window_max_us: u64,
    /// The most encoded bytes in one segment; a full batch freezes at once.
    ///
    /// Unit: bytes. Default: 8 MiB. Safe range: leave as is.
    ///
    /// Trades: segment size against put latency.
    pub max_batch_bytes: u64,
    /// The most ops in one segment; a full batch freezes at once.
    ///
    /// Unit: ops. Default: 10,000. Safe range: leave as is (it rarely binds below 5,000 ops/s).
    ///
    /// Trades: segment size against put latency.
    pub max_batch_ops: u32,
    /// Values up to this size are stored inside the segment; larger ones become blobs, each
    /// one an extra PUT before the segment's.
    ///
    /// Unit: bytes. Default: 16 KiB. Safe range: 16 KiB to 1 MiB.
    ///
    /// Trades: blob PUTs and ack latency against segment size and pinned dead bytes.
    pub inline_threshold: u32,
    /// A submission still unresolved this long after arrival is acked `Unknown`. `u64::MAX`
    /// means no deadline.
    pub op_deadline_us: u64,
    /// How many segment keys past the log's end recovery probes in one round.
    ///
    /// Unit: segments. Default: 32. Safe range: 32 to 256; raise it with the compactor's
    /// `checkpoint.max_segments`.
    ///
    /// Trades: open latency against probe memory (`probe_bytes`); the tail takes about
    /// `1 / probe_window` as many rounds.
    pub probe_window: u32,
    /// The most segment bytes recovery holds across one probe round.
    ///
    /// Unit: bytes. Default: 64 MiB. Safe range: 64 MiB and up, with `probe_window`.
    ///
    /// Trades: open latency against probe memory.
    pub probe_bytes: u64,
    pub backoff_initial_us: u64,
    pub backoff_max_us: u64,
    /// How long, by the owner's wall clock (`Input::WallClock`), an op id's outcome is kept.
    /// Each frozen segment records a cutoff at least `wall_ms - op_retention_ms`. `u64::MAX`
    /// keeps outcomes forever (subject to `max_outcomes`). Past the horizon a lookup answers
    /// `Outcome::Expired`, and a retry of an op older than it is no longer deduplicated:
    /// exactly-once holds only within `op_retention_ms` and `max_outcomes`.
    ///
    /// Unit: milliseconds. Default: 3,600,000 (1 h). Safe range: 600,000 to 86,400,000.
    ///
    /// Trades: retry-dedup horizon against memory and checkpoint size.
    pub op_retention_ms: u64,
    /// The most outcomes kept: a frozen segment's cutoff drops all but the newest
    /// `max_outcomes` of the owner's outcome set (same-millisecond ties may keep a few more).
    /// 0 means no count bound.
    ///
    /// Unit: count. Default: 1,000,000. Safe range: 10^5 to 10^7.
    ///
    /// Trades: the same as `op_retention_ms`, bounded by count: 20 B of checkpoint and 78 B of
    /// RAM per outcome.
    pub max_outcomes: u64,
    /// An op id stamped more than this far past the owner's wall clock is acked
    /// `NotCommitted`, which bounds how long a fast client clock extends retention.
    ///
    /// Unit: milliseconds. Default: 300,000. Safe range: 1,000 to 3,600,000.
    ///
    /// Trades: tolerance for fast client clocks against how long a wild id is held.
    pub max_future_ms: u64,
    /// How many times recovery restarts because log history it read was deleted under it,
    /// before closing `CloseReason::HistoryTrimmed`. Each restart is proven by a `trim/` marker
    /// whose floor lies above the failure (spec section 3.6.7), and each after the first needs
    /// a larger one, so the count is bounded by the GC passes that overtake one open.
    ///
    /// Unit: count. Default: 3. Safe range: 1 to 10.
    ///
    /// Trades: how long recovery chases a moving retention floor against how soon it gives up.
    pub max_recovery_restarts: u32,
    /// Batches per successor check: every Nth batch also GETs `epoch/<e+1>`.
    ///
    /// Unit: batches. Default: 4. Safe range: 1 to 64.
    ///
    /// Trades: GET cost (one GET per N segment PUTs) against how long a takeover can chase a
    /// busy old owner (at most N + 1 segments). A checked batch holds the next freeze until the
    /// GET answers, which adds up to one GET round trip of latency on checked batches (most
    /// noticeable with N = 1, `LatencyFirst`, on Express).
    pub epoch_check_every: NonZeroU32,
}

impl Default for OwnerConfig {
    fn default() -> Self {
        OwnerConfig {
            window_us: 50_000,
            max_put_rate: None,
            target_ops_per_segment: None,
            window_max_us: 1_000_000,
            max_batch_bytes: 8 << 20,
            max_batch_ops: 10_000,
            inline_threshold: 16 << 10,
            op_deadline_us: 30_000_000,
            probe_window: 32,
            probe_bytes: 64 << 20,
            backoff_initial_us: 10_000,
            backoff_max_us: 1_000_000,
            op_retention_ms: 3_600_000,
            max_outcomes: 1_000_000,
            max_future_ms: 300_000,
            max_recovery_restarts: 3,
            epoch_check_every: NonZeroU32::new(4).expect("4 is nonzero"),
        }
    }
}
