//! The public Rust API (spec section 5.6): open a namespace, submit ops, read committed state,
//! build read-tracking transactions, look up outcomes and load past snapshots.
//!
//! Each open namespace runs one `Owner` in its own driver task, shared by every handle the engine
//! gives out for it, and one compactor on the engine's compaction pool (`compaction`), which the
//! owner's driver feeds every committed segment. Reads take the entry from the owner's index and
//! fetch its bytes from storage through the engine's shared content cache. Every object the cache
//! holds is written once (put-if-absent), so cached bytes never go stale.
use crate::compaction::{CompactionPool, CompactorHandle};
use crate::driver::{Clock, Driver, DriverHandle, QueryError, SystemClock};
use bytes::Bytes;
use cambiumdb_core::encoding::{classify_checkpoint, decode_segment, segment_hash};
use cambiumdb_core::index::{fetch_for, Index};
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Owner};
use cambiumdb_core::storage::{Key, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use cambiumdb_storage::Storage;
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use crate::compaction::CompactionStats;
pub use cambiumdb_core::compactor::CompactorConfig;
pub use cambiumdb_core::cost::{BucketKind, Preset};
pub use cambiumdb_core::retention::LogRetention;

pub use crate::driver::{Closed, ClosedBy, PhaseSpan, RecoveryTimings};

/// `Txn::read` records each read's version into the op's `reads` (spec section 5.3). Capture is
/// not configurable in this slice; this is the one switch a config option would replace.
const CAPTURE_READS: bool = true;

/// Default bound of the engine's content cache.
pub const DEFAULT_CACHE_BYTES: u64 = 256 << 20;

/// Attempts per storage read (Get or List) on the API read path, retrying `Transient` (and
/// `Ambiguous`, which is harmless for a read) with the owner config's backoff timings.
const READ_ATTEMPTS: u32 = 3;

/// How often `open` re-checks the owner's phase while it recovers: starts here, doubles, caps.
const OPEN_POLL_START: Duration = Duration::from_micros(100);
const OPEN_POLL_MAX: Duration = Duration::from_millis(10);

/// A live value: what `read` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    pub version: Seq,
    pub metadata: Metadata,
    pub content: Bytes,
}

/// What a snapshot knows about a path without fetching content. A deleted path has
/// `deleted: true`, `size` 0 and empty metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueInfo {
    pub version: Seq,
    pub metadata: Metadata,
    pub size: u64,
    pub deleted: bool,
}

fn value_info(e: &Entry) -> ValueInfo {
    ValueInfo {
        version: e.version,
        metadata: e.metadata.clone(),
        size: e.size,
        deleted: matches!(e.location, Location::Tombstone),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OpenError {
    #[error("invalid namespace name: {0}")]
    InvalidName(NameError),
    #[error("namespace is corrupt: {0}")]
    Corrupt(String),
    #[error("fenced by another owner during recovery")]
    Fenced,
    /// A permanent storage error during recovery.
    #[error("storage error: {0}")]
    Storage(String),
    /// Log retention deleted history that recovery read, and after `max_recovery_restarts`
    /// restarts no readable checkpoint covers it.
    #[error("no readable checkpoint covers the trimmed history")]
    HistoryTrimmed,
    /// The engine's configuration is invalid (`EngineConfig::validate`, checked when the
    /// engine was built).
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    /// The driver stopped before recovery finished (a panic in the owner or the backend).
    #[error("driver stopped: {0}")]
    Driver(String),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SubmitError {
    /// A bad path, no updates, or metadata over 4 KiB. Nothing was sent.
    #[error(transparent)]
    Invalid(NameError),
    /// The owner closed before the op was answered. **The outcome is unknown**: the op may
    /// have committed. Resubmit the same op (same id, e.g. a clone of the builder) to a live
    /// owner; exactly-once returns the original outcome if it did commit.
    #[error(transparent)]
    Closed(Closed),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadError {
    #[error(transparent)]
    InvalidPath(NameError),
    #[error(transparent)]
    Closed(Closed),
    /// A storage read still failed after `READ_ATTEMPTS` attempts (`Transient`), or failed
    /// for good (`Permanent`).
    #[error("storage error: {0:?}")]
    Storage(StorageError),
    /// Stored bytes do not match what the index or log says they are.
    #[error("corrupt data: {0}")]
    Corrupt(String),
    /// `state_at` was asked for a seq this owner has not committed.
    #[error("seq {requested:?} is beyond the last committed seq {last:?}")]
    BeyondLastSeq { requested: Seq, last: Seq },
    /// Log retention deleted history this read needed: the floor has passed its seq (spec
    /// section 3.5). `oldest` is the floor's `last_seq` as the reader sees it (the
    /// `keep_checkpoints`-th newest checkpoint with a summary); a `state_at` at or above it
    /// does not meet trimmed history. Only an engine whose compactor runs log retention
    /// reports it; otherwise a missing object is damage, `Corrupt`.
    #[error("history before seq {oldest:?} was trimmed by log retention")]
    Trimmed { oldest: Seq },
}

impl From<CorruptError> for ReadError {
    fn from(e: CorruptError) -> Self {
        ReadError::Corrupt(e.reason)
    }
}

fn query_closed(e: QueryError) -> Closed {
    match e {
        QueryError::Closed(c) => c,
        // Our query closures are plain lookups; a panic would be a bug in the owner.
        QueryError::Panicked(m) => Closed {
            reason: ClosedBy::Driver(format!("query panicked: {m}")),
        },
    }
}

fn open_error(reason: ClosedBy) -> OpenError {
    match reason {
        ClosedBy::Owner(CloseReason::Fenced) => OpenError::Fenced,
        ClosedBy::Owner(CloseReason::Corrupt(m)) => OpenError::Corrupt(m),
        ClosedBy::Owner(CloseReason::StoragePermanent(m)) => OpenError::Storage(m),
        ClosedBy::Owner(CloseReason::HistoryTrimmed) => OpenError::HistoryTrimmed,
        ClosedBy::Driver(m) => OpenError::Driver(m),
    }
}

/// Unix milliseconds from the system clock. Far below the 48 bits an `OpId` holds.
fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// A new random op id stamped with the current time, for callers who supply their own id with
/// [`OpBuilder::op_id`] (to resubmit across processes). Ids older than the namespace's
/// `op_retention_ms` are answered `Outcome::Expired`; ids more than `max_future_ms` ahead of
/// the clock are refused with `SubmitError::Invalid`.
pub fn new_op_id() -> OpId {
    OpId::new(now_unix_ms(), rand::random())
}

fn check_metadata(metadata: &Metadata) -> Result<(), NameError> {
    let n: usize = metadata.iter().map(|(k, v)| k.len() + v.len()).sum();
    if n > MAX_METADATA_BYTES {
        return Err(NameError("metadata exceeds 4 KiB".into()));
    }
    Ok(())
}

// ---- content cache --------------------------------------------------------------------

type CacheKey = (Key, Option<Range<u64>>);

/// LRU over immutable object bytes, bounded by total bytes held.
struct ContentCache {
    capacity: u64,
    used: u64,
    tick: u64,
    map: HashMap<CacheKey, (Bytes, u64)>,
    /// Last-use tick to key; the first entry is the least recently used.
    order: BTreeMap<u64, CacheKey>,
}

impl ContentCache {
    fn new(capacity: u64) -> Self {
        ContentCache {
            capacity,
            used: 0,
            tick: 0,
            map: HashMap::new(),
            order: BTreeMap::new(),
        }
    }

    fn get(&mut self, key: &CacheKey) -> Option<Bytes> {
        self.tick += 1;
        let (bytes, last) = self.map.get_mut(key)?;
        self.order.remove(last);
        *last = self.tick;
        self.order.insert(self.tick, key.clone());
        Some(bytes.clone())
    }

    /// Objects larger than the whole cache are not kept.
    fn insert(&mut self, key: CacheKey, bytes: Bytes) {
        let len = bytes.len() as u64;
        if len > self.capacity || self.map.contains_key(&key) {
            return;
        }
        self.tick += 1;
        self.used += len;
        self.order.insert(self.tick, key.clone());
        self.map.insert(key, (bytes, self.tick));
        while self.used > self.capacity {
            let Some((_, victim)) = self.order.pop_first() else {
                break;
            };
            if let Some((b, _)) = self.map.remove(&victim) {
                self.used -= b.len() as u64;
            }
        }
    }
}

// ---- storage reads shared by handles and snapshots --------------------------------------

/// Reads one namespace's objects directly from storage, with the engine's content cache.
#[derive(Clone)]
struct Fetcher {
    ns: Namespace,
    storage: Arc<dyn Storage>,
    cache: Arc<Mutex<ContentCache>>,
    backoff_initial_us: u64,
    backoff_max_us: u64,
    /// The `keep_checkpoints` of this engine's log retention, if it runs it: a missing
    /// object or failed check below the floor is `ReadError::Trimmed`. Without retention
    /// nothing is trimmed, so such a failure is damage.
    retention_keep: Option<u32>,
}

fn retryable(resp: &StorageResponse) -> bool {
    matches!(
        resp,
        StorageResponse::Get(Err(StorageError::Transient | StorageError::Ambiguous))
            | StorageResponse::List(Err(StorageError::Transient | StorageError::Ambiguous))
    )
}

fn mismatched() -> ReadError {
    ReadError::Storage(StorageError::Permanent(
        "response kind does not match request".into(),
    ))
}

impl Fetcher {
    /// One read request, retried on `Transient`/`Ambiguous` up to `READ_ATTEMPTS` attempts.
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        let mut delay = self.backoff_initial_us;
        let mut attempt = 1;
        loop {
            let resp = self.storage.execute(req.clone()).await;
            if attempt >= READ_ATTEMPTS || !retryable(&resp) {
                return resp;
            }
            tokio::time::sleep(Duration::from_micros(delay)).await;
            delay = delay.saturating_mul(2).min(self.backoff_max_us);
            attempt += 1;
        }
    }

    async fn get(&self, key: Key, range: Option<Range<u64>>) -> Result<Option<Bytes>, ReadError> {
        match self.execute(StorageRequest::Get { key, range }).await {
            StorageResponse::Get(r) => r.map_err(ReadError::Storage),
            _ => Err(mismatched()),
        }
    }

    async fn get_present(&self, key: Key, range: Option<Range<u64>>) -> Result<Bytes, ReadError> {
        let name = key.as_str().to_string();
        self.get(key, range)
            .await?
            .ok_or_else(|| ReadError::Corrupt(format!("{name} is missing")))
    }

    async fn list(&self, prefix: Key) -> Result<Vec<Key>, ReadError> {
        match self.execute(StorageRequest::List { prefix }).await {
            StorageResponse::List(r) => r.map_err(ReadError::Storage),
            _ => Err(mismatched()),
        }
    }

    /// The entry's bytes, or `None` for a tombstone. Inline content is a ranged Get on its
    /// segment; blob content is the whole blob, checked against its hash.
    async fn content(&self, entry: &Entry) -> Result<Option<Bytes>, ReadError> {
        let Some((key, range)) = fetch_for(&self.ns, entry) else {
            return Ok(None);
        };
        let ck = (key, range);
        if let Some(b) = self.cache.lock().unwrap().get(&ck) {
            return Ok(Some(b));
        }
        let bytes = self.get_present(ck.0.clone(), ck.1.clone()).await?;
        if bytes.len() as u64 != entry.size {
            return Err(ReadError::Corrupt(format!(
                "{} returned {} bytes, entry says {}",
                ck.0.as_str(),
                bytes.len(),
                entry.size
            )));
        }
        match &entry.location {
            Location::Blob { hash, .. } => {
                if segment_hash(&bytes) != *hash {
                    return Err(ReadError::Corrupt(format!(
                        "{} does not match its hash",
                        ck.0.as_str()
                    )));
                }
            }
            Location::Inline {
                segment,
                range,
                crc32c,
            } => {
                if crc32c::crc32c(&bytes) != *crc32c {
                    return Err(ReadError::Corrupt(format!(
                        "log segment {} inline range {range:?} fails its CRC32C",
                        segment.0
                    )));
                }
            }
            Location::Tombstone => {}
        }
        self.cache.lock().unwrap().insert(ck, bytes.clone());
        Ok(Some(bytes))
    }

    /// The `Value` for a live entry; `None` for none or a tombstone.
    async fn value(&self, entry: Option<Entry>) -> Result<Option<Value>, ReadError> {
        let Some(entry) = entry else {
            return Ok(None);
        };
        Ok(self.content(&entry).await?.map(|content| Value {
            version: entry.version,
            metadata: entry.metadata,
            content,
        }))
    }

    /// Log segment `s`, decoded, with its SHA-256.
    async fn segment(&self, s: SegNo) -> Result<(Segment, [u8; 32]), ReadError> {
        let bytes = self.get_present(keys::log(&self.ns, s), None).await?;
        let seg = decode_segment(&bytes)?;
        if seg.header.namespace != self.ns || seg.header.segment != s {
            return Err(ReadError::Corrupt(format!(
                "log segment {} names another namespace or segment",
                s.0
            )));
        }
        Ok((seg, segment_hash(&bytes)))
    }

    /// The `ckpt/` keys, as (segment, last_seq), ascending.
    async fn list_checkpoints(&self) -> Result<Vec<(SegNo, Seq)>, ReadError> {
        let mut listed: Vec<(SegNo, Seq)> = self
            .list(keys::ckpt_prefix(&self.ns))
            .await?
            .iter()
            .filter_map(keys::parse_ckpt)
            .collect();
        listed.sort_unstable();
        listed.dedup();
        Ok(listed)
    }

    /// The newest intact checkpoint among `listed` with `last_seq <= seq`, downloading only
    /// that one (and older ones while they are bad).
    ///
    /// A checkpoint's key is `ckpt/<segment>-<last_seq>`, and `last_seq` never decreases with
    /// the segment, so the listing alone locates it: no segment is read to decide which
    /// checkpoint to fetch.
    async fn checkpoint_at(
        &self,
        listed: &[(SegNo, Seq)],
        seq: Seq,
    ) -> Result<Option<Checkpoint>, ReadError> {
        let qualifying = listed.partition_point(|(_, last)| *last <= seq);
        // Walk down from the newest qualifying checkpoint to the newest that is intact.
        for &(s, last) in listed[..qualifying].iter().rev() {
            let key = keys::ckpt(&self.ns, s, last);
            let got = self.get(key, None).await?;
            match classify_checkpoint(&self.ns, s, last, got.as_deref()) {
                Ok(ck) => return Ok(Some(ck)),
                Err(reason) => {
                    tracing::warn!(segment = s.0, %reason, "skipped a bad checkpoint")
                }
            }
        }
        Ok(None)
    }

    /// The committed state as of `seq`: the newest checkpoint with `last_seq <= seq`, then the
    /// log replayed up to the segment containing `seq`, whose later entries are dropped.
    ///
    /// With log retention a replay can meet a deleted slot in two ways. A compactor may have
    /// checkpointed past the checkpoint used and trimmed below its new floor meanwhile: a
    /// re-list then shows a newer qualifying checkpoint, and the read starts again from it.
    /// Or `seq` is below the floor: `ReadError::Trimmed`.
    async fn index_at(&self, seq: Seq) -> Result<Index, ReadError> {
        let mut listed = self.list_checkpoints().await?;
        for _ in 0..READ_ATTEMPTS {
            let newest = listed[..listed.partition_point(|(_, last)| *last <= seq)]
                .last()
                .copied();
            let err = match self.replay_to(&listed, seq).await {
                Ok(index) => return Ok(index),
                Err(e @ ReadError::Corrupt(_)) => e,
                Err(e) => return Err(e),
            };
            let relisted = self.list_checkpoints().await?;
            let renewed = relisted[..relisted.partition_point(|(_, last)| *last <= seq)]
                .last()
                .copied();
            if renewed > newest {
                listed = relisted;
                continue;
            }
            return Err(self.trimmed_or(seq, err).await);
        }
        let err = ReadError::Corrupt(format!(
            "state at seq {} kept moving under {READ_ATTEMPTS} attempts",
            seq.0
        ));
        Err(self.trimmed_or(seq, err).await)
    }

    async fn replay_to(&self, listed: &[(SegNo, Seq)], seq: Seq) -> Result<Index, ReadError> {
        let mut index = self
            .checkpoint_at(listed, seq)
            .await?
            .as_ref()
            .map_or_else(Index::empty, Index::from_checkpoint);
        while index.last_seq() < seq {
            let s = SegNo(index.last_segment().0 + 1);
            let (seg, hash) = self.segment(s).await?;
            if seg.header.last_seq <= seq {
                index.apply_chained(&seg, hash)?;
                continue;
            }
            // `seq` is inside this segment: apply only the entries up to it. Committed seqs
            // ascend in entry order, so everything from the first one beyond `seq` is cut.
            if seg.header.prev_hash != index.last_hash() {
                return Err(ReadError::Corrupt(format!(
                    "prev_hash mismatch at segment {}",
                    s.0
                )));
            }
            let mut cut = seg;
            let end = cut
                .entries
                .iter()
                .position(|e| matches!(e.status, LogStatus::Committed { seq: c } if c > seq))
                .unwrap_or(cut.entries.len());
            cut.entries.truncate(end);
            cut.header.last_seq = seq;
            index.apply_segment(&cut)?;
        }
        Ok(index)
    }

    /// A read at `seq` met a missing object or failed check (`err`): `Trimmed` if a `sum/`
    /// List shows the floor has passed `seq`, else `err` (spec section 3.5).
    ///
    /// The floor, as a reader can see it: the checkpoint of the `keep_checkpoints`-th newest
    /// listed summary. A summary is put only after its checkpoint's read-back, so the listed
    /// summaries are a superset of GC's eligible set, and the extra ones (orphans whose
    /// checkpoint a pass deleted first) are older than the newest `keep`. This estimate is
    /// therefore at or above the floor that trimmed anything. GC deletes only what no state at
    /// or above its floor needs, so a read at or above the estimate that fails met damage,
    /// reported as such; below it, the failure is the trim. (Damage below the floor reads as
    /// `Trimmed`: that history is gone either way.) One List, so a GC pass between two Lists
    /// cannot leave the estimate short.
    ///
    /// The estimate uses this engine's own `keep_checkpoints`: every engine opening a
    /// namespace should configure the same `log_retention` (docs/operations.md).
    async fn trimmed_or(&self, seq: Seq, err: ReadError) -> ReadError {
        let Some(keep) = self.retention_keep else {
            return err;
        };
        let Ok(sums) = self.list(keys::sum_prefix(&self.ns)).await else {
            return err;
        };
        let sums: std::collections::BTreeSet<(SegNo, Seq)> =
            sums.iter().filter_map(keys::parse_sum).collect();
        let keep = usize::try_from(keep.max(1)).unwrap_or(usize::MAX);
        match sums.iter().rev().nth(keep - 1) {
            Some(&(_, oldest)) if seq < oldest => ReadError::Trimmed { oldest },
            _ => err,
        }
    }

    /// A snapshot's read at `seq`: its value, or `Trimmed` when retention deleted it.
    async fn value_at(&self, seq: Seq, entry: Option<Entry>) -> Result<Option<Value>, ReadError> {
        match self.value(entry).await {
            Err(err @ ReadError::Corrupt(_)) => Err(self.trimmed_or(seq, err).await),
            other => other,
        }
    }
}

// ---- engine -----------------------------------------------------------------------------

/// One namespace's registry slot: the async lock serializes opens of that namespace, and the
/// weak reference finds its live owner without keeping it alive.
type Slot = Arc<tokio::sync::Mutex<Weak<Inner>>>;

/// Opens namespaces over one storage backend.
///
/// Within one engine a namespace has at most one live owner: `open` shares it. A new owner (an
/// open from another engine or process, or after this one's handles are dropped or closed)
/// fences the previous one.
///
/// Each open namespace also runs a compactor (unless `EngineConfig::compactor` is `None`),
/// which writes its checkpoints on the engine's compaction workers, off the owner's runtime.
pub struct Engine {
    opener: Arc<Opener>,
    registry: Mutex<HashMap<Namespace, Slot>>,
}

/// Everything an [`Engine`] is configured with. Safety depends on none of it: every field
/// changes only how much is batched, what is kept, or how much memory is used.
///
/// Start from a preset ([`EngineConfig::preset`]) or the default (Balanced), and change fields
/// as needed. `docs/operations.md` has the full knob table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// The per-namespace owner knobs: batching, outcomes, probing. Documented on
    /// [`OwnerConfig`].
    pub owner: OwnerConfig,
    /// The per-namespace compactor knobs: the checkpoint trigger and thinning, the fallback
    /// poll. Documented on [`CompactorConfig`]. `None` runs no compactor, so nothing writes
    /// checkpoints and every open replays the whole log.
    ///
    /// Default: `Some(CompactorConfig::default())`.
    pub compactor: Option<CompactorConfig>,
    /// Compaction worker threads, each running a current-thread tokio runtime; at most this
    /// many checkpoint builds run at once.
    ///
    /// 0 is for tests and embedding only: the compactors then run as tasks on the runtime that
    /// opens the namespace, one build at a time, so a build's CPU work runs beside the owners
    /// (tests use it with tokio's paused clock).
    ///
    /// Unit: threads. Default: 1. Safe range: 1 to cores/2.
    ///
    /// Trades: checkpoint lag against CPU and peak memory (each build holds up to twice its
    /// index plus the checkpoint).
    pub compactor_workers: usize,
    /// The budget for compactors' resident indexes, kept between builds (least recently built
    /// evicted first). 0 makes every build transient: it reads the newest checkpoint and the
    /// tail again.
    ///
    /// Unit: bytes. Default: 0. Safe range: 0 to RAM/4.
    ///
    /// Trades: memory against checkpoint CPU and build reads.
    pub compactor_memory_bytes: u64,
    /// Closes a namespace's owner and compactor after no calls on it for this long; the next
    /// call (or `Engine::open`) reopens it, which costs one open (an epoch claim, a fence
    /// segment and the recovery reads). `None` keeps namespaces open until their handles drop.
    ///
    /// Unit: duration. Default: none. Safe range: at least 10 times the open time.
    ///
    /// Trades: the memory of idle namespaces against open cost.
    pub idle_close_after: Option<Duration>,
    /// The shared content cache's bound.
    ///
    /// Unit: bytes. Default: 256 MiB. Safe range: workload-dependent.
    ///
    /// Trades: memory against read GETs (each miss is one GET).
    pub cache_bytes: u64,
}

impl Default for EngineConfig {
    /// The Balanced preset.
    fn default() -> Self {
        EngineConfig {
            owner: OwnerConfig::default(),
            compactor: Some(CompactorConfig::default()),
            compactor_workers: 1,
            compactor_memory_bytes: 0,
            idle_close_after: None,
            cache_bytes: DEFAULT_CACHE_BYTES,
        }
    }
}

/// Assumed host memory when it cannot be read (`/proc/meminfo` is Linux-only).
const FALLBACK_HOST_MEMORY_BYTES: u64 = 8 << 30;

/// The memory this process may use: the host's total from `/proc/meminfo`, capped by the
/// cgroup v2 limit (`/sys/fs/cgroup/memory.max`) when that is a number (a container);
/// [`FALLBACK_HOST_MEMORY_BYTES`] where neither can be read.
fn host_memory_bytes() -> u64 {
    let total = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| mem_total_bytes(&s));
    let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .and_then(|s| cgroup_limit_bytes(&s));
    match (total, limit) {
        (Some(t), Some(l)) => t.min(l),
        (Some(m), None) | (None, Some(m)) => m,
        (None, None) => FALLBACK_HOST_MEMORY_BYTES,
    }
}

/// `MemTotal` of a `/proc/meminfo` text, in bytes.
fn mem_total_bytes(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

/// A cgroup v2 `memory.max`: a byte count, or `max` (no limit, `None`).
fn cgroup_limit_bytes(memory_max: &str) -> Option<u64> {
    memory_max.trim().parse().ok()
}

impl EngineConfig {
    /// Rejects settings with no sensible meaning (see `CompactorConfig::validate`).
    /// `Engine::with_config` checks this once; an engine built from an invalid configuration
    /// fails every `open` with `OpenError::InvalidConfig`.
    pub fn validate(&self) -> Result<(), String> {
        match &self.compactor {
            Some(c) => c.validate().map_err(|e| e.to_string()),
            None => Ok(()),
        }
    }

    /// The configuration of `preset` on `bucket` (cost model section 10). The values come from
    /// [`Preset`]: `owner_config`, `compactor_config` and `compactor_memory_bytes` (of this
    /// host's memory, read from `/proc/meminfo`, else taken as 8 GiB); this wraps them.
    pub fn preset(preset: Preset, bucket: BucketKind) -> EngineConfig {
        EngineConfig {
            owner: preset.owner_config(bucket),
            compactor: Some(preset.compactor_config()),
            compactor_memory_bytes: preset.compactor_memory_bytes(host_memory_bytes()),
            ..EngineConfig::default()
        }
    }
}

/// What starting an owner needs; shared by the engine and its handles (which reopen after an
/// idle close).
#[derive(Clone)]
struct Opener {
    storage: Arc<dyn Storage>,
    owner: OwnerConfig,
    compactor: Option<CompactorConfig>,
    /// `Some` exactly when `compactor` is and the config is valid.
    pool: Option<CompactionPool>,
    idle_close_after: Option<Duration>,
    cache: Arc<Mutex<ContentCache>>,
    /// Why the configuration is invalid ([`EngineConfig::validate`], checked once when the
    /// engine is built); every open then fails `OpenError::InvalidConfig`.
    invalid: Option<String>,
}

impl Opener {
    fn fetcher(&self, ns: Namespace) -> Fetcher {
        Fetcher {
            ns,
            storage: self.storage.clone(),
            cache: self.cache.clone(),
            backoff_initial_us: self.owner.backoff_initial_us,
            backoff_max_us: self.owner.backoff_max_us,
            retention_keep: self
                .compactor
                .and_then(|c| c.log_retention)
                .map(|r| r.keep_checkpoints),
        }
    }

    /// Starts an owner and waits for recovery to finish, then starts its compactor seeded
    /// from what recovery found, so the open costs no second recovery.
    async fn start(&self, ns: &Namespace) -> Result<Live, OpenError> {
        let clock = Arc::new(SystemClock::new());
        let instance = InstanceId(rand::random());
        let (owner, initial) = Owner::new(self.owner.clone(), ns.clone(), instance, clock.now());
        let storage = self.storage.clone();
        // The driver owns the compactor's handle: when the owner stops, so does its compactor.
        // Segments committed before the compactor starts (the fence) wait in the handle.
        let (driver, inbox) = match (&self.pool, self.compactor) {
            (Some(_), Some(_)) => {
                let (handle, inbox) = CompactorHandle::new();
                let driver = Driver::spawn_with_sink(
                    owner,
                    initial,
                    storage,
                    clock,
                    Owner::phase_name,
                    Box::new(handle),
                );
                (driver, Some(inbox))
            }
            _ => (
                Driver::spawn_with_phases(owner, initial, storage, clock, Owner::phase_name),
                None,
            ),
        };
        let mut delay = OPEN_POLL_START;
        let seed = loop {
            let probe = driver.query(|o| (o.phase_name(), o.compactor_seed())).await;
            match probe {
                Ok(("serving", seed)) => break seed,
                // Recovering, or closed with the driver not yet stopped: look again.
                Ok(_) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(OPEN_POLL_MAX);
                }
                Err(e) => return Err(open_error(query_closed(e).reason)),
            }
        };
        if let (Some(pool), Some(config), Some(inbox)) = (&self.pool, self.compactor, inbox) {
            pool.start(ns.clone(), config, Some(seed), inbox);
        }
        Ok(Live { driver })
    }
}

impl Engine {
    /// An engine with the Balanced configuration.
    pub fn new(storage: Arc<dyn Storage>) -> Engine {
        Engine::with_config(storage, EngineConfig::default())
    }

    /// An engine with `config`. Starts the compaction worker threads, if any. An invalid
    /// `config` ([`EngineConfig::validate`]) builds an engine whose every `open` fails
    /// `OpenError::InvalidConfig`, and starts no threads.
    pub fn with_config(storage: Arc<dyn Storage>, config: EngineConfig) -> Engine {
        let invalid = config.validate().err();
        let pool = config.compactor.filter(|_| invalid.is_none()).map(|_| {
            CompactionPool::new(
                config.compactor_workers,
                config.compactor_memory_bytes,
                storage.clone(),
            )
        });
        Engine {
            opener: Arc::new(Opener {
                storage,
                owner: config.owner,
                compactor: config.compactor,
                pool,
                idle_close_after: config.idle_close_after,
                cache: Arc::new(Mutex::new(ContentCache::new(config.cache_bytes))),
                invalid,
            }),
            registry: Mutex::new(HashMap::new()),
        }
    }

    /// Replaces the content cache with an empty one bounded to `bytes`. Namespaces opened
    /// before keep the old cache.
    pub fn with_cache_bytes(mut self, bytes: u64) -> Engine {
        let mut opener = (*self.opener).clone();
        opener.cache = Arc::new(Mutex::new(ContentCache::new(bytes)));
        self.opener = Arc::new(opener);
        self
    }

    /// The compaction pool's counters; `None` when the engine runs no compactors.
    pub fn compaction_stats(&self) -> Option<CompactionStats> {
        self.opener.pool.as_ref().map(CompactionPool::stats)
    }

    /// A handle to `name`. Returns a clone of this engine's live handle if it has one that is
    /// not closed (reopening it first if it was closed for being idle); otherwise starts an
    /// owner (with a fresh random `InstanceId`) and waits for its recovery to finish.
    ///
    /// Recovery retries transient storage errors indefinitely, so this can wait as long as
    /// storage stays unavailable. Callers that need a bound should wrap it in
    /// `tokio::time::timeout`; dropping the future stops the new owner.
    pub async fn open(&self, name: &str) -> Result<NamespaceHandle, OpenError> {
        let ns = Namespace::new(name).map_err(OpenError::InvalidName)?;
        if let Some(why) = &self.opener.invalid {
            return Err(OpenError::InvalidConfig(why.clone()));
        }
        let slot = self
            .registry
            .lock()
            .unwrap()
            .entry(ns.clone())
            .or_default()
            .clone();
        let mut live = slot.lock().await;
        if let Some(inner) = live.upgrade() {
            if inner.closed().is_none() {
                inner.live().await.map_err(|c| open_error(c.reason))?;
                return Ok(NamespaceHandle { inner });
            }
        }
        let started = self.opener.start(&ns).await?;
        let inner = Arc::new(Inner {
            fetch: self.opener.fetcher(ns),
            max_future_ms: self.opener.owner.max_future_ms,
            opener: self.opener.clone(),
            state: Mutex::new(LiveState::Idle),
            last_call: Mutex::new(tokio::time::Instant::now()),
            reopen: tokio::sync::Mutex::new(()),
        });
        inner.install(Arc::new(started));
        *live = Arc::downgrade(&inner);
        Ok(NamespaceHandle { inner })
    }
}

// ---- ops ----------------------------------------------------------------------------------

/// Builds an op from string paths; they are validated at `submit`. A path given twice keeps
/// the last value.
///
/// The op id is fixed when the builder is created (stamped with the current time and random
/// unless `.op_id(..)` replaces it), so
/// a clone resubmits the same op: after `Outcome::Unknown`, `submit(op.clone())` (to this or a
/// new owner) returns the original outcome and never commits twice.
///
/// # Retrying
///
/// Exactly-once stores the first definitive outcome of an op id, and that includes
/// `Outcome::Conflict`. So the retry rule depends on the outcome:
///
/// - `Unknown`, `Outcome::NotCommitted` and `SubmitError::Closed`: keep the same id. Resubmit
///   the same op (`op.clone()`) to a live owner; if it had committed, the stored outcome comes
///   back, and if not, it is evaluated now.
/// - `Conflict`: the id is consumed. Resubmitting it returns the stored `Conflict` again, with
///   its stale `actual` versions, and never re-evaluates the requirements. Retry with
///   [`with_new_id`](OpBuilder::with_new_id) after updating the requirements.
///
/// - `Expired`: the id is older than the namespace remembers (`op_retention_ms`, or beyond
///   `max_outcomes`), so its outcome was forgotten. The op may have committed, and resubmitting
///   it cannot tell: inspect state (`read`) instead of resubmitting, and build a new op with
///   [`with_new_id`](OpBuilder::with_new_id) only if the state shows it did not land.
///
/// `Clone` copies the id; it does not make a new op.
#[derive(Debug, Clone)]
pub struct OpBuilder {
    origin: String,
    op_id: OpId,
    requirements: Vec<(String, Requirement)>,
    updates: Vec<(String, Update)>,
    reads: Vec<(String, Seq)>,
}

impl OpBuilder {
    pub fn new(origin: &str) -> OpBuilder {
        OpBuilder {
            origin: origin.to_string(),
            op_id: new_op_id(),
            requirements: Vec::new(),
            updates: Vec::new(),
            reads: Vec::new(),
        }
    }

    /// The id this op will be submitted with, for `NamespaceHandle::outcome`.
    pub fn id(&self) -> OpId {
        self.op_id
    }

    /// This builder's content with a new random op id, for retrying after `Outcome::Conflict`
    /// (which consumes the old id). Do not use it to retry after `Unknown`: that would commit
    /// twice if the first attempt landed.
    pub fn with_new_id(mut self) -> OpBuilder {
        self.op_id = new_op_id();
        self
    }

    /// Use this id instead of the fresh time-stamped one (`OpId::new`), to resubmit safely
    /// across processes.
    pub fn op_id(mut self, id: OpId) -> OpBuilder {
        self.op_id = id;
        self
    }

    pub fn require(mut self, path: &str, req: Requirement) -> OpBuilder {
        self.requirements.push((path.to_string(), req));
        self
    }

    pub fn put(mut self, path: &str, content: Bytes, metadata: Metadata) -> OpBuilder {
        self.updates
            .push((path.to_string(), Update::Put { content, metadata }));
        self
    }

    pub fn delete(mut self, path: &str) -> OpBuilder {
        self.updates.push((path.to_string(), Update::Delete));
        self
    }

    /// Records that the client observed `path` at `version`; logged, never validated.
    pub fn read(mut self, path: &str, version: Seq) -> OpBuilder {
        self.reads.push((path.to_string(), version));
        self
    }

    fn build(self) -> Result<Op, NameError> {
        fn paths<T>(v: Vec<(String, T)>) -> Result<BTreeMap<Path, T>, NameError> {
            v.into_iter()
                .map(|(p, t)| Ok((Path::new(&p)?, t)))
                .collect()
        }
        let op = Op {
            op_id: self.op_id,
            origin: self.origin,
            requirements: paths(self.requirements)?,
            updates: paths(self.updates)?,
            reads: paths(self.reads)?,
        };
        op.validate()?;
        Ok(op)
    }

    fn from_op(op: &Op) -> OpBuilder {
        fn strs<T: Clone>(m: &BTreeMap<Path, T>) -> Vec<(String, T)> {
            m.iter()
                .map(|(p, t)| (p.as_str().to_string(), t.clone()))
                .collect()
        }
        OpBuilder {
            origin: op.origin.clone(),
            op_id: op.op_id,
            requirements: strs(&op.requirements),
            updates: strs(&op.updates),
            reads: strs(&op.reads),
        }
    }
}

// ---- namespace handle ----------------------------------------------------------------------

/// A running owner (and, through its driver, its compactor). Calls hold an `Arc` of it while
/// they run, so an idle close never stops an owner with a call in flight.
struct Live {
    driver: DriverHandle<Owner>,
}

enum LiveState {
    Live(Arc<Live>),
    /// Closed for being idle (`idle_close_after`); the next call reopens.
    Idle,
    /// A reopen failed; like any other close, this stays closed.
    Failed(Closed),
}

struct Inner {
    fetch: Fetcher,
    max_future_ms: u64,
    opener: Arc<Opener>,
    state: Mutex<LiveState>,
    /// When the latest call started, for `idle_close_after`.
    last_call: Mutex<tokio::time::Instant>,
    /// Serializes reopens.
    reopen: tokio::sync::Mutex<()>,
}

impl Inner {
    /// Refuses an op id stamped further ahead of the clock than `max_future_ms`: the owner
    /// would answer it `NotCommitted` forever, and an id far ahead would outlive its window.
    fn check_id_time(&self, id: &OpId) -> Result<(), NameError> {
        if id.unix_ms() > now_unix_ms().saturating_add(self.max_future_ms) {
            return Err(NameError(format!(
                "op id is stamped more than {} ms in the future",
                self.max_future_ms
            )));
        }
        Ok(())
    }

    fn closed(&self) -> Option<ClosedBy> {
        match &*self.state.lock().unwrap() {
            LiveState::Live(l) => l.driver.closed(),
            LiveState::Idle => None,
            LiveState::Failed(c) => Some(c.reason.clone()),
        }
    }

    /// The running owner, if there is one; counts as a call.
    fn current(&self) -> Option<Result<Arc<Live>, Closed>> {
        let got = match &*self.state.lock().unwrap() {
            LiveState::Live(l) => Ok(l.clone()),
            LiveState::Idle => return None,
            LiveState::Failed(c) => Err(c.clone()),
        };
        *self.last_call.lock().unwrap() = tokio::time::Instant::now();
        Some(got)
    }

    /// The running owner, reopening one if the namespace was closed for being idle. Every
    /// call goes through here.
    async fn live(self: &Arc<Self>) -> Result<Arc<Live>, Closed> {
        if let Some(r) = self.current() {
            return r;
        }
        let _reopening = self.reopen.lock().await;
        if let Some(r) = self.current() {
            return r;
        }
        match self.opener.start(&self.fetch.ns).await {
            Ok(live) => {
                let live = Arc::new(live);
                self.install(live.clone());
                Ok(live)
            }
            Err(e) => {
                let closed = Closed {
                    reason: closed_by(e),
                };
                *self.state.lock().unwrap() = LiveState::Failed(closed.clone());
                Err(closed)
            }
        }
    }

    /// Makes `live` the running owner and, with `idle_close_after`, watches it for idleness.
    fn install(self: &Arc<Self>, live: Arc<Live>) {
        *self.last_call.lock().unwrap() = tokio::time::Instant::now();
        if let Some(idle) = self.opener.idle_close_after {
            tokio::spawn(close_when_idle(
                Arc::downgrade(self),
                Arc::downgrade(&live),
                idle,
            ));
        }
        *self.state.lock().unwrap() = LiveState::Live(live);
    }
}

/// The reason a failed reopen leaves the handle closed with.
fn closed_by(e: OpenError) -> ClosedBy {
    match e {
        OpenError::Fenced => ClosedBy::Owner(CloseReason::Fenced),
        OpenError::Corrupt(m) => ClosedBy::Owner(CloseReason::Corrupt(m)),
        OpenError::Storage(m) => ClosedBy::Owner(CloseReason::StoragePermanent(m)),
        OpenError::HistoryTrimmed => ClosedBy::Owner(CloseReason::HistoryTrimmed),
        OpenError::Driver(m) => ClosedBy::Driver(m),
        OpenError::InvalidName(e) => ClosedBy::Driver(e.to_string()),
        OpenError::InvalidConfig(m) => ClosedBy::Driver(m),
    }
}

/// Closes `live` once no call has started for `idle` and none is running. An owner that closed
/// on its own (fenced, corrupt, storage failure) stays closed instead of becoming reopenable.
async fn close_when_idle(inner: Weak<Inner>, live: Weak<Live>, idle: Duration) {
    loop {
        let Some(due) = inner.upgrade().map(|i| *i.last_call.lock().unwrap() + idle) else {
            return;
        };
        tokio::time::sleep_until(due).await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let mut state = inner.state.lock().unwrap();
        let LiveState::Live(current) = &*state else {
            return;
        };
        if !std::ptr::eq(Arc::as_ptr(current), live.as_ptr()) {
            return;
        }
        if tokio::time::Instant::now() < *inner.last_call.lock().unwrap() + idle {
            continue;
        }
        // A call holds the owner (state and this watcher's clone aside): wait another period.
        if Arc::strong_count(current) > 1 {
            *inner.last_call.lock().unwrap() = tokio::time::Instant::now();
            continue;
        }
        *state = match current.driver.closed() {
            Some(reason) => LiveState::Failed(Closed { reason }),
            // Dropping the last `Live` shuts the driver down, and the compactor with it.
            None => LiveState::Idle,
        };
        return;
    }
}

/// An open namespace. Clones (and repeated `Engine::open`s) share one owner; dropping the last
/// handle shuts it down. Once closed (fenced, corrupt, storage failure) it stays closed:
/// `Engine::open` then starts a new owner. Closing for being idle (`idle_close_after`) is not a
/// close: the next call reopens the namespace.
#[derive(Clone)]
pub struct NamespaceHandle {
    inner: Arc<Inner>,
}

impl NamespaceHandle {
    pub fn namespace(&self) -> &Namespace {
        &self.inner.fetch.ns
    }

    /// Why the handle closed, once it has.
    pub fn closed(&self) -> Option<ClosedBy> {
        self.inner.closed()
    }

    /// Per-phase timings of the running owner's recovery; `Some` once `Engine::open` has
    /// returned, `None` while the namespace is closed for being idle.
    pub fn recovery_timings(&self) -> Option<RecoveryTimings> {
        match &*self.inner.state.lock().unwrap() {
            LiveState::Live(l) => l.driver.recovery_timings(),
            LiveState::Idle | LiveState::Failed(_) => None,
        }
    }

    /// Validates and submits `op` under its op id (`OpBuilder::id`).
    pub async fn submit(&self, op: OpBuilder) -> Result<Outcome, SubmitError> {
        let op = op.build().map_err(SubmitError::Invalid)?;
        self.inner
            .check_id_time(&op.op_id)
            .map_err(SubmitError::Invalid)?;
        self.submit_op(op).await
    }

    async fn submit_op(&self, op: Op) -> Result<Outcome, SubmitError> {
        let live = self.inner.live().await.map_err(SubmitError::Closed)?;
        live.driver.submit(op).await.map_err(SubmitError::Closed)
    }

    /// Runs `f` against the owner.
    async fn query<R: Send + 'static>(
        &self,
        f: impl FnOnce(&Owner) -> R + Send + 'static,
    ) -> Result<R, Closed> {
        let live = self.inner.live().await?;
        live.driver.query(f).await.map_err(query_closed)
    }

    /// The durable outcome of `op_id`, if this owner still remembers it. `None` means the op is
    /// pending, unknown, or its outcome was pruned (older than `op_retention_ms`, or beyond
    /// `max_outcomes`); a pruned op stays `None` for good. After the owner closes, an op that
    /// may have landed is resolved by resubmitting it to a new owner: it gets its stored
    /// outcome, or `Outcome::Expired` if the new owner has pruned it.
    pub async fn outcome(&self, op_id: OpId) -> Result<Option<Outcome>, Closed> {
        self.query(move |o| o.outcome(&op_id)).await
    }

    /// The live value at `path`; `None` if never written or deleted.
    pub async fn read(&self, path: &str) -> Result<Option<Value>, ReadError> {
        let path = Path::new(path).map_err(ReadError::InvalidPath)?;
        let entry = self.entry(path).await?;
        self.inner.fetch.value(entry).await
    }

    /// The index entry at `path`, tombstones included.
    async fn entry(&self, path: Path) -> Result<Option<Entry>, ReadError> {
        self.query(move |o| o.index().get(&path).cloned())
            .await
            .map_err(ReadError::Closed)
    }

    /// A transaction that records what it reads into the op's `reads`.
    pub fn txn(&self) -> Txn<'_> {
        Txn {
            ns: self,
            op: Op {
                op_id: new_op_id(),
                origin: String::new(),
                requirements: BTreeMap::new(),
                updates: BTreeMap::new(),
                reads: BTreeMap::new(),
            },
        }
    }

    /// The committed state as of `seq`, rebuilt from storage. `seq` must not be beyond this
    /// owner's last committed seq. With log retention on, `ReadError::Trimmed` when `seq` is
    /// below the floor.
    pub async fn state_at(&self, seq: Seq) -> Result<Snapshot, ReadError> {
        let last = self
            .query(|o| o.index().last_seq())
            .await
            .map_err(ReadError::Closed)?;
        if seq > last {
            return Err(ReadError::BeyondLastSeq {
                requested: seq,
                last,
            });
        }
        let index = self.inner.fetch.index_at(seq).await?;
        Ok(Snapshot {
            seq,
            index,
            fetch: self.inner.fetch.clone(),
        })
    }
}

// ---- transactions -------------------------------------------------------------------------

/// Paths and metadata are validated as they are added. Reads see committed state, not this
/// transaction's own writes.
///
/// **Reads are recorded, not validated.** Each `read` is logged in the op's `reads` for lineage,
/// but commit does not check that the paths are unchanged. A read-modify-write that must not
/// lose a concurrent update needs an explicit `require(path, Requirement::VersionIs(v))` with
/// the version that was read; on `Outcome::Conflict`, re-read and retry with a new transaction
/// (a fresh op id).
pub struct Txn<'a> {
    ns: &'a NamespaceHandle,
    op: Op,
}

impl Txn<'_> {
    /// The op id `commit` will submit, for `outcome` after an `Unknown`.
    pub fn op_id(&self) -> OpId {
        self.op.op_id
    }

    /// A resubmittable copy of the op as it stands: same op id, body and recorded reads. Take
    /// it before `commit` to retry after `Unknown` or `Closed` (exactly-once dedups it).
    pub fn to_op_builder(&self) -> OpBuilder {
        OpBuilder::from_op(&self.op)
    }

    pub fn set_origin(&mut self, origin: &str) -> &mut Self {
        self.op.origin = origin.to_string();
        self
    }

    /// Reads like `NamespaceHandle::read`, and once the read succeeds records the version seen:
    /// 0 when never written, the delete's seq when deleted. A path read twice keeps its first
    /// version.
    pub async fn read(&mut self, path: &str) -> Result<Option<Value>, ReadError> {
        let path = Path::new(path).map_err(ReadError::InvalidPath)?;
        let entry = self.ns.entry(path.clone()).await?;
        let version = entry.as_ref().map_or(Seq(0), |e| e.version);
        let got = self.ns.inner.fetch.value(entry).await?;
        if CAPTURE_READS {
            self.op.reads.entry(path).or_insert(version);
        }
        Ok(got)
    }

    pub fn require(&mut self, path: &str, req: Requirement) -> Result<&mut Self, NameError> {
        self.op.requirements.insert(Path::new(path)?, req);
        Ok(self)
    }

    pub fn put(
        &mut self,
        path: &str,
        content: Bytes,
        metadata: Metadata,
    ) -> Result<&mut Self, NameError> {
        let path = Path::new(path)?;
        check_metadata(&metadata)?;
        self.op
            .updates
            .insert(path, Update::Put { content, metadata });
        Ok(self)
    }

    pub fn delete(&mut self, path: &str) -> Result<&mut Self, NameError> {
        self.op.updates.insert(Path::new(path)?, Update::Delete);
        Ok(self)
    }

    /// Submits the op, like `NamespaceHandle::submit`: an op with no updates is
    /// `SubmitError::Invalid` and nothing is sent. Its id is always a fresh `new_op_id`, never
    /// caller-supplied, so it skips `NamespaceHandle::submit`'s future-stamp check.
    pub async fn commit(self) -> Result<Outcome, SubmitError> {
        self.op.validate().map_err(SubmitError::Invalid)?;
        self.ns.submit_op(self.op).await
    }
}

// ---- snapshots ----------------------------------------------------------------------------

/// Committed state as of one seq, independent of the owner that produced it.
pub struct Snapshot {
    seq: Seq,
    index: Index,
    fetch: Fetcher,
}

impl Snapshot {
    pub fn seq(&self) -> Seq {
        self.seq
    }

    /// What the snapshot knows about `path` as of `seq`, tombstones included (`deleted: true`);
    /// `None` if never written (or `path` is not a valid path).
    pub fn get(&self, path: &str) -> Option<ValueInfo> {
        self.index.get(&Path::new(path).ok()?).map(value_info)
    }

    /// The live value at `path` as of `seq`. `ReadError::Trimmed` if log retention has since
    /// deleted it (the floor passed `seq`).
    pub async fn read(&self, path: &str) -> Result<Option<Value>, ReadError> {
        let path = Path::new(path).map_err(ReadError::InvalidPath)?;
        self.fetch
            .value_at(self.seq, self.index.get(&path).cloned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> CacheKey {
        (Key::new(format!("k{n}")).unwrap(), None)
    }

    #[test]
    fn memory_from_meminfo_and_cgroup() {
        let meminfo = "MemTotal:       16384000 kB\nMemFree:         1000 kB\n";
        assert_eq!(mem_total_bytes(meminfo), Some(16_384_000 * 1024));
        assert_eq!(mem_total_bytes("MemFree: 1 kB\n"), None);
        assert_eq!(cgroup_limit_bytes("4294967296\n"), Some(4 << 30));
        assert_eq!(cgroup_limit_bytes("max\n"), None);
    }

    #[test]
    fn cache_evicts_least_recently_used_by_bytes() {
        let mut c = ContentCache::new(10);
        c.insert(key(1), Bytes::from_static(b"aaaa"));
        c.insert(key(2), Bytes::from_static(b"bbbb"));
        assert!(c.get(&key(1)).is_some()); // 2 is now least recent
        c.insert(key(3), Bytes::from_static(b"cccc"));
        assert!(c.get(&key(2)).is_none());
        assert!(c.get(&key(1)).is_some());
        assert!(c.get(&key(3)).is_some());
        assert_eq!(c.used, 8);
        c.insert(key(4), Bytes::from(vec![0; 11])); // larger than the cache: not kept
        assert!(c.get(&key(4)).is_none());
        assert_eq!(c.used, 8);
    }
}
