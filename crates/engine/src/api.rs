//! The public Rust API (spec section 5.6): open a namespace, submit ops, read committed state,
//! build read-tracking transactions, look up outcomes and load past snapshots.
//!
//! Each open namespace runs one `Owner` in its own driver task, shared by every handle the
//! engine gives out for it. Reads take the entry from the owner's index and fetch its bytes from
//! storage through the engine's shared content cache. Every object the cache holds is written
//! once (put-if-absent), so cached bytes never go stale.
use crate::driver::{Clock, Driver, DriverHandle, QueryError, SystemClock};
use bytes::Bytes;
use cambiumdb_core::encoding::{decode_checkpoint, decode_segment, segment_hash};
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

pub use cambiumdb_core::cost::{BucketKind, Preset};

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
            Location::Blob { hash } => {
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

    /// The newest checkpoint with `last_seq <= seq`, downloading only that one.
    ///
    /// `ckpt/n` is the state as of the end of `log/n`, so its `last_seq` is `log/n`'s header
    /// `last_seq`, which never decreases with `n`. A binary search over the listed numbers
    /// fetches whole segments (each bounded by the batch cap, so up to 8 MiB per step) instead of
    /// checkpoints; it does not issue ranged Gets of the segment header.
    async fn checkpoint_at(&self, seq: Seq) -> Result<Option<Checkpoint>, ReadError> {
        let mut numbers: Vec<u64> = self
            .list(keys::ckpt_prefix(&self.ns))
            .await?
            .iter()
            .filter_map(keys::parse_number)
            .collect();
        numbers.sort_unstable();
        numbers.dedup();
        // Invariant: numbers[..lo] qualify, numbers[hi..] do not.
        let (mut lo, mut hi) = (0, numbers.len());
        let mut chosen_last = None;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let last = self.segment(SegNo(numbers[mid])).await?.0.header.last_seq;
            if last <= seq {
                lo = mid + 1;
                chosen_last = Some((numbers[mid], last));
            } else {
                hi = mid;
            }
        }
        // Walk down from the search's pick to the newest checkpoint that is intact.
        for i in (0..lo).rev() {
            let n = numbers[i];
            let expected = match chosen_last {
                Some((m, last)) if m == n => last,
                _ => self.segment(SegNo(n)).await?.0.header.last_seq,
            };
            let key = keys::ckpt(&self.ns, SegNo(n));
            let skip = |detail: &str| {
                tracing::warn!(
                    segment = n,
                    reason = %format!("{}: {detail}", key.as_str()),
                    "skipped a bad checkpoint"
                )
            };
            let Some(bytes) = self.get(key.clone(), None).await? else {
                skip("listed but missing");
                continue;
            };
            let ck = match decode_checkpoint(&bytes) {
                Ok(ck) => ck,
                Err(e) => {
                    skip(&e.reason);
                    continue;
                }
            };
            if ck.namespace != self.ns || ck.segment != SegNo(n) {
                skip("names another namespace or segment");
                continue;
            }
            if ck.last_seq != expected {
                return Err(ReadError::Corrupt(format!(
                    "checkpoint {n} does not match log segment {n}"
                )));
            }
            return Ok(Some(ck));
        }
        Ok(None)
    }

    /// The committed state as of `seq`: the newest checkpoint with `last_seq <= seq`, then the
    /// log replayed up to the segment containing `seq`, whose later entries are dropped.
    async fn index_at(&self, seq: Seq) -> Result<Index, ReadError> {
        let mut index = self
            .checkpoint_at(seq)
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
pub struct Engine {
    storage: Arc<dyn Storage>,
    config: OwnerConfig,
    cache: Arc<Mutex<ContentCache>>,
    registry: Mutex<HashMap<Namespace, Slot>>,
}

/// Everything an [`Engine`] is configured with. Safety depends on none of it: every field
/// changes only how much is batched, what is kept, or how much memory is used.
///
/// Start from a preset ([`EngineConfig::preset`]) or the default (Balanced), and change fields
/// as needed. `docs/operations.md` has the full knob table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// The per-namespace knobs: batching, outcomes, checkpoints, probing. Documented on
    /// [`OwnerConfig`] and its `checkpoint` policy.
    pub owner: OwnerConfig,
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
            cache_bytes: DEFAULT_CACHE_BYTES,
        }
    }
}

impl EngineConfig {
    /// The configuration of `preset` on `bucket` (cost model section 10). The values come from
    /// [`Preset::owner_config`]; this wraps them.
    pub fn preset(preset: Preset, bucket: BucketKind) -> EngineConfig {
        EngineConfig {
            owner: preset.owner_config(bucket),
            ..EngineConfig::default()
        }
    }
}

impl Engine {
    /// An engine with the Balanced configuration.
    pub fn new(storage: Arc<dyn Storage>) -> Engine {
        Engine::with_config(storage, EngineConfig::default())
    }

    /// An engine with `config`.
    pub fn with_config(storage: Arc<dyn Storage>, config: EngineConfig) -> Engine {
        Engine {
            storage,
            config: config.owner,
            cache: Arc::new(Mutex::new(ContentCache::new(config.cache_bytes))),
            registry: Mutex::new(HashMap::new()),
        }
    }

    /// Replaces the content cache with an empty one bounded to `bytes`.
    pub fn with_cache_bytes(mut self, bytes: u64) -> Engine {
        self.cache = Arc::new(Mutex::new(ContentCache::new(bytes)));
        self
    }

    /// A handle to `name`. Returns a clone of this engine's live handle if it has one that is
    /// not closed; otherwise starts an owner (with a fresh random `InstanceId`) and waits for
    /// its recovery to finish.
    ///
    /// Recovery retries transient storage errors indefinitely, so this can wait as long as
    /// storage stays unavailable. Callers that need a bound should wrap it in
    /// `tokio::time::timeout`; dropping the future stops the new owner.
    pub async fn open(&self, name: &str) -> Result<NamespaceHandle, OpenError> {
        let ns = Namespace::new(name).map_err(OpenError::InvalidName)?;
        let slot = self
            .registry
            .lock()
            .unwrap()
            .entry(ns.clone())
            .or_default()
            .clone();
        let mut live = slot.lock().await;
        if let Some(inner) = live.upgrade() {
            if inner.driver.closed().is_none() {
                return Ok(NamespaceHandle { inner });
            }
        }
        let inner = Arc::new(self.start(ns).await?);
        *live = Arc::downgrade(&inner);
        Ok(NamespaceHandle { inner })
    }

    async fn start(&self, ns: Namespace) -> Result<Inner, OpenError> {
        let clock = Arc::new(SystemClock::new());
        let instance = InstanceId(rand::random());
        let (owner, initial) = Owner::new(self.config.clone(), ns.clone(), instance, clock.now());
        let driver = Driver::spawn_with_phases(
            owner,
            initial,
            self.storage.clone(),
            clock,
            Owner::phase_name,
        );
        let mut delay = OPEN_POLL_START;
        loop {
            match driver.query(|o| o.phase_name()).await {
                Ok("serving") => break,
                // Recovering, or closed with the driver not yet stopped: look again.
                Ok(_) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(OPEN_POLL_MAX);
                }
                Err(e) => return Err(open_error(query_closed(e).reason)),
            }
        }
        Ok(Inner {
            driver,
            fetch: Fetcher {
                ns,
                storage: self.storage.clone(),
                cache: self.cache.clone(),
                backoff_initial_us: self.config.backoff_initial_us,
                backoff_max_us: self.config.backoff_max_us,
            },
            max_future_ms: self.config.max_future_ms,
        })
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

    /// Use this id instead of the random one, to resubmit safely across processes.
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

struct Inner {
    driver: DriverHandle<Owner>,
    fetch: Fetcher,
    max_future_ms: u64,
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
}

/// An open namespace. Clones (and repeated `Engine::open`s) share one owner; dropping the last
/// handle shuts it down. Once closed (fenced, corrupt, storage failure) it stays closed:
/// `Engine::open` then starts a new owner.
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
        self.inner.driver.closed()
    }

    /// Per-phase timings of this handle's recovery; `Some` once `Engine::open` has returned.
    pub fn recovery_timings(&self) -> Option<RecoveryTimings> {
        self.inner.driver.recovery_timings()
    }

    /// Validates and submits `op` under its op id (`OpBuilder::id`).
    pub async fn submit(&self, op: OpBuilder) -> Result<Outcome, SubmitError> {
        let op = op.build().map_err(SubmitError::Invalid)?;
        self.inner
            .check_id_time(&op.op_id)
            .map_err(SubmitError::Invalid)?;
        self.inner
            .driver
            .submit(op)
            .await
            .map_err(SubmitError::Closed)
    }

    /// The durable outcome of `op_id`, if this owner still remembers it. `None` means the op is
    /// pending, unknown, or its outcome was pruned (older than `op_retention_ms`, or beyond
    /// `max_outcomes`); a pruned op stays `None` for good. After the owner closes, an op that
    /// may have landed is resolved by resubmitting it to a new owner: it gets its stored
    /// outcome, or `Outcome::Expired` if the new owner has pruned it.
    pub async fn outcome(&self, op_id: OpId) -> Result<Option<Outcome>, Closed> {
        self.inner
            .driver
            .query(move |o| o.outcome(&op_id))
            .await
            .map_err(query_closed)
    }

    /// The live value at `path`; `None` if never written or deleted.
    pub async fn read(&self, path: &str) -> Result<Option<Value>, ReadError> {
        let path = Path::new(path).map_err(ReadError::InvalidPath)?;
        let entry = self.entry(path).await?;
        self.inner.fetch.value(entry).await
    }

    /// The index entry at `path`, tombstones included.
    async fn entry(&self, path: Path) -> Result<Option<Entry>, ReadError> {
        self.inner
            .driver
            .query(move |o| o.index().get(&path).cloned())
            .await
            .map_err(|e| ReadError::Closed(query_closed(e)))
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
    /// owner's last committed seq.
    pub async fn state_at(&self, seq: Seq) -> Result<Snapshot, ReadError> {
        let last = self
            .inner
            .driver
            .query(|o| o.index().last_seq())
            .await
            .map_err(|e| ReadError::Closed(query_closed(e)))?;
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
    /// `SubmitError::Invalid` and nothing is sent.
    pub async fn commit(self) -> Result<Outcome, SubmitError> {
        self.op.validate().map_err(SubmitError::Invalid)?;
        self.ns
            .inner
            .driver
            .submit(self.op)
            .await
            .map_err(SubmitError::Closed)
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

    /// The live value at `path` as of `seq`.
    pub async fn read(&self, path: &str) -> Result<Option<Value>, ReadError> {
        let path = Path::new(path).map_err(ReadError::InvalidPath)?;
        self.fetch.value(self.index.get(&path).cloned()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> CacheKey {
        (Key::new(format!("k{n}")).unwrap(), None)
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
