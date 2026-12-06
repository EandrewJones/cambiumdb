//! `ScriptedStorage`: an in-memory object store that answers an owner's storage requests and
//! drives `handle`/`poll` to quiescence, with optional per-request overrides.
//!
//! Overrides match a request with a predicate and replace or decorate its execution:
//! - `Action::Respond(resp)` answers without touching the store (a put that did not land);
//! - `Action::ApplyThen(resp)` executes normally, then answers `resp` (a put that landed but
//!   reported `Ambiguous`);
//! - `Action::Before(f)` mutates the store first, then executes normally (a racing writer);
//! - `Action::Hold` keeps the request outstanding until `release_held` (delayed completion).
#![allow(dead_code)]

pub mod arb;

use bytes::Bytes;
use cambiumdb_core::encoding::{encode_segment_filled, segment_hash};
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Input, Notice, Output, Owner, Retention, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use std::collections::{BTreeMap, BTreeSet};

/// In which order queued requests are answered once the owner is quiescent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    /// Oldest first, one at a time.
    Fifo,
    /// Every outstanding request is answered, newest first, before new ones are considered.
    ReverseBatch,
}

pub type Matcher = Box<dyn FnMut(&StorageRequest) -> bool>;
pub type StoreHook = Box<dyn FnOnce(&mut BTreeMap<Key, Bytes>)>;

pub enum Action {
    Respond(StorageResponse),
    ApplyThen(StorageResponse),
    Before(StoreHook),
    Hold,
}

struct Override {
    matcher: Matcher,
    action: Option<Action>,
    /// Further matches that repeat a `Respond` action after this one.
    repeats: usize,
}

pub struct ScriptedStorage {
    pub objects: BTreeMap<Key, Bytes>,
    pub now: Instant,
    pub order: Order,
    /// Every request the owner issued, in issue order.
    pub issued: Vec<StorageRequest>,
    /// Every answered request with its response, in answer order.
    pub answered: Vec<(StorageRequest, StorageResponse)>,
    pub acks: Vec<(ClientTag, Outcome)>,
    pub closed: Option<CloseReason>,
    /// Every `Notice` the owner emitted, in order.
    pub notices: Vec<Notice>,
    /// Every `WakeAt` the owner emitted.
    pub wakes: Vec<Instant>,
    /// Every `Committed` notice the owner emitted: the landed slot and its bytes.
    pub committed: Vec<(SegNo, Bytes)>,
    pub max_outstanding: usize,
    pub max_outstanding_log_gets: usize,
    outstanding: Vec<(ReqId, StorageRequest)>,
    held: Vec<(ReqId, StorageRequest)>,
    wake: Option<Instant>,
    overrides: Vec<Override>,
}

impl Default for ScriptedStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl ScriptedStorage {
    pub fn new() -> Self {
        ScriptedStorage {
            objects: BTreeMap::new(),
            now: Instant(0),
            order: Order::Fifo,
            issued: Vec::new(),
            answered: Vec::new(),
            acks: Vec::new(),
            closed: None,
            notices: Vec::new(),
            wakes: Vec::new(),
            committed: Vec::new(),
            max_outstanding: 0,
            max_outstanding_log_gets: 0,
            outstanding: Vec::new(),
            held: Vec::new(),
            wake: None,
            overrides: Vec::new(),
        }
    }

    /// Registers a one-shot override for the first request matching `matcher`.
    pub fn on(
        &mut self,
        matcher: impl FnMut(&StorageRequest) -> bool + 'static,
        action: Action,
    ) -> &mut Self {
        self.overrides.push(Override {
            matcher: Box::new(matcher),
            action: Some(action),
            repeats: 0,
        });
        self
    }

    /// Answers the first `times` requests matching `matcher` with `resp`, without touching the
    /// store.
    pub fn on_times(
        &mut self,
        matcher: impl FnMut(&StorageRequest) -> bool + 'static,
        resp: StorageResponse,
        times: usize,
    ) -> &mut Self {
        assert!(times > 0);
        self.overrides.push(Override {
            matcher: Box::new(matcher),
            action: Some(Action::Respond(resp)),
            repeats: times - 1,
        });
        self
    }

    pub fn insert(&mut self, key: Key, bytes: Bytes) {
        self.objects.insert(key, bytes);
    }

    /// Starts an owner (log retention off) against this storage and drives it to quiescence.
    pub fn start(&mut self, config: OwnerConfig, ns: &Namespace, instance: InstanceId) -> Owner {
        self.start_retained(config, ns, instance, None)
    }

    /// `start`, beside a compactor running `log_retention`.
    pub fn start_retained(
        &mut self,
        config: OwnerConfig,
        ns: &Namespace,
        instance: InstanceId,
        log_retention: Option<cambiumdb_core::retention::LogRetention>,
    ) -> Owner {
        self.start_as(config, ns, instance, Retention::Compactor(log_retention))
    }

    /// `start`, with the owner's `retention`.
    pub fn start_as(
        &mut self,
        config: OwnerConfig,
        ns: &Namespace,
        instance: InstanceId,
        retention: Retention,
    ) -> Owner {
        let (mut owner, initial) = Owner::new(config, ns.clone(), instance, retention, self.now);
        for out in initial {
            self.accept(out);
        }
        self.run(&mut owner);
        owner
    }

    /// Moves held requests back to the outstanding queue.
    pub fn release_held(&mut self) {
        let held = std::mem::take(&mut self.held);
        self.outstanding.extend(held);
    }

    pub fn held_count(&self) -> usize {
        self.held.len()
    }

    pub fn submit(&mut self, owner: &mut Owner, op: Op, tag: ClientTag) {
        owner.handle(Input::Submit { op, tag }, self.now);
        self.drain(owner);
    }

    fn accept(&mut self, out: Output) {
        match out {
            Output::Storage { req, request } => {
                self.issued.push(request.clone());
                self.outstanding.push((req, request));
                self.max_outstanding = self.max_outstanding.max(self.outstanding.len());
                let log_gets = self
                    .outstanding
                    .iter()
                    .filter(|(_, r)| is_log_get(r))
                    .count();
                self.max_outstanding_log_gets = self.max_outstanding_log_gets.max(log_gets);
            }
            Output::Ack { tag, outcome } => self.acks.push((tag, outcome)),
            Output::Closed { reason } => {
                assert!(self.closed.is_none(), "owner closed twice");
                self.closed = Some(reason);
            }
            Output::Notice(n) => self.notices.push(n),
            Output::Committed { segment, bytes } => self.committed.push((segment, bytes)),
            Output::WakeAt(t) => {
                self.wakes.push(t);
                self.wake = Some(t);
            }
        }
    }

    pub fn drain(&mut self, owner: &mut Owner) {
        while let Some(out) = owner.poll() {
            self.accept(out);
        }
    }

    /// Moves simulated time to `t`: answers requests (storage is instant) and fires each
    /// wake-up due by `t` at its own instant, but never one after `t`.
    pub fn advance_to(&mut self, owner: &mut Owner, t: u64) {
        self.run_until(owner, Some(t));
        self.now = self.now.max(Instant(t));
    }

    /// Answers requests (and fires wake-ups) until nothing is outstanding and no wake-up is
    /// pending. Held requests stay held.
    pub fn run(&mut self, owner: &mut Owner) {
        self.run_until(owner, None);
    }

    fn run_until(&mut self, owner: &mut Owner, limit: Option<u64>) {
        let mut steps = 0u64;
        loop {
            steps += 1;
            assert!(steps < 10_000_000, "owner did not quiesce");
            self.drain(owner);
            if !self.outstanding.is_empty() {
                let batch: Vec<(ReqId, StorageRequest)> = match self.order {
                    Order::Fifo => vec![self.outstanding.remove(0)],
                    Order::ReverseBatch => {
                        let mut all = std::mem::take(&mut self.outstanding);
                        all.reverse();
                        all
                    }
                };
                for (req, request) in batch {
                    if let Some(resp) = self.execute(req, &request) {
                        self.answered.push((request, resp.clone()));
                        owner.handle(Input::Storage { req, resp }, self.now);
                        self.drain(owner);
                    }
                }
                continue;
            }
            if limit.is_some_and(|l| self.wake.is_some_and(|w| w.0 > l)) {
                return;
            }
            if let Some(t) = self.wake.take() {
                self.now = self.now.max(t);
                owner.handle(Input::Tick, self.now);
                continue;
            }
            return;
        }
    }

    /// `None` when the request is held.
    fn execute(&mut self, req: ReqId, request: &StorageRequest) -> Option<StorageResponse> {
        let action = self.overrides.iter_mut().find_map(|o| match &o.action {
            Some(Action::Respond(resp)) if o.repeats > 0 && (o.matcher)(request) => {
                o.repeats -= 1;
                Some(Action::Respond(resp.clone()))
            }
            Some(_) if (o.matcher)(request) => o.action.take(),
            _ => None,
        });
        match action {
            None => Some(self.apply(request)),
            Some(Action::Respond(resp)) => Some(resp),
            Some(Action::ApplyThen(resp)) => {
                self.apply(request);
                Some(resp)
            }
            Some(Action::Before(hook)) => {
                hook(&mut self.objects);
                Some(self.apply(request))
            }
            Some(Action::Hold) => {
                self.held.push((req, request.clone()));
                None
            }
        }
    }

    fn apply(&mut self, request: &StorageRequest) -> StorageResponse {
        match request {
            StorageRequest::PutIfAbsent { key, bytes } => {
                if self.objects.contains_key(key) {
                    StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
                } else {
                    self.objects.insert(key.clone(), bytes.clone());
                    StorageResponse::Put(Ok(PutOutcome::Created))
                }
            }
            StorageRequest::Get { key, range } => {
                let got = self.objects.get(key).map(|b| match range {
                    None => b.clone(),
                    Some(r) => b.slice(r.start as usize..r.end as usize),
                });
                StorageResponse::Get(Ok(got))
            }
            StorageRequest::Delete { key } => {
                self.objects.remove(key);
                StorageResponse::Delete(Ok(()))
            }
            StorageRequest::List { prefix } => {
                // Unordered by contract: answer in reverse key order to catch order assumptions.
                let mut keys: Vec<Key> = self
                    .objects
                    .keys()
                    .filter(|k| k.as_str().starts_with(prefix.as_str()))
                    .cloned()
                    .collect();
                keys.reverse();
                StorageResponse::List(Ok(keys))
            }
        }
    }

    /// Peak of the bytes an ideal in-order replayer must hold: delivered `log/` segments whose
    /// lower slots (above `base`) were not all delivered yet.
    pub fn peak_reorder_bytes(&self, ns: &Namespace, base: u64) -> u64 {
        let prefix = keys::log_prefix(ns);
        let mut delivered: BTreeMap<u64, u64> = BTreeMap::new();
        let mut frontier = base;
        let mut peak = 0;
        for (request, resp) in &self.answered {
            let StorageRequest::Get { key, .. } = request else {
                continue;
            };
            if !key.as_str().starts_with(prefix.as_str()) {
                continue;
            }
            let StorageResponse::Get(Ok(Some(bytes))) = resp else {
                continue;
            };
            let slot = keys::parse_number(key).expect("log key");
            delivered.insert(slot, bytes.len() as u64);
            while delivered.contains_key(&(frontier + 1)) {
                frontier += 1;
            }
            let buffered: u64 = delivered.range(frontier + 1..).map(|(_, l)| *l).sum();
            peak = peak.max(buffered);
        }
        peak
    }

    /// Slots of `log/` Gets in answer order.
    pub fn answered_log_get_slots(&self) -> Vec<u64> {
        self.answered
            .iter()
            .filter(|(r, _)| is_log_get(r))
            .map(|(r, _)| match r {
                StorageRequest::Get { key, .. } => keys::parse_number(key).expect("log key"),
                _ => unreachable!(),
            })
            .collect()
    }

    pub fn count_issued(&self, pred: impl Fn(&StorageRequest) -> bool) -> usize {
        self.issued.iter().filter(|r| pred(r)).count()
    }
}

pub fn is_log_get(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::Get { key, .. } if key.as_str().contains("/log/"))
}

pub fn is_put_to(r: &StorageRequest, k: &Key) -> bool {
    matches!(r, StorageRequest::PutIfAbsent { key, .. } if key == k)
}

pub fn is_get_of(r: &StorageRequest, k: &Key) -> bool {
    matches!(r, StorageRequest::Get { key, .. } if key == k)
}

pub fn is_list_of(r: &StorageRequest, k: &Key) -> bool {
    matches!(r, StorageRequest::List { prefix } if prefix == k)
}

// ---- a plain store, for sans-IO readers ---------------------------------------------------

/// A bare object store: key to bytes.
pub type Store = BTreeMap<Key, Bytes>;

/// Executes `req` against `store` as a strongly consistent object store would (ranged Gets,
/// put-if-absent, deletes of missing keys are `Ok`).
pub fn store_exec(store: &mut Store, req: &StorageRequest) -> StorageResponse {
    match req {
        StorageRequest::Get { key, range } => {
            StorageResponse::Get(Ok(store.get(key).map(|b| match range {
                Some(r) => b.slice(r.start as usize..r.end as usize),
                None => b.clone(),
            })))
        }
        StorageRequest::List { prefix } => StorageResponse::List(Ok(store
            .keys()
            .filter(|k| k.as_str().starts_with(prefix.as_str()))
            .cloned()
            .collect())),
        StorageRequest::PutIfAbsent { key, bytes } => {
            if store.contains_key(key) {
                StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
            } else {
                store.insert(key.clone(), bytes.clone());
                StorageResponse::Put(Ok(PutOutcome::Created))
            }
        }
        StorageRequest::Delete { key } => {
            store.remove(key);
            StorageResponse::Delete(Ok(()))
        }
    }
}

// ---- log building -------------------------------------------------------------------------

pub fn ns() -> Namespace {
    Namespace::new("ws").unwrap()
}

pub fn path(s: &str) -> Path {
    Path::new(s).unwrap()
}

pub const ZOMBIE: InstanceId = InstanceId([0xEE; 16]);
pub const US: InstanceId = InstanceId([0x11; 16]);

/// An op to put into a built segment: one committed inline put per path.
pub struct SegSpec {
    pub epoch: u64,
    pub writer: InstanceId,
    /// (op id byte, path, content)
    pub puts: Vec<(u8, &'static str, Bytes)>,
}

impl SegSpec {
    pub fn puts(epoch: u64, puts: Vec<(u8, &'static str, &'static [u8])>) -> SegSpec {
        SegSpec {
            epoch,
            writer: ZOMBIE,
            puts: puts
                .into_iter()
                .map(|(o, p, c)| (o, p, Bytes::from_static(c)))
                .collect(),
        }
    }
}

/// A built segment: the decoded (range-filled) form, its encoded bytes and its hash.
#[derive(Clone)]
pub struct Built {
    pub segment: Segment,
    pub bytes: Bytes,
    pub hash: [u8; 32],
}

/// Builds the segment that follows a log whose last segment, seq and hash are given.
pub fn build_next(
    ns: &Namespace,
    no: u64,
    last_seq: u64,
    prev_hash: [u8; 32],
    spec: &SegSpec,
    op_salt: u64,
) -> Built {
    let mut seq = last_seq;
    let entries: Vec<LogEntry> = spec
        .puts
        .iter()
        .map(|(o, p, c)| {
            seq += 1;
            let mut id = [*o; 10];
            id[..8].copy_from_slice(&op_salt.to_le_bytes());
            LogEntry {
                op_id: OpId::new(0, id),
                origin: "test".into(),
                status: LogStatus::Committed { seq: Seq(seq) },
                updates: BTreeMap::from([(
                    path(p),
                    LoggedUpdate::Put {
                        content: Content::Inline {
                            bytes: c.clone(),
                            range: 0..0,
                            crc32c: 0,
                        },
                        metadata: Metadata::new(),
                    },
                )]),
                reads: BTreeMap::new(),
            }
        })
        .collect();
    let seg = Segment {
        header: SegmentHeader {
            namespace: ns.clone(),
            segment: SegNo(no),
            epoch: Epoch(spec.epoch),
            writer: WriterToken {
                instance: spec.writer,
                batch: no,
            },
            first_seq: Seq(last_seq + 1),
            last_seq: Seq(seq),
            prev_hash,
            expiry_cutoff_ms: 0,
        },
        entries,
    };
    let (bytes, segment) = encode_segment_filled(&seg);
    let hash = segment_hash(&bytes);
    Built {
        segment,
        bytes,
        hash,
    }
}

/// Builds a dense, chained log from slot 1.
pub fn build_log(ns: &Namespace, specs: &[SegSpec]) -> Vec<Built> {
    let mut out: Vec<Built> = Vec::new();
    let mut last_seq = 0;
    let mut prev = [0u8; 32];
    for (i, spec) in specs.iter().enumerate() {
        let b = build_next(ns, i as u64 + 1, last_seq, prev, spec, i as u64 + 1);
        last_seq = b.segment.header.last_seq.0;
        prev = b.hash;
        out.push(b);
    }
    out
}

impl ScriptedStorage {
    pub fn insert_log(&mut self, ns: &Namespace, log: &[Built]) {
        for b in log {
            self.insert(keys::log(ns, b.segment.header.segment), b.bytes.clone());
        }
    }

    /// Stores `epoch/<e>` for each epoch, holding some other owner's record.
    /// Epoch records of other owners (log retention off) at `epochs`.
    pub fn insert_epochs(&mut self, ns: &Namespace, epochs: &[u64]) {
        for e in epochs {
            self.insert(keys::epoch(ns, Epoch(*e)), epoch_record(*e as u8, false));
        }
    }
}

/// The record of an epoch claimed by instance `[id; 16]`, with log retention on or off.
pub fn epoch_record(id: u8, log_retention: bool) -> Bytes {
    cambiumdb_core::encoding::encode_epoch_record(&cambiumdb_core::encoding::EpochRecord {
        instance: InstanceId([id; 16]),
        log_retention,
    })
}

/// Replays `log` from scratch, for expected-state comparisons.
pub fn replay_all(log: &[Built]) -> cambiumdb_core::index::Index {
    cambiumdb_core::index::replay(None, log.iter().map(|b| (b.segment.clone(), b.hash)))
        .expect("test log replays")
}

/// Asserts the owner's index holds exactly the expected paths' entries.
pub fn assert_same_entries(
    got: &cambiumdb_core::index::Index,
    want: &cambiumdb_core::index::Index,
    paths: &BTreeSet<&'static str>,
) {
    for p in paths {
        assert_eq!(got.get(&path(p)), want.get(&path(p)), "entry for {p}");
    }
    assert_eq!(got.outcomes(), want.outcomes());
    assert_eq!(got.last_seq(), want.last_seq());
}
