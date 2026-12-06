//! In-memory object store with latency and fault injection that records a conformance trace.
use crate::faults::{roll, unit, Fault, FaultRates, STALL_MAX_US, STALL_MIN_US};
use crate::stepping::{KeyClass, ReqOp};
use bytes::Bytes;
use cambiumdb_core::conformance::TraceEvent;
use cambiumdb_core::keys;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::Instant;
use rand_chacha::rand_core::RngCore;
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, BTreeSet};

/// z-score of the 99th percentile of a standard normal.
const Z99: f64 = 2.326_347_874;

/// Per-backend request latency, in microseconds, modelled as a log-normal distribution whose
/// median is the p50 and whose 99th percentile is the p99. Lists use the get latency, deletes
/// the put latency.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LatencyProfile {
    pub put_p50_us: u64,
    pub put_p99_us: u64,
    pub get_p50_us: u64,
    pub get_p99_us: u64,
}

impl LatencyProfile {
    /// Put p50 1.6 ms is from spec §6. The other three values were not measured there and are
    /// assumptions for a local, no-network-hop store.
    pub fn seaweedfs_local() -> LatencyProfile {
        LatencyProfile {
            put_p50_us: 1_600,
            put_p99_us: 4_000,
            get_p50_us: 1_000,
            get_p99_us: 3_000,
        }
    }

    /// Put 26.5/40.5 ms is from spec §6; get 22/38 ms is the figure given for the task.
    pub fn s3_standard() -> LatencyProfile {
        LatencyProfile {
            put_p50_us: 26_500,
            put_p99_us: 40_500,
            get_p50_us: 22_000,
            get_p99_us: 38_000,
        }
    }

    /// Put 7.4/8.3 ms is from spec §6; get is not measured there, so it is assumed to match.
    pub fn s3_express() -> LatencyProfile {
        LatencyProfile {
            put_p50_us: 7_400,
            put_p99_us: 8_300,
            get_p50_us: 7_400,
            get_p99_us: 8_300,
        }
    }

    pub(crate) fn sample_us(&self, rng: &mut ChaCha8Rng, is_put: bool) -> u64 {
        let (p50, p99) = if is_put {
            (self.put_p50_us, self.put_p99_us)
        } else {
            (self.get_p50_us, self.get_p99_us)
        };
        let (p50, p99) = (p50.max(1) as f64, p99.max(p50) as f64);
        // libm, not std: std's ln/exp/cos come from glibc natively and from Rust's libm port on
        // wasm, and can differ in the last bit. libm everywhere keeps draws identical.
        let sigma = libm::log(p99 / p50) / Z99;
        // Box-Muller, always two draws.
        let u1 = 1.0 - unit(rng);
        let u2 = unit(rng);
        let z = libm::sqrt(-2.0 * libm::log(u1)) * libm::cos(std::f64::consts::TAU * u2);
        ((p50 * libm::exp(sigma * z)).round() as u64).max(1)
    }
}

/// What the model decided about a request when it was issued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Issued {
    /// When the reply arrives, counted from the issue: the base latency plus any stall.
    pub latency_us: u64,
    /// The drawn latency before any stall, which a forced fault keeps.
    pub base_latency_us: u64,
    pub fault: Fault,
}

/// How many of each fault the model has injected, counted when the request completes. Faults
/// a scenario forced count too: the model cannot tell them from drawn ones.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FaultCounts {
    pub put_lands_but_ambiguous: u64,
    pub put_ambiguous_not_landed: u64,
    pub transient: u64,
    pub stall: u64,
    pub corrupt_checkpoint: u64,
}

#[derive(Debug, Clone)]
pub struct StorageModel {
    objects: BTreeMap<Key, Bytes>,
    /// Every object that ever landed, per key, in landing order. A delete removes the key from
    /// `objects` but never from here.
    history: BTreeMap<Key, Vec<Bytes>>,
    /// When each version in `history` landed, parallel to it.
    landed_at: BTreeMap<Key, Vec<Instant>>,
    /// The completion time of the request being applied, which is when its effect lands.
    now: Instant,
    /// Keys a `Delete` removed at least once.
    ever_deleted: BTreeSet<Key>,
    /// Completed requests by kind and by what the key names (`epoch`, `log`, `ckpt`, `blob`,
    /// `sum` or `other`). Counted once per request, whatever its outcome.
    request_counts: BTreeMap<(ReqOp, &'static str), u64>,
    trace: Vec<TraceEvent>,
    latency: LatencyProfile,
    faults: FaultRates,
    counts: FaultCounts,
    /// Keys whose stored bytes the `CorruptCheckpoint` fault damaged.
    corrupted: BTreeSet<Key>,
    /// When a `Delete` removed each key, in order.
    deleted_at: BTreeMap<Key, Vec<Instant>>,
    /// Damage injected by [`StorageModel::damage`], kept apart from `corrupted`: the bytes
    /// each key held before.
    damaged: BTreeMap<Key, Bytes>,
}

/// What [`StorageModel::damage`] does to an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DamageKind {
    /// Flips (XOR 0xFF) the byte at this offset, modulo the object's length.
    Flip(u64),
    /// Removes the object, as a backend that lost it.
    Remove,
}

impl StorageModel {
    pub fn new(latency: LatencyProfile, faults: FaultRates) -> StorageModel {
        StorageModel {
            objects: BTreeMap::new(),
            history: BTreeMap::new(),
            landed_at: BTreeMap::new(),
            now: Instant(0),
            ever_deleted: BTreeSet::new(),
            request_counts: BTreeMap::new(),
            trace: Vec::new(),
            latency,
            faults,
            counts: FaultCounts::default(),
            corrupted: BTreeSet::new(),
            deleted_at: BTreeMap::new(),
            damaged: BTreeMap::new(),
        }
    }

    pub fn objects(&self) -> &BTreeMap<Key, Bytes> {
        &self.objects
    }

    /// Every object that ever landed, per key, oldest first. `overwrite` is not recorded.
    pub fn history(&self) -> &BTreeMap<Key, Vec<Bytes>> {
        &self.history
    }

    /// When each version of [`history`](Self::history) landed, parallel to it.
    pub fn landed_at(&self) -> &BTreeMap<Key, Vec<Instant>> {
        &self.landed_at
    }

    /// Keys a `Delete` has removed at least once.
    pub fn ever_deleted(&self) -> &BTreeSet<Key> {
        &self.ever_deleted
    }

    /// Completed requests by kind and key prefix kind (`epoch`, `log`, `ckpt`, `blob`, `sum`,
    /// `other`; a list counts under the prefix it lists). Drawn from no random stream, so
    /// reading it never changes a run.
    pub fn request_counts(&self) -> &BTreeMap<(ReqOp, &'static str), u64> {
        &self.request_counts
    }

    /// [`request_counts`](Self::request_counts) over the requests that started before `t`,
    /// recounted from the trace (so it is exact, and costs a pass over it).
    pub fn request_counts_before(&self, t: Instant) -> BTreeMap<(ReqOp, &'static str), u64> {
        let mut counts = BTreeMap::new();
        for e in self.trace.iter().filter(|e| e.start < t) {
            *counts
                .entry((request_op(&e.req), prefix_kind(request_target(&e.req))))
                .or_default() += 1;
        }
        counts
    }

    /// The highest `log/` slot of `ns` stored now (0 for none). Slot keys are fixed-width,
    /// so the last key under the prefix is the highest slot.
    pub fn last_log_slot(&self, ns: &cambiumdb_core::types::Namespace) -> u64 {
        let prefix = cambiumdb_core::keys::log_prefix(ns);
        // The prefix ends in '/'; every key under it sorts below the prefix with '0' there.
        let mut end = prefix.as_str().to_owned();
        end.pop();
        end.push('0');
        let end = Key::new(end).expect("a valid key");
        self.objects
            .range(prefix..end)
            .next_back()
            .and_then(|(k, _)| cambiumdb_core::keys::parse_number(k))
            .unwrap_or(0)
    }

    pub fn contains(&self, key: &Key) -> bool {
        self.objects.contains_key(key)
    }

    /// Replaces an object outside any request, leaving no trace event. Only for tests that
    /// plant a bug in the store to prove the invariant checker notices.
    pub fn overwrite(&mut self, key: Key, bytes: Bytes) {
        self.objects.insert(key, bytes);
    }

    /// Removes an object outside any request, leaving no trace event (its `history` stays).
    /// Only for tests that plant a bug in the store to prove the invariant checker notices.
    pub fn remove_planted(&mut self, key: &Key) {
        self.objects.remove(key);
    }

    /// Damages a stored object outside any request (the simulator's damage phase), leaving no
    /// trace event and no `history`: the store now holds bytes that never landed, or nothing.
    /// Recorded in [`damaged`](Self::damaged), apart from [`corrupted`](Self::corrupted).
    /// Returns false, changing nothing, when `key` is not stored or a flip meets an empty
    /// object.
    pub fn damage(&mut self, key: &Key, kind: DamageKind) -> bool {
        let Some(before) = self.objects.get(key).cloned() else {
            return false;
        };
        match kind {
            DamageKind::Flip(_) if before.is_empty() => return false,
            DamageKind::Flip(at) => {
                let mut flipped = before.to_vec();
                let i = (at % flipped.len() as u64) as usize;
                flipped[i] ^= 0xFF;
                self.objects.insert(key.clone(), Bytes::from(flipped));
            }
            DamageKind::Remove => {
                self.objects.remove(key);
            }
        }
        self.damaged.insert(key.clone(), before);
        true
    }

    /// Keys [`damage`](Self::damage) touched, with the bytes each held before.
    pub fn damaged(&self) -> &BTreeMap<Key, Bytes> {
        &self.damaged
    }

    /// A copy with every injected damage undone and its keys counted as
    /// [`corrupted`](Self::corrupted), so the checks that read the store as it landed skip
    /// them as they skip checkpoint damage; [`damaged`](Self::damaged) still names them.
    pub fn undamaged(&self) -> StorageModel {
        let mut s = self.clone();
        for (key, bytes) in &self.damaged {
            s.objects.insert(key.clone(), bytes.clone());
            s.corrupted.insert(key.clone());
        }
        s
    }

    /// When a `Delete` removed each key, in order (an ambiguous one that took effect too).
    pub fn deleted_at(&self) -> &BTreeMap<Key, Vec<Instant>> {
        &self.deleted_at
    }

    /// Whether `key` was stored at `t`: by the last landing or delete at or before `t`.
    /// Injected damage is not counted.
    pub fn stored_at(&self, key: &Key, t: Instant) -> bool {
        let last = |m: &BTreeMap<Key, Vec<Instant>>| {
            m.get(key)
                .and_then(|v| v.iter().rev().find(|x| **x <= t).copied())
        };
        match (last(&self.landed_at), last(&self.deleted_at)) {
            (Some(l), Some(d)) => l > d,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    pub fn fault_counts(&self) -> FaultCounts {
        self.counts
    }

    /// Keys the `CorruptCheckpoint` fault stored damaged. Their trace events record the
    /// request as issued, so the conformance check must skip them.
    pub fn corrupted(&self) -> &BTreeSet<Key> {
        &self.corrupted
    }

    pub fn trace(&self) -> &[TraceEvent] {
        &self.trace
    }

    /// Draws the fault and latency for a request: three random draws, plus one for the stall
    /// duration when the request stalls or for the damaged byte when it corrupts a checkpoint.
    pub fn issue(&self, rng: &mut ChaCha8Rng, request: &StorageRequest) -> Issued {
        // A delete is a write: it draws put latency and may be ambiguous like a put.
        let (is_write, is_ckpt_put) = match request {
            StorageRequest::PutIfAbsent { key, .. } => (true, key.as_str().contains("/ckpt/")),
            StorageRequest::Delete { .. } => (true, false),
            _ => (false, false),
        };
        let mut fault = roll(&self.faults, rng, is_write, is_ckpt_put);
        let base_latency_us = self.latency.sample_us(rng, is_write);
        let mut latency_us = base_latency_us;
        match fault {
            Fault::Stall => {
                latency_us += STALL_MIN_US + rng.next_u64() % (STALL_MAX_US - STALL_MIN_US + 1);
            }
            Fault::CorruptCheckpoint { .. } => {
                fault = Fault::CorruptCheckpoint {
                    pick: rng.next_u64(),
                };
            }
            _ => {}
        }
        Issued {
            latency_us,
            base_latency_us,
            fault,
        }
    }

    /// Applies the request at its completion time, records the trace event and returns the
    /// response. The effect point lies inside [start, end], as the checker requires.
    pub fn complete(
        &mut self,
        request: StorageRequest,
        fault: Fault,
        start: Instant,
        end: Instant,
    ) -> StorageResponse {
        self.now = end;
        let may_be_ambiguous = matches!(
            request,
            StorageRequest::PutIfAbsent { .. } | StorageRequest::Delete { .. }
        );
        *self
            .request_counts
            .entry((request_op(&request), prefix_kind(request_target(&request))))
            .or_default() += 1;
        let c = &mut self.counts;
        match fault {
            Fault::Transient => c.transient += 1,
            Fault::Stall => c.stall += 1,
            Fault::LandsButAmbiguous if may_be_ambiguous => c.put_lands_but_ambiguous += 1,
            Fault::AmbiguousNotLanded if may_be_ambiguous => c.put_ambiguous_not_landed += 1,
            _ => {}
        }
        let resp = match (&request, fault) {
            (_, Fault::Transient) => transient(&request),
            (StorageRequest::PutIfAbsent { .. }, Fault::AmbiguousNotLanded) => {
                StorageResponse::Put(Err(StorageError::Ambiguous))
            }
            (StorageRequest::PutIfAbsent { .. }, Fault::LandsButAmbiguous) => {
                self.apply(&request);
                StorageResponse::Put(Err(StorageError::Ambiguous))
            }
            (StorageRequest::Delete { .. }, Fault::AmbiguousNotLanded) => {
                StorageResponse::Delete(Err(StorageError::Ambiguous))
            }
            (StorageRequest::Delete { .. }, Fault::LandsButAmbiguous) => {
                self.apply(&request);
                StorageResponse::Delete(Err(StorageError::Ambiguous))
            }
            (StorageRequest::PutIfAbsent { key, bytes }, Fault::CorruptCheckpoint { pick })
                if !bytes.is_empty() && !self.objects.contains_key(key) =>
            {
                let mut damaged = bytes.to_vec();
                let at = (pick % damaged.len() as u64) as usize;
                damaged[at] ^= 0xFF;
                self.land(key, Bytes::from(damaged));
                self.corrupted.insert(key.clone());
                // Counted here, not with the other faults above, because it only happens when
                // the put creates the object.
                self.counts.corrupt_checkpoint += 1;
                StorageResponse::Put(Ok(PutOutcome::Created))
            }
            _ => self.apply(&request),
        };
        self.trace.push(TraceEvent {
            req: request,
            resp: resp.clone(),
            start,
            end,
        });
        resp
    }

    /// Stores a new object under a free key and records it in the history.
    fn land(&mut self, key: &Key, bytes: Bytes) {
        self.history
            .entry(key.clone())
            .or_default()
            .push(bytes.clone());
        self.landed_at
            .entry(key.clone())
            .or_default()
            .push(self.now);
        self.objects.insert(key.clone(), bytes);
    }

    fn apply(&mut self, request: &StorageRequest) -> StorageResponse {
        match request {
            StorageRequest::PutIfAbsent { key, bytes } => {
                let outcome = if self.objects.contains_key(key) {
                    PutOutcome::AlreadyExists
                } else {
                    self.land(key, bytes.clone());
                    PutOutcome::Created
                };
                StorageResponse::Put(Ok(outcome))
            }
            StorageRequest::Get { key, range } => {
                let got = self.objects.get(key).map(|b| match range {
                    None => b.clone(),
                    Some(r) => {
                        let end = (r.end as usize).min(b.len());
                        let start = (r.start as usize).min(end);
                        b.slice(start..end)
                    }
                });
                StorageResponse::Get(Ok(got))
            }
            StorageRequest::Delete { key } => {
                if self.objects.remove(key).is_some() {
                    self.ever_deleted.insert(key.clone());
                    self.deleted_at
                        .entry(key.clone())
                        .or_default()
                        .push(self.now);
                }
                StorageResponse::Delete(Ok(()))
            }
            StorageRequest::List { prefix } => {
                let keys = self
                    .objects
                    .keys()
                    .filter(|k| k.as_str().starts_with(prefix.as_str()))
                    .cloned()
                    .collect();
                StorageResponse::List(Ok(keys))
            }
        }
    }
}

/// What a key names, and its number for epoch, log and checkpoint keys.
pub(crate) fn classify(key: &Key) -> (KeyClass, Option<u64>) {
    let k = key.as_str();
    let class = if k.contains("/epoch/") {
        KeyClass::Epoch
    } else if k.contains("/log/") {
        KeyClass::Log
    } else if k.contains("/ckpt/") {
        KeyClass::Ckpt
    } else if k.contains("/blob/") {
        KeyClass::Blob
    } else {
        return (KeyClass::Other, None);
    };
    match class {
        KeyClass::Blob => (class, None),
        KeyClass::Ckpt => (class, keys::parse_ckpt(key).map(|(s, _)| s.0)),
        _ => (class, keys::parse_number(key)),
    }
}

fn request_target(request: &StorageRequest) -> &Key {
    match request {
        StorageRequest::PutIfAbsent { key, .. }
        | StorageRequest::Get { key, .. }
        | StorageRequest::Delete { key } => key,
        StorageRequest::List { prefix } => prefix,
    }
}

fn request_op(request: &StorageRequest) -> ReqOp {
    match request {
        StorageRequest::PutIfAbsent { .. } => ReqOp::Put,
        StorageRequest::Get { .. } => ReqOp::Get,
        StorageRequest::List { .. } => ReqOp::List,
        StorageRequest::Delete { .. } => ReqOp::Delete,
    }
}

/// What a key (or a listed prefix) names, as the label `request_counts` groups by.
fn prefix_kind(key: &Key) -> &'static str {
    if key.as_str().contains("/sum/") {
        return "sum";
    }
    if key.as_str().contains("/trim/") {
        return "trim";
    }
    match classify(key).0 {
        KeyClass::Epoch => "epoch",
        KeyClass::Log => "log",
        KeyClass::Ckpt => "ckpt",
        KeyClass::Blob => "blob",
        KeyClass::Other => "other",
    }
}

fn transient(request: &StorageRequest) -> StorageResponse {
    let e = StorageError::Transient;
    match request {
        StorageRequest::PutIfAbsent { .. } => StorageResponse::Put(Err(e)),
        StorageRequest::Get { .. } => StorageResponse::Get(Err(e)),
        StorageRequest::List { .. } => StorageResponse::List(Err(e)),
        StorageRequest::Delete { .. } => StorageResponse::Delete(Err(e)),
    }
}
