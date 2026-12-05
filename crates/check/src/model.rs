//! The Stateright model: real [`Owner`]s against a create-only store, with every interleaving
//! of submissions, storage answers (honest or faulty), timer wakes, crashes and restarts.
//!
//! The owner is the real one from `cambiumdb-core`, driven exactly as the simulator drives it:
//! each input is followed by draining `poll()`. The model only plays the world around it.
//! Storage is a map with create-only puts. A request is answered when the checker chooses,
//! in any order, so latency and reordering are covered by interleaving. A crashed or closed
//! owner's puts stay on the wire and may still land later (`Land`); its reads are dropped.
//!
//! With log retention on ([`Bounds::keep`]), the compactor also plans GC (`PlanGc`) and its
//! deletes land one at a time, any time later (`Delete`). The properties then read the log's
//! history, the first object that landed at each log key ([`State::first_landed`]), since
//! storage loses the deleted slots and may hold a stale owner's junk fence in their place.
use crate::memo;
use crate::properties::properties;
use bytes::Bytes;
use cambiumdb_core::encoding::decode_summary;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Input, Output, Owner, StateMachine};
use cambiumdb_core::retention::{
    choose_floor, eligible_newest_first, plan_range, plan_sweep, prefixes_at_or_below,
};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{
    CheckpointSummary, ClientTag, Epoch, InstanceId, Instant, Namespace, Op, OpId, Outcome,
    OwnerConfig, Path, ReqId, Requirement, SegNo, Update,
};
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// How far the search goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// Owner slots, all started at once (so they race from the first step).
    pub owners: u8,
    /// Highest log slot: a state with `log/<slots + 1>` is outside the search.
    pub slots: u64,
    /// Distinct client ops; one more submission resubmits op 0 under the same `op_id`. At most
    /// 7, so the submissions fit `State::submitted`.
    pub ops: u8,
    /// Crashes, over all slots; each crashed slot may restart a fresh owner.
    pub crashes: u8,
    /// Faulty storage answers (ambiguous or transient), over the whole run.
    pub faults: u8,
    /// Checkpoints the compactor writes over the whole run (`WriteCheckpoint` actions).
    pub checkpoints: u8,
    /// Log retention's `keep_checkpoints`. `Some` turns the GC actions on (`PlanGc`, `Delete`)
    /// in place of `Thin`; `None` deletes no history.
    pub keep: Option<u32>,
}

impl Bounds {
    /// The bounds `exhaustive_at_ci_bounds` checks on every PR: crashes and faults, no
    /// checkpoints. See the crate README for state counts.
    pub fn ci() -> Bounds {
        Bounds {
            owners: 2,
            slots: 3,
            ops: 2,
            crashes: 1,
            faults: 1,
            checkpoints: 0,
            keep: None,
        }
    }

    /// The checkpoint-focused bounds `exhaustive_at_checkpoint_bounds` checks on every PR: a
    /// crash, so a restarted owner loads the compactor's checkpoint, and no faults.
    pub fn ci_checkpoints() -> Bounds {
        Bounds {
            faults: 0,
            checkpoints: 1,
            ..Bounds::ci()
        }
    }

    /// The combined bounds `exhaustive_at_full_bounds` checks weekly (too slow for every PR):
    /// [`Bounds::ci`] plus one checkpoint.
    pub fn full() -> Bounds {
        Bounds {
            checkpoints: 1,
            ..Bounds::ci()
        }
    }

    /// The trim bounds `trim_model_holds` checks on every PR: a compactor that deletes history
    /// below a summary-witnessed floor (keep 1), with a crash, so a restarted third owner can
    /// replay a stale owner's junk fence (T28), and one checkpoint; no faults. See the README
    /// for why not two checkpoints and four slots.
    pub fn trim_ci() -> Bounds {
        Bounds {
            owners: 2,
            slots: 3,
            ops: 2,
            crashes: 1,
            faults: 0,
            checkpoints: 1,
            keep: Some(1),
        }
    }

    /// The trim bounds `trim_model_holds_at_two_checkpoints` checks on every PR: two
    /// checkpoints, so the floor rises, and no crash. At three slots the only segment GC can
    /// delete is an owner's second fence after a benign T27 (its first fence was checkpointed
    /// and summarised before its witness listed), which takes a checkpoint below the floor's;
    /// a stale serving owner then meets the next owner's kept fence above the hole.
    pub fn trim_ci_two_checkpoints() -> Bounds {
        Bounds {
            crashes: 0,
            checkpoints: 2,
            ..Bounds::trim_ci()
        }
    }

    /// The two trim searches combined (a crash and two checkpoints: a restarted owner meets a
    /// rising floor), run weekly by `trim_model_holds_full`: over 55M states and 15 minutes
    /// (ruling R45; not measured to completion locally).
    pub fn trim_full() -> Bounds {
        Bounds {
            checkpoints: 2,
            ..Bounds::trim_ci()
        }
    }

    /// Fixed submissions: `ops` distinct ops, then op 0 again.
    fn submissions(&self) -> u8 {
        self.ops + 1
    }
}

/// A model that knows its bounds, for the reachability checks in [`crate::properties`].
pub trait HasBounds {
    fn bounds(&self) -> &Bounds;
}

impl HasBounds for OwnerModel {
    fn bounds(&self) -> &Bounds {
        &self.bounds
    }
}

/// The checked model. Its state space is finite: see the README for why time stays bounded.
#[derive(Debug, Clone)]
pub struct OwnerModel {
    pub bounds: Bounds,
}

/// How storage answers a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RespondKind {
    /// The honest answer; a put is create-only (`Created` or `AlreadyExists`).
    Normal,
    /// A put that landed (if the key was free) but is answered `Ambiguous`.
    LandedAmbiguous,
    /// A put answered `Ambiguous` that did not land.
    NotLandedAmbiguous,
    /// `Transient`: the request had no effect.
    Transient,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Action {
    /// Submission number `op` (an index into the fixed list) to the owner in slot `owner`.
    Submit { owner: u8, op: u8 },
    /// Answers the owner's outstanding request `req`.
    Respond {
        owner: u8,
        req: ReqId,
        kind: RespondKind,
    },
    /// Advances time to the owner's armed `WakeAt` and delivers `Tick`.
    Tick { owner: u8 },
    /// Drops the owner. Its puts stay on the wire (see `Land`).
    Crash { owner: u8 },
    /// Starts a fresh owner in an empty slot.
    Start { owner: u8 },
    /// A put from a crashed or closed owner lands now (it may also never land).
    Land { put: usize },
    /// The compactor, atomically: replays `log/1..=n` from storage and puts `ckpt/<n>` when
    /// absent (the real one also lists, reads back and verifies; the model's storage is honest
    /// to it).
    WriteCheckpoint(u64),
    /// The compactor, atomically and later than the checkpoint: reads `ckpt/<n>` and puts its
    /// summary.
    WriteSummary(u64),
    /// The compactor's thinning: deletes every checkpoint but the newest, and their summaries.
    /// Only without log retention (with it, `PlanGc` deletes the old checkpoints).
    Thin,
    /// The compactor's GC pass, planned atomically from storage (log retention on): lists
    /// `ckpt/` and `sum/` and takes the floor (`retention::choose_floor` over the summarised
    /// checkpoints whose summary's sha matches). A sweep (always offered, as after a compactor
    /// start) plans `retention::plan_sweep` over `log/` and `blob/` listed below the floor, plus
    /// `retention::plan_range`'s checkpoints and summaries below it; a steady-state pass
    /// (offered once a pass has chosen a floor, [`State::gc_floor`]) plans
    /// `retention::plan_range` from that previous floor, by number. The planned keys join
    /// [`State::pending_deletes`].
    PlanGc { sweep: bool },
    /// One pending delete lands. The deletes of a plan land in any order, any time later, or
    /// never (the compactor crashed; GC then stops for the rest of the run, since the next pass
    /// waits for them), so a stale plan's delete can land after newer writes.
    Delete(Key),
}

/// One ack, as the client saw it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ack {
    pub op_id: OpId,
    pub outcome: Outcome,
    /// The owner had already emitted `Closed(Fenced)` when it sent this ack.
    pub after_fenced: bool,
    /// The owner had put a junk fence (see [`Slot::on_junk_fence`]) and not restarted recovery
    /// since.
    pub on_junk_fence: bool,
}

/// One owner slot: the live owner (if any) and what its clients have seen.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Slot {
    pub owner: Option<Owner>,
    /// Every ack from every owner that ran in this slot.
    pub acks: Vec<Ack>,
    /// The current owner has emitted `Closed(Fenced)`.
    pub fenced: bool,
    /// The current owner's last `WakeAt` not yet delivered.
    pub armed: Option<Instant>,
    /// The current owner's requests not yet answered, in issue order.
    pub outstanding: Vec<(ReqId, StorageRequest)>,
    /// One of the current owner's puts landed `Created` at a log key that once held another
    /// object (deleted since), and the owner has not restarted recovery since.
    pub on_junk_fence: bool,
}

impl fmt::Debug for Slot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let owner = self.owner.as_ref().map(|o| {
            (
                o.phase_name(),
                o.index().last_segment().0,
                o.index().last_seq().0,
            )
        });
        f.debug_struct("Slot")
            .field("owner (phase, last segment, last seq)", &owner)
            .field("acks", &self.acks)
            .field("fenced", &self.fenced)
            .field("armed", &self.armed)
            .field("outstanding", &self.outstanding)
            .field("on_junk_fence", &self.on_junk_fence)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct State {
    pub slots: Vec<Slot>,
    pub storage: BTreeMap<Key, Bytes>,
    /// Puts of crashed or closed owners still on the wire, sorted, none for a key that exists.
    pub orphans: Vec<(Key, Bytes)>,
    pub now: Instant,
    /// Bit `i` is set once submission `i` was made.
    pub submitted: u8,
    pub crashes: u8,
    pub faults: u8,
    /// Some orphaned put has landed (evidence for a reachability check).
    pub orphan_landed: bool,
    /// `WriteCheckpoint` actions taken.
    pub checkpoints: u8,
    /// The newest checkpoint ever written (0: none); thinning must never delete it.
    pub newest_ckpt: u64,
    /// Thinning, or with log retention GC, deleted a checkpoint (evidence for a reachability
    /// check).
    pub thinned: bool,
    /// An owner's recovery started from a stored checkpoint (evidence for a reachability
    /// check).
    pub ckpt_loaded: bool,
    /// Log retention is on: log keys can be deleted and refilled, so orphaned log puts stay on
    /// the wire while their key exists. Fixed for the run.
    pub retention: bool,
    /// The history storage no longer shows: the first object that landed at each log key a
    /// `Delete` has since removed. Puts are create-only, so at every other log key storage
    /// holds the first object; [`State::first_landed`] combines the two. Kept apart from
    /// storage so a model without deletes carries none of it.
    pub history: BTreeMap<Key, Bytes>,
    /// Every key a `Delete` removed.
    pub ever_deleted: BTreeSet<Key>,
    /// GC deletes planned but not landed.
    pub pending_deletes: BTreeSet<Key>,
    /// The floor checkpoint's bytes of the last GC pass that planned deletes: the compactor's
    /// memory of its previous floor, and the floor every pending delete was planned below.
    pub gc_floor: Option<Bytes>,
    /// Evidence for the trim model's reachability checks, recorded only with log retention on
    /// (so the other bounds' state counts do not move); see [`Reached`].
    pub reached: Reached,
}

/// What the trim model has seen happen (evidence for reachability checks).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Reached {
    /// T27: an owner's fence witness restarted its recovery.
    pub fence_witness: bool,
    /// T28: an owner's break witness restarted its recovery.
    pub break_witness: bool,
    /// A recovering owner read a log slot holding another epoch's junk fence (a put that
    /// refilled a deleted slot).
    pub junk_replayed: bool,
    /// A serving owner's segment put was answered `AlreadyExists` at a higher epoch's kept
    /// fence (the first segment of its epoch in history, not junk), after a delete of a log
    /// slot below it: rule 1 holding across a GC hole.
    pub stale_put_at_kept_fence: bool,
}

/// The namespace every owner serves.
pub(crate) fn namespace() -> Namespace {
    Namespace::new("check").expect("valid namespace")
}

/// Small, so every wait is one tick and the state stays bounded:
///
/// - No batching window (`window_us: 0`): a batch freezes as soon as nothing is in flight, and
///   ops that arrive while one is in flight still share the next batch (up to two ops).
/// - No op deadline: deadline `Unknown` acks only touch acks, and each one is a tick to a far
///   future time; with them the space grew thirtyfold. The simulator covers them.
/// - 1 us backoff, so a retry is one tick and the backoff state is tiny.
/// - A probe window of one: one tail Get at a time (out-of-order probe completion is covered
///   by core's recovery tests). A window of two put the CI run near 280 s.
fn owner_config() -> OwnerConfig {
    OwnerConfig {
        window_us: 0,
        max_batch_ops: 2,
        op_deadline_us: u64::MAX,
        probe_window: 1,
        backoff_initial_us: 1,
        backoff_max_us: 1,
        ..OwnerConfig::default()
    }
}

fn path(s: &str) -> Path {
    Path::new(s).expect("valid path")
}

/// Submission `i`. Every op writes `a`; ops after the first also require `a` absent, so their
/// outcome depends on the order they commit in. The last submission resubmits op 0.
fn submission(bounds: &Bounds, i: u8) -> Op {
    let n = if i == bounds.ops { 0 } else { i };
    let mut op_id = [0u8; 10];
    op_id[0] = n + 1;
    let mut requirements = BTreeMap::new();
    if n > 0 {
        requirements.insert(path("a"), Requirement::Absent);
    }
    let update = Update::Put {
        content: Bytes::from(vec![b'0' + n]),
        metadata: BTreeMap::new(),
    };
    Op {
        op_id: OpId::new(0, op_id),
        origin: "c".into(),
        requirements,
        updates: BTreeMap::from([(path("a"), update)]),
        reads: BTreeMap::new(),
    }
}

impl State {
    fn live(&self, slot: usize) -> Option<&Owner> {
        self.slots[slot]
            .owner
            .as_ref()
            .filter(|o| o.phase_name() != "closed")
    }

    /// The checkpoint numbers in storage, ascending.
    pub(crate) fn checkpoint_numbers(&self) -> Vec<u64> {
        let prefix = keys::ckpt_prefix(&namespace());
        self.storage
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
            .filter_map(|(k, _)| keys::parse_ckpt(k).map(|(s, _)| s.0))
            .collect()
    }

    /// The key of the checkpoint stored at segment `n`, if any.
    pub(crate) fn checkpoint_key(&self, n: u64) -> Option<Key> {
        let prefix = keys::ckpt_prefix(&namespace());
        self.storage
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
            .map(|(k, _)| k)
            .find(|k| keys::parse_ckpt(k).is_some_and(|(s, _)| s.0 == n))
            .cloned()
    }

    /// The checkpoint the compactor writes at `n`: the replay of `log/1..=n`, encoded. `None`
    /// if a slot is missing or the log does not replay (the compactor would wait or give up).
    /// Memoised per thread (see [`memo`]).
    pub(crate) fn checkpoint_at(&self, n: u64) -> Option<Bytes> {
        memo::checkpoint_of_log(self.log_prefix(n)?)
    }

    /// The bytes of `log/1..=n` in history, or `None` if a slot was never written. The
    /// compactor reads the true log: a real one follows from a checkpoint at or above any hole.
    fn log_prefix(&self, n: u64) -> Option<Vec<Bytes>> {
        let ns = namespace();
        (1..=n)
            .map(|slot| self.first_landed(&keys::log(&ns, SegNo(slot))).cloned())
            .collect()
    }

    /// The first object that landed at log key `key`, whether or not it is still stored.
    pub(crate) fn first_landed(&self, key: &Key) -> Option<&Bytes> {
        self.history.get(key).or_else(|| self.storage.get(key))
    }

    /// Every log key's first-landed object, in slot order: the log as it was written.
    pub(crate) fn history_log(&self) -> Vec<&Bytes> {
        let prefix = keys::log_prefix(&namespace());
        let stored = self
            .storage
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()));
        if self.history.is_empty() {
            return stored.map(|(_, b)| b).collect();
        }
        let mut log: BTreeMap<&Key, &Bytes> = stored.collect();
        log.extend(&self.history);
        log.into_values().collect()
    }

    /// The keys stored under `prefix`, ascending (a List).
    fn list(&self, prefix: &Key) -> Vec<Key> {
        self.storage
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// A put of `bytes` at `key` would refill a deleted log slot with something else.
    pub(crate) fn refills(&self, key: &Key, bytes: &Bytes) -> bool {
        !self.storage.contains_key(key) && self.differs_from_history(key, bytes)
    }

    /// `bytes` at log key `key` are not what first landed there, which was deleted since: a
    /// refill (or, absent from storage, would be one).
    pub(crate) fn differs_from_history(&self, key: &Key, bytes: &Bytes) -> bool {
        self.history.get(key).is_some_and(|h| h != bytes)
    }

    /// The segment of the last GC pass's floor, if a pass has planned deletes.
    pub(crate) fn gc_floor_segment(&self) -> Option<u64> {
        let bytes = self.gc_floor.as_ref()?;
        memo::checkpoint_facts(bytes).map(|f| f.segment.0)
    }

    /// The compactor's GC pass (see [`Action::PlanGc`]): the keys it would delete and the floor
    /// checkpoint's bytes, or `None` with fewer than `keep` eligible checkpoints (or, for a
    /// steady-state pass, no previous floor).
    ///
    /// The compactor knows the sha of every listed checkpoint (it wrote or loaded it; storage
    /// is honest to it), so a listed summary counts when it decodes, names its key's
    /// checkpoint and carries that sha. The floor's summary is the one the compactor builds from
    /// the checkpoint's bytes, as a compactor holds the summaries it wrote: byte for byte the
    /// stored one whenever the floor is summarised, which only `GcUsesUnsummarisedFloor`
    /// breaks.
    fn plan_gc(&self, keep: u32, sweep: bool) -> Option<(Vec<Key>, Bytes)> {
        let ns = namespace();
        let ckpts = self.list(&keys::ckpt_prefix(&ns));
        let sums = self.list(&keys::sum_prefix(&ns));
        let verified: Vec<CheckpointSummary> = sums
            .iter()
            .filter_map(|k| {
                let (s, q) = keys::parse_sum(k)?;
                let summary = decode_summary(self.storage.get(k)?).ok()?;
                let ckpt = self.storage.get(&keys::ckpt(&ns, s, q))?;
                let sha = memo::checkpoint_facts(ckpt)?.sha256;
                (summary.segment == s && summary.last_seq == q && summary.checkpoint_sha256 == sha)
                    .then_some(summary)
            })
            .collect();
        let (s, q) = choose_floor(keep, &eligible_newest_first(&ckpts, &verified))?;
        let floor_bytes = self.storage.get(&keys::ckpt(&ns, s, q))?.clone();
        let floor = memo::checkpoint_facts(&floor_bytes)?.summary_value;
        if !sweep {
            let prev = memo::checkpoint_facts(self.gc_floor.as_ref()?)?.summary_value;
            let plan = plan_range(
                &ns,
                prev.segment,
                &floor,
                &verified,
                &ckpts,
                &sums,
                Some(&prev),
            );
            return Some((plan.delete, floor_bytes));
        }
        let below = |base: Key| -> Vec<Key> {
            prefixes_at_or_below(&base, floor.segment)
                .iter()
                .flat_map(|p| self.list(p))
                .collect()
        };
        let listed_log = below(keys::log_prefix(&ns));
        let listed_blobs = below(keys::blob_prefix(&ns));
        let listed_trim = self.list(&keys::trim_prefix(&ns));
        let mut plan = plan_sweep(&ns, &floor, &listed_log, &listed_blobs, &listed_trim).delete;
        plan.extend(plan_range(&ns, floor.segment, &floor, &[], &ckpts, &sums, None).delete);
        Some((plan, floor_bytes))
    }

    /// Some summary of `ckpt/<n>` is stored.
    pub(crate) fn has_summary(&self, n: u64) -> bool {
        let prefix = keys::sum_prefix(&namespace());
        self.storage
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
            .any(|(k, _)| keys::parse_sum(k).is_some_and(|(s, _)| s.0 == n))
    }

    /// The summary key and bytes for the stored `ckpt/<n>`, as the compactor writes it.
    fn summary_of(&self, n: u64) -> Option<(Key, Bytes)> {
        let bytes = self.storage.get(&self.checkpoint_key(n)?)?;
        memo::checkpoint_facts(bytes).map(|f| f.summary)
    }

    /// Applies a create-only put.
    fn put(&mut self, key: &Key, bytes: &Bytes) -> PutOutcome {
        if self.storage.contains_key(key) {
            PutOutcome::AlreadyExists
        } else {
            self.storage.insert(key.clone(), bytes.clone());
            PutOutcome::Created
        }
    }

    /// The honest answer to `request`, applying its effect.
    fn answer(&mut self, request: &StorageRequest) -> StorageResponse {
        match request {
            StorageRequest::PutIfAbsent { key, bytes } => {
                StorageResponse::Put(Ok(self.put(key, bytes)))
            }
            StorageRequest::Get { key, range } => {
                let got = self.storage.get(key).map(|b| match range {
                    None => b.clone(),
                    Some(r) => {
                        let end = (r.end as usize).min(b.len());
                        b.slice((r.start as usize).min(end)..end)
                    }
                });
                StorageResponse::Get(Ok(got))
            }
            StorageRequest::Delete { key } => {
                self.storage.remove(key);
                StorageResponse::Delete(Ok(()))
            }
            StorageRequest::List { prefix } => StorageResponse::List(Ok(self
                .storage
                .keys()
                .filter(|k| k.as_str().starts_with(prefix.as_str()))
                .cloned()
                .collect())),
        }
    }

    /// Records the trim model's evidence from one answered request (`phase` and `epoch`: the
    /// owner's before the answer), for the reachability checks in [`crate::properties`].
    fn witness_evidence(
        &mut self,
        request: &StorageRequest,
        resp: &StorageResponse,
        phase: &str,
        epoch: Epoch,
    ) {
        match (request, resp) {
            // A recovering owner's read of a refilled slot whose junk is another epoch's.
            (StorageRequest::Get { key, .. }, StorageResponse::Get(Ok(Some(_))))
                if phase != "serving" =>
            {
                let junk = self
                    .storage
                    .get(key)
                    .filter(|b| self.differs_from_history(key, b))
                    .and_then(memo::segment);
                self.reached.junk_replayed |= junk.is_some_and(|j| j.header.epoch != epoch);
            }
            (
                StorageRequest::PutIfAbsent { key, .. },
                StorageResponse::Put(Ok(PutOutcome::AlreadyExists)),
            ) if phase == "serving" && is_log(key) => {
                let Some(slot) = keys::parse_number(key) else {
                    return;
                };
                let stored = self.storage.get(key);
                let kept = stored.is_some_and(|b| self.history.get(key).is_none_or(|h| h == b));
                let higher_start = stored
                    .and_then(memo::segment)
                    .is_some_and(|seg| seg.header.epoch > epoch && self.epoch_start(slot));
                let deleted_below = self
                    .ever_deleted
                    .iter()
                    .any(|k| is_log(k) && keys::parse_number(k).is_some_and(|d| d < slot));
                self.reached.stale_put_at_kept_fence |= kept && higher_start && deleted_below;
            }
            _ => {}
        }
    }

    /// The history segment at `slot` is the first of its epoch in history (a kept fence).
    pub(crate) fn epoch_start(&self, slot: u64) -> bool {
        let ns = namespace();
        let epoch_at = |n: u64| {
            self.first_landed(&keys::log(&ns, SegNo(n)))
                .and_then(memo::segment)
                .map(|s| s.header.epoch)
        };
        match (epoch_at(slot), slot.checked_sub(1).filter(|&p| p > 0)) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(e), Some(prev)) => epoch_at(prev) != Some(e),
        }
    }

    /// Feeds `input` to the slot's owner and drains its outputs.
    fn deliver(&mut self, slot: usize, input: Input) {
        let now = self.now;
        let Some(owner) = self.slots[slot].owner.as_mut() else {
            return;
        };
        owner.handle(input, now);
        let mut outputs = Vec::new();
        while let Some(out) = owner.poll() {
            outputs.push(out);
        }
        self.absorb_outputs(slot, outputs);
    }

    fn absorb_outputs(&mut self, slot: usize, outputs: Vec<Output>) {
        for out in outputs {
            let s = &mut self.slots[slot];
            match out {
                Output::Storage { req, request } => s.outstanding.push((req, request)),
                Output::Ack { tag, outcome } => s.acks.push(Ack {
                    op_id: OpId::new(0, tag_op_id(tag)),
                    outcome,
                    after_fenced: s.fenced,
                    on_junk_fence: s.on_junk_fence,
                }),
                Output::Closed { reason } => {
                    s.fenced |= reason == CloseReason::Fenced;
                    s.armed = None;
                }
                Output::WakeAt(t) => s.armed = Some(t),
                // Checkpoints come from the model's compactor actions, not from notices.
                Output::Notice(_) | Output::Committed { .. } => {}
            }
        }
        self.drop_ignored(slot);
    }

    /// Takes the requests the owner no longer awaits (an abandoned phase's, or all of them once
    /// it closes) off its list: answering them would change nothing but storage, so their puts
    /// become orphans, free to land later, and their reads are dropped.
    fn drop_ignored(&mut self, slot: usize) {
        let s = &mut self.slots[slot];
        let Some(owner) = s.owner.as_ref() else {
            return;
        };
        let (kept, ignored) = std::mem::take(&mut s.outstanding)
            .into_iter()
            .partition(|(req, _)| owner.awaits(*req));
        s.outstanding = kept;
        self.orphan(ignored);
    }

    /// Keeps the puts of a crashed or closed owner on the wire; its reads are dropped.
    fn orphan(&mut self, pending: Vec<(ReqId, StorageRequest)>) {
        for (_, request) in pending {
            if let StorageRequest::PutIfAbsent { key, bytes } = request {
                self.orphans.push((key, bytes));
            }
        }
        self.normalise_orphans();
    }

    /// Sorted, and without puts whose key exists (landing them would change nothing), so
    /// states that differ only there are one state. With log retention on, a log key may be
    /// deleted later and a put landing then refills it, so orphaned log puts stay.
    fn normalise_orphans(&mut self) {
        let storage = &self.storage;
        let retention = self.retention;
        self.orphans
            .retain(|(k, _)| !storage.contains_key(k) || (retention && is_log(k)));
        self.orphans.sort();
    }
}

thread_local! {
    static LOG_PREFIX: Key = keys::log_prefix(&namespace());
}

/// `key` is a `log/` key of the model's namespace.
pub(crate) fn is_log(key: &Key) -> bool {
    LOG_PREFIX.with(|p| key.as_str().starts_with(p.as_str()))
}

/// The op id an ack is for, read back from its tag (see [`tag_for`]), so acks record op ids
/// and the properties need nothing but the state.
fn tag_op_id(tag: ClientTag) -> [u8; 10] {
    let mut id = [0u8; 10];
    id[0] = (tag.0 >> 8) as u8;
    id
}

/// Submission `i`'s tag: its op id's first random byte (`n + 1` for op `n`; the rest is zero) in
/// bits 8-15, and `i` in bits 0-7, so every submission has its own tag.
fn tag_for(bounds: &Bounds, i: u8) -> ClientTag {
    let op = submission(bounds, i);
    ClientTag((u64::from(op.op_id.0[6]) << 8) | u64::from(i))
}

impl OwnerModel {
    /// A fresh owner for `slot`; `start` numbers the starts so instance ids never repeat.
    fn start(state: &mut State, slot: usize, start: u8) {
        let mut id = [0u8; 16];
        id[0] = slot as u8 + 1;
        id[1] = start;
        let (owner, initial) = Owner::new(owner_config(), namespace(), InstanceId(id), state.now);
        let s = &mut state.slots[slot];
        s.owner = Some(owner);
        s.fenced = false;
        s.armed = None;
        s.on_junk_fence = false;
        state.absorb_outputs(slot, initial);
    }

    fn respond(&self, state: &mut State, slot: usize, req: ReqId, kind: RespondKind) -> Option<()> {
        let s = &mut state.slots[slot];
        let at = s.outstanding.iter().position(|(r, _)| *r == req)?;
        let (_, request) = s.outstanding.remove(at);
        let (phase_before, epoch) = s
            .owner
            .as_ref()
            .map_or(("none", Epoch(0)), |o| (o.phase_name(), o.epoch()));
        let refill = match (&request, kind) {
            (
                StorageRequest::PutIfAbsent { key, bytes },
                RespondKind::Normal | RespondKind::LandedAmbiguous,
            ) => state.refills(key, bytes),
            _ => false,
        };
        let err = |e: StorageError| match &request {
            StorageRequest::PutIfAbsent { .. } => StorageResponse::Put(Err(e)),
            StorageRequest::Get { .. } => StorageResponse::Get(Err(e)),
            StorageRequest::List { .. } => StorageResponse::List(Err(e)),
            StorageRequest::Delete { .. } => StorageResponse::Delete(Err(e)),
        };
        let resp = match kind {
            RespondKind::Normal => state.answer(&request),
            RespondKind::LandedAmbiguous => {
                let StorageRequest::PutIfAbsent { key, bytes } = &request else {
                    return None;
                };
                state.put(key, bytes);
                err(StorageError::Ambiguous)
            }
            RespondKind::NotLandedAmbiguous => err(StorageError::Ambiguous),
            RespondKind::Transient => err(StorageError::Transient),
        };
        if kind != RespondKind::Normal {
            state.faults += 1;
        }
        if self.bounds.keep.is_some() {
            state.witness_evidence(&request, &resp, phase_before, epoch);
        }
        // Before delivering, so an ack this very input releases counts as on the junk fence.
        state.slots[slot].on_junk_fence |= refill;
        // A checkpoint Get answered with bytes: did recovery start from it?
        let ckpt = match (&request, &resp) {
            (StorageRequest::Get { key, .. }, StorageResponse::Get(Ok(Some(_)))) => {
                let prefix = keys::ckpt_prefix(&namespace());
                key.as_str()
                    .starts_with(prefix.as_str())
                    .then(|| keys::parse_ckpt(key).map(|(s, _)| s.0))
                    .flatten()
            }
            _ => None,
        };
        state.deliver(slot, Input::Storage { req, resp });
        let phase_after = state.slots[slot].owner.as_ref().map(|o| o.phase_name());
        if phase_after == Some("load_checkpoint") {
            state.slots[slot].on_junk_fence = false;
            if self.bounds.keep.is_some() {
                state.reached.fence_witness |= phase_before == "check_fence";
                state.reached.break_witness |= phase_before == "check_trim";
            }
        }
        // `start_probe` from the checkpoint: past loading, its index ends at `ckpt/<n>`.
        let loaded = ckpt.zip(state.live(slot)).is_some_and(|(n, owner)| {
            owner.phase_name() != "load_checkpoint" && owner.index().last_segment().0 == n
        });
        state.ckpt_loaded |= loaded;
        Some(())
    }
}

impl Model for OwnerModel {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let mut state = State {
            slots: (0..self.bounds.owners)
                .map(|_| Slot {
                    owner: None,
                    acks: Vec::new(),
                    fenced: false,
                    armed: None,
                    outstanding: Vec::new(),
                    on_junk_fence: false,
                })
                .collect(),
            storage: BTreeMap::new(),
            orphans: Vec::new(),
            now: Instant(0),
            submitted: 0,
            crashes: 0,
            faults: 0,
            orphan_landed: false,
            checkpoints: 0,
            newest_ckpt: 0,
            thinned: false,
            ckpt_loaded: false,
            retention: self.bounds.keep.is_some(),
            history: BTreeMap::new(),
            ever_deleted: BTreeSet::new(),
            pending_deletes: BTreeSet::new(),
            gc_floor: None,
            reached: Reached::default(),
        };
        for slot in 0..state.slots.len() {
            Self::start(&mut state, slot, 0);
        }
        vec![state]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        let b = &self.bounds;
        let can_fault = state.faults < b.faults;
        for (i, s) in state.slots.iter().enumerate() {
            let owner = i as u8;
            // Closed owners too: they ack `NotCommitted` at once, which shows a fenced owner
            // never acks `Committed` afterwards.
            if s.owner.is_some() {
                for op in 0..b.submissions() {
                    if state.submitted & (1 << op) == 0 {
                        actions.push(Action::Submit { owner, op });
                    }
                }
            }
            for (req, request) in &s.outstanding {
                let req = *req;
                actions.push(Action::Respond {
                    owner,
                    req,
                    kind: RespondKind::Normal,
                });
                if !can_fault {
                    continue;
                }
                if let StorageRequest::PutIfAbsent { key, .. } = request {
                    // On an existing key, landing changes nothing: one ambiguous answer.
                    if !state.storage.contains_key(key) {
                        actions.push(Action::Respond {
                            owner,
                            req,
                            kind: RespondKind::LandedAmbiguous,
                        });
                    }
                    actions.push(Action::Respond {
                        owner,
                        req,
                        kind: RespondKind::NotLandedAmbiguous,
                    });
                }
                actions.push(Action::Respond {
                    owner,
                    req,
                    kind: RespondKind::Transient,
                });
            }
            if s.armed.is_some() {
                actions.push(Action::Tick { owner });
            }
            // Only live owners crash: a closed one already does nothing, and spending the
            // crash budget on it would only grow the space.
            if s.owner.is_none() {
                actions.push(Action::Start { owner });
            } else if state.live(i).is_some() && state.crashes < b.crashes {
                actions.push(Action::Crash { owner });
            }
        }
        // Only onto an absent key: with log retention an orphan stays while its key exists,
        // and lands once a delete has freed it.
        actions.extend(
            (0..state.orphans.len())
                .filter(|&put| !state.storage.contains_key(&state.orphans[put].0))
                .map(|put| Action::Land { put }),
        );
        // Offered on cheap key checks; `next_state` replays and drops the action (`None`) if
        // the log does not replay or the checkpoint does not decode.
        if state.checkpoints < b.checkpoints {
            let ns = namespace();
            let stored = state.checkpoint_numbers();
            // With log retention, the compactor lists `ckpt/` first and writes only above the
            // newest (core's `CompactorSkipsListBeforeCheckpoint` guards that), so it never
            // writes behind a floor.
            let above = match b.keep {
                Some(_) => stored.last().copied().unwrap_or(0),
                None => 0,
            };
            for n in above + 1..=b.slots {
                if state.first_landed(&keys::log(&ns, SegNo(n))).is_none() {
                    break;
                }
                if !stored.contains(&n) {
                    actions.push(Action::WriteCheckpoint(n));
                }
            }
        }
        let have = state.checkpoint_numbers();
        for &n in &have {
            if !state.has_summary(n) {
                actions.push(Action::WriteSummary(n));
            }
        }
        if b.keep.is_none() && have.len() > 1 {
            actions.push(Action::Thin);
        }
        if b.keep.is_some() {
            // One pass at a time: the next plans once every delete of the last has landed.
            // `next_state` plans, and drops the action if it plans no delete.
            if !have.is_empty() && state.pending_deletes.is_empty() {
                actions.push(Action::PlanGc { sweep: true });
                if state.gc_floor.is_some() {
                    actions.push(Action::PlanGc { sweep: false });
                }
            }
            // A delete of an absent key would change nothing.
            actions.extend(
                state
                    .pending_deletes
                    .iter()
                    .filter(|k| state.storage.contains_key(*k))
                    .map(|k| Action::Delete(k.clone())),
            );
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Submit { owner, op } => {
                state.submitted |= 1 << op;
                let tag = tag_for(&self.bounds, op);
                let op = submission(&self.bounds, op);
                state.deliver(owner as usize, Input::Submit { op, tag });
            }
            Action::Respond { owner, req, kind } => {
                self.respond(&mut state, owner as usize, req, kind)?;
            }
            Action::Tick { owner } => {
                let s = &mut state.slots[owner as usize];
                let at = s.armed.take()?;
                state.now = state.now.max(at);
                state.deliver(owner as usize, Input::Tick);
            }
            Action::Crash { owner } => {
                let s = &mut state.slots[owner as usize];
                s.owner.take()?;
                s.armed = None;
                s.fenced = false;
                s.on_junk_fence = false;
                let pending = std::mem::take(&mut s.outstanding);
                state.crashes += 1;
                state.orphan(pending);
            }
            Action::Start { owner } => {
                let start = state.crashes;
                Self::start(&mut state, owner as usize, start);
            }
            Action::Land { put } => {
                let (key, bytes) = state.orphans.remove(put);
                if state.put(&key, &bytes) != PutOutcome::Created {
                    return None;
                }
                state.orphan_landed = true;
            }
            Action::WriteCheckpoint(n) => {
                let bytes = state.checkpoint_at(n)?;
                let key = memo::checkpoint_facts(&bytes)?.key;
                if state.put(&key, &bytes) != PutOutcome::Created {
                    return None;
                }
                state.checkpoints += 1;
                state.newest_ckpt = state.newest_ckpt.max(n);
            }
            Action::WriteSummary(n) => {
                let (key, bytes) = state.summary_of(n)?;
                if state.put(&key, &bytes) != PutOutcome::Created {
                    return None;
                }
            }
            Action::Thin => {
                let have = state.checkpoint_numbers();
                let (_, older) = have.split_last()?;
                for &n in older {
                    if let Some(key) = state.checkpoint_key(n) {
                        state.storage.remove(&key);
                    }
                    state
                        .storage
                        .retain(|k, _| keys::parse_sum(k).is_none_or(|(s, _)| s.0 != n));
                }
                state.thinned = true;
            }
            Action::PlanGc { sweep } => {
                let (plan, floor) = state.plan_gc(self.bounds.keep?, sweep)?;
                // Only keys stored now: a range pass plans by number, and deleting an absent
                // key changes nothing (a later refill there is swept by a later pass).
                let plan: BTreeSet<Key> = plan
                    .into_iter()
                    .filter(|k| state.storage.contains_key(k))
                    .collect();
                if plan.is_empty() {
                    return None;
                }
                state.pending_deletes = plan;
                state.gc_floor = Some(floor);
            }
            Action::Delete(key) => {
                state.pending_deletes.remove(&key);
                let gone = state.storage.remove(&key)?;
                // The first delete at a key removes its first object; later ones, refills.
                if is_log(&key) {
                    state.history.entry(key.clone()).or_insert(gone);
                }
                state.thinned |= keys::parse_ckpt(&key).is_some();
                state.ever_deleted.insert(key);
            }
        }
        state.normalise_orphans();
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        properties(&self.bounds)
    }

    fn within_boundary(&self, state: &State) -> bool {
        let b = &self.bounds;
        let beyond = keys::log(&namespace(), cambiumdb_core::types::SegNo(b.slots + 1));
        let log = keys::log_prefix(&namespace());
        let in_log = state
            .storage
            .range(beyond..)
            .next()
            .is_none_or(|(k, _)| !k.as_str().starts_with(log.as_str()));
        in_log && state.crashes <= b.crashes && state.faults <= b.faults
    }
}
