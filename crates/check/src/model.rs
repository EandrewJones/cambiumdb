//! The Stateright model: real [`Owner`]s against a create-only store, with every interleaving
//! of submissions, storage answers (honest or faulty), timer wakes, crashes and restarts.
//!
//! The owner is the real one from `cambiumdb-core`, driven exactly as the simulator drives it:
//! each input is followed by draining `poll()`. The model only plays the world around it.
//! Storage is a map with create-only puts. A request is answered when the checker chooses,
//! in any order, so latency and reordering are covered by interleaving. A crashed or closed
//! owner's puts stay on the wire and may still land later (`Land`); its reads are dropped.
use crate::memo;
use crate::properties::properties;
use bytes::Bytes;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Input, Output, Owner, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{
    ClientTag, InstanceId, Instant, Namespace, Op, OpId, Outcome, OwnerConfig, Path, ReqId,
    Requirement, SegNo, Update,
};
use stateright::{Model, Property};
use std::collections::BTreeMap;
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
    Thin,
}

/// One ack, as the client saw it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ack {
    pub op_id: OpId,
    pub outcome: Outcome,
    /// The owner had already emitted `Closed(Fenced)` when it sent this ack.
    pub after_fenced: bool,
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
    /// Thinning deleted a checkpoint (evidence for a reachability check).
    pub thinned: bool,
    /// An owner's recovery started from a stored checkpoint (evidence for a reachability
    /// check).
    pub ckpt_loaded: bool,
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

    /// The bytes of `log/1..=n`, or `None` if a slot is missing.
    fn log_prefix(&self, n: u64) -> Option<Vec<Bytes>> {
        let ns = namespace();
        (1..=n)
            .map(|slot| self.storage.get(&keys::log(&ns, SegNo(slot))).cloned())
            .collect()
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
    /// states that differ only there are one state.
    fn normalise_orphans(&mut self) {
        let storage = &self.storage;
        self.orphans.retain(|(k, _)| !storage.contains_key(k));
        self.orphans.sort();
    }
}

/// The op id an ack is for, read back from its tag (see [`tag_for`]), so acks record op ids
/// and the properties need nothing but the state.
fn tag_op_id(tag: ClientTag) -> [u8; 10] {
    let mut id = [0u8; 10];
    id[0] = (tag.0 >> 8) as u8;
    id
}

/// Submission `i`'s tag: its op id's first random byte (`n + 1` for op `n`; the rest is zero) in bits
/// 8-15, and `i` in bits 0-7, so every submission has its own tag.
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
        state.absorb_outputs(slot, initial);
    }

    fn respond(state: &mut State, slot: usize, req: ReqId, kind: RespondKind) -> Option<()> {
        let s = &mut state.slots[slot];
        let at = s.outstanding.iter().position(|(r, _)| *r == req)?;
        let (_, request) = s.outstanding.remove(at);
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
        actions.extend((0..state.orphans.len()).map(|put| Action::Land { put }));
        // Offered on cheap key checks; `next_state` replays and drops the action (`None`) if
        // the log does not replay or the checkpoint does not decode.
        if state.checkpoints < b.checkpoints {
            let ns = namespace();
            let stored = state.checkpoint_numbers();
            for n in 1..=b.slots {
                if !state.storage.contains_key(&keys::log(&ns, SegNo(n))) {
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
        if have.len() > 1 {
            actions.push(Action::Thin);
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
                Self::respond(&mut state, owner as usize, req, kind)?;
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
                state.put(&key, &bytes);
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
        }
        state.normalise_orphans();
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        properties()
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
