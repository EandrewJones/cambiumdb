//! The compactor: a sans-IO state machine, one per namespace, that follows the log, builds
//! the index and writes verified checkpoints and their summaries from it (compaction-retention
//! spec sections 2.1 and 2.3). From PR 2 it is the only writer of checkpoints and the only
//! actor that deletes anything.
//!
//! Like the owner it never performs I/O or reads a clock: it emits `Storage` requests tagged
//! with fresh `ReqId`s, and `WakeAt` for its timers.
//!
//! - **Following.** Each `Committed` notice moves the known tail on and counts toward the
//!   checkpoint trigger (`trigger_state`). With a resident index the segment is also applied:
//!   from the notice's bytes after the CRC and hash-chain checks, or from a Get of its slot
//!   when the notice has none. Without one, notices are only counted: no Gets, no decoding.
//! - **Fallback poll.** While idle, if no notice arrives for `fallback_poll_us`, it Gets
//!   `log/<known tail + 1>` and goes on while slots exist, counting them (and applying them to
//!   a resident index). This covers lost notices; it is liveness only.
//! - **Building** happens only between `Grant` and `Released`. Without a resident index: List
//!   `ckpt/`, Get the newest checkpoint that is not bad (falling back like recovery, with
//!   `Notice::CheckpointSkipped`), then read and apply the tail through a `TailReader`. With
//!   one: read only what is outstanding, if anything. The index built is then resident, and
//!   `Released` reports its estimated size; the pool sends `Evict` to drop it.
//! - **Asking for a grant.** Whenever the checkpoint trigger (`checkpoint_due`) is due while
//!   idle, and the tail reaches past every checkpoint known to exist, it emits `WantGrant`.
//! - **Writing** (module `write`) follows a build that finds the trigger due: encode, verify
//!   the encoding, List `ckpt/` (reload instead if one at or above ours exists), put, read
//!   back, put the summary, thin (log retention off only), then `Released`.
//! - **Garbage collection** (module `gc`) follows a finished write when `log_retention` is
//!   set: choose a summary-witnessed floor, confirm its trim marker, and delete what is below
//!   it.
//! - **Errors.** Storage errors retry with backoff; `Permanent` closes the compactor, handing
//!   back a held grant first. An encoding that does not decode to itself closes it `Corrupt`.
//!   A segment that fails its checks, or a slot a notice named that turns out empty, emits
//!   `Notice::CompactorReloaded` and drops the index.
mod gc;
mod state;
mod write;

use crate::backoff::Backoff;
use crate::checkpoint_policy::{checkpoint_due, CheckpointPolicy, TriggerState};
use crate::coverage::{CompactorTransition::*, Coverage};
use crate::encoding::{classify_checkpoint, decode_segment_at, segment_hash};
use crate::index::Index;
use crate::keys;
use crate::owner::{CloseReason, Notice, SkipKind, StateMachine};
use crate::retention::LogRetention;
use crate::storage::{StorageError, StorageRequest, StorageResponse};
use crate::tail::TailReader;
use crate::types::*;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use state::{Ahead, Build, LoadState, Phase, Purpose, Tail, Timer};
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactorInput {
    /// From the owner: slot `segment` landed. `bytes` when owner and compactor share a process.
    Committed {
        segment: SegNo,
        bytes: Option<Bytes>,
    },
    /// From the pool: you may build and encode now.
    Grant,
    /// From the pool: drop your resident index (LRU eviction).
    Evict,
    Tick,
    Storage {
        req: ReqId,
        resp: StorageResponse,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CompactorOutput {
    Storage {
        req: ReqId,
        request: StorageRequest,
    },
    WakeAt(Instant),
    Notice(Notice),
    /// A checkpoint is due and needs a worker.
    WantGrant,
    /// The granted work is done; `resident_bytes` is the index kept (0 if none).
    Released {
        resident_bytes: u64,
    },
    Closed {
        reason: CloseReason,
    },
}

/// The compactor's knobs. Safety depends on none of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompactorConfig {
    /// When to write a checkpoint and how many to keep: see [`CheckpointPolicy`].
    pub checkpoint: CheckpointPolicy,
    /// With no notice for this long, poll the log past the known tail.
    ///
    /// Unit: microseconds. Default: 300,000,000 (5 min). Safe range: 60 s to 1 h.
    ///
    /// Trades: idle GETs against checkpoint staleness if notices fail.
    pub fallback_poll_us: u64,
    /// How many tail slots a build reads at once, and how many checkpoint deletes a thinning
    /// pass issues at once.
    ///
    /// Unit: segments. Default: 32. Safe range: 32 to 256.
    ///
    /// Trades: build latency against memory.
    pub probe_window: u32,
    /// The most bytes of read-ahead tail segments a build holds; also the most notice bytes
    /// held for slots past the resident index's next one.
    ///
    /// Unit: bytes. Default: 64 MiB. Safe range: 32 MiB to 256 MiB.
    ///
    /// Trades: build latency against memory.
    pub probe_bytes: u64,
    /// The first retry delay after a failed request; it doubles on each retry.
    ///
    /// Unit: microseconds. Default: 10,000.
    pub backoff_initial_us: u64,
    /// The longest retry delay.
    ///
    /// Unit: microseconds. Default: 1,000,000.
    pub backoff_max_us: u64,
    /// Log retention: delete history below a summary-witnessed floor, keeping at least
    /// `keep_checkpoints` eligible checkpoints (spec section 3.1). `None` deletes no log
    /// segment and no blob; only thinning deletes checkpoints.
    ///
    /// **Fixed at the namespace's creation** (spec section 3.6.11): whether it is on is
    /// recorded at a namespace's first open, and an open (so a compactor) with it the other
    /// way fails `InvalidConfig`. `keep_checkpoints` may differ between engines; the smallest
    /// decides how much history is kept. Switching a namespace on or off is not supported
    /// yet (a migration is a follow-up).
    ///
    /// Default: `None`. Safe range: `keep_checkpoints` 2 to 10; 0 is rejected by
    /// [`CompactorConfig::validate`].
    ///
    /// Trades: history horizon against log storage.
    pub log_retention: Option<LogRetention>,
    /// With log retention on, every this many GC passes (and on the first pass after the
    /// compactor starts) GC lists `log/` and `blob/` below the floor and sweeps strays; the
    /// passes between delete by number and need no `log/` List. 0 counts as 1.
    ///
    /// Unit: passes. Default: 100. Safe range: 10 to 1,000.
    ///
    /// Trades: stray lifetime against LIST cost.
    pub gc_sweep_every: u32,
}

/// Why a [`CompactorConfig`] was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidConfig(pub String);

impl std::fmt::Display for InvalidConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl CompactorConfig {
    /// Rejects settings that have no sensible meaning: `log_retention` keeping 0 checkpoints
    /// (the floor is the oldest of the newest `keep_checkpoints`, so at least one is kept;
    /// asking for none is a mistake, not a request for the most aggressive retention).
    pub fn validate(&self) -> Result<(), InvalidConfig> {
        if self.log_retention.is_some_and(|r| r.keep_checkpoints == 0) {
            return Err(InvalidConfig(
                "log_retention.keep_checkpoints must be at least 1".into(),
            ));
        }
        Ok(())
    }
}

impl Default for CompactorConfig {
    fn default() -> Self {
        CompactorConfig {
            checkpoint: CheckpointPolicy::default(),
            fallback_poll_us: 300_000_000,
            probe_window: 32,
            probe_bytes: 64 << 20,
            backoff_initial_us: 10_000,
            backoff_max_us: 1_000_000,
            log_retention: None,
            gc_sweep_every: 100,
        }
    }
}

/// What the namespace's owner learnt in recovery, so a compactor started beside it begins
/// counting from there ([`Compactor::new_seeded`]) instead of building at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompactorSeed {
    /// The checkpoint recovery loaded (`SegNo(0)` for none).
    pub checkpoint: SegNo,
    /// C: its encoded size (0 for none).
    pub checkpoint_bytes: u64,
    /// The newest checkpoint recovery listed, loaded or not (it may have been bad).
    pub newest_listed: SegNo,
    /// The highest slot known to have landed: the owner's last segment.
    pub head: SegNo,
    /// Encoded bytes of the slots after `checkpoint` that recovery read. A lower bound: an
    /// undercount only delays a checkpoint.
    pub tail_bytes: u64,
    /// Whether the namespace runs log retention, as the owner's open checked it against the
    /// namespace's record (spec section 3.6.11). A compactor whose config differs closes at
    /// once.
    pub log_retention: bool,
}

/// Estimated memory of a resident index, measured (cost model section 5): per path and per
/// remembered op id.
const BYTES_PER_PATH: u64 = 207;
const BYTES_PER_OUTCOME: u64 = 78;

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Compactor {
    config: CompactorConfig,
    ns: Namespace,
    phase: Phase,
    now: Instant,
    /// The index kept between grants, until `Evict`. A build holds its index in the phase.
    index: Option<Index>,
    /// Notice bytes for slots above the resident index's next one, waiting for it.
    ahead: Ahead,
    tail: Tail,
    /// The highest checkpoint segment known to exist (listed, loaded or written; 0 for none).
    /// No checkpoint is written at or below it, nor a grant asked for until the tail passes it.
    newest_checkpoint: u64,
    /// Checkpoints this compactor wrote (or found present), read back and summarised itself:
    /// segment to the summary's `last_seq` and the checkpoint's sha256, which the summary
    /// carries. Only these are eligible for thinning's `keep_checkpoints` (see `write`).
    summarised: BTreeMap<SegNo, (Seq, [u8; 32])>,
    /// With log retention on: the sha256 of each checkpoint's bytes as this compactor knows
    /// them, from writing and reading it back or from loading it. GC's eligibility compares
    /// summaries with these (module `gc`).
    known_sha: BTreeMap<(SegNo, Seq), [u8; 32]>,
    /// With log retention on: the summaries GC holds, its own and those it read.
    summaries: BTreeMap<(SegNo, Seq), CheckpointSummary>,
    /// The floor of the last GC pass carried out; `None` until one is, so the first pass
    /// after a start is a sweep.
    prev_floor: Option<CheckpointSummary>,
    /// GC passes that found a floor, for `gc_sweep_every`.
    gc_passes: u64,
    /// With log retention on: slot sizes seen (notices and Gets), for `GcPass::pinned_bytes`.
    seg_sizes: BTreeMap<SegNo, u64>,
    /// When the fallback poll is due; `None` unless idle with no poll running.
    poll_due: Option<Instant>,
    outbox: VecDeque<CompactorOutput>,
    next_req: u64,
    /// Outstanding requests, with the request itself for retries.
    pending: BTreeMap<ReqId, (Purpose, StorageRequest)>,
    timers: Vec<Timer>,
    /// The last `WakeAt` emitted and not yet delivered as a `Tick`.
    armed: Option<Instant>,
    /// Reset on progress: entering a phase, or a slot applied.
    backoff: Backoff,
    coverage: Coverage,
}

impl Compactor {
    /// Creates a compactor and asks for its first grant, so the first build learns C and the
    /// tail. `namespace_log_retention` is whether the namespace runs log retention, as its
    /// owner's open checked it: a config that differs closes the compactor at once, as in
    /// [`Compactor::new_seeded`].
    pub fn new(
        config: CompactorConfig,
        ns: Namespace,
        now: Instant,
        namespace_log_retention: bool,
    ) -> (Compactor, Vec<CompactorOutput>) {
        let mut c = Compactor::blank(config, ns, now, Phase::Waiting);
        if let Some(initial) = c.refuse_other_setting(namespace_log_retention) {
            return (c, initial);
        }
        c.coverage.record_compactor(C1);
        (c, vec![CompactorOutput::WantGrant])
    }

    /// Creates a compactor that starts idle from `seed`, what the owner's recovery found: it
    /// counts the tail since the loaded checkpoint and asks for a grant only when the trigger
    /// is due (at once if it already is). Its first build loads from storage as usual.
    ///
    /// A `config.log_retention` on where the seed says the namespace runs it off, or the reverse
    /// (the owner's open checked the seed), closes it at once with `CloseReason::InvalidConfig`,
    /// before any request: every deleter on a namespace runs the namespace's setting (spec
    /// section 3.6.11).
    pub fn new_seeded(
        config: CompactorConfig,
        ns: Namespace,
        now: Instant,
        seed: CompactorSeed,
    ) -> (Compactor, Vec<CompactorOutput>) {
        let mut c = Compactor::blank(config, ns, now, Phase::Idle);
        if let Some(initial) = c.refuse_other_setting(seed.log_retention) {
            return (c, initial);
        }
        c.tail.reset(seed.checkpoint.0, seed.checkpoint_bytes);
        c.tail.landed(seed.head.0, Some(seed.tail_bytes));
        c.newest_checkpoint = seed.checkpoint.0.max(seed.newest_listed.0);
        c.restart_poll_timer();
        c.maybe_want_grant();
        c.arm();
        let initial = c.outbox.drain(..).collect();
        (c, initial)
    }

    /// For a new compactor whose config runs log retention the other way than the namespace:
    /// closes it at once and returns its outputs.
    fn refuse_other_setting(
        &mut self,
        namespace_log_retention: bool,
    ) -> Option<Vec<CompactorOutput>> {
        if self.config.log_retention.is_some() == namespace_log_retention {
            return None;
        }
        self.close(CloseReason::InvalidConfig(format!(
            "the compactor runs log_retention {:?}; the namespace was created with log \
             retention {}",
            self.config.log_retention,
            if namespace_log_retention { "on" } else { "off" }
        )));
        Some(self.outbox.drain(..).collect())
    }

    fn blank(config: CompactorConfig, ns: Namespace, now: Instant, phase: Phase) -> Compactor {
        Compactor {
            config,
            ns,
            phase,
            now,
            index: None,
            ahead: Ahead::default(),
            tail: Tail::default(),
            newest_checkpoint: 0,
            summarised: BTreeMap::new(),
            known_sha: BTreeMap::new(),
            summaries: BTreeMap::new(),
            prev_floor: None,
            gc_passes: 0,
            seg_sizes: BTreeMap::new(),
            poll_due: None,
            outbox: VecDeque::new(),
            next_req: 0,
            pending: BTreeMap::new(),
            timers: Vec::new(),
            armed: None,
            backoff: Backoff::new(),
            coverage: Coverage::default(),
        }
    }

    /// The estimated memory kept between grants: the resident index (207 B per path plus 78 B
    /// per remembered op id; 0 without one) and the notice bytes held for it.
    pub fn resident_bytes(&self) -> u64 {
        let index = self.index.as_ref().map_or(0, |i| {
            BYTES_PER_PATH * i.path_count() as u64 + BYTES_PER_OUTCOME * i.outcomes().len() as u64
        });
        index + self.ahead.bytes()
    }

    /// `idle`, `waiting`, `load`, `follow`, `write`, `gc` or `closed`.
    pub fn phase_name(&self) -> &'static str {
        self.phase.name()
    }

    /// The floor of the GC pass in progress, once it has chosen one; `None` otherwise. A pass
    /// that ends reports its floor in `Notice::GcPass`; this is how a checker learns the floor
    /// of one cut short by a crash.
    pub fn gc_floor(&self) -> Option<SegNo> {
        match &self.phase {
            Phase::Gc(g) => g.floor.as_ref().map(|f| f.segment),
            _ => None,
        }
    }

    /// What this compactor reached so far; empty unless the `coverage` feature is on.
    pub fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    /// The resident index, if any.
    pub fn index(&self) -> Option<&Index> {
        self.index.as_ref()
    }

    /// The highest log slot this compactor knows to have landed (from notices, polls and
    /// builds); 0 before it knows of any.
    pub fn known_tail(&self) -> SegNo {
        SegNo(self.tail.last())
    }

    /// The tail past the last checkpoint loaded, as the checkpoint trigger sees it.
    pub fn trigger_state(&self) -> TriggerState {
        self.tail.trigger()
    }

    // ---- plumbing -----------------------------------------------------------------------

    fn send(&mut self, purpose: Purpose, request: StorageRequest) {
        let req = ReqId(self.next_req);
        self.next_req += 1;
        self.pending.insert(req, (purpose, request.clone()));
        self.outbox
            .push_back(CompactorOutput::Storage { req, request });
    }

    fn get(&mut self, purpose: Purpose, key: crate::storage::Key) {
        self.send(purpose, StorageRequest::Get { key, range: None });
    }

    fn send_later(&mut self, purpose: Purpose, request: StorageRequest) {
        let delay = self
            .backoff
            .next(self.config.backoff_initial_us, self.config.backoff_max_us);
        self.timers.push(Timer {
            due: Instant(self.now.0.saturating_add(delay)),
            purpose,
            request,
        });
    }

    fn fire_timers(&mut self) {
        let now = self.now;
        let (due, later): (Vec<Timer>, Vec<Timer>) = std::mem::take(&mut self.timers)
            .into_iter()
            .partition(|t| t.due <= now);
        self.timers = later;
        for t in due {
            self.send(t.purpose, t.request);
        }
    }

    /// Emits `WakeAt` for the earliest timer when it differs from the one already armed.
    fn arm(&mut self) {
        let Some(earliest) = self.timers.iter().map(|t| t.due).chain(self.poll_due).min() else {
            return;
        };
        if self.armed != Some(earliest) {
            self.armed = Some(earliest);
            self.outbox.push_back(CompactorOutput::WakeAt(earliest));
        }
    }

    /// Whether a request for `purpose` is outstanding or waiting on a retry timer.
    fn in_flight(&self, purpose: Purpose) -> bool {
        self.pending.values().any(|(p, _)| *p == purpose)
            || self.timers.iter().any(|t| t.purpose == purpose)
    }

    /// Switches phase, abandoning the previous phase's requests and timers, and the poll.
    fn enter(&mut self, phase: Phase) {
        self.pending.clear();
        self.timers.clear();
        self.backoff.reset();
        self.poll_due = None;
        self.phase = phase;
    }

    /// Idle, with the fallback poll a full period away.
    fn enter_idle(&mut self) {
        self.enter(Phase::Idle);
        self.restart_poll_timer();
    }

    fn restart_poll_timer(&mut self) {
        self.poll_due = Some(Instant(
            self.now.0.saturating_add(self.config.fallback_poll_us),
        ));
    }

    fn release(&mut self) {
        let resident_bytes = self.resident_bytes();
        self.outbox
            .push_back(CompactorOutput::Released { resident_bytes });
    }

    /// Terminal. A held grant is handed back first.
    fn close(&mut self, reason: CloseReason) {
        if matches!(self.phase, Phase::Closed) {
            return;
        }
        self.coverage.record_compactor(C11);
        let held = self.phase.building();
        self.drop_index();
        if held {
            self.release();
        }
        self.enter(Phase::Closed);
        self.outbox.push_back(CompactorOutput::Closed { reason });
    }

    /// `Transient` and `Ambiguous` retry the same request after backoff, `Permanent` closes.
    /// `None` means the caller should stop.
    fn take_read<T>(
        &mut self,
        purpose: Purpose,
        request: StorageRequest,
        result: Result<T, StorageError>,
    ) -> Option<T> {
        match result {
            Ok(v) => Some(v),
            Err(StorageError::Transient | StorageError::Ambiguous) => {
                self.send_later(purpose, request);
                None
            }
            Err(StorageError::Permanent(m)) => {
                self.close(CloseReason::StoragePermanent(m));
                None
            }
        }
    }

    // ---- following ----------------------------------------------------------------------

    fn on_committed(&mut self, segment: SegNo, bytes: Option<Bytes>) {
        self.tail
            .landed(segment.0, bytes.as_ref().map(|b| b.len() as u64));
        if let Some(b) = &bytes {
            self.note_size(segment.0, b.len() as u64);
        }
        if self.poll_due.is_some() {
            self.restart_poll_timer();
        }
        if let Some(b) = bytes {
            self.offer(segment.0, b);
        }
        self.follow_resident();
    }

    /// Segment bytes for `slot`: applied at once if it is the resident index's next slot,
    /// else held (also during a build, for the index it will make resident).
    fn offer(&mut self, slot: u64, b: Bytes) {
        let budget = self.config.probe_bytes;
        match &mut self.index {
            Some(index) => {
                let next = index.last_segment().0 + 1;
                if slot == next {
                    match apply_slot(&self.ns, index, next, &b) {
                        Ok(seg) => {
                            self.tail.applied(&seg);
                            self.backoff.reset();
                        }
                        Err(reason) => self.reload(reason),
                    }
                } else if slot > next {
                    self.ahead.insert(slot, b, budget);
                }
            }
            None if self.phase.building() => self.ahead.insert(slot, b, budget),
            None => {}
        }
    }

    /// Applies to the resident index every slot it can, in order, and Gets the next one when
    /// it is known to have landed but its bytes are not here.
    fn follow_resident(&mut self) {
        while let Some(index) = &mut self.index {
            let next = index.last_segment().0 + 1;
            let Some(bytes) = self.ahead.take(next) else {
                if next <= self.tail.last() && !self.in_flight(Purpose::Fetch(next)) {
                    self.get(Purpose::Fetch(next), keys::log(&self.ns, SegNo(next)));
                }
                return;
            };
            match apply_slot(&self.ns, index, next, &bytes) {
                Ok(seg) => self.tail.applied(&seg),
                Err(reason) => return self.reload(reason),
            }
            self.backoff.reset();
        }
    }

    /// Drops the index after a failed check, and says so.
    fn reload(&mut self, reason: String) {
        self.coverage.record_compactor(C9);
        self.drop_index();
        self.outbox
            .push_back(CompactorOutput::Notice(Notice::CompactorReloaded {
                reason,
            }));
    }

    fn drop_index(&mut self) {
        self.index = None;
        self.ahead.clear();
        self.pending
            .retain(|_, (p, _)| !matches!(p, Purpose::Fetch(_)));
        self.timers
            .retain(|t| !matches!(t.purpose, Purpose::Fetch(_)));
    }

    fn on_evict(&mut self) {
        // A build holds its index in the phase; `Released` reports it, and the pool evicts
        // after that. A GC pass holds no grant and keeps the index resident.
        if matches!(self.phase, Phase::Idle | Phase::Waiting | Phase::Gc(_)) {
            self.drop_index();
        }
    }

    fn on_fetched(&mut self, slot: u64, got: Option<Bytes>) {
        if self.index.is_none() {
            return;
        }
        match got {
            Some(b) => {
                self.note_size(slot, b.len() as u64);
                self.offer(slot, b);
                self.follow_resident();
            }
            None => self.reload(format!("slot {slot}: notified but empty")),
        }
    }

    /// Starts the fallback poll once it is due.
    fn maybe_poll(&mut self) {
        if matches!(self.phase, Phase::Idle) && self.poll_due.is_some_and(|t| t <= self.now) {
            self.poll_due = None;
            self.poll_next();
        }
    }

    fn poll_next(&mut self) {
        let slot = self.tail.last() + 1;
        self.get(Purpose::Poll(slot), keys::log(&self.ns, SegNo(slot)));
    }

    fn on_polled(&mut self, slot: u64, got: Option<Bytes>) {
        match got {
            Some(b) => {
                self.coverage.record_compactor(C10);
                self.tail.landed(slot, Some(b.len() as u64));
                self.note_size(slot, b.len() as u64);
                if self.index.is_some() {
                    self.offer(slot, b);
                    self.follow_resident();
                }
                self.poll_next();
            }
            // Only an idle compactor polls: one that asked for a grant meanwhile restarts the
            // timer when it goes idle again (a timer left due in the past would be re-armed
            // after every tick while it waits).
            None if matches!(self.phase, Phase::Idle) => self.restart_poll_timer(),
            None => {}
        }
    }

    // ---- building -----------------------------------------------------------------------

    fn on_grant(&mut self) {
        if !matches!(self.phase, Phase::Idle | Phase::Waiting) {
            // Already building, or closed: nothing more to do with it.
            return;
        }
        match self.index.take() {
            Some(index) if index.last_segment().0 >= self.tail.last() => {
                self.coverage.record_compactor(C3);
                self.built(index)
            }
            Some(index) => {
                self.coverage.record_compactor(C3);
                // Read what is outstanding; whatever the notices brought is read again.
                self.ahead.clear();
                let first = index.last_segment().0 + 1;
                self.start_follow(index, first);
            }
            None => {
                self.coverage.record_compactor(C2);
                self.start_load()
            }
        }
    }

    /// A build from storage: list `ckpt/` and load the newest good checkpoint.
    fn start_load(&mut self) {
        self.enter(Phase::Load(LoadState::default()));
        self.send(
            Purpose::ListCheckpoints,
            StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
        );
    }

    /// The granted build is done: write a checkpoint of `index` if one is due, else keep it
    /// resident and hand the grant back.
    fn built(&mut self, index: Index) {
        if self.write_due(&index) {
            self.start_write(index);
        } else {
            self.settle(index);
        }
    }

    /// Keeps `index` resident, goes idle, catches up on what notices brought meanwhile and
    /// releases the grant.
    fn settle(&mut self, index: Index) {
        self.index = Some(index);
        self.enter_idle();
        self.follow_resident();
        self.release();
    }

    /// Whether the trigger is due and the tail reaches past every known checkpoint.
    fn due(&self) -> bool {
        self.tail.last() > self.newest_checkpoint
            && checkpoint_due(&self.tail.trigger(), &self.config.checkpoint)
    }

    /// Whether a checkpoint of `index` should be written now.
    fn write_due(&self, index: &Index) -> bool {
        self.due() && index.last_segment().0 > self.newest_checkpoint
    }

    /// Asks for a grant when idle and the trigger is due.
    fn maybe_want_grant(&mut self) {
        if matches!(self.phase, Phase::Idle) && self.due() {
            // Not `enter`: requests of the idle phase (a Fetch, a poll) carry on.
            self.coverage.record_compactor(C1);
            self.phase = Phase::Waiting;
            self.poll_due = None;
            self.outbox.push_back(CompactorOutput::WantGrant);
        }
    }

    fn on_checkpoints_listed(&mut self, listed: &[crate::storage::Key]) {
        let mut found: Vec<(SegNo, Seq)> = listed.iter().filter_map(keys::parse_ckpt).collect();
        found.sort_unstable();
        found.dedup();
        if let Some((newest, _)) = found.last() {
            self.newest_checkpoint = self.newest_checkpoint.max(newest.0);
        }
        let Phase::Load(l) = &mut self.phase else {
            return;
        };
        l.remaining = found;
        self.try_next_checkpoint();
    }

    /// Gets the newest checkpoint not yet tried; with none left, builds from `log/1`.
    fn try_next_checkpoint(&mut self) {
        let Phase::Load(l) = &mut self.phase else {
            return;
        };
        match l.remaining.pop() {
            None => {
                self.coverage.record_compactor(C5);
                self.tail.reset(0, 0);
                self.start_follow(Index::empty(), 1);
            }
            Some((s, seq)) => {
                self.get(Purpose::GetCheckpoint(s, seq), keys::ckpt(&self.ns, s, seq))
            }
        }
    }

    fn on_checkpoint(&mut self, s: SegNo, seq: Seq, got: Option<Bytes>) {
        match classify_checkpoint(&self.ns, s, seq, got.as_deref()) {
            Ok(ck) => {
                self.coverage.record_compactor(C5);
                if self.config.log_retention.is_some() {
                    if let Some(b) = &got {
                        self.known_sha.insert((s, seq), Sha256::digest(b).into());
                    }
                }
                let len = got.map_or(0, |b| b.len() as u64);
                self.tail.reset(s.0, len);
                self.start_follow(Index::from_checkpoint(&ck), s.0 + 1);
            }
            Err(reason) => {
                self.coverage.record_compactor(C4);
                let kind = match got {
                    None => SkipKind::Missing,
                    Some(_) => SkipKind::Damaged,
                };
                self.outbox
                    .push_back(CompactorOutput::Notice(Notice::CheckpointSkipped {
                        segment: s,
                        kind,
                        reason,
                    }));
                self.try_next_checkpoint();
            }
        }
    }

    fn start_follow(&mut self, index: Index, first: u64) {
        self.enter(Phase::Follow(Box::new(Build {
            index,
            reader: TailReader::new(first),
        })));
        self.pump_tail();
    }

    /// Issues the tail Gets the reader allows.
    fn pump_tail(&mut self) {
        let (window, budget) = (self.config.probe_window, self.config.probe_bytes);
        let Phase::Follow(b) = &mut self.phase else {
            return;
        };
        let next_replay = b.index.last_segment().0 + 1;
        for slot in b.reader.issue(next_replay, window, budget) {
            self.get(Purpose::Tail(slot), keys::log(&self.ns, SegNo(slot)));
        }
    }

    fn on_tail(&mut self, slot: u64, got: Option<Bytes>) {
        let budget = self.config.probe_bytes;
        let Phase::Follow(b) = &mut self.phase else {
            return;
        };
        let next_replay = b.index.last_segment().0 + 1;
        b.reader.arrived(slot, next_replay, budget, got);
        // Replay every slot that is next in order, as the reader's contract asks.
        loop {
            let Phase::Follow(b) = &mut self.phase else {
                return;
            };
            let next = b.index.last_segment().0 + 1;
            let Some(bytes) = b.reader.take(next) else {
                break;
            };
            match apply_slot(&self.ns, &mut b.index, next, &bytes) {
                Ok(seg) => self.tail.applied(&seg),
                Err(reason) => return self.abandon_build(reason),
            }
            self.tail.landed(next, Some(bytes.len() as u64));
            self.note_size(next, bytes.len() as u64);
            self.backoff.reset();
        }
        let Phase::Follow(b) = &self.phase else {
            return;
        };
        if b.reader.ended_at(b.index.last_segment().0 + 1).is_some() {
            self.finish_build();
        } else {
            self.pump_tail();
        }
    }

    /// The tail is applied: write a checkpoint, or keep the index resident.
    fn finish_build(&mut self) {
        // `Waiting` only stands in until `built` enters the next phase; the grant stays held.
        let Phase::Follow(b) = std::mem::replace(&mut self.phase, Phase::Waiting) else {
            return;
        };
        self.built(b.index);
    }

    /// A tail segment failed its checks: drop the build and release the grant.
    fn abandon_build(&mut self, reason: String) {
        self.enter_idle();
        self.reload(reason);
        self.release();
    }

    fn on_storage(&mut self, req: ReqId, resp: StorageResponse) {
        // Unknown ids belong to an abandoned phase, a dropped index or a duplicate: ignore.
        let Some((purpose, request)) = self.pending.remove(&req) else {
            return;
        };
        match (purpose, resp) {
            (Purpose::ListCheckpoints, StorageResponse::List(r)) => {
                if let Some(keys) = self.take_read(purpose, request, r) {
                    self.on_checkpoints_listed(&keys);
                }
            }
            (Purpose::GetCheckpoint(s, seq), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_checkpoint(s, seq, got);
                }
            }
            (Purpose::Tail(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_tail(s, got);
                }
            }
            (Purpose::Fetch(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_fetched(s, got);
                }
            }
            (Purpose::Poll(s), StorageResponse::Get(r)) => {
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_polled(s, got);
                }
            }
            (purpose, resp) if matches!(self.phase, Phase::Write(_)) => {
                self.on_write_response(purpose, request, resp)
            }
            (purpose, resp) if matches!(self.phase, Phase::Gc(_)) => {
                self.on_gc_response(purpose, request, resp)
            }
            _ => self.close(CloseReason::StoragePermanent(
                "response kind does not match request".into(),
            )),
        }
    }
}

/// Decodes the segment read from `slot` and applies it to `index` as the next link of the
/// hash chain; returns the segment. On error `index` is unchanged.
fn apply_slot(
    ns: &Namespace,
    index: &mut Index,
    slot: u64,
    bytes: &[u8],
) -> Result<Segment, String> {
    let seg = decode_segment_at(ns, slot, bytes)?;
    index
        .apply_chained(&seg, segment_hash(bytes))
        .map_err(|e| e.reason)?;
    Ok(seg)
}

impl StateMachine for Compactor {
    type Input = CompactorInput;
    type Output = CompactorOutput;

    fn handle(&mut self, input: CompactorInput, now: Instant) {
        self.now = self.now.max(now);
        if matches!(self.phase, Phase::Closed) {
            return;
        }
        match input {
            CompactorInput::Committed { segment, bytes } => self.on_committed(segment, bytes),
            CompactorInput::Grant => self.on_grant(),
            CompactorInput::Evict => self.on_evict(),
            // Only the tick that was armed ends the arming (see `Owner::handle`).
            CompactorInput::Tick => {
                if self.armed.is_some_and(|t| t <= self.now) {
                    self.armed = None;
                }
            }
            CompactorInput::Storage { req, resp } => self.on_storage(req, resp),
        }
        if !matches!(self.phase, Phase::Closed) {
            self.fire_timers();
            self.maybe_poll();
            self.maybe_want_grant();
            self.arm();
        }
    }

    fn poll(&mut self) -> Option<CompactorOutput> {
        self.outbox.pop_front()
    }
}
