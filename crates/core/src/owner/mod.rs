//! The owner: a sans-IO state machine that recovers a namespace and then serves it.
//!
//! The owner never performs I/O or reads a clock. It emits `Output::Storage` requests, each
//! tagged with a fresh `ReqId`, and the driver feeds every response back exactly once. Retries,
//! backoff (via `Output::WakeAt`) and ambiguity resolution all happen here.
//!
//! After each segment that lands (its fence, a batch, or a predecessor's segment absorbed while
//! fencing) it emits `Output::Committed` with the segment's bytes, for the compactor. The owner
//! writes no checkpoints and removes nothing from storage: that is the compactor's job.
//!
//! Module layout: `state` holds the phases and their bookkeeping, `recovery` the S1-S4 logic,
//! `commit` serving (S5-S8: group commit, blobs, acks, exactly-once), and `resolve` the slot
//! rule shared by every segment put and the op deadlines (S9-S10).
mod commit;
mod recovery;
mod resolve;
mod state;

use crate::backoff::Backoff;
use crate::compactor::CompactorSeed;
use crate::coverage::{Coverage, SlotCase, Transition};
use crate::index::Index;
use crate::retention::LogRetention;
use crate::storage::{StorageError, StorageRequest, StorageResponse};
use crate::types::*;
use state::{Pacing, Phase, Purpose, Timer};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    /// `tag` must be unique per submission: the owner acks each tag once, and reusing a tag
    /// that is still open (unacked) is a caller bug (a `debug_assert!` in debug builds).
    Submit {
        op: Op,
        tag: ClientTag,
    },
    /// The instant of the last `Output::WakeAt` has come. Deliver it with `now` at or after that
    /// instant: an early `Tick` does nothing, and the wake-up is lost until the next input.
    Tick,
    /// The driver's wall clock, in Unix milliseconds, sent before each `Submit` and `Tick`. The
    /// owner keeps the largest it saw; it only moves the expiry cutoff, never safety.
    WallClock {
        unix_ms: u64,
    },
    Storage {
        req: ReqId,
        resp: StorageResponse,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CloseReason {
    Fenced,
    Corrupt(String),
    StoragePermanent(String),
    /// Log retention deleted the history this open was reading more than
    /// `max_recovery_restarts` times: each restart was proven by a trim marker whose floor lay
    /// above the failure (spec section 3.6.7), and the next one would have exceeded the cap.
    /// Never damage: damage closes `Corrupt`. Retrying the open is safe.
    HistoryTrimmed,
    /// The owner opened with log retention on where the namespace records it off, or the
    /// reverse (its first open fixed that, spec section 3.6.11). Nothing was written. A
    /// compactor closes with it too when its config disagrees with what its owner checked.
    InvalidConfig(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Output {
    Storage {
        req: ReqId,
        request: StorageRequest,
    },
    Ack {
        tag: ClientTag,
        outcome: Outcome,
    },
    Closed {
        reason: CloseReason,
    },
    WakeAt(Instant),
    /// Something the driver should log; it changes nothing the owner does next.
    Notice(Notice),
    /// Slot `segment` landed holding `bytes`: forwarded to the namespace's compactor.
    Committed {
        segment: SegNo,
        bytes: bytes::Bytes,
    },
}

/// A condition worth an operator's attention that the owner or the compactor handled on its
/// own.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Notice {
    /// Recovery skipped `ckpt/<segment>` and will try an older one or replay from `log/1`.
    /// `reason` starts with the checkpoint's full key.
    CheckpointSkipped {
        segment: SegNo,
        kind: SkipKind,
        reason: String,
    },
    /// The compactor dropped its index: a segment it followed failed its CRC, did not decode,
    /// broke the hash chain, or was missing. The next build reloads from storage.
    CompactorReloaded { reason: String },
    /// Recovery restarted at `LoadCheckpoint` (spec section 3.6.7): a failure suspecting
    /// slot `suspect` lies below the floor of the history marker `marker` (its `(segment,
    /// last_seq)`), listed after the failure, so the history it read was deliberately deleted.
    /// `cause` is the transition counted: T27 (the fence witness; `suspect` is the fence's
    /// slot), T28 (a replay failure; the slot the failure suspects) or T29 (no checkpoint at or
    /// above the restart floor loaded; `suspect` is that floor). Emitted on every restart.
    RecoveryRestarted {
        cause: crate::coverage::Transition,
        suspect: SegNo,
        marker: (SegNo, Seq),
    },
    /// Recovery would have restarted again, proven by `marker` above `suspect` as `cause`
    /// (as for `RecoveryRestarted`), but `max_recovery_restarts` were taken: the owner closes
    /// `CloseReason::HistoryTrimmed` right after this notice, which carries that close's
    /// evidence.
    RestartCapReached {
        cause: crate::coverage::Transition,
        suspect: SegNo,
        marker: (SegNo, Seq),
    },
    /// The compactor finished a garbage-collection pass (spec section 3.3).
    GcPass {
        /// The floor: GC deleted below this checkpoint's segment.
        floor: SegNo,
        /// Objects this pass deleted (log slots, blobs, checkpoints, summaries and old trim
        /// markers; a delete of an object already gone counts too).
        deleted: u64,
        /// Segments at or below the floor that the floor's summary pins (live inline entries).
        pinned_segments: u64,
        /// A lower bound on those segments' bytes: the sizes the compactor saw since it
        /// started (notice bytes and its own Gets); a pinned segment of unknown size counts 0.
        pinned_bytes: u64,
        /// Bytes of the live values in the compactor's resident index (0 without one).
        live_bytes: u64,
    },
}

/// Why recovery skipped a listed checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkipKind {
    /// The listing named it but its Get returned nothing: it was deleted after the listing
    /// (thinning by a compactor).
    Missing,
    /// It was there but does not decode, fails its CRC, or does not match its key.
    Damaged,
}

pub trait StateMachine {
    type Input;
    type Output;
    fn handle(&mut self, input: Self::Input, now: Instant);
    fn poll(&mut self) -> Option<Self::Output>;
    /// The expiry cutoff (Unix ms) of the newest segment this machine has frozen: an op id
    /// with a smaller time is answered `Outcome::Expired`. 0 for a machine with no cutoff. The
    /// simulator reads it to check that every `Expired` ack is justified.
    fn frozen_cutoff_ms(&self) -> u64 {
        0
    }
}

/// Whether a compactor runs beside an owner, and with what `log_retention` (retention spec
/// section 3.6.11). Only a compactor deletes history, so only an owner beside one is held to
/// the namespace's setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Retention {
    /// No compactor runs beside this owner: nothing of its engine deletes, and its reads and
    /// recovery go by trim markers, so it is exact on either kind of namespace. It carries the
    /// newest epoch record's setting forward; a first open (no epoch listed) records off.
    NoCompactor,
    /// A compactor runs beside this owner with this `log_retention`. Whether it is on must be
    /// the namespace's recorded setting, or the owner closes `CloseReason::InvalidConfig`.
    Compactor(Option<LogRetention>),
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Owner {
    config: OwnerConfig,
    ns: Namespace,
    instance: InstanceId,
    /// Whether a compactor runs beside this owner, and with what `log_retention`.
    retention: Retention,
    /// The setting our `epoch/<e>` record holds, which is the namespace's: ours with a
    /// compactor (checked against the predecessor's record), the predecessor's without one,
    /// and off on a first open without one.
    recorded: bool,
    /// Our claimed epoch; `Epoch(0)` until the claim succeeds.
    epoch: Epoch,
    index: Index,
    phase: Phase,
    now: Instant,
    /// The largest `Input::WallClock` seen, in Unix milliseconds; `None` until the first.
    wall_ms: Option<u64>,
    /// The `batch` half of the next writer token we freeze.
    batch_counter: u64,
    outbox: VecDeque<Output>,
    next_req: u64,
    /// Outstanding requests of the current phase, with the request itself for retries.
    pending: BTreeMap<ReqId, (Purpose, StorageRequest)>,
    timers: Vec<Timer>,
    /// The last `WakeAt` emitted and not yet delivered as a `Tick`.
    armed: Option<Instant>,
    /// Reset on progress: a phase change, a replayed probe slot, a committed batch or an
    /// absorbed predecessor segment. One value is shared: at most one segment put is being
    /// resolved at a time, and blob retries precede it.
    backoff: Backoff,
    /// Submissions not yet admitted, in arrival order: those that arrived during recovery,
    /// and, while serving, those that did not fit the building batch while one is in flight.
    queued_submits: VecDeque<(Op, ClientTag)>,
    /// Submissions not yet acked. A tag leaves on its first ack, so a submission acked
    /// `Unknown` at its deadline is never acked again. Tags are assumed unique per submission.
    open: BTreeSet<ClientTag>,
    /// `(received + op_deadline_us, tag)` in arrival order, hence in deadline order.
    deadlines: VecDeque<(Instant, ClientTag)>,
    /// Adaptive group commit's memory (`max_put_rate`, `target_ops_per_segment`).
    pacing: Pacing,
    /// Transitions, slot cases and outcomes reached (counted with the `coverage` feature).
    coverage: Coverage,
    /// What recovery loaded and read, for [`Owner::compactor_seed`].
    recovered: Recovered,
    /// Recovery restarts so far (T27, T28 and T29), each proven by a trim marker; at
    /// `max_recovery_restarts` the next one closes `HistoryTrimmed` instead.
    restarts: u32,
    /// Predecessor segments absorbed while fencing (T22) since our claim or the last recovery
    /// restart: how long the fence chased a busy predecessor.
    fence_absorbs: FenceAbsorbs,
    /// After a restart, the largest history marker `(F, q)` that proved one. Recovery then
    /// tries only checkpoints at segment `F` or above, and when none of them loads lists
    /// `trim/` again instead of replaying from older history.
    restart_marker: Option<(SegNo, Seq)>,
}

/// What recovery loaded and read: the seed of the compactor started beside the owner. It never
/// changes what the owner does, so it takes no part in equality or hashing (two owners that
/// differ only here behave alike, and the model checker keeps merging them).
#[derive(Debug, Clone, Copy, Default)]
struct Recovered {
    checkpoint: u64,
    checkpoint_bytes: u64,
    /// The newest checkpoint any of recovery's `ckpt/` listings named. Only the loads list
    /// `ckpt/` (the fence witness lists `trim/`), so a checkpoint written during the witness
    /// is not seen here; the compactor lists `ckpt/` before each put anyway.
    newest_listed: u64,
    tail_bytes: u64,
}

/// How many predecessor segments the fence absorbed: an observation for tests and the
/// simulator. Like `Recovered` and `Coverage`, it never changes what the owner does, so it
/// takes no part in equality or hashing: two owners that differ only in how long their fence
/// chased behave alike, and the model checker keeps merging them.
#[derive(Debug, Clone, Copy, Default)]
struct FenceAbsorbs(u32);

impl PartialEq for FenceAbsorbs {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for FenceAbsorbs {}

impl std::hash::Hash for FenceAbsorbs {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}

impl PartialEq for Recovered {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Recovered {}

impl std::hash::Hash for Recovered {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}

impl Owner {
    /// Creates an owner and starts recovery; the returned outputs are its first requests.
    ///
    /// `retention` says whether a compactor will run beside this owner, and with what
    /// `log_retention`. Whether a namespace runs log retention is fixed at its first open: an
    /// owner beside a compactor that differs (on where the namespace is off, or the reverse;
    /// `keep_checkpoints` may differ) closes `CloseReason::InvalidConfig` before it claims an
    /// epoch. An owner without a compactor deletes nothing and adopts the namespace's setting.
    pub fn new(
        config: OwnerConfig,
        namespace: Namespace,
        instance: InstanceId,
        retention: Retention,
        now: Instant,
    ) -> (Owner, Vec<Output>) {
        let mut owner = Owner::blank(
            config,
            namespace,
            instance,
            Index::empty(),
            Phase::ClaimEpoch,
            now,
        );
        owner.retention = retention;
        owner.recorded = matches!(retention, Retention::Compactor(Some(_)));
        owner.start_recovery();
        owner.arm();
        let initial = owner.outbox.drain(..).collect();
        (owner, initial)
    }

    /// An owner that is already serving `index` under `epoch`, as if its fence were the
    /// index's last segment. For tests of the serving phase.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new_serving(
        config: OwnerConfig,
        ns: Namespace,
        instance: InstanceId,
        index: Index,
        epoch: Epoch,
        now: Instant,
    ) -> Owner {
        let mut owner = Owner::blank(
            config,
            ns,
            instance,
            index,
            Phase::Serving(Box::new(state::ServingState::new())),
            now,
        );
        owner.epoch = epoch;
        owner
    }

    fn blank(
        config: OwnerConfig,
        ns: Namespace,
        instance: InstanceId,
        index: Index,
        phase: Phase,
        now: Instant,
    ) -> Owner {
        Owner {
            config,
            ns,
            instance,
            retention: Retention::NoCompactor,
            recorded: false,
            epoch: Epoch(0),
            index,
            phase,
            now,
            wall_ms: None,
            batch_counter: 0,
            outbox: VecDeque::new(),
            next_req: 0,
            pending: BTreeMap::new(),
            timers: Vec::new(),
            armed: None,
            backoff: Backoff::new(),
            queued_submits: VecDeque::new(),
            open: BTreeSet::new(),
            deadlines: VecDeque::new(),
            pacing: Pacing::default(),
            coverage: Coverage::default(),
            recovered: Recovered::default(),
            restarts: 0,
            restart_marker: None,
            fence_absorbs: FenceAbsorbs::default(),
        }
    }

    /// What recovery found, for a compactor started beside this owner
    /// ([`Compactor::new_seeded`](crate::compactor::Compactor::new_seeded)): the checkpoint it
    /// loaded and its size, the newest checkpoint listed, the bytes of the tail it read (and
    /// its fence), and the last segment now. Meaningful once serving.
    pub fn compactor_seed(&self) -> CompactorSeed {
        let r = self.recovered;
        CompactorSeed {
            checkpoint: SegNo(r.checkpoint),
            checkpoint_bytes: r.checkpoint_bytes,
            newest_listed: SegNo(r.newest_listed),
            head: self.index.last_segment(),
            tail_bytes: r.tail_bytes,
            log_retention: self.recorded,
        }
    }

    /// `claim_epoch`, `load_checkpoint`, `probe_tail`, `write_fence`, `check_fence`,
    /// `check_trim`, `serving` or `closed`.
    pub fn phase_name(&self) -> &'static str {
        self.phase.name()
    }

    /// What this owner reached so far; empty unless the `coverage` feature is on.
    pub fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    /// Segments of a predecessor absorbed while fencing (T22) since this owner's claim or its
    /// last recovery restart: how many slots its fence lost to a busy predecessor.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fence_absorbs(&self) -> u32 {
        self.fence_absorbs.0
    }

    /// Mutable coverage, so tests can show that coverage never splits states.
    #[cfg(any(test, feature = "test-support"))]
    pub fn coverage_mut(&mut self) -> &mut Coverage {
        &mut self.coverage
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    /// The epoch this owner claimed; `Epoch(0)` until its claim succeeds.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// The durable outcome of `op_id`: `Committed` or `Conflict` once the segment recording it
    /// is durable (or was found in the log). `None` for an op that is unknown or still pending,
    /// including one already acked `Unknown` at its deadline that is still being resolved, and
    /// for one whose outcome was pruned (id time below the expiry cutoff, or beyond
    /// `max_outcomes`), which stays `None` for good. After the owner closes, `None` may persist
    /// for an op whose put was issued: the client resubmits to a new owner, which returns the
    /// stored outcome, or `Outcome::Expired` if that owner has pruned it.
    pub fn outcome(&self, op_id: &OpId) -> Option<Outcome> {
        self.index.outcomes().get(op_id).cloned()
    }

    /// Whether the owner still awaits the response to `req`. It ignores the response to any
    /// other request (one of an abandoned phase, or already answered), so a driver may drop it,
    /// though a put's effect on storage still happens.
    pub fn awaits(&self, req: ReqId) -> bool {
        self.pending.contains_key(&req)
    }

    // ---- plumbing shared by every phase -------------------------------------------------

    fn send(&mut self, purpose: Purpose, request: StorageRequest) {
        let req = ReqId(self.next_req);
        self.next_req += 1;
        self.pending.insert(req, (purpose, request.clone()));
        self.outbox.push_back(Output::Storage { req, request });
    }

    /// Sends `request` after a fixed `delay_us` (at once for 0), on the retry timer path.
    fn send_after(&mut self, delay_us: u64, purpose: Purpose, request: StorageRequest) {
        if delay_us == 0 {
            return self.send(purpose, request);
        }
        self.timers.push(Timer {
            due: Instant(self.now.0.saturating_add(delay_us)),
            purpose,
            request,
        });
    }

    /// Re-issues `request` after the current backoff delay.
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

    /// Emits `WakeAt` for the earliest timer when it differs from the one already armed. The
    /// driver keeps only the latest `WakeAt`, so the earliest is always the one re-emitted.
    fn arm(&mut self) {
        let Some(earliest) = self
            .timers
            .iter()
            .map(|t| t.due)
            .chain(self.window_wake())
            .chain(self.deadline_wake())
            .min()
        else {
            return;
        };
        if self.armed != Some(earliest) {
            self.armed = Some(earliest);
            self.outbox.push_back(Output::WakeAt(earliest));
        }
    }

    /// Switches phase, abandoning the previous phase's outstanding requests and timers.
    fn enter(&mut self, phase: Phase) {
        self.pending.clear();
        self.timers.clear();
        self.backoff.reset();
        self.phase = phase;
    }

    /// Terminal. Every waiting submission is acked before `Closed` is emitted: `Unknown` for an
    /// op whose segment put was issued (it may have landed), `NotCommitted` for the rest. A
    /// caller that knows better (fencing) acks first; an acked tag is never acked again.
    fn close(&mut self, reason: CloseReason) {
        self.close_as(Transition::T24, reason);
    }

    /// `close`, counted as transition `t` (T6, T23 and T30 name their closes; T24 is the rest).
    fn close_as(&mut self, t: Transition, reason: CloseReason) {
        if matches!(self.phase, Phase::Closed) {
            return;
        }
        self.coverage.record(t);
        self.ack_batches(Outcome::Unknown);
        for (_, tag) in std::mem::take(&mut self.queued_submits) {
            self.ack(tag, Outcome::NotCommitted);
        }
        self.deadlines.clear();
        self.enter(Phase::Closed);
        self.outbox.push_back(Output::Closed { reason });
    }

    /// Shared error policy for a List or Get: `Transient` and `Ambiguous` retry the same
    /// request after backoff, `Permanent` closes. `None` means the caller should stop.
    ///
    /// A successful read does not reset the backoff: in a retry loop (put, read the slot,
    /// re-put) the read succeeds every time, and the delay must still grow. The backoff resets
    /// only on progress: a phase change or a replayed probe slot.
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

    fn on_submit(&mut self, op: Op, tag: ClientTag) {
        match self.phase {
            // Never opened: acked at once.
            Phase::Closed => {
                self.coverage.record_outcome(&Outcome::NotCommitted);
                self.outbox.push_back(Output::Ack {
                    tag,
                    outcome: Outcome::NotCommitted,
                })
            }
            Phase::Serving(_) => {
                self.open_submission(tag);
                self.on_serving_submit(op, tag);
            }
            // Recovering: held until serving starts.
            _ => {
                self.open_submission(tag);
                self.queued_submits.push_back((op, tag));
            }
        }
    }

    fn on_storage(&mut self, req: ReqId, resp: StorageResponse) {
        // Unknown ids belong to an abandoned phase (or a duplicate delivery): ignore them.
        let Some((purpose, request)) = self.pending.remove(&req) else {
            return;
        };
        match (purpose, resp) {
            // The slot rule: one path for the fence and for a batch.
            (Purpose::PutSegment(s), StorageResponse::Put(r)) => self.on_segment_put(s, r),
            (Purpose::GetSlot(s), StorageResponse::Get(r)) => {
                if let Err(e) = &r {
                    self.coverage.record_slot(SlotCase::GetFailed);
                    if !matches!(e, StorageError::Permanent(_)) {
                        self.coverage.record(Transition::T19);
                    }
                }
                if let Some(got) = self.take_read(purpose, request, r) {
                    self.on_slot_read(s, got);
                }
            }
            (purpose, resp) if matches!(self.phase, Phase::Serving(_)) => {
                self.on_serving_response(purpose, request, resp)
            }
            (purpose, resp) => self.on_recovery_response(purpose, request, resp),
        }
    }
}

fn corrupt(reason: impl Into<String>) -> CloseReason {
    CloseReason::Corrupt(reason.into())
}

fn mismatched() -> CloseReason {
    CloseReason::StoragePermanent("response kind does not match request".into())
}

impl StateMachine for Owner {
    type Input = Input;
    type Output = Output;

    fn handle(&mut self, input: Input, now: Instant) {
        self.now = self.now.max(now);
        match input {
            Input::Submit { op, tag } => self.on_submit(op, tag),
            // Only the tick that was armed ends the arming. A `WallClock` handled just before it
            // may already have re-armed for a later time, and clearing that would emit the
            // same `WakeAt` twice, each tick then arming two more. So a `Tick` must not be
            // delivered before the time of the last `WakeAt`: an early one emits nothing and
            // the wake would be lost until the next input.
            Input::Tick => {
                if self.armed.is_some_and(|t| t <= self.now) {
                    self.armed = None;
                }
            }
            Input::WallClock { unix_ms } => {
                self.wall_ms = Some(self.wall_ms.map_or(unix_ms, |w| w.max(unix_ms)))
            }
            Input::Storage { req, resp } => self.on_storage(req, resp),
        }
        if !matches!(self.phase, Phase::Closed) {
            self.fire_timers();
            self.serving_pump();
            self.fire_deadlines();
            self.arm();
        }
    }

    fn poll(&mut self) -> Option<Output> {
        self.outbox.pop_front()
    }

    fn frozen_cutoff_ms(&self) -> u64 {
        self.frozen_cutoff()
    }
}
