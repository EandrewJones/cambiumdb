//! Reader actors (compaction-retention spec section 3.6.10): core's `StateReader` and
//! `ValueRead`, driven through the scheduler's faulty storage, and the damage phase's probes.
//!
//! - **When.** A run with `SimConfig::readers` starts that many readers at times drawn
//!   uniformly over the workload. Each picks a committed seq (the highest a client was acked
//!   `Committed`, known when it starts): half uniformly from 1 to it, so many fall below a
//!   floor, half among the newest 8. The damage phase starts probes at seqs it picks.
//! - **What.** A `state_at(seq)`; when it returns a state, half the readers then read one live
//!   value of it at the same seq (a snapshot read).
//! - **Faults.** Requests draw latency and faults like any other; a `Transient` answer is sent
//!   again (the caller's own retry) and never reaches the reader.
//! - **Their own random stream.** Readers, the mixed compactor's start and the damage phase draw
//!   from `Sim::extra_rng`, never from the main stream, and a reader's step draws no crash or
//!   pause: a run's owners, compactors and faults draw the same numbers with or without them.
use super::{Actor, EventKind, Sim};
use crate::faults::Fault;
use bytes::Bytes;
use cambiumdb_core::coverage::Coverage;
use cambiumdb_core::index::Index;
use cambiumdb_core::keys;
use cambiumdb_core::owner::{Input, Output, StateMachine};
use cambiumdb_core::reader::{ReadFailure, Reader, ReaderStep, StateReader, ValueRead};
use cambiumdb_core::storage::{StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{Entry, Instant, Location, Outcome, Path, Seq};
use rand_chacha::rand_core::RngCore;

/// What one read asked for.
#[derive(Debug, Clone)]
pub enum ReadWhat {
    /// `state_at(seq)`.
    StateAt,
    /// The value of `path` in the state the reader's `state_at` returned, read as `entry`.
    Value { path: Path, entry: Entry },
}

/// What a read returned when it succeeded.
#[derive(Debug, Clone)]
pub enum ReadValue {
    State(Index),
    /// `None` for a tombstone (never chosen).
    Value(Option<Bytes>),
}

/// One finished read, as invariant 17 judges it.
#[derive(Debug, Clone)]
pub struct ReadRecord {
    pub reader: usize,
    /// A damage-phase probe, started after the damage.
    pub probe: bool,
    pub seq: Seq,
    pub what: ReadWhat,
    pub started: Instant,
    pub finished: Instant,
    pub result: Result<ReadValue, ReadFailure>,
    /// When its last `trim/` List was answered, if it listed one.
    pub trim_listed: Option<Instant>,
    /// When its last `ckpt/` List was answered, if it listed one.
    pub ckpt_listed: Option<Instant>,
    pub coverage: Coverage,
}

enum Active {
    State(StateReader),
    Value {
        read: ValueRead,
        path: Path,
        entry: Entry,
    },
}

/// A reader in progress.
pub(super) struct ReaderSlot {
    active: Option<Active>,
    probe: bool,
    seq: Seq,
    started: Instant,
    /// After a `state_at` that succeeds, read one of its values.
    snapshot: bool,
    trim_listed: Option<Instant>,
    ckpt_listed: Option<Instant>,
}

/// Readers choose a seq among the newest this many half the time.
const RECENT_SEQS: u64 = 8;

impl<M: StateMachine<Input = Input, Output = Output>> Sim<M> {
    /// Every read finished so far, in finishing order.
    pub fn reads(&self) -> &[ReadRecord] {
        &self.reads
    }

    /// The highest seq a client was acked `Committed`, 0 if none.
    pub(crate) fn last_acked_seq(&self) -> u64 {
        self.acks
            .iter()
            .filter_map(|(_, o, _)| match o {
                Outcome::Committed { seq } => Some(seq.0),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }

    /// Starts a reader: a probe at `probe`'s seq, or at a seq it draws. A reader with no
    /// committed seq to read starts nothing.
    pub(super) fn start_reader(&mut self, probe: Option<Seq>) {
        let last = self.last_acked_seq().max(probe.map_or(0, |s| s.0));
        if last == 0 {
            return;
        }
        let seq = match probe {
            Some(s) => s.0,
            None if self.extra_rng.next_u64().is_multiple_of(2) => {
                1 + self.extra_rng.next_u64() % last
            }
            None => last
                .saturating_sub(self.extra_rng.next_u64() % RECENT_SEQS)
                .max(1),
        };
        let snapshot = self.extra_rng.next_u64().is_multiple_of(2);
        let ns = self.compactor_setup.namespace.clone();
        let reader = self.readers.len();
        self.readers.push(ReaderSlot {
            active: Some(Active::State(StateReader::new(&ns, Seq(seq), Seq(last)))),
            probe: probe.is_some(),
            seq: Seq(seq),
            started: self.now,
            snapshot,
            trim_listed: None,
            ckpt_listed: None,
        });
        self.drive_reader(reader);
    }

    /// Polls reader `r` until it wants a request (issued) or is done (recorded).
    fn drive_reader(&mut self, r: usize) {
        loop {
            let step = match self.readers[r].active.as_mut() {
                None => return,
                Some(Active::State(s)) => match s.poll() {
                    ReaderStep::Request(req) => Err(req),
                    ReaderStep::Done(out) => Ok(out.map(ReadValue::State)),
                },
                Some(Active::Value { read, .. }) => match read.poll() {
                    ReaderStep::Request(req) => Err(req),
                    ReaderStep::Done(out) => Ok(out.map(ReadValue::Value)),
                },
            };
            match step {
                Err(request) => return self.issue_reader(r, request),
                Ok(result) => {
                    if !self.finish_read(r, result) {
                        return;
                    }
                }
            }
        }
    }

    fn issue_reader(&mut self, r: usize, request: StorageRequest) {
        let issued = self.storage.issue(&mut self.extra_rng, &request);
        let at = Instant(self.now.0 + issued.latency_us);
        let now = self.now;
        self.push(
            0,
            0,
            at,
            EventKind::ReaderStorageDone {
                reader: r,
                request,
                fault: issued.fault,
                start: now,
            },
        );
    }

    /// A reader's request completed: applies it, then answers the reader (a `Transient`
    /// answer is sent again instead).
    pub(super) fn reader_storage_done(
        &mut self,
        r: usize,
        request: StorageRequest,
        fault: Fault,
        start: Instant,
    ) {
        let listed = match &request {
            StorageRequest::List { prefix } => Some(prefix.clone()),
            _ => None,
        };
        let resp = self.complete_request(
            Actor::Reader(r),
            cambiumdb_core::types::ReqId(0),
            request.clone(),
            fault,
            start,
            None,
            true,
        );
        if matches!(
            resp,
            StorageResponse::Get(Err(StorageError::Transient))
                | StorageResponse::List(Err(StorageError::Transient))
        ) {
            return self.issue_reader(r, request);
        }
        let ns = &self.compactor_setup.namespace;
        let slot = &mut self.readers[r];
        if let Some(p) = listed {
            if p == keys::trim_prefix(ns) {
                slot.trim_listed = Some(self.now);
            } else if p == keys::ckpt_prefix(ns) {
                slot.ckpt_listed = Some(self.now);
            }
        }
        match slot.active.as_mut() {
            Some(Active::State(s)) => s.answer(resp),
            Some(Active::Value { read, .. }) => read.answer(resp),
            None => return,
        }
        self.drive_reader(r);
    }

    /// Records reader `r`'s finished read. After a `state_at` that returned a state, a
    /// snapshot reader goes on to read one live value of it: returns true when it did.
    fn finish_read(&mut self, r: usize, result: Result<ReadValue, ReadFailure>) -> bool {
        let slot = &mut self.readers[r];
        let Some(active) = slot.active.take() else {
            return false;
        };
        let (what, coverage) = match &active {
            Active::State(s) => (ReadWhat::StateAt, s.coverage().clone()),
            Active::Value { read, path, entry } => (
                ReadWhat::Value {
                    path: path.clone(),
                    entry: entry.clone(),
                },
                read.coverage().clone(),
            ),
        };
        let next = match (&active, &result, slot.snapshot) {
            (Active::State(_), Ok(ReadValue::State(index)), true) => {
                let ns = &self.compactor_setup.namespace;
                let live: Vec<(Path, Entry)> = index
                    .to_checkpoint(ns)
                    .entries
                    .into_iter()
                    .filter(|(_, e)| e.location != Location::Tombstone)
                    .collect();
                (!live.is_empty()).then(|| {
                    let (path, entry) =
                        live[(self.extra_rng.next_u64() % live.len() as u64) as usize].clone();
                    Active::Value {
                        read: ValueRead::new(ns, slot.seq, &entry),
                        path,
                        entry,
                    }
                })
            }
            _ => None,
        };
        let slot = &mut self.readers[r];
        self.reads.push(ReadRecord {
            reader: r,
            probe: slot.probe,
            seq: slot.seq,
            what,
            started: slot.started,
            finished: self.now,
            result,
            trim_listed: slot.trim_listed,
            ckpt_listed: slot.ckpt_listed,
            coverage,
        });
        let more = next.is_some();
        if more {
            slot.started = self.now;
            slot.trim_listed = None;
            slot.ckpt_listed = None;
        }
        slot.active = next;
        more
    }
}
