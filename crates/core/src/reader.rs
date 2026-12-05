//! Readers (compaction-retention spec section 3.6.6): `state_at` and value reads, and how a
//! failed read is classified. Sans-IO, like the owner and the compactor: the caller executes
//! each [`ReaderStep::Request`] and feeds its response back with [`Reader::answer`]. The engine
//! drives these against its storage, the simulator against its storage model, and the model
//! checker against its model store.
//!
//! # The rule
//!
//! A read that fails (a missing object, a failed check, a broken hash chain) lists `trim/` once
//! and classifies by the largest history marker `G = (F_g, q_g)` and the largest checkpoint
//! marker `K = (F_k, q_k)` of that one listing ([`classify`]):
//!
//! 1. `seq < q_g`: `Trimmed { oldest: q_g }`: history below the floor was deliberately deleted;
//! 2. else, the floor checkpoint `ckpt/F_g-q_g` is not in the reader's last `ckpt/` listing
//!    and `seq < q_k`: thinning deliberately deleted it (spec section 3.6.5),
//!    `Trimmed { oldest: q_k }` (`state_at` only; thinning never deletes values);
//! 3. else, if every re-list of a `state_at` differed from the listing its attempt used:
//!    `Busy` (checkpoints changed faster than the read could fetch; retry, never damage);
//! 4. else: `Corrupt`, the store is damaged.
//!
//! Nothing here depends on the reader's own configuration: a reader with log retention off,
//! or with another `keep_checkpoints`, classifies exactly as the trimmer's own engine does.
//!
//! # `state_at`
//!
//! An attempt lists `ckpt/`, walks down from the newest checkpoint with `last_seq <= seq` past
//! missing or bad ones, and replays the log to `seq`. On failure it re-lists `ckpt/`: when the
//! checkpoints with `last_seq <= seq` differ from those the attempt used, it retries with the
//! new listing, at most [`READ_ATTEMPTS`] attempts in all. Then one `List trim/`, and the rule;
//! when that gives clause 2, one more `List ckpt/` confirms the floor checkpoint is gone
//! (see [`classify`]).
//! This is recovery's re-list rule (ruling R54) with a cap, so a listing that keeps flapping
//! ends `Busy` instead of looping.
use crate::coverage::{Coverage, ReaderItem};
use crate::encoding::{classify_checkpoint, decode_segment_at, segment_hash};
use crate::index::{fetch_for, Index};
use crate::keys::{self, MarkerKind};
use crate::retention::{largest_markers, Markers};
use crate::storage::{Key, StorageError, StorageRequest, StorageResponse};
use crate::types::{Entry, Location, LogStatus, Namespace, SegNo, Seq};
use bytes::Bytes;
use std::ops::Range;

/// Attempts of one `state_at`, each from its own `ckpt/` listing.
pub const READ_ATTEMPTS: u32 = 3;

/// Why a read failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFailure {
    /// History this read needed was deliberately deleted: by garbage collection below the
    /// largest history marker's `last_seq` (`oldest`), or by thinning below the largest
    /// checkpoint marker's (rule clauses 1 and 2).
    Trimmed { oldest: Seq },
    /// The checkpoints a `state_at` at `seq` depends on changed under every one of its
    /// `attempts`. Retry; never damage.
    Busy { seq: Seq, attempts: u32 },
    /// The store is damaged: an object the read needed is missing or fails its check, and no
    /// marker explains it.
    Corrupt(String),
    /// A storage request failed (after the caller's own retries), or answered with the wrong
    /// kind of response.
    Storage(StorageError),
    /// `state_at` was asked for a seq beyond the last committed one the caller knows.
    BeyondLastSeq { requested: Seq, last: Seq },
}

/// What a reader wants next.
#[derive(Debug)]
pub enum ReaderStep<T> {
    /// Execute this and pass its response to [`Reader::answer`]. Polling again before
    /// answering returns the same request.
    Request(StorageRequest),
    /// The read is over. Polling after this is a caller bug and panics.
    Done(Result<T, ReadFailure>),
}

/// A sans-IO read: poll for a request, answer it, until `Done`.
pub trait Reader {
    type Output;
    fn poll(&mut self) -> ReaderStep<Self::Output>;
    fn answer(&mut self, response: StorageResponse);
}

/// What the rule makes of one failed read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Classification {
    /// Deliberately deleted: `by` names the kind of the marker that proves it (clause 1 for
    /// `History`, clause 2 for `Checkpoint`).
    Trimmed { oldest: Seq, by: MarkerKind },
    /// Clause 3: the listing changed under every attempt.
    Busy,
    /// Clause 4: damage.
    Corrupt,
}

/// The rule (module docs; spec section 3.6.6) for a read at `seq` that failed.
///
/// `markers` are the largest of one `trim/` listing made after the failure. `last_listing` is
/// the read's last `ckpt/` listing, as `(segment, last_seq)`; `None` for a value read, to
/// which clause 2 does not apply. `changed_every_attempt` is true when a `state_at` stopped
/// because every re-list differed, not because one was stable.
///
/// Clause 2 is exact only when `last_listing` was taken after the `trim/` List (ruling R58):
/// the history marker names a checkpoint that existed before the marker was put, so its
/// absence from a later listing proves it was deleted. An earlier listing can lack it because
/// it was not written yet (a lagging compactor's older checkpoint, then its GC floor).
/// `StateReader` therefore classifies with its re-list first and, only when that gives
/// clause 2, lists `ckpt/` once more and classifies again with the new listing; if that
/// listing's qualifying checkpoints differ from the re-list's, it retries instead (or is
/// `Busy` once its attempts are spent: ruling R60).
pub fn classify(
    seq: Seq,
    markers: Markers,
    last_listing: Option<&[(SegNo, Seq)]>,
    changed_every_attempt: bool,
) -> Classification {
    #[cfg(feature = "mutation-testing")]
    if crate::mutation::on(crate::mutation::Mutation::ReaderIgnoresMarker) {
        return Classification::Corrupt;
    }
    if let Some((f_g, q_g)) = markers.history {
        let bound = q_g;
        #[cfg(feature = "mutation-testing")]
        let bound = if crate::mutation::on(crate::mutation::Mutation::ReaderTrimmedAbove) {
            Seq(f_g.0)
        } else {
            bound
        };
        if seq < bound {
            return Classification::Trimmed {
                oldest: q_g,
                by: MarkerKind::History,
            };
        }
        if let (Some(listing), Some((_, q_k))) = (last_listing, markers.checkpoint) {
            if !listing.contains(&(f_g, q_g)) && seq < q_k {
                return Classification::Trimmed {
                    oldest: q_k,
                    by: MarkerKind::Checkpoint,
                };
            }
        }
    }
    if changed_every_attempt {
        Classification::Busy
    } else {
        Classification::Corrupt
    }
}

fn mismatched() -> ReadFailure {
    ReadFailure::Storage(StorageError::Permanent(
        "response kind does not match request".into(),
    ))
}

/// The checkpoints a `ckpt/` listing names, ascending and without duplicates.
fn parse_listing(listed: &[Key]) -> Vec<(SegNo, Seq)> {
    let mut found: Vec<(SegNo, Seq)> = listed.iter().filter_map(keys::parse_ckpt).collect();
    found.sort_unstable();
    found.dedup();
    found
}

/// The checkpoints of an ascending listing with `last_seq <= seq`.
fn qualifying(listing: &[(SegNo, Seq)], seq: Seq) -> &[(SegNo, Seq)] {
    &listing[..listing.partition_point(|(_, last)| *last <= seq)]
}

/// Records the outcome of a classification.
fn record(coverage: &mut Coverage, c: Classification) {
    coverage.record_reader(match c {
        Classification::Trimmed {
            by: MarkerKind::History,
            ..
        } => ReaderItem::TrimmedByHistory,
        Classification::Trimmed {
            by: MarkerKind::Checkpoint,
            ..
        } => ReaderItem::TrimmedByCheckpoint,
        Classification::Busy => ReaderItem::Busy,
        Classification::Corrupt => ReaderItem::Corrupt,
    });
}

// ---- state_at -------------------------------------------------------------------------------

enum Phase {
    /// The first `ckpt/` List.
    List,
    /// Getting `listing[remaining - 1]`, walking down the qualifying checkpoints.
    Checkpoint {
        remaining: usize,
    },
    /// Getting the log slot after `index`.
    Replay {
        index: Index,
    },
    /// The attempt failed: re-listing `ckpt/`.
    Relist {
        failure: String,
    },
    /// Listing `trim/` to classify `failure`.
    Trim {
        failure: String,
        busy: bool,
    },
    /// Clause 2 held against the re-list: listing `ckpt/` again, after the `trim/` List, to
    /// confirm the floor checkpoint is gone (ruling R58).
    Confirm {
        failure: String,
        busy: bool,
        markers: Markers,
    },
    Done,
}

/// The committed state as of one seq, rebuilt from storage (module docs).
pub struct StateReader {
    ns: Namespace,
    seq: Seq,
    /// Attempts started.
    attempts: u32,
    /// The listing the current attempt uses (after a failure, the latest re-list).
    listing: Vec<(SegNo, Seq)>,
    phase: Phase,
    out: Option<Result<Index, ReadFailure>>,
    skipped: Vec<String>,
    coverage: Coverage,
}

impl StateReader {
    /// A `state_at(seq)` of `ns`, whose last committed seq the caller knows to be `last`.
    pub fn new(ns: &Namespace, seq: Seq, last: Seq) -> StateReader {
        let mut r = StateReader {
            ns: ns.clone(),
            seq,
            attempts: 0,
            listing: Vec::new(),
            phase: Phase::List,
            out: None,
            skipped: Vec::new(),
            coverage: Coverage::default(),
        };
        if seq > last {
            r.finish(Err(ReadFailure::BeyondLastSeq {
                requested: seq,
                last,
            }));
        }
        r
    }

    /// Why each checkpoint this read skipped was bad (missing, undecodable, misnamed).
    pub fn skipped_checkpoints(&self) -> &[String] {
        &self.skipped
    }

    /// The reader items this read reached.
    pub fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    fn finish(&mut self, out: Result<Index, ReadFailure>) {
        self.phase = Phase::Done;
        self.out = Some(out);
    }

    fn start_attempt(&mut self) {
        self.attempts += 1;
        let remaining = qualifying(&self.listing, self.seq).len();
        self.next_checkpoint(remaining);
    }

    /// Gets the newest untried qualifying checkpoint; with none left, replays from `log/1`.
    fn next_checkpoint(&mut self, remaining: usize) {
        if remaining == 0 {
            self.replay_from(Index::empty());
        } else {
            self.phase = Phase::Checkpoint { remaining };
        }
    }

    fn replay_from(&mut self, index: Index) {
        if index.last_seq() >= self.seq {
            self.finish(Ok(index));
        } else {
            self.phase = Phase::Replay { index };
        }
    }

    fn fail(&mut self, failure: String) {
        self.phase = Phase::Relist { failure };
    }

    /// Applies the segment read from `log/<s>` to `index`, cut at `seq`.
    fn apply(&self, index: &mut Index, s: SegNo, bytes: &[u8]) -> Result<(), String> {
        let seg = decode_segment_at(&self.ns, s.0, bytes)?;
        if seg.header.last_seq <= self.seq {
            return index
                .apply_chained(&seg, segment_hash(bytes))
                .map_err(|e| e.reason);
        }
        // `seq` is inside this segment: apply only the entries up to it. Committed seqs ascend
        // in entry order, so everything from the first one beyond `seq` is cut.
        if seg.header.prev_hash != index.last_hash() {
            return Err(format!("prev_hash mismatch at segment {}", s.0));
        }
        let mut cut = seg;
        let end = cut
            .entries
            .iter()
            .position(|e| matches!(e.status, LogStatus::Committed { seq: c } if c > self.seq))
            .unwrap_or(cut.entries.len());
        cut.entries.truncate(end);
        cut.header.last_seq = self.seq;
        index.apply_segment(&cut).map_err(|e| e.reason)
    }

    fn on_relist(&mut self, failure: String, relisted: Vec<(SegNo, Seq)>) {
        let changed = qualifying(&relisted, self.seq) != qualifying(&self.listing, self.seq);
        self.listing = relisted;
        if changed && self.attempts < READ_ATTEMPTS {
            self.coverage.record_reader(ReaderItem::Retried);
            return self.start_attempt();
        }
        self.phase = Phase::Trim {
            failure,
            busy: changed,
        };
    }

    fn on_trim(&mut self, failure: String, busy: bool, listed: &[Key]) {
        let markers = largest_markers(listed);
        match classify(self.seq, markers, Some(&self.listing), busy) {
            Classification::Trimmed {
                by: MarkerKind::Checkpoint,
                ..
            } => {
                self.phase = Phase::Confirm {
                    failure,
                    busy,
                    markers,
                }
            }
            c => self.classified(c, failure),
        }
    }

    /// The confirming listing (ruling R58). When its qualifying checkpoints differ from the
    /// re-list's, the read had other checkpoints to try (a lagging compactor wrote an older
    /// one after the re-list): that counts as a changed listing, so the read retries while
    /// attempts remain and is otherwise `Busy`, never classified on it (ruling R60).
    fn on_confirm(
        &mut self,
        failure: String,
        busy: bool,
        markers: Markers,
        confirmed: Vec<(SegNo, Seq)>,
    ) {
        let changed = qualifying(&confirmed, self.seq) != qualifying(&self.listing, self.seq);
        self.listing = confirmed;
        if changed && self.attempts < READ_ATTEMPTS {
            self.coverage.record_reader(ReaderItem::Retried);
            return self.start_attempt();
        }
        let c = if changed {
            Classification::Busy
        } else {
            classify(self.seq, markers, Some(&self.listing), busy)
        };
        self.classified(c, failure);
    }

    fn classified(&mut self, c: Classification, failure: String) {
        record(&mut self.coverage, c);
        let failure = if self.skipped.is_empty() {
            failure
        } else {
            format!(
                "{failure}; skipped checkpoints: {}",
                self.skipped.join("; ")
            )
        };
        self.finish(Err(match c {
            Classification::Trimmed { oldest, .. } => ReadFailure::Trimmed { oldest },
            Classification::Busy => ReadFailure::Busy {
                seq: self.seq,
                attempts: self.attempts,
            },
            Classification::Corrupt => ReadFailure::Corrupt(failure),
        }));
    }
}

impl Reader for StateReader {
    type Output = Index;

    fn poll(&mut self) -> ReaderStep<Index> {
        let req = match &self.phase {
            Phase::List | Phase::Relist { .. } | Phase::Confirm { .. } => StorageRequest::List {
                prefix: keys::ckpt_prefix(&self.ns),
            },
            Phase::Checkpoint { remaining } => {
                let (s, last) = self.listing[remaining - 1];
                StorageRequest::Get {
                    key: keys::ckpt(&self.ns, s, last),
                    range: None,
                }
            }
            Phase::Replay { index } => StorageRequest::Get {
                key: keys::log(&self.ns, SegNo(index.last_segment().0 + 1)),
                range: None,
            },
            Phase::Trim { .. } => StorageRequest::List {
                prefix: keys::trim_prefix(&self.ns),
            },
            Phase::Done => {
                return ReaderStep::Done(self.out.take().expect("StateReader polled after Done"))
            }
        };
        ReaderStep::Request(req)
    }

    fn answer(&mut self, response: StorageResponse) {
        match (std::mem::replace(&mut self.phase, Phase::Done), response) {
            (Phase::Done, _) => {}
            (_, StorageResponse::List(Err(e)) | StorageResponse::Get(Err(e))) => {
                self.finish(Err(ReadFailure::Storage(e)))
            }
            (Phase::List, StorageResponse::List(Ok(listed))) => {
                self.listing = parse_listing(&listed);
                self.start_attempt();
            }
            (Phase::Checkpoint { remaining }, StorageResponse::Get(Ok(got))) => {
                let (s, last) = self.listing[remaining - 1];
                match classify_checkpoint(&self.ns, s, last, got.as_deref()) {
                    Ok(ck) => self.replay_from(Index::from_checkpoint(&ck)),
                    Err(reason) => {
                        self.skipped.push(reason);
                        self.next_checkpoint(remaining - 1);
                    }
                }
            }
            (Phase::Replay { mut index }, StorageResponse::Get(Ok(got))) => {
                let s = SegNo(index.last_segment().0 + 1);
                let Some(bytes) = got else {
                    return self.fail(format!("{} is missing", keys::log(&self.ns, s).as_str()));
                };
                match self.apply(&mut index, s, &bytes) {
                    Ok(()) => self.replay_from(index),
                    Err(reason) => self.fail(reason),
                }
            }
            (Phase::Relist { failure }, StorageResponse::List(Ok(listed))) => {
                self.on_relist(failure, parse_listing(&listed))
            }
            (Phase::Trim { failure, busy }, StorageResponse::List(Ok(listed))) => {
                self.on_trim(failure, busy, &listed)
            }
            (
                Phase::Confirm {
                    failure,
                    busy,
                    markers,
                },
                StorageResponse::List(Ok(listed)),
            ) => self.on_confirm(failure, busy, markers, parse_listing(&listed)),
            _ => self.finish(Err(mismatched())),
        }
    }
}

// ---- value reads ----------------------------------------------------------------------------

enum ValuePhase {
    Get,
    Trim { failure: String },
    Done,
}

/// One entry's bytes, checked, as of a seq: a snapshot's own seq, or for a live read the
/// owner's index `last_seq`. A failure lists `trim/` once: `Trimmed` when `seq` is below the
/// largest history marker's `last_seq`, else `Corrupt` (clause 2 does not apply: thinning
/// never deletes values).
pub struct ValueRead {
    seq: Seq,
    entry: Entry,
    /// `None` for a tombstone.
    fetch: Option<(Key, Option<Range<u64>>)>,
    trim_prefix: Key,
    phase: ValuePhase,
    out: Option<Result<Option<Bytes>, ReadFailure>>,
    coverage: Coverage,
}

impl ValueRead {
    /// Reads `entry`'s content (inline: a ranged Get of its segment; blob: the whole blob,
    /// checked against its hash). A tombstone is `Ok(None)` at once.
    pub fn new(ns: &Namespace, seq: Seq, entry: &Entry) -> ValueRead {
        let fetch = fetch_for(ns, entry);
        let mut r = ValueRead {
            seq,
            entry: entry.clone(),
            trim_prefix: keys::trim_prefix(ns),
            phase: ValuePhase::Get,
            fetch,
            out: None,
            coverage: Coverage::default(),
        };
        if r.fetch.is_none() {
            r.finish(Ok(None));
        }
        r
    }

    /// The reader items this read reached.
    pub fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    /// The object and byte range this read Gets (`index::fetch_for`); `None` for a tombstone.
    pub fn fetch(&self) -> Option<&(Key, Option<Range<u64>>)> {
        self.fetch.as_ref()
    }

    fn finish(&mut self, out: Result<Option<Bytes>, ReadFailure>) {
        self.phase = ValuePhase::Done;
        self.out = Some(out);
    }

    /// `bytes` as the entry says they are, or why not.
    fn check(&self, key: &Key, bytes: &[u8]) -> Result<(), String> {
        if bytes.len() as u64 != self.entry.size {
            return Err(format!(
                "{} returned {} bytes, entry says {}",
                key.as_str(),
                bytes.len(),
                self.entry.size
            ));
        }
        match &self.entry.location {
            Location::Blob { hash, .. } if segment_hash(bytes) != *hash => {
                Err(format!("{} does not match its hash", key.as_str()))
            }
            Location::Inline {
                segment,
                range,
                crc32c,
            } if crc32c::crc32c(bytes) != *crc32c => Err(format!(
                "log segment {} inline range {range:?} fails its CRC32C",
                segment.0
            )),
            _ => Ok(()),
        }
    }
}

impl Reader for ValueRead {
    type Output = Option<Bytes>;

    fn poll(&mut self) -> ReaderStep<Option<Bytes>> {
        match (&self.phase, &self.fetch) {
            (ValuePhase::Get, Some((key, range))) => ReaderStep::Request(StorageRequest::Get {
                key: key.clone(),
                range: range.clone(),
            }),
            (ValuePhase::Trim { .. }, _) => ReaderStep::Request(StorageRequest::List {
                prefix: self.trim_prefix.clone(),
            }),
            _ => ReaderStep::Done(self.out.take().expect("ValueRead polled after Done")),
        }
    }

    fn answer(&mut self, response: StorageResponse) {
        match (
            std::mem::replace(&mut self.phase, ValuePhase::Done),
            response,
        ) {
            (ValuePhase::Done, _) => {}
            (_, StorageResponse::Get(Err(e)) | StorageResponse::List(Err(e))) => {
                self.finish(Err(ReadFailure::Storage(e)))
            }
            (ValuePhase::Get, StorageResponse::Get(Ok(got))) => {
                let Some((key, _)) = &self.fetch else {
                    return self.finish(Ok(None));
                };
                let checked = match got {
                    None => Err(format!("{} is missing", key.as_str())),
                    Some(bytes) => self.check(key, &bytes).map(|()| bytes),
                };
                match checked {
                    Ok(bytes) => self.finish(Ok(Some(bytes))),
                    Err(failure) => self.phase = ValuePhase::Trim { failure },
                }
            }
            (ValuePhase::Trim { failure }, StorageResponse::List(Ok(listed))) => {
                let c = classify(self.seq, largest_markers(&listed), None, false);
                record(&mut self.coverage, c);
                self.finish(Err(match c {
                    Classification::Trimmed { oldest, .. } => ReadFailure::Trimmed { oldest },
                    Classification::Busy | Classification::Corrupt => ReadFailure::Corrupt(failure),
                }));
            }
            _ => self.finish(Err(mismatched())),
        }
    }
}
