//! The safety properties (five, and two more for log retention) and two model self-checks,
//! evaluated on every state, and reachability checks showing that the situations they speak
//! about occur. They read the state (acks, storage and its history) and, for some checks, the
//! model's bounds, so any model over [`State`] can use them; the log is read from its history
//! (`State::history_log`, the first object that landed at each log key), and decoded with
//! `encoding::decode_segment` (memoised per thread by its bytes, see [`crate::memo`]).
use crate::memo;
use crate::model::{is_log, namespace, Ack, Bounds, HasBounds, State};
use cambiumdb_core::encoding::decode_summary;
use cambiumdb_core::keys;
use cambiumdb_core::types::{Epoch, LogStatus, OpId, Outcome, SegNo, Segment};
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

pub const COMMITTED_ACKS_IN_LOG: &str = "committed acks are in history once, at their seq";
pub const ONE_OP_PER_SEQ: &str = "no two owners ack different ops at one seq";
pub const EPOCHS_MONOTONIC: &str = "epochs never decrease along the log";
pub const FENCED_NEVER_COMMITS: &str = "fenced owners never ack Committed afterwards";
/// Model self-check, not a property of the owner: the model's own atomic compactor writes
/// checkpoints from the same replay, so this fails only if the model or its memos are wrong.
pub const CHECKPOINTS_MATCH_LOG: &str =
    "model self-check: checkpoints equal the replay of the log, summaries match their key";
/// A self-check of the model's `Thin`, which keeps the newest by construction; with log
/// retention on, a check of core's GC planning (`retention::plan_range`).
pub const NEWEST_CHECKPOINT_KEPT: &str = "the newest checkpoint is never deleted";
pub const EXACTLY_ONCE: &str = "one op_id commits at most once and its acks agree";
/// Resurrection (spec section 3.2, rule 2): a put may land in a slot GC deleted only as a stale
/// owner's empty fence, which its witness then abandons. A byte-identical refill (an owner
/// re-putting the very segment that first landed there) is not a resurrection.
pub const JUNK_ONLY_IN_HOLES: &str = "a Created put at a previously occupied log key is an \
    empty fence whose owner acks nothing definitive before restarting recovery";
pub const KEPT_FENCES_KEPT: &str = "kept fences are never deleted";
/// Ruling R36: the floor's own slot `log/F` is never deleted (nor anything above it), so a hole
/// is always strictly below a checkpoint a witness sees.
pub const FLOOR_SLOT_KEPT: &str =
    "GC deletes log slots only strictly below the floor it chose (log/F is kept)";
/// The reachability check that needs a crash or a fault to orphan a put.
pub const ORPHAN_LANDS: &str = "reach: an orphaned put lands";
/// Rule 1 across a GC hole (a reachability check).
pub const STALE_PUT_AT_KEPT_FENCE: &str = "reach: a lower-epoch owner's segment put is \
    answered AlreadyExists at a kept fence after a delete below it";

/// The safety properties and model self-checks (`always`) and the reachability checks
/// (`sometimes`), for any model over [`State`] (the tests wrap [`crate::model::OwnerModel`]).
/// `assert_properties` fails if a reachability check never finds an example, so a bound change
/// that makes a safety property vacuous is noticed.
///
/// A reachability check is listed only when `bounds` allow its situation (a checkpoint, a
/// crash, log retention): the checker evaluates every `sometimes` in every state and records
/// each one that holds (a map insert and a path clone), so trivially true checks were not free.
pub fn properties<M: Model<State = State> + HasBounds>(bounds: &Bounds) -> Vec<Property<M>> {
    let mut properties = vec![
        Property::always(COMMITTED_ACKS_IN_LOG, |_, s| committed_acks_in_log(s)),
        Property::always(ONE_OP_PER_SEQ, |_, s| one_op_per_seq(s)),
        Property::always(EPOCHS_MONOTONIC, |_, s| epochs_monotonic(s)),
        Property::always(FENCED_NEVER_COMMITS, |_, s| fenced_never_commits(s)),
        Property::always(EXACTLY_ONCE, |_, s| exactly_once(s)),
        Property::always(CHECKPOINTS_MATCH_LOG, |_, s| checkpoints_match_log(s)),
        Property::always(NEWEST_CHECKPOINT_KEPT, |_, s| newest_checkpoint_kept(s)),
        Property::always(JUNK_ONLY_IN_HOLES, |_, s| junk_only_in_holes(s)),
        Property::always(KEPT_FENCES_KEPT, |_, s| kept_fences_kept(s)),
        Property::always(FLOOR_SLOT_KEPT, |_, s| floor_slot_kept(s)),
        Property::sometimes("reach: a Committed ack", |_, s: &State| {
            acks(s).any(|a| matches!(a.outcome, Outcome::Committed { .. }))
        }),
        Property::sometimes("reach: a Conflict ack", |_, s: &State| {
            acks(s).any(|a| matches!(a.outcome, Outcome::Conflict { .. }))
        }),
        Property::sometimes(
            "reach: one op_id acked definitively twice",
            |_, s: &State| {
                let mut seen = BTreeSet::new();
                acks(s)
                    .filter(|a| {
                        matches!(
                            a.outcome,
                            Outcome::Committed { .. } | Outcome::Conflict { .. }
                        )
                    })
                    .any(|a| !seen.insert(a.op_id))
            },
        ),
        Property::sometimes("reach: the top log slot is written", |m: &M, s: &State| {
            s.storage
                .contains_key(&keys::log(&namespace(), SegNo(m.bounds().slots)))
        }),
        Property::sometimes(ORPHAN_LANDS, |_, s: &State| s.orphan_landed),
        Property::sometimes("reach: an ack after Closed(Fenced)", |_, s: &State| {
            acks(s).any(|a| a.after_fenced)
        }),
    ];
    if bounds.checkpoints > 0 {
        properties.extend([
            Property::sometimes("reach: a checkpoint is written", |_, s: &State| {
                s.newest_ckpt > 0
            }),
            Property::sometimes(
                "reach: a checkpoint present without its summary",
                |_, s: &State| checkpoint_keys(s).any(|(n, _, _)| !s.has_summary(n)),
            ),
            Property::sometimes("reach: a checkpoint with its summary", |_, s: &State| {
                checkpoint_keys(s).any(|(n, _, _)| s.has_summary(n))
            }),
        ]);
    }
    if bounds.checkpoints > 1 {
        properties.push(Property::sometimes(
            "reach: a checkpoint is thinned",
            |_, s: &State| s.thinned,
        ));
    }
    // What the checkpoint bounds are for: a restarted owner recovers from the compactor's
    // checkpoint. Needs a checkpoint and a crash (owners start before any checkpoint).
    if bounds.checkpoints > 0 && bounds.crashes > 0 {
        properties.push(Property::sometimes(
            "reach: an owner loads a checkpoint",
            |_, s: &State| s.ckpt_loaded,
        ));
    }
    if bounds.keep.is_some() {
        properties.extend([
            Property::sometimes("reach: a delete happened", |_, s: &State| {
                !s.ever_deleted.is_empty()
            }),
            Property::sometimes("reach: a junk fence lands in a GC hole", |_, s: &State| {
                refilled(s).next().is_some()
            }),
            Property::sometimes(
                "reach: T27, the fence witness restarts recovery",
                |_, s: &State| s.reached.fence_witness,
            ),
        ]);
        // At the trim bounds the stale serving owner needs two checkpoints, and the junk
        // replay a crash (a third owner): see `Bounds::trim_ci_two_checkpoints` and the README.
        if bounds.checkpoints > 1 {
            properties.push(Property::sometimes(
                STALE_PUT_AT_KEPT_FENCE,
                |_, s: &State| s.reached.stale_put_at_kept_fence,
            ));
        }
        if bounds.crashes > 0 {
            properties.extend([
                Property::sometimes(
                    "reach: a recovering owner reads another owner's junk fence",
                    |_, s: &State| s.reached.junk_replayed,
                ),
                Property::sometimes(
                    "reach: T28, the break witness restarts recovery",
                    |_, s: &State| s.reached.break_witness,
                ),
            ]);
        }
    }
    properties
}

/// Every log segment in history, in slot order. Anything that does not decode is a violation
/// of every property that reads the log, so it decodes as `None`.
fn log(state: &State) -> Vec<Option<Rc<Segment>>> {
    state.history_log().into_iter().map(memo::segment).collect()
}

/// The stored log objects that differ from the first one that landed at their key: puts that
/// refilled a slot GC deleted.
fn refilled(state: &State) -> impl Iterator<Item = &bytes::Bytes> {
    let prefix = keys::log_prefix(&namespace());
    state
        .storage
        .range(prefix.clone()..)
        .take_while(move |(k, _)| k.as_str().starts_with(prefix.as_str()))
        .filter(|(k, b)| state.differs_from_history(k, b))
        .map(|(_, b)| b)
}

/// Every refill is an empty fence, and no owner acks definitively (`Committed` or `Conflict`)
/// between its put refilling a slot and restarting recovery (the model marks such acks
/// `on_junk_fence`; ruling R44: the spec's "never acks", where the brief said "no Committed").
/// `NotCommitted` and a closing owner's `Unknown` stay allowed: they claim nothing. A refill
/// another owner's orphaned put made is checked for its content only: that owner crashed, closed,
/// or abandoned the put.
fn junk_only_in_holes(state: &State) -> bool {
    // Nothing deleted yet: no slot was ever refilled, and no ack is marked.
    if state.history.is_empty() {
        return true;
    }
    let fences = refilled(state).all(|b| memo::segment(b).is_some_and(|s| s.entries.is_empty()));
    fences
        && acks(state).all(|a| {
            !(a.on_junk_fence
                && matches!(
                    a.outcome,
                    Outcome::Committed { .. } | Outcome::Conflict { .. }
                ))
        })
}

/// Every pending log delete is strictly below the floor of the pass that planned it (passes run
/// one at a time, so the pending deletes all come from the last one).
fn floor_slot_kept(state: &State) -> bool {
    let Some(floor) = state.gc_floor_segment() else {
        return state.pending_deletes.is_empty();
    };
    state
        .pending_deletes
        .iter()
        .filter(|k| is_log(k))
        .filter_map(keys::parse_number)
        .all(|slot| slot < floor)
}

/// No deleted log key held, in history, the first segment of its epoch.
fn kept_fences_kept(state: &State) -> bool {
    state
        .ever_deleted
        .iter()
        .filter(|k| is_log(k))
        .filter_map(keys::parse_number)
        .all(|slot| !state.epoch_start(slot))
}

fn acks(state: &State) -> impl Iterator<Item = &Ack> {
    state.slots.iter().flat_map(|s| &s.acks)
}

/// The seqs at which `op_id` is logged `Committed`, or `None` if the log does not decode.
fn committed_at(log: &[Option<Rc<Segment>>], op_id: &OpId) -> Option<Vec<u64>> {
    let mut seqs = Vec::new();
    for seg in log {
        for e in &seg.as_ref()?.entries {
            if let (true, LogStatus::Committed { seq }) = (&e.op_id == op_id, &e.status) {
                seqs.push(seq.0);
            }
        }
    }
    Some(seqs)
}

fn committed_acks_in_log(state: &State) -> bool {
    let log = log(state);
    acks(state).all(|a| match a.outcome {
        Outcome::Committed { seq } => committed_at(&log, &a.op_id) == Some(vec![seq.0]),
        _ => true,
    })
}

fn one_op_per_seq(state: &State) -> bool {
    let mut by_seq: BTreeMap<u64, OpId> = BTreeMap::new();
    acks(state).all(|a| match a.outcome {
        Outcome::Committed { seq } => *by_seq.entry(seq.0).or_insert(a.op_id) == a.op_id,
        _ => true,
    })
}

fn epochs_monotonic(state: &State) -> bool {
    let mut last = Epoch(0);
    log(state).iter().all(|seg| match seg {
        Some(seg) if seg.header.epoch >= last => {
            last = seg.header.epoch;
            true
        }
        _ => false,
    })
}

fn fenced_never_commits(state: &State) -> bool {
    acks(state).all(|a| !(a.after_fenced && matches!(a.outcome, Outcome::Committed { .. })))
}

fn exactly_once(state: &State) -> bool {
    let mut committed = BTreeSet::new();
    let logged_once = log(state).iter().all(|seg| {
        seg.as_ref().is_some_and(|seg| {
            seg.entries.iter().all(|e| {
                !matches!(e.status, LogStatus::Committed { .. }) || committed.insert(e.op_id)
            })
        })
    });
    let mut definitive: BTreeMap<OpId, &Outcome> = BTreeMap::new();
    let agree = acks(state).all(|a| match a.outcome {
        Outcome::Committed { .. } | Outcome::Conflict { .. } => {
            *definitive.entry(a.op_id).or_insert(&a.outcome) == &a.outcome
        }
        _ => true,
    });
    logged_once && agree
}

/// The stored checkpoints as (segment, last_seq, bytes), by the key.
fn checkpoint_keys(
    state: &State,
) -> impl Iterator<Item = (u64, cambiumdb_core::types::Seq, &bytes::Bytes)> {
    let prefix = keys::ckpt_prefix(&namespace());
    state
        .storage
        .range(prefix.clone()..)
        .take_while(move |(k, _)| k.as_str().starts_with(prefix.as_str()))
        .filter_map(|(k, b)| keys::parse_ckpt(k).map(|(s, q)| (s.0, q, b)))
}

/// Each checkpoint equals the replay of `log/1..=n` (the model never truncates the log), and
/// each summary decodes to the segment and last seq its key names and, while its checkpoint is
/// stored, that checkpoint's sha256. A summary may outlive its checkpoint: the real compactor
/// deletes the checkpoint first, so a crash between the two deletes leaves it behind.
fn checkpoints_match_log(state: &State) -> bool {
    let ns = namespace();
    let ckpts_ok = checkpoint_keys(state).all(|(n, seq, bytes)| {
        state.checkpoint_at(n).as_ref() == Some(bytes)
            && memo::checkpoint_facts(bytes).is_some_and(|f| f.segment.0 == n && f.last_seq == seq)
    });
    let prefix = keys::sum_prefix(&ns);
    let sums_ok = state
        .storage
        .range(prefix.clone()..)
        .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
        .all(|(k, b)| {
            let Some((seg, seq)) = keys::parse_sum(k) else {
                return false;
            };
            let stored = state
                .checkpoint_key(seg.0)
                .and_then(|key| state.storage.get(&key));
            let sha = match stored {
                None => None,
                Some(ck) => match memo::checkpoint_facts(ck) {
                    Some(f) => Some(f.sha256),
                    None => return false,
                },
            };
            decode_summary(b).is_ok_and(|s| {
                s.segment == seg
                    && s.last_seq == seq
                    && sha.is_none_or(|sha| s.checkpoint_sha256 == sha)
            })
        });
    ckpts_ok && sums_ok
}

fn newest_checkpoint_kept(state: &State) -> bool {
    state.newest_ckpt == 0 || state.checkpoint_key(state.newest_ckpt).is_some()
}
