//! The five safety properties and two model self-checks, evaluated on every state, and
//! reachability checks showing that the situations they speak about occur. They read the state
//! (acks and storage) and, for some checks, the model's bounds, so any model over [`State`] can
//! use them; the log is decoded with `encoding::decode_segment` (memoised per thread by its
//! bytes, see [`crate::memo`]).
use crate::memo;
use crate::model::{namespace, Ack, HasBounds, State};
use cambiumdb_core::encoding::decode_summary;
use cambiumdb_core::keys;
use cambiumdb_core::types::{Epoch, LogStatus, OpId, Outcome, SegNo, Segment};
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

pub const COMMITTED_ACKS_IN_LOG: &str = "committed acks are in the log once, at their seq";
pub const ONE_OP_PER_SEQ: &str = "no two owners ack different ops at one seq";
pub const EPOCHS_MONOTONIC: &str = "epochs never decrease along the log";
pub const FENCED_NEVER_COMMITS: &str = "fenced owners never ack Committed afterwards";
/// Model self-check, not a property of the owner: the model's own atomic compactor writes
/// checkpoints from the same replay, so this fails only if the model or its memos are wrong.
pub const CHECKPOINTS_MATCH_LOG: &str =
    "model self-check: checkpoints equal the replay of the log, summaries match their key";
/// Model self-check, not a property of the owner: the model's `Thin` keeps the newest by
/// construction.
pub const NEWEST_CHECKPOINT_KEPT: &str =
    "model self-check: thinning never deletes the newest checkpoint";
pub const EXACTLY_ONCE: &str = "one op_id commits at most once and its acks agree";

/// The safety properties and model self-checks (`always`) and the reachability checks
/// (`sometimes`), for any model over [`State`] (the tests wrap [`crate::model::OwnerModel`]).
/// `assert_properties` fails if a reachability check never finds an example, so a bound change
/// that makes a safety property vacuous is noticed.
pub fn properties<M: Model<State = State> + HasBounds>() -> Vec<Property<M>> {
    vec![
        Property::always(COMMITTED_ACKS_IN_LOG, |_, s| committed_acks_in_log(s)),
        Property::always(ONE_OP_PER_SEQ, |_, s| one_op_per_seq(s)),
        Property::always(EPOCHS_MONOTONIC, |_, s| epochs_monotonic(s)),
        Property::always(FENCED_NEVER_COMMITS, |_, s| fenced_never_commits(s)),
        Property::always(EXACTLY_ONCE, |_, s| exactly_once(s)),
        Property::always(CHECKPOINTS_MATCH_LOG, |_, s| checkpoints_match_log(s)),
        Property::always(NEWEST_CHECKPOINT_KEPT, |_, s| newest_checkpoint_kept(s)),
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
        // The checkpoint checks are required only when the bounds allow a checkpoint.
        Property::sometimes("reach: a checkpoint is written", |m: &M, s: &State| {
            m.bounds().checkpoints == 0 || s.newest_ckpt > 0
        }),
        Property::sometimes(
            "reach: a checkpoint present without its summary",
            |m: &M, s: &State| {
                m.bounds().checkpoints == 0 || checkpoint_keys(s).any(|(n, _, _)| !s.has_summary(n))
            },
        ),
        Property::sometimes(
            "reach: a checkpoint with its summary",
            |m: &M, s: &State| {
                m.bounds().checkpoints == 0 || checkpoint_keys(s).any(|(n, _, _)| s.has_summary(n))
            },
        ),
        Property::sometimes("reach: a checkpoint is thinned", |m: &M, s: &State| {
            m.bounds().checkpoints < 2 || s.thinned
        }),
        // What the checkpoint bounds are for: a restarted owner recovers from the compactor's
        // checkpoint. Needs a checkpoint and a crash (owners start before any checkpoint).
        Property::sometimes("reach: an owner loads a checkpoint", |m: &M, s: &State| {
            m.bounds().checkpoints == 0 || m.bounds().crashes == 0 || s.ckpt_loaded
        }),
        Property::sometimes("reach: the top log slot is written", |m: &M, s: &State| {
            s.storage
                .contains_key(&keys::log(&namespace(), SegNo(m.bounds().slots)))
        }),
        Property::sometimes("reach: an orphaned put lands", |_, s: &State| {
            s.orphan_landed
        }),
        Property::sometimes("reach: an ack after Closed(Fenced)", |_, s: &State| {
            acks(s).any(|a| a.after_fenced)
        }),
    ]
}

/// Every log segment in slot order. Anything that does not decode is a violation of every
/// property that reads the log, so it decodes as `None`.
fn log(state: &State) -> Vec<Option<Rc<Segment>>> {
    let prefix = keys::log_prefix(&namespace());
    state
        .storage
        .range(prefix.clone()..)
        .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
        .map(|(_, b)| memo::segment(b))
        .collect()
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
