//! The five safety properties, evaluated on every state, and reachability checks showing that
//! the situations they speak about occur. They read the state (acks and storage) and, for one
//! check, the model's bounds, so any model over [`State`] can use them; the log is decoded with
//! `encoding::decode_segment`.
use crate::model::{namespace, Ack, HasBounds, State};
use cambiumdb_core::encoding::decode_segment;
use cambiumdb_core::keys;
use cambiumdb_core::types::{Epoch, LogStatus, OpId, Outcome, SegNo, Segment};
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

pub const COMMITTED_ACKS_IN_LOG: &str = "committed acks are in the log once, at their seq";
pub const ONE_OP_PER_SEQ: &str = "no two owners ack different ops at one seq";
pub const EPOCHS_MONOTONIC: &str = "epochs never decrease along the log";
pub const FENCED_NEVER_COMMITS: &str = "fenced owners never ack Committed afterwards";
pub const EXACTLY_ONCE: &str = "one op_id commits at most once and its acks agree";

/// The safety properties (`always`) and the reachability checks (`sometimes`), for any model
/// over [`State`] (the tests wrap [`crate::model::OwnerModel`]). `assert_properties` fails if
/// a reachability check never finds an example, so a bound change that makes a safety property
/// vacuous is noticed.
pub fn properties<M: Model<State = State> + HasBounds>() -> Vec<Property<M>> {
    vec![
        Property::always(COMMITTED_ACKS_IN_LOG, |_, s| committed_acks_in_log(s)),
        Property::always(ONE_OP_PER_SEQ, |_, s| one_op_per_seq(s)),
        Property::always(EPOCHS_MONOTONIC, |_, s| epochs_monotonic(s)),
        Property::always(FENCED_NEVER_COMMITS, |_, s| fenced_never_commits(s)),
        Property::always(EXACTLY_ONCE, |_, s| exactly_once(s)),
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
        Property::sometimes("reach: a checkpoint is written", |_, s: &State| {
            s.storage.keys().any(|k| k.as_str().contains("/ckpt/"))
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
fn log(state: &State) -> Vec<Option<Segment>> {
    let prefix = keys::log_prefix(&namespace());
    state
        .storage
        .range(prefix.clone()..)
        .take_while(|(k, _)| k.as_str().starts_with(prefix.as_str()))
        .map(|(_, b)| decode_segment(b).ok())
        .collect()
}

fn acks(state: &State) -> impl Iterator<Item = &Ack> {
    state.slots.iter().flat_map(|s| &s.acks)
}

/// The seqs at which `op_id` is logged `Committed`, or `None` if the log does not decode.
fn committed_at(log: &[Option<Segment>], op_id: &OpId) -> Option<Vec<u64>> {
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
