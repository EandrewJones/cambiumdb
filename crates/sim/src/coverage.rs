//! Which owner transitions, slot cases and ack outcomes a configuration is expected to reach,
//! the coverage table `run` prints, and the sweep gate.
//!
//! An item is expected unless [`unreachable`] lists it for the configuration, with the reason
//! it cannot occur there. A sweep of at least [`GATE_MIN_SEEDS`] seeds fails when an expected
//! item was never reached.
use crate::real::FaultProfile;
use cambiumdb_core::coverage::{Coverage, Item, SlotCase, Transition};
use std::fmt::Write;

/// The fewest seeds for which `run` applies the gate. Smaller sweeps print the table only.
///
/// Sized so the rarest expected item averages at least 7 per sweep in every configuration, so
/// a gate failure means a lost transition, not bad luck. The rarest is T24 (a checkpoint from
/// a newer epoch, met when an owner is paused during a backoff in recovery while its
/// replacement writes a checkpoint): about 0.9 per 1000 seeds with `--faults
/// checkpoint-damage`, 1.25 per 1000 standard, 7 per 1000 with `--zombie` (measured over seeds
/// 0..40000, 2026-12-02). Four disjoint 10000-seed windows each reached T24 6 to 16 times. With the
/// sim clock and op-id expiry, and the ratio checkpoint trigger (the sim's 4 to 8 segment policy),
/// seeds 0..10000 reach it 8 (standard), 58 (`--zombie`) and 10 (checkpoint-damage) times
/// (2026-12-04), so the gate size stands: the rarest is still about 7.
pub const GATE_MIN_SEEDS: u64 = 10_000;

/// The items the configuration (`--zombie`, `--faults`) cannot reach, each with its reason.
///
/// Everything else is reached by seeds `0..GATE_MIN_SEEDS` of each configuration CI sweeps; the
/// counts are in the crate README.
pub fn unreachable(zombie: bool, faults: FaultProfile) -> Vec<(Item, &'static str)> {
    // No item depends on `zombie`: pauses give a non-zombie run an older owner racing a newer
    // one, which is everything the second owner adds (T6, T21, T22, T24, OlderWhileFencing).
    let _ = zombie;
    let mut out = vec![
        (
            Item::SlotCase(SlotCase::SameEpochOtherNonce),
            "two instances never hold one epoch: the epoch claim is put-if-absent and an \
             Ambiguous claim is settled by a Get of the record; only a corrupt store reaches it",
        ),
        (
            Item::SlotCase(SlotCase::OlderAfterFence),
            "an older owner puts slot n+1 only after slot n is durably its own, so our landed \
             fence stops it at the fence slot; only a corrupt store reaches a slot above it",
        ),
    ];
    if faults != FaultProfile::CheckpointDamage {
        out.push((
            Item::Transition(Transition::T26),
            "needs a bad checkpoint: only --faults checkpoint-damage damages them, and the \
             model never deletes one",
        ));
    }
    out
}

/// The expected items (all but [`unreachable`]) that `cov` never reached.
pub fn gate(cov: &Coverage, zombie: bool, faults: FaultProfile) -> Vec<Item> {
    let skip = unreachable(zombie, faults);
    Item::all()
        .into_iter()
        .filter(|item| cov.count(*item) == 0 && !skip.iter().any(|(u, _)| u == item))
        .collect()
}

/// One row per item: its name, its count, and `unreachable: <reason>` where listed; then the
/// number of distinct transition pairs taken.
pub fn table(cov: &Coverage, zombie: bool, faults: FaultProfile) -> String {
    let skip = unreachable(zombie, faults);
    let mut out = String::new();
    for item in Item::all() {
        let name = item.to_string();
        let count = cov.count(item);
        match skip.iter().find(|(u, _)| *u == item) {
            Some((_, reason)) => {
                let _ = writeln!(out, "  {name:<24} {count:>10}  unreachable: {reason}");
            }
            None => {
                let _ = writeln!(out, "  {name:<24} {count:>10}");
            }
        }
    }
    let _ = writeln!(out, "  pairs: {} distinct", cov.pairs().count());
    out
}

/// What `find` asks a run to reach: one item, or one transition taken straight after another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    Item(Item),
    Pair(Transition, Transition),
}

/// Parses an item as [`Item`]'s `Display` writes it (`T21`, `slot:OlderWhileFencing`,
/// `outcome:Unknown`), or a pair `A>B` of transitions.
pub fn parse_want(s: &str) -> Result<Want, String> {
    let item = |name: &str| {
        Item::all()
            .into_iter()
            .find(|i| i.to_string() == name)
            .ok_or_else(|| format!("unknown item {name:?}"))
    };
    match s.split_once('>') {
        None => item(s).map(Want::Item),
        Some((a, b)) => match (item(a)?, item(b)?) {
            (Item::Transition(a), Item::Transition(b)) => Ok(Want::Pair(a, b)),
            _ => Err(format!("{s:?}: a pair takes two transitions, as T20>T21")),
        },
    }
}
