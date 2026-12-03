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
pub const GATE_MIN_SEEDS: u64 = 500;

/// The items the configuration (`--zombie`, `--faults`) cannot reach, each with its reason.
///
/// Everything else is reached by seeds `0..GATE_MIN_SEEDS` of each configuration CI sweeps
/// (`tests/coverage_test.rs`); the counts are in the crate README.
pub fn unreachable(zombie: bool, faults: FaultProfile) -> Vec<(Item, &'static str)> {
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
