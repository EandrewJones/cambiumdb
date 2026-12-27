//! Which owner transitions, slot cases, ack outcomes and compactor transitions a configuration
//! is expected to reach, the coverage table `run` prints, and the sweep gate.
//!
//! An item is expected unless [`unreachable`] lists it for the configuration, with the reason
//! it cannot occur there. A sweep of at least [`GATE_MIN_SEEDS`] seeds fails when an expected
//! item was never reached.
use crate::real::FaultProfile;
use cambiumdb_core::coverage::{
    CompactorTransition, Coverage, DamageItem, Item, ReaderItem, SlotCase, Transition,
};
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
/// (2026-12-04), so the gate size stands: the rarest is still about 7. With compactors writing
/// the checkpoints (a replacement's checkpoint is now the compactor's), the same seeds reach
/// T24 17, 65 and 9 times; the rarest compactor item, C8 (a load after a racing checkpoint),
/// 16, 5498 and 20 times (2026-12-04). With the fence witness, T27 (reached without log
/// retention when a compactor checkpoints and summarises a recovering owner's fence before its
/// witness List runs) is reached 19, 64 and 26 times, and T24 19, 109 and 29 (2026-12-04).
/// The trim profile (`--faults trim`) reaches T27 77 times and T24 52, and the rarest GC item,
/// C14, 9938 times; the other three configurations count as before it, seed for seed
/// (2026-12-04). With trim markers (spec revision 3) T27 needs a history marker, so only the
/// trim profile reaches it: 203 times, and 566 with `--zombie` (2026-12-05). With log retention
/// fixed per namespace (ruling R68) and the trim+zombie pause rate 0.02, T27 is reached 1132 and
/// 1947 times, and T24 24, 105, 22, 1251 and 1952 times (2026-12-05). The successor check (#15)
/// closes most stale owners before they race a newer owner, so the rare race items fell: T26 is
/// now the rarest gated item, 8 times in the standard configuration (15, 15721, 1658 and 1902
/// in the others), then C8 9 and T24 10 there (2026-12-26). The gate size stands, at the floor.
pub const GATE_MIN_SEEDS: u64 = 10_000;

/// The items the configuration (`--zombie`, `--faults`) cannot reach, each with its reason.
///
/// Everything else is reached by seeds `0..GATE_MIN_SEEDS` of each configuration CI sweeps; the
/// counts are in the crate README.
pub fn unreachable(zombie: bool, faults: FaultProfile) -> Vec<(Item, &'static str)> {
    // No item depends on `zombie`: pauses give a non-zombie run an older owner racing a newer
    // one, which is everything the second owner adds (T6, T21, T22, T24, OlderWhileFencing),
    // and a compactor crash leaves a dead compactor's checkpoint landing under its
    // replacement, which reaches C8 without a second compactor. C4, C9 and C12 to C14 depend
    // on `faults`; an owner's recovery, unlike a compactor's load, reaches T26 without
    // damage, since a recovery that lists a checkpoint the compactor then thins finds it
    // missing.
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
        (
            Item::Transition(Transition::T28),
            "too rare to gate: the failure witness restarts an owner whose replay read another \
             stale owner's junk fence in a GC hole; no sweep configuration reaches it in \
             seeds 0..10000 (only corpus genomes do, which the corpus replay and the \
             BreakClosesCorrupt mutation test run)",
        ),
        (
            Item::Compactor(CompactorTransition::C11),
            "the storage model injects no Permanent error, and a compactor's other close (an \
             encoding that does not decode to itself) is a bug the invariants report",
        ),
    ];
    if faults == FaultProfile::Trim {
        out.push((
            Item::Transition(Transition::T29),
            "too rare to gate: after a restart, every checkpoint at or above the restart floor \
             fails to load while a GC pass raises the floor past them; seeds 0..10000 and the \
             corpus reach it 0 times; tests/trim_test.rs (scripted_restart_reaches_t29) \
             reaches it deterministically through the simulator",
        ));
        out.push((
            Item::Reader(ReaderItem::Busy),
            "too rare to gate: a state_at whose qualifying checkpoints change under all 3 \
             attempts; seeds 0..10000 and the corpus reach it 0 times (Retried, one changed \
             re-list, is gated); core's property tests (prop_reader_test) cover Busy (ruling \
             R62)",
        ));
        out.push((
            Item::Compactor(CompactorTransition::C9),
            "too rare to gate: a lagging compactor notified of a slot that the other \
             compactor's garbage collection deletes before it reads it finds the slot empty \
             and reloads; seeds 0..10000 reach it once",
        ));
    } else {
        out.push((
            Item::Compactor(CompactorTransition::C9),
            "the log is always one hash chain (a slot is put if absent, after the slot below \
             it), notices carry the bytes that landed, and without log retention nothing \
             deletes a log slot; only a damaged segment or notice reaches it",
        ));
        for c in [
            CompactorTransition::C12,
            CompactorTransition::C13,
            CompactorTransition::C14,
        ] {
            out.push((
                Item::Compactor(c),
                "only the trim profile turns log retention on, so no garbage collection runs",
            ));
        }
        for r in ReaderItem::ALL {
            out.push((Item::Reader(r), "only the trim profile runs reader actors"));
        }
        for d in DamageItem::ALL {
            out.push((
                Item::Damage(d),
                "only the trim profile runs the damage phase",
            ));
        }
        for t in [Transition::T27, Transition::T29] {
            out.push((
                Item::Transition(t),
                "a restart needs a history marker above the suspect slot, and only the trim \
                 profile turns on log retention, whose GC passes write them (spec section \
                 3.6.7: without one the fence witness never restarts)",
            ));
        }
    }
    if faults != FaultProfile::CheckpointDamage {
        out.push((
            Item::Compactor(CompactorTransition::C4),
            "with no damage a load skips only a checkpoint deleted between its List and its \
             Get; it Gets the newest listed first, and neither thinning nor garbage collection \
             deletes the newest eligible one, so a newer checkpoint would have to be written \
             and summarised, and a pass delete the one listed, within that one round trip",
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
