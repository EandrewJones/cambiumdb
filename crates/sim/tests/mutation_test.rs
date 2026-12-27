//! Non-vacuity: each deliberate owner bug (core's `mutation-testing` feature) is caught by the
//! invariant checker in most seeds where it can bite. Thresholds are set below what was
//! measured; see the Task 14 report.
use cambiumdb_core::coverage::{Item, Transition};
use cambiumdb_core::mutation::{self, Mutation};
use cambiumdb_core::owner::Notice;
use cambiumdb_core::types::{Outcome, OwnerConfig};
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::{LatencyProfile, SimConfig};

/// The outcome of running some seeds with a mutation on.
struct Caught {
    /// Seeds where the clean run gives the bug a chance to bite.
    eligible: usize,
    /// Eligible seeds whose mutated run fails the check.
    caught: usize,
    /// The invariants that fired, over all seeds.
    ids: Vec<u8>,
}

/// Runs each seed under `profile` clean (for `eligible`) and with `m` on.
fn run_mutated(
    m: Mutation,
    seeds: std::ops::Range<u64>,
    zombie: bool,
    profile: FaultProfile,
    eligible: impl Fn(&real::RealRun) -> bool,
) -> Caught {
    run_mutated_when(m, seeds, zombie, profile, |clean, _| eligible(clean))
}

/// [`run_mutated`] where eligibility may also look at the mutated run.
fn run_mutated_when(
    m: Mutation,
    seeds: std::ops::Range<u64>,
    zombie: bool,
    profile: FaultProfile,
    eligible: impl Fn(&real::RealRun, &real::RealRun) -> bool,
) -> Caught {
    run_mutated_with(
        m,
        seeds,
        zombie,
        profile,
        profile.owner_config(),
        |_| {},
        eligible,
    )
}

/// [`run_mutated_when`] with `owner` for the owners' configuration and `tweak` applied to each
/// seed's simulator configuration.
fn run_mutated_with(
    m: Mutation,
    seeds: std::ops::Range<u64>,
    zombie: bool,
    profile: FaultProfile,
    owner: OwnerConfig,
    tweak: impl Fn(&mut SimConfig),
    eligible: impl Fn(&real::RealRun, &real::RealRun) -> bool,
) -> Caught {
    let cfg = |seed| {
        let mut c = real::sim_config(seed, LatencyProfile::s3_standard(), zombie, profile);
        tweak(&mut c);
        c
    };
    let mut c = Caught {
        eligible: 0,
        caught: 0,
        ids: Vec::new(),
    };
    for seed in seeds {
        mutation::set(None);
        let clean = real::simulate(cfg(seed), owner.clone());
        clean.check().expect("the clean run passes");
        mutation::set(Some(m));
        let mutated = real::simulate(cfg(seed), owner.clone());
        mutation::set(None);
        let can_bite = eligible(&clean, &mutated);
        let result = mutated.check();
        if let Err(v) = result {
            if !c.ids.contains(&v.id) {
                c.ids.push(v.id);
            }
            if can_bite {
                c.caught += 1;
            }
        }
        if can_bite {
            c.eligible += 1;
        }
    }
    c.ids.sort();
    eprintln!(
        "{m:?} zombie={zombie} {profile:?}: caught {}/{} eligible, invariants {:?}",
        c.caught, c.eligible, c.ids
    );
    c
}

fn committed_something(run: &real::RealRun) -> bool {
    run.report
        .acks
        .iter()
        .any(|(_, o, _)| matches!(o, Outcome::Committed { .. }))
}

fn has(run: &real::RealRun, kind: &str) -> bool {
    run.sim
        .storage()
        .objects()
        .keys()
        .any(|k| k.as_str().contains(kind))
}

/// The clean run reached T23 (ResolvingSlot -> Closed). Every case where
/// `HigherEpochAbsorbable` can act, a serving owner's slot rule meeting a higher epoch at a
/// batch slot, is a T23, but T23 also counts a higher epoch at a fence slot and the `Corrupt`
/// closes (another nonce, an older epoch, bytes that do not decode). So this is a conservative
/// superset: it can only add seeds the mutation cannot bite, never drop one it can. A `Fenced`
/// close alone is not enough since the successor check (#15): an owner it closes (T30) never
/// meets the higher epoch.
fn slot_rule_fenced(run: &real::RealRun) -> bool {
    run.coverage().count(Item::Transition(Transition::T23)) > 0
}

#[test]
fn ack_before_durable_is_caught() {
    // Measured: 100/100. Checked per step, an early ack is caught in every seed that commits.
    let c = run_mutated(
        Mutation::AckBeforeDurable,
        0..100,
        false,
        FaultProfile::Standard,
        committed_something,
    );
    assert!(c.eligible >= 95, "eligible {}", c.eligible);
    assert_eq!(c.caught, c.eligible);
    assert_eq!(c.ids, vec![1]);
}

#[test]
fn checkpoint_without_outcomes_is_caught() {
    // Measured: 99/100 seeds that write a checkpoint, now the compactor's (97/97 when owners
    // wrote them). A recovery from a checkpoint without outcomes re-answers ops, which
    // invariants 5, 7 and 9 report.
    let c = run_mutated(
        Mutation::CheckpointOmitsOutcomes,
        0..100,
        false,
        FaultProfile::Standard,
        |r| has(r, "/ckpt/"),
    );
    assert!(c.eligible >= 60, "eligible {}", c.eligible);
    assert!(
        c.caught * 100 >= c.eligible * 95,
        "caught {}/{}",
        c.caught,
        c.eligible
    );
    assert!(c.ids.contains(&5));
}

#[test]
fn segment_before_blobs_is_caught() {
    // Measured: 77/78 seeds that write a blob (74/78 at pause rate 0.005; the rest reuse a
    // stored blob or diverge).
    let c = run_mutated(
        Mutation::SegmentBeforeBlobs,
        0..100,
        false,
        FaultProfile::Standard,
        |r| has(r, "/blob/"),
    );
    assert!(c.eligible >= 60, "eligible {}", c.eligible);
    assert!(
        c.caught * 100 >= c.eligible * 85,
        "caught {}/{}",
        c.caught,
        c.eligible
    );
    assert_eq!(c.ids, vec![3]);
}

#[test]
fn higher_epoch_absorbed_is_caught() {
    // Measured: 71/74 zombie seeds where an owner is fenced (32/38 at pause rate 0.005; the
    // mutated run can diverge before the fencing write). The successor check (#15) then closed
    // most fenced owners before their slot rule met the higher epoch (T30, not T23), where the
    // mutation cannot act: at the default N = 4 only 37 of 99 fenced seeds still reached T23,
    // and the mutation was caught in exactly those 37. The mutation targets the slot rule, not
    // the check, so the owners here check only every 64 batches, which keeps the slot rule's
    // path common, and a seed is eligible when its clean run reached T23. Measured: 58/58.
    let owner = OwnerConfig {
        epoch_check_every: std::num::NonZeroU32::new(64).expect("nonzero"),
        ..FaultProfile::Standard.owner_config()
    };
    let c = run_mutated_with(
        Mutation::HigherEpochAbsorbable,
        0..100,
        true,
        FaultProfile::Standard,
        owner,
        |_| {},
        |clean, _| slot_rule_fenced(clean),
    );
    assert!(c.eligible >= 30, "eligible {}", c.eligible);
    assert!(
        c.caught * 100 >= c.eligible * 75,
        "caught {}/{}",
        c.caught,
        c.eligible
    );
    assert!(c.ids.contains(&8));
}

// `Mutation::SkipSuccessorClose` has no test here: it breaks liveness, not safety. An owner
// that ignores its successor's claim is still fenced by the slot rule, so every run passes the
// invariant check. Core's `owner_successor_test::skip_successor_close_is_caught` catches it, and
// in the simulator `fence_chase_test::skip_successor_close_breaks_the_bound` does, by the chase
// bound.

#[test]
fn close_on_bad_checkpoint_is_caught() {
    // Eligible: some owner skipped a bad checkpoint in the clean run, so the mutated owner
    // closes Corrupt there instead. Measured: 59/59 seeds that skip a bad checkpoint (54/54 at
    // pause rate 0.005).
    let c = run_mutated(
        Mutation::CloseOnBadCheckpoint,
        0..100,
        false,
        FaultProfile::CheckpointDamage,
        |r| {
            r.report
                .notices
                .iter()
                .any(|(_, n)| matches!(n, Notice::CheckpointSkipped { .. }))
        },
    );
    assert!(c.eligible >= 10, "eligible {}", c.eligible);
    assert!(
        c.caught * 10 >= c.eligible * 9,
        "caught {}/{}",
        c.caught,
        c.eligible
    );
    assert!(c.ids.contains(&2));
}

/// A clean run acked something `Expired`, so the expiry cutoff was raised and used.
fn expired_something(run: &real::RealRun) -> bool {
    run.report
        .acks
        .iter()
        .any(|(_, o, _)| matches!(o, Outcome::Expired))
}

#[test]
fn catches_expiry_cutoff_not_monotone() {
    // Eligible: seeds whose mutated run differs from the clean one (the bug fired; where it
    // never fires the two runs are byte-identical, as in seed 49, which acks Expired but never
    // freezes a lower cutoff). Invariant 2: a header's cutoff below the segment before it
    // breaks the log's shape.
    let c = run_mutated_when(
        Mutation::ExpiryCutoffNotMonotone,
        0..100,
        false,
        FaultProfile::Standard,
        |clean, mutated| clean.sim.storage().history() != mutated.sim.storage().history(),
    );
    assert!(c.eligible >= 10, "eligible {}", c.eligible);
    assert_eq!(c.caught, c.eligible);
    assert_eq!(c.ids, vec![2]);
}

#[test]
fn catches_expiry_ignored_on_admit() {
    // Measured: 18/18. An op below the cutoff in force is logged, which the checker reports as
    // invariant 2 (the per-step log shape), before the owner's own log check closes it Corrupt.
    let c = run_mutated(
        Mutation::ExpiryIgnoredOnAdmit,
        0..100,
        false,
        FaultProfile::Standard,
        expired_something,
    );
    assert!(c.eligible >= 10, "eligible {}", c.eligible);
    assert_eq!(c.caught, c.eligible);
    assert_eq!(c.ids, vec![2]);
}

/// Two checkpoints landed in the clean run, so a thinning pass certainly ran and listed
/// something. Read from `history`: thinning may already have removed all but the newest.
fn landed_two_checkpoints(run: &real::RealRun) -> bool {
    run.sim
        .storage()
        .history()
        .keys()
        .filter(|k| k.as_str().contains("/ckpt/"))
        .count()
        >= 2
}

#[test]
fn catches_thinning_deletes_newest() {
    // Invariant 13a (id 13): a delete of a checkpoint with no higher one put before it, and the
    // newest that ever landed missing at the end. With the bug a pass deletes every listed
    // checkpoint, the newest included. Invariant 16 sees it first: the newest checkpoint is in
    // `Needed(G)` (measured: 95/95, all 16).
    let c = run_mutated(
        Mutation::ThinningDeletesNewest,
        0..100,
        false,
        FaultProfile::Standard,
        landed_two_checkpoints,
    );
    assert!(c.eligible >= 60, "eligible {}", c.eligible);
    assert_eq!(c.caught, c.eligible);
    assert!(c.ids.iter().all(|id| [13, 16].contains(id)), "{:?}", c.ids);
}

/// Some checkpoint put by a compactor answered `Created` in the clean run.
fn wrote_a_checkpoint(run: &real::RealRun) -> bool {
    has_ever(run, "/ckpt/")
}

/// Some compactor put a checkpoint whose previous request on `ckpt/` or `sum/` (by start
/// time, as invariant 5 orders them) was not a `List ckpt/`: the mutation changed what the
/// compactor sent.
fn checkpoint_put_without_list(run: &real::RealRun) -> bool {
    use cambiumdb_core::storage::StorageRequest;
    use cambiumdb_sim::scheduler::Actor;
    let request_key = |r: &StorageRequest| match r {
        StorageRequest::PutIfAbsent { key, .. }
        | StorageRequest::Get { key, .. }
        | StorageRequest::Delete { key } => key.clone(),
        StorageRequest::List { prefix } => prefix.clone(),
    };
    let mut by: std::collections::BTreeMap<usize, Vec<&cambiumdb_core::conformance::TraceEvent>> =
        Default::default();
    for (e, a) in run.sim.trace().iter().zip(run.sim.trace_actors()) {
        let key = request_key(&e.req);
        let k = key.as_str();
        if let Actor::Compactor(c) = a {
            if k.contains("/ckpt/") || k.contains("/sum/") {
                by.entry(*c).or_default().push(e);
            }
        }
    }
    by.into_values().any(|mut events| {
        events.sort_by_key(|e| e.start);
        events.iter().enumerate().any(|(i, e)| {
            let StorageRequest::PutIfAbsent { key, .. } = &e.req else {
                return false;
            };
            key.as_str().contains("/ckpt/")
                && !events[..i]
                    .iter()
                    .rev()
                    .find(|p| !matches!(&p.req, StorageRequest::PutIfAbsent { key: k, .. } if k == key))
                    .is_some_and(|p| matches!(&p.req, StorageRequest::List { prefix } if prefix.as_str().ends_with("/ckpt/")))
        })
    })
}

fn has_ever(run: &real::RealRun, kind: &str) -> bool {
    run.sim
        .storage()
        .history()
        .keys()
        .any(|k| k.as_str().contains(kind))
}

#[test]
fn catches_compactor_skips_list_before_checkpoint() {
    // Two compactors race on the one namespace, with checkpoint damage. Without step 3's List
    // a compactor puts its checkpoint without looking for one at or above it, which the
    // protocol check of invariant 5 reports: each checkpoint put must follow, in its
    // compactor's own requests, a `List ckpt/` that showed nothing at or above it. A put
    // straight after the load's own List (nothing read in between) is the same request
    // pattern with or without the mutation, so only a put after some other request can bite
    // (seed 12 has only the former since the fence witness moved its timing).
    // Measured: 99/99.
    let c = run_mutated_with(
        Mutation::CompactorSkipsListBeforeCheckpoint,
        0..100,
        false,
        FaultProfile::CheckpointDamage,
        FaultProfile::CheckpointDamage.owner_config(),
        |cfg| cfg.compactors.count = 2,
        |clean, mutated| wrote_a_checkpoint(clean) && checkpoint_put_without_list(mutated),
    );
    assert!(c.eligible >= 90, "eligible {}", c.eligible);
    assert_eq!(c.caught, c.eligible);
    assert_eq!(c.ids, vec![5]);
}

#[test]
fn catches_summary_before_read_back() {
    // Eligible: the clean run stored a damaged checkpoint (the fault model's corrupt-on-landing
    // put), so a summary put before the read-back vouches for bytes that are not stored, which
    // `checkpoint_matches_log` (invariant 5) reports. The mutated run may diverge before the
    // damage. Measured: 89/94.
    let c = run_mutated_when(
        Mutation::SummaryBeforeReadBack,
        0..100,
        false,
        FaultProfile::CheckpointDamage,
        |clean, _| !clean.sim.storage().corrupted().is_empty(),
    );
    assert!(c.eligible >= 30, "eligible {}", c.eligible);
    assert!(
        c.caught * 100 >= c.eligible * 80,
        "caught {}/{}",
        c.caught,
        c.eligible
    );
    assert!(c.ids.contains(&5));
}

#[test]
fn no_mutation_passes() {
    mutation::set(None);
    for seed in 0..20 {
        real::run_seed(
            seed,
            LatencyProfile::s3_standard(),
            true,
            FaultProfile::Standard,
        )
        .expect("clean");
    }
}

/// Runs seeds of `profile` with `m` on, in order, until one fails the check; returns that seed
/// and the violation, or `None` if none of `seeds` does. Only mutated runs: with the bug on,
/// any violation is the bug's (`no_mutation_passes` and the sweeps keep the clean runs clean),
/// and the caller asserts which invariants may report it.
fn first_caught(
    m: Mutation,
    seeds: std::ops::Range<u64>,
    profile: FaultProfile,
) -> Option<(u64, cambiumdb_sim::invariants::InvariantViolation)> {
    let found = seeds.into_iter().find_map(|seed| {
        mutation::set(Some(m));
        let run = real::simulate(
            real::sim_config(seed, LatencyProfile::s3_standard(), false, profile),
            profile.owner_config(),
        );
        mutation::set(None);
        run.check().err().map(|v| (seed, v))
    });
    eprintln!("{m:?} {profile:?}: first caught {found:?}");
    found
}

/// The trim profile's mutations are each caught within 2,000 seeds, by the invariant the spec
/// names for it.
fn caught_by(m: Mutation, ids: &[u8]) {
    let (seed, v) = first_caught(m, 0..2_000, FaultProfile::Trim)
        .unwrap_or_else(|| panic!("{m:?} was not caught in 2,000 trim seeds"));
    assert!(
        ids.contains(&v.id),
        "{m:?}: seed {seed} failed invariant {}, not {ids:?}: {}",
        v.id,
        v.detail
    );
}

#[test]
fn trim_catches_gc_deletes_fences() {
    // A pass that forgets the kept fences deletes an epoch-start slot below the floor (13).
    caught_by(Mutation::GcDeletesFences, &[12, 13]);
}

#[test]
fn trim_catches_gc_ignores_pins() {
    // A pass that forgets the floor's pins deletes a slot or blob holding a live value (14),
    // which is in `Needed(G)` (16, which runs first).
    caught_by(Mutation::GcIgnoresPins, &[14, 16]);
}

#[test]
fn trim_catches_skip_fence_witness() {
    // An owner whose fence landed in a hole serves on it instead of restarting: its next
    // segment is a batch put in or above the hole (12), or, with no batch after it, it serves
    // a stale state below the log's end (5).
    caught_by(Mutation::SkipFenceWitness, &[5, 12]);
}

#[test]
fn trim_catches_gc_uses_unsummarised_floor() {
    // Counting unsummarised checkpoints toward `keep_checkpoints` raises the floor above the
    // keep-th newest eligible one (15). In the simulator every summary carries the right pins,
    // so no live value is lost (14 cannot see it): over trim seeds 0..2000 the bug changed
    // the floors of 731 runs and lost nothing.
    caught_by(Mutation::GcUsesUnsummarisedFloor, &[15]);
}

#[test]
fn trim_catches_skip_trim_marker() {
    // A GC pass that deletes with no marker: the delete is uncovered (16), or a read or an
    // open that met the deleted history finds no marker and reads `Corrupt` (17).
    caught_by(Mutation::SkipTrimMarker, &[16, 17]);
}

#[test]
fn trim_catches_delete_before_marker() {
    // Deletes sent with the marker put start before the marker lands (16).
    caught_by(Mutation::DeleteBeforeMarker, &[16]);
}

#[test]
fn trim_catches_reader_ignores_marker() {
    // A reader below the floor reads `Corrupt` on an honest store (17).
    caught_by(Mutation::ReaderIgnoresMarker, &[17]);
}

#[test]
fn trim_catches_reader_trimmed_above() {
    // After the damage phase, a probe at a seq in [q_g, F_g) reads `Trimmed` (17).
    caught_by(Mutation::ReaderTrimmedAbove, &[17]);
}

/// A corpus genome whose run reaches T28: a stale owner's replay reads another stale owner's
/// junk fence in a GC hole, and the failure witness's `trim/` List restarts it.
const JUNK_BREAK_GENOME: &str = include_str!("../corpus/0015.genome");

#[test]
fn trim_catches_break_closes_corrupt() {
    // With the failure witness the owner restarts on a marker above its suspect and the run
    // passes; without it the owner closes Corrupt on an honest store (2), or, where the
    // witness had restarted it, the marker witness is missing (17).
    let genome = cambiumdb_sim::genome::Genome::parse(JUNK_BREAK_GENOME).expect("parses");
    mutation::set(None);
    let clean = genome.run();
    clean.check().expect("the clean run passes");
    assert!(
        clean
            .coverage()
            .count(cambiumdb_core::coverage::Item::Transition(
                cambiumdb_core::coverage::Transition::T28
            ))
            > 0,
        "the genome no longer reaches T28"
    );
    mutation::set(Some(Mutation::BreakClosesCorrupt));
    let mutated = genome.run();
    mutation::set(None);
    let v = mutated.check().expect_err("caught");
    assert!([2, 17].contains(&v.id), "{}: {}", v.id, v.detail);
}
