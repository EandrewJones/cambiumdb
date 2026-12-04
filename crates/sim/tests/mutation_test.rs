//! Non-vacuity: each deliberate owner bug (core's `mutation-testing` feature) is caught by the
//! invariant checker in most seeds where it can bite. Thresholds are set below what was
//! measured; see the Task 14 report.
use cambiumdb_core::mutation::{self, Mutation};
use cambiumdb_core::owner::{CloseReason, Notice};
use cambiumdb_core::types::Outcome;
use cambiumdb_sim::real::{self, FaultProfile};
use cambiumdb_sim::LatencyProfile;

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
    let cfg = |seed| real::sim_config(seed, LatencyProfile::s3_standard(), zombie, profile);
    let mut c = Caught {
        eligible: 0,
        caught: 0,
        ids: Vec::new(),
    };
    for seed in seeds {
        mutation::set(None);
        let clean = real::simulate(cfg(seed), profile.owner_config());
        clean.check().expect("the clean run passes");
        mutation::set(Some(m));
        let mutated = real::simulate(cfg(seed), profile.owner_config());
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

fn fenced(run: &real::RealRun) -> bool {
    run.report.closed.contains(&CloseReason::Fenced)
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
    // Measured: 97/97 seeds that write a checkpoint (82/82 at pause rate 0.005).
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
    // mutated run can diverge before the fencing write).
    let c = run_mutated(
        Mutation::HigherEpochAbsorbable,
        0..100,
        true,
        FaultProfile::Standard,
        fenced,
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
    // checkpoint, the newest included.
    let c = run_mutated(
        Mutation::ThinningDeletesNewest,
        0..100,
        false,
        FaultProfile::Standard,
        landed_two_checkpoints,
    );
    assert!(c.eligible >= 60, "eligible {}", c.eligible);
    assert_eq!(c.caught, c.eligible);
    assert_eq!(c.ids, vec![13]);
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
