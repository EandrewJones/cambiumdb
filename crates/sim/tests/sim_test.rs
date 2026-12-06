//! The simulator driving the real owner, checked against spec section 5.7's invariants.
use cambiumdb_core::coverage::{CompactorTransition, Item, Transition};
use cambiumdb_core::encoding::{encode_segment, segment_hash};
use cambiumdb_core::keys;
use cambiumdb_core::owner::{CloseReason, Notice};
use cambiumdb_core::storage::StorageRequest;
use cambiumdb_core::types::{Location, LogStatus, Outcome, Seq};
use cambiumdb_sim::invariants::read_log;
use cambiumdb_sim::real::{self, namespace, FaultProfile};
use cambiumdb_sim::scheduler::Actor;
use cambiumdb_sim::{LatencyProfile, SimConfig};

fn profile() -> LatencyProfile {
    LatencyProfile::s3_standard()
}

/// A standard-faults run of `seed`.
fn standard(seed: u64, zombie: bool) -> SimConfig {
    real::sim_config(seed, profile(), zombie, FaultProfile::Standard)
}

fn simulate(cfg: SimConfig) -> real::RealRun {
    real::simulate(cfg, FaultProfile::Standard.owner_config())
}

#[test]
fn seeds_0_to_200_pass_all_invariants() {
    let (mut committed, mut conflicts, mut unknown, mut not_committed) = (0, 0, 0, 0);
    let (mut lost, mut not_landed, mut stalls, mut crashes, mut pauses, mut blobs) =
        (0, 0, 0, 0, 0, 0);
    for seed in 0..200 {
        let run = simulate(standard(seed, false));
        if let Err(v) = run.check() {
            panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail);
        }
        let r = &run.report;
        assert!(!r.hit_step_cap, "seed {seed} hit the step cap");
        for (_, outcome, _) in &r.acks {
            match outcome {
                Outcome::Committed { .. } => committed += 1,
                Outcome::Conflict { .. } => conflicts += 1,
                Outcome::Unknown => unknown += 1,
                Outcome::NotCommitted => not_committed += 1,
                Outcome::Expired => {}
            }
        }
        let faults = run.sim.storage().fault_counts();
        lost += r.lost.len();
        not_landed += faults.put_ambiguous_not_landed;
        stalls += faults.stall;
        crashes += r.crashes;
        pauses += r.pauses;
        blobs += run
            .sim
            .storage()
            .objects()
            .keys()
            .filter(|k| k.as_str().contains("/blob/"))
            .count();
    }
    // Not vacuous: the workload commits and conflicts, and every fault kind happened.
    assert!(committed > 1_000, "committed {committed}");
    assert!(conflicts > 1_000, "conflicts {conflicts}");
    assert!(unknown > 0, "unknown {unknown}");
    assert!(not_committed > 0, "not committed {not_committed}");
    assert!(lost > 0, "submissions lost to crashes {lost}");
    assert!(
        not_landed > 0,
        "puts lost (ambiguous, not landed) {not_landed}"
    );
    assert!(stalls > 0, "stalls {stalls}");
    assert!(crashes > 0, "crashes {crashes}");
    assert!(pauses > 0, "pauses {pauses}");
    assert!(blobs > 0, "blobs {blobs}");
}

#[test]
fn memory_stays_bounded_on_the_seeds_that_once_ran_away() {
    // These seeds once ran away, each using gigabytes. A resumed owner's fresh ops were first
    // given random id times (far future: `NotCommitted` for ever, a pause per round), then the
    // original's time (stale: answered `Expired` with no write, so the owner went idle and was
    // paused again, a near-critical cascade). Two ticks per tick did the same to timers. The
    // scheduler now fails such a run at once with invariant 9 ("runaway") when it passes 400
    // owner slots or 200,000 queued events, so a regression fails here, fast, instead of
    // exhausting memory; and every run must end well inside the bounds below.
    for seed in [0, 5, 103, 180, 203] {
        let run = simulate(standard(seed, false));
        run.check()
            .unwrap_or_else(|v| panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail));
        assert!(!run.report.hit_step_cap, "seed {seed} hit the step cap");
        assert!(
            run.report.steps < 20_000,
            "seed {seed}: {} steps",
            run.report.steps
        );
        assert!(
            run.sim.owner_count() < 100,
            "seed {seed}: {} owners",
            run.sim.owner_count()
        );
    }
}

#[test]
fn expired_reached_in_standard_profile() {
    // The standard run keeps op ids for 20 s and its clocks are skewed by up to 2 s, so a
    // client retry after a stall or a pause finds its outcome pruned.
    let mut expired = 0;
    for seed in 0..200 {
        let run = simulate(standard(seed, false));
        run.check()
            .unwrap_or_else(|v| panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail));
        expired += run
            .report
            .acks
            .iter()
            .filter(|(_, o, _)| *o == Outcome::Expired)
            .count();
    }
    assert!(expired > 0, "no Expired ack in seeds 0..200");
}

#[test]
fn two_owner_seeds_0_to_100_pass_invariant_8() {
    let mut fenced = 0;
    let mut logs_with_two_writing_epochs = 0;
    for seed in 0..100 {
        let mut cfg = standard(seed, true);
        cfg.crash_rate = 0.0;
        let run = simulate(cfg);
        if let Err(v) = run.check() {
            panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail);
        }
        fenced += run
            .report
            .closed
            .iter()
            .filter(|c| **c == CloseReason::Fenced)
            .count();
        let log = read_log(run.sim.storage(), &namespace()).expect("log decodes");
        let mut writing: Vec<u64> = log
            .iter()
            .filter(|(s, _)| !s.entries.is_empty())
            .map(|(s, _)| s.header.epoch.0)
            .collect();
        writing.dedup();
        if writing.len() > 1 {
            logs_with_two_writing_epochs += 1;
        }
    }
    // Not vacuous: zombies are really fenced, and both owners really write.
    assert!(fenced > 10, "fenced {fenced}");
    assert!(
        logs_with_two_writing_epochs > 10,
        "two writing epochs in {logs_with_two_writing_epochs} logs"
    );
}

#[test]
fn crash_heavy_seeds_pass_invariant_5() {
    let mut crashes = 0;
    let mut crashed_with_state = 0;
    for seed in 0..50 {
        let mut cfg = standard(seed, false);
        cfg.crash_rate = 0.01;
        let run = simulate(cfg);
        if let Err(v) = run.check() {
            panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail);
        }
        crashes += run.sim.dead_machines().len();
        crashed_with_state += run
            .sim
            .dead_machines()
            .iter()
            .filter(|m| m.index().last_seq() > Seq(0))
            .count();
    }
    assert!(crashes > 100, "crashes {crashes}");
    // Not vacuous: many owners died holding committed state that recovery had to reproduce.
    assert!(
        crashed_with_state > 30,
        "crashed with state {crashed_with_state}"
    );
}

#[test]
fn undecodable_uncorrupted_checkpoint_is_still_invariant_5() {
    let damage = FaultProfile::CheckpointDamage;
    let mut run = real::simulate(
        real::sim_config(0, profile(), false, damage),
        damage.owner_config(),
    );
    run.check().expect("the unmodified run passes");
    // Stands in for an encoder bug: a checkpoint the fault model did not touch fails to decode.
    let ns = namespace();
    let storage = run.sim.storage();
    let key = storage
        .objects()
        .keys()
        .find(|k| {
            k.as_str().starts_with(keys::ckpt_prefix(&ns).as_str())
                && !storage.corrupted().contains(*k)
        })
        .expect("some checkpoint escaped the fault")
        .clone();
    run.sim
        .storage_mut()
        .overwrite(key, bytes::Bytes::from_static(b"garbage"));
    let v = run.check().expect_err("the bad checkpoint is caught");
    assert_eq!(v.id, 5, "{}", v.detail);
}

#[test]
fn injected_bug_is_caught() {
    let mut run = simulate(standard(1, false));
    run.check().expect("the unmodified run passes");
    // The bug: an op acked Committed silently vanishes from the log. Drop its entry, renumber
    // the seqs after it and re-chain every later segment, so the log is still well-formed.
    let victim = run
        .report
        .acks
        .iter()
        .find_map(|(tag, o, _)| match o {
            Outcome::Committed { .. } => Some(run.op_of(*tag).op_id),
            _ => None,
        })
        .expect("some op committed");
    let ns = namespace();
    let log = read_log(run.sim.storage(), &ns).expect("log decodes");
    let mut prev_hash = [0u8; 32];
    let mut shift = 0u64;
    for (mut seg, _) in log {
        // Segments after the victim's start one seq earlier.
        seg.header.first_seq = Seq(seg.header.first_seq.0 - shift);
        let before = seg.entries.len();
        seg.entries.retain(|e| e.op_id != victim);
        if seg.entries.len() != before {
            shift = 1;
        }
        let mut next = seg.header.first_seq.0;
        for e in &mut seg.entries {
            if let LogStatus::Committed { seq } = &mut e.status {
                *seq = Seq(next);
                next += 1;
            }
        }
        seg.header.last_seq = Seq(next - 1);
        seg.header.prev_hash = prev_hash;
        let bytes = encode_segment(&seg);
        prev_hash = segment_hash(&bytes);
        run.sim
            .storage_mut()
            .overwrite(keys::log(&ns, seg.header.segment), bytes);
    }
    assert_eq!(shift, 1, "the victim was in the log");
    let v = run.check().expect_err("the dropped op is caught");
    assert_eq!(v.id, 1, "{}", v.detail);
    // The rewritten log is still well-formed: only the acks reveal the bug.
    let log = read_log(run.sim.storage(), &ns).expect("rewritten log decodes and chains");
    assert!(!log.is_empty());
}

#[test]
fn replay_reproduces_identical_trace() {
    for zombie in [false, true] {
        let a = simulate(standard(7, zombie));
        let b = simulate(standard(7, zombie));
        assert!(!a.sim.trace().is_empty());
        assert_eq!(a.sim.trace(), b.sim.trace());
        assert_eq!(a.report, b.report);
        let c = simulate(standard(8, zombie));
        assert_ne!(a.sim.trace(), c.sim.trace());
    }
}

#[test]
fn checkpoint_damage_runs_pass_and_corrupt_checkpoints() {
    let damage = FaultProfile::CheckpointDamage;
    let (mut corrupted, mut skipped) = (0, 0);
    for seed in 0..50 {
        let cfg = real::sim_config(seed, profile(), false, damage);
        let run = real::simulate(cfg, damage.owner_config());
        if let Err(v) = run.check() {
            panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail);
        }
        corrupted += run.report.fault_counts.corrupt_checkpoint;
        skipped += run
            .report
            .notices
            .iter()
            .filter(|(_, n)| matches!(n, Notice::CheckpointSkipped { .. }))
            .count();
    }
    assert!(corrupted > 0, "corrupted checkpoints {corrupted}");
    assert!(skipped > 0, "skipped checkpoints {skipped}");
}

#[test]
fn checkpoint_damage_reaches_full_replay() {
    // Some run's final owner finds every checkpoint bad and replays from `log/1`.
    let damage = FaultProfile::CheckpointDamage;
    let full_replay = (0..300).find(|&seed| {
        let cfg = real::sim_config(seed, profile(), false, damage);
        let (skipped, existed) = real::simulate(cfg, damage.owner_config()).final_skips();
        existed >= 1 && skipped == existed
    });
    assert!(full_replay.is_some(), "no all-bad final recovery in 0..300");
}

#[test]
fn compactor_writes_checkpoints() {
    // Owners write no checkpoint: every `ckpt/` and `sum/` put is a compactor's. Checkpoints
    // and their summaries land in almost every standard run, the final recovery loads one, and the
    // compactors write them through the whole sequence (C6, C7).
    let (mut with_ckpt, mut with_sum, mut loaded) = (0, 0, 0);
    let mut cov = cambiumdb_core::coverage::Coverage::default();
    for seed in 0..20 {
        let run = simulate(standard(seed, false));
        run.check()
            .unwrap_or_else(|v| panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail));
        assert!(run.sim.compactor_count() >= 1, "seed {seed}: no compactor");
        let trace = run.sim.trace();
        let actors = run.sim.trace_actors();
        assert_eq!(trace.len(), actors.len());
        for (e, actor) in trace.iter().zip(actors) {
            if let StorageRequest::PutIfAbsent { key, .. } = &e.req {
                let k = key.as_str();
                if k.contains("/ckpt/") || k.contains("/sum/") {
                    assert!(
                        matches!(actor, Actor::Compactor(_)),
                        "seed {seed}: {k} put by {actor:?}"
                    );
                }
            }
        }
        let history = run.sim.storage().history();
        with_ckpt += usize::from(history.keys().any(|k| k.as_str().contains("/ckpt/")));
        with_sum += usize::from(history.keys().any(|k| k.as_str().contains("/sum/")));
        let c = run.coverage();
        let (skipped, existed) = run.final_skips();
        loaded += usize::from(existed > skipped);
        cov.merge(&c);
    }
    assert!(with_ckpt >= 18, "runs with a checkpoint: {with_ckpt}/20");
    assert!(with_sum >= 18, "runs with a summary: {with_sum}/20");
    assert!(
        loaded >= 15,
        "final recoveries that loaded a checkpoint: {loaded}/20"
    );
    for c in [CompactorTransition::C6, CompactorTransition::C7] {
        assert!(cov.count(Item::Compactor(c)) > 0, "{c:?} never reached");
    }
}

/// The blob half of invariant 14: a deleted blob that a live entry refers to fails the run,
/// while a deleted blob that no live entry refers to, of the final state or of any stored
/// checkpoint (what garbage collection may delete), does not.
#[test]
fn deleted_live_blob_is_invariant_14() {
    let ns = namespace();
    for seed in 0..50 {
        let run = simulate(standard(seed, false));
        run.check().expect("the unmodified run passes");
        let log = read_log(run.sim.storage(), &ns).expect("log decodes");
        let index = cambiumdb_core::index::replay(None, log).expect("the log replays");
        let live: Vec<_> = index
            .pinned_blobs()
            .into_iter()
            .map(|(s, h)| keys::blob(&ns, s, &h))
            .collect();
        let objects = run.sim.storage().objects();
        let in_checkpoints: Vec<_> = objects
            .iter()
            .filter(|(k, _)| k.as_str().starts_with(keys::ckpt_prefix(&ns).as_str()))
            .filter_map(|(_, b)| cambiumdb_core::encoding::decode_checkpoint(b).ok())
            .flat_map(|ck| ck.entries.into_values())
            .filter_map(|e| match e.location {
                Location::Blob { segment, hash } => Some(keys::blob(&ns, segment, &hash)),
                _ => None,
            })
            .collect();
        let dead: Vec<_> = objects
            .keys()
            .filter(|k| k.as_str().starts_with(keys::blob_prefix(&ns).as_str()))
            .filter(|k| !live.contains(k) && !in_checkpoints.contains(k))
            .cloned()
            .collect();
        let (Some(live), Some(dead)) = (live.first(), dead.first()) else {
            continue;
        };
        let mut run = run;
        run.sim.storage_mut().remove_planted(dead);
        run.check().expect("a dead blob may be deleted");
        run.sim.storage_mut().remove_planted(live);
        let v = run.check().expect_err("a live blob is gone");
        assert_eq!(v.id, 14, "{}", v.detail);
        return;
    }
    panic!("no seed in 0..50 left both a live and a dead blob");
}

/// The trim profile deletes history and drives stale owners into holes: over seeds 0..500 its
/// compactors delete log slots, blobs, checkpoints and summaries, and some owner's fence
/// witness restarts recovery (T27). Every run passes.
#[test]
fn trim_profile_deletes_and_restarts() {
    let trim = FaultProfile::Trim;
    let (mut log_deletes, mut blob_deletes, mut t27, mut passes) = (0, 0, 0, 0);
    for seed in 0..500 {
        let run = real::simulate(
            real::sim_config(seed, profile(), false, trim),
            trim.owner_config(),
        );
        if let Err(v) = run.check() {
            panic!("seed {seed}: invariant {} violated: {}", v.id, v.detail);
        }
        let deleted = run.sim.storage().ever_deleted();
        log_deletes += deleted
            .iter()
            .filter(|k| k.as_str().contains("/log/"))
            .count();
        blob_deletes += deleted
            .iter()
            .filter(|k| k.as_str().contains("/blob/"))
            .count();
        t27 += run.coverage().count(Item::Transition(Transition::T27));
        passes += run
            .report
            .compactor_notices
            .iter()
            .filter(|(_, n)| matches!(n, Notice::GcPass { .. }))
            .count();
    }
    eprintln!("trim 0..500: {passes} passes, {log_deletes} log and {blob_deletes} blob deletes, T27 {t27}");
    assert!(passes > 0 && log_deletes > 0 && blob_deletes > 0);
    assert!(t27 > 0, "no fence witness restarted recovery");
}
