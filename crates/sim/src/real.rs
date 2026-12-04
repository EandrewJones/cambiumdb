//! The simulator driving the real owner: fresh instance ids from the sim RNG, client retries,
//! crashes and zombies, then a final recovery on the finished log and the invariant check.
use crate::faults::FaultRates;
use crate::invariants::{
    check_invariants, checkpoints_at_start, FinalOwner, InvariantViolation, RunContext,
};
use crate::scenario::Scenario;
use crate::scheduler::{CompactorSetup, Sim, SimConfig, SimReport};
use crate::stepping::{OverrideStatus, ReqOp, Run};
use crate::storage_model::LatencyProfile;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::compactor::CompactorConfig;
use cambiumdb_core::cost::{BucketKind, Preset};
use cambiumdb_core::coverage::Coverage;
use cambiumdb_core::owner::{Notice, Owner};
use cambiumdb_core::types::{ClientTag, InstanceId, Instant, Namespace, Op, OwnerConfig};
use std::collections::BTreeMap;

/// The namespace every simulated owner serves.
pub fn namespace() -> Namespace {
    Namespace::new("sim").expect("valid namespace")
}

/// The bound on every clock's offset in a standard run (see [`FaultRates::clock_skew_ms`]).
pub const CLOCK_SKEW_MS: u64 = 2_000;

/// The defaults, including the finite 30 s op deadline, except that the
/// batch window is pinned (so a change to the default does not move the seeds), and op ids are
/// remembered for 20 s, short enough that a run (with its stalls and pauses) expires some.
/// `max_outcomes` is the workload's op count, so the count term rarely fires (the traffic a
/// resumed owner is sent adds a few ids beyond it).
pub fn owner_config() -> OwnerConfig {
    OwnerConfig {
        window_us: 10_000,
        op_retention_ms: 20_000,
        max_outcomes: 200,
        ..OwnerConfig::default()
    }
}

/// The share of `Committed` notices the standard runs drop (see [`FaultRates::notice_loss`]).
pub const NOTICE_LOSS: f64 = 0.02;

/// The fault mix of a standard run: 2% each of a landed-but-ambiguous put, an ambiguous put
/// that did not land, and a transient error on any request, plus 0.2% of requests stalling
/// for 31 s, past the op deadline, so that deadline `Unknown`s occur; and 2% of the owners'
/// notices to compactors lost. No checkpoint damage.
pub fn standard_faults() -> FaultRates {
    FaultRates {
        put_lands_but_ambiguous: 0.02,
        put_ambiguous_not_landed: 0.02,
        transient: 0.02,
        stall: 0.002,
        corrupt_checkpoint: 0.0,
        notice_loss: NOTICE_LOSS,
        clock_skew_ms: CLOCK_SKEW_MS,
    }
}

/// [`standard_faults`] plus 40% of checkpoint puts stored with one byte flipped, so recovery
/// must fall back past bad checkpoints.
pub fn checkpoint_damage_faults() -> FaultRates {
    FaultRates {
        corrupt_checkpoint: 0.4,
        ..standard_faults()
    }
}

/// A named fault mix and the owner config that goes with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultProfile {
    /// [`standard_faults`] with [`owner_config`].
    Standard,
    /// [`checkpoint_damage_faults`], with a checkpoint every 2 segments so many are written.
    CheckpointDamage,
}

impl FaultProfile {
    /// `"standard"` or `"checkpoint-damage"`.
    pub fn parse(s: &str) -> Option<FaultProfile> {
        match s {
            "standard" => Some(FaultProfile::Standard),
            "checkpoint-damage" => Some(FaultProfile::CheckpointDamage),
            _ => None,
        }
    }

    pub fn faults(self) -> FaultRates {
        match self {
            FaultProfile::Standard => standard_faults(),
            FaultProfile::CheckpointDamage => checkpoint_damage_faults(),
        }
    }

    pub fn owner_config(self) -> OwnerConfig {
        owner_config()
    }

    /// When the compactors write checkpoints: within 4 to 8 segments, so recovery from
    /// checkpoints is exercised (runs are tens of segments); with checkpoint damage every 1 to
    /// 2 segments, so many are written. Thinning keeps the default 2.
    pub fn checkpoint_policy(self) -> CheckpointPolicy {
        let (min_segments, max_segments) = match self {
            FaultProfile::Standard => (4, 8),
            FaultProfile::CheckpointDamage => (1, 2),
        };
        CheckpointPolicy {
            min_segments,
            max_segments,
            ..CheckpointPolicy::default()
        }
    }
}

/// The sim compactors' fallback poll: 2 s, so a lost notice is recovered within a run (the
/// default 5 min is longer than most runs).
pub const SIM_FALLBACK_POLL_US: u64 = 2_000_000;

/// The pool's memory budget in the sim: 16 KiB. A standard run's index estimate is 207 B per
/// path and 78 B per remembered op id (16 paths, up to 200 ids), so early in a run the index
/// stays resident between grants (C3) and later it is evicted after each one (C2): both kinds
/// of build, and `Evict`, occur in most runs.
pub const SIM_COMPACTOR_MEMORY_BYTES: u64 = 16 << 10;

/// The compactor config of a run under `profile`: the profile's checkpoint policy, a 2 s
/// fallback poll, and the defaults otherwise.
pub fn compactor_config(profile: FaultProfile) -> CompactorConfig {
    CompactorConfig {
        checkpoint: profile.checkpoint_policy(),
        fallback_poll_us: SIM_FALLBACK_POLL_US,
        ..CompactorConfig::default()
    }
}

/// A standard run: 4 clients, 200 ops over 16 paths, the profile's faults, a crash every 500
/// steps and a pause attempt every 33 steps on average, and clients that retry until they get a
/// definitive answer.
///
/// The pause rate is set so a gated sweep (`coverage::GATE_MIN_SEEDS` seeds) of each
/// configuration reaches every transition it can (see [`crate::coverage`]): a pause that
/// lands while an owner waits out a backoff during recovery lets its replacement overtake it
/// (T6, T24), and one that lands just before the replacement's fence lets the paused owner's
/// next segment race that fence (T21, T22). At 0.005 none of these occurred without `--zombie` in 2000 seeds.
///
/// One compactor runs ([`compactor_config`], [`SIM_COMPACTOR_MEMORY_BYTES`]); with `zombie`,
/// two race on the namespace, as the second owner races the first.
pub fn sim_config(
    seed: u64,
    latency: LatencyProfile,
    zombie: bool,
    profile: FaultProfile,
) -> SimConfig {
    SimConfig {
        seed,
        latency,
        faults: profile.faults(),
        clients: 4,
        ops: 200,
        paths: 16,
        zombie,
        crash_rate: 0.002,
        pause_rate: 0.03,
        max_resubmits: 1_000,
        max_steps: 2_000_000,
        compactors: CompactorSetup {
            namespace: namespace(),
            count: if zombie { 2 } else { 1 },
            config: compactor_config(profile),
            memory_bytes: SIM_COMPACTOR_MEMORY_BYTES,
        },
        idle_tail_us: 0,
    }
}

/// A finished run: the simulation, its report, and the instance id of every owner slot.
pub struct RealRun {
    pub sim: Sim<Owner>,
    pub report: SimReport,
    /// Each slot's instance id, by slot.
    pub instances: Vec<InstanceId>,
    /// The slot of the owner started on the finished log.
    pub final_owner: usize,
    /// When that owner started, with the run quiescent.
    pub final_start: Instant,
    /// Each scenario override's status, in list order.
    pub overrides: Vec<OverrideStatus>,
}

impl RealRun {
    /// A 64-bit FNV-1a hash of everything observable about the run: the report's fields, the
    /// storage trace and who issued each request, who acked what, the owner instance ids, the
    /// final owner, and the compactors' notices, closes, crashes and lost notices. Stable
    /// across refactors; any change means the run changed. It hashes explicit fields, not
    /// the `Debug` of [`SimReport`], so fields added to the report later do not move it.
    pub fn fingerprint(&self) -> u64 {
        fn feed(h: &mut u64, x: &dyn std::fmt::Debug) {
            for b in format!("{x:?}").bytes().chain(std::iter::once(b'\n')) {
                *h = (*h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        let r = &self.report;
        let mut h = 0xcbf2_9ce4_8422_2325_u64;
        feed(&mut h, &r.steps);
        feed(&mut h, &r.acks);
        feed(&mut h, &r.closed);
        feed(&mut h, &r.notices);
        feed(&mut h, &r.trace_len);
        feed(&mut h, &r.fault_counts);
        feed(&mut h, &r.hit_step_cap);
        feed(&mut h, &r.crashes);
        feed(&mut h, &r.pauses);
        feed(&mut h, &r.resubmits);
        feed(&mut h, &r.lost);
        feed(&mut h, &r.violation);
        feed(&mut h, &self.sim.trace());
        feed(&mut h, &self.sim.ack_owners());
        feed(&mut h, &self.instances);
        feed(&mut h, &self.final_owner);
        feed(&mut h, &self.final_start);
        feed(&mut h, &self.sim.owner_count());
        feed(&mut h, &r.compactor_notices);
        feed(&mut h, &r.compactor_closed);
        feed(&mut h, &r.compactor_crashes);
        feed(&mut h, &r.notices_lost);
        feed(&mut h, &self.sim.trace_actors());
        feed(&mut h, &self.sim.compactor_count());
        h
    }

    /// Checks spec section 5.7's invariants 1-11 on this run (11 is judged per step, as each ack happens).
    pub fn check(&self) -> Result<(), InvariantViolation> {
        check_parts(
            &self.sim,
            &self.report,
            &self.instances,
            self.final_owner,
            self.final_start,
        )
    }

    /// Coverage summed over every owner and compactor of the run: crashed, live, paused and
    /// closed.
    pub fn coverage(&self) -> Coverage {
        let mut total = Coverage::default();
        for m in self.sim.dead_machines() {
            total.merge(m.coverage());
        }
        for i in 0..self.sim.owner_count() {
            if let Some(m) = self.sim.machine(i) {
                total.merge(m.coverage());
            }
        }
        for m in self.sim.dead_compactors() {
            total.merge(m.coverage());
        }
        for c in 0..self.sim.compactor_count() {
            if let Some(m) = self.sim.compactor(c) {
                total.merge(m.coverage());
            }
        }
        total
    }

    /// How many checkpoints the final owner skipped, and how many existed when it started.
    /// Equal and nonzero means every checkpoint was bad and it replayed from `log/1`.
    pub fn final_skips(&self) -> (usize, usize) {
        let skipped = self
            .report
            .notices
            .iter()
            .filter(|(slot, n)| {
                *slot == self.final_owner && matches!(n, Notice::CheckpointSkipped { .. })
            })
            .count();
        let existed = checkpoints_at_start(
            self.sim.storage(),
            self.sim.trace(),
            &namespace(),
            self.final_start,
        )
        .len();
        (skipped, existed)
    }

    /// The op submitted under `tag`.
    pub fn op_of(&self, tag: ClientTag) -> &Op {
        &self.sim.submissions()[&tag]
    }
}

/// Checks spec section 5.7's invariants 1-11 on a finished run given by its parts, so a
/// [`Run`] can check before it has built its [`RealRun`].
pub(crate) fn check_parts(
    sim: &Sim<Owner>,
    report: &SimReport,
    instances: &[InstanceId],
    final_owner: usize,
    final_start: Instant,
) -> Result<(), InvariantViolation> {
    let mut owner_indexes: Vec<_> = sim.dead_machines().iter().map(|m| m.index()).collect();
    owner_indexes.extend((0..sim.owner_count()).filter_map(|i| sim.machine(i).map(|m| m.index())));
    let mut compactor_indexes: Vec<_> = sim
        .dead_compactors()
        .iter()
        .filter_map(|m| m.index())
        .collect();
    compactor_indexes.extend(
        (0..sim.compactor_count()).filter_map(|c| sim.compactor(c).and_then(|m| m.index())),
    );
    let final_machine = sim.machine(final_owner);
    let slot_outcome = |slot: usize, id: &_| sim.machine(slot).map(|m: &Owner| m.outcome(id));
    let outcome = |id: &_| final_machine.and_then(|m| m.outcome(id));
    let ctx = RunContext {
        ns: &namespace(),
        submissions: sim.submissions(),
        ack_owners: sim.ack_owners(),
        instances,
        lost: &report.lost,
        owner_indexes,
        compactor_indexes,
        compactor_notices: &report.compactor_notices,
        compactor_closed: &report.compactor_closed,
        trace_actors: sim.trace_actors(),
        final_owner: final_machine.map(|m| FinalOwner {
            phase: m.phase_name(),
            index: m.index(),
            outcome: &outcome,
        }),
        hit_step_cap: report.hit_step_cap,
        slot_outcome: &slot_outcome,
        per_step: report.violation.as_ref(),
        notices: &report.notices,
        final_slot: final_owner,
        final_start,
    };
    check_invariants(
        sim.storage(),
        &report.acks,
        &report.closed,
        sim.trace(),
        &ctx,
    )
}

/// Runs the configured simulation to quiescence under the per-step [`crate::invariants::LogChecker`], then,
/// with crashes and pauses off, starts one more owner on the finished log and runs until it
/// has recovered and gone idle. A [`Run`] of the plain scenario, without events, finished.
pub fn simulate(cfg: SimConfig, owner: OwnerConfig) -> RealRun {
    Run::quiet(Scenario::plain(cfg, owner)).finish()
}

/// The workload of [`budget_run`]: ops offered.
pub const BUDGET_OPS: u32 = 10_000;
/// The workload of [`budget_run`]: clients. The generator spaces each client's arrivals by a
/// mean of 10 ms (`workload::MAX_GAP_US` / 2), so 10 clients offer 1,000 ops/s.
pub const BUDGET_CLIENTS: u32 = 10;

/// The idle the [`budget_run`] ends with, after its last write: 60 s.
pub const BUDGET_IDLE_US: u64 = 60_000_000;

/// What [`budget_run`] measured.
#[derive(Debug, Clone)]
pub struct RequestCounts {
    /// Completed requests by kind and key prefix (`epoch`, `log`, `ckpt`, `blob`, `sum`, `other`),
    /// over the workload, not the final recovery's owner (which opens a finished log: its
    /// epoch put, listings, reads and fence segment are an open's cost, not the steady state's).
    pub counts: BTreeMap<(ReqOp, &'static str), u64>,
    /// Ops the clients submitted.
    pub ops: u32,
    /// The mean encoded size of a log segment, bytes.
    pub mean_segment_bytes: u64,
    /// The encoded size of the newest checkpoint, 0 if none was written.
    pub last_checkpoint_bytes: u64,
    /// GETs of `log/` started during the run's final [`BUDGET_IDLE_US`] of idle, with every
    /// compactor caught up.
    pub idle_log_gets: u64,
}

impl RequestCounts {
    /// Completed requests of `op` under `prefix` (0 if none).
    pub fn count(&self, op: ReqOp, prefix: &str) -> u64 {
        self.counts
            .iter()
            .filter(|((o, p), _)| *o == op && *p == prefix)
            .map(|(_, n)| *n)
            .sum()
    }
}

/// The request-budget workload (spec section 1.5): [`BUDGET_OPS`] ops at about 1,000/s, no
/// faults, no crashes or pauses, the S3 Standard latency profile, under `preset`'s own owner
/// configuration on a Standard bucket (not the sim's pinned `window_us`: the budget is per
/// preset), and one compactor with the preset's checkpoint policy, fallback poll and memory
/// budget (on an 8 GiB host). The run ends with [`BUDGET_IDLE_US`] of idle. Returns what the
/// storage model counted.
pub fn budget_run(preset: Preset, seed: u64) -> RequestCounts {
    let cfg = SimConfig {
        seed,
        latency: LatencyProfile::s3_standard(),
        faults: FaultRates::none(),
        clients: BUDGET_CLIENTS,
        ops: BUDGET_OPS,
        paths: 16,
        zombie: false,
        crash_rate: 0.0,
        pause_rate: 0.0,
        max_resubmits: 0,
        max_steps: 5_000_000,
        compactors: CompactorSetup {
            namespace: namespace(),
            count: 1,
            config: CompactorConfig {
                checkpoint: preset.checkpoint_policy(),
                fallback_poll_us: preset.fallback_poll_us(),
                ..CompactorConfig::default()
            },
            memory_bytes: preset.compactor_memory_bytes(8 << 30),
        },
        idle_tail_us: BUDGET_IDLE_US,
    };
    let run = simulate(cfg, preset.owner_config(BucketKind::Standard));
    if let Err(v) = run.check() {
        panic!("budget run violated invariant {}: {}", v.id, v.detail);
    }
    assert!(!run.report.hit_step_cap, "budget run hit the step cap");
    let ns = namespace();
    let objects = run.sim.storage().objects();
    let log_prefix = format!("ns/{}/log/", ns.as_str());
    let ckpt_prefix = format!("ns/{}/ckpt/", ns.as_str());
    let logs: Vec<u64> = objects
        .iter()
        .filter(|(k, _)| k.as_str().starts_with(&log_prefix))
        .map(|(_, v)| v.len() as u64)
        .collect();
    let newest_ckpt = objects
        .iter()
        .rfind(|(k, _)| k.as_str().starts_with(&ckpt_prefix))
        .map_or(0, |(_, v)| v.len() as u64);
    let idle_from = run
        .report
        .idle_from
        .expect("the budget run has an idle tail");
    let idle_log_gets = run
        .sim
        .trace()
        .iter()
        .filter(|e| e.start >= idle_from && e.start < run.final_start)
        .filter(|e| {
            matches!(&e.req, cambiumdb_core::storage::StorageRequest::Get { key, .. }
                if key.as_str().starts_with(&log_prefix))
        })
        .count() as u64;
    RequestCounts {
        counts: run.sim.storage().request_counts_before(run.final_start),
        ops: BUDGET_OPS,
        mean_segment_bytes: logs.iter().sum::<u64>() / logs.len().max(1) as u64,
        last_checkpoint_bytes: newest_ckpt,
        idle_log_gets,
    }
}

/// One run of `seed` under `profile`, checked.
pub fn run_seed(
    seed: u64,
    latency: LatencyProfile,
    zombie: bool,
    profile: FaultProfile,
) -> Result<SimReport, InvariantViolation> {
    let run = simulate(
        sim_config(seed, latency, zombie, profile),
        profile.owner_config(),
    );
    run.check()?;
    Ok(run.report)
}
