//! `cambiumdb-sim run --seeds A..B [--profile P] [--faults F] [--zombie] [--jobs N]` (`--jobs`
//! defaults to 4)
//! `cambiumdb-sim replay --seed S [--trace] [--profile P] [--faults F] [--zombie]`
//! `cambiumdb-sim replay --genome FILE [--trace]`
//! `cambiumdb-sim replay --scenario FILE [--trace]`
//! `cambiumdb-sim find --scenario FILE --seeds A..B --want ITEM[,ITEM...] [--jobs N] [--max M]`
//! `cambiumdb-sim search --secs N [--search-seed S] [--out DIR] [--random-baseline |
//! --seed-baseline]`
//!
//! `run` checks every seed in `A..B` (end exclusive) against the invariants, in parallel, and
//! exits 1 if any fails. It then prints the owners' transition coverage summed over the sweep
//! and, with at least `GATE_MIN_SEEDS` seeds, also exits 1 if an item the configuration is
//! expected to reach never was (see `cambiumdb_sim::coverage`). `replay` re-runs one seed (or
//! one genome file) deterministically, optionally printing its storage trace and acks.
//! `replay --scenario` runs a scenario file (the same run the page steps), prints what `replay`
//! prints and one line per override, and exits 1 if an invariant fails or any override is not
//! applied. `find` runs the scenario under each seed in `A..B` and lists (at most `--max`,
//! default 20) the seeds where every override applies, every `--want` is reached (an item as
//! `coverage` prints it, such as `T21`, `slot:OlderWhileFencing` or `outcome:Unknown`, or a
//! transition pair `T20>T21`) and the invariants hold; it exits 1 if there are none.
//! Profiles: `s3-standard` (default), `s3-express`, `seaweedfs-local`. Fault profiles:
//! `standard` (default), `checkpoint-damage`, `trim`.
//!
//! `search` runs the coverage-guided genome search (`cambiumdb_sim::search`) for N seconds of
//! wall time, writing each kept genome to `DIR/NNNN.genome` as it is found (default
//! `target/search-corpus/`, created if missing; files are numbered after the highest index
//! already there), and prints the distinct transition pairs seen over time. The committed
//! corpus in `crates/sim/corpus/` is a trimmed set: refresh it by searching into a scratch
//! directory and trimming, never by searching into it (see the crate README). Two unguided
//! baselines print the same lines for the same time: `--random-baseline` runs fresh
//! `Genome::random` draws from the search seed (the search's own genome space, without its
//! corpus or mutation), and `--seed-baseline` runs plain seeds 0.. of `run`'s configuration.
//!
//! Flags a command would ignore are rejected: `search` takes `--profile`, `--faults` and
//! `--zombie` only with `--seed-baseline`, and `replay --genome` takes no `--seed` or
//! configuration flags (the genome holds its whole configuration), and neither does
//! `replay --scenario`. `find` takes none of those and no `--trace`.
// The binary runs natively only, so the determinism guard in `crates/sim/clippy.toml` (no std
// f64 transcendentals) is for the library.
#![allow(clippy::disallowed_methods)]
use cambiumdb_core::coverage::Coverage;
use cambiumdb_core::coverage::Transition;
use cambiumdb_core::owner::Notice;
use cambiumdb_core::storage::{StorageRequest, StorageResponse};
use cambiumdb_core::types::Outcome;
use cambiumdb_core::types::OwnerConfig;
use cambiumdb_sim::coverage::{gate, parse_want, table, Want, GATE_MIN_SEEDS};
use cambiumdb_sim::genome::Genome;
use cambiumdb_sim::invariants::InvariantViolation;
use cambiumdb_sim::real::{sim_config, simulate, FaultProfile, RealRun};
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::scheduler::Actor;
use cambiumdb_sim::search::Search;
use cambiumdb_sim::stepping::{OverrideState, Run};
use cambiumdb_sim::{LatencyProfile, SimConfig, SimReport};
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const USAGE: &str = "usage:
  cambiumdb-sim run --seeds A..B [--profile s3-standard|s3-express|seaweedfs-local]
      [--faults standard|checkpoint-damage|trim] [--zombie] [--jobs N]
      --jobs N   worker threads (default 4, fixed; the sweep never sizes itself to the machine)
  cambiumdb-sim replay --seed S [--trace] [--profile P] [--faults F] [--zombie]
  cambiumdb-sim replay --genome FILE [--trace]
  cambiumdb-sim replay --scenario FILE [--trace]
  cambiumdb-sim find --scenario FILE --seeds A..B --want ITEM[,ITEM...] [--jobs N] [--max M]
      --want     items as `run` prints them (T21, slot:OlderWhileFencing, outcome:Unknown),
                 or a transition pair (T20>T21); every one must be reached
      --max M    list at most M seeds (default 20)
  cambiumdb-sim search --secs N [--search-seed S] [--out DIR] [--random-baseline | --seed-baseline]
      --out DIR          where kept genomes go (default target/search-corpus/)
      --random-baseline  run random genomes from the search seed instead, unguided
      --seed-baseline    run plain seeds 0.. (with --profile, --faults, --zombie) instead";

/// Where `search` writes kept genomes unless `--out` says otherwise: a scratch directory, not
/// the committed (trimmed) corpus in `crates/sim/corpus/`.
const DEFAULT_SEARCH_DIR: &str = "target/search-corpus/";

/// `search` prints a progress line at least this often.
const PROGRESS_EVERY: Duration = Duration::from_secs(10);

/// How many seeds `find` lists unless `--max` says otherwise.
const DEFAULT_MAX: usize = 20;

/// Worker threads for `run`. A fixed constant, so a sweep never takes over the whole machine.
const DEFAULT_JOBS: usize = 4;

/// An unguided run of `search`'s time budget, for comparison with the search.
#[derive(Clone, Copy)]
enum Baseline {
    /// Fresh `Genome::random` draws from the search seed: the search's genome space.
    RandomGenomes,
    /// Seeds 0.. of `run`'s configuration (`--profile`, `--faults`, `--zombie`).
    Seeds,
}

struct Args {
    cmd: String,
    seeds: Option<(u64, u64)>,
    seed: Option<u64>,
    profile: LatencyProfile,
    faults: FaultProfile,
    zombie: bool,
    trace: bool,
    jobs: usize,
    secs: Option<u64>,
    search_seed: u64,
    out: PathBuf,
    baseline: Option<Baseline>,
    genome: Option<PathBuf>,
    scenario: Option<PathBuf>,
    wants: Vec<Want>,
    max: usize,
    /// Every flag given, in order, so a command can reject the ones it would ignore.
    given: Vec<String>,
}

impl Args {
    /// An error naming the first of `flags` that was given, if any: `what` does not take it.
    fn reject(&self, what: &str, flags: &[&str]) -> Result<(), String> {
        match self.given.iter().find(|f| flags.contains(&f.as_str())) {
            Some(f) => Err(format!("{what} does not take {f}")),
            None => Ok(()),
        }
    }
}

fn parse() -> Result<Args, String> {
    let mut it = std::env::args().skip(1);
    let cmd = it.next().ok_or("missing command")?;
    let mut a = Args {
        cmd,
        seeds: None,
        seed: None,
        profile: LatencyProfile::s3_standard(),
        faults: FaultProfile::Standard,
        zombie: false,
        trace: false,
        jobs: DEFAULT_JOBS,
        secs: None,
        search_seed: 0,
        out: PathBuf::from(DEFAULT_SEARCH_DIR),
        given: Vec::new(),
        baseline: None,
        genome: None,
        scenario: None,
        wants: Vec::new(),
        max: DEFAULT_MAX,
    };
    while let Some(flag) = it.next() {
        a.given.push(flag.clone());
        let mut value = || it.next().ok_or(format!("{flag} needs a value"));
        match flag.as_str() {
            "--seeds" => {
                let v = value()?;
                let (lo, hi) = v.split_once("..").ok_or("--seeds takes A..B")?;
                let n = |s: &str| s.parse::<u64>().map_err(|e| format!("--seeds: {e}"));
                a.seeds = Some((n(lo)?, n(hi)?));
            }
            "--seed" => a.seed = Some(value()?.parse().map_err(|e| format!("--seed: {e}"))?),
            "--profile" => {
                a.profile = match value()?.as_str() {
                    "s3-standard" => LatencyProfile::s3_standard(),
                    "s3-express" => LatencyProfile::s3_express(),
                    "seaweedfs-local" => LatencyProfile::seaweedfs_local(),
                    p => return Err(format!("unknown profile {p}")),
                }
            }
            "--faults" => {
                let v = value()?;
                a.faults = FaultProfile::parse(&v).ok_or(format!("unknown fault profile {v}"))?;
            }
            "--jobs" => a.jobs = value()?.parse().map_err(|e| format!("--jobs: {e}"))?,
            "--secs" => a.secs = Some(value()?.parse().map_err(|e| format!("--secs: {e}"))?),
            "--search-seed" => {
                a.search_seed = value()?
                    .parse()
                    .map_err(|e| format!("--search-seed: {e}"))?
            }
            "--out" => a.out = PathBuf::from(value()?),
            "--random-baseline" => a.baseline = Some(Baseline::RandomGenomes),
            "--seed-baseline" => a.baseline = Some(Baseline::Seeds),
            "--genome" => a.genome = Some(PathBuf::from(value()?)),
            "--scenario" => a.scenario = Some(PathBuf::from(value()?)),
            "--want" => {
                for w in value()?.split(',') {
                    a.wants
                        .push(parse_want(w).map_err(|e| format!("--want: {e}"))?);
                }
            }
            "--max" => a.max = value()?.parse().map_err(|e| format!("--max: {e}"))?,
            "--zombie" => a.zombie = true,
            "--trace" => a.trace = true,
            f => return Err(format!("unknown flag {f}")),
        }
    }
    if a.cmd == "replay" && a.genome.is_some() {
        let what = "replay --genome (the genome holds its whole configuration)";
        a.reject(what, &["--seed", "--profile", "--faults", "--zombie"])?;
    }
    if a.cmd == "replay" && a.scenario.is_some() {
        let what = "replay --scenario (the scenario holds its whole configuration)";
        a.reject(
            what,
            &["--seed", "--genome", "--profile", "--faults", "--zombie"],
        )?;
    }
    if a.cmd == "find" {
        let what = "find (the scenario holds its whole configuration)";
        a.reject(
            what,
            &[
                "--seed",
                "--genome",
                "--profile",
                "--faults",
                "--zombie",
                "--trace",
            ],
        )?;
    }
    if a.cmd == "search" && !matches!(a.baseline, Some(Baseline::Seeds)) {
        let what = "search (only --seed-baseline runs a fixed configuration)";
        a.reject(what, &["--profile", "--faults", "--zombie"])?;
    }
    Ok(a)
}

fn main() -> ExitCode {
    let args = match parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match (
        args.cmd.as_str(),
        args.seeds,
        args.seed,
        args.genome.as_deref(),
        args.secs,
    ) {
        ("run", Some(range), ..) => run(range, &args),
        ("find", Some(range), ..) if args.scenario.is_some() && !args.wants.is_empty() => {
            find(range, &args)
        }
        ("replay", _, _, _, _) if args.scenario.is_some() => replay_scenario(&args),
        ("replay", _, _, Some(path), _) => replay_genome(path, &args),
        ("replay", _, Some(seed), ..) => replay_seed(seed, &args),
        ("search", .., Some(secs)) if args.baseline.is_some() => {
            baseline(Duration::from_secs(secs), &args)
        }
        ("search", .., Some(secs)) => search(Duration::from_secs(secs), &args),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

#[derive(Default)]
struct Totals {
    passed: u64,
    steps: u64,
    crashes: u64,
    pauses: u64,
    resubmits: u64,
    committed: u64,
    conflicts: u64,
    unknown: u64,
    not_committed: u64,
    expired: u64,
    fenced: u64,
    corrupted_checkpoints: u64,
    skipped_checkpoints: u64,
    compactor_crashes: u64,
    notices_lost: u64,
    compactor_skips: u64,
    compactor_reloads: u64,
    gc_passes: u64,
    gc_deleted: u64,
    failures: Vec<(u64, InvariantViolation)>,
    /// Every owner's coverage, over every seed (failed ones too).
    coverage: Coverage,
}

impl Totals {
    fn add(&mut self, r: &SimReport) {
        self.passed += 1;
        self.steps += r.steps;
        self.crashes += u64::from(r.crashes);
        self.pauses += u64::from(r.pauses);
        self.resubmits += u64::from(r.resubmits);
        self.fenced += r.closed.len() as u64;
        self.corrupted_checkpoints += r.fault_counts.corrupt_checkpoint;
        self.skipped_checkpoints += r
            .notices
            .iter()
            .filter(|(_, n)| matches!(n, Notice::CheckpointSkipped { .. }))
            .count() as u64;
        self.compactor_crashes += u64::from(r.compactor_crashes);
        self.notices_lost += u64::from(r.notices_lost);
        for (_, n) in &r.compactor_notices {
            match n {
                Notice::CheckpointSkipped { .. } => self.compactor_skips += 1,
                Notice::CompactorReloaded { .. } => self.compactor_reloads += 1,
                Notice::GcPass { deleted, .. } => {
                    self.gc_passes += 1;
                    self.gc_deleted += deleted;
                }
                // Only owners restart recovery.
                Notice::RecoveryRestarted { .. } | Notice::RestartCapReached { .. } => {}
            }
        }
        for (_, o, _) in &r.acks {
            match o {
                Outcome::Committed { .. } => self.committed += 1,
                Outcome::Conflict { .. } => self.conflicts += 1,
                Outcome::Unknown => self.unknown += 1,
                Outcome::NotCommitted => self.not_committed += 1,
                Outcome::Expired => self.expired += 1,
            }
        }
    }
}

fn run((lo, hi): (u64, u64), args: &Args) -> ExitCode {
    let started = Instant::now();
    let next = AtomicU64::new(lo);
    let totals = Mutex::new(Totals::default());
    std::thread::scope(|s| {
        for _ in 0..args.jobs.max(1) {
            s.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= hi {
                    break;
                }
                let run = simulate(
                    sim_config(seed, args.profile, args.zombie, args.faults),
                    args.faults.owner_config(),
                );
                let result = run.check();
                let coverage = run.coverage();
                let mut t = totals.lock().expect("no panics while holding the lock");
                t.coverage.merge(&coverage);
                match result {
                    Ok(()) => t.add(&run.report),
                    Err(v) => t.failures.push((seed, v)),
                }
            });
        }
    });
    let mut t = totals
        .into_inner()
        .expect("no panics while holding the lock");
    t.failures.sort_by_key(|(seed, _)| *seed);
    let secs = started.elapsed().as_secs_f64();
    println!(
        "seeds {lo}..{hi}{}{}: {} passed, {} failed in {secs:.1}s wall ({} jobs)",
        if args.zombie { " (zombie)" } else { "" },
        faults_label(args.faults),
        t.passed,
        t.failures.len(),
        args.jobs
    );
    println!(
        "  steps {}, crashes {}, pauses {}, resubmits {}, closes {}; acks: committed {}, \
         conflict {}, unknown {}, not-committed {}, expired {}; checkpoints: corrupted {}, \
         skipped {}",
        t.steps,
        t.crashes,
        t.pauses,
        t.resubmits,
        t.fenced,
        t.committed,
        t.conflicts,
        t.unknown,
        t.not_committed,
        t.expired,
        t.corrupted_checkpoints,
        t.skipped_checkpoints
    );
    println!(
        "  compactors: crashes {}, notices lost {}, checkpoints skipped {}, reloads {}, \
         gc passes {} deleting {} objects (C rows below: their transitions)",
        t.compactor_crashes,
        t.notices_lost,
        t.compactor_skips,
        t.compactor_reloads,
        t.gc_passes,
        t.gc_deleted
    );
    for (seed, v) in &t.failures {
        println!("  FAIL seed {seed}: invariant {}: {}", v.id, v.detail);
    }
    println!("coverage:");
    print!("{}", table(&t.coverage, args.zombie, args.faults));
    let gate_ok = if hi.saturating_sub(lo) >= GATE_MIN_SEEDS {
        let missing = gate(&t.coverage, args.zombie, args.faults);
        for item in &missing {
            println!("  MISSING {item}: expected in this configuration, never reached");
        }
        missing.is_empty()
    } else {
        println!("coverage gate skipped: fewer than {GATE_MIN_SEEDS} seeds");
        true
    };
    if t.failures.is_empty() && gate_ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Replays the genome in `path`, as `replay` does a seed.
fn replay_genome(path: &Path, args: &Args) -> ExitCode {
    let genome = match std::fs::read_to_string(path)
        .map_err(|e| e.to_string())
        .and_then(|text| Genome::parse(&text))
    {
        Ok(g) => g,
        Err(e) => {
            eprintln!("{}: {e}", path.display());
            return ExitCode::from(2);
        }
    };
    let (cfg, owner) = genome.to_config();
    replay(&path.display().to_string(), cfg, owner, args)
}

fn replay_seed(seed: u64, args: &Args) -> ExitCode {
    let label = format!(
        "seed {seed}{}{}",
        if args.zombie { " (zombie)" } else { "" },
        faults_label(args.faults)
    );
    let cfg = sim_config(seed, args.profile, args.zombie, args.faults);
    replay(&label, cfg, args.faults.owner_config(), args)
}

fn replay(label: &str, cfg: SimConfig, owner: OwnerConfig, args: &Args) -> ExitCode {
    let run = simulate(cfg, owner);
    if replay_report(label, &run, args) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Prints `run` as `replay` does (trace and acks if asked, the summary line, the invariant
/// verdict); true if the invariants hold.
fn replay_report(label: &str, run: &RealRun, args: &Args) -> bool {
    if args.trace {
        for (i, (e, actor)) in run
            .sim
            .trace()
            .iter()
            .zip(run.sim.trace_actors())
            .enumerate()
        {
            let who = match actor {
                Actor::Owner(o) => format!("owner {o}"),
                Actor::Compactor(c) => format!("compactor {c}"),
                Actor::Reader(r) => format!("reader {r}"),
            };
            println!(
                "{i:>6} {:>10}..{:>10}us {who:<12} {} -> {}",
                e.start.0,
                e.end.0,
                describe_request(&e.req),
                describe_response(&e.resp)
            );
        }
        for ((tag, outcome, at), owner) in run.report.acks.iter().zip(run.sim.ack_owners()) {
            println!(
                "ack {:>10}us owner {owner} tag {}: {outcome:?}",
                at.0, tag.0
            );
        }
        for key in run.sim.storage().corrupted() {
            println!("corrupted {}", key.as_str());
        }
        for (owner, n) in &run.report.notices {
            match n {
                Notice::CheckpointSkipped {
                    segment, reason, ..
                } => {
                    println!(
                        "notice owner {owner}: skipped checkpoint segment {}: {reason}",
                        segment.0
                    );
                }
                Notice::CompactorReloaded { reason } => {
                    println!("notice owner {owner}: compactor reloaded: {reason}");
                }
                Notice::GcPass { .. }
                | Notice::RecoveryRestarted { .. }
                | Notice::RestartCapReached { .. } => {
                    println!("notice owner {owner}: {n:?}")
                }
            }
        }
        for (c, n) in &run.report.compactor_notices {
            match n {
                Notice::CheckpointSkipped {
                    segment, reason, ..
                } => {
                    println!(
                        "notice compactor {c}: skipped checkpoint segment {}: {reason}",
                        segment.0
                    );
                }
                Notice::CompactorReloaded { reason } => {
                    println!("notice compactor {c}: reloaded: {reason}");
                }
                Notice::GcPass { .. }
                | Notice::RecoveryRestarted { .. }
                | Notice::RestartCapReached { .. } => {
                    println!("notice compactor {c}: {n:?}")
                }
            }
        }
    }
    let r = &run.report;
    println!(
        "{label}: steps {}, trace {}, acks {}, crashes {}, pauses {}, resubmits {}, \
         lost {}, owners {}, closed {:?}",
        r.steps,
        r.trace_len,
        r.acks.len(),
        r.crashes,
        r.pauses,
        r.resubmits,
        r.lost.len(),
        run.sim.owner_count(),
        r.closed
    );
    match run.check() {
        Ok(()) => {
            println!("all invariants hold");
            true
        }
        Err(v) => {
            println!("invariant {} violated: {}", v.id, v.detail);
            false
        }
    }
}

/// Reads and parses the scenario file at `path`.
fn load_scenario(path: &Path) -> Result<Scenario, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Scenario::from_json(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// Replays the scenario file, as the page runs it, then reports each override. Fails if an
/// invariant fails or any override is not applied.
fn replay_scenario(args: &Args) -> ExitCode {
    let path = args.scenario.as_deref().expect("--scenario given");
    let scenario = match load_scenario(path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let run = Run::new(scenario).finish();
    let mut ok = replay_report(&path.display().to_string(), &run, args);
    for o in &run.overrides {
        let i = o.index;
        match &o.state {
            OverrideState::Applied { sim_step } => {
                println!("override {i}: applied at step {sim_step}");
            }
            OverrideState::Inapplicable { sim_step, why } => {
                println!("override {i}: inapplicable at step {sim_step}: {why}");
                ok = false;
            }
            OverrideState::Pending => {
                println!("override {i}: pending (never matched, or its put never completed)");
                ok = false;
            }
        }
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Runs the scenario under each seed in `lo..hi` and lists the seeds that reach every want.
fn find((lo, hi): (u64, u64), args: &Args) -> ExitCode {
    let path = args.scenario.as_deref().expect("--scenario given");
    let scenario = match load_scenario(path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let next = AtomicU64::new(lo);
    let found: Mutex<Vec<(u64, u64)>> = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..args.jobs.max(1) {
            s.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= hi {
                    break;
                }
                let run = Run::new(scenario.with_seed(seed)).finish();
                let cov = run.coverage();
                let reached = run
                    .overrides
                    .iter()
                    .all(|o| matches!(o.state, OverrideState::Applied { .. }))
                    && args.wants.iter().all(|w| match *w {
                        Want::Item(item) => cov.count(item) > 0,
                        Want::Pair(a, b) => cov.pair(a, b) > 0,
                    })
                    && run.check().is_ok();
                if reached {
                    found
                        .lock()
                        .expect("no panics while holding the lock")
                        .push((seed, run.report.steps));
                }
            });
        }
    });
    let mut found = found
        .into_inner()
        .expect("no panics while holding the lock");
    found.sort_unstable();
    for (seed, steps) in found.iter().take(args.max) {
        println!("seed {seed}: steps {steps}");
    }
    println!("found {} of {} seeds", found.len(), hi.saturating_sub(lo));
    if found.is_empty() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

/// One progress line of `search`; `--random-baseline` prints the same.
fn progress(started: Instant, steps: u64, corpus: usize, pairs: usize) {
    println!(
        "{:>6.0}s steps {steps} corpus {corpus} pairs {pairs}",
        started.elapsed().as_secs_f64()
    );
}

/// The next free genome index in `dir`: one past the highest `NNNN.genome` there.
fn next_index(dir: &Path) -> std::io::Result<u32> {
    let mut next = 0;
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let index = name
            .to_str()
            .and_then(|n| n.strip_suffix(".genome"))
            .and_then(|n| n.parse::<u32>().ok());
        if let Some(i) = index {
            next = next.max(i + 1);
        }
    }
    Ok(next)
}

fn search(budget: Duration, args: &Args) -> ExitCode {
    if let Err(e) = std::fs::create_dir_all(&args.out) {
        eprintln!("{}: {e}", args.out.display());
        return ExitCode::FAILURE;
    }
    let mut index = match next_index(&args.out) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("{}: {e}", args.out.display());
            return ExitCode::FAILURE;
        }
    };
    println!(
        "search seed {} for {}s, writing to {} from index {index:04}",
        args.search_seed,
        budget.as_secs(),
        args.out.display()
    );
    let started = Instant::now();
    let mut last_print = started;
    let mut search = Search::new(args.search_seed);
    let mut steps = 0u64;
    let mut printed = 0u64;
    let mut failures = Vec::new();
    while started.elapsed() < budget {
        let r = search.step();
        steps += 1;
        if r.kept {
            let path = args.out.join(format!("{index:04}.genome"));
            index += 1;
            if let Err(e) = std::fs::write(&path, r.genome.to_text()) {
                eprintln!("{}: {e}", path.display());
                return ExitCode::FAILURE;
            }
            if let Some(v) = &r.violation {
                println!(
                    "FAIL {}: invariant {} violated: {}",
                    path.display(),
                    v.id,
                    v.detail
                );
                failures.push(path);
            }
        }
        if last_print.elapsed() >= PROGRESS_EVERY {
            last_print = Instant::now();
            printed = steps;
            progress(started, steps, search.corpus().len(), search.pairs_seen());
        }
    }
    if printed != steps {
        progress(started, steps, search.corpus().len(), search.pairs_seen());
    }
    if failures.is_empty() {
        ExitCode::SUCCESS
    } else {
        println!(
            "{} failing genomes (replay each with `replay --genome FILE --trace`):",
            failures.len()
        );
        for path in &failures {
            println!("  {}", path.display());
        }
        ExitCode::FAILURE
    }
}

fn baseline(budget: Duration, args: &Args) -> ExitCode {
    let mode = args.baseline.expect("baseline mode");
    match mode {
        Baseline::RandomGenomes => println!(
            "random-genome baseline, search seed {}, for {}s",
            args.search_seed,
            budget.as_secs()
        ),
        Baseline::Seeds => println!(
            "seed baseline{}{} for {}s",
            if args.zombie { " (zombie)" } else { "" },
            faults_label(args.faults),
            budget.as_secs()
        ),
    }
    let mut rng = ChaCha8Rng::seed_from_u64(args.search_seed);
    let started = Instant::now();
    let mut last_print = started;
    let mut seen: BTreeSet<(Transition, Transition)> = BTreeSet::new();
    let mut failures = 0u64;
    let mut runs = 0u64;
    let mut printed = 0u64;
    while started.elapsed() < budget {
        let (run, genome) = match mode {
            Baseline::RandomGenomes => {
                let g = Genome::random(&mut rng);
                (g.run(), Some(g))
            }
            Baseline::Seeds => (
                simulate(
                    sim_config(runs, args.profile, args.zombie, args.faults),
                    args.faults.owner_config(),
                ),
                None,
            ),
        };
        if let Err(v) = run.check() {
            match genome {
                Some(g) => println!(
                    "FAIL random genome {runs}: invariant {}: {}\n{}",
                    v.id,
                    v.detail,
                    g.to_text()
                ),
                None => println!("FAIL seed {runs}: invariant {}: {}", v.id, v.detail),
            }
            failures += 1;
        }
        seen.extend(run.coverage().pairs().map(|(pair, _)| pair));
        runs += 1;
        if last_print.elapsed() >= PROGRESS_EVERY {
            last_print = Instant::now();
            printed = runs;
            progress(started, runs, 0, seen.len());
        }
    }
    if printed != runs {
        progress(started, runs, 0, seen.len());
    }
    if failures == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// The suffix naming a non-default fault profile in a summary line.
fn faults_label(f: FaultProfile) -> &'static str {
    match f {
        FaultProfile::Standard => "",
        FaultProfile::CheckpointDamage => " (checkpoint-damage)",
        FaultProfile::Trim => " (trim)",
    }
}

fn describe_request(r: &StorageRequest) -> String {
    match r {
        StorageRequest::PutIfAbsent { key, bytes } => {
            format!("PUT {} ({} bytes)", key.as_str(), bytes.len())
        }
        StorageRequest::Get { key, range } => format!("GET {} {range:?}", key.as_str()),
        StorageRequest::List { prefix } => format!("LIST {}", prefix.as_str()),
        StorageRequest::Delete { key } => format!("DELETE {}", key.as_str()),
    }
}

fn describe_response(r: &StorageResponse) -> String {
    match r {
        StorageResponse::Put(r) => format!("{r:?}"),
        StorageResponse::Get(Ok(Some(b))) => format!("Ok({} bytes)", b.len()),
        StorageResponse::Get(r) => format!("{r:?}"),
        StorageResponse::List(Ok(keys)) => format!("Ok({} keys)", keys.len()),
        StorageResponse::List(r) => format!("{r:?}"),
        StorageResponse::Delete(r) => format!("{r:?}"),
    }
}
