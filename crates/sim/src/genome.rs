//! A genome: every knob of one simulated run, as a small text file.
//!
//! The coverage-guided search ([`crate::search`]) draws and mutates genomes, and the committed
//! corpus (`crates/sim/corpus/*.genome`) is replayed by a test. A genome maps to a
//! [`SimConfig`] and an [`OwnerConfig`], so it alone determines a run.
//!
//! The knobs are the ones the simulator has: the seed, the latency profile, five of the fault rates
//! (notice loss is always the standard [`NOTICE_LOSS`]), the owner config (via the fault profile,
//! which sets the checkpoint interval), the workload's client, op and path counts, the zombie
//! owner, the crash and pause rates, and, under the trim profile, the damage phase and the
//! mixed compactor. The workload's op mix (deletes, blob-sized content,
//! duplicates, ...) is fixed in [`crate::workload`], so it is not a knob here.
use crate::faults::{unit, FaultRates};
use crate::real::{
    mixed_compactor_config, sim_config, simulate, FaultProfile, RealRun, CLOCK_SKEW_MS, NOTICE_LOSS,
};
use crate::scheduler::SimConfig;
use crate::storage_model::LatencyProfile;
use cambiumdb_core::types::OwnerConfig;
use rand_chacha::rand_core::RngCore;
use rand_chacha::ChaCha8Rng;

/// The storage latency profile of a run, named as on the command line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Latency {
    S3Standard,
    S3Express,
    SeaweedfsLocal,
}

impl Latency {
    pub const ALL: [Latency; 3] = [
        Latency::S3Standard,
        Latency::S3Express,
        Latency::SeaweedfsLocal,
    ];

    /// `"s3-standard"`, `"s3-express"` or `"seaweedfs-local"`.
    pub fn parse(s: &str) -> Option<Latency> {
        Latency::ALL.into_iter().find(|l| l.name() == s)
    }

    pub fn name(self) -> &'static str {
        match self {
            Latency::S3Standard => "s3-standard",
            Latency::S3Express => "s3-express",
            Latency::SeaweedfsLocal => "seaweedfs-local",
        }
    }

    pub fn profile(self) -> LatencyProfile {
        match self {
            Latency::S3Standard => LatencyProfile::s3_standard(),
            Latency::S3Express => LatencyProfile::s3_express(),
            Latency::SeaweedfsLocal => LatencyProfile::seaweedfs_local(),
        }
    }
}

/// Every knob of one run. `profile` picks the owner config and the compactors' (the checkpoint
/// interval, and with `trim` log retention and the late compactor); the fault rates are
/// `faults`, independent of the profile's own rates.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Genome {
    pub seed: u64,
    pub latency: Latency,
    pub profile: FaultProfile,
    pub faults: FaultRates,
    pub clients: u32,
    pub ops: u32,
    pub paths: u32,
    pub zombie: bool,
    pub crash_rate: f64,
    pub pause_rate: f64,
    /// Under the trim profile, the run ends with the damage phase.
    pub damage: bool,
    /// Under the trim profile, a compactor with log retention off joins at a random time.
    pub mixed_compactor: bool,
}

/// Upper bounds of the drawn values: twice the standard run's counts (4 clients, 200 ops, 16
/// paths) and crash rate (0.002), 2/3 of its pause rate (0.03), and 5 times its fault rates.
///
/// Every run must end. Each pause (and crash) starts a replacement owner, and the replacement's
/// recovery and the paused owner's traffic when it resumes are more steps in which to pause
/// again. Past a threshold this feeds itself: owners pile up and the run never settles, a
/// liveness failure of the configuration rather than of the owner. The pause rate decides it:
/// over 300 seeds of the runaway genome the first long search found (pause 0.037, crash
/// 0.0038), 68 hit the step cap, none with pause 0, and still 20 with crash 0. The worst
/// corner measured is every rate at its bound except `stall` at 0 (a stalled request keeps its
/// owner busy, so it cannot be paused), one client and 400 ops: there, 100 seeds per latency
/// gave at pause 0.04 a cap hit in 87 (seaweedfs-local), 64 (s3-express) and 23
/// (s3-standard); at 0.03 none, but up to 47862 steps; at 0.025 up to 22924; and at 0.02 at
/// most 7701 steps. `tests/genome_test.rs`
/// (`corner_genomes_finish`) keeps the corners within [`MAX_STEPS`].
pub const MAX_CLIENTS: u32 = 8;
pub const MAX_OPS: u32 = 400;
pub const MAX_PATHS: u32 = 32;
pub const MAX_FAULT_RATE: f64 = 0.1;
pub const MAX_CRASH_RATE: f64 = 0.004;
pub const MAX_PAUSE_RATE: f64 = 0.02;

/// The step cap of a genome's run: 2.5 times the most any of 3000 random genomes took (18000
/// with the earlier, wider bounds), far below the standard run's 2 000 000. It also bounds
/// time: a runaway's cost per step grows with its owner count (none is ever removed), so one
/// cut at 50000 steps takes about a second, while one at 200000 took 9.4 hours.
pub const MAX_STEPS: u64 = 50_000;

/// The genome's fields, in text order.
const KEYS: [&str; 16] = [
    "seed",
    "latency",
    "profile",
    "clients",
    "ops",
    "paths",
    "zombie",
    "crash_rate",
    "pause_rate",
    "put_lands_but_ambiguous",
    "put_ambiguous_not_landed",
    "transient",
    "stall",
    "corrupt_checkpoint",
    "damage",
    "mixed_compactor",
];

/// Uniform in `1..=max`.
fn count(rng: &mut ChaCha8Rng, max: u32) -> u32 {
    1 + (rng.next_u64() % u64::from(max)) as u32
}

fn rate(rng: &mut ChaCha8Rng, max: f64) -> f64 {
    unit(rng) * max
}

impl Genome {
    /// Every field drawn uniformly from its range.
    pub fn random(rng: &mut ChaCha8Rng) -> Genome {
        let mut g = Genome {
            seed: 0,
            latency: Latency::S3Standard,
            profile: FaultProfile::Standard,
            faults: FaultRates {
                notice_loss: NOTICE_LOSS,
                clock_skew_ms: CLOCK_SKEW_MS,
                ..FaultRates::none()
            },
            clients: 1,
            ops: 1,
            paths: 1,
            zombie: false,
            crash_rate: 0.0,
            pause_rate: 0.0,
            damage: false,
            mixed_compactor: false,
        };
        for field in 0..KEYS.len() {
            g.redraw(field, rng);
        }
        g.zombie = rng.next_u64().is_multiple_of(2);
        g.damage = rng.next_u64().is_multiple_of(2);
        g.mixed_compactor = rng.next_u64().is_multiple_of(4);
        g
    }

    /// A copy with one or two fields redrawn from their ranges (a bool is flipped).
    pub fn mutate(&self, rng: &mut ChaCha8Rng) -> Genome {
        let mut g = *self;
        for _ in 0..1 + rng.next_u64() % 2 {
            g.redraw((rng.next_u64() % KEYS.len() as u64) as usize, rng);
        }
        g
    }

    /// Redraws field `field` (an index into `KEYS`).
    fn redraw(&mut self, field: usize, rng: &mut ChaCha8Rng) {
        let pick = rng.next_u64();
        match field {
            0 => self.seed = pick,
            1 => self.latency = Latency::ALL[(pick % 3) as usize],
            2 => {
                self.profile = [
                    FaultProfile::Standard,
                    FaultProfile::CheckpointDamage,
                    FaultProfile::Trim,
                ][(pick % 3) as usize]
            }
            3 => self.clients = count(rng, MAX_CLIENTS),
            4 => self.ops = count(rng, MAX_OPS),
            5 => self.paths = count(rng, MAX_PATHS),
            6 => self.zombie = !self.zombie,
            7 => self.crash_rate = rate(rng, MAX_CRASH_RATE),
            8 => self.pause_rate = rate(rng, MAX_PAUSE_RATE),
            9 => self.faults.put_lands_but_ambiguous = rate(rng, MAX_FAULT_RATE),
            10 => self.faults.put_ambiguous_not_landed = rate(rng, MAX_FAULT_RATE),
            11 => self.faults.transient = rate(rng, MAX_FAULT_RATE),
            12 => self.faults.stall = rate(rng, MAX_FAULT_RATE),
            13 => self.faults.corrupt_checkpoint = rate(rng, MAX_FAULT_RATE),
            14 => self.damage = !self.damage,
            _ => self.mixed_compactor = !self.mixed_compactor,
        }
    }

    /// The run this genome describes: the standard run's retry limit, [`MAX_STEPS`], and
    /// everything else from the genome.
    pub fn to_config(&self) -> (SimConfig, OwnerConfig) {
        let trim = self.profile == FaultProfile::Trim;
        let base = sim_config(self.seed, self.latency.profile(), self.zombie, self.profile);
        let cfg = SimConfig {
            max_steps: MAX_STEPS,
            damage: trim && self.damage,
            compactors: crate::scheduler::CompactorSetup {
                mixed: (trim && self.mixed_compactor).then(mixed_compactor_config),
                ..base.compactors.clone()
            },
            faults: self.faults,
            clients: self.clients,
            ops: self.ops,
            paths: self.paths,
            crash_rate: self.crash_rate,
            pause_rate: self.pause_rate,
            ..base
        };
        (cfg, self.profile.owner_config())
    }

    /// Simulates the run (unchecked; call [`RealRun::check`]).
    pub fn run(&self) -> RealRun {
        let (cfg, owner) = self.to_config();
        simulate(cfg, owner)
    }

    /// One `key = value` line per field, in a fixed order.
    pub fn to_text(&self) -> String {
        let f = &self.faults;
        let values = [
            self.seed.to_string(),
            self.latency.name().to_string(),
            self.profile.name().to_string(),
            self.clients.to_string(),
            self.ops.to_string(),
            self.paths.to_string(),
            self.zombie.to_string(),
            self.crash_rate.to_string(),
            self.pause_rate.to_string(),
            f.put_lands_but_ambiguous.to_string(),
            f.put_ambiguous_not_landed.to_string(),
            f.transient.to_string(),
            f.stall.to_string(),
            f.corrupt_checkpoint.to_string(),
            self.damage.to_string(),
            self.mixed_compactor.to_string(),
        ];
        KEYS.iter()
            .zip(values)
            .map(|(k, v)| format!("{k} = {v}\n"))
            .collect()
    }

    /// Parses [`Genome::to_text`]'s format. Blank lines and lines starting with `#` are
    /// ignored; every key must appear exactly once, in any order. An error names the line
    /// number (from 1) and the key.
    pub fn parse(text: &str) -> Result<Genome, String> {
        let mut values: [Option<(usize, &str)>; KEYS.len()] = [None; KEYS.len()];
        for (i, line) in text.lines().enumerate() {
            let n = i + 1;
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (key, value) = line
                .split_once('=')
                .ok_or(format!("line {n}: expected `key = value`"))?;
            let key = key.trim();
            let field = KEYS
                .iter()
                .position(|k| *k == key)
                .ok_or(format!("line {n}: unknown key {key}"))?;
            if values[field].is_some() {
                return Err(format!("line {n}: duplicate key {key}"));
            }
            values[field] = Some((n, value.trim()));
        }
        let get = |field: usize| values[field].ok_or(format!("missing key {}", KEYS[field]));
        let bad = |field: usize, n: usize, v: &str| {
            format!("line {n}: bad value for {}: {v}", KEYS[field])
        };
        let num = |field: usize| -> Result<u64, String> {
            let (n, v) = get(field)?;
            v.parse().map_err(|_| bad(field, n, v))
        };
        let small = |field: usize| -> Result<u32, String> {
            let (n, v) = get(field)?;
            v.parse().map_err(|_| bad(field, n, v))
        };
        let real = |field: usize| -> Result<f64, String> {
            let (n, v) = get(field)?;
            match v.parse::<f64>() {
                Ok(x) if (0.0..=1.0).contains(&x) => Ok(x),
                _ => Err(bad(field, n, v)),
            }
        };
        let (n, v) = get(1)?;
        let latency = Latency::parse(v).ok_or_else(|| bad(1, n, v))?;
        let (n, v) = get(2)?;
        let profile = FaultProfile::parse(v).ok_or_else(|| bad(2, n, v))?;
        let flag = |field: usize| -> Result<bool, String> {
            let (n, v) = get(field)?;
            v.parse().map_err(|_| bad(field, n, v))
        };
        Ok(Genome {
            seed: num(0)?,
            latency,
            profile,
            clients: small(3)?,
            ops: small(4)?,
            paths: small(5)?,
            zombie: flag(6)?,
            damage: flag(14)?,
            mixed_compactor: flag(15)?,
            crash_rate: real(7)?,
            pause_rate: real(8)?,
            faults: FaultRates {
                put_lands_but_ambiguous: real(9)?,
                put_ambiguous_not_landed: real(10)?,
                transient: real(11)?,
                stall: real(12)?,
                corrupt_checkpoint: real(13)?,
                notice_loss: NOTICE_LOSS,
                clock_skew_ms: CLOCK_SKEW_MS,
            },
        })
    }
}
