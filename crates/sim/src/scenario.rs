//! A run configuration plus overrides: the input of a [`crate::stepping::Run`], and its JSON.
use crate::faults::FaultRates;
use crate::genome::{Genome, Latency};
use crate::real::{sim_config, FaultProfile};
use crate::scheduler::SimConfig;
use crate::stepping::event::{KeyClass, ReqOp};
use cambiumdb_core::types::OwnerConfig;
use serde::Deserialize;

/// The scenario file format version. It versions scenario files only;
/// [`crate::stepping::SCHEMA_VERSION`] versions the JSON the page reads, and the two may
/// diverge.
pub const SCHEMA_VERSION: u32 = 1;

/// The default extra latency of a forced stall, past the 30 s op deadline.
pub const DEFAULT_STALL_US: u64 = 31_000_000;

/// The longest forced stall or pause a scenario may ask for: one day. Simulated time is a
/// `u64` of microseconds, and a larger delay could overflow it.
pub const MAX_DELAY_US: u64 = 86_400_000_000;

/// The phase names a trigger may wait for.
pub const PHASES: [&str; 8] = [
    "claim_epoch",
    "load_checkpoint",
    "probe_tail",
    "write_fence",
    "check_fence",
    "check_break",
    "serving",
    "closed",
];

/// What to run: the simulator and owner configuration, and the faults, crashes and pauses
/// forced on top of the random ones.
#[derive(Debug, Clone)]
pub struct Scenario {
    pub cfg: SimConfig,
    pub owner: OwnerConfig,
    pub overrides: Vec<Override>,
}

impl Scenario {
    /// The run `cfg` and `owner` give, with nothing forced.
    pub fn plain(cfg: SimConfig, owner: OwnerConfig) -> Scenario {
        Scenario {
            cfg,
            owner,
            overrides: Vec::new(),
        }
    }

    /// The same scenario with another seed.
    pub fn with_seed(&self, seed: u64) -> Scenario {
        let mut s = self.clone();
        s.cfg.seed = seed;
        s
    }

    /// Parses a scenario file. The error names the problem.
    pub fn from_json(text: &str) -> Result<Scenario, String> {
        let file: FileJson = serde_json::from_str(text).map_err(|e| e.to_string())?;
        if file.schema != SCHEMA_VERSION {
            return Err(format!(
                "unsupported schema {} (this build reads schema {SCHEMA_VERSION})",
                file.schema
            ));
        }
        let (cfg, owner) = file.run.into_config()?;
        let mut overrides = Vec::new();
        for (i, o) in file.overrides.into_iter().enumerate() {
            overrides.push(o.convert().map_err(|e| format!("overrides[{i}]: {e}"))?);
        }
        Ok(Scenario {
            cfg,
            owner,
            overrides,
        })
    }
}

/// A forced storage fault, crash or pause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Override {
    Request {
        matcher: RequestMatch,
        force: ForcedFault,
    },
    Action {
        when: Trigger,
        action: Action,
    },
}

/// Which storage request a forced fault pins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestMatch {
    /// The request `owner` numbered `req`.
    Req { owner: usize, req: u64 },
    /// The `nth` (from 0) request of `class` and `op`, over one slot or (`None`) all slots.
    Nth {
        owner: Option<usize>,
        class: KeyClass,
        op: ReqOp,
        nth: u32,
    },
}

/// The outcome forced on a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForcedFault {
    None,
    LandsButAmbiguous,
    AmbiguousNotLanded,
    Transient,
    Stall { stall_us: u64 },
    CorruptCheckpoint { byte: u64 },
}

/// When a forced action fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trigger {
    /// After scheduler step `n`.
    Step(u64),
    /// After the first step that leaves slot `owner` in the phase named `is`.
    Phase { owner: usize, is: String },
}

/// A forced crash or pause. Fires only in the main stage: one still pending when the run
/// enters its final recovery check ends `inapplicable` ("the main stage ended before it fired").
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Crash { owner: usize },
    Pause { owner: usize, for_us: u64 },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileJson {
    schema: u32,
    run: RunJson,
    #[serde(default)]
    overrides: Vec<OverrideJson>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunJson {
    genome: Option<String>,
    seed: Option<u64>,
    latency: Option<String>,
    faults: Option<String>,
    zombie: Option<bool>,
    clients: Option<u32>,
    ops: Option<u32>,
    paths: Option<u32>,
    crash_rate: Option<f64>,
    pause_rate: Option<f64>,
    fault_rates: Option<FaultRatesJson>,
    max_resubmits: Option<u32>,
    max_steps: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FaultRatesJson {
    put_lands_but_ambiguous: f64,
    put_ambiguous_not_landed: f64,
    transient: f64,
    stall: f64,
    corrupt_checkpoint: f64,
    /// Optional: the profile's rate when left out.
    notice_loss: Option<f64>,
}

impl RunJson {
    fn into_config(self) -> Result<(SimConfig, OwnerConfig), String> {
        if let Some(text) = &self.genome {
            let flat = [
                ("seed", self.seed.is_some()),
                ("latency", self.latency.is_some()),
                ("faults", self.faults.is_some()),
                ("zombie", self.zombie.is_some()),
                ("clients", self.clients.is_some()),
                ("ops", self.ops.is_some()),
                ("paths", self.paths.is_some()),
                ("crash_rate", self.crash_rate.is_some()),
                ("pause_rate", self.pause_rate.is_some()),
                ("fault_rates", self.fault_rates.is_some()),
                ("max_resubmits", self.max_resubmits.is_some()),
                ("max_steps", self.max_steps.is_some()),
            ];
            if let Some((name, _)) = flat.iter().find(|(_, set)| *set) {
                return Err(format!(
                    "run: `genome` cannot be combined with `{name}`; use either a genome or flat fields"
                ));
            }
            return Genome::parse(text)
                .map(|g| g.to_config())
                .map_err(|e| format!("run.genome: {e}"));
        }
        let seed = self
            .seed
            .ok_or("run: missing `seed` (or give a `genome`)")?;
        let latency = match &self.latency {
            None => Latency::S3Standard,
            Some(n) => Latency::parse(n).ok_or(format!(
                "run.latency: unknown latency {n:?} (s3-standard, s3-express or seaweedfs-local)"
            ))?,
        };
        let profile = match &self.faults {
            None => FaultProfile::Standard,
            Some(n) => FaultProfile::parse(n).ok_or(format!(
                "run.faults: unknown fault profile {n:?} (standard, checkpoint-damage or trim)"
            ))?,
        };
        let mut cfg = sim_config(
            seed,
            latency.profile(),
            self.zombie.unwrap_or(false),
            profile,
        );
        if let Some(v) = self.clients {
            cfg.clients = v;
        }
        if let Some(v) = self.ops {
            cfg.ops = v;
        }
        if let Some(v) = self.paths {
            cfg.paths = v;
        }
        if let Some(v) = self.crash_rate {
            cfg.crash_rate = probability("run.crash_rate", v)?;
        }
        if let Some(v) = self.pause_rate {
            cfg.pause_rate = probability("run.pause_rate", v)?;
        }
        if let Some(f) = self.fault_rates {
            let p = |name: &str, v: f64| probability(&format!("run.fault_rates.{name}"), v);
            cfg.faults = FaultRates {
                put_lands_but_ambiguous: p("put_lands_but_ambiguous", f.put_lands_but_ambiguous)?,
                put_ambiguous_not_landed: p(
                    "put_ambiguous_not_landed",
                    f.put_ambiguous_not_landed,
                )?,
                transient: p("transient", f.transient)?,
                stall: p("stall", f.stall)?,
                corrupt_checkpoint: p("corrupt_checkpoint", f.corrupt_checkpoint)?,
                notice_loss: match f.notice_loss {
                    Some(v) => p("notice_loss", v)?,
                    None => cfg.faults.notice_loss,
                },
                clock_skew_ms: cfg.faults.clock_skew_ms,
            };
        }
        if let Some(v) = self.max_resubmits {
            cfg.max_resubmits = v;
        }
        if let Some(v) = self.max_steps {
            cfg.max_steps = v;
        }
        Ok((cfg, profile.owner_config()))
    }
}

/// `v`, if it is a probability; otherwise an error naming `field`.
fn probability(field: &str, v: f64) -> Result<f64, String> {
    if (0.0..=1.0).contains(&v) {
        Ok(v)
    } else {
        Err(format!("{field}: {v} is not a probability in [0, 1]"))
    }
}

/// `v`, if it is at most [`MAX_DELAY_US`]; otherwise an error naming `field`.
fn delay(field: &str, v: u64) -> Result<u64, String> {
    if v <= MAX_DELAY_US {
        Ok(v)
    } else {
        Err(format!(
            "{field}: {v} is more than one day ({MAX_DELAY_US} us)"
        ))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideJson {
    request: Option<RequestJson>,
    force: Option<String>,
    stall_us: Option<u64>,
    byte: Option<u64>,
    when: Option<WhenJson>,
    crash: Option<CrashJson>,
    pause: Option<PauseJson>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestJson {
    owner: Option<usize>,
    req: Option<u64>,
    class: Option<KeyClass>,
    op: Option<ReqOp>,
    nth: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WhenJson {
    step: Option<u64>,
    phase: Option<PhaseJson>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PhaseJson {
    owner: usize,
    is: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CrashJson {
    owner: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PauseJson {
    owner: usize,
    for_us: u64,
}

impl OverrideJson {
    fn convert(self) -> Result<Override, String> {
        match (self.request, self.when) {
            (Some(r), None) => {
                if self.crash.is_some() || self.pause.is_some() {
                    return Err("a `request` override cannot have `crash` or `pause`".into());
                }
                let force = self
                    .force
                    .ok_or("a `request` override needs `force`".to_string())?;
                let matcher = r.convert()?;
                let force = convert_force(&force, self.stall_us, self.byte)?;
                Ok(Override::Request { matcher, force })
            }
            (None, Some(w)) => {
                if self.force.is_some() || self.stall_us.is_some() || self.byte.is_some() {
                    return Err(
                        "a `when` override cannot have `force`, `stall_us` or `byte`".into(),
                    );
                }
                let when = w.convert()?;
                let action = match (self.crash, self.pause) {
                    (Some(c), None) => Action::Crash { owner: c.owner },
                    (None, Some(p)) => Action::Pause {
                        owner: p.owner,
                        for_us: delay("pause.for_us", p.for_us)?,
                    },
                    _ => {
                        return Err(
                            "a `when` override needs exactly one of `crash` or `pause`".into()
                        )
                    }
                };
                Ok(Override::Action { when, action })
            }
            (Some(_), Some(_)) => Err("an override has `request` or `when`, not both".into()),
            (None, None) => Err(
                "an override needs `request` (with `force`) or `when` (with `crash` or `pause`)"
                    .into(),
            ),
        }
    }
}

impl RequestJson {
    fn convert(self) -> Result<RequestMatch, String> {
        if let Some(req) = self.req {
            if self.class.is_some() || self.op.is_some() || self.nth.is_some() {
                return Err(
                    "request: `req` (with `owner`) cannot be combined with `class`, `op` or `nth`"
                        .into(),
                );
            }
            let owner = self.owner.ok_or("request: `req` needs `owner`")?;
            return Ok(RequestMatch::Req { owner, req });
        }
        let (Some(class), Some(op), Some(nth)) = (self.class, self.op, self.nth) else {
            return Err("request: give `owner` and `req`, or `class`, `op` and `nth`".into());
        };
        if class == KeyClass::Other {
            return Err("request: `class` must be epoch, log, ckpt or blob".into());
        }
        Ok(RequestMatch::Nth {
            owner: self.owner,
            class,
            op,
            nth,
        })
    }
}

fn convert_force(
    name: &str,
    stall_us: Option<u64>,
    byte: Option<u64>,
) -> Result<ForcedFault, String> {
    if stall_us.is_some() && name != "stall" {
        return Err("`stall_us` only goes with `\"force\": \"stall\"`".into());
    }
    if byte.is_some() && name != "corrupt_checkpoint" {
        return Err("`byte` only goes with `\"force\": \"corrupt_checkpoint\"`".into());
    }
    Ok(match name {
        "none" => ForcedFault::None,
        "lands_but_ambiguous" => ForcedFault::LandsButAmbiguous,
        "ambiguous_not_landed" => ForcedFault::AmbiguousNotLanded,
        "transient" => ForcedFault::Transient,
        "stall" => ForcedFault::Stall {
            stall_us: delay("stall_us", stall_us.unwrap_or(DEFAULT_STALL_US))?,
        },
        "corrupt_checkpoint" => ForcedFault::CorruptCheckpoint {
            byte: byte.unwrap_or(0),
        },
        other => {
            return Err(format!(
                "unknown force {other:?} (none, lands_but_ambiguous, ambiguous_not_landed, transient, stall or corrupt_checkpoint)"
            ))
        }
    })
}

impl WhenJson {
    fn convert(self) -> Result<Trigger, String> {
        match (self.step, self.phase) {
            (Some(n), None) => Ok(Trigger::Step(n)),
            (None, Some(p)) => {
                if !PHASES.contains(&p.is.as_str()) {
                    return Err(format!(
                        "when.phase.is: unknown phase {:?} ({})",
                        p.is,
                        PHASES.join(", ")
                    ));
                }
                Ok(Trigger::Phase {
                    owner: p.owner,
                    is: p.is,
                })
            }
            _ => Err("when: give exactly one of `step` or `phase`".into()),
        }
    }
}
