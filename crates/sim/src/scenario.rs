//! A run configuration plus overrides: the input of a [`crate::stepping::Run`].
use crate::scheduler::SimConfig;
use cambiumdb_core::types::OwnerConfig;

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
}

/// A forced storage fault, crash or pause. None exist yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Override {}
