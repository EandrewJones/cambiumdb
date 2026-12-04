//! The state of a run at one step, as the page reads it.
use serde::Serialize;

/// Where one scenario override stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OverrideStatus {
    /// Its position in the scenario's override list.
    pub index: usize,
    #[serde(flatten)]
    pub state: OverrideState,
}

/// `pending` (never matched), `applied` or `inapplicable`, tagged with `"state"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum OverrideState {
    Pending,
    Applied { sim_step: u64 },
    Inapplicable { sim_step: u64, why: String },
}
