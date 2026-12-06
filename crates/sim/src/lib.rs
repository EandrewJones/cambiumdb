//! Deterministic simulator for the log engine.
//!
//! One seeded `ChaCha8Rng`, one `BinaryHeap` ordered by (time, insertion sequence), no wall
//! clock, no threads and no hash-order iteration: the same seed always yields the same trace.
pub mod coverage;
pub mod faults;
pub mod genome;
pub mod invariants;
pub mod real;
pub mod scenario;
pub mod scheduler;
pub mod search;
pub mod stepping;
pub mod storage_model;
pub mod workload;

pub use faults::FaultRates;
pub use scheduler::{Monitor, Sim, SimConfig, SimReport};
pub use storage_model::{DamageKind, FaultCounts, LatencyProfile, StorageModel};
