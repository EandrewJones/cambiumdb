//! The steppable view of a simulation: the events a run emits, as the page consumes them.
pub mod event;

pub use event::{
    AckOutcome, CheckPoint, Event, FaultName, KeyClass, QuiesceReason, ReplyResult, ReqOp,
    StartCause, Step, SCHEMA_VERSION,
};
