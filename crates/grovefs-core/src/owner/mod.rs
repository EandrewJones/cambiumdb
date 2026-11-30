//! The owner state machine. Stubs; Task 7 onwards fills the bodies.
use crate::index::Index;
use crate::storage::{StorageRequest, StorageResponse};
use crate::types::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    Submit { op: Op, tag: ClientTag },
    Tick,
    Storage { req: ReqId, resp: StorageResponse },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseReason {
    Fenced,
    Corrupt(String),
    StoragePermanent(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    Storage { req: ReqId, request: StorageRequest },
    Ack { tag: ClientTag, outcome: Outcome },
    Closed { reason: CloseReason },
    WakeAt(Instant),
}

pub trait StateMachine {
    fn handle(&mut self, input: Input, now: Instant);
    fn poll(&mut self) -> Option<Output>;
}

pub struct Owner {
    _private: (),
}

impl Owner {
    pub fn new(
        _config: OwnerConfig,
        _namespace: Namespace,
        _instance: InstanceId,
        _now: Instant,
    ) -> (Owner, Vec<Output>) {
        todo!("Task 7")
    }

    pub fn index(&self) -> &Index {
        todo!("Task 7")
    }

    pub fn outcome(&self, _op_id: &OpId) -> Option<Outcome> {
        todo!("Task 7")
    }
}

impl StateMachine for Owner {
    fn handle(&mut self, _input: Input, _now: Instant) {
        todo!("Task 7")
    }

    fn poll(&mut self) -> Option<Output> {
        todo!("Task 7")
    }
}
