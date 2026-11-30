use bytes::Bytes;
use grovefs_core::owner::{Input, Output, StateMachine};
use grovefs_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use grovefs_core::types::{ClientTag, Instant, Outcome, ReqId, Seq};
use grovefs_sim::{FaultRates, LatencyProfile, Sim, SimConfig};
use std::collections::VecDeque;

fn cfg(seed: u64, ops: u32, faults: FaultRates) -> SimConfig {
    SimConfig {
        seed,
        latency: LatencyProfile::s3_standard(),
        faults,
        clients: 4,
        ops,
        paths: 16,
        zombie: false,
        crash_rate: 0.0,
    }
}

fn some_faults() -> FaultRates {
    FaultRates {
        put_lands_but_ambiguous: 0.1,
        put_ambiguous_not_landed: 0.1,
        transient: 0.1,
    }
}

/// Turns each submission into one storage request derived from its tag, and acks the response.
struct Mock {
    out: VecDeque<Output>,
    tags: Vec<(ReqId, ClientTag)>,
    ticks: Vec<Instant>,
    wake_on_submit: Vec<u64>,
}

impl Mock {
    fn new(wake_on_submit: Vec<u64>) -> (Mock, Vec<Output>) {
        let m = Mock {
            out: VecDeque::new(),
            tags: vec![],
            ticks: vec![],
            wake_on_submit,
        };
        (m, vec![])
    }
}

fn key(n: u64) -> Key {
    Key::new(format!("k/{n}")).unwrap()
}

impl StateMachine for Mock {
    fn handle(&mut self, input: Input, now: Instant) {
        match input {
            Input::Submit { tag, .. } => {
                let n = tag.0;
                let req = ReqId(n);
                let request = match n % 3 {
                    0 => StorageRequest::PutIfAbsent {
                        key: key(n % 20),
                        bytes: Bytes::from(vec![n as u8; 8]),
                    },
                    1 => StorageRequest::Get {
                        key: key(n % 20),
                        range: if n % 2 == 0 { Some(2..5) } else { None },
                    },
                    _ => StorageRequest::List {
                        prefix: Key::new("k/".into()).unwrap(),
                    },
                };
                self.tags.push((req, tag));
                self.out.push_back(Output::Storage { req, request });
                for w in self.wake_on_submit.drain(..) {
                    self.out.push_back(Output::WakeAt(Instant(w)));
                }
            }
            Input::Tick => self.ticks.push(now),
            Input::Storage { req, resp } => {
                let tag = self.tags.iter().find(|(r, _)| *r == req).unwrap().1;
                let outcome = match resp {
                    StorageResponse::Put(Err(StorageError::Ambiguous)) => Outcome::Unknown,
                    StorageResponse::Put(Err(_))
                    | StorageResponse::Get(Err(_))
                    | StorageResponse::List(Err(_)) => Outcome::NotCommitted,
                    _ => Outcome::Committed { seq: Seq(1) },
                };
                self.out.push_back(Output::Ack { tag, outcome });
            }
        }
    }
    fn poll(&mut self) -> Option<Output> {
        self.out.pop_front()
    }
}

fn run(seed: u64, ops: u32, faults: FaultRates) -> Sim<Mock> {
    let mut sim = Sim::new(cfg(seed, ops, faults), |_| Mock::new(vec![]));
    sim.run();
    sim
}

#[test]
fn same_seed_same_trace() {
    let a = run(7, 200, some_faults());
    let b = run(7, 200, some_faults());
    assert!(!a.trace().is_empty());
    assert_eq!(a.trace(), b.trace());
    assert_eq!(a.acks(), b.acks());
}

#[test]
fn different_seed_different_trace() {
    let a = run(7, 200, some_faults());
    let b = run(8, 200, some_faults());
    assert_ne!(a.trace(), b.trace());
}

#[test]
fn injected_ambiguous_put_still_lands_when_configured() {
    let lands = FaultRates {
        put_lands_but_ambiguous: 1.0,
        ..FaultRates::none()
    };
    let sim = run(1, 1, lands);
    // Op 0 is a put to k/0.
    assert!(sim.storage().contains(&key(0)));
    assert_eq!(
        sim.trace()[0].resp,
        StorageResponse::Put(Err(StorageError::Ambiguous))
    );
    assert_eq!(sim.acks()[0].1, Outcome::Unknown);

    let not_landed = FaultRates {
        put_ambiguous_not_landed: 1.0,
        ..FaultRates::none()
    };
    let sim = run(1, 1, not_landed);
    assert!(!sim.storage().contains(&key(0)));
    assert_eq!(
        sim.trace()[0].resp,
        StorageResponse::Put(Err(StorageError::Ambiguous))
    );
}

#[test]
fn clean_put_creates_object() {
    let sim = run(1, 1, FaultRates::none());
    assert_eq!(
        sim.trace()[0].resp,
        StorageResponse::Put(Ok(PutOutcome::Created))
    );
    assert!(sim.storage().contains(&key(0)));
}

#[test]
fn mock_machine_wakeups_fire_in_time_order() {
    let wakes = vec![9_000_000, 3_000_000, 5_000_000, 3_000_000];
    let mut sim = Sim::new(cfg(3, 1, FaultRates::none()), |_| Mock::new(wakes.clone()));
    let report = sim.run();
    assert_eq!(report.acks.len(), 1);
    let fired: Vec<u64> = sim.machine().ticks.iter().map(|t| t.0).collect();
    assert_eq!(fired, vec![3_000_000, 3_000_000, 5_000_000, 9_000_000]);
}

#[cfg(feature = "conformance-check")]
#[test]
#[ignore = "enable after Task 4 merges"]
fn model_trace_passes_conformance_check() {
    let sim = run(42, 500, some_faults());
    assert_eq!(sim.trace().len(), 500);
    grovefs_core::conformance::check(sim.trace()).expect("model trace conforms");
}
