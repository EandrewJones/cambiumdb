use bytes::Bytes;
use cambiumdb_core::owner::{Input, Output, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{ClientTag, Instant, Op, OpId, Outcome, ReqId, Seq};
use cambiumdb_sim::{FaultRates, LatencyProfile, Sim, SimConfig};
use std::collections::BTreeMap;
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
        pause_rate: 0.0,
        max_resubmits: 0,
        max_steps: 1_000_000,
    }
}

fn some_faults() -> FaultRates {
    FaultRates {
        put_lands_but_ambiguous: 0.1,
        put_ambiguous_not_landed: 0.1,
        transient: 0.1,
        stall: 0.0,
        corrupt_checkpoint: 0.0,
        clock_skew_ms: 0,
    }
}

/// Turns each submission into one storage request derived from its tag, and acks the response.
struct Mock {
    out: VecDeque<Output>,
    tags: Vec<(ReqId, ClientTag)>,
    ticks: Vec<Instant>,
    wake_on_submit: Vec<u64>,
    fixed_req: bool,
}

impl Mock {
    fn new(wake_on_submit: Vec<u64>) -> (Mock, Vec<Output>) {
        let m = Mock {
            out: VecDeque::new(),
            tags: vec![],
            ticks: vec![],
            wake_on_submit,
            fixed_req: false,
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
                let req = ReqId(if self.fixed_req { 0 } else { n });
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
            Input::WallClock { .. } => {}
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
    let mut sim = Sim::new(cfg(seed, ops, faults), |_, _| Mock::new(vec![]));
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
    let mut sim = Sim::new(cfg(3, 1, FaultRates::none()), move |_, _| {
        Mock::new(wakes.clone())
    });
    let report = sim.run();
    assert_eq!(report.acks.len(), 1);
    let fired: Vec<u64> = sim.machine(0).unwrap().ticks.iter().map(|t| t.0).collect();
    assert_eq!(fired, vec![3_000_000, 3_000_000, 5_000_000, 9_000_000]);
}

fn blank_op() -> Op {
    Op {
        op_id: OpId::new(0, [0; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::new(),
        reads: BTreeMap::new(),
    }
}

#[test]
fn stale_completion_after_crash_is_not_delivered_but_effect_applies() {
    // Tag 0 is a put to k/0.
    let mut sim = Sim::new(cfg(1, 1, FaultRates::none()), |_, _| Mock::new(vec![]));
    assert!(sim.advance()); // the submit; the put is now in flight
    assert!(sim.trace().is_empty());
    sim.crash(0, Instant(0));
    assert!(sim.machine(0).is_none());
    let report = sim.run();
    assert!(sim.storage().contains(&key(0)));
    assert_eq!(report.trace_len, 1);
    assert!(report.acks.is_empty());
}

#[test]
fn restarted_owner_does_not_receive_dead_owners_responses() {
    let mut sim = Sim::new(cfg(1, 1, FaultRates::none()), |_, _| Mock::new(vec![]));
    assert!(sim.advance());
    sim.crash(0, Instant(0));
    let fresh = sim.start_owner(Instant(0));
    assert_eq!(fresh, 1);
    sim.run();
    assert!(sim.acks().is_empty());
    assert!(sim.machine(fresh).unwrap().tags.is_empty());
}

#[test]
fn two_owners_req_ids_do_not_collide() {
    let mk = |_, _: &mut _| {
        let (mut m, o) = Mock::new(vec![]);
        m.fixed_req = true;
        (m, o)
    };
    let mut sim = Sim::new(cfg(1, 0, FaultRates::none()), mk);
    let second = sim.start_owner(Instant(0));
    sim.submit(0, Instant(10), ClientTag(10), blank_op());
    sim.submit(second, Instant(10), ClientTag(20), blank_op());
    let report = sim.run();
    // Both used ReqId(0); each owner got exactly its own response.
    let mut acked: Vec<u64> = report.acks.iter().map(|a| a.0 .0).collect();
    acked.sort();
    assert_eq!(acked, vec![10, 20]);
}

#[test]
fn step_cap_stops_run() {
    let mut c = cfg(1, 50, FaultRates::none());
    c.max_steps = 10;
    let mut sim = Sim::new(c, |_, _| Mock::new(vec![]));
    let report = sim.run();
    assert_eq!(report.steps, 10);
    assert!(report.hit_step_cap);
}

#[test]
fn advance_loop_equals_run() {
    let mut c = cfg(5, 50, some_faults());
    c.crash_rate = 0.05;
    c.pause_rate = 0.05;
    let mut a = Sim::new(c.clone(), |_, _| Mock::new(vec![]));
    let mut b = Sim::new(c, |_, _| Mock::new(vec![]));
    let a_report = a.run();
    while b.advance() {}
    assert_eq!(b.report(), a_report);
    assert_eq!(a.trace(), b.trace());
}

#[test]
fn advance_stops_at_cap() {
    let mut c = cfg(1, 50, FaultRates::none());
    c.max_steps = 10;
    let mut sim = Sim::new(c, |_, _| Mock::new(vec![]));
    let mut n = 0;
    while sim.advance() {
        n += 1;
    }
    assert_eq!(n, 10);
    assert!(sim.report().hit_step_cap);
}

#[test]
fn advance_after_end_is_false_and_inert() {
    let mut sim = Sim::new(cfg(2, 20, FaultRates::none()), |_, _| Mock::new(vec![]));
    while sim.advance() {}
    let before = sim.report();
    assert!(!sim.advance());
    assert_eq!(sim.report(), before);
}

#[test]
fn model_trace_passes_conformance_check() {
    let sim = run(42, 500, some_faults());
    assert_eq!(sim.trace().len(), 500);
    cambiumdb_core::conformance::check(sim.trace()).expect("model trace conforms");
}

#[test]
fn corrupt_checkpoint_never_fires_under_standard_faults() {
    use cambiumdb_sim::real::{self, FaultProfile};
    for seed in 0..20 {
        let cfg = real::sim_config(
            seed,
            LatencyProfile::s3_standard(),
            false,
            FaultProfile::Standard,
        );
        let run = real::simulate(cfg, FaultProfile::Standard.owner_config());
        assert_eq!(run.report.fault_counts.corrupt_checkpoint, 0, "seed {seed}");
        assert!(run.sim.storage().corrupted().is_empty(), "seed {seed}");
    }
}

#[test]
fn standard_trace_is_unchanged_by_the_new_fault() {
    use cambiumdb_sim::real::{self, FaultProfile};
    let cfg = real::sim_config(
        7,
        LatencyProfile::s3_standard(),
        false,
        FaultProfile::Standard,
    );
    let run = real::simulate(cfg, FaultProfile::Standard.owner_config());
    // Pinned from `cargo run -p cambiumdb-sim -- replay --seed 7` ("steps 345, trace 102") once
    // the standard run keeps op ids for 20 s (`op_retention_ms`) and three resubmits are acked
    // `Expired`. With unlimited retention the run is still "steps 315, trace 72", with or
    // without the wall clock and its skew. It was "steps 247, trace 30" before the
    // corrupt-checkpoint fault existed; what this test guards is that the fault stays off in
    // the standard profile, not the exact numbers.
    assert_eq!(run.report.steps, 345);
    assert_eq!(run.report.trace_len, 102);
}
