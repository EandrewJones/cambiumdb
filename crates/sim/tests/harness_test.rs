use bytes::Bytes;
use cambiumdb_core::owner::{Input, Output, StateMachine};
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::{ClientTag, Instant, Op, OpId, Outcome, ReqId, Seq};
use cambiumdb_sim::scheduler::CompactorSetup;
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
        compactors: CompactorSetup::none(),
        idle_tail_us: 0,
        readers: 0,
        damage: false,
    }
}

fn some_faults() -> FaultRates {
    FaultRates {
        put_lands_but_ambiguous: 0.1,
        put_ambiguous_not_landed: 0.1,
        transient: 0.1,
        stall: 0.0,
        corrupt_checkpoint: 0.0,
        notice_loss: 0.0,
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
    type Input = Input;
    type Output = Output;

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
    // Pinned from `cargo run -p cambiumdb-sim -- replay --seed 7` ("steps 297, trace 66") after
    // the ratio checkpoint trigger (sim policy: 4 to 8 segments; it was "steps 315, trace 72"
    // with a checkpoint every 8) and the format-v3 change (time-embedded op ids shift the
    // workload's ids and the encoded sizes). The wall clock, skew and 20 s retention leave this
    // seed's run as it was (no resubmit of it is acked `Expired`). It was "steps 247, trace 30"
    // before the corrupt-checkpoint fault existed; what this test guards is that the fault stays
    // off in the standard profile, not the exact numbers.
    // Checkpoint thinning then added a List and a Delete after confirmed checkpoints ("steps 295,
    // trace 70"): the trace grew by those requests, and the run's shape moved a little with the
    // timing (fewer resubmits).
    // Compactors then took over checkpointing ("steps 502, trace 188"): the compactor's own
    // requests (its loads, tail reads, fallback polls, checkpoint, read-back and summary puts)
    // and steps (notices, grants, ticks) joined the run, and its draws from the shared random
    // stream moved the owners' timing. With the compactor left out, this seed's owner trace is
    // byte-identical to the one before.
    // The fence witness then added a `List ckpt/` after each fence ("steps 353, trace 99"):
    // its latency draw moved the shared random stream, and this seed now starts 2 owners,
    // not 4, and ends at 31 s, not 71 s. With the witness skipped (`SkipFenceWitness`) the
    // run is the one before.
    // Trim markers then made retention-off thinning put its checkpoint marker before its
    // deletes and delete it after (spec section 3.6.5), and the witness lists `trim/` instead
    // of `ckpt/` ("steps 356, trace 101"): the two marker requests, and their draws. (Ruling
    // R68 later removed the checkpoint marker again.)
    // The namespace's log retention setting then made every open after the first Get the
    // newest epoch record before claiming (spec section 3.6.11; "steps 357, trace 102"): the
    // one Get, and its draw. Ruling R68 then removed retention-off thinning's checkpoint
    // marker ("steps 355, trace 100"): its put and delete, and their draws.
    // The successor check (`epoch_check_every`, default 4) then sent `Get epoch/<e+1>` with
    // every 4th batch ("steps 400, trace 129"): three check Gets, whose draws moved the shared
    // random stream so that this seed now crashes its first owner and starts 3 owners, not 2.
    assert_eq!(run.report.steps, 400);
    assert_eq!(run.report.trace_len, 129);
}

mod storage_model_delete {
    use bytes::Bytes;
    use cambiumdb_core::conformance::check;
    use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
    use cambiumdb_core::types::Instant;
    use cambiumdb_sim::faults::Fault;
    use cambiumdb_sim::stepping::ReqOp;
    use cambiumdb_sim::{FaultRates, LatencyProfile, StorageModel};

    fn model() -> StorageModel {
        StorageModel::new(LatencyProfile::seaweedfs_local(), FaultRates::none())
    }

    fn k(s: &str) -> Key {
        Key::new(s.to_string()).unwrap()
    }

    /// Runs one request to completion at `t`, with `fault`.
    fn run(m: &mut StorageModel, req: StorageRequest, fault: Fault, t: u64) -> StorageResponse {
        m.complete(req, fault, Instant(t), Instant(t + 1))
    }

    fn put(key: &str, b: &'static [u8]) -> StorageRequest {
        StorageRequest::PutIfAbsent {
            key: k(key),
            bytes: Bytes::from_static(b),
        }
    }

    fn del(key: &str) -> StorageRequest {
        StorageRequest::Delete { key: k(key) }
    }

    fn get(key: &str) -> StorageRequest {
        StorageRequest::Get {
            key: k(key),
            range: None,
        }
    }

    #[test]
    fn model_delete_then_get_none() {
        let mut m = model();
        run(
            &mut m,
            put("n/log/00000000000000000001", b"v"),
            Fault::None,
            0,
        );
        assert_eq!(
            run(&mut m, del("n/log/00000000000000000001"), Fault::None, 10),
            StorageResponse::Delete(Ok(()))
        );
        assert_eq!(
            run(&mut m, get("n/log/00000000000000000001"), Fault::None, 20),
            StorageResponse::Get(Ok(None))
        );
        // Missing keys delete fine and leave no mark.
        assert_eq!(
            run(&mut m, del("n/nothing"), Fault::None, 30),
            StorageResponse::Delete(Ok(()))
        );
        assert!(m.ever_deleted().contains(&k("n/log/00000000000000000001")));
        assert!(!m.ever_deleted().contains(&k("n/nothing")));
        check(m.trace()).expect("model trace conforms");
    }

    #[test]
    fn history_keeps_first_version_after_recreate() {
        let mut m = model();
        run(&mut m, put("n/k", b"one"), Fault::None, 0);
        run(&mut m, put("n/k", b"ignored"), Fault::None, 10); // AlreadyExists: not a version
        run(&mut m, del("n/k"), Fault::None, 20);
        assert_eq!(
            run(&mut m, put("n/k", b"two"), Fault::None, 30),
            StorageResponse::Put(Ok(PutOutcome::Created))
        );
        let h = &m.history()[&k("n/k")];
        assert_eq!(
            h,
            &vec![Bytes::from_static(b"one"), Bytes::from_static(b"two")]
        );
        assert_eq!(m.objects()[&k("n/k")], Bytes::from_static(b"two"));
        check(m.trace()).expect("model trace conforms");
    }

    #[test]
    fn ambiguous_delete_landed_and_not() {
        let mut m = model();
        run(&mut m, put("n/a", b"x"), Fault::None, 0);
        run(&mut m, put("n/b", b"y"), Fault::None, 10);
        let amb = StorageResponse::Delete(Err(StorageError::Ambiguous));
        assert_eq!(run(&mut m, del("n/a"), Fault::LandsButAmbiguous, 20), amb);
        assert!(!m.contains(&k("n/a")));
        assert!(m.ever_deleted().contains(&k("n/a")));
        assert_eq!(run(&mut m, del("n/b"), Fault::AmbiguousNotLanded, 30), amb);
        assert!(m.contains(&k("n/b")));
        assert!(!m.ever_deleted().contains(&k("n/b")));
        assert_eq!(
            run(&mut m, del("n/b"), Fault::Transient, 40),
            StorageResponse::Delete(Err(StorageError::Transient))
        );
        assert!(m.contains(&k("n/b")));
        let c = m.fault_counts();
        assert_eq!(
            (
                c.put_lands_but_ambiguous,
                c.put_ambiguous_not_landed,
                c.transient
            ),
            (1, 1, 1)
        );
        check(m.trace()).expect("model trace conforms");
    }

    #[test]
    fn counts_by_kind_and_prefix() {
        let mut m = model();
        run(
            &mut m,
            put("n/epoch/00000000000000000001", b"e"),
            Fault::None,
            0,
        );
        run(
            &mut m,
            put("n/log/00000000000000000001", b"l"),
            Fault::None,
            1,
        );
        run(
            &mut m,
            put("n/log/00000000000000000002", b"l"),
            Fault::None,
            2,
        );
        run(&mut m, get("n/log/00000000000000000001"), Fault::None, 3);
        run(
            &mut m,
            del("n/ckpt/00000000000000000009-00000000000000000009"),
            Fault::None,
            4,
        );
        run(
            &mut m,
            del("n/ckpt/00000000000000000009-00000000000000000009"),
            Fault::Transient,
            5,
        );
        run(
            &mut m,
            StorageRequest::List {
                prefix: k("n/ckpt/"),
            },
            Fault::None,
            6,
        );
        run(&mut m, put("n/blob/ab", b"b"), Fault::None, 7);
        run(
            &mut m,
            put("n/sum/00000000000000000001", b"s"),
            Fault::None,
            8,
        );
        run(&mut m, put("n/other", b"o"), Fault::None, 9);
        let want = [
            ((ReqOp::Put, "epoch"), 1),
            ((ReqOp::Put, "log"), 2),
            ((ReqOp::Get, "log"), 1),
            ((ReqOp::Delete, "ckpt"), 2),
            ((ReqOp::List, "ckpt"), 1),
            ((ReqOp::Put, "blob"), 1),
            ((ReqOp::Put, "sum"), 1),
            ((ReqOp::Put, "other"), 1),
        ]
        .into_iter()
        .collect();
        assert_eq!(m.request_counts(), &want);
    }

    #[test]
    fn delete_rolls_ambiguous_and_transient_faults_but_a_get_only_transient() {
        use rand_chacha::rand_core::SeedableRng;
        let rates = |f: fn(&mut FaultRates)| {
            let mut r = FaultRates::none();
            f(&mut r);
            StorageModel::new(LatencyProfile::seaweedfs_local(), r)
        };
        let cases: [(Fault, StorageModel, bool); 3] = [
            (
                Fault::LandsButAmbiguous,
                rates(|r| r.put_lands_but_ambiguous = 1.0),
                false,
            ),
            (
                Fault::AmbiguousNotLanded,
                rates(|r| r.put_ambiguous_not_landed = 1.0),
                false,
            ),
            (Fault::Transient, rates(|r| r.transient = 1.0), true),
        ];
        for (want, m, get_too) in cases {
            let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(1);
            assert_eq!(m.issue(&mut rng, &del("n/a")).fault, want);
            let got = m.issue(&mut rng, &get("n/a")).fault;
            assert_eq!(got == want, get_too, "{want:?}: get rolled {got:?}");
        }
    }
}
