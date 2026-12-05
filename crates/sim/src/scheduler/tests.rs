//! Tests of event recording. They live in the crate because `set_recording` and `take_events`
//! are not public.
use super::*;
use crate::faults::FaultRates;
use crate::stepping::{KeyClass, ReplyResult};
use bytes::Bytes;
use cambiumdb_core::types::Seq;
use serde_json::{json, Value};
use std::collections::VecDeque;

fn cfg(seed: u64, ops: u32) -> SimConfig {
    SimConfig {
        seed,
        latency: LatencyProfile::s3_standard(),
        faults: FaultRates::none(),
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

/// Answers every submission with one put to `k/<tag>` and acks its response.
struct Mock {
    out: VecDeque<Output>,
    tags: Vec<(ReqId, ClientTag)>,
    /// What every ack answers.
    outcome: Outcome,
}

impl StateMachine for Mock {
    type Input = Input;
    type Output = Output;

    fn handle(&mut self, input: Input, _now: Instant) {
        match input {
            Input::Submit { tag, .. } => {
                let req = ReqId(tag.0);
                self.tags.push((req, tag));
                self.out.push_back(Output::Storage {
                    req,
                    request: StorageRequest::PutIfAbsent {
                        key: Key::new(format!("k/{}", tag.0)).unwrap(),
                        bytes: Bytes::from(vec![1u8; 8]),
                    },
                });
            }
            Input::Tick | Input::WallClock { .. } => {}
            Input::Storage { req, .. } => {
                let tag = self.tags.iter().find(|(r, _)| *r == req).unwrap().1;
                self.out.push_back(Output::Ack {
                    tag,
                    outcome: self.outcome.clone(),
                });
            }
        }
    }
    fn poll(&mut self) -> Option<Output> {
        self.out.pop_front()
    }
}

fn recording_sim() -> Sim<Mock> {
    recording_sim_with(cfg(1, 1))
}

fn recording_sim_with(cfg: SimConfig) -> Sim<Mock> {
    recording_sim_acking(cfg, Outcome::Committed { seq: Seq(1) })
}

fn recording_sim_acking(cfg: SimConfig, outcome: Outcome) -> Sim<Mock> {
    let mk = move |_: Instant, _: &mut ChaCha8Rng| {
        (
            Mock {
                out: VecDeque::new(),
                tags: vec![],
                outcome: outcome.clone(),
            },
            vec![],
        )
    };
    Sim::build(cfg, mk, None, true, Vec::new())
}

fn kinds(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .map(|e| {
            serde_json::to_value(e).unwrap()["kind"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[test]
fn events_for_one_submission() {
    let mut sim = recording_sim();
    sim.run();
    let events = sim.take_events();
    assert_eq!(
        kinds(&events),
        [
            "owner_started",
            "submitted",
            "request_sent",
            "reply",
            "acked"
        ]
    );
    assert!(matches!(
        &events[3],
        Event::Reply {
            delivered: true,
            created: true,
            result: ReplyResult::Created,
            ..
        }
    ));
    assert!(matches!(
        &events[2],
        Event::RequestSent {
            class: KeyClass::Other,
            number: None,
            bytes: 8,
            forced: false,
            ..
        }
    ));
    // The wire form is what the page reads.
    let acked = serde_json::to_value(&events[4]).unwrap();
    assert_eq!(acked["kind"], "acked");
    assert_eq!(acked["outcome"], "committed");
    assert_eq!(acked["seq"], 1);
    assert_eq!(acked["op_id"].as_str().unwrap().len(), 32);
    // The reply's result is flattened beside its other fields.
    let reply = serde_json::to_value(&events[3]).unwrap();
    assert_eq!(reply["kind"], "reply");
    assert_eq!(reply["result"], "created");
    assert_eq!(reply["created"], true);
    let _: Value = serde_json::to_value(&events[0]).unwrap();
}

/// `expired` reaches the page as an ack outcome with no sequence number, and is not retried.
#[test]
fn expired_ack_is_recorded_and_not_resubmitted() {
    let mut c = cfg(1, 1);
    c.max_resubmits = 5;
    let mut sim = recording_sim_acking(c, Outcome::Expired);
    sim.run();
    let events = sim.take_events();
    assert_eq!(
        kinds(&events),
        [
            "owner_started",
            "submitted",
            "request_sent",
            "reply",
            "acked"
        ]
    );
    let acked = serde_json::to_value(&events[4]).unwrap();
    assert_eq!(acked["outcome"], "expired");
    assert!(acked["seq"].is_null());
}

#[test]
fn crash_loses_open_submission_and_drops_reply() {
    let mut sim = recording_sim();
    assert!(sim.advance()); // the submit; the put is now in flight
    sim.crash(0, Instant(0));
    sim.run();
    let events = sim.take_events();
    assert_eq!(
        kinds(&events),
        [
            "owner_started",
            "submitted",
            "request_sent",
            "crashed",
            "lost",
            "reply"
        ]
    );
    assert!(matches!(
        &events[5],
        Event::Reply {
            delivered: false,
            created: true,
            ..
        }
    ));
}

#[test]
fn ambiguous_reply_is_flat() {
    let e = Event::Reply {
        owner: 0,
        req: 3,
        key: "k".into(),
        result: ReplyResult::Ambiguous { landed: true },
        created: true,
        delivered: true,
    };
    assert_eq!(
        serde_json::to_value(&e).unwrap(),
        json!({"kind": "reply", "owner": 0, "req": 3, "key": "k", "result": "ambiguous",
               "landed": true, "created": true, "delivered": true})
    );
}

/// A submission lost to a crash is resubmitted, and says so; the replacement is a restart.
#[test]
fn lost_submission_is_resubmitted_to_a_restart() {
    let mut sim = recording_sim_with(SimConfig {
        max_resubmits: 1,
        ..cfg(1, 1)
    });
    assert!(sim.advance()); // the submit; the put is now in flight
    sim.crash(0, Instant(0));
    let fresh = sim.start_owner(Instant(0));
    sim.run();
    let events = sim.take_events();
    let submitted: Vec<(usize, bool)> = events
        .iter()
        .filter_map(|e| match e {
            Event::Submitted {
                owner, resubmit, ..
            } => Some((*owner, *resubmit)),
            _ => None,
        })
        .collect();
    assert_eq!(submitted, [(0, false), (fresh, true)]);
    assert!(events.contains(&Event::OwnerStarted {
        owner: fresh,
        cause: StartCause::Restart
    }));
    let wire = events
        .iter()
        .find(|e| matches!(e, Event::Submitted { resubmit: true, .. }))
        .map(|e| serde_json::to_value(e).unwrap())
        .unwrap();
    assert_eq!(wire["resubmit"], true);
}

#[test]
fn nothing_recorded_when_off() {
    let mut sim = recording_sim();
    sim.take_events();
    sim.set_recording(false);
    sim.run();
    assert!(sim.take_events().is_empty());
}

#[test]
fn classify_names_the_key() {
    let k = |s: &str| Key::new(s.to_owned()).unwrap();
    assert_eq!(
        classify(&k("ns/sim/log/00000000000000000007")),
        (KeyClass::Log, Some(7))
    );
    assert_eq!(
        classify(&k("ns/sim/epoch/00000000000000000002")),
        (KeyClass::Epoch, Some(2))
    );
    assert_eq!(
        classify(&k("ns/sim/ckpt/00000000000000000016-00000000000000000016")),
        (KeyClass::Ckpt, Some(16))
    );
    assert_eq!(classify(&k("ns/sim/log/")), (KeyClass::Log, None));
    assert_eq!(classify(&k("ns/sim/blob/abcd")), (KeyClass::Blob, None));
    assert_eq!(classify(&k("k/3")), (KeyClass::Other, None));
}

/// Puts the same checkpoint key twice in a row: the second put only once the first replied.
struct CkptTwice {
    out: VecDeque<Output>,
}

const CKPT_KEY: &str = "ns/sim/ckpt/00000000000000000001-00000000000000000001";

impl StateMachine for CkptTwice {
    type Input = Input;
    type Output = Output;

    fn handle(&mut self, input: Input, _now: Instant) {
        let put = |req| Output::Storage {
            req: ReqId(req),
            request: StorageRequest::PutIfAbsent {
                key: Key::new(CKPT_KEY.to_owned()).unwrap(),
                bytes: Bytes::from(vec![1u8; 8]),
            },
        };
        match input {
            Input::Submit { .. } => self.out.push_back(put(1)),
            Input::Storage { req: ReqId(1), .. } => self.out.push_back(put(2)),
            _ => {}
        }
    }
    fn poll(&mut self) -> Option<Output> {
        self.out.pop_front()
    }
}

/// A one-submission run of `CkptTwice` that forces `corrupt_checkpoint` on its `nth` put.
fn ckpt_twice(nth: u32) -> Sim<CkptTwice> {
    let mk = |_: Instant, _: &mut ChaCha8Rng| {
        (
            CkptTwice {
                out: VecDeque::new(),
            },
            vec![],
        )
    };
    let o = RequestMatch::Nth {
        owner: None,
        class: KeyClass::Ckpt,
        op: ReqOp::Put,
        nth,
    };
    let mut sim = Sim::build(
        cfg(1, 1),
        mk,
        None,
        true,
        vec![(0, o, ForcedFault::CorruptCheckpoint { byte: 0 })],
    );
    sim.run();
    sim
}

#[test]
fn forced_corrupt_checkpoint_applies_when_it_damages() {
    let mut sim = ckpt_twice(0);
    assert_eq!(sim.storage().corrupted().len(), 1);
    let events = sim.take_events();
    // Applied when the damaged put lands, right after its reply.
    let at = events
        .iter()
        .position(|e| *e == Event::OverrideApplied { index: 0 })
        .expect("override_applied");
    assert!(matches!(
        events[at - 1],
        Event::Reply {
            req: 1,
            created: true,
            ..
        }
    ));
    assert!(matches!(
        sim.override_status()[..],
        [OverrideStatus {
            index: 0,
            state: OverrideState::Applied { .. }
        }]
    ));
}

#[test]
fn forced_corrupt_checkpoint_on_existing_key_is_inapplicable() {
    let mut sim = ckpt_twice(1);
    assert!(sim.storage().corrupted().is_empty());
    let events = sim.take_events();
    // The request still went out forced, but nothing was damaged, so nothing applied.
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RequestSent {
            req: 2,
            forced: true,
            ..
        }
    )));
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::OverrideApplied { .. })));
    let status = sim.override_status();
    assert!(
        matches!(&status[..], [OverrideStatus { index: 0, state: OverrideState::Inapplicable { why, .. } }] if why == "the checkpoint already existed"),
        "{status:?}"
    );
}

/// A delete request maps to the `delete` op, names its key, and its Ok reply is `deleted`.
/// (A pure mapping check; the model's delete behaviour is tested in the harness tests.)
#[test]
fn delete_maps_to_the_delete_op() {
    let key = Key::new("ns/ckpt/00000000000000000001-00000000000000000001".to_owned()).unwrap();
    let request = StorageRequest::Delete { key: key.clone() };
    assert_eq!(request_op(&request), ReqOp::Delete);
    assert_eq!(request_key(&request), &key);
    assert_eq!(op_name(&request), "delete");
    assert_eq!(
        reply_result(&StorageResponse::Delete(Ok(())), Fault::None),
        ReplyResult::Deleted
    );
    assert_eq!(
        serde_json::to_value(ReqOp::Delete).unwrap(),
        json!("delete")
    );
    assert_eq!(
        serde_json::to_value(ReplyResult::Deleted).unwrap(),
        json!({"result": "deleted"})
    );
}

#[test]
fn delete_replies_match_the_fault_outcome() {
    let ok = StorageResponse::Delete(Ok(()));
    let amb = StorageResponse::Delete(Err(StorageError::Ambiguous));
    let tr = StorageResponse::Delete(Err(StorageError::Transient));
    assert_eq!(reply_result(&ok, Fault::None), ReplyResult::Deleted);
    assert_eq!(
        reply_result(&amb, Fault::LandsButAmbiguous),
        ReplyResult::Ambiguous { landed: true }
    );
    assert_eq!(
        reply_result(&amb, Fault::AmbiguousNotLanded),
        ReplyResult::Ambiguous { landed: false }
    );
    assert_eq!(reply_result(&tr, Fault::Transient), ReplyResult::Transient);
}

#[test]
fn ambiguous_faults_can_be_forced_on_deletes_but_corruption_cannot() {
    let del = StorageRequest::Delete {
        key: Key::new("n/ckpt/00000000000000000001-00000000000000000001".to_string()).unwrap(),
    };
    let forced = |f: ForcedFault| forced_outcome(&f, &del, KeyClass::Ckpt, 5);
    assert_eq!(
        forced(ForcedFault::LandsButAmbiguous),
        Ok((Fault::LandsButAmbiguous, 5))
    );
    assert_eq!(
        forced(ForcedFault::AmbiguousNotLanded),
        Ok((Fault::AmbiguousNotLanded, 5))
    );
    assert!(forced(ForcedFault::CorruptCheckpoint { byte: 1 }).is_err());
}
