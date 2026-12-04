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
    }
}

/// Answers every submission with one put to `k/<tag>` and acks its response.
struct Mock {
    out: VecDeque<Output>,
    tags: Vec<(ReqId, ClientTag)>,
}

impl StateMachine for Mock {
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
            Input::Tick => {}
            Input::Storage { req, .. } => {
                let tag = self.tags.iter().find(|(r, _)| *r == req).unwrap().1;
                self.out.push_back(Output::Ack {
                    tag,
                    outcome: Outcome::Committed { seq: Seq(1) },
                });
            }
        }
    }
    fn poll(&mut self) -> Option<Output> {
        self.out.pop_front()
    }
}

fn recording_sim() -> Sim<Mock> {
    let mk = |_: Instant, _: &mut ChaCha8Rng| {
        (
            Mock {
                out: VecDeque::new(),
                tags: vec![],
            },
            vec![],
        )
    };
    Sim::build(cfg(1, 1), mk, None, true)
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
    assert_eq!(
        serde_json::to_value(&events[3]).unwrap()["result"],
        json!({"result": "created"})
    );
    let _: Value = serde_json::to_value(&events[0]).unwrap();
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
        classify(&k("ns/sim/ckpt/00000000000000000016")),
        (KeyClass::Ckpt, Some(16))
    );
    assert_eq!(classify(&k("ns/sim/log/")), (KeyClass::Log, None));
    assert_eq!(classify(&k("ns/sim/blob/abcd")), (KeyClass::Blob, None));
    assert_eq!(classify(&k("k/3")), (KeyClass::Other, None));
}
