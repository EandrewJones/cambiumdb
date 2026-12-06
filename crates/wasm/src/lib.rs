//! Browser bindings for the simulator's stepping API.
//!
//! Each `SimSession` method is one line over a plain function below, because building a
//! `JsError` panics off wasm and the native tests must not reach one.
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::stepping::{Run, Stop, StopReason};
use wasm_bindgen::prelude::*;

fn session_new(scenario_json: &str) -> Result<Run, String> {
    Ok(Run::new(Scenario::from_json(scenario_json)?))
}

/// Up to `n` steps as a JSON array; shorter (or empty) when the run ends first.
fn steps_json(run: &mut Run, n: u32) -> String {
    let steps: Vec<String> = (0..n)
        .map_while(|_| run.step())
        .map(|s| s.to_json())
        .collect();
    format!("[{}]", steps.join(","))
}

/// `{"stopped": "condition"|"finished"|"budget", "last": <last step taken or null>}`.
fn run_until_json(run: &mut Run, stop_json: &str, budget: u32) -> Result<String, String> {
    let stop = Stop::from_json(stop_json)?;
    let (reason, last) = run.run_until(&stop, u64::from(budget));
    let reason = match reason {
        StopReason::Condition => "condition",
        StopReason::Finished => "finished",
        StopReason::Budget => "budget",
    };
    let last = last.map_or_else(|| "null".to_string(), |s| s.to_json());
    Ok(format!("{{\"stopped\":\"{reason}\",\"last\":{last}}}"))
}

/// One steppable simulation, owned by the page.
#[wasm_bindgen]
pub struct SimSession {
    run: Run,
}

#[wasm_bindgen]
impl SimSession {
    /// Starts a run from scenario JSON; throws the parse error's message.
    #[wasm_bindgen(constructor)]
    pub fn new(scenario_json: &str) -> Result<SimSession, JsError> {
        session_new(scenario_json)
            .map(|run| SimSession { run })
            .map_err(|e| JsError::new(&e))
    }

    /// The next step as JSON, or `undefined` when the run is over.
    pub fn step(&mut self) -> Option<String> {
        self.run.step().map(|s| s.to_json())
    }

    /// Up to `n` steps as a JSON array.
    pub fn step_n(&mut self, n: u32) -> String {
        steps_json(&mut self.run, n)
    }

    /// Steps until the stop condition holds, the run ends or `budget` steps pass. Always takes
    /// at least one step (when `budget > 0`), even if the condition already holds.
    pub fn run_until(&mut self, stop_json: &str, budget: u32) -> Result<String, JsError> {
        run_until_json(&mut self.run, stop_json, budget).map_err(|e| JsError::new(&e))
    }

    /// The whole state of the run so far, as JSON.
    pub fn snapshot(&self) -> String {
        self.run.snapshot().to_json()
    }
}

/// The version of the step and snapshot JSON this build emits.
#[wasm_bindgen]
pub fn schema_version() -> u32 {
    cambiumdb_sim::stepping::SCHEMA_VERSION
}

#[cfg(test)]
mod tests {
    use super::*;
    use cambiumdb_sim::real::{sim_config, simulate, FaultProfile};
    use cambiumdb_sim::LatencyProfile;
    use serde_json::Value;

    fn run(text: &str) -> Run {
        session_new(text).expect("scenario parses")
    }

    #[test]
    fn steps_json_is_array() {
        let mut r = run(r#"{"schema":1,"run":{"seed":7}}"#);
        let v: Value = serde_json::from_str(&steps_json(&mut r, 5)).unwrap();
        let a = v.as_array().expect("an array");
        assert_eq!(a.len(), 5);
        for (i, s) in a.iter().enumerate() {
            assert!(s.is_object());
            assert_eq!(s["n"], (i + 1) as u64);
        }
    }

    #[test]
    fn session_new_error_is_message() {
        let e = session_new(r#"{"schema":1,"run":{"seed":7,"bogus":1}}"#)
            .err()
            .expect("bad scenario");
        assert!(e.contains("unknown field"), "{e}");
    }

    #[test]
    fn run_until_json_finished() {
        let mut r = run(r#"{"schema":1,"run":{"seed":7}}"#);
        let out = run_until_json(&mut r, r#"{"time_us":18446744073709551615}"#, u32::MAX).unwrap();
        let v: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["stopped"], "finished");
        assert!(v["last"].is_object(), "{v}");
        assert!(v.get("step").is_none());
    }

    #[test]
    fn run_until_json_bad_stop_is_message() {
        let mut r = run(r#"{"schema":1,"run":{"seed":7}}"#);
        let e = run_until_json(&mut r, r#"{"event":"nope"}"#, 10).unwrap_err();
        assert!(!e.is_empty());
    }

    #[test]
    fn same_as_simulate() {
        let mut r = run(r#"{"schema":1,"run":{"seed":7}}"#);
        while steps_json(&mut r, 100) != "[]" {}
        let snap: Value = serde_json::from_str(&r.snapshot().to_json()).unwrap();
        let cfg = sim_config(
            7,
            LatencyProfile::s3_standard(),
            false,
            FaultProfile::Standard,
        );
        let report = simulate(cfg, FaultProfile::Standard.owner_config()).report;
        let count = |f: fn(&cambiumdb_core::types::Outcome) -> bool| {
            report.acks.iter().filter(|(_, o, _)| f(o)).count() as u64
        };
        use cambiumdb_core::types::Outcome as O;
        let acks = &snap["acks"];
        assert_eq!(
            acks["committed"],
            count(|o| matches!(o, O::Committed { .. }))
        );
        assert_eq!(acks["conflict"], count(|o| matches!(o, O::Conflict { .. })));
        assert_eq!(
            acks["not_committed"],
            count(|o| matches!(o, O::NotCommitted))
        );
        assert_eq!(acks["unknown"], count(|o| matches!(o, O::Unknown)));
        assert_eq!(acks["expired"], count(|o| matches!(o, O::Expired)));
        assert_eq!(acks["lost"], report.lost.len() as u64);
    }

    #[test]
    fn run_until_json_last_is_null_without_steps() {
        let mut r = run(r#"{"schema":1,"run":{"seed":7}}"#);
        let v: Value =
            serde_json::from_str(&run_until_json(&mut r, r#"{"step":5}"#, 0).unwrap()).unwrap();
        assert_eq!(v["stopped"], "budget");
        assert!(v["last"].is_null());
    }
}
