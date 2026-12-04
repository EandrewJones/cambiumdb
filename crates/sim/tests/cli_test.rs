//! The `replay --scenario` and `find` commands, run as the binary, and `parse_want`.
use cambiumdb_core::coverage::{Item, OutcomeKind, SlotCase, Transition};
use cambiumdb_sim::coverage::{parse_want, Want};
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::stepping::Run;
use std::process::{Command, Output};

const AMBIGUOUS: &str = "tests/scenarios/ambiguous-put.json";

fn sim(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cambiumdb-sim"))
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("the binary runs")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

#[test]
fn replay_scenario_matches_wasm_path() {
    let out = sim(&["replay", "--scenario", AMBIGUOUS]);
    let text = stdout(&out);
    assert!(out.status.success(), "{text}");
    assert!(text.contains("override 0: applied"), "{text}");
    let scenario = Scenario::from_json(&std::fs::read_to_string(AMBIGUOUS).unwrap()).unwrap();
    let steps = Run::new(scenario).finish().report.steps;
    assert!(text.contains(&format!("steps {steps},")), "{text}");
}

#[test]
fn replay_scenario_rejects_seed() {
    let out = sim(&["replay", "--scenario", AMBIGUOUS, "--seed", "1"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--seed"));
}

#[test]
fn replay_scenario_exits_1_for_an_inapplicable_override() {
    let path = std::env::temp_dir().join(format!(
        "cambiumdb-inapplicable-{}.json",
        std::process::id()
    ));
    std::fs::write(
        &path,
        r#"{"schema":1,"run":{"seed":1,"ops":12,"crash_rate":0.0,"pause_rate":0.0},
            "overrides":[{"when":{"step":5},"crash":{"owner":99}}]}"#,
    )
    .unwrap();
    let out = sim(&["replay", "--scenario", path.to_str().unwrap()]);
    std::fs::remove_file(&path).ok();
    assert_eq!(out.status.code(), Some(1), "{}", stdout(&out));
    assert!(
        stdout(&out).contains("override 0: inapplicable"),
        "{}",
        stdout(&out)
    );
}

#[test]
fn find_rejects_trace() {
    let out = sim(&[
        "find",
        "--scenario",
        AMBIGUOUS,
        "--seeds",
        "0..3",
        "--want",
        "T1",
        "--trace",
    ]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--trace"));
}

#[test]
fn find_reaches_want() {
    let out = sim(&[
        "find",
        "--scenario",
        AMBIGUOUS,
        "--seeds",
        "0..40",
        "--want",
        "outcome:Committed",
        "--max",
        "3",
    ]);
    let text = stdout(&out);
    assert!(out.status.success(), "{text}");
    assert_eq!(text.lines().filter(|l| l.starts_with("seed ")).count(), 3);
    assert!(text.contains("found "), "{text}");
}

#[test]
fn find_exits_1_when_nothing_matches() {
    let out = sim(&[
        "find",
        "--scenario",
        AMBIGUOUS,
        "--seeds",
        "0..3",
        "--want",
        "T26",
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", stdout(&out));
}

#[test]
fn parse_want_cases() {
    assert_eq!(
        parse_want("T21"),
        Ok(Want::Item(Item::Transition(Transition::T21)))
    );
    assert_eq!(
        parse_want("slot:OlderWhileFencing"),
        Ok(Want::Item(Item::SlotCase(SlotCase::OlderWhileFencing)))
    );
    assert_eq!(
        parse_want("outcome:Unknown"),
        Ok(Want::Item(Item::Outcome(OutcomeKind::Unknown)))
    );
    assert_eq!(
        parse_want("T20>T21"),
        Ok(Want::Pair(Transition::T20, Transition::T21))
    );
    assert!(parse_want("T99").is_err());
    assert!(parse_want("T20>").is_err());
}
