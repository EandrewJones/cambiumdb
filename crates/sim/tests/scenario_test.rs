//! Scenario JSON: defaults, field overrides, error messages and the shipped examples.
use cambiumdb_sim::genome::{Genome, Latency};
use cambiumdb_sim::real::{sim_config, FaultProfile};
use cambiumdb_sim::scenario::Scenario;

fn parse(text: &str) -> Scenario {
    Scenario::from_json(text).unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn rejects(text: &str, word: &str) {
    let e = Scenario::from_json(text).expect_err(text);
    assert!(e.contains(word), "{text}: error {e:?} lacks {word:?}");
}

#[test]
fn seed_only_equals_replay_seed() {
    let s = parse(r#"{"schema":1,"run":{"seed":42}}"#);
    let cfg = sim_config(
        42,
        Latency::S3Standard.profile(),
        false,
        FaultProfile::Standard,
    );
    assert_eq!(format!("{:?}", s.cfg), format!("{cfg:?}"));
    assert_eq!(
        format!("{:?}", s.owner),
        format!("{:?}", FaultProfile::Standard.owner_config())
    );
    assert!(s.overrides.is_empty());
}

#[test]
fn genome_form_equals_genome() {
    let text = include_str!("../corpus/0003.genome");
    let json = serde_json::json!({"schema": 1, "run": {"genome": text}}).to_string();
    let s = parse(&json);
    let (cfg, owner) = Genome::parse(text).unwrap().to_config();
    assert_eq!(format!("{:?}", s.cfg), format!("{cfg:?}"));
    assert_eq!(format!("{:?}", s.owner), format!("{owner:?}"));
}

#[test]
fn field_overrides_apply() {
    let base = parse(r#"{"schema":1,"run":{"seed":7}}"#);
    let s = parse(r#"{"schema":1,"run":{"seed":7,"ops":12,"crash_rate":0.0}}"#);
    let mut want = base.cfg.clone();
    want.ops = 12;
    want.crash_rate = 0.0;
    assert_eq!(format!("{:?}", s.cfg), format!("{want:?}"));
}

#[test]
fn rejects_bad_scenarios() {
    rejects(
        r#"{"schema":1,"run":{"seed":1},"extra":1}"#,
        "unknown field",
    );
    rejects(r#"{"schema":1,"run":{"ops":1}}"#, "seed");
    rejects(r#"{"schema":1,"run":{"seed":1,"genome":"x"}}"#, "genome");
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"class":"log","op":"put","nth":0},"force":"explode"}]}"#,
        "explode",
    );
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"request":{"owner":0,"req":1,"class":"log"},"force":"none"}]}"#,
        "req",
    );
    rejects(r#"{"schema":2,"run":{"seed":1}}"#, "schema");
    rejects(
        r#"{"schema":1,"run":{"seed":1},"overrides":[{"when":{"phase":{"owner":0,"is":"fencing"}},"crash":{"owner":0}}]}"#,
        "fencing",
    );
}

#[test]
fn example_files_parse() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/scenarios");
    let mut n = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|x| x == "json") {
            let text = std::fs::read_to_string(&path).unwrap();
            let s =
                Scenario::from_json(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert!(
                s.cfg.ops <= 20 && !s.overrides.is_empty(),
                "{}",
                path.display()
            );
            assert_eq!((s.cfg.crash_rate, s.cfg.pause_rate), (0.0, 0.0));
            n += 1;
        }
    }
    assert!(n >= 3);
}
