//! Golden fingerprints of a fixed set of runs, recorded before the simulator was made
//! steppable, plus the event streams of seed 42 and of one scenario. Every refactor since
//! must leave them unchanged: a mismatch means a random draw or an event moved.
//! `CAMBIUMDB_BLESS=1 cargo test -p cambiumdb-sim --test golden_test` rewrites the files in
//! `tests/golden/` (filter by test name to rewrite one); do that only for an intended change
//! in behaviour.
//!
//! Debug-build time of this test: about 3.5 s (under the 60 s limit, so it is not ignored).
use cambiumdb_core::types::OwnerConfig;
use cambiumdb_sim::genome::Genome;
use cambiumdb_sim::real::{self, simulate, FaultProfile};
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::scheduler::SimConfig;
use cambiumdb_sim::stepping::{Run, Stop, StopReason};
use cambiumdb_sim::storage_model::LatencyProfile;

/// The corpus genomes, listed explicitly so the test needs no filesystem on wasip1.
const CORPUS: [&str; 16] = [
    include_str!("../corpus/0000.genome"),
    include_str!("../corpus/0001.genome"),
    include_str!("../corpus/0002.genome"),
    include_str!("../corpus/0003.genome"),
    include_str!("../corpus/0004.genome"),
    include_str!("../corpus/0005.genome"),
    include_str!("../corpus/0006.genome"),
    include_str!("../corpus/0007.genome"),
    include_str!("../corpus/0008.genome"),
    include_str!("../corpus/0009.genome"),
    include_str!("../corpus/0010.genome"),
    include_str!("../corpus/0011.genome"),
    include_str!("../corpus/0012.genome"),
    include_str!("../corpus/0013.genome"),
    include_str!("../corpus/0014.genome"),
    include_str!("../corpus/0015.genome"),
];

fn runs() -> Vec<(String, SimConfig, OwnerConfig)> {
    let mut runs = Vec::new();
    let s3 = LatencyProfile::s3_standard;
    for (name, zombie, profile) in [
        ("standard", false, FaultProfile::Standard),
        ("zombie", true, FaultProfile::Standard),
        ("checkpoint-damage", false, FaultProfile::CheckpointDamage),
        ("trim", false, FaultProfile::Trim),
    ] {
        for seed in 0..24 {
            let cfg = real::sim_config(seed, s3(), zombie, profile);
            runs.push((
                format!("{name}/s3_standard/{seed}"),
                cfg,
                profile.owner_config(),
            ));
        }
    }
    let others = [
        ("s3_express", LatencyProfile::s3_express()),
        ("seaweedfs_local", LatencyProfile::seaweedfs_local()),
    ];
    for (name, latency) in others {
        for seed in 0..8 {
            let profile = FaultProfile::Standard;
            let cfg = real::sim_config(seed, latency, false, profile);
            runs.push((
                format!("standard/{name}/{seed}"),
                cfg,
                profile.owner_config(),
            ));
        }
    }
    for (i, text) in CORPUS.iter().enumerate() {
        let genome = Genome::parse(text).unwrap_or_else(|e| panic!("corpus/{i:04}: {e}"));
        let (cfg, owner) = genome.to_config();
        runs.push((format!("corpus/{i:04}"), cfg, owner));
    }
    runs
}

#[test]
fn fingerprints_match_golden() {
    let lines: Vec<String> = runs()
        .into_iter()
        .map(|(label, cfg, owner)| format!("{label} {:016x}", simulate(cfg, owner).fingerprint()))
        .collect();
    let actual = lines.join("\n") + "\n";
    // Blessing writes a file, which wasip1 cannot do; the wasm run only compares.
    #[cfg(not(target_os = "wasi"))]
    if std::env::var("CAMBIUMDB_BLESS").is_ok_and(|v| v == "1") {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/fingerprints.txt");
        std::fs::write(path, &actual).unwrap_or_else(|e| panic!("{path}: {e}"));
        return;
    }
    let golden = include_str!("golden/fingerprints.txt");
    let differing: Vec<String> = actual
        .lines()
        .zip(golden.lines())
        .filter(|(a, g)| a != g)
        .map(|(a, g)| format!("  got {a}, golden {g}"))
        .collect();
    assert!(
        differing.is_empty() && actual.lines().count() == golden.lines().count(),
        "fingerprints differ from the golden file:\n{}",
        differing.join("\n")
    );
}

/// Recording events must not touch the random stream: a `Run` with events on, stepped to the
/// end, matches the golden file.
#[test]
fn fingerprints_unchanged_with_recording() {
    let golden = include_str!("golden/fingerprints.txt");
    for ((label, cfg, owner), line) in runs().into_iter().zip(golden.lines()).take(8) {
        let mut run = Run::new(Scenario::plain(cfg, owner));
        while run.step().is_some() {}
        let got = format!("{label} {:016x}", run.finish().fingerprint());
        assert_eq!(got, line);
    }
}

fn fnv1a(hash: &mut u64, bytes: &[u8]) {
    for b in bytes {
        *hash ^= u64::from(*b);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

fn seed42() -> Run {
    Run::new(Scenario::from_json(r#"{"schema":1,"run":{"seed":42}}"#).unwrap())
}

/// The event stream of `run`, stepped to the end, as step count, a hash of every step's
/// JSON, and the final snapshot's length.
fn event_stream(mut run: Run) -> String {
    let (mut hash, mut steps) = (0xcbf2_9ce4_8422_2325u64, 0u64);
    while let Some(step) = run.step() {
        fnv1a(&mut hash, step.to_json().as_bytes());
        fnv1a(&mut hash, b"\n");
        steps += 1;
    }
    format!(
        "steps {steps}\nevents {hash:016x}\nsnapshot_len {}\n",
        run.snapshot().to_json().len()
    )
}

/// Compares `actual` with the golden file `name` (passed in as `golden`, read at compile
/// time), or rewrites the file under `CAMBIUMDB_BLESS=1`.
fn check_golden(name: &str, actual: &str, golden: &str) {
    // Blessing writes a file, which wasip1 cannot do; the wasm run only compares.
    #[cfg(not(target_os = "wasi"))]
    if std::env::var("CAMBIUMDB_BLESS").is_ok_and(|v| v == "1") {
        let path = format!("{}/tests/golden/{name}", env!("CARGO_MANIFEST_DIR"));
        std::fs::write(&path, actual).unwrap_or_else(|e| panic!("{path}: {e}"));
        return;
    }
    assert_eq!(actual, golden, "{name} differs");
}

/// The event stream of seed 42. A mismatch means an event or its JSON moved.
#[test]
fn event_stream_matches_golden() {
    check_golden(
        "events-seed42.txt",
        &event_stream(seed42()),
        include_str!("golden/events-seed42.txt"),
    );
}

const PAUSE_BEFORE_FENCE: &str = include_str!("scenarios/pause-before-fence.json");

/// A scenario run, forced pause included: its fingerprint and its event stream. A mismatch
/// means a forced action, a random draw or an event moved.
#[test]
fn scenario_matches_golden() {
    let scenario = Scenario::from_json(PAUSE_BEFORE_FENCE).unwrap();
    let fingerprint = Run::new(scenario.clone()).finish().fingerprint();
    let actual = format!(
        "fingerprint {fingerprint:016x}\n{}",
        event_stream(Run::new(scenario))
    );
    check_golden(
        "events-pause-before-fence.txt",
        &actual,
        include_str!("golden/events-pause-before-fence.txt"),
    );
}

#[test]
fn json_field_names() {
    let mut run = seed42();
    let first = run.step().unwrap().to_json();
    for want in [
        r#""kind":"owner_started""#,
        r#""cause":"initial""#,
        r#""n":1"#,
        r#""sim_step""#,
        r#""now_us""#,
    ] {
        assert!(first.contains(want), "{want} missing from {first}");
    }
    let snap = run.snapshot().to_json();
    for want in [
        r#""schema":1"#,
        r#""owners""#,
        r#""log""#,
        r#""inflight""#,
        r#""acks""#,
        r#""invariants""#,
        r#""overrides""#,
    ] {
        assert!(snap.contains(want), "{want} missing from {snap}");
    }
}

#[test]
fn run_until_each_stop() {
    let (why, last) = seed42().run_until(&Stop::Step(50), 1_000_000);
    assert_eq!((why, last.unwrap().n), (StopReason::Condition, 50));

    // A seed with crashes: stops at a step that holds one.
    let mut run = Run::new(
        Scenario::from_json(r#"{"schema":1,"run":{"seed":3,"crash_rate":0.05}}"#).unwrap(),
    );
    let (why, last) = run.run_until(&Stop::Event("crashed".to_owned()), 1_000_000);
    assert_eq!(why, StopReason::Condition);
    assert!(last.unwrap().to_json().contains(r#""kind":"crashed""#));

    let (why, last) = seed42().run_until(&Stop::TimeUs(u64::MAX), 1_000_000);
    assert_eq!(why, StopReason::Finished);
    assert!(last.is_some());

    let (why, last) = seed42().run_until(&Stop::Step(1_000_000), 10);
    assert_eq!((why, last.unwrap().n), (StopReason::Budget, 10));
}

#[test]
fn stop_from_json() {
    assert_eq!(Stop::from_json(r#"{"step":5}"#), Ok(Stop::Step(5)));
    assert_eq!(Stop::from_json(r#"{"time_us":9}"#), Ok(Stop::TimeUs(9)));
    assert_eq!(
        Stop::from_json(r#"{"event":"crashed"}"#),
        Ok(Stop::Event("crashed".to_owned()))
    );
    assert!(Stop::from_json(r#"{"event":"nope"}"#).is_err());
    assert!(Stop::from_json(r#"{"bogus":1}"#).is_err());
}
