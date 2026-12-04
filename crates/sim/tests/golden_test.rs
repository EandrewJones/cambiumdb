//! Golden fingerprints of a fixed set of runs, recorded before the simulator was made
//! steppable. Every refactor since must leave them unchanged: a mismatch means a random draw
//! or an event moved. `CAMBIUMDB_BLESS=1 cargo test -p cambiumdb-sim --test golden_test`
//! rewrites `tests/golden/fingerprints.txt`; do that only for an intended change in behaviour.
//!
//! Debug-build time of this test: about 3.5 s (under the 60 s limit, so it is not ignored).
use cambiumdb_core::types::OwnerConfig;
use cambiumdb_sim::genome::Genome;
use cambiumdb_sim::real::{self, simulate, FaultProfile};
use cambiumdb_sim::scenario::Scenario;
use cambiumdb_sim::scheduler::SimConfig;
use cambiumdb_sim::stepping::Run;
use cambiumdb_sim::storage_model::LatencyProfile;

/// The corpus genomes, listed explicitly so the test needs no filesystem on wasip1.
const CORPUS: [&str; 15] = [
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
];

fn runs() -> Vec<(String, SimConfig, OwnerConfig)> {
    let mut runs = Vec::new();
    let s3 = LatencyProfile::s3_standard;
    for (name, zombie, profile) in [
        ("standard", false, FaultProfile::Standard),
        ("zombie", true, FaultProfile::Standard),
        ("checkpoint-damage", false, FaultProfile::CheckpointDamage),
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
