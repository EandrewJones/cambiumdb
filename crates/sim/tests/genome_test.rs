//! Genomes: their text format, and the coverage-guided search over them.
use cambiumdb_sim::faults::FaultRates;
use cambiumdb_sim::genome::{
    Genome, Latency, MAX_CLIENTS, MAX_CRASH_RATE, MAX_FAULT_RATE, MAX_OPS, MAX_PATHS,
    MAX_PAUSE_RATE,
};
use cambiumdb_sim::real::FaultProfile;
use cambiumdb_sim::search::Search;
use rand_chacha::rand_core::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;

#[test]
fn text_round_trips() {
    let mut rng = ChaCha8Rng::seed_from_u64(7);
    let mut g = Genome::random(&mut rng);
    for _ in 0..100 {
        assert_eq!(Genome::parse(&g.to_text()), Ok(g), "{}", g.to_text());
        g = if rng.next_u32().is_multiple_of(2) {
            Genome::random(&mut rng)
        } else {
            g.mutate(&mut rng)
        };
    }
}

/// `text` with line `n` (from 1) replaced by `line`.
fn with_line(text: &str, n: usize, line: &str) -> String {
    let mut lines: Vec<&str> = text.lines().collect();
    lines[n - 1] = line;
    lines.join("\n")
}

#[test]
fn parse_error_names_line_and_key() {
    let text = Genome::random(&mut ChaCha8Rng::seed_from_u64(1)).to_text();
    assert!(text.lines().nth(7).unwrap().starts_with("crash_rate ="));

    let err = Genome::parse(&with_line(&text, 8, "crash_rate = banana")).unwrap_err();
    assert!(
        err.contains("line 8") && err.contains("crash_rate"),
        "{err}"
    );

    let err = Genome::parse(&with_line(&text, 4, "")).unwrap_err();
    assert!(err.contains("missing") && err.contains("clients"), "{err}");

    let err = Genome::parse(&with_line(&text, 3, "colour = blue")).unwrap_err();
    assert!(err.contains("line 3") && err.contains("colour"), "{err}");

    let err = Genome::parse(&format!("{text}seed = 5\n")).unwrap_err();
    assert!(err.contains("line 17") && err.contains("seed"), "{err}");

    let err = Genome::parse(&with_line(&text, 2, "latency = carrier-pigeon")).unwrap_err();
    assert!(err.contains("line 2") && err.contains("latency"), "{err}");

    let err = Genome::parse(&with_line(&text, 9, "pause_rate = 1.5")).unwrap_err();
    assert!(
        err.contains("line 9") && err.contains("pause_rate"),
        "{err}"
    );

    assert!(Genome::parse("").is_err());
    assert!(Genome::parse("no equals sign").is_err());
}

#[test]
fn search_is_deterministic() {
    let run = || {
        let mut s = Search::new(1);
        for _ in 0..20 {
            s.step();
        }
        (s.corpus().to_vec(), s.pairs_seen())
    };
    let (a, pairs) = run();
    assert!(!a.is_empty() && pairs > 0);
    assert_eq!(run(), (a, pairs));
}

#[test]
fn search_keeps_only_new_pairs() {
    let mut s = Search::new(2);
    let mut kept = 0;
    for _ in 0..20 {
        let before = s.pairs_seen();
        let len = s.corpus().len();
        let r = s.step();
        assert!(r.violation.is_none(), "{}", r.genome.to_text());
        assert_eq!(r.kept, s.corpus().len() == len + 1);
        assert_eq!(r.new_pairs, s.pairs_seen() - before);
        assert_eq!(r.kept, r.new_pairs > 0, "{}", r.genome.to_text());
        if r.kept {
            assert_eq!(s.corpus().last(), Some(&r.genome));
            kept += 1;
        }
    }
    assert!(kept > 1, "kept {kept}");
}

/// The genome bounds guarantee a run ends (see `genome::MAX_PAUSE_RATE`): with every rate at
/// its bound, every latency, fault profile and zombie setting finishes under the step cap.
/// `stall` is tried at 0 too, the worst case measured (a stalled request keeps its owner busy,
/// so it cannot be paused), and so is a single client, whose owner is idle most often.
///
/// 216 runs (144 before the trim profile) take about 15 s in a debug build and 3 s in the sweep
/// profile, so it is ignored in normal runs: CI runs it in the sweep profile, which keeps core's
/// debug assertions on (`cargo test -p cambiumdb-sim --profile sweep --test genome_test --
/// --ignored`), and cargo-mutants includes it.
#[test]
#[ignore = "15 s in debug; CI runs it in the sweep profile"]
fn corner_genomes_finish() {
    for latency in Latency::ALL {
        for profile in [
            FaultProfile::Standard,
            FaultProfile::CheckpointDamage,
            FaultProfile::Trim,
        ] {
            for zombie in [false, true] {
                for stall in [0.0, MAX_FAULT_RATE] {
                    for clients in [1, MAX_CLIENTS] {
                        for seed in 0..3 {
                            let g = Genome {
                                seed,
                                latency,
                                profile,
                                faults: FaultRates {
                                    put_lands_but_ambiguous: MAX_FAULT_RATE,
                                    put_ambiguous_not_landed: MAX_FAULT_RATE,
                                    transient: MAX_FAULT_RATE,
                                    stall,
                                    corrupt_checkpoint: MAX_FAULT_RATE,
                                    notice_loss: cambiumdb_sim::real::NOTICE_LOSS,
                                    clock_skew_ms: cambiumdb_sim::real::CLOCK_SKEW_MS,
                                },
                                clients,
                                ops: MAX_OPS,
                                paths: MAX_PATHS,
                                zombie,
                                crash_rate: MAX_CRASH_RATE,
                                pause_rate: MAX_PAUSE_RATE,
                                // The corner: every trim actor on.
                                damage: true,
                                mixed_compactor: true,
                            };
                            let run = g.run();
                            assert!(
                                !run.report.hit_step_cap,
                                "hit the step cap:\n{}",
                                g.to_text()
                            );
                            if let Err(v) = run.check() {
                                panic!(
                                    "invariant {} violated: {}\n{}",
                                    v.id,
                                    v.detail,
                                    g.to_text()
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
