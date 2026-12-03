//! Genomes: their text format, and the coverage-guided search over them.
use cambiumdb_sim::genome::Genome;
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
    assert!(err.contains("line 15") && err.contains("seed"), "{err}");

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
