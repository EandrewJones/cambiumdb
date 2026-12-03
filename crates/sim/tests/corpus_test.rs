//! Replays the committed corpus of the coverage-guided search (`crates/sim/corpus/`): every
//! genome there must pass the invariants.
use cambiumdb_sim::genome::Genome;
use std::path::Path;

/// Keeps this test well under 60 s in release: 30 genomes from a short search took 0.2 s there
/// (1.4 s in debug).
const MAX_CORPUS: usize = 200;

#[test]
fn corpus_replays_clean() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("corpus");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|e| e.expect("readable directory entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "genome"))
        .collect();
    files.sort();
    assert!(
        files.len() <= MAX_CORPUS,
        "{} genomes in {}; at most {MAX_CORPUS} keep this test fast",
        files.len(),
        dir.display()
    );
    for file in &files {
        let name = file.display();
        let text = std::fs::read_to_string(file).unwrap_or_else(|e| panic!("{name}: {e}"));
        let genome = Genome::parse(&text).unwrap_or_else(|e| panic!("{name}: {e}"));
        if let Err(v) = genome.run().check() {
            panic!("{name}: invariant {} violated: {}", v.id, v.detail);
        }
    }
}
