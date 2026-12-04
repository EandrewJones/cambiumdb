//! Coverage-guided search over [`Genome`]s: keep a genome whose run reaches a transition pair
//! (one owner transition right after another) that no earlier run reached, and mutate the
//! genomes kept so far. Deterministic given its seed; the caller decides how long to run it.
use crate::genome::Genome;
use crate::invariants::InvariantViolation;
use cambiumdb_core::coverage::Transition;
use rand_chacha::rand_core::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeSet;

/// One in this many steps draws a fresh random genome even when the corpus is not empty.
const RANDOM_ONE_IN: u64 = 4;

/// What one [`Search::step`] ran and decided.
#[derive(Debug, Clone)]
pub struct StepResult {
    pub genome: Genome,
    /// Added to the corpus: it reached a new pair, or it failed.
    pub kept: bool,
    /// Pairs this run reached that no earlier run had.
    pub new_pairs: usize,
    /// The invariant the run violated, if any. A failing genome is always kept.
    pub violation: Option<InvariantViolation>,
}

pub struct Search {
    rng: ChaCha8Rng,
    corpus: Vec<Genome>,
    seen: BTreeSet<(Transition, Transition)>,
}

impl Search {
    pub fn new(search_seed: u64) -> Search {
        Search {
            rng: ChaCha8Rng::seed_from_u64(search_seed),
            corpus: Vec::new(),
            seen: BTreeSet::new(),
        }
    }

    /// Runs one genome: a mutation of a random corpus member, or (with an empty corpus, and one
    /// time in [`RANDOM_ONE_IN`]) a random one. It is kept if it reaches a pair not seen before
    /// or violates an invariant.
    pub fn step(&mut self) -> StepResult {
        let genome = if self.corpus.is_empty() || self.rng.next_u64().is_multiple_of(RANDOM_ONE_IN)
        {
            Genome::random(&mut self.rng)
        } else {
            let i = (self.rng.next_u64() % self.corpus.len() as u64) as usize;
            self.corpus[i].mutate(&mut self.rng)
        };
        let run = genome.run();
        let violation = run.check().err();
        let before = self.seen.len();
        self.seen
            .extend(run.coverage().pairs().map(|(pair, _)| pair));
        let new_pairs = self.seen.len() - before;
        let kept = new_pairs > 0 || violation.is_some();
        if kept {
            self.corpus.push(genome);
        }
        StepResult {
            genome,
            kept,
            new_pairs,
            violation,
        }
    }

    /// The genomes kept so far, in the order they were found.
    pub fn corpus(&self) -> &[Genome] {
        &self.corpus
    }

    /// Distinct transition pairs reached by every run so far.
    pub fn pairs_seen(&self) -> usize {
        self.seen.len()
    }
}
