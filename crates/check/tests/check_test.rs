//! Exhaustive model checking of the real owner at the CI bounds (with and without the
//! compactor's checkpoints; the combined bounds run weekly), and a planted bug the checker must
//! catch so the properties are known not to be vacuous.
use cambiumdb_check::model::{Action, Bounds, HasBounds, OwnerModel, State};
use cambiumdb_check::properties::{properties, COMMITTED_ACKS_IN_LOG};
use cambiumdb_core::mutation::{self, Mutation};
use stateright::{Checker, Expectation, HasDiscoveries, Model, Property};
use std::time::Instant;

/// Crashes and faults, no checkpoints. Every PR.
#[test]
fn exhaustive_at_ci_bounds() {
    exhaustive(Bounds::ci());
}

/// A crash and a checkpoint, no faults: a restarted owner loads the compactor's checkpoint.
/// Every PR.
#[test]
fn exhaustive_at_checkpoint_bounds() {
    exhaustive(Bounds::ci_checkpoints());
}

/// Crashes, faults and a checkpoint together: too slow for every PR (see the README), so the
/// weekly `model-check-full` workflow runs it with `--ignored`.
#[test]
#[ignore = "weekly: cargo test -p cambiumdb-check --profile sweep -- --ignored"]
fn exhaustive_at_full_bounds() {
    exhaustive(Bounds::full());
}

/// Depth-first: the search keeps only state fingerprints and the current paths, where
/// breadth-first holds the whole frontier of full owner states and ran out of memory (over 20
/// GB) at the CI bounds. Both visit every reachable state.
fn exhaustive(bounds: Bounds) {
    let started = Instant::now();
    let checker = OwnerModel { bounds }
        .checker()
        .threads(4)
        .spawn_dfs()
        .join();
    let elapsed = started.elapsed();
    eprintln!(
        "{bounds:?}: {} unique states, {} total, max depth {}, {:.1?} on 4 threads",
        checker.unique_state_count(),
        checker.state_count(),
        checker.max_depth(),
        elapsed
    );
    assert!(checker.is_done(), "the search is exhaustive");
    checker.assert_properties();
}

/// [`OwnerModel`] with one of core's deliberate bugs turned on. The switch is per thread, so it
/// is set before every call into the owner: the checker's worker threads, and the test thread
/// that rebuilds a counterexample path, each get it.
struct Mutated {
    inner: OwnerModel,
    mutation: Mutation,
}

impl HasBounds for Mutated {
    fn bounds(&self) -> &Bounds {
        &self.inner.bounds
    }
}

impl Model for Mutated {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        mutation::set(Some(self.mutation));
        self.inner.init_states()
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        self.inner.actions(state, actions)
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        mutation::set(Some(self.mutation));
        self.inner.next_state(last, action)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        properties()
    }

    fn within_boundary(&self, state: &State) -> bool {
        self.inner.within_boundary(state)
    }
}

/// Acking a batch before its segment is durable must break "committed acks are in the log".
/// Breadth-first, so the counterexample printed is a shortest one; it stops at the discovery.
#[test]
fn catches_planted_bug() {
    let model = Mutated {
        inner: OwnerModel {
            bounds: Bounds::ci(),
        },
        mutation: Mutation::AckBeforeDurable,
    };
    let checker = model
        .checker()
        .threads(4)
        .finish_when(HasDiscoveries::AnyOf([COMMITTED_ACKS_IN_LOG].into()))
        .spawn_bfs()
        .join();
    mutation::set(Some(Mutation::AckBeforeDurable));
    let found = checker.discovery(COMMITTED_ACKS_IN_LOG);
    mutation::set(None);
    let actions = found.expect("the planted bug is caught").into_actions();
    eprintln!(
        "AckBeforeDurable caught in {} steps: {actions:?}",
        actions.len()
    );
}

/// Thinning needs two checkpoints, which the other bounds (one at most) never reach, so a
/// smaller search with two shows the compactor's thin, and the checks about it, are not
/// vacuous.
#[test]
fn thinning_at_two_checkpoints() {
    let bounds = Bounds {
        owners: 1,
        slots: 3,
        ops: 2,
        crashes: 0,
        faults: 0,
        checkpoints: 2,
    };
    let checker = OwnerModel { bounds }
        .checker()
        .threads(4)
        .spawn_dfs()
        .join();
    eprintln!("{bounds:?}: {} unique states", checker.unique_state_count());
    assert!(checker.is_done());
    // Too small for the other reachability checks, so check this one and the safety ones.
    checker.assert_any_discovery("reach: a checkpoint is thinned");
    for p in (OwnerModel { bounds }).properties() {
        if p.expectation == Expectation::Always {
            checker.assert_no_discovery(p.name);
        }
    }
}
