//! Exhaustive model checking of the real owner at the CI bounds, and a planted bug the checker
//! must catch so the properties are known not to be vacuous.
use cambiumdb_check::model::{Action, Bounds, HasBounds, OwnerModel, State};
use cambiumdb_check::properties::{properties, COMMITTED_ACKS_IN_LOG};
use cambiumdb_core::mutation::{self, Mutation};
use stateright::{Checker, HasDiscoveries, Model, Property};
use std::time::Instant;

/// Depth-first: the search keeps only state fingerprints and the current paths, where
/// breadth-first holds the whole frontier of full owner states and ran out of memory (over 20
/// GB) at these bounds. Both visit every reachable state.
#[test]
fn exhaustive_at_ci_bounds() {
    let bounds = Bounds::ci();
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
