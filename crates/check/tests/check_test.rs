//! Exhaustive model checking of the real owner at the CI bounds (with and without the
//! compactor's checkpoints; the combined bounds run weekly), the trim model (a deleting
//! compactor and two owners), and planted bugs the checker must catch so the properties are
//! known not to be vacuous.
use cambiumdb_check::model::{Action, Bounds, HasBounds, OwnerModel, State};
use cambiumdb_check::properties::{
    properties, COMMITTED_ACKS_IN_LOG, JUNK_ONLY_IN_HOLES, KEPT_FENCES_KEPT,
    STALE_PUT_AT_KEPT_FENCE,
};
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
        properties(&self.inner.bounds)
    }

    fn within_boundary(&self, state: &State) -> bool {
        self.inner.within_boundary(state)
    }
}

/// Acking a batch before its segment is durable must break "committed acks are in history".
/// Breadth-first, so the counterexample printed is a shortest one; it stops at the discovery.
#[test]
fn catches_planted_bug() {
    catches(
        Bounds::ci(),
        Mutation::AckBeforeDurable,
        COMMITTED_ACKS_IN_LOG,
        Search::BreadthFirst,
    );
}

/// The trim bounds: two owners, a crash, a checkpoint and a compactor that deletes below a
/// summary-witnessed floor (keep 1). Every PR.
#[test]
fn trim_model_holds() {
    exhaustive(Bounds::trim_ci());
}

/// The trim bounds with two checkpoints (a rising floor) and no crash. Every PR. Without a
/// crash or a fault nothing is orphaned, so this checks every safety property and the
/// reachability checks the second checkpoint is for, not the ones `trim_model_holds` covers.
#[test]
fn trim_model_holds_at_two_checkpoints() {
    let bounds = Bounds::trim_ci_two_checkpoints();
    let started = Instant::now();
    let checker = OwnerModel { bounds }
        .checker()
        .threads(4)
        .spawn_dfs()
        .join();
    eprintln!(
        "{bounds:?}: {} unique states, {} total, max depth {}, {:.1?} on 4 threads",
        checker.unique_state_count(),
        checker.state_count(),
        checker.max_depth(),
        started.elapsed()
    );
    assert!(checker.is_done());
    for p in (OwnerModel { bounds }).properties() {
        if p.expectation == Expectation::Always {
            checker.assert_no_discovery(p.name);
        }
    }
    for reach in [
        "reach: a delete happened",
        "reach: a junk fence lands in a GC hole",
        "reach: T27, the fence witness restarts recovery",
        "reach: a checkpoint is thinned",
        STALE_PUT_AT_KEPT_FENCE,
    ] {
        checker.assert_any_discovery(reach);
    }
}

/// An owner that serves as soon as its fence lands serves on a junk fence it put into a GC
/// hole, and acks a resubmitted op `Committed` from the stale history it replayed.
#[test]
fn trim_catches_skip_fence_witness() {
    catches(
        trim_four_slots(),
        Mutation::SkipFenceWitness,
        JUNK_ONLY_IN_HOLES,
        Search::DepthFirst,
    );
}

/// GC planning that forgets the kept fences deletes one (`log/1`, the first owner's fence, is
/// below every floor).
#[test]
fn trim_catches_gc_deletes_fences() {
    catches(
        Bounds::trim_ci(),
        Mutation::GcDeletesFences,
        KEPT_FENCES_KEPT,
        Search::DepthFirst,
    );
}

/// The trim bounds with a fourth slot, for the catches whose counterexample ends in an ack from
/// a junk-fenced owner: it must have replayed a committed op (slot 2) below the hole (slot 3)
/// that the floor (slot 4, the restarted owner's fence) leaves. The search stops at the first
/// counterexample, so it need not fit the exhaustive budget.
fn trim_four_slots() -> Bounds {
    Bounds {
        slots: 4,
        ..Bounds::trim_ci()
    }
}

/// A floor at a checkpoint whose summary has not landed deletes history below it, and a stale
/// owner's fence witness, which needs a summary, then lets its junk fence in the hole stand.
#[test]
fn trim_catches_unsummarised_floor() {
    catches(
        trim_four_slots(),
        Mutation::GcUsesUnsummarisedFloor,
        JUNK_ONLY_IN_HOLES,
        Search::DepthFirst,
    );
}

enum Search {
    /// Finds a shortest counterexample, but holds the whole frontier: small bounds only.
    BreadthFirst,
    /// Keeps fingerprints and the current paths, so it fits the trim bounds.
    DepthFirst,
}

/// Runs the model with `mutation` on until `property` fails, and requires that it does.
fn catches(bounds: Bounds, mutation: Mutation, property: &'static str, search: Search) {
    let started = Instant::now();
    let builder = Mutated {
        inner: OwnerModel { bounds },
        mutation,
    }
    .checker()
    .threads(4)
    .finish_when(HasDiscoveries::AnyOf([property].into()));
    match search {
        Search::BreadthFirst => report(builder.spawn_bfs().join(), mutation, property, started),
        Search::DepthFirst => report(builder.spawn_dfs().join(), mutation, property, started),
    }
}

/// Rebuilds the counterexample to `property` (with `mutation` on, as the checker ran it).
fn report(
    checker: impl Checker<Mutated>,
    mutation: Mutation,
    property: &'static str,
    started: Instant,
) {
    mutation::set(Some(mutation));
    let found = checker.discovery(property);
    mutation::set(None);
    let actions = found
        .unwrap_or_else(|| panic!("{mutation:?} is caught by {property:?}"))
        .into_actions();
    eprintln!(
        "{mutation:?} caught by {property:?} in {} steps ({} unique states, {:.1?}): {actions:?}",
        actions.len(),
        checker.unique_state_count(),
        started.elapsed()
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
        keep: None,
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
