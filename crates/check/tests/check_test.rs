//! Exhaustive model checking of the real owner at the CI bounds (with and without the
//! compactor's checkpoints; the combined bounds run weekly), the trim model (a deleting
//! compactor and two owners), and planted bugs the checker must catch so the properties are
//! known not to be vacuous.
use cambiumdb_check::model::{Action, Bounds, HasBounds, MarkerOrder, OwnerModel, State};
use cambiumdb_check::properties::{
    properties, COMMITTED_ACKS_IN_LOG, DELETES_COVERED, FLOOR_SUMMARISED, JUNK_ONLY_IN_HOLES,
    KEPT_FENCES_KEPT, ORPHAN_LANDS, STALE_PUT_AT_KEPT_FENCE,
};
use cambiumdb_core::mutation::{self, Mutation};
use stateright::{Checker, Expectation, HasDiscoveries, Model, Property};
use std::time::{Duration, Instant};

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
    let checker = OwnerModel::new(bounds)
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
    let checker = OwnerModel::new(bounds)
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
    for p in (OwnerModel::new(bounds)).properties() {
        match p.expectation {
            Expectation::Always => checker.assert_no_discovery(p.name),
            _ if p.name == ORPHAN_LANDS => {}
            _ => {
                checker.assert_any_discovery(p.name);
            }
        }
    }
}

/// The two trim searches combined: a crash and two checkpoints, so a restarted owner meets a
/// rising floor, without the damage and reads the per-PR trim searches check. Too slow for
/// every PR, so the weekly `model-check-full` workflow runs it with `--ignored` (ruling R45;
/// state counts in the README).
#[test]
#[ignore = "weekly: cargo test -p cambiumdb-check --profile sweep -- --ignored"]
fn trim_model_holds_full() {
    exhaustive(Bounds::trim_full());
}

/// Rule 1 across a GC hole: a lower-epoch serving owner's segment put is answered
/// `AlreadyExists` at a higher epoch's kept fence after a delete below it. Revision 3 removed
/// the benign T27 that made this reachable at three slots, so it is shown at four (no crash,
/// one checkpoint), by a targeted search that stops at the first example, like the catches.
#[test]
fn trim_reaches_stale_put_at_kept_fence() {
    let bounds = Bounds {
        slots: 4,
        crashes: 0,
        damage: 0,
        reads: 0,
        ..Bounds::trim_ci()
    };
    let started = Instant::now();
    let checker = OwnerModel::new(bounds)
        .checker()
        .threads(4)
        .timeout(CATCH_TIMEOUT)
        .finish_when(HasDiscoveries::AnyOf([STALE_PUT_AT_KEPT_FENCE].into()))
        .spawn_dfs()
        .join();
    let path = checker
        .discovery(STALE_PUT_AT_KEPT_FENCE)
        .expect("rule 1 across a hole is reachable at four slots")
        .into_actions();
    eprintln!(
        "{bounds:?}: {STALE_PUT_AT_KEPT_FENCE:?} in {} steps ({} unique states, {:.1?})",
        path.len(),
        checker.unique_state_count(),
        started.elapsed()
    );
    for p in OwnerModel::new(bounds).properties() {
        if p.expectation == Expectation::Always {
            checker.assert_no_discovery(p.name);
        }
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

/// The trim bounds with a fourth slot, for the catch whose counterexample ends in an ack from
/// a junk-fenced owner: it must have replayed a committed op (slot 2) below the hole (slot 3)
/// that the floor (slot 4, the restarted owner's fence) leaves. The search stops at the first
/// counterexample, so it need not fit the exhaustive budget.
fn trim_four_slots() -> Bounds {
    Bounds {
        slots: 4,
        ..Bounds::trim_ci()
    }
}

/// A floor at a checkpoint whose summary has not landed. Revision 3's fence witness reads the
/// pass's marker, not summaries, so the junk fence no longer stands; the floor itself breaks
/// eligibility (the simulator's invariant 15).
#[test]
fn trim_catches_unsummarised_floor() {
    catches(
        Bounds::trim_ci(),
        Mutation::GcUsesUnsummarisedFloor,
        FLOOR_SUMMARISED,
        Search::DepthFirst,
    );
}

/// A GC pass that never puts its history marker deletes keys no marker covers.
#[test]
fn trim_catches_skip_trim_marker() {
    catches(
        Bounds::trim_ci_two_checkpoints(),
        Mutation::SkipTrimMarker,
        DELETES_COVERED,
        Search::DepthFirst,
    );
}

/// A GC pass that sends its deletes before its marker is stored deletes a key before any
/// marker covers it (the marker may be put later, or never).
#[test]
fn trim_catches_delete_before_marker() {
    catches(
        Bounds::trim_ci_two_checkpoints(),
        Mutation::DeleteBeforeMarker,
        DELETES_COVERED,
        Search::DepthFirst,
    );
}

/// The model's own GC (atomic planning, `WriteMarker`, `Delete`) is not core's compactor, so
/// core's marker mutations are planted in the model's marker order; every other mutation
/// leaves it honest.
fn marker_order(mutation: Mutation) -> MarkerOrder {
    match mutation {
        Mutation::SkipTrimMarker => MarkerOrder::SkipTrimMarker,
        Mutation::DeleteBeforeMarker => MarkerOrder::DeleteBeforeMarker,
        _ => MarkerOrder::Honest,
    }
}

/// A catch that has not failed by then is reported as not caught (the catches take at most a
/// minute or so), instead of running until the CI step's timeout.
const CATCH_TIMEOUT: Duration = Duration::from_secs(300);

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
        inner: OwnerModel {
            marker_order: marker_order(mutation),
            ..OwnerModel::new(bounds)
        },
        mutation,
    }
    .checker()
    .threads(4)
    .timeout(CATCH_TIMEOUT)
    .finish_when(HasDiscoveries::AnyOf([property].into()));
    let path = match search {
        Search::BreadthFirst => report(builder.spawn_bfs().join(), mutation, property, started),
        Search::DepthFirst => report(builder.spawn_dfs().join(), mutation, property, started),
    };
    assert!(
        diverges_unmutated(bounds, &path),
        "the unmutated model follows {mutation:?}'s counterexample to {property:?} step for \
         step, so the mutation is not what breaks it"
    );
}

/// The control is not vacuous: it follows a path the unmutated model took itself.
#[test]
fn catch_control_follows_an_unmutated_path() {
    let bounds = Bounds::ci();
    let checker = OwnerModel::new(bounds)
        .checker()
        .finish_when(HasDiscoveries::AnyOf(["reach: a Committed ack"].into()))
        .spawn_bfs()
        .join();
    let path = checker
        .discovery("reach: a Committed ack")
        .expect("a Committed ack")
        .into_vec();
    assert!(path.len() > 1);
    assert!(!diverges_unmutated(bounds, &path));
}

/// The control for a catch: replays the counterexample's actions with the mutation off. True
/// if some step is not taken or leads elsewhere, so the mutation is what produced the
/// counterexample (the unmutated model cannot follow it to the violating state).
fn diverges_unmutated(bounds: Bounds, path: &[(State, Option<Action>)]) -> bool {
    mutation::set(None);
    let model = OwnerModel::new(bounds);
    let Some((first, _)) = path.first() else {
        return true;
    };
    let mut state = model
        .init_states()
        .into_iter()
        .next()
        .expect("one initial state");
    if &state != first {
        return true;
    }
    for window in path.windows(2) {
        let (Some(action), (expected, _)) = (window[0].1.clone(), &window[1]) else {
            return true;
        };
        match model.next_state(&state, action) {
            Some(next) if &next == expected => state = next,
            _ => return true,
        }
    }
    false
}

/// Rebuilds the counterexample to `property` (with `mutation` on, as the checker ran it).
/// The path to the counterexample, with each state and the action taken from it.
fn report(
    checker: impl Checker<Mutated>,
    mutation: Mutation,
    property: &'static str,
    started: Instant,
) -> Vec<(State, Option<Action>)> {
    mutation::set(Some(mutation));
    let found = checker.discovery(property);
    mutation::set(None);
    let path = found
        .unwrap_or_else(|| panic!("{mutation:?} is caught by {property:?}"))
        .into_vec();
    let actions: Vec<&Action> = path.iter().filter_map(|(_, a)| a.as_ref()).collect();
    eprintln!(
        "{mutation:?} caught by {property:?} in {} steps ({} unique states, {:.1?}): {actions:?}",
        actions.len(),
        checker.unique_state_count(),
        started.elapsed()
    );
    path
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
        damage: 0,
        reads: 0,
    };
    let checker = OwnerModel::new(bounds)
        .checker()
        .threads(4)
        .spawn_dfs()
        .join();
    eprintln!("{bounds:?}: {} unique states", checker.unique_state_count());
    assert!(checker.is_done());
    // Too small for the other reachability checks, so check this one and the safety ones.
    checker.assert_any_discovery("reach: a checkpoint is thinned");
    for p in (OwnerModel::new(bounds)).properties() {
        if p.expectation == Expectation::Always {
            checker.assert_no_discovery(p.name);
        }
    }
}
