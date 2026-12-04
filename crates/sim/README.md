# cambiumdb-sim

Deterministic simulator for the log engine. It runs the real `cambiumdb-core` owner against a fault-injecting storage model with a seeded RNG (`ChaCha8Rng`) and a simulated clock. There are no threads, wall clock or hash-order iteration inside a run, so the same seed always gives the same trace. Faults include latency profiles, puts that land but report `Ambiguous`, `Transient` errors, owner crashes with restart, and (with `--zombie`) a second owner. After every step it checks the invariants listed in spec section 5.7.

Design: [`docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md`](../../docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md).

## Example

```sh
# sweep seeds 0..10000 on 4 worker threads (the default). The `sweep` profile is release speed
# with debug assertions on, so core's debug_assert!s are checked too.
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000
# the same with a zombie owner
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --zombie
# fault profile that also damages checkpoints, to exercise recovery fallback
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --faults checkpoint-damage
# replay one seed and print its trace
cargo run -p cambiumdb-sim -- replay --seed 42 --trace
```

Options: `--profile s3-standard|s3-express|seaweedfs-local` (default `s3-standard`), `--faults standard|checkpoint-damage` (default `standard`), and `--jobs N` (default 4). A failing seed is replayed exactly by `replay --seed S`.

## Coverage

`run` prints, after its summary, how often the owners reached each transition (T1-T26, named in `cambiumdb_core::coverage`), each slot-rule case and each ack outcome, summed over every owner of every seed (crashed, paused and closed ones included), and how many distinct transition pairs occurred. With at least 10000 seeds (`GATE_MIN_SEEDS`, sized so the rarest expected item, T24, averages at least 7 per sweep in every configuration) it also exits 1 if an item the configuration can reach never occurred (`MISSING ...`); with fewer it prints `coverage gate skipped`. Items a configuration cannot reach are listed in `src/coverage.rs` with the reason, and show `unreachable: <reason>` in the table. CI runs the three sweeps above over seeds 0..10000.

The pause rate (0.03 per step, in `real::sim_config`) is set high enough that pauses during recovery and just before a fence reach T6, T21, T22 and T24 without `--zombie`; at 0.005 none of them occurred in 2000 seeds.

Counts for seeds 0..10000, `s3-standard` (2026-12-04; 23 s, 33 s and 24 s wall on 2 jobs, release speed):

| Item | standard | --zombie | --faults checkpoint-damage |
|---|---:|---:|---:|
| T1 | 5903 | 22718 | 5583 |
| T2 | 46616 | 109151 | 46070 |
| T3 | 46152 | 108132 | 44454 |
| T4 | 344202 | 1055109 | 293372 |
| T5 | 44789 | 104686 | 44273 |
| T6 | 132 | 576 | 175 |
| T7 | 42872 | 96792 | 42441 |
| T8 | 6608 | 86728 | 6341 |
| T9 | 22709 | 56089 | 23157 |
| T10 | 755557 | 1105428 | 766006 |
| T11 | 14226 | 15187 | 14176 |
| T12 | 113215 | 153163 | 112842 |
| T13 | 1013 | 1144 | 1007 |
| T14 | 13886 | 14885 | 13842 |
| T15 | 102742 | 110104 | 101893 |
| T16 | 1174944 | 904487 | 1164464 |
| T17 | 14578 | 36429 | 14671 |
| T18 | 6495 | 9014 | 6412 |
| T19 | 410 | 2498 | 396 |
| T20 | 2415 | 2947 | 2396 |
| T21 | 2557 | 74624 | 2428 |
| T22 | 2557 | 74624 | 2428 |
| T23 | 8667 | 33973 | 8713 |
| T24 | 7 | 39 | 5 |
| T25 | 12070 | 24483 | 12300 |
| T26 | 0 (unreachable) | 0 (unreachable) | 26801 |
| slot:Ours | 3306 | 4912 | 3305 |
| slot:Empty | 6495 | 9014 | 6412 |
| slot:Newer | 8667 | 33973 | 8713 |
| slot:OlderWhileFencing | 2557 | 74624 | 2428 |
| slot:OlderAfterFence | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:SameEpochOtherNonce | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:GetFailed | 410 | 2498 | 396 |
| outcome:Committed | 612462 | 611112 | 612778 |
| outcome:Conflict | 1385331 | 1384189 | 1386147 |
| outcome:NotCommitted | 42802 | 276011 | 42924 |
| outcome:Unknown | 32336 | 51464 | 29201 |
| outcome:Expired | 142708 | 515732 | 136736 |
| distinct pairs | 74 | 74 | 78 |

Unreachable: `slot:SameEpochOtherNonce` and `slot:OlderAfterFence` everywhere (only a corrupt store produces them; each closes the owner `Corrupt`), and T26 without `--faults checkpoint-damage` (nothing else damages a checkpoint). `outcome:Expired` is reached everywhere: the simulator gives each owner a wall clock and each client a clock (both skewed by up to 2 s), the standard owner keeps op ids for 20 s, and a resubmit or a resumed owner's traffic after a long stall or pause finds its id's outcome pruned.

T24 fell to 7, 39 and 5 (from 13, 68 and 10) because `Expired` answers need no storage, so owners go idle sooner and the random pauses (`MAX_RANDOM_PAUSES`, 32 per run) are spent on other transitions; the gate still passes, with a thinner margin for `--faults checkpoint-damage` than the sizing note above promises.

## Clocks and expiry

Every owner reads a wall clock and every client stamps its op ids with its own clock: simulated time plus a fixed offset in `-2 s..=2 s` drawn from the seed (`faults::skew_ms`, `FaultRates::clock_skew_ms`, so it draws nothing from the run's random stream). Before each `Submit` and `Tick` the scheduler sends the owner `Input::WallClock`. The standard owner keeps op ids for 20 s (`op_retention_ms`), `max_outcomes` is 200 and `window_us` is pinned at 10 ms. Invariant 11 (checked as each ack happens): an `Expired` ack is sent only when the op id's time is below the acking owner's frozen cutoff. The checker's model also tracks the cutoff: a header whose cutoff is below the segment before it, or a logged op whose id time is below the cutoff in force before its segment, is invariant 2 (this is what catches the `ExpiryCutoffNotMonotone` and `ExpiryIgnoredOnAdmit` mutations).

A pause cascade is a branching process close to critical (each pause starts a replacement, and the resumed owner's traffic gives other owners more steps in which to be paused). Left alone, about one seed in a hundred never ended and used gigabytes, so random pauses stop after 32 per run (the largest in 300 seeds before the cap was 13).

## Stepping and scenarios

`Run` (`src/stepping/`) is the simulator driven one step at a time, which is how the browser page plays a run. `Run::new(scenario)` starts a session, `step()` advances one simulated event and returns a `Step` (its number, the simulated time and the events it produced), `snapshot()` returns the whole state so far, `run_until(stop, budget)` steps until a condition holds, and `finish()` runs to the end. Stepping a seed to its end gives the same run as `replay --seed`. The events and the snapshot are plain serde values whose JSON field names are snake_case; their fields are listed in the "Contract with the page" section of the [design spec](../../docs/superpowers/specs/2026-12-03-sim-stepping-api-design.md) and documented on the types (`src/stepping/event.rs`, `src/stepping/snapshot.rs`). A rename, removal or change of meaning bumps `SCHEMA_VERSION` (1); adding a field does not. `crates/wasm` exposes the same API to JavaScript ([README](../wasm/README.md)).

A scenario (`src/scenario.rs`) is a JSON file: `{"schema": 1, "run": {...}, "overrides": [...]}`. `run` is a seed and optional knobs (`latency`, `faults`, `zombie`, `clients`, `ops`, `paths`, `crash_rate`, `pause_rate`, `max_steps`, ...) or `{"genome": "<genome text>"}`. Each override forces one thing on purpose: a request's outcome (by class, op and the nth such request), or a crash or pause of an owner at a step or phase. Unknown fields are errors. The examples in `tests/scenarios/`:

- `ambiguous-put.json`: the first log put lands but reports `Ambiguous`.
- `corrupt-checkpoint.json`: the first checkpoint put is stored with byte 0 flipped (needs `"faults": "checkpoint-damage"`).
- `pause-before-fence.json`: owner 0 is paused for 20 s just as it reaches the fence write, so its replacement overtakes it.

```sh
# run a scenario like the page does; prints what `replay` prints plus one line per override,
# and exits 1 if an invariant fails or an override did not apply
cargo run -p cambiumdb-sim -- replay --scenario crates/sim/tests/scenarios/ambiguous-put.json --trace
# list seeds (at most 20) where the scenario applies and the run also reaches T21
cargo run -p cambiumdb-sim -- find --scenario crates/sim/tests/scenarios/pause-before-fence.json --seeds 0..200 --want T21
```

Picking a seed for a scenario: `find` searches seeds for the wanted coverage items (`T21`, `slot:OlderWhileFencing`, `outcome:Unknown`) or a transition pair (`T20>T21`) and prints each with its step count, so take the shortest. The other starting points are the corpus genomes in `crates/sim/corpus/`, each of which reaches pairs no other does, used with `"run": {"genome": ...}`, and `search` (above), whose output genomes work the same way.

All float math in the library goes through `libm`, not `std`, so a run is the same on every target. The golden fingerprints and the seed-42 event stream are tested natively and on `wasm32-wasip1` in CI.

## Coverage-guided search

A genome (`src/genome.rs`) is every knob of one run: seed, latency profile, fault profile (which sets the owner's checkpoint interval), the five fault rates, client, op and path counts, zombie on or off, and crash and pause rates. It is stored as a small text file, one `key = value` per line:

```sh
# search for 600 s from search seed 0, writing each kept genome to target/search-corpus/NNNN.genome
cargo run --profile sweep -p cambiumdb-sim -- search --secs 600
# elsewhere, from another search seed
cargo run --profile sweep -p cambiumdb-sim -- search --secs 600 --search-seed 7 --out target/corpus-7
# unguided baselines for the same time: random genomes from the same search seed (the
# search's genome space), and plain seeds 0.. of the standard configuration
cargo run --profile sweep -p cambiumdb-sim -- search --secs 600 --random-baseline
cargo run --profile sweep -p cambiumdb-sim -- search --secs 600 --seed-baseline
# replay one genome and print its trace
cargo run -p cambiumdb-sim -- replay --genome crates/sim/corpus/0003.genome --trace
```

`search` writes to `target/search-corpus/` unless `--out` names another directory, and creates it if missing. `--profile`, `--faults` and `--zombie` are accepted only with `--seed-baseline`, and `replay --genome` rejects `--seed` and those three flags (the genome file holds its whole configuration).

`search` mutates the genomes kept so far (one or two fields redrawn), or one time in four draws a fresh one, runs it single-threaded, and keeps it if it reaches a transition pair (one owner transition right after another) no earlier run reached. A genome that violates an invariant is kept too, printed as `FAIL`, and makes `search` exit 1. It prints `<elapsed>s steps <runs> corpus <kept> pairs <distinct pairs>` every 10 s and at the end; both baselines print the same line (corpus 0). `--random-baseline` draws a fresh `Genome::random` each run from the search seed, so it explores the same genome space without the corpus or mutation; `--seed-baseline` runs seeds 0.. of `run`'s configuration (honouring `--profile`, `--faults` and `--zombie`). The time box is checked between runs, so it can overrun by one run. Given its search seed, the sequence of genomes is deterministic; only how far it gets depends on the time box. New files are numbered after the highest index already in the directory.

Drawn values stay within: 1-8 clients, 1-400 ops and 1-32 paths (twice the standard run's 4, 200 and 16), at most 0.1 for each fault rate, 0.02 for the pause rate and 0.004 for the crash rate. The bounds must make every run end. Each pause starts a replacement owner, and the replacement's recovery and the paused owner's traffic when it resumes are more steps in which to pause again; past a threshold the owners pile up and the run never settles, a liveness failure of the configuration rather than a bug in the owner. The first 1800 s search found such a genome at pause 0.037 (within the earlier bound of 0.04). Measured at the worst corner (every rate at its bound but `stall` 0, one client), 100 seeds per latency: at pause 0.04 between 23 and 87 runs never ended, at 0.03 none did but one took 47862 steps, and at 0.02 none took more than 7701. `corner_genomes_finish` in `tests/genome_test.rs` (ignored in debug; CI runs it in the `sweep` profile, so core's debug assertions are on) checks every latency, fault profile and zombie setting at the bounds.

A genome's run is capped at 50000 steps (the standard run's cap is 2000000). A run that hits the cap fails invariant 9, reported before any other end-of-run check. The cap also bounds time: a runaway's cost per step grows with its owner count, so one cut at 50000 steps takes about a second, while the one cut at 200000 took 9.4 hours.

The committed corpus is 15 genomes, a greedy minimal set that keeps all 81 pairs reached by a 1800 s search from search seed 1. Over the same 1800 s, unguided random genomes reached the same 81 pairs, taking 4321 runs where the search took 1336. Seeds of the standard configuration reached 75. The 6 pairs they missed all involve T26, which their fault profile cannot reach. Report: [`docs/design/measurements/2026-12-03-guided-search.md`](../../docs/design/measurements/2026-12-03-guided-search.md).

`tests/corpus_test.rs` replays every committed `corpus/*.genome` in the normal (debug) test run, so core's debug assertions are on, and fails, naming the file, on any invariant violation. A failing genome found by `search` is a bug to fix, not one to commit.

To refresh the committed corpus, never search into `crates/sim/corpus/` (it would append untrimmed genomes to a trimmed set). Search into a scratch directory (the default `target/search-corpus/`, emptied first, or `--out`), then trim: greedily take the genome that adds the most transition pairs not yet covered (ties to the lowest index) until every pair the search reached is covered, and replace `crates/sim/corpus/` with the chosen genomes, in their original order and renumbered from `0000`. The trim has no command; the report above describes the one done for the committed set.

`tests/mutation_test.rs` enables core's `mutation-testing` feature and checks that deliberately introduced bugs are caught.

Mutation testing of the core with cargo-mutants (config and exclusions in `.cargo/mutants.toml`): `RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 2` (`-p` is required; add `--file crates/core/src/keys.rs` to narrow). Each mutant runs core's tests, then the sim tests and the 500-seed sweep (`tests/mutants_sweep_test.rs`, four configurations); cargo stops at the first failing test binary, so the sweep only runs for mutants core's tests miss.
