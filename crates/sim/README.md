# cambiumdb-sim

Deterministic simulator for the log engine. It runs the real `cambiumdb-core` owner against a fault-injecting storage model with a seeded RNG (`ChaCha8Rng`) and a simulated clock. There are no threads, wall clock or hash-order iteration inside a run, so the same seed always gives the same trace. Faults include latency profiles, puts that land but report `Ambiguous`, `Transient` errors, owner crashes with restart, and (with `--zombie`) a second owner. Beside the owners run the real compactors, which write every checkpoint (see "Compactors" below). After every step it checks the invariants listed in spec section 5.7.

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

`run` prints, after its summary, how often the owners reached each transition (T1-T27, named in `cambiumdb_core::coverage`), each slot-rule case and each ack outcome, summed over every owner of every seed (crashed, paused and closed ones included), then how often the compactors reached theirs (C1-C11, summed the same way), and how many distinct transition pairs occurred. With at least 10000 seeds (`GATE_MIN_SEEDS`, sized so the rarest expected items, T24 and T27, average at least 7 per sweep in every configuration) it also exits 1 if an item the configuration can reach never occurred (`MISSING ...`); with fewer it prints `coverage gate skipped`. Items a configuration cannot reach are listed in `src/coverage.rs` with the reason, and show `unreachable: <reason>` in the table. CI runs the three sweeps above over seeds 0..10000.

The pause rate (0.03 per step, in `real::sim_config`) is set high enough that pauses during recovery and just before a fence reach T6, T21, T22 and T24 without `--zombie`; at 0.005 none of them occurred in 2000 seeds.

Counts for seeds 0..10000, `s3-standard` (2026-12-04, with compactors writing the checkpoints and the owner's fence witness; 31 s, 46 s and 33 s wall on 2 jobs, release speed):

| Item | standard | --zombie | --faults checkpoint-damage |
|---|---:|---:|---:|
| T1 | 519 | 3267 | 537 |
| T2 | 37904 | 78871 | 38030 |
| T3 | 37504 | 78012 | 36738 |
| T4 | 69925 | 190168 | 81550 |
| T5 | 36517 | 75675 | 36613 |
| T6 | 30 | 200 | 42 |
| T7 | 35585 | 72164 | 35684 |
| T8 | 2692 | 65707 | 2781 |
| T9 | 38721 | 110840 | 38870 |
| T10 | 886485 | 1336252 | 898630 |
| T11 | 14364 | 16961 | 14514 |
| T12 | 129436 | 219851 | 128479 |
| T13 | 1051 | 1225 | 1057 |
| T14 | 14054 | 16615 | 14169 |
| T15 | 103139 | 123899 | 102234 |
| T16 | 1095035 | 926714 | 1085415 |
| T17 | 19931 | 56004 | 19822 |
| T18 | 6704 | 10381 | 6649 |
| T19 | 440 | 2474 | 499 |
| T20 | 2623 | 3834 | 2578 |
| T21 | 410 | 59538 | 404 |
| T22 | 410 | 59538 | 404 |
| T23 | 12011 | 45876 | 12030 |
| T24 | 19 | 109 | 29 |
| T25 | 23386 | 61564 | 23457 |
| T26 | 12 | 66 | 18092 |
| T27 | 19 | 64 | 26 |
| slot:Ours | 3351 | 5320 | 3374 |
| slot:Empty | 6704 | 10381 | 6649 |
| slot:Newer | 12011 | 45876 | 12030 |
| slot:OlderWhileFencing | 410 | 59538 | 404 |
| slot:OlderAfterFence | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:SameEpochOtherNonce | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:GetFailed | 440 | 2474 | 499 |
| outcome:Committed | 625635 | 651396 | 625251 |
| outcome:Conflict | 1418403 | 1487035 | 1418329 |
| outcome:NotCommitted | 68483 | 434051 | 68714 |
| outcome:Unknown | 31360 | 57317 | 28993 |
| outcome:Expired | 32320 | 146866 | 33056 |
| C1 | 44194 | 118888 | 75794 |
| C2 | 18402 | 61245 | 26623 |
| C3 | 25740 | 56467 | 49030 |
| C4 | 0 (unreachable) | 0 (unreachable) | 9585 |
| C5 | 18323 | 66018 | 26493 |
| C6 | 30925 | 69333 | 62982 |
| C7 | 30418 | 63660 | 36087 |
| C8 | 13 | 4982 | 34 |
| C9 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| C10 | 1194 | 4251 | 807 |
| C11 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| pairs: | 82 | 83 | 85 |
| distinct pairs | 82 | 83 | 85 |

Unreachable: `slot:SameEpochOtherNonce` and `slot:OlderAfterFence` everywhere (only a corrupt store produces them; each closes the owner `Corrupt`); `C9` everywhere (the log is one hash chain and notices carry the bytes that landed, so only a damaged segment or notice reaches it); `C11` everywhere (the model injects no `Permanent`); `C4` without checkpoint damage (a load Gets the newest listed checkpoint, which thinning keeps). T26 is reached everywhere: `--faults checkpoint-damage` damages checkpoints, and a recovery that lists a checkpoint the compactor then thins finds it missing (12 times in 10000 standard seeds, 66 with `--zombie`). T27 is reached everywhere without log retention: a compactor checkpoints and summarises a recovering owner's own fence before its witness List runs (with a pause, or a second owner), the witness cannot tell that from a GC floor, and the restart loads the checkpoint of its own fence. `outcome:Expired` is reached everywhere: the simulator gives each owner a wall clock and each client a clock (both skewed by up to 2 s), the standard owner keeps op ids for 20 s, and a resubmit or a resumed owner's traffic after a long stall or pause finds its id's outcome pruned.

T24 and T27, the rarest owner items, are reached 19, 109 and 29 times and 19, 64 and 26 times (T24 before the witness: 17, 65 and 9; before compactors: 8, 58 and 8); C8, the rarest compactor item, 13, 4982 and 34 times (two compactors race with `--zombie`; otherwise a crashed compactor's checkpoint lands under its replacement). The gate size stands.

## Clocks and expiry

Every owner reads a wall clock and every client stamps its op ids with its own clock: simulated time plus a fixed offset in `-2 s..=2 s` drawn from the seed (`faults::skew_ms`, `FaultRates::clock_skew_ms`, so it draws nothing from the run's random stream). Before each `Submit` and `Tick` the scheduler sends the owner `Input::WallClock`. The standard owner keeps op ids for 20 s (`op_retention_ms`), `max_outcomes` is 200 and `window_us` is pinned at 10 ms. Invariant 11 (checked as each ack happens): an `Expired` ack is sent only when the op id's time is below the acking owner's frozen cutoff. The checker's model also tracks the cutoff: a header whose cutoff is below the segment before it, or a logged op whose id time is below the cutoff in force before its segment, is invariant 2 (this is what catches the `ExpiryCutoffNotMonotone` and `ExpiryIgnoredOnAdmit` mutations).

A run that starts more than 400 owner slots, or queues more than 200,000 events, is a runaway and fails invariant 9 at once (`MAX_OWNER_SLOTS`, `MAX_QUEUED_EVENTS`), so a feedback loop of owners or timers cannot use memory until the process dies. A resumed owner's "fresh" ops are stamped with their client's clock when sent, like any op, so they are neither expired nor from the future and force a write.

## Compactors

Owners no longer checkpoint: core's `Compactor` does (issue #9, PR 2), and the simulator runs it as an actor beside the owners (`scheduler::CompactorSetup`). A standard run has one compactor; `--zombie` runs two on the one namespace, racing as the two owners do.

- **Pool.** One worker. `WantGrant` requests queue FIFO, and a compactor re-queues behind the others after each grant, so compactors are served round robin. After each `Released`, the least recently granted compactors with a resident index get `Evict` until the resident total is within the pool's memory budget: 16 KiB in the sim (`real::SIM_COMPACTOR_MEMORY_BYTES`), so a run's index stays resident early on (grants after the first are `C3`) and is evicted after each grant later (`C2`). A budget of 0 is pure transient: the compactor that released is always evicted, even with an empty index that estimates 0 bytes.
- **Notices.** Each owner's `Output::Committed` goes, with its bytes, to every live compactor 0.1-1.1 ms later, or is lost at the `notice_loss` fault rate (2% in every profile, `real::NOTICE_LOSS`; a genome always uses it). The compactors' fallback poll is 2 s (`real::SIM_FALLBACK_POLL_US`; the default is 5 min), so lost notices are recovered within a run (`C10`).
- **Crashes.** After each compactor step, at the run's crash rate, a live compactor crashes (its requests in flight still take effect, the pool forgets it) and a replacement starts in a new slot. Owner crash and pause draws happen only after owner and client steps, so compactor activity does not change how often owners crash or pause.
- **Config.** `real::compactor_config(profile)`: the profile's checkpoint policy (4 to 8 segments standard, 1 to 2 with checkpoint damage, keep 2), the 2 s poll, defaults otherwise.
- **When a run ends.** The main stage (and then the final one) ends when the run is quiet: nothing in flight, no owner input or timer queued, the pool idle, and every live compactor idle and aware of the whole log (`Compactor::known_tail`). Only the compactors' poll timers are left then; they would fire for ever. `SimConfig::idle_tail_us` keeps a run idle for that long first (the request budget's 60 s).

The checks on compactors (invariant 5 and its family, all reported as 5):

- Every compactor's `CheckpointSkipped` is judged like an owner's: `Damaged` needs a checkpoint the fault model damaged; `Missing` needs a `Delete` of that key that started before the Get that found nothing ended (another compactor's thinning, or a crashed one's delete still in flight). A compactor is never the final owner, so the final owner's exact-skips rule does not apply to it.
- `checkpoint_matches_log`: every checkpoint that landed intact equals core's `replay` of the log up to its segment, exactly; every summary that landed names a checkpoint that landed at its segment, carries the sha256 of that checkpoint's bytes and its `last_seq`, and pins exactly the replay's live-inline segments and epoch starts there. Thinned objects are read from `history`. The `SummaryBeforeReadBack` mutation (a summary for a checkpoint the fault model damaged on landing) breaks it.
- The compactor's step 3: in each compactor's own `ckpt/` and `sum/` requests, by start time, a checkpoint put follows a `List ckpt/` that showed nothing at or above it (with only earlier attempts of the same put between). The `CompactorSkipsListBeforeCheckpoint` mutation breaks it.
- Every compactor's resident index (crashed ones' as they died) equals the model at its segment, like every owner's.
- A compactor that closes fails the run (2, or 10 for `StoragePermanent`).

`replay --trace` names who issued each request (`owner N` or `compactor N`) and prints the compactors' notices; `run` prints a `compactors:` line (crashes, lost notices, checkpoint skips, reloads).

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

The committed corpus is 15 genomes, a greedy minimal set that keeps all 81 pairs reached by a 1800 s search from search seed 1. Over the same 1800 s, unguided random genomes reached the same 81 pairs, taking 4321 runs where the search took 1336. Seeds of the standard configuration reached 75. The 6 pairs they missed all involve T26, which the standard fault profile could not reach at the time (since checkpoint thinning it can, rarely). Report: [`docs/design/measurements/2026-12-03-guided-search.md`](../../docs/design/measurements/2026-12-03-guided-search.md).

`tests/corpus_test.rs` replays every committed `corpus/*.genome` in the normal (debug) test run, so core's debug assertions are on, and fails, naming the file, on any invariant violation. A failing genome found by `search` is a bug to fix, not one to commit.

To refresh the committed corpus, never search into `crates/sim/corpus/` (it would append untrimmed genomes to a trimmed set). Search into a scratch directory (the default `target/search-corpus/`, emptied first, or `--out`), then trim: greedily take the genome that adds the most transition pairs not yet covered (ties to the lowest index) until every pair the search reached is covered, and replace `crates/sim/corpus/` with the chosen genomes, in their original order and renumbered from `0000`. The trim has no command; the report above describes the one done for the committed set.

Invariant 13a (id 13): checkpoint thinning never deletes the newest checkpoint. A delete that may have taken effect needs a put of a higher landed checkpoint before it, and the newest checkpoint that ever landed is still stored at the end. The `ThinningDeletesNewest` mutation breaks it. Thinning, now the compactor's, is on in every profile (the sim's policies keep the default 2), so runs issue `Delete` requests for `ckpt/` and `sum/`; invariants 2 and 5 read thinned checkpoints from the storage model's `history` and tolerate an owner or compactor that finds a listed checkpoint deleted (T26 without damage).

`tests/mutation_test.rs` enables core's `mutation-testing` feature and checks that deliberately introduced bugs are caught.

Mutation testing of the core with cargo-mutants (config and exclusions in `.cargo/mutants.toml`): `RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 2` (`-p` is required; add `--file crates/core/src/keys.rs` to narrow). Each mutant runs core's tests, then the sim tests and the 500-seed sweep (`tests/mutants_sweep_test.rs`, four configurations); cargo stops at the first failing test binary, so the sweep only runs for mutants core's tests miss.
