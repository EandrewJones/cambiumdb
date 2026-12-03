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

Counts for seeds 0..10000, `s3-standard` (2026-12-02; 17 s, 28 s and 21 s wall on 4 jobs):

| Item | standard | --zombie | --faults checkpoint-damage |
|---|---:|---:|---:|
| T1 | 588 | 3756 | 537 |
| T2 | 39621 | 84050 | 38452 |
| T3 | 39208 | 83211 | 37178 |
| T4 | 110189 | 280231 | 72495 |
| T5 | 37954 | 80271 | 36976 |
| T6 | 49 | 229 | 49 |
| T7 | 37317 | 76825 | 36351 |
| T8 | 2879 | 76790 | 2748 |
| T9 | 42376 | 124481 | 40033 |
| T10 | 811281 | 1282666 | 817604 |
| T11 | 14858 | 17409 | 14848 |
| T12 | 141034 | 252621 | 136952 |
| T13 | 1078 | 1273 | 1098 |
| T14 | 14503 | 17108 | 14477 |
| T15 | 111421 | 143113 | 109691 |
| T16 | 1193374 | 977144 | 1180486 |
| T17 | 22032 | 61754 | 20683 |
| T18 | 7372 | 11800 | 7099 |
| T19 | 491 | 2848 | 475 |
| T20 | 2878 | 4495 | 2793 |
| T21 | 433 | 70137 | 385 |
| T22 | 433 | 70137 | 385 |
| T23 | 13273 | 49907 | 12213 |
| T24 | 13 | 68 | 10 |
| T25 | 25370 | 70873 | 23991 |
| T26 | 0 (unreachable) | 0 (unreachable) | 18996 |
| slot:Ours | 3656 | 6006 | 3568 |
| slot:Empty | 7372 | 11800 | 7099 |
| slot:Newer | 13273 | 49907 | 12213 |
| slot:OlderWhileFencing | 433 | 70137 | 385 |
| slot:OlderAfterFence | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:SameEpochOtherNonce | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:GetFailed | 491 | 2848 | 475 |
| outcome:Committed | 638336 | 705605 | 635535 |
| outcome:Conflict | 1447962 | 1613074 | 1442085 |
| outcome:NotCommitted | 74522 | 395661 | 70061 |
| outcome:Unknown | 24554 | 56923 | 22962 |
| distinct pairs | 74 | 75 | 80 |

Unreachable: `slot:SameEpochOtherNonce` and `slot:OlderAfterFence` everywhere (only a corrupt store produces them; each closes the owner `Corrupt`), and T26 without `--faults checkpoint-damage` (nothing else damages a checkpoint).

`tests/mutation_test.rs` enables core's `mutation-testing` feature and checks that deliberately introduced bugs are caught.

Mutation testing of the core with cargo-mutants (config and exclusions in `.cargo/mutants.toml`): `RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 2` (`-p` is required; add `--file crates/core/src/keys.rs` to narrow). Each mutant runs core's tests, then the sim tests and the 500-seed sweep (`tests/mutants_sweep_test.rs`, four configurations); cargo stops at the first failing test binary, so the sweep only runs for mutants core's tests miss.
