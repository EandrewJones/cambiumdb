# cambiumdb-sim

Deterministic simulator for the log engine. It runs the real `cambiumdb-core` owner against a fault-injecting storage model with a seeded RNG (`ChaCha8Rng`) and a simulated clock. There are no threads, wall clock or hash-order iteration inside a run, so the same seed always gives the same trace. Faults include latency profiles, puts that land but report `Ambiguous`, `Transient` errors, owner crashes with restart, and (with `--zombie`) a second owner. After every step it checks the invariants listed in spec section 5.7.

Design: [`docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md`](../../docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md).

## Example

```sh
# sweep seeds 0..1000 on 4 worker threads (the default). The `sweep` profile is release speed
# with debug assertions on, so core's debug_assert!s are checked too.
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000
# the same with a zombie owner
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000 --zombie
# fault profile that also damages checkpoints, to exercise recovery fallback
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..1000 --faults checkpoint-damage
# replay one seed and print its trace
cargo run -p cambiumdb-sim -- replay --seed 42 --trace
```

Options: `--profile s3-standard|s3-express|seaweedfs-local` (default `s3-standard`), `--faults standard|checkpoint-damage` (default `standard`), and `--jobs N` (default 4). A failing seed is replayed exactly by `replay --seed S`.

## Coverage

`run` prints, after its summary, how often the owners reached each transition (T1-T26, named in `cambiumdb_core::coverage`), each slot-rule case and each ack outcome, summed over every owner of every seed (crashed, paused and closed ones included), and how many distinct transition pairs occurred. With at least 500 seeds it also exits 1 if an item the configuration can reach never occurred (`MISSING ...`); with fewer it prints `coverage gate skipped`. Items a configuration cannot reach are listed in `src/coverage.rs` with the reason, and show `unreachable: <reason>` in the table. CI runs the three sweeps below over seeds 0..1000.

The pause rate (0.03 per step, in `real::sim_config`) is set high enough that pauses during recovery and just before a fence reach T6, T21, T22 and T24 without `--zombie`; at 0.005 none of them occurred in 2000 seeds.

Counts for seeds 0..2000, `s3-standard` (2026-12-02):

| Item | standard | --zombie | --faults checkpoint-damage |
|---|---:|---:|---:|
| T1 | 97 | 812 | 97 |
| T2 | 7994 | 17482 | 7535 |
| T3 | 7902 | 17310 | 7270 |
| T4 | 22157 | 59672 | 13402 |
| T5 | 7665 | 16676 | 7259 |
| T6 | 12 | 46 | 12 |
| T7 | 7529 | 15985 | 7140 |
| T8 | 605 | 15622 | 542 |
| T9 | 8653 | 26153 | 7732 |
| T10 | 160331 | 260088 | 164671 |
| T11 | 2956 | 3461 | 2944 |
| T12 | 28560 | 52268 | 26867 |
| T13 | 249 | 263 | 204 |
| T14 | 2890 | 3390 | 2862 |
| T15 | 22398 | 29040 | 21678 |
| T16 | 239915 | 195041 | 233900 |
| T17 | 4574 | 13060 | 3975 |
| T18 | 1505 | 2459 | 1410 |
| T19 | 96 | 587 | 70 |
| T20 | 618 | 989 | 549 |
| T21 | 96 | 14195 | 77 |
| T22 | 96 | 14195 | 77 |
| T23 | 2764 | 10538 | 2303 |
| T24 | 3 | 14 | 3 |
| T25 | 5176 | 14814 | 4642 |
| T26 | 0 (unreachable) | 0 (unreachable) | 3556 |
| slot:Ours | 781 | 1338 | 704 |
| slot:Empty | 1505 | 2459 | 1410 |
| slot:Newer | 2764 | 10538 | 2303 |
| slot:OlderWhileFencing | 96 | 14195 | 77 |
| slot:OlderAfterFence | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:SameEpochOtherNonce | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:GetFailed | 96 | 587 | 70 |
| outcome:Committed | 127712 | 142100 | 126476 |
| outcome:Conflict | 290491 | 326214 | 288010 |
| outcome:NotCommitted | 15403 | 80218 | 13345 |
| outcome:Unknown | 7057 | 14049 | 6807 |
| distinct pairs | 70 | 75 | 76 |

Unreachable: `slot:SameEpochOtherNonce` and `slot:OlderAfterFence` everywhere (only a corrupt store produces them; each closes the owner `Corrupt`), and T26 without `--faults checkpoint-damage` (nothing else damages a checkpoint).

`tests/mutation_test.rs` enables core's `mutation-testing` feature and checks that deliberately introduced bugs are caught.
