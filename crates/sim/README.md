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

`tests/mutation_test.rs` enables core's `mutation-testing` feature and checks that deliberately introduced bugs are caught.
