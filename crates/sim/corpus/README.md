# Search corpus

Genomes kept by `cambiumdb-sim search` (see `../README.md`, "Coverage-guided search"): each `NNNN.genome` reached a transition pair no earlier run of its search had. `tests/corpus_test.rs` replays every one in the normal test run, and each must pass the invariants. Replay one with `cargo run -p cambiumdb-sim -- replay --genome crates/sim/corpus/NNNN.genome --trace`. The committed set is trimmed: a greedy minimal subset of one search's kept genomes that still reaches every pair the whole set reached, renumbered from 0000.
