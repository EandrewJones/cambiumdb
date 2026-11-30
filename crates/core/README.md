# cambiumdb-core

Sans-IO core of the CambiumDB log engine. It holds the data model (paths, ops, requirements, outcomes), segment and checkpoint encoding, the pure `Index` with `replay`, the storage vocabulary (`StorageRequest` / `StorageResponse`) and the `Owner` state machine that does group commit, epoch fencing, ambiguity resolution and checkpointing.

The core does no I/O, reads no clock and uses no `rand`: the owner takes inputs and a caller-supplied `now`, and returns outputs. It compiles for `wasm32-unknown-unknown`. The async driver is in `cambiumdb-engine`; the deterministic simulator is in `cambiumdb-sim`.

Design: [`docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md`](../../docs/superpowers/specs/2026-11-29-log-engine-slice-1-design.md).

## Example

Check a requirement against an index:

```rust
use cambiumdb_core::index::Index;
use cambiumdb_core::types::{Path, Requirement};

let index = Index::empty();
let path = Path::new("notes/a.txt").unwrap();
// A never-written path satisfies `Absent` and fails `Exists`.
assert!(index.check(&path, &Requirement::Absent).is_ok());
assert!(index.check(&path, &Requirement::Exists).is_err());
```

To drive an `Owner` yourself, call `Owner::new(config, namespace, instance, now)`, feed `Input::Submit`, `Input::Tick` and `Input::Storage` to `handle`, and drain `Output` values with `poll`. `crates/core/tests/owner_commit_test.rs` shows complete examples.

## Features

- `mutation-testing`: deliberate bugs used by the simulator's mutation tests. Off by default.
- `test-support`: test-only constructors such as `Owner::new_serving`.
