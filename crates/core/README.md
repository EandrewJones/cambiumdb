# cambiumdb-core

Sans-IO core of the CambiumDB log engine. It holds the data model (paths, ops, requirements, outcomes), segment and checkpoint encoding, the pure `Index` with `replay`, the storage vocabulary (`StorageRequest` / `StorageResponse`), the `Owner` state machine that does group commit, epoch fencing and ambiguity resolution, and the `Compactor` that follows the log, writes verified checkpoints and their summaries, thins old checkpoints and, with log retention on, garbage-collects history below a summary-witnessed floor after writing a trim marker (`retention`; see [docs/operations.md](../../docs/operations.md#log-retention)), and the `reader` that classifies a failed read as `Trimmed`, `Busy` or `Corrupt` by those markers. Keys are built and parsed in `keys` (`epoch/`, `log/`, `blob/`, `ckpt/`, `sum/`, `trim/`).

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

To drive an `Owner` yourself, call `Owner::new(config, namespace, instance, retention, now)` (`Retention::NoCompactor` when nothing beside it deletes), feed `Input::Submit`, `Input::Tick` and `Input::Storage` to `handle`, and drain `Output` values with `poll`. `crates/core/tests/owner_commit_test.rs` shows complete examples.

## Features

- `coverage`: the owner counts the transitions, slot-rule cases and ack outcomes it reaches, and transition pairs (`Owner::coverage()`, module `coverage`). Off by default; off, recording compiles to nothing.
- `mutation-testing`: deliberate bugs used by the simulator's mutation tests. Off by default.
- `test-support`: test-only constructors such as `Owner::new_serving`.

## Owner transitions

The names counted by the `coverage` feature (the slice 1 walkthrough's, plus T26). Where each is recorded, and the calls made where the table is loose, are in the `coverage` module docs.

- T1, ClaimEpoch -> ClaimEpoch: epoch put -> AlreadyExists; relist and claim the next
- T2, ClaimEpoch -> LoadCheckpoint: epoch put -> Created, or Ambiguous and a Get shows our instance
- T3, LoadCheckpoint -> ProbeTail: a checkpoint loaded and verified, or none listed
- T4, ProbeTail -> ProbeTail: a tail segment replayed (epoch <= ours, CRC and hash link ok)
- T5, ProbeTail -> WriteFence: Get of the next slot -> None: end of log; put the fence
- T6, ProbeTail -> Closed: replayed segment has a higher epoch (Fenced), or CRC/hash link fails (Corrupt)
- T7, WriteFence -> Idle: fence put -> Created (or slot rule finds ours)
- T8, WriteFence -> ResolvingSlot: fence put -> AlreadyExists / Ambiguous / Transient
- T9, Idle -> Batching: first submit
- T10, Batching -> Batching: further submit
- T11, Batching -> WritingBlobs: batch closes with content over the inline limit
- T12, Batching -> SegmentInFlight: batch closes, no large content; segment put
- T13, WritingBlobs -> WritingBlobs: blob put -> Transient / Ambiguous; re-put
- T14, WritingBlobs -> SegmentInFlight: every blob stored; segment put
- T15, SegmentInFlight -> Batching: segment put -> Created, ops waiting
- T16, SegmentInFlight -> SegmentInFlight: submit while a segment is in flight
- T17, SegmentInFlight -> ResolvingSlot: segment put -> AlreadyExists / Ambiguous / Transient
- T18, ResolvingSlot -> SegmentInFlight: slot Get -> None; re-put identical bytes
- T19, ResolvingSlot -> ResolvingSlot: the slot Get itself fails; retry
- T20, ResolvingSlot -> Batching or Idle: slot Get -> our writer token; ack as committed
- T21, ResolvingSlot -> AbsorbZombie: slot Get -> older epoch while writing our fence
- T22, AbsorbZombie -> WriteFence: older segment replayed; retry fence one slot later
- T23, ResolvingSlot -> Closed: newer epoch (Fenced); our epoch other nonce, or older epoch while serving (Corrupt)
- T24, any -> Closed: a Permanent storage error (StoragePermanent), or any other close that is neither T6 nor T23
- T25, SegmentInFlight -> Idle: segment put -> Created, nothing waiting
- T26, LoadCheckpoint -> LoadCheckpoint or ProbeTail: a listed checkpoint is bad (missing, CRC, decode); fall back to an older one or an empty index (`Notice::CheckpointSkipped`)
