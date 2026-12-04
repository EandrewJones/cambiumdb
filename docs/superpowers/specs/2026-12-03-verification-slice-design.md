# Verification slice (issue #7)

Date: 2026-12-03. Issue: #7, including its decisions comment. Builds on the log engine slice 1 spec (`2026-11-29-log-engine-slice-1-design.md`) and the slice 1 hardening spec (`2026-11-30-slice-1-hardening-design.md`).

## Why

The simulator samples random scenarios, and we don't know which parts of the owner state machine it reaches. The planted mutations prove it catches the bugs we thought of, not the ones we didn't. Failover (leases) will make the protocol harder to reason about, so the verification harness comes first. The simulator is also the subject of the next blog post; the user will build the in-browser version in their website repo, so the simulator library must keep compiling to `wasm32-unknown-unknown`.

## Goals, in build order

Order 2 → 1 → 3 → 4 → 5 from the issue, preceded by a wasm32 build guard.

### 0. wasm32 guard

CI builds `cambiumdb-core` and the `cambiumdb-sim` library for `wasm32-unknown-unknown`. Both build today; this keeps them building. Nothing below may add a dependency to the sim library that breaks this. The sim binary (`main.rs`, threads, files) may use std freely.

### 2. Transition coverage

- The core gains a `coverage` module: `Transition` (T1–T26), `SlotCase` (the slot rule's cases) and `OutcomeKind`, plus a `Coverage` value holding per-item counts and **transition-pair** counts (previous transition → this one, per owner).
- **T1–T25** are the walkthrough's names (state machine chapter of the slice 1 walkthrough artifact; triggers are copied into the module docs). The hardening changed two things, recorded here:
  - **T26 (new): LoadCheckpoint → LoadCheckpoint or ProbeTail.** A listed checkpoint is bad (missing, CRC or decode failure) and recovery falls back to an older one or to an empty index, emitting `Notice::CheckpointSkipped`.
  - **T24** no longer covers a bad checkpoint CRC. It is a `Permanent` storage error in any phase, plus any other close that is neither T6 nor T23 (for example a checkpoint from our own or a newer epoch). A checkpoint whose `last_seq` disagrees with the tail surfaces as a seq gap during tail replay, so it counts as T6.
- Counting is behind a core feature `coverage`. With it off, recording compiles to nothing. Core stays sans-IO and wasm32-safe either way.
- `Owner::coverage() -> &Coverage`. `Coverage` implements `Hash` and `PartialEq` as no-ops, so it never splits model-checker states (goal 4).
- The simulator enables the feature, sums `Coverage` over every owner in a run (live, crashed and paused ones), and `run` sums over the sweep, prints a table (each transition, slot case and outcome kind, with counts), and **exits 1 when an expected item has a count of 0**.
- Which items are expected depends on the run's options (`--zombie`, `--faults`). The table of items that a given configuration cannot reach lives in the simulator, each with its reason. An item is listed as unreachable only after trying to reach it; if a fault rate or workload knob can reach it, prefer that.

### 1. Property tests

`proptest` in `cambiumdb-core`'s tests:
- segment and checkpoint encode/decode round trips;
- decode never panics on arbitrary bytes, nor on mutated valid encodings;
- `replay` agrees with a naive model (a `BTreeMap` of path → (version, live, content)) over random op sequences;
- requirement evaluation (`Absent`, `Exists`, `VersionIs`) agrees with the three-state table in the slice 1 spec;
- the conformance checker agrees with a small reference checker on random traces.

Budget: all property tests together under 60 s in the normal test run (debug build, CI's 4 threads).

### 3. Mutation testing

- `cargo-mutants` over `cambiumdb-core`. Its test command is the core's tests plus a short simulator sweep (about 500 seeds, both fault profiles, with and without a zombie) run as a test.
- Config committed in `.cargo/mutants.toml`, which is also the exclusions file: each excluded (equivalent) mutant has a comment giving the reason.
- CI, per the issue's decision comment:
  - each PR runs `cargo mutants --in-diff` against the PR's diff;
  - a weekly scheduled workflow runs the full sweep over `cambiumdb-core`;
  - both use at most 4 jobs;
  - a surviving mutant fails the job unless it is excluded with a reason.
- A first full run's report is committed (`docs/design/measurements/`), with kill rate. Every survivor in `owner/` and `encoding` either gets a test or is excluded with a reason.

### 4. Bounded model checking

- Stateright, in a new workspace crate `crates/check` (not part of the wasm build).
- It drives the **real** `Owner` as the actor. This needs `Owner: Clone + Hash + Eq` (derives through the core types; `Coverage` ignored as above).
- Model: 2–3 owners, up to 4 log slots, create-only storage whose puts may return `Created`, `AlreadyExists`, `Ambiguous` (landed or not) or `Transient`, owner crashes with restart, and a small bounded set of client ops (including a resubmitted op_id). Time is abstract: a tick delivers the owner's next `WakeAt`.
- Safety properties, checked on every state:
  - every acked `Committed { seq }` op appears exactly once in the log, at that seq;
  - no two owners ack different ops at the same seq;
  - epochs never decrease along the log;
  - a fenced owner never acks `Committed` after it learns it is fenced;
  - exactly-once across resubmits: one op_id never commits twice and every ack for it agrees.
- Exhaustive at the chosen bounds, run as a test, fast enough for CI (target under 5 minutes on 4 cores). State counts are recorded in the crate README.
- Liveness is out of scope (the fence chase is known).

### 5. Coverage-guided seed search

- A `Genome` (seed, fault rates, op mix and counts, timings, crash and pause rates, zombie on or off) maps to a `SimConfig`.
- `cambiumdb-sim search --secs N` keeps genomes that reach new transition pairs (from goal 2) and mutates them. Time-boxed; deterministic given its own seed apart from the time box.
- The corpus is committed (`crates/sim/corpus/`, one small text file per genome) and replayed by a test in the normal run; every corpus entry must pass the invariants.
- A committed report compares the search's transition-pair coverage with random seeds for the same budget.

## Constraints

- CPU budget: 4 cores (`--jobs 4`, mutants `-j` sized to fit).
- Core stays sans-IO, deterministic and wasm32-buildable. The sim library stays wasm32-buildable.
- Every failure is reproducible from a seed or a corpus entry.
- The repo is public: no AWS account details, credentials or bucket names in anything committed.
- No production users: changing the core's types (derives, new fields) needs no compatibility care.

## Non-goals

- Antithesis itself; liveness proofs; TLA+.
- Simulating the async driver or tokio (madsim/turmoil is a possible follow-up).
- The browser build of the simulator (the user's website repo).

## Done when

- Property tests are in CI and green, under budget.
- Every sweep prints a coverage table; every reachable item is hit; unreachable ones are documented with reasons.
- A mutation report is committed, with no unexplained survivors in `owner/` or `encoding`; PR and weekly mutation jobs exist.
- Model checking is exhaustive at the chosen bounds, all safety properties pass, and state counts are recorded.
- The guided search has run for a fixed budget, its corpus is replayed in CI, and its pair coverage is reported against random seeds.
- CI builds core and the sim library for wasm32.

## Calls made without asking (user said to just build it)

- T26 added for checkpoint fallback, and T24 narrowed, rather than renumbering.
- Coverage behind a core feature, with no-op `Hash`/`Eq` on `Coverage`.
- Expected-coverage sets depend on sweep options; unreachable items live in the simulator with reasons.
- Stateright in its own crate, `crates/check`.
- Corpus as plain text files under `crates/sim/corpus/`.
- The model checker targets under 5 minutes in CI; bounds are chosen to fit.
- The genome has no op-mix or timing knobs (§5): the op mix stays fixed in `workload.rs`, `large_content_rate` was dropped, and timing is only the latency profile.
