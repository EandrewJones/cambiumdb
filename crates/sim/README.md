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
# log retention on: compactors delete history below a floor
cargo run --profile sweep -p cambiumdb-sim -- run --seeds 0..10000 --faults trim
# replay one seed and print its trace
cargo run -p cambiumdb-sim -- replay --seed 42 --trace
```

Options: `--profile s3-standard|s3-express|seaweedfs-local` (default `s3-standard`), `--faults standard|checkpoint-damage|trim` (default `standard`), and `--jobs N` (default 4). A failing seed is replayed exactly by `replay --seed S`.

## Coverage

`run` prints, after its summary, how often the owners reached each transition (T1-T30, named in `cambiumdb_core::coverage`), each slot-rule case and each ack outcome, summed over every owner of every seed (crashed, paused and closed ones included), then how often the compactors reached theirs (C1-C14, summed the same way), and how many distinct transition pairs occurred. With at least 10000 seeds (`GATE_MIN_SEEDS`, sized so the rarest expected item averages at least 7 per sweep in every configuration; since the successor check the rarest is T26 in the standard configuration, 8 in seeds 0..10000, then C8 9 and T24 10) it also exits 1 if an item the configuration can reach never occurred (`MISSING ...`); with fewer it prints `coverage gate skipped`. Items a configuration cannot reach are listed in `src/coverage.rs` with the reason, and show `unreachable: <reason>` in the table. CI runs the four sweeps above, and `--faults trim --zombie`, over seeds 0..10000.

The pause rate (0.03 per step, in `real::sim_config`) is set high enough that pauses during recovery and just before a fence reach T6, T21, T22 and T24 without `--zombie`; at 0.005 none of them occurred in 2000 seeds.

Counts for seeds 0..10000, `s3-standard` (2026-12-26, after the successor check, #15, with the default `epoch_check_every` of 4; 84 s, 95 s, 89 s, 115 s, 117 s wall on 4 jobs, `sweep` profile). The check closes most stale owners (T30) before they race a newer owner's fence, so the race items fell (T21 and T22 from 57958 to 5287 with `--zombie`, T23 from 55612 to 10220). Reader and damage items count only under `--faults trim`.

| Item | standard | --zombie | --faults checkpoint-damage | --faults trim | --faults trim --zombie |
|---|---:|---:|---:|---:|---:|
| T1 | 423 | 2226 | 436 | 389 | 2071 |
| T2 | 34921 | 46187 | 34712 | 34333 | 40141 |
| T3 | 34586 | 45615 | 33532 | 33397 | 38791 |
| T4 | 60155 | 80954 | 61820 | 21079 | 44617 |
| T5 | 33715 | 44046 | 33545 | 33084 | 38077 |
| T6 | 30 | 31 | 17 | 316 | 311 |
| T7 | 32898 | 42457 | 32772 | 31239 | 35297 |
| T8 | 2192 | 8264 | 2295 | 2165 | 6462 |
| T9 | 32275 | 42831 | 32148 | 31898 | 32176 |
| T10 | 909141 | 1462261 | 910792 | 924098 | 1441660 |
| T11 | 14236 | 14434 | 14177 | 14131 | 13967 |
| T12 | 118206 | 95217 | 117351 | 116380 | 81536 |
| T13 | 1006 | 1093 | 1061 | 1065 | 950 |
| T14 | 13806 | 12584 | 13748 | 13670 | 12186 |
| T15 | 98352 | 72974 | 97545 | 96803 | 69586 |
| T16 | 1060393 | 631041 | 1057434 | 1047441 | 616265 |
| T17 | 16158 | 16034 | 16406 | 15957 | 10632 |
| T18 | 6127 | 5728 | 6463 | 6223 | 4988 |
| T19 | 359 | 502 | 362 | 367 | 375 |
| T20 | 2482 | 1925 | 2530 | 2484 | 1775 |
| T21 | 155 | 5287 | 144 | 87 | 3981 |
| T22 | 155 | 5287 | 144 | 87 | 3981 |
| T23 | 8760 | 10220 | 8723 | 8520 | 5356 |
| T24 | 10 | 22 | 11 | 1180 | 1540 |
| T25 | 20064 | 21223 | 20018 | 19840 | 15502 |
| T26 | 8 | 15 | 15721 | 1658 | 1902 |
| T27 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 1073 | 1451 |
| T28 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| T29 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| T30 | 603 | 9526 | 615 | 565 | 9207 |
| slot:Ours | 3169 | 2828 | 3243 | 3163 | 2570 |
| slot:Empty | 6127 | 5728 | 6463 | 6223 | 4988 |
| slot:Newer | 8760 | 10220 | 8723 | 8520 | 5356 |
| slot:OlderWhileFencing | 155 | 5287 | 144 | 87 | 3981 |
| slot:OlderAfterFence | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:SameEpochOtherNonce | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| slot:GetFailed | 359 | 502 | 362 | 367 | 375 |
| outcome:Committed | 622106 | 612765 | 621549 | 621595 | 605189 |
| outcome:Conflict | 1410074 | 1392926 | 1408971 | 1408930 | 1374604 |
| outcome:NotCommitted | 55619 | 224550 | 55292 | 54558 | 200459 |
| outcome:Unknown | 29403 | 44131 | 34171 | 36502 | 42332 |
| outcome:Expired | 22984 | 52823 | 24259 | 22318 | 37584 |
| C1 | 41620 | 72081 | 71747 | 89210 | 108717 |
| C2 | 17926 | 44754 | 26359 | 59100 | 74928 |
| C3 | 23639 | 26733 | 45265 | 29283 | 32260 |
| C4 | 0 (unreachable) | 0 (unreachable) | 9116 | 0 (unreachable) | 0 (unreachable) |
| C5 | 17855 | 46629 | 26228 | 63670 | 82117 |
| C6 | 28551 | 34065 | 58996 | 56178 | 56311 |
| C7 | 28135 | 31741 | 33829 | 50604 | 48225 |
| C8 | 9 | 1987 | 29 | 4846 | 7503 |
| C9 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| C10 | 1086 | 2168 | 861 | 1239 | 1249 |
| C11 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| C12 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 50604 | 48225 |
| C13 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 40882 | 40101 |
| C14 | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 7936 | 6673 |
| reader:Retried | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 227 | 158 |
| reader:Trimmed | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 7859 | 7525 |
| reader:Busy | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) |
| reader:Corrupt | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 5070 | 6452 |
| damage:Reader | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 5070 | 6452 |
| damage:Open | 0 (unreachable) | 0 (unreachable) | 0 (unreachable) | 1454 | 1798 |
| distinct pairs | 83 | 86 | 86 | 95 | 94 |

Unreachable: `slot:SameEpochOtherNonce` and `slot:OlderAfterFence` everywhere (only a corrupt store produces them; each closes the owner `Corrupt`); `C9` without log retention (the log is one hash chain and notices carry the bytes that landed, so only a damaged segment or notice reaches it) and, too rare to gate, with it (a lagging compactor finds a notified slot that the other compactor's GC deleted before it read it, and reloads: once in 10000 trim seeds before the successor check, 0 times since); `C11` everywhere (the model injects no `Permanent`); `C4` without checkpoint damage (a load Gets the newest listed checkpoint, which neither thinning nor garbage collection deletes); `C12` to `C14` without log retention (only `--faults trim` turns it on); `T28` everywhere, too rare to gate (the failure witness: an owner replaying another stale owner's junk fence in a GC hole, which no sweep reaches in 10000 seeds; `corpus/0015.genome` reaches it, and `corpus_test` and the `BreakClosesCorrupt` mutation test run it); `T27` and `T29` without log retention (a restart needs a history marker above its suspect, and only GC writes them); with it, `T29` and `reader:Busy` are too rare to gate (0 in 10000 seeds each, and no corpus genome; `trim_test::scripted_restart_reaches_t29` reaches T29 deterministically by planting a larger marker mid-recovery, and core's `prop_reader_test` covers `Busy`); the reader and damage items without `--faults trim` (only it runs readers and the damage phase). T26 is reached everywhere: `--faults checkpoint-damage` damages checkpoints, and a recovery that lists a checkpoint the compactor then thins finds it missing. T27 is reached only with `--faults trim`, when a stale owner's fence lands in a hole GC made (revision 2's benign restart on a compactor's checkpoint of the owner's own fence cannot happen with markers). `outcome:Expired` is reached everywhere: the simulator gives each owner a wall clock and each client a clock (both skewed by up to 2 s), the standard owner keeps op ids for 20 s, and a resubmit or a resumed owner's traffic after a long stall or pause finds its id's outcome pruned.

The rarest gated owner items are T24, reached 10, 22, 11, 1180 and 1540 times, and T26, reached 8 times in the standard configuration (T27, trim only, 1073 and 1451); C8, the rarest gated compactor item, 9, 1987, 29, 4846 and 7503 times (two compactors race with `--zombie` and with `--faults trim`; otherwise a crashed compactor's checkpoint lands under its replacement). The gate size stands.

## Log retention (`--faults trim`)

`FaultProfile::Trim` turns log retention on: each compactor keeps 1 eligible checkpoint (`log_retention`), checkpoints every 1 to 2 segments and sweeps every 3rd GC pass (`real::TRIM_GC_SWEEP_EVERY`), and a second compactor keeping 2 starts at a random time in the first half of the workload (`CompactorSetup::late`; a crashed compactor's replacement keeps its config), so two floors race. Every owner and compactor of a run has log retention on in the trim profile and off in the others: whether a namespace runs log retention is fixed at its first open (spec section 3.6.11; `keep_checkpoints` may differ), and `tests/log_retention_test.rs` races first opens with different settings through the faulty scheduler. The faults are the standard ones (`real::trim_faults`): their ambiguous and transient rates apply to deletes as to puts. Pauses and `--zombie` supply stale owners; with both `--faults trim` and `--zombie` the pause rate is 0.02, not 0.03 (`real::TRIM_ZOMBIE_PAUSE_RATE`): pauses are drawn per owner step and each one adds owner steps (a replacement's recovery, the resumed owner's traffic), and that configuration, with the most owner steps per run, ran near the point where the loop feeds itself (at 0.03, 34 of seeds 0..10000 reached 80 owner slots and one tripped the 400-slot runaway guard; at 0.02 the most is 46). Over seeds 0..10000 the compactors run 43401 GC passes that delete 205882 objects (62195 and 373439 with `--zombie`), and a stale owner's fence lands in a hole and its witness restarts it 1132 times (T27; 1947 with `--zombie`). No sweep seed has an owner read another owner's junk fence (T28): `corpus/0015.genome` does.

**Trim markers, readers and the damage phase** (spec revision 3, section 3.6). Every GC pass puts its marker `trim/<F>-<q>` before any delete (retention-off thinning deletes only redundant checkpoints and puts none: a namespace never runs both, spec section 3.6.11), and recovery restarts only on a marker above the slot it suspects. The trim profile adds, without moving any other draw (they use a second random stream seeded by the run's seed, and a reader's step draws no crash or pause):

- **Readers.** 8 reader actors (`real::TRIM_READERS`, `src/scheduler/readers.rs`) start at random times and run core's `StateReader` (a `state_at` at a random committed seq, half of them among the newest 8, half uniform so many fall below a floor) and, after a state, half of them a `ValueRead` of one live value at the same seq, through the faulty scheduler (a `Transient` answer is sent again).
- **The damage phase.** In half the runs (`real::damage_draw`; a genome's `damage`), once the run quiesces the compactors stop, one object stored in `Needed(G)` is damaged (one byte flipped, or, for a checkpoint, summary or blob, half the time removed; log slots are only flipped: a removed one looks like the log's end), 4 probes read at seqs at or above the boundary and 2 below it, and the final owner opens on the damaged store. The boundary is `q_g`.

The checks (`src/invariants/trim.rs`), reading the storage model's `history` of first-landed objects:

- **12.** A log key a `Delete` emptied and a put filled again holds an empty fence (checked per step as it lands), or the very segment that was history there (a serving owner's `Ambiguous` batch put, asked about by a Get that stalled past GC, finds nothing and puts the same bytes again). The owner of such a fence acks nothing definitive and puts no batch before its next fence at another slot. The `SkipFenceWitness` mutation breaks it.
- **13.** No delete removes a kept fence (a slot that starts an epoch), and 13a: the newest checkpoint is never deleted. `GcDeletesFences` breaks it.
- **14.** Every live entry of the final state, and of each eligible checkpoint still stored at or above the highest floor any pass chose (`Notice::GcPass`, or `Compactor::gc_floor` of one a crash cut short), resolves to stored bytes with a matching CRC-32C or SHA-256. Below that floor a checkpoint may have lost history legitimately until the next pass deletes it. `GcIgnoresPins` breaks it.
- **15.** Every log slot a delete removed is strictly below, and every blob at or below, as many checkpoints as the deleting compactor keeps, each landed with its summary before the delete (landing times from the store, not the floor a compactor reports); a compactor without log retention deletes neither. `GcUsesUnsummarisedFloor` breaks it (in the simulator every summary carries the right pins, so that bug loses no value and 14 cannot see it).
- **16** (`src/invariants/markers.rs`). Every delete by a compactor with log retention that may have landed started after a marker covering its key had landed, and none removed an object stored then in `Needed(G)` for the largest marker landed when it started; a compactor without log retention deletes only checkpoints and summaries below the newest checkpoint landed then. `SkipTrimMarker` and `DeleteBeforeMarker` break it.
- **17.** No reader reads `Corrupt`, and no owner closes `Corrupt` (2), outside the damage phase; a reader's `Ok` equals the model at its seq; `Trimmed` only below the largest marker landed when its `trim/` List was answered; `Busy` only outside the damage phase; every `RecoveryRestarted` and `RestartCapReached` names a history marker landed by then above its suspect, and every `HistoryTrimmed` close has such a notice. After the damage, a probe that fails at or above the boundary reads `Corrupt`, and the final owner serves the model's state or closes `Corrupt`, never `HistoryTrimmed`. Invariants 5, 10, 14 and the log checker read the store with the damage undone (`StorageModel::undamaged`). `ReaderIgnoresMarker` and `ReaderTrimmedAbove` break it.

## Clocks and expiry

Every owner reads a wall clock and every client stamps its op ids with its own clock: simulated time plus a fixed offset in `-2 s..=2 s` drawn from the seed (`faults::skew_ms`, `FaultRates::clock_skew_ms`, so it draws nothing from the run's random stream). Before each `Submit` and `Tick` the scheduler sends the owner `Input::WallClock`. The standard owner keeps op ids for 20 s (`op_retention_ms`), `max_outcomes` is 200 and `window_us` is pinned at 10 ms. Invariant 11 (checked as each ack happens): an `Expired` ack is sent only when the op id's time is below the acking owner's frozen cutoff. The checker's model also tracks the cutoff: a header whose cutoff is below the segment before it, or a logged op whose id time is below the cutoff in force before its segment, is invariant 2 (this is what catches the `ExpiryCutoffNotMonotone` and `ExpiryIgnoredOnAdmit` mutations).

A run that starts more than 400 owner slots, or queues more than 200,000 events, is a runaway and fails invariant 9 at once (`MAX_OWNER_SLOTS`, `MAX_QUEUED_EVENTS`), so a feedback loop of owners or timers cannot use memory until the process dies. A resumed owner's "fresh" ops are stamped with their client's clock when sent, like any op, so they are neither expired nor from the future and force a write.

## Compactors

Owners no longer checkpoint: core's `Compactor` does (issue #9, PR 2), and the simulator runs it as an actor beside the owners (`scheduler::CompactorSetup`). A standard run has one compactor; `--zombie` runs two on the one namespace, racing as the two owners do.

- **Pool.** One worker. `WantGrant` requests queue FIFO, and a compactor re-queues behind the others after each grant, so compactors are served round robin. After each `Released`, the least recently granted compactors with a resident index get `Evict` until the resident total is within the pool's memory budget: 16 KiB in the sim (`real::SIM_COMPACTOR_MEMORY_BYTES`), so a run's index stays resident early on (grants after the first are `C3`) and is evicted after each grant later (`C2`). A budget of 0 is pure transient: the compactor that released is always evicted, even with an empty index that estimates 0 bytes.
- **Notices.** Each owner's `Output::Committed` goes, with its bytes, to every live compactor 0.1-1.1 ms later, or is lost at the `notice_loss` fault rate (2% in every profile, `real::NOTICE_LOSS`; a genome always uses it). The compactors' fallback poll is 2 s (`real::SIM_FALLBACK_POLL_US`; the default is 5 min), so lost notices are recovered within a run (`C10`).
- **Crashes.** After each compactor step, at the run's crash rate, a live compactor crashes (its requests in flight still take effect, the pool forgets it) and a replacement starts in a new slot. Owner crash and pause draws happen only after owner and client steps, so compactor activity does not change how often owners crash or pause.
- **Config.** `real::compactor_config(profile)`: the profile's checkpoint policy (4 to 8 segments standard, 1 to 2 with checkpoint damage or trim, keep 2), the 2 s poll, defaults otherwise; with trim, log retention (see "Log retention" above).
- **When a run ends.** The main stage (and then the final one) ends when the run is quiet: nothing in flight, no owner input or timer queued, the pool idle, and every live compactor idle and aware of the whole log (`Compactor::known_tail`). Only the compactors' poll timers are left then; they would fire for ever. `SimConfig::idle_tail_us` keeps a run idle for that long first (the request budget's 60 s).

The checks on compactors (invariant 5 and its family, all reported as 5):

- Every compactor's `CheckpointSkipped` is judged like an owner's: `Damaged` needs a checkpoint the fault model damaged; `Missing` needs a `Delete` of that key that started before the Get that found nothing ended (another compactor's thinning, or a crashed one's delete still in flight). A compactor is never the final owner, so the final owner's exact-skips rule does not apply to it.
- `checkpoint_matches_log`: every checkpoint that landed intact equals core's `replay` of the log up to its segment, exactly; every summary that landed names a checkpoint that landed at its segment, carries the sha256 of that checkpoint's bytes and its `last_seq`, and pins exactly the replay's live-inline segments and epoch starts there. Thinned objects are read from `history`. The `SummaryBeforeReadBack` mutation (a summary for a checkpoint the fault model damaged on landing) breaks it.
- The compactor's step 3: in each compactor's own `ckpt/` and `sum/` requests, by start time, a checkpoint put follows a `List ckpt/` that showed nothing at or above it (with only earlier attempts of the same put between). The `CompactorSkipsListBeforeCheckpoint` mutation breaks it.
- Every compactor's resident index (crashed ones' as they died) equals the model at its segment, like every owner's.
- A compactor that closes fails the run (2, or 10 for `StoragePermanent`).

`replay --trace` names who issued each request (`owner N` or `compactor N`) and prints the compactors' notices; `run` prints a `compactors:` line (crashes, lost notices, checkpoint skips, reloads, GC passes and the objects they deleted).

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

The committed corpus is 16 genomes, 6 of them under the `trim` profile (2026-12-04). `0015.genome` was added by hand: a `trim` genome that reaches T28 (a stale owner's replay reads another stale owner's junk fence in a GC hole and the failure witness restarts it), found in Task 32 by a random search over `trim` genomes (the revision 2 genome kept for the break witness, since replaced by the failure witness, no longer reaches it); `corpus_test`, `phase_names_are_triggerable` and the `BreakClosesCorrupt` mutation test run it. Every genome has a `damage` key (false in the 15 older ones; the mixed compactor and its genome key were removed by ruling R68, and `0015`'s seed re-picked to keep T28). The other 15 are a greedy minimal set that keeps every transition pair and coverage item (138 in all) reached by the previous corpus and by the passing genomes a search from search seed 1 kept once genomes could draw `trim`. That search (600 s budget) drew, as the 31st genome it kept (within its first 10 s), a `trim` genome that fails: a stale owner replays through another owner's junk fence in a GC hole, then closes `Corrupt` or keeps an index that differs from the log (see "Log retention" above); from there it kept mostly mutations of that genome, all failing, and none of the failing ones is committed. With the break witness (ruling R39, revision 2; revision 3's failure witness replaced it) that genome passed, and a 300 s search from the same seed kept 35 genomes over 40910 runs (91 pairs) with no failure. The previous corpus, also 15 genomes, kept all 81 pairs reached by a 1800 s search from search seed 1. Over the same 1800 s, unguided random genomes reached the same 81 pairs, taking 4321 runs where the search took 1336. Seeds of the standard configuration reached 75. The 6 pairs they missed all involve T26, which the standard fault profile could not reach at the time (since checkpoint thinning it can, rarely). Report: [`docs/design/measurements/2026-12-03-guided-search.md`](../../docs/design/measurements/2026-12-03-guided-search.md).

`tests/corpus_test.rs` replays every committed `corpus/*.genome` in the normal (debug) test run, so core's debug assertions are on, and fails, naming the file, on any invariant violation. A failing genome found by `search` is a bug to fix, not one to commit.

To refresh the committed corpus, never search into `crates/sim/corpus/` (it would append untrimmed genomes to a trimmed set). Search into a scratch directory (the default `target/search-corpus/`, emptied first, or `--out`), then trim: greedily take the genome that adds the most transition pairs and coverage items not yet covered (ties to the lowest index) until everything the search reached is covered (the current set also took the previous corpus as candidates, first), and replace `crates/sim/corpus/` with the chosen genomes, in their original order and renumbered from `0000`. The trim has no command; the report above describes the one done for the committed set.

Invariant 13a (id 13): checkpoint thinning never deletes the newest checkpoint. A delete that may have taken effect needs a put of a higher landed checkpoint before it, and the newest checkpoint that ever landed is still stored at the end. The `ThinningDeletesNewest` mutation breaks it. Thinning, now the compactor's, is on in every profile without log retention (the sim's policies keep the default 2), and under `--faults trim` GC deletes old checkpoints after its marker, so every run issues `Delete` requests for `ckpt/` and `sum/`; invariants 2 and 5 read thinned checkpoints from the storage model's `history` and tolerate an owner or compactor that finds a listed checkpoint deleted (T26 without damage).

`tests/mutation_test.rs` enables core's `mutation-testing` feature and checks that deliberately introduced bugs are caught.

Mutation testing of the core with cargo-mutants (config and exclusions in `.cargo/mutants.toml`): `RUST_TEST_THREADS=2 cargo mutants -p cambiumdb-core -j 2` (`-p` is required; add `--file crates/core/src/keys.rs` to narrow). Each mutant runs core's tests, then the sim tests and the 750-seed sweep (`tests/mutants_sweep_test.rs`, six configurations); cargo stops at the first failing test binary, so the sweep only runs for mutants core's tests miss.
