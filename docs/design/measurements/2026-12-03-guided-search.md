# Coverage-guided search: first 30-minute run

Date: 2026-12-03. Binary: `cambiumdb-sim` in the `sweep` profile, at `22415d3`. Budget: 1800 s of wall time per run, single-threaded. Three runs at once on a shared 18-core machine, one core each, so 3 of the 4-core budget. Spec: `docs/superpowers/specs/2026-12-03-verification-slice-design.md`, section 5.

## Read this first

- **The guidance adds speed, not coverage.** The search and the unguided random-genome baseline each reached the same 81 transition pairs, and neither found a new one after the first 30 s. The search got there in 1336 runs, the random genomes in 4321.
- **The search's lead over plain seeds comes from configuration.** Plain seeds of the standard configuration reached 75 pairs. The 6 pairs only the search reached all involve T26, a bad checkpoint skipped during recovery. Only the `checkpoint-damage` fault profile can cause T26, and the seed baseline never runs it. Any random genome gets that profile half the time.
- **The first attempt found a genome whose run never ended.** It had pause rate 0.037, within the bound of 0.04 at the time. The run hit its 200000-step cap after 9.4 hours. The pause bound is now 0.02 and the cap 50000 steps (commit `22415d3`, with the measurements in `crates/sim/src/genome.rs`). The numbers below are from the re-run after that fix.
- **No invariant failed** in any of the 339308 search runs, the 309007 random genomes or the 406812 seeds.
- **Pairs are a coarse measure.** 81 pairs means 81 distinct (transition, next transition) pairs over T1-T26. It says nothing about how often each pair occurred, or in which states.

## Commands

```
cargo build --profile sweep -p cambiumdb-sim
# concurrently, from the repo root (the search writes to a scratch directory, not the corpus)
cambiumdb-sim search --secs 1800 --search-seed 1 --out <scratch>/search-2
cambiumdb-sim search --secs 1800 --random-baseline --search-seed 1
cambiumdb-sim search --secs 1800 --seed-baseline
```

What each run draws from:

- **Search.** It mutates the genomes it has kept, and draws a fresh random genome 1 time in 4. A genome covers every latency profile, both fault profiles, zombie on or off, 1-8 clients, 1-400 ops, 1-32 paths, each fault rate up to 0.1, crash rate up to 0.004 and pause rate up to 0.02. That pause bound sits below the default configuration's 0.03 on purpose (ruling R12, runaway owners): a genome can pair pauses with every fault rate at 0.1 and one client, and at that corner pause 0.03 already let a run reach 47862 steps and 0.04 left runs unfinished, while 0.02 stayed under 7701 (see below).
- **Random-genome baseline.** A fresh `Genome::random` every run, from the same RNG seed: the same space with no corpus or mutation. Its first genome is the search's first genome.
- **Seed baseline.** Seeds 0.. of `run`'s default configuration: s3-standard latency, standard faults, no zombie, 4 clients, 200 ops, 16 paths, crash 0.002, pause 0.03. T26 cannot occur there.

## Pairs seen over time

| Time | Search | Random genomes | Seeds |
|---|---:|---:|---:|
| 10 s | 81 (1991 runs) | 79 (1908) | 71 (2461) |
| 1 min | 81 (11361) | 81 (11535) | 74 (13701) |
| 5 min | 81 (57334) | 81 (52007) | 75 (67389) |
| 15 min | 81 (170696) | 81 (152527) | 75 (204867) |
| 30 min | 81 (339308) | 81 (309007) | 75 (406812) |

The progress lines come every 10 s. Replaying the same sequences offline, by run count:

- The search reached 79 pairs at run 407, 80 at run 1239 and 81 at run 1336.
- The random genomes reached 79 at run 329, 80 at run 2632 and 81 at run 4321.
- The seed baseline reached 74 by 20 s and 75 by 110 s.

## Which pairs

- Search and random genomes: the same 81 pairs.
- Reached by the search but not by the seeds (6), each starting or ending at T26:

| Pair | Meaning |
|---|---|
| T2 -> T26 | the epoch is claimed, then the newest checkpoint listed is bad and is skipped |
| T26 -> T26 | two bad checkpoints in a row |
| T26 -> T3 | a bad checkpoint is skipped, then an older one loads |
| T26 -> T4 | the last bad checkpoint is skipped (recovery falls back to an empty index), then a tail segment is replayed |
| T26 -> T6 | a bad checkpoint is skipped, then tail replay closes the owner (a newer epoch, or a failed check) |
| T26 -> T24 | a bad checkpoint is skipped, then the owner closes for another reason (T24) |

- Reached by the seeds but not by the search: none.

## Corpus

- Raw: 31 genomes kept by the search, all within its first 1336 runs. Each one passes the invariants.
- Committed: 15 (`crates/sim/corpus/0000-0014.genome`). These are a greedy minimal set that keeps all 81 pairs. Each step takes the genome that adds the most pairs not yet covered, and ties go to the lowest index. The 15 keep their original order and are renumbered from 0000. The trim was done with a throwaway script that is not committed.
- Mix: 9 seaweedfs-local, 4 s3-express, 2 s3-standard; 6 checkpoint-damage; 12 with a zombie.
- Replay (`corpus_replays_clean`): 0.06 s in release, 0.38 s in debug. CI runs it in the normal debug test run (the `test` job's workspace step), so core's debug assertions are on.

## The run that did not end (first attempt)

Same command, before the fix. The search had 31 genomes and 81 pairs after 10 s. At about 1668 s it drew this genome:

```
seed = 12097178487105890789
latency = seaweedfs-local
profile = standard
clients = 4
ops = 308
paths = 9
zombie = false
crash_rate = 0.003845122514041946
pause_rate = 0.03694408597266612
put_lands_but_ambiguous = 0.017309973567206406
put_ambiguous_not_landed = 0.050984691629321836
transient = 0.09806577546007422
stall = 0.00009066660979675235
corrupt_checkpoint = 0.0418901667777618
```

The run hit the 200000-step cap after 9.4 hours. At the time, `check()` reported it as invariant 5 ("the final owner is claim_epoch at segment 0, the log ends at 7523"). A run that hits the cap now fails invariant 9.

Each pause starts a replacement owner. The replacement's recovery, and the paused owner's traffic when it resumes, are more steps in which another pause can happen. Past a threshold, owners pile up and the run never settles. The evidence:

- Capped at 2000-40000 steps, the genome's owner count grew linearly, to 647 at 40000. Each of those runs took at most 0.5 s, but at 80000 steps one did not finish in 600 s.
- Over 300 seeds of the same genome, 68 hit a 50000-step cap. None did with pause 0, and 20 still did with crash 0.
- At the worst corner measured (every rate at its bound but `stall` 0, one client, 100 seeds per latency):
  - Pause 0.04 left 87 (seaweedfs-local), 64 (s3-express) and 23 (s3-standard) runs unfinished.
  - Pause 0.03 left none unfinished, but one run took 47862 steps.
  - Pause 0.02 needed at most 7701 steps.

The first attempt's search and seed baseline showed the same pair counts as the re-run: 81 and 75.
