# End the fence chase (failover part 1, #15)

Status: draft for approval. Size: a small change.

## Why

A takeover must finish even while the old owner keeps writing. Today the old owner learns it
was replaced only when one of its own segment puts loses a slot to the new owner's fence. A
new owner that loses each slot race to an old owner's batch absorbs that batch and retries one
slot later, with no bound. Safety holds (no double commit, no fork); liveness does not. Slice 1
deferred this (its spec, "Fence chase (liveness)"). Leases and routing (#15 part 2) build on a
takeover that is known to end.

## Goals

- A new owner's fence lands within a bounded number of old-owner batches after its claim of
  `epoch/<e+1>` is durable.
- The cost of the check is a deployer knob, set by each preset, priced in `cost_estimate`.
- Every outcome stays exact: no op acked `Committed` that is not in the log, none acked
  `NotCommitted` that is.

## Non-goals

- Leases, standby tailing, routing, and who starts a takeover (part 2).
- Linearizable reads from a fenced owner (still a non-goal).
- Bounding the chase while the old owner is idle: an idle owner leaves the next slot free, so
  the fence lands at once.

## Anti-goals

- Safety that depends on the check. Fencing still rests only on create-only puts; a late,
  failed or skipped check can only make a chase longer.
- A clock in the core. The check is counted in batches, so the simulator and model checker
  drive it exactly as today.

## Approaches

| | Extra request cost | Chase bound | Clock |
|---|---|---|---|
| A. Check every batch | +8% on Standard, +3% on Express | about 1 batch | no |
| **B. Check every N batches** (picked) | about 8%/N on Standard | about N batches | no |
| C. Check every T ms while writing | at most 1/T GETs per second | about T | as input |

A GET is about 8% of a PUT's price on Standard and about 3% on Express. The user picked B: it is
a knob per the cost rule, needs no clock, and its bound in time shrinks as the write rate (the
only condition under which a chase happens) rises. A is B with N = 1. C ties takeover time to a
timer and adds a wake-up to the serving loop. Leapfrogging slots is ruled out (segments are
contiguous) and conditional puts on another key are not offered by S3.

## Design

**Knob.** `OwnerConfig::epoch_check_every: u32`, the number of batch puts per check.

| Preset | N |
|---|---|
| `LatencyFirst` | 1 |
| `Balanced` (default) | 4 |
| `CostFirst` | 16 |

Safe range 1 to 64; N is a `NonZeroU32`, so 0 is unrepresentable. Doc comment in the usual Unit /
Default / Safe range / Trades form.

**Check.** When the owner freezes a batch while its counter `since_check` is 0 (the counter
counts batches modulo N and resets each time Serving starts, so batches 1, N+1, 2N+1, … are
checked), it also sends `Get epoch/<e+1>` with a new purpose `CheckSuccessor(Epoch)`.
`e+1` is the only key to watch: every claim takes the listed maximum plus one, and ours is the
maximum until someone claims after it. The GET goes out beside the put, but the check gates the next freeze, so
a checked batch can add up to one GET round trip of latency.

*Amended during implementation:* the three statements above (`NonZeroU32`, `since_check`, the gate's latency) match what shipped.

**Responses.**
- *Absent:* nothing happens.
- *Present:* the owner is replaced. It freezes no new batch. If no segment put is in flight it
  closes `Fenced` at once. Otherwise it waits for that put to settle through the existing slot
  rule, then closes `Fenced`. The in-flight batch keeps the outcome its own put gives it: if it
  landed (`Created`, or the slot rule finds our bytes), it lies before the new fence and the
  new owner absorbs it, so its ops are acked `Committed`; if the slot holds the new owner's
  fence, the existing fenced path acks `NotCommitted`. The building batch and the queue were
  never put, so they are acked `NotCommitted`.
- *Transient or Ambiguous:* ignored; the next check retries. *Permanent:* closes
  `StoragePermanent`, as for every other request.
- The record is not decoded: any object at `epoch/<e+1>` is a claim (a bad record is the new
  owner's to report).

**Bound.** After the claim is durable (S3 reads after writes), the old owner sees it at its
next check: at most N batch puts later, plus the one in flight. The new owner's fence then
lands on its next attempt. So a chase lasts at most N + 1 absorbed segments.

**Coverage.** One new transition: Serving -> Closed on a successor claim (T30), recorded
whether the close waited for an in-flight put or not.

**Cost model.** `cost_estimate` adds `s / N` GETs per second per busy namespace, where `s` is
the segment put rate. `docs/operations.md` gets the knob and its price.

## Verification

- Unit tests in the owner: the check is sent on every Nth batch only; each response row above;
  an in-flight batch that lands is acked `Committed` before the close, one that loses is acked
  `NotCommitted`.
- Simulator: a scenario with an old owner that writes without pause while a new owner opens.
  The new owner's fence lands within N + 1 absorbs, for N in {1, 4, 16}. The existing
  runaway guard (invariant 9) stays as the backstop.
- Model checker: the owner model sends the check (N = 1 to keep the state space small) and
  the existing safety properties hold; add the liveness-ish property that a fence attempt
  count past N + 1 is unreachable.
- Mutants: a mutation that skips the close on a present claim must be caught.
- The slice-1 spec's fence-chase non-goal is updated to point here.

## Left to the builder

The exact name and placement of the "replaced" flag in serving state; how the sim scenario
keeps the old owner busy; the model checker's bound tweaks if N = 1 grows the search past the
per-PR CI budget.
