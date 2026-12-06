# cambiumdb-wasm

Browser bindings for the CambiumDB simulator's stepping API (`crates/sim`). The page creates
a `SimSession` from a scenario, steps it and reads JSON events and snapshots. The same seed
and scenario give the same event stream here as natively.

## API

| JS | Returns |
| --- | --- |
| `new SimSession(scenarioJson)` | a session; throws the parse error's message |
| `step()` | the next step as JSON text, or `undefined` when the run is over |
| `step_n(n)` | a JSON array of up to `n` steps (empty once the run is over) |
| `run_until(stopJson, budget)` | `{"stopped": "condition" \| "finished" \| "budget", "last": <last step or null>}` as JSON text; throws on a bad stop. Always takes at least one step (if `budget > 0`), even when the condition already holds |
| `snapshot()` | the whole state so far, as JSON text |
| `schema_version()` | the version of the step and snapshot JSON (a number) |

```js
import init, { SimSession, schema_version } from "cambiumdb-wasm";

await init(); // loads the .wasm file
if (schema_version() !== 1) throw new Error("page and simulator disagree on the schema");

const session = new SimSession(JSON.stringify({ schema: 1, run: { seed: 7 } }));
for (;;) {
  const text = session.step();
  if (text === undefined) break; // the run is over
  const step = JSON.parse(text); // { n, sim_step, now_us, events: [...] }
  for (const event of step.events) render(event);
}
const snapshot = JSON.parse(session.snapshot());
console.log(snapshot.acks); // { committed, conflict, not_committed, unknown, expired, lost, recent }
```

## Event order

- Step 1 also reports what building the run did: the first owner's `owner_started` and its
  first `request_sent`, with step 1's `now_us`. A `snapshot()` taken before the first step
  can already list those requests in `inflight`. It also carries each compactor's
  `compactor_started`, `granted` and first `compactor_request_sent`.
- A step's `phase_changed` events come after the scheduler step's other events, its random
  crashes and pauses included, so a `phase_changed` can follow a `crashed` or
  `owner_started` of the same step. An owner crashed in that step reports no phase change.
  `compactor_phase_changed` events follow them, the same way.
- A reply to a paused owner is a `reply` with `delivered: true`, then a `held`. If the
  owner is crashed before it resumes, the held reply is dropped without an event.

## Scenarios

A scenario is JSON: `{"schema": 1, "run": {"seed": 7, ...}, ...}`. The format is in the
[design spec](../../docs/superpowers/specs/2026-12-03-sim-stepping-api-design.md), and
working examples are in [`crates/sim/tests/scenarios/`](../sim/tests/scenarios/). Unknown
fields are errors, and the message says which.

## Schema version

`schema_version()` is the version of the JSON the page reads (steps, events, snapshots). A
rename, removal or change of meaning bumps it; adding a field does not, so the page must
ignore fields it does not know. The scenario file has its own `schema` number, checked when
the scenario is parsed.

## Consuming it

Locally, from a checkout:

```sh
wasm-pack build crates/wasm --target web   # writes crates/wasm/pkg/
```

then install `crates/wasm/pkg` into the site, for example `npm install ../cambiumdb/crates/wasm/pkg`.

From a release, install the tarball that the `wasm-vX.Y.Z` release carries:

```sh
npm install https://github.com/EandrewJones/cambiumdb/releases/download/wasm-vX.Y.Z/cambiumdb-wasm-X.Y.Z.tgz
```

It is not published to GitHub Packages because that npm registry needs authentication to
install, even for public packages, so a plain `npm install` (and the site's CI) would need a
token. A release asset is a public URL.

Each release asset is immutable: a fix ships as a new version, never as a re-uploaded asset,
so a page that pins `wasm-vX.Y.Z` keeps getting the same bytes. The release also carries
`SHA256SUMS` for the tarball and the `.wasm` inside it.

### Size

Releases are built with `opt-level = "z"` (set by the release workflow only; server and CLI
builds keep the workspace's `opt-level = 3`). Measured for 0.2.0:

| Build | `.wasm` gzipped | 50 full seeds in Node |
|---|---|---|
| `opt-level = 3` | 454 KB | 570 ms |
| `opt-level = "s"` | 347 KB | 740 ms |
| `opt-level = "z"` (released) | 312 KB | 1,000 ms |
| `"z"` then `wasm-opt -Oz` | 355 KB | 905 ms |

About 20 ms per full seed is not noticeable when stepping in a page. `wasm-opt` is turned off
in `Cargo.toml`: it saved under 1% at `opt-level = 3` and made the gzipped `"z"` build larger,
and leaving it off means the build downloads no binaryen.

### Golden replay

`node crates/wasm/tests/golden.mjs <pkg dir>` replays the simulator's golden event streams
(`crates/sim/tests/golden/`) through a built package and exits 1 on any difference. CI runs it
on every PR, and the release runs it on the exact bytes it ships.
