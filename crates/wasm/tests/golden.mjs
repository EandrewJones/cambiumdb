// Replays the simulator's golden event streams through a built wasm-pack package (the bytes
// the release ships), so a wasm-opt pass or any other post-build step that changes behaviour
// fails the release. Mirrors `event_stream` in crates/sim/tests/golden_test.rs: FNV-1a over
// every step's JSON plus "\n", the step count, and the final snapshot's length.
//
// Usage: node crates/wasm/tests/golden.mjs <pkg dir>
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const pkg = resolve(process.argv[2] ?? "crates/wasm/pkg");
const repo = resolve(import.meta.dirname, "../../..");
const golden = (name) => readFileSync(join(repo, "crates/sim/tests/golden", name), "utf8");
const scenario = (name) => readFileSync(join(repo, "crates/sim/tests/scenarios", name), "utf8");

const wasm = await import(pathToFileURL(join(pkg, "cambiumdb_wasm.js")).href);
wasm.initSync({ module: readFileSync(join(pkg, "cambiumdb_wasm_bg.wasm")) });

const encoder = new TextEncoder();
const MASK = (1n << 64n) - 1n;
function fnv1a(hash, bytes) {
  for (const b of bytes) hash = ((hash ^ BigInt(b)) * 0x100000001b3n) & MASK;
  return hash;
}

function eventStream(scenarioJson) {
  const session = new wasm.SimSession(scenarioJson);
  let hash = 0xcbf29ce484222325n;
  let steps = 0;
  for (let step; (step = session.step()) !== undefined; steps++) {
    hash = fnv1a(hash, encoder.encode(step + "\n"));
  }
  const snapshot = encoder.encode(session.snapshot()).length;
  session.free();
  return `steps ${steps}\nevents ${hash.toString(16).padStart(16, "0")}\nsnapshot_len ${snapshot}\n`;
}

const cases = [
  ["events-seed42.txt", eventStream('{"schema":1,"run":{"seed":42}}')],
  // The golden file's first line is the run's fingerprint, which the browser API does not
  // expose; the event stream below it is compared.
  [
    "events-pause-before-fence.txt",
    eventStream(scenario("pause-before-fence.json")),
    (text) => text.split("\n").slice(1).join("\n"),
  ],
];

let failed = false;
for (const [name, actual, select = (t) => t] of cases) {
  const want = select(golden(name));
  if (actual === want) {
    console.log(`ok   ${name}`);
  } else {
    failed = true;
    console.log(`FAIL ${name}\n--- want\n${want}--- got\n${actual}`);
  }
}
process.exit(failed ? 1 : 0);
