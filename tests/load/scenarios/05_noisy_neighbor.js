// scenarios/05_noisy_neighbor.js
// ------------------------------------------------------------------
// Scenario 5: Noisy Neighbor / Write-Frequency Detection
//
// Validates that the adaptive write-frequency tracker protects stable
// content from high-churn agents. Runs two workloads simultaneously:
//
//   1. "Noisy" agents writing scratchpads every 1-2 seconds
//   2. "Quiet" readers reading stable config files
//
// Success means the noisy agents trigger hot-path detection (verified
// via server-side metrics) and quiet readers maintain low latency
// (their stable content stays in L1, not evicted by scratchpad churn).
//
// Run:
//   k6 run -e BASE_URL=http://cambiumdb:8080 \
//          -e API_KEY_AGENT=xxx \
//          scenarios/05_noisy_neighbor.js
// ------------------------------------------------------------------

import { sleep } from "k6";
import { Trend, Counter, Rate, Gauge } from "k6/metrics";
import { CONFIG } from "../shared/config.js";
import { writeContent, readContent, checkRead } from "../shared/client.js";
import { generateMarkdown } from "../shared/data.js";
import { scrapeMetrics, serverMetrics } from "../shared/metrics.js";

// --------------- Custom metrics ---------------

const noisyWriteLatency = new Trend("noisy_write_latency_ms", true);
const quietReadLatency = new Trend("quiet_read_latency_ms", true);
const noisyErrors = new Rate("noisy_write_error_rate");
const quietErrors = new Rate("quiet_read_error_rate");
const hotDetections = new Gauge("noisy_hot_detections");

// --------------- k6 options ---------------

export const options = {
  scenarios: {
    // Noisy agents: high-frequency scratchpad writers
    noisy_writers: {
      executor: "ramping-vus",
      startVUs: 5,
      stages: [
        { duration: "1m", target: 20 },   // ramp up noisy agents
        { duration: "4m", target: 50 },   // sustained noisy load
        { duration: "2m", target: 50 },   // hold
        { duration: "1m", target: 0 },    // ramp down
      ],
      exec: "noisyWriter",
      gracefulRampDown: "10s",
    },
    // Quiet readers: stable content consumers
    quiet_readers: {
      executor: "constant-arrival-rate",
      rate: 50,
      timeUnit: "1s",
      duration: "8m",
      preAllocatedVUs: 50,
      maxVUs: 100,
      exec: "quietReader",
    },
    // Metrics scraper
    metrics_scraper: {
      executor: "constant-arrival-rate",
      rate: 1,
      timeUnit: "1s",
      duration: "8m",
      preAllocatedVUs: 1,
      maxVUs: 2,
      exec: "scrapeServerMetrics",
    },
  },
  thresholds: {
    // Quiet readers should maintain low latency even under noisy load.
    // If the write-frequency tracker is working, scratchpads won't evict
    // stable content from L1, so reads stay fast.
    "quiet_read_latency_ms": ["p(50)<10", "p(99)<30"],
    "quiet_read_error_rate": ["rate<0.01"],
    "noisy_write_error_rate": ["rate<0.01"],
    // Server-side: hot paths should be detected
    // (verified manually in teardown output, not as pass/fail threshold)
  },
};

// --------------- Setup: seed stable config files ---------------

const NUM_STABLE_FILES = 20;
const STABLE_PREFIX = "shared/config";

export function setup() {
  // Seed stable config files that quiet readers will access.
  // These should stay in L1 because they're rarely written.
  for (let i = 0; i < NUM_STABLE_FILES; i++) {
    const path = `${STABLE_PREFIX}/config_${i}.json`;
    const content = JSON.stringify({
      id: i,
      name: `Config ${i}`,
      settings: { timeout: 30, retries: 3, cache_ttl: 3600 },
      updated_at: new Date().toISOString(),
    });
    writeContent(path, content, CONFIG.API_KEY_AGENT, {
      ttl: 86400,
      writeMode: "write-through",
      contentType: "application/json",
    });
  }
  console.log(`Seeded ${NUM_STABLE_FILES} stable config files`);
  return {};
}

// --------------- Noisy writer: rapid scratchpad updates ---------------

export function noisyWriter() {
  // Each VU simulates an agent writing to its scratchpad every 1-2 seconds.
  // This should trigger hot-path detection after ~10 writes within the
  // 60-second window.
  const agentId = `noisy_agent_${__VU}`;
  const path = `agents/${agentId}/scratch/SCRATCHPAD.md`;
  const content = generateMarkdown(4096) + `\n<!-- iter=${__ITER} time=${Date.now()} -->`;

  const res = writeContent(path, content, CONFIG.API_KEY_AGENT, {
    writeMode: "write-behind",
    contentType: "text/markdown",
  });

  noisyWriteLatency.add(res.timings.duration);
  noisyErrors.add(res.status !== 200);

  // Simulate agent think time (1-2 seconds between writes)
  sleep(1 + Math.random());
}

// --------------- Quiet reader: stable config access ---------------

export function quietReader() {
  // Read a random stable config file. Under the noisy neighbor problem
  // (pre-fix), these would get evicted from L1 by scratchpad writes,
  // causing L2/L3 fallback and higher latency. With the fix, they
  // should stay in L1.
  const fileIdx = Math.floor(Math.random() * NUM_STABLE_FILES);
  const path = `${STABLE_PREFIX}/config_${fileIdx}.json`;

  const res = readContent(path, CONFIG.API_KEY_AGENT, {
    operation: "quiet_stable_read",
  });

  quietReadLatency.add(res.timings.duration);

  if (res.status === 200) {
    quietErrors.add(false);
  } else if (res.status === 404) {
    quietErrors.add(false); // config not found is not an error
  } else {
    quietErrors.add(true);
  }
}

// --------------- Metrics scraper ---------------

export function scrapeServerMetrics() {
  scrapeMetrics();
}

// --------------- Teardown: report hot-path effectiveness ---------------

export function teardown(data) {
  console.log("");
  console.log("=== Noisy Neighbor Scenario Complete ===");
  console.log("");
  console.log("Key metrics to verify:");
  console.log("");
  console.log("1. quiet_read_latency_ms p50 < 10ms:");
  console.log("   If hot-path detection works, stable configs stay in L1");
  console.log("   and reads stay fast despite scratchpad churn.");
  console.log("");
  console.log("2. server_writes_hot > 0:");
  console.log("   The write-frequency tracker should have detected");
  console.log("   noisy agent scratchpads as hot paths.");
  console.log("");
  console.log("3. server_l1_skips > 0:");
  console.log("   Hot-path writes should skip L1 insert, protecting");
  console.log("   L1 capacity for stable content.");
  console.log("");
  console.log("4. server_pubsub_skips > 0:");
  console.log("   Hot-path writes should skip pubsub broadcast,");
  console.log("   reducing Redis command volume.");
  console.log("");
  console.log("If quiet_read_latency_ms is high AND server_writes_hot is 0,");
  console.log("the write-frequency threshold may need lowering.");
  console.log("===");
}
