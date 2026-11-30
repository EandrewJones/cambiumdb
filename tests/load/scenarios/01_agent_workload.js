// scenarios/01_agent_workload.js
// ------------------------------------------------------------------
// Scenario 1: Agent Workload
//
// Simulates concurrent agent sessions performing hydration (batch read)
// and flush (batch write) cycles. Tests the primary agent path through
// the CambiumDB.
//
// Since k6 doesn't support gRPC server-streaming, we test via the HTTP
// batch endpoints which exercise the same Store code path. gRPC
// streaming correctness is validated separately in integration tests.
//
// Run:
//   k6 run -e BASE_URL=http://cambiumdb:8080 \
//          -e API_KEY_AGENT=xxx \
//          scenarios/01_agent_workload.js
// ------------------------------------------------------------------

import { sleep } from "k6";
import { Trend, Counter, Rate } from "k6/metrics";
import { CONFIG } from "../shared/config.js";
import { readBatch, writeBatch, checkBatchRead, writeContent, checkWrite } from "../shared/client.js";
import {
  randomUserId,
  randomSessionId,
  agentReadPaths,
  agentWritePayloads,
  generateMarkdown,
} from "../shared/data.js";
import { scrapeMetrics } from "../shared/metrics.js";

// --------------- Custom metrics ---------------

const hydrationLatency = new Trend("agent_hydration_latency_ms", true);
const flushLatency = new Trend("agent_flush_latency_ms", true);
const turnLatency = new Trend("agent_turn_total_latency_ms", true);
const sessionsCompleted = new Counter("agent_sessions_completed");
const turnsCompleted = new Counter("agent_turns_completed");
const hydrationErrors = new Rate("agent_hydration_error_rate");
const flushErrors = new Rate("agent_flush_error_rate");

// --------------- k6 options ---------------

export const options = {
  scenarios: {
    agent_sessions: {
      executor: "ramping-vus",
      startVUs: 5,
      stages: [
        { duration: "1m", target: 25 },   // ramp up
        { duration: "3m", target: 50 },   // sustain at moderate load
        { duration: "3m", target: 100 },  // push to peak
        { duration: "2m", target: 100 },  // hold peak
        { duration: "1m", target: 0 },    // ramp down
      ],
      gracefulRampDown: "30s",
    },
    // Scrape server-side Prometheus metrics once per second for
    // post-analysis (cache hit rates, hot path detections, etc.)
    metrics_scraper: {
      executor: "constant-arrival-rate",
      rate: 1,
      timeUnit: "1s",
      duration: "10m",
      preAllocatedVUs: 1,
      maxVUs: 2,
      exec: "scrapeServerMetrics",
    },
  },
  thresholds: {
    // Hydration (batch read of 3 files) under 15ms p50
    "agent_hydration_latency_ms": ["p(50)<15", "p(99)<50"],
    // Flush (batch write of 2 files, write-behind) under 10ms p50
    "agent_flush_latency_ms": ["p(50)<10", "p(99)<30"],
    // Total turn overhead under 25ms p50
    "agent_turn_total_latency_ms": ["p(50)<25", "p(99)<80"],
    // Error rates under 1%
    "agent_hydration_error_rate": ["rate<0.01"],
    "agent_flush_error_rate": ["rate<0.01"],
  },
};

// --------------- Setup: seed initial agent files ---------------

export function setup() {
  // Seed files for a subset of users so first reads aren't all misses.
  // This simulates returning users who already have persisted state.
  const seededUsers = [];
  const seedCount = Math.min(50, CONFIG.NUM_USERS);

  for (let i = 0; i < seedCount; i++) {
    const userId = `user_${String(i).padStart(6, "0")}`;
    const sessionId = `seed_session_${i}`;

    for (const file of CONFIG.AGENT_FILES) {
      const path = `agents/${userId}/${sessionId}/${file}`;
      const content = generateMarkdown(4096);
      writeContent(path, content, CONFIG.API_KEY_AGENT, {
        ttl: 3600,
        writeMode: "write-through",
        contentType: "text/markdown",
      });
    }
    seededUsers.push({ userId, sessionId });
  }

  console.log(`Seeded ${seedCount} users with agent files`);
  return { seededUsers };
}

// --------------- Main test: simulate agent conversation ---------------

export default function (data) {
  // Each VU simulates one complete agent session:
  //   1. Pick a user (mix of seeded and new)
  //   2. Create a new session
  //   3. Run N turns, each doing hydrate → think → flush
  //   4. Complete session

  // 30% chance of being a returning user (seeded), 70% new
  let userId, readSessionId;
  if (Math.random() < 0.3 && data.seededUsers.length > 0) {
    const seeded =
      data.seededUsers[Math.floor(Math.random() * data.seededUsers.length)];
    userId = seeded.userId;
    readSessionId = seeded.sessionId;
  } else {
    userId = randomUserId();
    readSessionId = randomSessionId();
  }

  const writeSessionId = randomSessionId();

  for (let turn = 0; turn < CONFIG.TURNS_PER_SESSION; turn++) {
    const turnStart = Date.now();

    // ---- Hydrate: batch read agent files ----
    const readPaths = agentReadPaths(userId, readSessionId);
    const readRes = readBatch(readPaths, CONFIG.API_KEY_AGENT, {
      operation: "agent_hydrate",
      turn: String(turn),
    });

    hydrationLatency.add(readRes.timings.duration);
    const hydrationOk = readRes.status === 200;
    hydrationErrors.add(!hydrationOk);

    if (!hydrationOk) {
      console.warn(
        `Hydration failed: status=${readRes.status} user=${userId} turn=${turn}`
      );
    }

    // ---- Simulate LLM thinking time ----
    // Real agent turns take 1-5 seconds for LLM inference.
    // We use 200-500ms to keep test duration reasonable while still
    // creating realistic concurrency patterns.
    sleep(0.2 + Math.random() * 0.3);

    // ---- Flush: batch write updated files ----
    const writePayloads = agentWritePayloads(userId, writeSessionId);
    const writeRes = writeBatch(writePayloads, CONFIG.API_KEY_AGENT, {
      operation: "agent_flush",
      turn: String(turn),
    });

    flushLatency.add(writeRes.timings.duration);
    const flushOk = writeRes.status === 200;
    flushErrors.add(!flushOk);

    if (!flushOk) {
      console.warn(
        `Flush failed: status=${writeRes.status} user=${userId} turn=${turn}`
      );
    }

    // ---- Record total turn overhead ----
    const turnEnd = Date.now();
    // Subtract the sleep time to get just the I/O overhead
    const ioOverhead =
      readRes.timings.duration + writeRes.timings.duration;
    turnLatency.add(ioOverhead);
    turnsCompleted.add(1);

    // For subsequent turns in this session, read from our own writes
    readSessionId = writeSessionId;
  }

  sessionsCompleted.add(1);
}

// --------------- Metrics scraper (separate scenario) ---------------

export function scrapeServerMetrics() {
  scrapeMetrics();
}

// --------------- Teardown ---------------

export function teardown(data) {
  console.log("Agent workload scenario complete.");
  console.log(
    "Check agent_hydration_latency_ms and agent_flush_latency_ms for results."
  );
}
