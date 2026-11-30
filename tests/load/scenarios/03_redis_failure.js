// scenarios/03_redis_failure.js
// ------------------------------------------------------------------
// Scenario 3: Redis Failure & Circuit Breaker
//
// Validates the service degrades gracefully when Redis becomes
// unavailable. Tests three phases:
//
//   1. Warm-up: steady load with Redis healthy (establishes baseline)
//   2. Failure: Redis is killed externally, load continues
//   3. Recovery: Redis is restored, circuit breaker closes
//
// IMPORTANT: This test requires external coordination. Redis must be
// killed and restored at specific times during the test. Use the
// companion script `scripts/redis_failure.sh` which:
//   - Waits for the warm-up phase to complete
//   - Kills the Redis connection (iptables DROP or container stop)
//   - Waits for the failure observation period
//   - Restores Redis
//   - Waits for recovery observation
//
// Alternatively, if your Redis is in a container:
//   # In a separate terminal, after ~2 minutes:
//   docker stop cambiumdb-redis-1
//   # Wait 3 minutes, then:
//   docker start cambiumdb-redis-1
//
// Run:
//   k6 run -e BASE_URL=http://cambiumdb:8080 \
//          -e API_KEY_READER=xxx \
//          scenarios/03_redis_failure.js
// ------------------------------------------------------------------

import { sleep } from "k6";
import { Trend, Counter, Rate, Gauge } from "k6/metrics";
import { CONFIG } from "../shared/config.js";
import {
  readContent,
  writeContent,
  healthCheck,
  checkRead,
} from "../shared/client.js";
import { fastZipfianDocId, generateDocumentJson } from "../shared/data.js";

// --------------- Custom metrics ---------------

const readLatency = new Trend("circuit_read_latency_ms", true);
const writeLatency = new Trend("circuit_write_latency_ms", true);
const readErrors = new Rate("circuit_read_error_rate");
const writeErrors = new Rate("circuit_write_error_rate");
const healthStatus = new Gauge("circuit_health_status");

// Phase tracking via custom metrics for post-analysis
const phaseGauge = new Gauge("circuit_test_phase");
// 1 = warm-up, 2 = redis down, 3 = recovery

// --------------- k6 options ---------------

export const options = {
  scenarios: {
    // Constant load throughout — the interesting part is how latency
    // and error rates change across phases, not throughput scaling.
    steady_reads: {
      executor: "constant-arrival-rate",
      rate: 100,
      timeUnit: "1s",
      duration: "8m",
      preAllocatedVUs: 150,
      maxVUs: 300,
    },
    // Periodic health checks to observe Redis status from service POV
    health_monitor: {
      executor: "constant-arrival-rate",
      rate: 1,
      timeUnit: "1s",
      duration: "8m",
      preAllocatedVUs: 2,
      maxVUs: 5,
      exec: "monitorHealth",
    },
  },
  thresholds: {
    // During warm-up, latency should be normal
    // During failure, latency will spike but errors should be ZERO
    // (service falls back to S3, not errors)
    "circuit_read_error_rate": ["rate<0.005"], // <0.5% errors even during Redis failure
  },
};

// --------------- Setup ---------------

export function setup() {
  // Seed 200 documents so reads have something to return from S3
  // even when Redis is down.
  let seeded = 0;
  for (let i = 1; i <= 200; i++) {
    const docId = `doc_${String(i).padStart(6, "0")}`;
    const path = `docs/${docId}/current.json`;
    const content = generateDocumentJson(docId);

    const res = writeContent(path, content, CONFIG.API_KEY_READER, {
      ttl: 86400,
      writeMode: "write-through",
      contentType: "application/json",
    });
    if (res.status === 200) seeded++;
  }

  console.log(`Seeded ${seeded} documents for circuit breaker test`);
  console.log("");
  console.log("=== MANUAL STEPS REQUIRED ===");
  console.log("At ~2:00: Kill Redis (docker stop cambiumdb-redis-1)");
  console.log("At ~5:00: Restore Redis (docker start cambiumdb-redis-1)");
  console.log("=============================");
  console.log("");

  return { seeded };
}

// --------------- Main test: reads under Redis failure ---------------

export default function (data) {
  // Determine current phase based on elapsed time
  // Phase 1: 0-2min (warm-up, Redis healthy)
  // Phase 2: 2-5min (Redis down, circuit breaker should open)
  // Phase 3: 5-8min (Redis restored, circuit should close)
  const elapsed = __ITER !== undefined ? 0 : 0; // k6 doesn't expose elapsed easily
  // We rely on the phaseGauge being set by health monitor and
  // post-analysis correlating timestamps with phases.

  // Read a document (Zipfian distribution, mostly hitting seeded IDs)
  const docId = fastZipfianDocId(200); // small pool = high cache hit rate when Redis is up
  const path = `docs/${docId}/current.json`;

  const res = readContent(path, CONFIG.API_KEY_READER, {
    operation: "circuit_read",
  });

  readLatency.add(res.timings.duration);

  if (res.status === 200) {
    readErrors.add(false);
  } else if (res.status === 404) {
    // Not found is acceptable (not an error in the circuit breaker sense)
    readErrors.add(false);
  } else {
    readErrors.add(true);
    console.warn(
      `Read failed during circuit test: status=${res.status} ` +
        `duration=${res.timings.duration}ms path=${path}`
    );
  }

  // Also do some writes to verify write-through forced during outage
  if (Math.random() < 0.1) {
    const writePath = `docs/circuit_test_${Math.floor(Math.random() * 100)}/current.json`;
    const content = generateDocumentJson("circuit_test");

    const writeRes = writeContent(
      writePath,
      content,
      CONFIG.API_KEY_READER,
      {
        ttl: 3600,
        writeMode: "write-behind", // service should force write-through when Redis is down
        contentType: "application/json",
      },
      { operation: "circuit_write" }
    );

    writeLatency.add(writeRes.timings.duration);
    writeErrors.add(writeRes.status !== 200);
  }
}

// --------------- Health monitor (separate scenario) ---------------

export function monitorHealth(data) {
  const res = healthCheck();

  if (res.status === 200) {
    try {
      const body = JSON.parse(res.body);
      // Track Redis connection status
      const redisOk = body.redis === "connected" ? 1 : 0;
      healthStatus.add(redisOk);

      if (!redisOk) {
        console.log(
          `[HEALTH] Redis DOWN at ${new Date().toISOString()} — ` +
            `circuit breaker should be open`
        );
        phaseGauge.add(2); // Phase 2: Redis down
      } else {
        phaseGauge.add(1); // Phase 1 or 3: Redis up
      }
    } catch (e) {
      healthStatus.add(0);
    }
  } else {
    healthStatus.add(0);
    console.warn(`[HEALTH] Health check failed: status=${res.status}`);
  }
}

// --------------- Teardown ---------------

export function teardown(data) {
  console.log("");
  console.log("Circuit breaker scenario complete.");
  console.log("");
  console.log("Analysis checklist:");
  console.log(
    "1. circuit_read_latency_ms: should show clear latency jump when Redis died (~6ms → ~40ms)"
  );
  console.log(
    "2. circuit_read_error_rate: should be <0.5% — failures are latency, not errors"
  );
  console.log(
    "3. circuit_health_status: should show Redis transition (1 → 0 → 1)"
  );
  console.log(
    "4. circuit_write_latency_ms: should spike during outage (forced write-through to S3)"
  );
  console.log(
    "5. After Redis restore: latency should return to baseline within 30-60 seconds"
  );
}
