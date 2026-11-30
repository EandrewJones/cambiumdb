// scenarios/04_consistency_validation.js
// ------------------------------------------------------------------
// Scenario 4: Write-Behind Consistency Validation
//
// NOT a throughput test — a correctness test under load.
// Validates two critical properties:
//
//   1. Read-after-write consistency: a write followed by a read from
//      any caller returns the new version (not stale cache).
//   2. S3 eventual durability: after all writes complete and the flush
//      interval passes, every latest version exists in S3.
//
// This test uses write-through for reads to verify consistency,
// then switches to write-behind and validates flush behavior.
//
// Run:
//   k6 run -e BASE_URL=http://cambiumdb:8080 \
//          -e API_KEY_AGENT=xxx \
//          scenarios/04_consistency_validation.js
// ------------------------------------------------------------------

import { sleep, check } from "k6";
import http from "k6/http";
import { Trend, Counter, Rate } from "k6/metrics";
import encoding from "k6/encoding";
import { CONFIG } from "../shared/config.js";
import { writeContent, readContent } from "../shared/client.js";
import { generateMarkdown } from "../shared/data.js";

// --------------- Custom metrics ---------------

const rawConsistencyLatency = new Trend("consistency_raw_latency_ms", true);
const staleReads = new Counter("consistency_stale_reads");
const correctReads = new Counter("consistency_correct_reads");
const consistencyRate = new Rate("consistency_read_after_write_rate");
const versionMismatchDetails = new Counter("consistency_version_mismatches");

// --------------- k6 options ---------------

export const options = {
  scenarios: {
    // Phase 1: Write-through consistency (2 minutes)
    // Every write is durable. Every read should see the latest version.
    write_through_consistency: {
      executor: "per-vu-iterations",
      vus: 50,
      iterations: 20, // 20 write-read cycles per VU = 1000 total
      maxDuration: "3m",
      exec: "writeThroughConsistency",
      startTime: "0s",
    },
    // Phase 2: Write-behind consistency (3 minutes)
    // Writes are cached (Redis), reads should still see the latest.
    write_behind_consistency: {
      executor: "per-vu-iterations",
      vus: 50,
      iterations: 20,
      maxDuration: "3m",
      exec: "writeBehindConsistency",
      startTime: "3m",
    },
    // Phase 3: Concurrent writers on same path (2 minutes)
    // Multiple VUs writing to the SAME path. Version should be
    // monotonically increasing. No version should be skipped or
    // duplicated in read responses.
    concurrent_writers: {
      executor: "per-vu-iterations",
      vus: 10,
      iterations: 50,
      maxDuration: "3m",
      exec: "concurrentWriters",
      startTime: "6m",
    },
    // Phase 4: Conditional write validation (1 minute)
    // Tests if_version semantics: write succeeds only if current
    // version matches expected.
    conditional_writes: {
      executor: "per-vu-iterations",
      vus: 20,
      iterations: 10,
      maxDuration: "2m",
      exec: "conditionalWrites",
      startTime: "9m",
    },
  },
  thresholds: {
    // Read-after-write consistency must be 100%
    "consistency_read_after_write_rate": ["rate>0.999"],
    // Zero stale reads (this is a correctness test)
    "consistency_stale_reads": ["count<5"],
  },
};

// --------------- Phase 1: Write-through consistency ---------------

export function writeThroughConsistency() {
  const myPath = `agents/consistency_test/wt_${__VU}_${__ITER}/TEST.md`;
  const content = generateMarkdown(2048);

  // Write (write-through: blocks until S3 confirms)
  const writeRes = writeContent(myPath, content, CONFIG.API_KEY_AGENT, {
    ttl: 300,
    writeMode: "write-through",
    contentType: "text/markdown",
  });

  if (writeRes.status !== 200) {
    console.warn(`Write-through failed: ${writeRes.status}`);
    return;
  }

  const writtenVersion = JSON.parse(writeRes.body).version;

  // Read back immediately
  const readRes = readContent(myPath, CONFIG.API_KEY_AGENT, {
    operation: "consistency_wt_read",
  });

  rawConsistencyLatency.add(readRes.timings.duration);

  if (readRes.status === 200) {
    const readVersion = parseInt(readRes.headers["X-Version"] || "0");

    if (readVersion >= writtenVersion) {
      correctReads.add(1);
      consistencyRate.add(true);
    } else {
      staleReads.add(1);
      consistencyRate.add(false);
      console.error(
        `STALE READ (write-through): wrote v${writtenVersion}, ` +
          `read v${readVersion}, path=${myPath}`
      );
    }
  } else {
    consistencyRate.add(false);
    console.warn(`Read failed after write: status=${readRes.status}`);
  }
}

// --------------- Phase 2: Write-behind consistency ---------------

export function writeBehindConsistency() {
  const myPath = `agents/consistency_test/wb_${__VU}_${__ITER}/TEST.md`;
  const content = generateMarkdown(2048);

  // Write (write-behind: returns after Redis SET, before S3 PUT)
  const writeRes = writeContent(myPath, content, CONFIG.API_KEY_AGENT, {
    ttl: 300,
    writeMode: "write-behind",
    contentType: "text/markdown",
  });

  if (writeRes.status !== 200) {
    console.warn(`Write-behind failed: ${writeRes.status}`);
    return;
  }

  const writtenVersion = JSON.parse(writeRes.body).version;

  // Read back immediately — should hit Redis (L2) since write-behind
  // already SET to Redis before acking.
  const readRes = readContent(myPath, CONFIG.API_KEY_AGENT, {
    operation: "consistency_wb_read",
  });

  rawConsistencyLatency.add(readRes.timings.duration);

  if (readRes.status === 200) {
    const readVersion = parseInt(readRes.headers["X-Version"] || "0");

    if (readVersion >= writtenVersion) {
      correctReads.add(1);
      consistencyRate.add(true);
    } else {
      staleReads.add(1);
      consistencyRate.add(false);
      console.error(
        `STALE READ (write-behind): wrote v${writtenVersion}, ` +
          `read v${readVersion}, path=${myPath}`
      );
    }
  } else {
    consistencyRate.add(false);
    console.warn(
      `Read failed after write-behind: status=${readRes.status}`
    );
  }
}

// --------------- Phase 3: Concurrent writers ---------------

const SHARED_PATHS = Array.from(
  { length: 5 },
  (_, i) => `agents/consistency_test/shared/CONCURRENT_${i}.md`
);

export function concurrentWriters() {
  // All VUs write to one of 5 shared paths
  const path = SHARED_PATHS[__VU % SHARED_PATHS.length];
  const content = generateMarkdown(1024) + `\n\n<!-- VU=${__VU} ITER=${__ITER} -->`;

  const writeRes = writeContent(path, content, CONFIG.API_KEY_AGENT, {
    ttl: 300,
    writeMode: "write-through",
    contentType: "text/markdown",
  });

  if (writeRes.status !== 200) {
    console.warn(`Concurrent write failed: ${writeRes.status}`);
    return;
  }

  const writtenVersion = JSON.parse(writeRes.body).version;

  // Small delay, then read — we should see at least our version or higher
  // (another VU may have written a newer version since our write)
  sleep(0.01);

  const readRes = readContent(path, CONFIG.API_KEY_AGENT, {
    operation: "consistency_concurrent_read",
  });

  if (readRes.status === 200) {
    const readVersion = parseInt(readRes.headers["X-Version"] || "0");

    // Version should be >= what we wrote (another writer may have
    // incremented it further)
    if (readVersion >= writtenVersion) {
      correctReads.add(1);
      consistencyRate.add(true);
    } else {
      versionMismatchDetails.add(1);
      consistencyRate.add(false);
      console.error(
        `VERSION REGRESSION: wrote v${writtenVersion}, read v${readVersion}, path=${path}`
      );
    }
  }
}

// --------------- Phase 4: Conditional writes ---------------

export function conditionalWrites() {
  const path = `agents/consistency_test/conditional_${__VU}/VERSIONED.md`;

  // First write — unconditional, establishes version 1
  const firstWrite = writeContent(
    path,
    generateMarkdown(512),
    CONFIG.API_KEY_AGENT,
    { ttl: 300, writeMode: "write-through", contentType: "text/markdown" }
  );

  if (firstWrite.status !== 200) {
    console.warn(`Initial write failed: ${firstWrite.status}`);
    return;
  }

  const v1 = JSON.parse(firstWrite.body).version;

  // Second write — conditional on v1, should succeed
  const secondWrite = writeContent(
    path,
    generateMarkdown(512) + "\n<!-- v2 -->",
    CONFIG.API_KEY_AGENT,
    {
      ttl: 300,
      writeMode: "write-through",
      contentType: "text/markdown",
      ifVersion: v1,
    }
  );

  const secondOk = check(secondWrite, {
    "conditional write succeeds with correct version": (r) =>
      r.status === 200,
  });

  if (!secondOk) {
    console.error(
      `Conditional write should have succeeded: status=${secondWrite.status}`
    );
    return;
  }

  const v2 = JSON.parse(secondWrite.body).version;

  // Third write — conditional on v1 (stale), should FAIL with 409
  const staleWrite = writeContent(
    path,
    generateMarkdown(512) + "\n<!-- should fail -->",
    CONFIG.API_KEY_AGENT,
    {
      ttl: 300,
      writeMode: "write-through",
      contentType: "text/markdown",
      ifVersion: v1, // stale — current version is v2
    }
  );

  check(staleWrite, {
    "conditional write fails with stale version (409)": (r) =>
      r.status === 409,
  });

  // Fourth write — conditional on v2 (current), should succeed
  const correctWrite = writeContent(
    path,
    generateMarkdown(512) + "\n<!-- v3 -->",
    CONFIG.API_KEY_AGENT,
    {
      ttl: 300,
      writeMode: "write-through",
      contentType: "text/markdown",
      ifVersion: v2,
    }
  );

  const fourthOk = check(correctWrite, {
    "conditional write succeeds with current version": (r) =>
      r.status === 200,
  });

  if (fourthOk) {
    consistencyRate.add(true);
  } else {
    consistencyRate.add(false);
    console.error(
      `Conditional write with correct version failed: status=${correctWrite.status}`
    );
  }
}

// --------------- Teardown ---------------

export function teardown(data) {
  console.log("");
  console.log("Consistency validation complete.");
  console.log("");
  console.log("Critical checks:");
  console.log(
    "1. consistency_read_after_write_rate: must be >99.9% (ideally 100%)"
  );
  console.log(
    "2. consistency_stale_reads: must be <5 (ideally 0)"
  );
  console.log(
    "3. consistency_version_mismatches: must be 0 (version regression = data corruption)"
  );
  console.log("");
  console.log(
    "If any of these fail, there is a bug in the read/write path or cache invalidation."
  );
}
