// scenarios/02_hot_read_workload.js
// ------------------------------------------------------------------
// Scenario 2: Hot Read Workload
//
// Simulates stateless web handlers reading hot JSON documents.
// High-throughput, read-dominated, with a Zipfian access distribution
// (top 5% of documents get ~50% of reads, simulating popular documents).
//
// Mix: 80% single reads, 20% batch reads (search result hydration).
// Target: 200 req/s sustained, spike to 500 req/s.
//
// Run:
//   k6 run -e BASE_URL=http://cambiumdb:8080 \
//          -e API_KEY_READER=xxx \
//          scenarios/02_hot_read_workload.js
// ------------------------------------------------------------------

import { sleep } from "k6";
import { Trend, Counter, Rate, Gauge } from "k6/metrics";
import { CONFIG } from "../shared/config.js";
import {
  readContent,
  readBatch,
  writeContent,
  checkRead,
  checkBatchRead,
} from "../shared/client.js";
import { fastZipfianDocId, generateDocumentJson } from "../shared/data.js";
import { scrapeMetrics } from "../shared/metrics.js";

// --------------- Custom metrics ---------------

const singleReadLatency = new Trend("doc_single_read_latency_ms", true);
const batchReadLatency = new Trend("doc_batch_read_latency_ms", true);
const allReadLatency = new Trend("doc_all_read_latency_ms", true);
const readErrors = new Rate("doc_read_error_rate");
const cacheHits = new Counter("doc_cache_hits");
const cacheMisses = new Counter("doc_cache_misses");

// --------------- k6 options ---------------

export const options = {
  scenarios: {
    doc_reads: {
      executor: "ramping-arrival-rate",
      startRate: 20,
      timeUnit: "1s",
      preAllocatedVUs: 200,
      maxVUs: 600,
      stages: [
        { duration: "1m", target: 50 },    // warm up
        { duration: "3m", target: 200 },   // sustain at 10K DAU equivalent
        { duration: "2m", target: 500 },   // spike to stress test
        { duration: "3m", target: 200 },   // back to sustained
        { duration: "1m", target: 0 },     // ramp down
      ],
    },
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
    // HTTP read latency targets from RFC
    "doc_single_read_latency_ms": ["p(50)<8", "p(99)<25"],
    "doc_batch_read_latency_ms": ["p(50)<15", "p(99)<50"],
    "doc_all_read_latency_ms": ["p(50)<10", "p(99)<30"],
    "doc_read_error_rate": ["rate<0.01"],
    // Standard HTTP metrics
    "http_req_duration{operation:doc_single_read}": ["p(95)<20"],
    "http_req_duration{operation:doc_batch_read}": ["p(95)<40"],
  },
};

// --------------- Setup: seed documents into CambiumDB ---------------

export function setup() {
  // Seed a subset of documents so we get a mix of cache hits and misses.
  // Seed the "hot" documents (low IDs in Zipfian) more aggressively.
  const seedCount = Math.min(500, CONFIG.NUM_DOCS);
  let seeded = 0;

  for (let i = 1; i <= seedCount; i++) {
    const docId = `doc_${String(i).padStart(6, "0")}`;
    const path = `docs/${docId}/current.json`;
    const content = generateDocumentJson(docId);

    const res = writeContent(path, content, CONFIG.API_KEY_READER, {
      ttl: 86400,
      writeMode: "write-through",
      contentType: "application/json",
    });

    if (res.status === 200) seeded++;

    // Don't hammer too fast during setup
    if (i % 50 === 0) {
      sleep(0.1);
      console.log(`Seeded ${i}/${seedCount} documents`);
    }
  }

  console.log(`Seeded ${seeded} documents into CambiumDB`);
  return { seedCount };
}

// --------------- Main test ---------------

export default function (data) {
  // 80% single reads, 20% batch reads
  if (Math.random() < 0.8) {
    singleDocRead();
  } else {
    batchDocRead();
  }
}

function singleDocRead() {
  const docId = fastZipfianDocId();
  const path = `docs/${docId}/current.json`;

  const res = readContent(path, CONFIG.API_KEY_READER, {
    operation: "doc_single_read",
  });

  singleReadLatency.add(res.timings.duration);
  allReadLatency.add(res.timings.duration);

  if (res.status === 200) {
    readErrors.add(false);
    // Check if this was likely a cache hit based on latency
    if (res.timings.duration < 5) {
      cacheHits.add(1);
    } else {
      cacheMisses.add(1);
    }
  } else if (res.status === 404) {
    // Not found is expected for unseeded documents — not an error
    readErrors.add(false);
    cacheMisses.add(1);
  } else {
    readErrors.add(true);
    console.warn(
      `Single read failed: status=${res.status} path=${path}`
    );
  }
}

function batchDocRead() {
  // Simulate a page that renders 10-20 documents
  const batchSize = 10 + Math.floor(Math.random() * 11);
  const paths = [];
  for (let i = 0; i < batchSize; i++) {
    const docId = fastZipfianDocId();
    paths.push(`docs/${docId}/current.json`);
  }

  const res = readBatch(paths, CONFIG.API_KEY_READER, {
    operation: "doc_batch_read",
  });

  batchReadLatency.add(res.timings.duration);
  allReadLatency.add(res.timings.duration);

  if (res.status === 200) {
    readErrors.add(false);

    // Count found vs not-found in batch results
    try {
      const data = JSON.parse(res.body);
      if (data.objects) {
        const found = data.objects.filter((o) => o.found).length;
        cacheHits.add(found);
        cacheMisses.add(batchSize - found);
      }
    } catch (e) {
      // JSON parse failed, still count as successful HTTP request
    }
  } else {
    readErrors.add(true);
    console.warn(`Batch read failed: status=${res.status}`);
  }
}

// --------------- Metrics scraper (separate scenario) ---------------

export function scrapeServerMetrics() {
  scrapeMetrics();
}

// --------------- Teardown ---------------

export function teardown(data) {
  console.log("Hot-read workload scenario complete.");
  console.log(
    "Check doc_single_read_latency_ms and doc_batch_read_latency_ms."
  );
  console.log(
    "Compare cache_hits vs cache_misses to verify L1/L2 effectiveness."
  );
  console.log(
    "Check server_l1_hits / server_l1_misses for server-side cache hit rate."
  );
}
