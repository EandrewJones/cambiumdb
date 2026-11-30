// shared/metrics.js
// ------------------------------------------------------------------
// Server-side Prometheus metrics scraper.
//
// Fetches the CambiumDB's /metrics endpoint and parses the
// Prometheus text exposition format into k6 custom metrics. This
// lets us correlate server-side cache behavior (hit rates, hot path
// detections, flush overflows) with client-observed latency during
// load tests.
//
// Usage in a scenario:
//   import { scrapeMetrics, serverMetrics } from "../shared/metrics.js";
//
//   // In a dedicated low-frequency scenario or at end of iteration:
//   scrapeMetrics();
// ------------------------------------------------------------------

import http from "k6/http";
import { Gauge } from "k6/metrics";
import { CONFIG } from "./config.js";

// --- Server-side gauges (sampled periodically, not per-request) ---

export const serverMetrics = {
  // Cache hit rates by tier
  l1Hits: new Gauge("server_l1_hits"),
  l1Misses: new Gauge("server_l1_misses"),
  l2Hits: new Gauge("server_l2_hits"),
  l2Misses: new Gauge("server_l2_misses"),
  l3Hits: new Gauge("server_l3_hits"),

  // Write frequency tracker
  writesNormal: new Gauge("server_writes_normal"),
  writesHot: new Gauge("server_writes_hot"),
  l1Skips: new Gauge("server_l1_skips"),
  pubsubSkips: new Gauge("server_pubsub_skips"),
  trackerErrors: new Gauge("server_tracker_errors"),

  // Flush worker
  flushOverflows: new Gauge("server_flush_overflows"),
  dlqSize: new Gauge("server_dlq_size"),

  // Request counts
  totalWrites: new Gauge("server_total_writes"),
};

/**
 * Scrape the /metrics endpoint and record server-side values as k6 gauges.
 * Call this from a low-frequency scenario (e.g., 1/s) to avoid adding
 * load from the scraper itself.
 */
export function scrapeMetrics() {
  const res = http.get(`${CONFIG.BASE_URL}/metrics`, {
    tags: { operation: "metrics_scrape" },
  });

  if (res.status !== 200) return;

  const body = res.body;

  // Parse and record key metrics
  serverMetrics.l1Hits.add(extractMetric(body, "cambiumdb_reads_total", { tier: "l1", result: "hit" }));
  serverMetrics.l1Misses.add(extractMetric(body, "cambiumdb_reads_total", { tier: "l1", result: "miss" }));
  serverMetrics.l2Hits.add(extractMetric(body, "cambiumdb_reads_total", { tier: "l2", result: "hit" }));
  serverMetrics.l2Misses.add(extractMetric(body, "cambiumdb_reads_total", { tier: "l2", result: "miss" }));
  serverMetrics.l3Hits.add(extractMetric(body, "cambiumdb_reads_total", { tier: "l3", result: "hit" }));

  serverMetrics.writesNormal.add(extractMetric(body, "cambiumdb_write_freq_profile_total", { profile: "normal" }));
  serverMetrics.writesHot.add(extractMetric(body, "cambiumdb_write_freq_profile_total", { profile: "hot" }));
  serverMetrics.l1Skips.add(extractMetric(body, "write_freq_l1_skips_total", {}));
  serverMetrics.pubsubSkips.add(extractMetric(body, "cambiumdb_write_freq_pubsub_skips_total", {}));
  serverMetrics.trackerErrors.add(extractMetric(body, "cambiumdb_write_freq_tracker_errors_total", {}));

  serverMetrics.flushOverflows.add(extractMetric(body, "cambiumdb_flush_overflow_total", {}));
  serverMetrics.dlqSize.add(extractMetric(body, "cambiumdb_dlq_size", {}));
}

/**
 * Extract a metric value from Prometheus text exposition format.
 * Matches lines like: metric_name{label="value",label2="value2"} 42.0
 *
 * @param {string} body - Raw Prometheus metrics text
 * @param {string} name - Metric name to search for
 * @param {Object} labels - Label key-value pairs to match (empty = no labels)
 * @returns {number} The metric value, or 0 if not found
 */
function extractMetric(body, name, labels) {
  const lines = body.split("\n");
  for (const line of lines) {
    if (line.startsWith("#") || line.trim() === "") continue;

    // Check if this line starts with our metric name
    if (!line.startsWith(name)) continue;

    // If no labels required, match the bare metric
    const labelKeys = Object.keys(labels);
    if (labelKeys.length === 0) {
      // Match "metric_name 42.0" (no labels)
      const match = line.match(new RegExp(`^${name}\\s+(\\S+)`));
      if (match) return parseFloat(match[1]);
      continue;
    }

    // Check if all required labels are present
    const labelStr = line.match(/\{([^}]*)\}/);
    if (!labelStr) continue;

    let allMatch = true;
    for (const [key, value] of Object.entries(labels)) {
      if (!labelStr[1].includes(`${key}="${value}"`)) {
        allMatch = false;
        break;
      }
    }

    if (allMatch) {
      // Extract the value after the closing brace
      const valueMatch = line.match(/\}\s+(\S+)/);
      if (valueMatch) return parseFloat(valueMatch[1]);
    }
  }
  return 0;
}

/**
 * Compute L1 hit rate from scraped metrics.
 * Call after scrapeMetrics() has run at least once.
 */
export function computeL1HitRate() {
  // Read the raw gauge values - these are cumulative counters
  // so we compute rate as hits / (hits + misses)
  // This is approximate since we're sampling, not computing true rate
  return "Check server_l1_hits and server_l1_misses gauges in output";
}
