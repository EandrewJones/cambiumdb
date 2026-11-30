//! Prometheus metrics registration and recording helpers.
//!
//! Call [`init_metrics`] once at startup to install the global Prometheus
//! recorder. The returned [`PrometheusHandle`] is stored in the HTTP app state
//! and rendered at `GET /metrics`.

use metrics::{counter, describe_counter, describe_histogram, histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::sync::OnceLock;

static METRICS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

/// Histogram buckets tuned for sub-10ms latency targets (in seconds).
const HISTOGRAM_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0,
];

/// Initialize the Prometheus metrics exporter and register metric descriptions.
/// Returns a handle that can render the metrics as a Prometheus text exposition.
///
/// Safe to call multiple times — the global recorder is installed only once.
pub fn init_metrics() -> PrometheusHandle {
    METRICS_HANDLE
        .get_or_init(|| {
            let builder = PrometheusBuilder::new();
            let handle = builder
                .set_buckets(HISTOGRAM_BUCKETS)
                .expect("failed to set histogram buckets")
                .install_recorder()
                .expect("failed to install Prometheus recorder");

            describe_counter!("cambiumdb_reads_total", "Total content read operations");
            describe_counter!("cambiumdb_writes_total", "Total content write operations");
            describe_counter!("cambiumdb_http_requests_total", "Total HTTP requests");
            describe_counter!(
                "cambiumdb_dlq_dropped_total",
                "Flush entries dropped (DLQ unavailable)"
            );
            metrics::describe_gauge!("cambiumdb_dlq_size", "Current DLQ size");

            // Flush worker metrics
            describe_counter!(
                "cambiumdb_flush_overflow_total",
                "Write-behind entries that fell back to write-through due to full flush channel"
            );

            // Write frequency tracker metrics
            describe_counter!(
                "cambiumdb_write_freq_profile_total",
                "Writes classified by frequency profile (normal vs hot)"
            );
            describe_counter!(
                "cambiumdb_write_freq_transitions_total",
                "Write frequency profile transitions (hot or cool)"
            );
            describe_counter!(
                "write_freq_l1_skips_total",
                "Writes that skipped L1 insert due to hot profile"
            );
            describe_counter!(
                "cambiumdb_write_freq_pubsub_skips_total",
                "Writes that skipped pubsub due to hot profile"
            );
            describe_counter!(
                "cambiumdb_write_freq_tracker_errors_total",
                "Write frequency tracker Redis errors (fell back to Normal)"
            );
            metrics::describe_gauge!(
                "cambiumdb_write_freq_active_hot_paths",
                "Current number of paths classified as hot"
            );

            describe_histogram!(
                "cambiumdb_request_duration_seconds",
                "Latency of read/query requests by transport, method, and status"
            );
            describe_histogram!(
                "cambiumdb_write_duration_seconds",
                "Latency of write requests by transport, mode, and status"
            );

            handle
        })
        .clone()
}

/// Record a cache read hit/miss for the given tier (l1, l2, l3).
pub fn record_read(tier: &str, result: &str) {
    counter!("cambiumdb_reads_total", "tier" => tier.to_string(), "result" => result.to_string())
        .increment(1);
}

/// Record a write operation with the given mode (through, behind).
pub fn record_write(mode: &str) {
    counter!("cambiumdb_writes_total", "mode" => mode.to_string()).increment(1);
}

/// Record an HTTP/gRPC request with transport, method, and status.
pub fn record_request(transport: &str, method: &str, status: &str) {
    counter!(
        "cambiumdb_http_requests_total",
        "transport" => transport.to_string(),
        "method" => method.to_string(),
        "status" => status.to_string()
    )
    .increment(1);
}

/// Record request latency (reads, deletes, exists, list, batch reads).
pub fn record_request_duration(transport: &str, method: &str, status: &str, duration_seconds: f64) {
    histogram!(
        "cambiumdb_request_duration_seconds",
        "transport" => transport.to_string(),
        "method" => method.to_string(),
        "status" => status.to_string()
    )
    .record(duration_seconds);
}

/// Record a flush channel overflow (write-behind fell back to write-through).
pub fn record_flush_overflow() {
    counter!("cambiumdb_flush_overflow_total").increment(1);
}

/// Record a write frequency profile classification (normal or hot).
pub fn record_write_freq_profile(profile: &str) {
    counter!("cambiumdb_write_freq_profile_total", "profile" => profile.to_string()).increment(1);
}

/// Record a write frequency profile transition (hot or cool).
pub fn record_write_freq_transition(direction: &str) {
    counter!("cambiumdb_write_freq_transitions_total", "direction" => direction.to_string())
        .increment(1);
}

/// Record an L1 skip due to hot profile.
pub fn record_write_freq_l1_skip() {
    counter!("write_freq_l1_skips_total").increment(1);
}

/// Record a pubsub skip due to hot profile.
pub fn record_write_freq_pubsub_skip() {
    counter!("cambiumdb_write_freq_pubsub_skips_total").increment(1);
}

/// Record a write frequency tracker Redis error.
pub fn record_write_freq_tracker_error() {
    counter!("cambiumdb_write_freq_tracker_errors_total").increment(1);
}

/// Set the current number of hot paths (gauge).
pub fn set_write_freq_active_hot_paths(count: f64) {
    metrics::gauge!("cambiumdb_write_freq_active_hot_paths").set(count);
}

/// Record write latency (single writes, batch writes).
pub fn record_write_duration(transport: &str, mode: &str, status: &str, duration_seconds: f64) {
    histogram!(
        "cambiumdb_write_duration_seconds",
        "transport" => transport.to_string(),
        "mode" => mode.to_string(),
        "status" => status.to_string()
    )
    .record(duration_seconds);
}
