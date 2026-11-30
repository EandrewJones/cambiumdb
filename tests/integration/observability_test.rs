use super::common::{self, find_metrics, parse_prometheus_text};
use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
use cambiumdb_server::transport::grpc::proto::{ReadRequest, WriteRequest};

#[tokio::test]
async fn metrics_endpoint_returns_prometheus_text() {
    let svc = common::start_service().await;
    let client = common::client();

    // Do a write and read to generate metrics
    client
        .put(format!("{}/v1/objects/test/metrics.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("test data for metrics")
        .send()
        .await
        .unwrap();

    client
        .get(format!("{}/v1/objects/test/metrics.txt", svc.addr))
        .send()
        .await
        .unwrap();

    let resp = client
        .get(format!("{}/metrics", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    // The metrics endpoint should return valid prometheus text format
    // After a write and read, we expect counters to be present
    assert!(
        body.contains("cambiumdb_writes_total") || body.contains("cambiumdb_reads_total"),
        "metrics body should contain cambiumdb counters, got: {body}"
    );
}

#[tokio::test]
async fn health_check_returns_component_status() {
    let svc = common::start_service().await;
    let client = common::client();

    let resp = client
        .get(format!("{}/health", svc.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "ok");
    assert_eq!(body["redis"], "connected");
    assert_eq!(body["s3"], "reachable");
}

#[tokio::test]
async fn metrics_increment_on_http_requests() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write content
    client
        .put(format!("{}/v1/objects/obs/counter.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("counter test")
        .send()
        .await
        .unwrap();

    // Read content
    client
        .get(format!("{}/v1/objects/obs/counter.txt", svc.addr))
        .send()
        .await
        .unwrap();

    let resp = client
        .get(format!("{}/metrics", svc.addr))
        .send()
        .await
        .unwrap();
    let body = resp.text().await.unwrap();

    // Verify request counters are tracked
    assert!(
        body.contains("cambiumdb_http_requests_total"),
        "should have request counter in metrics output"
    );
}

/// Helper: sum count values for a given metric name filtered by labels.
fn sum_count(
    samples: &[common::MetricSample],
    name: &str,
    transport: &str,
    key: &str,
    key_value: &str,
) -> f64 {
    find_metrics(samples, name)
        .iter()
        .filter(|s| {
            s.labels.get("transport").map(|v| v.as_str()) == Some(transport)
                && s.labels.get(key).map(|v| v.as_str()) == Some(key_value)
        })
        .map(|s| s.value)
        .sum()
}

async fn fetch_metrics(client: &reqwest::Client, addr: &str) -> Vec<common::MetricSample> {
    let resp = client.get(format!("{addr}/metrics")).send().await.unwrap();
    parse_prometheus_text(&resp.text().await.unwrap())
}

#[tokio::test]
async fn histogram_read_latency_structure() {
    let svc = common::start_service().await;
    let client = common::client();

    // Write a piece of content so reads can hit
    client
        .put(format!("{}/v1/objects/hist/read.txt", svc.addr))
        .header("content-type", "text/plain")
        .body("histogram read test")
        .send()
        .await
        .unwrap();

    // Snapshot before
    let before = fetch_metrics(&client, &svc.addr).await;
    let before_count = sum_count(
        &before,
        "cambiumdb_request_duration_seconds_count",
        "http",
        "method",
        "GET",
    );

    // 5 reads: 3 hits, 2 misses
    for _ in 0..3 {
        client
            .get(format!("{}/v1/objects/hist/read.txt", svc.addr))
            .send()
            .await
            .unwrap();
    }
    for _ in 0..2 {
        let _ = client
            .get(format!("{}/v1/objects/hist/nonexistent.txt", svc.addr))
            .send()
            .await
            .unwrap();
    }

    let after = fetch_metrics(&client, &svc.addr).await;
    let after_count = sum_count(
        &after,
        "cambiumdb_request_duration_seconds_count",
        "http",
        "method",
        "GET",
    );
    let delta = after_count - before_count;
    assert!(
        delta >= 5.0,
        "expected at least 5 new HTTP GET requests, got {delta}"
    );

    // Find _sum samples — latency should be > 0
    let total_sum = sum_count(
        &after,
        "cambiumdb_request_duration_seconds_sum",
        "http",
        "method",
        "GET",
    );
    assert!(total_sum > 0.0, "expected positive sum, got {total_sum}");

    // Verify custom bucket boundaries exist (e.g. 0.005 for 5ms)
    let bucket_samples: Vec<_> = find_metrics(&after, "cambiumdb_request_duration_seconds_bucket")
        .into_iter()
        .filter(|s| {
            s.labels.get("transport").map(|v| v.as_str()) == Some("http")
                && s.labels.get("method").map(|v| v.as_str()) == Some("GET")
                && s.labels.get("status").map(|v| v.as_str()) == Some("200")
        })
        .collect();
    assert!(
        !bucket_samples.is_empty(),
        "expected histogram buckets for HTTP GET 200"
    );

    // Check custom 5ms bucket exists
    let has_5ms_bucket = bucket_samples
        .iter()
        .any(|s| s.labels.get("le").map(|v| v.as_str()) == Some("0.005"));
    assert!(
        has_5ms_bucket,
        "expected custom 5ms (0.005) bucket boundary"
    );

    // Check +Inf bucket matches _count for the 200 status
    let inf_bucket = bucket_samples
        .iter()
        .find(|s| s.labels.get("le").map(|v| v.as_str()) == Some("+Inf"));
    assert!(inf_bucket.is_some(), "expected +Inf bucket");
    let count_200 = sum_count(
        &after,
        "cambiumdb_request_duration_seconds_count",
        "http",
        "method",
        "GET",
    ) - find_metrics(&after, "cambiumdb_request_duration_seconds_count")
        .iter()
        .filter(|s| {
            s.labels.get("transport").map(|v| v.as_str()) == Some("http")
                && s.labels.get("method").map(|v| v.as_str()) == Some("GET")
                && s.labels.get("status").map(|v| v.as_str()) != Some("200")
        })
        .map(|s| s.value)
        .sum::<f64>();
    assert_eq!(
        inf_bucket.unwrap().value,
        count_200,
        "+Inf bucket should equal _count for status=200"
    );

    // Verify buckets are monotonically non-decreasing
    let mut prev = 0.0_f64;
    for sample in &bucket_samples {
        assert!(
            sample.value >= prev,
            "bucket values should be monotonically non-decreasing"
        );
        prev = sample.value;
    }
}

#[tokio::test]
async fn histogram_write_latency_tracks_mode() {
    let svc = common::start_service().await;
    let client = common::client();

    // Snapshot before
    let before = fetch_metrics(&client, &svc.addr).await;
    let before_through = sum_count(
        &before,
        "cambiumdb_write_duration_seconds_count",
        "http",
        "mode",
        "through",
    );
    let before_behind = sum_count(
        &before,
        "cambiumdb_write_duration_seconds_count",
        "http",
        "mode",
        "behind",
    );

    // 3 write-through writes
    for i in 0..3 {
        client
            .put(format!("{}/v1/objects/hist/wt{i}.txt", svc.addr))
            .header("content-type", "text/plain")
            .body(format!("write-through {i}"))
            .send()
            .await
            .unwrap();
    }

    // 2 write-behind writes
    for i in 0..2 {
        client
            .put(format!("{}/v1/objects/hist/wb{i}.txt", svc.addr))
            .header("content-type", "text/plain")
            .header("x-write-mode", "write-behind")
            .body(format!("write-behind {i}"))
            .send()
            .await
            .unwrap();
    }

    let after = fetch_metrics(&client, &svc.addr).await;

    // Check write-through delta (>= because other tests may write concurrently)
    let through_delta = sum_count(
        &after,
        "cambiumdb_write_duration_seconds_count",
        "http",
        "mode",
        "through",
    ) - before_through;
    assert!(
        through_delta >= 3.0,
        "expected at least 3 new write-through writes, got {through_delta}"
    );

    // Check write-behind delta
    let behind_delta = sum_count(
        &after,
        "cambiumdb_write_duration_seconds_count",
        "http",
        "mode",
        "behind",
    ) - before_behind;
    assert!(
        behind_delta >= 2.0,
        "expected at least 2 new write-behind writes, got {behind_delta}"
    );

    // Both should have positive sum
    let through_sum = sum_count(
        &after,
        "cambiumdb_write_duration_seconds_sum",
        "http",
        "mode",
        "through",
    );
    assert!(
        through_sum > 0.0,
        "expected positive through sum, got {through_sum}"
    );

    let behind_sum = sum_count(
        &after,
        "cambiumdb_write_duration_seconds_sum",
        "http",
        "mode",
        "behind",
    );
    assert!(
        behind_sum > 0.0,
        "expected positive behind sum, got {behind_sum}"
    );
}

#[tokio::test]
async fn grpc_requests_are_instrumented() {
    let svc = common::start_service().await;
    let client = common::client();

    let mut grpc_client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // gRPC write
    grpc_client
        .write(WriteRequest {
            path: "grpc/hist/test.txt".to_string(),
            content: b"grpc histogram test".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0, // WRITE_THROUGH
        })
        .await
        .unwrap();

    // gRPC read
    grpc_client
        .read(ReadRequest {
            path: "grpc/hist/test.txt".to_string(),
            no_cache: false,
            max_stale_seconds: None,
        })
        .await
        .unwrap();

    // Fetch metrics from the HTTP endpoint (shared metrics handle)
    let resp = client
        .get(format!("{}/metrics", svc.addr))
        .send()
        .await
        .unwrap();
    let body = resp.text().await.unwrap();
    let samples = parse_prometheus_text(&body);

    // Verify gRPC read histogram
    let grpc_read_count: Vec<_> =
        find_metrics(&samples, "cambiumdb_request_duration_seconds_count")
            .into_iter()
            .filter(|s| {
                s.labels.get("transport").map(|v| v.as_str()) == Some("grpc")
                    && s.labels.get("method").map(|v| v.as_str()) == Some("Read")
            })
            .collect();
    assert!(
        !grpc_read_count.is_empty(),
        "expected gRPC Read histogram count"
    );
    assert!(
        grpc_read_count[0].value > 0.0,
        "expected gRPC Read count > 0"
    );

    // Verify gRPC write histogram
    let grpc_write_count: Vec<_> = find_metrics(&samples, "cambiumdb_write_duration_seconds_count")
        .into_iter()
        .filter(|s| {
            s.labels.get("transport").map(|v| v.as_str()) == Some("grpc")
                && s.labels.get("mode").map(|v| v.as_str()) == Some("through")
        })
        .collect();
    assert!(
        !grpc_write_count.is_empty(),
        "expected gRPC write-through histogram count"
    );
    assert!(
        grpc_write_count[0].value > 0.0,
        "expected gRPC write count > 0"
    );

    // Verify gRPC request counters (validates the counter gap fix)
    let grpc_counters: Vec<_> = find_metrics(&samples, "cambiumdb_http_requests_total")
        .into_iter()
        .filter(|s| s.labels.get("transport").map(|v| v.as_str()) == Some("grpc"))
        .collect();
    assert!(
        !grpc_counters.is_empty(),
        "expected http_requests_total counters for transport=grpc"
    );
}
