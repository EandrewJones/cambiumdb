# CambiumDB Load Tests

k6 load test suite for CambiumDB. For meaningful latency numbers, run against a deployment with production-like Redis and S3 (or your S3-compatible store). Local emulators are fine for smoke-testing the scripts but produce unrealistic latency profiles.

## Structure

```
tests/load/
├── shared/
│   ├── config.js      # Central configuration + env var overrides
│   ├── client.js      # HTTP client helpers with auth + error handling
│   ├── data.js        # Realistic payload generators (Zipfian, markdown, JSON)
│   └── metrics.js     # Server-side Prometheus metrics scraper
├── scenarios/
│   ├── 01_agent_workload.js       # Agent hydration + flush cycles
│   ├── 02_hot_read_workload.js     # Read-heavy Zipfian document access
│   ├── 03_redis_failure.js        # Circuit breaker validation
│   ├── 04_consistency_validation.js  # Write correctness under load
│   └── 05_noisy_neighbor.js       # Write-frequency detection validation
├── k8s/
│   └── job.yaml                   # K8s Job (kustomize base; overlays/ pick the scenario)
└── README.md
```

## Running on Kubernetes

The load tests run as a k8s Job in the same cluster as CambiumDB (e.g. the `deploy/k8s/overlays/dev` deployment). API keys are injected from a Secret.

### One-time setup

```bash
# 1. Create namespace
kubectl create namespace load-testing

# 2. Create the API key secret. The keys must match clients configured in
#    CAMBIUMDB_AUTH_CLIENTS on the target deployment.
kubectl create secret generic cambiumdb-load-test-keys \
  --from-literal=API_KEY_AGENT="<agent client key>" \
  --from-literal=API_KEY_READER="<reader client key>" \
  -n load-testing

# 3. Upload test scripts as a ConfigMap
cd tests/load
kubectl create configmap cambiumdb-load-tests \
  --from-file=shared/config.js \
  --from-file=shared/client.js \
  --from-file=shared/data.js \
  --from-file=shared/metrics.js \
  --from-file=scenarios/01_agent_workload.js \
  --from-file=scenarios/02_hot_read_workload.js \
  --from-file=scenarios/03_redis_failure.js \
  --from-file=scenarios/04_consistency_validation.js \
  --from-file=scenarios/05_noisy_neighbor.js \
  -n load-testing
```

### Running a scenario

```bash
# Edit SCENARIO env var in the job manifest, or override inline:
kubectl delete job cambiumdb-load-test -n load-testing 2>/dev/null

# Run agent workload
kubectl apply -f k8s/load-test-job.yaml -n load-testing

# Watch output
kubectl logs -f job/cambiumdb-load-test -n load-testing

# Run a different scenario (delete + re-apply with override)
kubectl delete job cambiumdb-load-test -n load-testing
cat k8s/load-test-job.yaml | \
  sed 's/value: "01_agent_workload.js"/value: "05_noisy_neighbor.js"/' | \
  kubectl apply -f - -n load-testing
```

### Updating test scripts

```bash
kubectl delete configmap cambiumdb-load-tests -n load-testing
kubectl create configmap cambiumdb-load-tests \
  --from-file=shared/config.js \
  --from-file=shared/client.js \
  --from-file=shared/data.js \
  --from-file=shared/metrics.js \
  --from-file=scenarios/01_agent_workload.js \
  --from-file=scenarios/02_hot_read_workload.js \
  --from-file=scenarios/03_redis_failure.js \
  --from-file=scenarios/04_consistency_validation.js \
  --from-file=scenarios/05_noisy_neighbor.js \
  -n load-testing
```

## Scenarios

### 1. Agent Workload (`01_agent_workload.js`)

Simulates concurrent agent sessions performing batch read (hydration) and batch write (flush) cycles. Validates the primary agent path.

**What it measures:** batch read/write latency, L1 cache effectiveness within sessions, flush queue behavior under load, server-side cache hit rates.

**Duration:** ~10 minutes. Ramps from 5 to 100 concurrent sessions.

**Pass criteria:**
- Hydration (batch read 3 files): p50 < 15ms, p99 < 50ms
- Flush (batch write 2 files): p50 < 10ms, p99 < 30ms
- Error rate < 1%

### 2. Document Workload (`02_hot_read_workload.js`)

Simulates stateless web handlers reading hot JSON documents. High-throughput, read-dominated, Zipfian access distribution (hot documents get most reads).

**What it measures:** single/batch read latency at scale, cache hit rates (client-side and server-side), L1 effectiveness for hot documents.

**Duration:** ~10 minutes. Ramps from 20 to 500 req/s.

**Pass criteria:**
- Single read: p50 < 8ms, p99 < 25ms
- Batch read: p50 < 15ms, p99 < 50ms
- Error rate < 1%

### 3. Redis Failure (`03_redis_failure.js`)

Validates circuit breaker behavior. Requires **manual Redis kill/restore** during the test.

**What it measures:** latency impact when Redis dies, error rate during fallback, recovery time after Redis returns.

**Duration:** ~8 minutes. Steady 100 req/s throughout.

**Pass criteria:**
- Error rate < 0.5% (service falls back to S3, not errors)
- Latency jumps from ~6ms to ~40ms during outage (expected)
- Latency returns to baseline within 60s of Redis restore

### 4. Consistency Validation (`04_consistency_validation.js`)

Correctness test, not throughput. Validates read-after-write consistency, concurrent writer safety, and conditional write semantics.

**Duration:** ~11 minutes. Four sequential phases.

**Pass criteria:**
- Read-after-write consistency > 99.9%
- Zero version regressions
- Conditional writes correctly reject stale versions (409)

### 5. Noisy Neighbor (`05_noisy_neighbor.js`)

Validates that the write-frequency tracker protects stable content from high-churn scratch files. Runs noisy writers and quiet readers simultaneously.

**What it measures:** quiet reader latency stability under noisy write load, server-side hot-path detections, L1 skip counts, pubsub suppression.

**Duration:** ~8 minutes. 50 noisy agents + 50 req/s quiet reads.

**Pass criteria:**
- Quiet read: p50 < 10ms, p99 < 30ms (stable content stays in L1)
- `server_writes_hot` > 0 (hot paths detected)
- `server_l1_skips` > 0 (hot writes skipping L1)
- `server_pubsub_skips` > 0 (hot writes skipping pubsub)

## Server-Side Metrics

All scenarios (except 03 and 04) include a metrics scraper that samples the service's `/metrics` endpoint once per second. The scraped values are recorded as k6 gauges:

| k6 Gauge | Server Metric | What to Check |
|---|---|---|
| `server_l1_hits` | `cambiumdb_reads_total{tier="l1",result="hit"}` | Should grow during sustained read load |
| `server_l1_misses` | `cambiumdb_reads_total{tier="l1",result="miss"}` | Should be low after warm-up |
| `server_l2_hits` | `cambiumdb_reads_total{tier="l2",result="hit"}` | L2 catches L1 misses |
| `server_writes_hot` | `cambiumdb_write_freq_profile_total{profile="hot"}` | Hot-path detection working |
| `server_l1_skips` | `cambiumdb_write_freq_l1_skips_total` | Hot writes not polluting L1 |
| `server_pubsub_skips` | `cambiumdb_write_freq_pubsub_skips_total` | Hot writes not flooding pubsub |
| `server_flush_overflows` | `cambiumdb_flush_overflow_total` | Channel backpressure → write-through fallback |
| `server_dlq_size` | `cambiumdb_dlq_size` | Should be 0 under normal operation |

## Configuration

Override via environment variables:

| Variable | Default | Description |
|---|---|---|
| `BASE_URL` | `http://cambiumdb.cambiumdb-dev:8080` | Service endpoint |
| `API_KEY_AGENT` | `test-agent-key` | API key for agent client |
| `API_KEY_READER` | `test-reader-key` | API key for the read-heavy client |
| `NUM_DOCS` | `10000` | Size of document ID space for Zipfian distribution |
| `NUM_USERS` | `500` | Size of user ID space for agent sessions |
| `DOC_SIZE_BYTES` | `20000` | Approximate size of generated document JSON |
| `TURNS_PER_SESSION` | `8` | Agent turns per simulated session |

## What to Look For

Beyond pass/fail thresholds:

1. **Latency distribution shape.** Bimodal (cluster at ~3ms and ~40ms) means L1/L2 hits vs S3 misses. Should converge to unimodal as cache warms.

2. **p99 vs p50 ratio.** If p99 is >10x p50, something causes occasional spikes — likely Redis connection pool contention, Tokio task starvation, or load balancer idle-timeout reconnects.

3. **Memory growth over time.** RSS should plateau, not grow linearly.

4. **`server_flush_overflows` > 0 at moderate load** means the flush worker can't keep up and is falling back to write-through. Check `CAMBIUMDB_FLUSH_MAX_CONCURRENT_PUTS` tuning.

5. **`server_writes_hot` staying at 0** during the noisy neighbor test means `CAMBIUMDB_WRITE_FREQ_HOT_THRESHOLD` is too high for your write rate. Lower it.
