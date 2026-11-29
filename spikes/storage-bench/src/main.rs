//! Storage measurement spike: latency, create-only contention, group commit, cold start.
//! Each subcommand prints a JSON document and optionally writes it to --out.

use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_config::BehaviorVersion;
use aws_credential_types::Credentials;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client;
use bytes::Bytes;
use clap::{Parser, Subcommand};
use futures::stream::{self, StreamExt};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, Barrier};

#[derive(Parser, Clone)]
struct Conn {
    /// S3 endpoint URL. Omit to use the real AWS endpoint for the region.
    #[arg(long, env = "BENCH_ENDPOINT", default_value = "http://localhost:8333")]
    endpoint: String,
    #[arg(long, env = "BENCH_REGION", default_value = "us-east-1")]
    region: String,
    #[arg(long, env = "BENCH_BUCKET", default_value = "grovefs")]
    bucket: String,
    /// Use this AWS profile's credentials (and do not use static keys). Intended for a later AWS run.
    #[arg(long, env = "BENCH_AWS_PROFILE")]
    aws_profile: Option<String>,
    #[arg(long, env = "BENCH_ACCESS_KEY", default_value = "dev")]
    access_key: String,
    #[arg(long, env = "BENCH_SECRET_KEY", default_value = "dev")]
    secret_key: String,
    /// Path-style addressing (needed by SeaweedFS/MinIO; leave off for AWS).
    #[arg(long, env = "BENCH_PATH_STYLE", default_value_t = true, action = clap::ArgAction::Set)]
    path_style: bool,
    /// Pass an empty string to target the real AWS endpoint (`--endpoint ""`).
    #[arg(long, default_value = "")]
    run_id: String,
    /// Write JSON results here as well as stdout.
    #[arg(long)]
    out: Option<String>,
}

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    conn: Conn,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Verify If-None-Match / If-Match are enforced at all.
    Check,
    /// M1: PUT/GET latency by size and condition.
    M1 {
        #[arg(long, default_value_t = 300)]
        n: usize,
        #[arg(long, default_value_t = 30)]
        warmup: usize,
        /// Object sizes in bytes.
        #[arg(long, value_delimiter = ',', default_values_t = [4096usize, 262144, 4194304])]
        sizes: Vec<usize>,
    },
    /// M2: K writers race to create the same keys; exactly one must win.
    M2 {
        #[arg(long, value_delimiter = ',', default_values_t = [2usize, 4, 8])]
        k: Vec<usize>,
        #[arg(long, default_value_t = 200)]
        keys: usize,
        /// Keys raced concurrently (independent groups of K writers).
        #[arg(long, default_value_t = 1)]
        lanes: usize,
    },
    /// M3: group commit simulation with one owner.
    M3 {
        #[arg(long, value_delimiter = ',', default_values_t = [100u64, 1000, 5000])]
        rates: Vec<u64>,
        #[arg(long, value_delimiter = ',', default_values_t = [0u64, 10, 50, 100])]
        windows_ms: Vec<u64>,
        #[arg(long, default_value_t = 20)]
        secs: u64,
        #[arg(long, default_value_t = 200)]
        op_bytes: usize,
    },
    /// M4: cold start (checkpoint load + tail replay).
    M4 {
        #[arg(long, value_delimiter = ',', default_values_t = [10_000usize, 100_000, 1_000_000])]
        p: Vec<usize>,
        #[arg(long, default_value_t = 100)]
        tail_segments: usize,
        #[arg(long, default_value_t = 65536)]
        segment_bytes: usize,
        #[arg(long, default_value_t = 16)]
        concurrency: usize,
        #[arg(long, default_value_t = 3)]
        repeats: usize,
    },
}

// ---------------------------------------------------------------- plumbing

async fn make_client(c: &Conn) -> Client {
    let mut loader = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(c.region.clone()))
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(60))
                .build(),
        );
    if let Some(p) = &c.aws_profile {
        loader = loader.profile_name(p);
    } else if c.endpoint.is_empty() {
        // Real AWS: use the default credential chain (instance role, env, ...).
    } else {
        loader = loader.credentials_provider(Credentials::new(
            &c.access_key,
            &c.secret_key,
            None,
            None,
            "bench-static",
        ));
    }
    if !c.endpoint.is_empty() {
        loader = loader.endpoint_url(&c.endpoint);
    }
    let cfg = loader.load().await;
    let s3cfg = aws_sdk_s3::config::Builder::from(&cfg)
        .force_path_style(c.path_style && !c.endpoint.is_empty())
        .build();
    Client::from_conf(s3cfg)
}

fn status_of<E>(e: &SdkError<E, aws_sdk_s3::config::http::HttpResponse>) -> Option<u16> {
    e.raw_response().map(|r| r.status().as_u16())
}

#[derive(Debug, Clone, PartialEq)]
enum Put {
    Created(Option<String>),
    Exists(u16),
    Err(String),
}

#[derive(Clone, Copy)]
enum Cond<'a> {
    None,
    Absent,
    Match(&'a str),
}

async fn put(client: &Client, bucket: &str, key: &str, body: Bytes, cond: Cond<'_>) -> Put {
    let mut r = client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body));
    match cond {
        Cond::None => {}
        Cond::Absent => r = r.if_none_match("*"),
        Cond::Match(e) => r = r.if_match(e),
    }
    match r.send().await {
        Ok(o) => Put::Created(o.e_tag().map(|s| s.to_string())),
        Err(e) => match status_of(&e) {
            Some(s @ (409 | 412)) => Put::Exists(s),
            s => Put::Err(format!("status={:?} {}", s, aws_sdk_s3::error::DisplayErrorContext(&e))),
        },
    }
}

async fn get(client: &Client, bucket: &str, key: &str) -> Result<Bytes, String> {
    let o = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .map_err(|e| format!("{}", aws_sdk_s3::error::DisplayErrorContext(&e)))?;
    o.body
        .collect()
        .await
        .map(|b| b.into_bytes())
        .map_err(|e| e.to_string())
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

#[derive(Serialize, Default, Clone)]
struct Stats {
    count: usize,
    min_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    mean_ms: f64,
}

fn stats(v: &[f64]) -> Stats {
    if v.is_empty() {
        return Stats::default();
    }
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let q = |p: f64| s[(((s.len() as f64) * p).ceil() as usize).clamp(1, s.len()) - 1];
    Stats {
        count: s.len(),
        min_ms: s[0],
        p50_ms: q(0.50),
        p95_ms: q(0.95),
        p99_ms: q(0.99),
        max_ms: *s.last().unwrap(),
        mean_ms: s.iter().sum::<f64>() / s.len() as f64,
    }
}

/// Deterministic incompressible-ish payload.
fn payload(len: usize, seed: u64) -> Bytes {
    let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1;
    let mut v = Vec::with_capacity(len + 8);
    while v.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.truncate(len);
    Bytes::from(v)
}

fn run_id(c: &Conn) -> String {
    if !c.run_id.is_empty() {
        return c.run_id.clone();
    }
    format!("{}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs())
}

fn emit(c: &Conn, v: &Value) {
    let s = serde_json::to_string_pretty(v).unwrap();
    if let Some(p) = &c.out {
        std::fs::write(p, &s).expect("write --out");
    }
    println!("{s}");
}

fn meta(c: &Conn, name: &str, rid: &str) -> Value {
    json!({
        "measurement": name, "run_id": rid, "endpoint": if c.endpoint.is_empty() { "aws-default" } else { &c.endpoint },
        "region": c.region, "bucket": c.bucket, "aws_profile": c.aws_profile,
        "unix_time": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs(),
    })
}

// ---------------------------------------------------------------- check

async fn check(c: &Conn) -> Value {
    let cl = make_client(c).await;
    let k = format!("check/{}/obj", run_id(c));
    let first = put(&cl, &c.bucket, &k, payload(100, 1), Cond::Absent).await;
    let second = put(&cl, &c.bucket, &k, payload(100, 2), Cond::Absent).await;
    let etag = match &first {
        Put::Created(Some(e)) => e.clone(),
        _ => String::new(),
    };
    let wrong = put(&cl, &c.bucket, &k, payload(100, 3), Cond::Match("\"deadbeef\"")).await;
    let right = put(&cl, &c.bucket, &k, payload(100, 4), Cond::Match(&etag)).await;
    let ok = first == Put::Created(Some(etag.clone()))
        && matches!(second, Put::Exists(_))
        && matches!(wrong, Put::Exists(_))
        && matches!(right, Put::Created(_));
    json!({"first_create": format!("{first:?}"), "second_create_must_fail": format!("{second:?}"),
           "if_match_wrong_must_fail": format!("{wrong:?}"), "if_match_right_must_succeed": format!("{right:?}"),
           "preconditions_enforced": ok})
}

// ---------------------------------------------------------------- M1

async fn m1(c: &Conn, n: usize, warmup: usize, sizes: Vec<usize>) -> Value {
    let rid = run_id(c);
    let cl = make_client(c).await;
    let mut results = vec![];
    for size in sizes {
        let body = payload(size, size as u64);
        let mut row = json!({"size_bytes": size});
        // Unconditional PUT, new keys.
        // Create-only PUT, new keys.
        for (name, cond_kind) in [("put_unconditional", 0), ("put_if_none_match", 1)] {
            let mut lat = vec![];
            let mut errs = 0;
            for i in 0..(warmup + n) {
                let key = format!("m1/{rid}/{name}/{size}/{i:06}");
                let t = Instant::now();
                let r = put(&cl, &c.bucket, &key, body.clone(), if cond_kind == 0 { Cond::None } else { Cond::Absent }).await;
                let d = ms(t.elapsed());
                if !matches!(r, Put::Created(_)) {
                    errs += 1;
                } else if i >= warmup {
                    lat.push(d);
                }
            }
            row[name] = json!({"stats": stats(&lat), "errors": errs});
        }
        // If-Match chain on one existing object.
        {
            let key = format!("m1/{rid}/put_if_match/{size}");
            let mut etag = match put(&cl, &c.bucket, &key, body.clone(), Cond::None).await {
                Put::Created(Some(e)) => e,
                o => panic!("seed put failed: {o:?}"),
            };
            let mut lat = vec![];
            let mut errs = 0;
            for i in 0..(warmup + n) {
                // Vary content so the ETag actually changes.
                let b = payload(size, 1_000_000 + i as u64);
                let t = Instant::now();
                let r = put(&cl, &c.bucket, &key, b, Cond::Match(&etag)).await;
                let d = ms(t.elapsed());
                match r {
                    Put::Created(Some(e)) => {
                        etag = e;
                        if i >= warmup {
                            lat.push(d);
                        }
                    }
                    _ => errs += 1,
                }
            }
            row["put_if_match"] = json!({"stats": stats(&lat), "errors": errs});
        }
        // GET.
        {
            let key = format!("m1/{rid}/get/{size}");
            put(&cl, &c.bucket, &key, body.clone(), Cond::None).await;
            let mut lat = vec![];
            let mut errs = 0;
            for i in 0..(warmup + n) {
                let t = Instant::now();
                let r = get(&cl, &c.bucket, &key).await;
                let d = ms(t.elapsed());
                match r {
                    Ok(b) if b.len() == size => {
                        if i >= warmup {
                            lat.push(d)
                        }
                    }
                    _ => errs += 1,
                }
            }
            row["get"] = json!({"stats": stats(&lat), "errors": errs});
        }
        eprintln!("m1 size {size} done");
        results.push(row);
    }
    json!({"meta": meta(c, "m1_put_get_latency", &rid), "params": {"n": n, "warmup": warmup}, "results": results})
}

// ---------------------------------------------------------------- M2

#[derive(Clone, Copy, PartialEq, Debug)]
enum Res {
    Won,
    Lost(u16),
    Failed,
}

async fn m2_one_k(c: &Conn, rid: &str, k: usize, keys: usize, lanes: usize) -> Value {
    let lanes = lanes.max(1);
    let mut handles = vec![];
    for lane in 0..lanes {
        let barrier = Arc::new(Barrier::new(k));
        for w in 0..k {
            let c = c.clone();
            let barrier = barrier.clone();
            let rid = rid.to_string();
            handles.push(tokio::spawn(async move {
                let cl = make_client(&c).await;
                let mut out: Vec<(usize, usize, Res, f64, String)> = vec![];
                // This lane handles keys lane, lane+lanes, ...
                let mut i = lane;
                while i < keys {
                    let key = format!("seg/k{k}-{rid}/{i:020}");
                    let token = format!("writer-{w}-key-{i}");
                    let mut body = token.clone().into_bytes();
                    body.resize(512, b'.');
                    barrier.wait().await;
                    let t = Instant::now();
                    let r = put(&cl, &c.bucket, &key, Bytes::from(body), Cond::Absent).await;
                    let d = ms(t.elapsed());
                    let (res, note) = match r {
                        Put::Created(_) => (Res::Won, String::new()),
                        Put::Exists(s) => (Res::Lost(s), String::new()),
                        Put::Err(e) => (Res::Failed, e),
                    };
                    out.push((i, w, res, d, note));
                    i += lanes;
                }
                out
            }));
        }
    }
    let mut all = vec![];
    for h in handles {
        all.extend(h.await.unwrap());
    }
    // Verify each key by reading it back.
    let vcl = make_client(c).await;
    let mut win_lat = vec![];
    let mut lose_lat = vec![];
    let mut violations = vec![];
    let mut status_hist: HashMap<String, usize> = HashMap::new();
    let mut failures = vec![];
    for i in 0..keys {
        let key = format!("seg/k{k}-{rid}/{i:020}");
        let rows: Vec<_> = all.iter().filter(|r| r.0 == i).collect();
        let winners: Vec<usize> = rows.iter().filter(|r| r.2 == Res::Won).map(|r| r.1).collect();
        let failed = rows.iter().filter(|r| r.2 == Res::Failed).count();
        for r in &rows {
            match r.2 {
                Res::Won => win_lat.push(r.3),
                Res::Lost(s) => {
                    lose_lat.push(r.3);
                    *status_hist.entry(s.to_string()).or_default() += 1;
                }
                Res::Failed => failures.push(r.4.clone()),
            }
        }
        let stored = get(&vcl, &c.bucket, &key).await.ok().map(|b| {
            String::from_utf8_lossy(&b).trim_end_matches('.').to_string()
        });
        let expect = winners.first().map(|w| format!("writer-{w}-key-{i}"));
        let ok = winners.len() == 1 && stored == expect && failed == 0;
        if !ok {
            violations.push(json!({"key_index": i, "winners": winners, "failed_requests": failed, "stored_token": stored}));
        }
    }
    json!({
        "k": k, "keys": keys, "lanes": lanes,
        "winner_latency": stats(&win_lat), "loser_latency": stats(&lose_lat),
        "loser_status_codes": status_hist,
        "keys_with_zero_or_multiple_winners_or_mismatch": violations.len(),
        "violations": violations,
        "failed_request_count": failures.len(), "failed_request_samples": failures.iter().take(3).collect::<Vec<_>>(),
    })
}

async fn m2(c: &Conn, ks: Vec<usize>, keys: usize, lanes: usize) -> Value {
    let rid = run_id(c);
    let mut res = vec![];
    for k in ks {
        let t = Instant::now();
        let r = m2_one_k(c, &rid, k, keys, lanes).await;
        eprintln!("m2 k={k} done in {:.1}s", t.elapsed().as_secs_f64());
        res.push(r);
    }
    json!({"meta": meta(c, "m2_create_only_contention", &rid), "results": res})
}

// ---------------------------------------------------------------- M3

async fn m3_cell(c: &Conn, rid: &str, rate: u64, window_ms: u64, secs: u64, op_bytes: usize) -> Value {
    let cl = make_client(c).await;
    let (tx, mut rx) = mpsc::unbounded_channel::<Instant>();
    let start = Instant::now();
    let dur = Duration::from_secs(secs);

    // Submitter: schedule op n at start + n/rate, sending all due ops per wakeup.
    let submitter = tokio::spawn(async move {
        let mut n: u64 = 0;
        loop {
            let due = start + Duration::from_secs_f64(n as f64 / rate as f64);
            if due.duration_since(start) >= dur {
                break;
            }
            tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
            // Latency is measured from the scheduled submit time (open-loop, no coordinated omission).
            while start + Duration::from_secs_f64(n as f64 / rate as f64) <= Instant::now()
                && Duration::from_secs_f64(n as f64 / rate as f64) < dur
            {
                let _ = tx.send(start + Duration::from_secs_f64(n as f64 / rate as f64));
                n += 1;
            }
        }
        n
    });

    let bucket = c.bucket.clone();
    let rid = rid.to_string();
    let owner = tokio::spawn(async move {
        let mut seq: u64 = 0;
        let mut ack_lat: Vec<f64> = vec![];
        let mut ack_in_window = 0u64;
        let mut seg_sizes: Vec<usize> = vec![];
        let mut put_lat: Vec<f64> = vec![];
        let mut errors = 0u64;
        let hard_stop = start + dur + Duration::from_secs(15);
        loop {
            // Wait for at least one op.
            let first = match rx.recv().await {
                Some(t) => t,
                None => break,
            };
            let mut batch = vec![first];
            if window_ms > 0 {
                tokio::time::sleep(Duration::from_millis(window_ms)).await;
            }
            while let Ok(t) = rx.try_recv() {
                batch.push(t);
            }
            let mut body = Vec::with_capacity(batch.len() * op_bytes);
            for (i, _) in batch.iter().enumerate() {
                body.extend_from_slice(&payload(op_bytes, seq * 1_000_000 + i as u64));
            }
            let body = Bytes::from(body);
            let key = format!("seg/m3-{rid}/{seq:020}");
            let t = Instant::now();
            let r = put(&cl, &bucket, &key, body, Cond::Absent).await;
            let done = Instant::now();
            put_lat.push(ms(done - t));
            if matches!(r, Put::Created(_)) {
                seg_sizes.push(batch.len());
                for s in &batch {
                    ack_lat.push(ms(done.saturating_duration_since(*s)));
                    if done <= start + dur {
                        ack_in_window += 1;
                    }
                }
                seq += 1;
            } else {
                errors += 1;
            }
            if done > hard_stop {
                break;
            }
        }
        (ack_lat, ack_in_window, seg_sizes, put_lat, errors, seq)
    });
    let submitted = submitter.await.unwrap();
    let (ack_lat, ack_in_window, seg_sizes, put_lat, errors, segs) = owner.await.unwrap();
    let total = start.elapsed().as_secs_f64();
    json!({
        "rate_ops_s": rate, "window_ms": window_ms, "secs": secs, "op_bytes": op_bytes,
        "ops_submitted": submitted, "ops_acked": ack_lat.len(),
        "ops_unacked_at_end": submitted as usize - ack_lat.len(),
        "achieved_ops_s_in_window": ack_in_window as f64 / secs as f64,
        "segments": segs, "segments_per_s": segs as f64 / secs as f64,
        "mean_ops_per_segment": if seg_sizes.is_empty() {0.0} else { seg_sizes.iter().sum::<usize>() as f64 / seg_sizes.len() as f64 },
        "max_ops_per_segment": seg_sizes.iter().max(),
        "ack_latency": stats(&ack_lat), "segment_put_latency": stats(&put_lat),
        "put_errors": errors, "total_wall_s": total,
    })
}

async fn m3(c: &Conn, rates: Vec<u64>, windows: Vec<u64>, secs: u64, op_bytes: usize) -> Value {
    let rid = run_id(c);
    let mut res = vec![];
    for r in &rates {
        for w in &windows {
            let cell = m3_cell(c, &format!("{rid}-r{r}-w{w}"), *r, *w, secs, op_bytes).await;
            eprintln!(
                "m3 R={r} W={w}: p50={:.1} p99={:.1} ops/s={:.0} seg/s={:.1} ops/seg={:.1}",
                cell["ack_latency"]["p50_ms"].as_f64().unwrap(),
                cell["ack_latency"]["p99_ms"].as_f64().unwrap(),
                cell["achieved_ops_s_in_window"].as_f64().unwrap(),
                cell["segments_per_s"].as_f64().unwrap(),
                cell["mean_ops_per_segment"].as_f64().unwrap()
            );
            res.push(cell);
        }
    }
    json!({"meta": meta(c, "m3_group_commit", &rid), "results": res})
}

// ---------------------------------------------------------------- M4

const PATH_LEN: usize = 40;
const LOC_LEN: usize = 16;

fn path_for(i: usize) -> String {
    format!("/ns000/data/d{:07}/file{:011}.bin", i / 100, i)
}

/// Checkpoint: u64 count, then per entry: u16 path_len, path, u64 version, 16 B location.
fn encode_checkpoint(p: usize) -> Bytes {
    let mut b = Vec::with_capacity(8 + p * (2 + PATH_LEN + 8 + LOC_LEN));
    b.extend_from_slice(&(p as u64).to_le_bytes());
    for i in 0..p {
        let path = path_for(i);
        debug_assert_eq!(path.len(), PATH_LEN);
        b.extend_from_slice(&(path.len() as u16).to_le_bytes());
        b.extend_from_slice(path.as_bytes());
        b.extend_from_slice(&(i as u64 + 1).to_le_bytes());
        b.extend_from_slice(&(i as u128).to_le_bytes());
    }
    Bytes::from(b)
}

type Index = HashMap<String, (u64, [u8; LOC_LEN])>;

fn decode_checkpoint(b: &[u8]) -> Index {
    let n = u64::from_le_bytes(b[..8].try_into().unwrap()) as usize;
    let mut idx = Index::with_capacity(n);
    let mut o = 8;
    for _ in 0..n {
        let pl = u16::from_le_bytes(b[o..o + 2].try_into().unwrap()) as usize;
        o += 2;
        let path = String::from_utf8(b[o..o + pl].to_vec()).unwrap();
        o += pl;
        let ver = u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
        o += 8;
        let loc: [u8; LOC_LEN] = b[o..o + LOC_LEN].try_into().unwrap();
        o += LOC_LEN;
        idx.insert(path, (ver, loc));
    }
    idx
}

/// Segment: sequence of ops, each: u16 path_len, path, u64 version, 16 B loc, padding to 200 B.
const OP_LEN: usize = 200;

fn encode_segment(seq: usize, bytes: usize, p: usize) -> Bytes {
    let n = bytes / OP_LEN;
    let mut b = Vec::with_capacity(n * OP_LEN);
    for j in 0..n {
        let start = b.len();
        let path = path_for((seq * 7919 + j * 31) % p.max(1));
        b.extend_from_slice(&(path.len() as u16).to_le_bytes());
        b.extend_from_slice(path.as_bytes());
        b.extend_from_slice(&((seq * 1000 + j) as u64).to_le_bytes());
        b.extend_from_slice(&((seq * 1000 + j) as u128).to_le_bytes());
        b.resize(start + OP_LEN, 0);
    }
    Bytes::from(b)
}

fn replay_segment(idx: &mut Index, b: &[u8]) -> usize {
    let mut n = 0;
    for chunk in b.chunks_exact(OP_LEN) {
        let pl = u16::from_le_bytes(chunk[..2].try_into().unwrap()) as usize;
        let path = String::from_utf8(chunk[2..2 + pl].to_vec()).unwrap();
        let ver = u64::from_le_bytes(chunk[2 + pl..10 + pl].try_into().unwrap());
        let loc: [u8; LOC_LEN] = chunk[10 + pl..10 + pl + LOC_LEN].try_into().unwrap();
        idx.insert(path, (ver, loc));
        n += 1;
    }
    n
}

async fn m4(c: &Conn, ps: Vec<usize>, tail: usize, seg_bytes: usize, conc: usize, repeats: usize) -> Value {
    let rid = run_id(c);
    let cl = make_client(c).await;
    let mut results = vec![];
    for p in ps {
        let ck_key = format!("m4/{rid}/p{p}/checkpoint");
        let tail_prefix = format!("m4/{rid}/p{p}/log/");
        // Setup.
        let t = Instant::now();
        let ck = encode_checkpoint(p);
        let encode_ms = ms(t.elapsed());
        let ck_len = ck.len();
        let t = Instant::now();
        let r = put(&cl, &c.bucket, &ck_key, ck, Cond::Absent).await;
        assert!(matches!(r, Put::Created(_)), "checkpoint put: {r:?}");
        let ck_put_ms = ms(t.elapsed());
        for s in 0..tail {
            let seg = encode_segment(s, seg_bytes, p);
            let r = put(&cl, &c.bucket, &format!("{tail_prefix}{s:020}"), seg, Cond::Absent).await;
            assert!(matches!(r, Put::Created(_)), "segment put: {r:?}");
        }
        eprintln!("m4 P={p} setup done ({} MiB checkpoint)", ck_len >> 20);

        let mut runs = vec![];
        for _ in 0..repeats {
            // Fresh client each repeat so no connection reuse flatters the first GET.
            let cl = make_client(c).await;
            let t = Instant::now();
            let body = get(&cl, &c.bucket, &ck_key).await.expect("get checkpoint");
            let get_ms = ms(t.elapsed());
            let t = Instant::now();
            let mut idx = decode_checkpoint(&body);
            let decode_ms = ms(t.elapsed());
            assert_eq!(idx.len(), p);

            // List tail.
            let t = Instant::now();
            let mut keys = vec![];
            let mut token: Option<String> = None;
            loop {
                let mut rq = cl.list_objects_v2().bucket(&c.bucket).prefix(&tail_prefix);
                if let Some(t) = &token {
                    rq = rq.continuation_token(t);
                }
                let o = rq.send().await.expect("list");
                keys.extend(o.contents().iter().filter_map(|x| x.key().map(String::from)));
                match o.next_continuation_token() {
                    Some(t) => token = Some(t.to_string()),
                    None => break,
                }
            }
            keys.sort();
            let list_ms = ms(t.elapsed());
            assert_eq!(keys.len(), tail);

            // Parallel GET, in order.
            let t = Instant::now();
            let bucket = c.bucket.clone();
            let segs: Vec<Bytes> = stream::iter(keys.iter().cloned())
                .map(|k| {
                    let cl = cl.clone();
                    let bucket = bucket.clone();
                    async move { get(&cl, &bucket, &k).await.expect("get seg") }
                })
                .buffered(conc)
                .collect()
                .await;
            let tail_get_ms = ms(t.elapsed());

            let t = Instant::now();
            let mut ops = 0;
            for s in &segs {
                ops += replay_segment(&mut idx, s);
            }
            let replay_ms = ms(t.elapsed());
            runs.push(json!({
                "checkpoint_get_ms": get_ms, "checkpoint_decode_ms": decode_ms,
                "checkpoint_total_ms": get_ms + decode_ms,
                "tail_list_ms": list_ms, "tail_get_ms": tail_get_ms, "tail_replay_ms": replay_ms,
                "tail_total_ms": list_ms + tail_get_ms + replay_ms,
                "cold_start_total_ms": get_ms + decode_ms + list_ms + tail_get_ms + replay_ms,
                "ops_replayed": ops,
            }));
        }
        let med = |f: &str| {
            let mut v: Vec<f64> = runs.iter().map(|r| r[f].as_f64().unwrap()).collect();
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            v[v.len() / 2]
        };
        results.push(json!({
            "p": p, "checkpoint_bytes": ck_len, "bytes_per_entry": ck_len as f64 / p as f64,
            "checkpoint_encode_ms_setup": encode_ms, "checkpoint_put_ms_setup": ck_put_ms,
            "tail_segments": tail, "segment_bytes": seg_bytes, "concurrency": conc,
            "median_cold_start_total_ms": med("cold_start_total_ms"),
            "median_checkpoint_total_ms": med("checkpoint_total_ms"),
            "median_tail_total_ms": med("tail_total_ms"),
            "runs": runs,
        }));
    }
    json!({"meta": meta(c, "m4_cold_start", &rid), "results": results})
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cli = Cli::parse();
    let c = cli.conn;
    let v = match cli.cmd {
        Cmd::Check => json!({"meta": meta(&c, "check", &run_id(&c)), "result": check(&c).await}),
        Cmd::M1 { n, warmup, sizes } => m1(&c, n, warmup, sizes).await,
        Cmd::M2 { k, keys, lanes } => m2(&c, k, keys, lanes).await,
        Cmd::M3 { rates, windows_ms, secs, op_bytes } => m3(&c, rates, windows_ms, secs, op_bytes).await,
        Cmd::M4 { p, tail_segments, segment_bytes, concurrency, repeats } => {
            m4(&c, p, tail_segments, segment_bytes, concurrency, repeats).await
        }
    };
    emit(&c, &v);
}
