//! The `cambiumdb-demo` commands, kept in the library so tests can call `run` directly.
//!
//! ```text
//! cambiumdb-demo walkthrough --backend <B>
//! cambiumdb-demo bench       --backend <B> --rate <ops/s> --secs <n> --window-ms <w>
//! cambiumdb-demo cold-start  --backend <B> --paths <n> [--ckpt-every <segments>]
//! ```
//!
//! `<B>` is `memory`, `localfs:<dir>` or `s3:<bucket>`. The S3 backend reads its settings from
//! the environment:
//!
//! - `CAMBIUMDB_S3_ENDPOINT`: endpoint URL (for SeaweedFS or MinIO); unset means AWS.
//! - `CAMBIUMDB_S3_REGION`, falling back to `AWS_REGION`, then `us-east-1`.
//! - `CAMBIUMDB_S3_ACCESS_KEY` / `CAMBIUMDB_S3_SECRET_KEY`, falling back to `AWS_ACCESS_KEY_ID` /
//!   `AWS_SECRET_ACCESS_KEY`; unset means the default AWS credential chain.
//! - `CAMBIUMDB_S3_ALLOW_HTTP`: `1` allows plain http (implied by an `http://` endpoint).
//!
//! Each run uses a fresh namespace, so a backend can be reused between runs.
use crate::api::{Engine, OpBuilder};
use bytes::Bytes;
use cambiumdb_core::keys;
use cambiumdb_core::storage::{StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use cambiumdb_storage::s3::{S3Config, S3Storage};
use cambiumdb_storage::{LocalFsStorage, MemoryStorage, Storage};
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

type Res<T> = Result<T, String>;

const USAGE: &str = "usage: cambiumdb-demo <walkthrough|bench|cold-start> --backend <memory|localfs:DIR|s3:BUCKET> [options]\n  bench:      --rate <ops/s> --secs <n> --window-ms <w>\n  cold-start: --paths <n> [--ckpt-every <segments>]";

pub async fn run(args: &[&str], out: &mut dyn Write) -> Res<()> {
    let (cmd, rest) = args.split_first().ok_or(USAGE)?;
    let opts = Opts::parse(rest)?;
    let storage = backend(opts.get("--backend").ok_or("missing --backend")?)?;
    match *cmd {
        "walkthrough" => walkthrough(storage, out).await,
        "bench" => {
            bench(
                storage,
                opts.num("--rate")?,
                opts.num("--secs")?,
                opts.num("--window-ms")?,
                out,
            )
            .await
        }
        "cold-start" => {
            let ckpt = opts.opt_num("--ckpt-every")?;
            cold_start(storage, opts.num("--paths")?, ckpt, out).await
        }
        other => Err(format!("unknown command {other:?}\n{USAGE}")),
    }
}

struct Opts<'a>(Vec<(&'a str, &'a str)>);

impl<'a> Opts<'a> {
    fn parse(args: &[&'a str]) -> Res<Self> {
        let mut v = vec![];
        let mut it = args.iter();
        while let Some(k) = it.next() {
            let val = it.next().ok_or(format!("{k} needs a value"))?;
            v.push((*k, *val));
        }
        Ok(Opts(v))
    }
    fn get(&self, k: &str) -> Option<&'a str> {
        self.0.iter().find(|(n, _)| *n == k).map(|(_, v)| *v)
    }
    fn opt_num(&self, k: &str) -> Res<Option<u64>> {
        self.get(k)
            .map(|v| v.parse().map_err(|_| format!("{k}: not a number: {v}")))
            .transpose()
    }
    fn num(&self, k: &str) -> Res<u64> {
        self.opt_num(k)?.ok_or(format!("missing {k}"))
    }
}

fn backend(spec: &str) -> Res<Arc<dyn Storage>> {
    if spec == "memory" {
        return Ok(Arc::new(MemoryStorage::default()));
    }
    if let Some(dir) = spec.strip_prefix("localfs:") {
        let s = LocalFsStorage::new(dir.into()).map_err(|e| format!("localfs {dir}: {e}"))?;
        return Ok(Arc::new(s));
    }
    if let Some(bucket) = spec.strip_prefix("s3:") {
        let env = |k: &str| std::env::var(k).ok();
        let endpoint = env("CAMBIUMDB_S3_ENDPOINT");
        let allow_http = env("CAMBIUMDB_S3_ALLOW_HTTP").as_deref() == Some("1")
            || endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("http://"));
        let s = S3Storage::new(S3Config {
            bucket: bucket.into(),
            region: env("CAMBIUMDB_S3_REGION")
                .or_else(|| env("AWS_REGION"))
                .unwrap_or_else(|| "us-east-1".into()),
            endpoint,
            allow_http,
            access_key: env("CAMBIUMDB_S3_ACCESS_KEY").or_else(|| env("AWS_ACCESS_KEY_ID")),
            secret_key: env("CAMBIUMDB_S3_SECRET_KEY").or_else(|| env("AWS_SECRET_ACCESS_KEY")),
            express: false,
            request_timeout: Duration::from_secs(10),
        })
        .map_err(|e| format!("s3: {e:?}"))?;
        return Ok(Arc::new(s));
    }
    Err(format!(
        "unknown backend {spec:?} (memory | localfs:<dir> | s3:<bucket>)"
    ))
}

/// A namespace name unused by earlier runs.
fn fresh_ns(prefix: &str) -> String {
    format!("{prefix}-{:08x}", rand::random::<u32>())
}

async fn count_keys(storage: &dyn Storage, prefix: cambiumdb_core::storage::Key) -> Res<usize> {
    match storage.execute(StorageRequest::List { prefix }).await {
        StorageResponse::List(Ok(k)) => Ok(k.len()),
        other => Err(format!("list failed: {other:?}")),
    }
}

fn w(e: std::io::Error) -> String {
    e.to_string()
}

fn put(origin: &str, path: &str, content: &str) -> OpBuilder {
    OpBuilder::new(origin).put(path, Bytes::from(content.to_string()), Metadata::new())
}

async fn walkthrough(storage: Arc<dyn Storage>, out: &mut dyn Write) -> Res<()> {
    let name = fresh_ns("walkthrough");
    let engine = Engine::new(storage, OwnerConfig::default());
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    writeln!(out, "namespace {name}\n").map_err(w)?;

    writeln!(out, "== 1. multi-path commit (one op, one log segment) ==").map_err(w)?;
    let op = put("alice", "notes/a.txt", "a, first draft")
        .put("notes/b.txt", Bytes::from("b"), Metadata::new())
        .put("notes/c.txt", Bytes::from("c"), Metadata::new());
    let first = ns.submit(op).await.map_err(|e| e.to_string())?;
    let Outcome::Committed { seq: v1 } = first else {
        return Err(format!("unexpected outcome {first:?}"));
    };
    writeln!(out, "committed 3 paths atomically at seq {}", v1.0).map_err(w)?;
    for p in ["notes/a.txt", "notes/b.txt", "notes/c.txt"] {
        let v = ns
            .read(p)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing")?;
        writeln!(
            out,
            "  {p}  version {}  {:?}",
            v.version.0,
            String::from_utf8_lossy(&v.content)
        )
        .map_err(w)?;
    }

    writeln!(out, "\n== 2. conflict record (stale VersionIs) ==").map_err(w)?;
    let over = ns
        .submit(put("bob", "notes/a.txt", "a, rewritten by bob"))
        .await
        .map_err(|e| e.to_string())?;
    writeln!(out, "bob overwrites notes/a.txt: {over:?}").map_err(w)?;
    let stale = put("alice", "notes/a.txt", "a, alice's edit")
        .require("notes/a.txt", Requirement::VersionIs(v1));
    let stale_id = stale.id();
    let outcome = ns.submit(stale).await.map_err(|e| e.to_string())?;
    match &outcome {
        Outcome::Conflict { record } => {
            writeln!(
                out,
                "alice requires notes/a.txt at version {}: conflict",
                v1.0
            )
            .map_err(w)?;
            for f in &record.failed {
                writeln!(
                    out,
                    "  failed: {} required {:?}, actual version {} (live: {})",
                    f.path.as_str(),
                    f.required,
                    f.actual.0,
                    f.actual_live
                )
                .map_err(w)?;
            }
        }
        other => return Err(format!("expected a conflict, got {other:?}")),
    }

    writeln!(out, "\n== 3. outcome(op_id) lookup ==").map_err(w)?;
    let id: String = stale_id.0.iter().map(|b| format!("{b:02x}")).collect();
    let found = ns.outcome(stale_id).await.map_err(|e| e.to_string())?;
    if found.as_ref() != Some(&outcome) {
        return Err(format!(
            "outcome lookup returned {found:?}, expected {outcome:?}"
        ));
    }
    writeln!(out, "outcome({id}) = {found:?}").map_err(w)?;
    writeln!(
        out,
        "(a rejected op is remembered too, so a retry never commits twice)"
    )
    .map_err(w)?;

    writeln!(out, "\n== 4. state_at: reading history ==").map_err(w)?;
    let now = ns
        .read("notes/a.txt")
        .await
        .map_err(|e| e.to_string())?
        .ok_or("missing")?;
    writeln!(
        out,
        "now:           notes/a.txt = {:?}",
        String::from_utf8_lossy(&now.content)
    )
    .map_err(w)?;
    let snap = ns.state_at(v1).await.map_err(|e| e.to_string())?;
    let old = snap
        .read("notes/a.txt")
        .await
        .map_err(|e| e.to_string())?
        .ok_or("missing")?;
    if old.content != "a, first draft" || old.content == now.content {
        return Err(format!(
            "state_at({}) did not show the earlier value: got {:?}, now {:?}",
            v1.0,
            String::from_utf8_lossy(&old.content),
            String::from_utf8_lossy(&now.content)
        ));
    }
    writeln!(
        out,
        "state_at({}):  notes/a.txt = {:?}  (version {})",
        v1.0,
        String::from_utf8_lossy(&old.content),
        old.version.0
    )
    .map_err(w)?;
    Ok(())
}

/// The `percent`th percentile (nearest rank) in milliseconds, by integer rank arithmetic.
fn pct(sorted: &[Duration], percent: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (sorted.len() * percent)
        .div_ceil(100)
        .clamp(1, sorted.len());
    sorted[rank - 1].as_secs_f64() * 1e3
}

/// Open-loop load: op `i` is scheduled at `i / rate` and its ack latency is measured from that
/// scheduled time, as in the spike's M3 (so a slow commit cannot hide queueing delay).
async fn bench(
    storage: Arc<dyn Storage>,
    rate: u64,
    secs: u64,
    window_ms: u64,
    out: &mut dyn Write,
) -> Res<()> {
    if rate == 0 || secs == 0 {
        return Err("--rate and --secs must be positive".into());
    }
    let config = OwnerConfig {
        window_us: window_ms * 1000,
        ..OwnerConfig::default()
    };
    let name = fresh_ns("bench");
    let engine = Engine::new(storage.clone(), config);
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    let total = rate * secs;
    let content = Bytes::from(vec![b'x'; 200]);
    let start = tokio::time::Instant::now() + Duration::from_millis(50);
    let mut max_slip = Duration::ZERO;
    let mut tasks = Vec::with_capacity(total as usize);
    for i in 0..total {
        let at = start + Duration::from_secs_f64(i as f64 / rate as f64);
        tokio::time::sleep_until(at).await;
        max_slip = max_slip.max(at.elapsed());
        let ns = ns.clone();
        let content = content.clone();
        tasks.push(tokio::spawn(async move {
            let op = OpBuilder::new("bench").put(&format!("bench/{i}"), content, Metadata::new());
            let r = ns.submit(op).await;
            (at.elapsed(), matches!(r, Ok(Outcome::Committed { .. })))
        }));
    }
    let mut lat = vec![];
    let mut failed = 0u64;
    for t in tasks {
        let (d, ok) = t.await.map_err(|e| e.to_string())?;
        lat.push(d);
        failed += !ok as u64;
    }
    let elapsed = start.elapsed().as_secs_f64();
    lat.sort();
    let segments = count_keys(&*storage, keys::log_prefix(ns.namespace())).await?;
    let committed = total - failed;
    writeln!(
        out,
        "bench: offered {rate} ops/s for {secs} s, window {window_ms} ms, 200 B ops, one writer"
    )
    .map_err(w)?;
    writeln!(
        out,
        "| offered ops/s | W (ms) | ack p50 (ms) | ack p99 (ms) | ack max (ms) | achieved ops/s | segments/s | mean ops/segment |\n|---|---|---|---|---|---|---|---|"
    )
    .map_err(w)?;
    writeln!(
        out,
        "| {rate} | {window_ms} | {:.1} | {:.1} | {:.1} | {:.0} | {:.1} | {:.1} |",
        pct(&lat, 50),
        pct(&lat, 99),
        pct(&lat, 100),
        committed as f64 / elapsed,
        segments as f64 / elapsed,
        committed as f64 / segments.max(1) as f64,
    )
    .map_err(w)?;
    let achieved = committed as f64 / elapsed;
    writeln!(
        out,
        "max schedule slip: {:.1} ms",
        max_slip.as_secs_f64() * 1e3
    )
    .map_err(w)?;
    if achieved < rate as f64 * 0.99 {
        writeln!(
            out,
            "WARNING: achieved {achieved:.0} ops/s is below 99% of the offered {rate} ops/s"
        )
        .map_err(w)?;
    }
    if failed > 0 {
        writeln!(out, "WARNING: {failed} of {total} ops were not committed").map_err(w)?;
    }
    Ok(())
}

/// Writes `paths` entries (100 per op, so 100 paths per segment), drops the engine, then times
/// `open` on a new engine over the same storage.
async fn cold_start(
    storage: Arc<dyn Storage>,
    paths: u64,
    ckpt_every: Option<u64>,
    out: &mut dyn Write,
) -> Res<()> {
    const PER_OP: u64 = 100;
    let mut config = OwnerConfig::default();
    if let Some(n) = ckpt_every {
        config.checkpoint_every_segments = n;
    }
    let name = fresh_ns("coldstart");
    let ns_key = Namespace::new(&name).map_err(|e| e.to_string())?;
    let engine = Engine::new(storage.clone(), config.clone());
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    let t = Instant::now();
    let mut written = 0;
    while written < paths {
        let n = PER_OP.min(paths - written);
        let mut op = OpBuilder::new("cold");
        for i in written..written + n {
            op = op.put(
                &format!("p/{i:09}"),
                Bytes::from(format!("v{i}")),
                Metadata::new(),
            );
        }
        match ns.submit(op).await.map_err(|e| e.to_string())? {
            Outcome::Committed { .. } => {}
            other => return Err(format!("write failed: {other:?}")),
        }
        written += n;
    }
    let write_secs = t.elapsed().as_secs_f64();
    // Checkpoints are written off the commit path; give the last one a moment to land.
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(ns);
    drop(engine);
    let segments = count_keys(&*storage, keys::log_prefix(&ns_key)).await?;
    let ckpts = count_keys(&*storage, keys::ckpt_prefix(&ns_key)).await?;

    let engine = Engine::new(storage, config);
    let t = Instant::now();
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    let open = t.elapsed();
    let probe = format!("p/{:09}", paths.saturating_sub(1));
    let ok = paths == 0 || ns.read(&probe).await.map_err(|e| e.to_string())?.is_some();
    writeln!(
        out,
        "cold-start: {paths} paths in {segments} segments ({write_secs:.1} s to write)"
    )
    .map_err(w)?;
    writeln!(
        out,
        "checkpoint used: {} ({ckpts} checkpoint objects)",
        if ckpts > 0 { "yes" } else { "no" }
    )
    .map_err(w)?;
    let mode = if ckpt_every.is_some() {
        "checkpoints (--ckpt-every)"
    } else {
        "default checkpoint cadence"
    };
    writeln!(
        out,
        "mode: {mode}; recovery used {}",
        if ckpts > 0 {
            "a checkpoint plus log tail"
        } else {
            "full log replay"
        }
    )
    .map_err(w)?;
    writeln!(out, "open time: {:.1} ms", open.as_secs_f64() * 1e3).map_err(w)?;
    writeln!(out, "last path readable after open: {ok}").map_err(w)?;
    if !ok {
        return Err("data missing after reopen".into());
    }
    Ok(())
}
