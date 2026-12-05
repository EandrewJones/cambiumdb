//! The `cambiumdb-demo` commands, kept in the library so tests can call `run` directly.
//!
//! ```text
//! cambiumdb-demo walkthrough --backend <B>
//! cambiumdb-demo bench       --backend <B> --rate <ops/s> --secs <n> --window-ms <w>
//!                             [--preset <latency|balanced|cost>]
//!                             [--checkpoint-ratio <r>] [--checkpoint-max-segments <n>]
//! cambiumdb-demo cold-start  --backend <B> --paths <n> [--tail-segments 100] [--tail-bytes 65536]
//!                             [--repeats 3] [--batch 1000] [--confirm-secs 120]
//!                             [--preset <latency|balanced|cost>]
//! ```
//!
//! `--preset` (default `balanced`) is the base engine configuration. The bucket kind it is
//! resolved for comes from the backend: a bucket named `*--x-s3` is Express, anything else
//! Standard. `bench` then replaces the preset's window with `--window-ms`, and its compactor's
//! checkpoint ratio and segment cap with `--checkpoint-ratio` (a fraction, e.g. `0.5`) and
//! `--checkpoint-max-segments` when given.
//!
//! `cold-start` reproduces the storage spike's M4: it seeds `--paths` paths, waits until a
//! checkpoint covering them is confirmed in storage, writes a tail of `--tail-segments`
//! segments of about `--tail-bytes` each, then opens the namespace `--repeats` times with a
//! fresh engine and reports the open time split by recovery phase, with the median. Seeding and
//! the tail run no compactor, so the confirmed checkpoint (written by a compactor that
//! checkpoints every segment) is the newest; the timed opens run the preset's compactor, as a
//! real open does. Its requests are counted with the owner's, as of when `open` returns.
//!
//! `<B>` is `memory`, `localfs:<dir>` or `s3:<bucket>`. The S3 backend reads its settings from
//! the environment:
//!
//! - `CAMBIUMDB_S3_ENDPOINT`: endpoint URL (for SeaweedFS or MinIO); unset means AWS.
//! - `CAMBIUMDB_S3_REGION`, falling back to `AWS_REGION`, then `us-east-1`.
//! - `CAMBIUMDB_S3_ACCESS_KEY` / `CAMBIUMDB_S3_SECRET_KEY`, falling back to `AWS_ACCESS_KEY_ID` /
//!   `AWS_SECRET_ACCESS_KEY`; unset means the default AWS credential chain.
//! - `AWS_SESSION_TOKEN`: session token for temporary credentials.
//! - `CAMBIUMDB_S3_ALLOW_HTTP`: `1` allows plain http (implied by an `http://` endpoint).
//!
//! A bucket named `*--x-s3` is an S3 Express One Zone directory bucket and uses session auth.
//!
//! Each run uses a fresh namespace, so a backend can be reused between runs.
use crate::api::{BucketKind, Engine, EngineConfig, OpBuilder, Preset};
use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::compactor::CompactorConfig;
use cambiumdb_core::keys;
use cambiumdb_core::storage::{StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use cambiumdb_storage::s3::{is_directory_bucket, S3Config, S3Storage};
use cambiumdb_storage::{LocalFsStorage, MemoryStorage, Storage};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

type Res<T> = Result<T, String>;

const USAGE: &str = "usage: cambiumdb-demo <walkthrough|bench|cold-start> --backend <memory|localfs:DIR|s3:BUCKET> [options]\n  (a bucket named *--x-s3 is an S3 Express directory bucket)\n  bench:      --rate <ops/s> --secs <n> --window-ms <w> [--preset <latency|balanced|cost>] [--checkpoint-ratio <r>] [--checkpoint-max-segments <n>]  (these override the preset's)\n  cold-start: --paths <n> [--preset <latency|balanced|cost>] [--tail-segments 100] [--tail-bytes 65536] [--repeats 3] [--batch 1000] [--confirm-secs 120]";

pub async fn run(args: &[&str], out: &mut dyn Write) -> Res<()> {
    let (cmd, rest) = args.split_first().ok_or(USAGE)?;
    let accepts: &[&str] = match *cmd {
        "walkthrough" => &["--backend"],
        "bench" => &[
            "--backend",
            "--rate",
            "--secs",
            "--window-ms",
            "--preset",
            "--checkpoint-ratio",
            "--checkpoint-max-segments",
        ],
        "cold-start" => &[
            "--backend",
            "--paths",
            "--tail-segments",
            "--tail-bytes",
            "--repeats",
            "--batch",
            "--confirm-secs",
            "--preset",
        ],
        other => return Err(format!("unknown command {other:?}\n{USAGE}")),
    };
    let opts = Opts::parse(rest, accepts)?;
    let backend_spec = opts.get("--backend").ok_or("missing --backend")?;
    let storage = backend(backend_spec)?;
    let base = preset_config(opts.get("--preset"), backend_spec)?;
    match *cmd {
        "walkthrough" => walkthrough(storage, out).await,
        "bench" => {
            bench(
                storage,
                opts.num("--rate")?,
                opts.num("--secs")?,
                opts.num("--window-ms")?,
                Checkpoints {
                    ratio: opts.opt_f64("--checkpoint-ratio")?,
                    max_segments: opts.opt_num("--checkpoint-max-segments")?,
                },
                base,
                out,
            )
            .await
        }
        "cold-start" => {
            let args = ColdStart {
                paths: opts.num("--paths")?,
                tail_segments: opts.opt_num("--tail-segments")?.unwrap_or(100),
                tail_bytes: opts.opt_num("--tail-bytes")?.unwrap_or(65536),
                repeats: opts.opt_num("--repeats")?.unwrap_or(3),
                batch: opts.opt_num("--batch")?.unwrap_or(1000),
                confirm_secs: opts.opt_num("--confirm-secs")?.unwrap_or(120),
            };
            cold_start(storage, args, base, out).await
        }
        _ => unreachable!("commands are matched above"),
    }
}

struct Opts<'a>(Vec<(&'a str, &'a str)>);

impl<'a> Opts<'a> {
    /// `--key value` pairs; a key not in `accepts` is an error.
    fn parse(args: &[&'a str], accepts: &[&str]) -> Res<Self> {
        let mut v = vec![];
        let mut it = args.iter();
        while let Some(k) = it.next() {
            if !accepts.contains(k) {
                return Err(format!("unknown option {k}\n{USAGE}"));
            }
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
    fn opt_f64(&self, k: &str) -> Res<Option<f64>> {
        self.get(k)
            .map(|v| v.parse().map_err(|_| format!("{k}: not a number: {v}")))
            .transpose()
    }
    fn num(&self, k: &str) -> Res<u64> {
        self.opt_num(k)?.ok_or(format!("missing {k}"))
    }
}

/// The engine configuration of `--preset` (default `balanced`) for the backend's bucket kind: a
/// bucket named `*--x-s3` is Express, anything else (including `memory` and `localfs:`) is
/// Standard.
fn preset_config(preset: Option<&str>, backend_spec: &str) -> Res<EngineConfig> {
    let preset = match preset {
        None | Some("balanced") => Preset::Balanced,
        Some("latency") => Preset::LatencyFirst,
        Some("cost") => Preset::CostFirst,
        Some(other) => return Err(format!("unknown preset {other:?} (latency|balanced|cost)")),
    };
    let express = backend_spec
        .strip_prefix("s3:")
        .is_some_and(is_directory_bucket);
    let bucket = if express {
        BucketKind::Express
    } else {
        BucketKind::Standard
    };
    Ok(EngineConfig::preset(preset, bucket))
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
        let s = S3Storage::new(S3Config::from_env(bucket)).map_err(|e| format!("s3: {e:?}"))?;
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
    let engine = Engine::new(storage);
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

/// `bench`'s overrides of the preset's checkpoint trigger.
struct Checkpoints {
    /// The checkpoint ratio as a fraction (0.5 is 500 per-mille).
    ratio: Option<f64>,
    max_segments: Option<u64>,
}

impl Checkpoints {
    fn apply(&self, mut c: CompactorConfig) -> Res<CompactorConfig> {
        if let Some(r) = self.ratio {
            if !(r > 0.0 && r <= 1_000.0) {
                return Err(format!("--checkpoint-ratio must be in (0, 1000], got {r}"));
            }
            c.checkpoint.ratio_permille = (r * 1000.0).round() as u32;
        }
        if let Some(n) = self.max_segments {
            if n == 0 {
                return Err("--checkpoint-max-segments must be positive".into());
            }
            c.checkpoint.max_segments = n;
        }
        Ok(c)
    }
}

/// Open-loop load: op `i` is scheduled at `i / rate` and its ack latency is measured from that
/// scheduled time, as in the spike's M3 (so a slow commit cannot hide queueing delay).
async fn bench(
    storage: Arc<dyn Storage>,
    rate: u64,
    secs: u64,
    window_ms: u64,
    checkpoints: Checkpoints,
    base: EngineConfig,
    out: &mut dyn Write,
) -> Res<()> {
    if rate == 0 || secs == 0 {
        return Err("--rate and --secs must be positive".into());
    }
    let compactor = base.compactor.map(|c| checkpoints.apply(c)).transpose()?;
    let config = EngineConfig {
        owner: OwnerConfig {
            window_us: window_ms * 1000,
            ..base.owner.clone()
        },
        compactor,
        ..base
    };
    let name = fresh_ns("bench");
    let engine = engine_of(storage.clone(), config);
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

/// `cold-start` options; see the module docs.
struct ColdStart {
    paths: u64,
    tail_segments: u64,
    tail_bytes: u64,
    repeats: u64,
    batch: u64,
    confirm_secs: u64,
}

/// Counts the checkpoint Gets and the log segments read (Gets that found the object).
struct CountingStorage {
    inner: Arc<dyn Storage>,
    ckpt_prefix: String,
    log_prefix: String,
    ckpt_gets: AtomicU64,
    log_reads: AtomicU64,
}

#[async_trait::async_trait]
impl Storage for CountingStorage {
    /// The inner client's, uncounted: cold-start reports the owner's recovery reads, and a
    /// seeded compactor reads nothing at open.
    fn independent_client(&self) -> Result<Option<Arc<dyn Storage>>, String> {
        self.inner.independent_client()
    }

    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        let key = match &req {
            StorageRequest::Get { key, .. } => Some(key.as_str().to_string()),
            _ => None,
        };
        let resp = self.inner.execute(req).await;
        if let Some(key) = key {
            if key.starts_with(&self.ckpt_prefix) {
                self.ckpt_gets.fetch_add(1, Ordering::Relaxed);
            } else if key.starts_with(&self.log_prefix)
                && matches!(resp, StorageResponse::Get(Ok(Some(_))))
            {
                self.log_reads.fetch_add(1, Ordering::Relaxed);
            }
        }
        resp
    }
}

/// The highest numbered key under `prefix`, or `None` when there is none.
async fn highest(storage: &dyn Storage, prefix: cambiumdb_core::storage::Key) -> Res<Option<u64>> {
    match storage.execute(StorageRequest::List { prefix }).await {
        StorageResponse::List(Ok(k)) => Ok(k.iter().filter_map(keys::parse_number).max()),
        other => Err(format!("list failed: {other:?}")),
    }
}

/// The newest checkpoint under `prefix` as its segment and key, or `None` when there is none.
async fn newest_checkpoint(
    storage: &dyn Storage,
    prefix: cambiumdb_core::storage::Key,
) -> Res<Option<(u64, cambiumdb_core::storage::Key)>> {
    match storage.execute(StorageRequest::List { prefix }).await {
        StorageResponse::List(Ok(k)) => Ok(k
            .into_iter()
            .filter_map(|key| keys::parse_ckpt(&key).map(|(s, _)| (s.0, key)))
            .max_by_key(|(s, _)| *s)),
        other => Err(format!("list failed: {other:?}")),
    }
}

async fn commit(ns: &crate::api::NamespaceHandle, op: OpBuilder) -> Res<()> {
    match ns.submit(op).await.map_err(|e| e.to_string())? {
        Outcome::Committed { .. } => Ok(()),
        other => Err(format!("write failed: {other:?}")),
    }
}

fn engine_of(storage: Arc<dyn Storage>, config: EngineConfig) -> Engine {
    Engine::with_config(storage, config)
}

/// `base` with no compactor: nothing writes checkpoints.
fn no_compactor(base: &EngineConfig) -> EngineConfig {
    EngineConfig {
        compactor: None,
        ..base.clone()
    }
}

/// `base` with a compactor that checkpoints every segment.
fn checkpoint_every_segment(base: &EngineConfig) -> EngineConfig {
    let c = base.compactor.unwrap_or_default();
    EngineConfig {
        compactor: Some(CompactorConfig {
            checkpoint: CheckpointPolicy {
                min_segments: 1,
                max_segments: 1,
                ..c.checkpoint
            },
            ..c
        }),
        ..base.clone()
    }
}

fn ms(d: Option<Duration>) -> String {
    d.map_or("-".into(), |d| format!("{:.1}", d.as_secs_f64() * 1e3))
}

/// The median of the values present; the mean of the middle two for an even count.
fn median(mut v: Vec<Duration>) -> Option<Duration> {
    v.sort();
    let n = v.len();
    match n {
        0 => None,
        _ if n % 2 == 1 => Some(v[n / 2]),
        _ => Some((v[n / 2 - 1] + v[n / 2]) / 2),
    }
}

/// The spike's M4: seed `paths` paths, confirm a checkpoint covering them, write a tail, then
/// time `repeats` cold opens, each split by recovery phase.
async fn cold_start(
    storage: Arc<dyn Storage>,
    a: ColdStart,
    base: EngineConfig,
    out: &mut dyn Write,
) -> Res<()> {
    const INLINE_MAX: u64 = 16 << 10;
    if a.batch == 0 || a.repeats == 0 {
        return Err("--batch and --repeats must be positive".into());
    }
    let name = fresh_ns("coldstart");
    let ns_key = Namespace::new(&name).map_err(|e| e.to_string())?;

    // 1. Seed, no compactor.
    let t = Instant::now();
    let engine = engine_of(storage.clone(), no_compactor(&base));
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    let mut written = 0;
    while written < a.paths {
        let n = a.batch.min(a.paths - written);
        let mut op = OpBuilder::new("cold");
        for i in written..written + n {
            op = op.put(
                &format!("p/{i:09}"),
                Bytes::from(format!("v{i}")),
                Metadata::new(),
            );
        }
        commit(&ns, op).await?;
        written += n;
    }
    drop(ns);
    drop(engine);
    let seed_secs = t.elapsed().as_secs_f64();

    // 2. One more commit, then wait for the compactor's checkpoint covering it.
    let t = Instant::now();
    let engine = engine_of(storage.clone(), checkpoint_every_segment(&base));
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    commit(&ns, put("cold", "marker", "m")).await?;
    let marker = highest(&*storage, keys::log_prefix(&ns_key))
        .await?
        .ok_or("no log segments after the marker commit")?;
    let deadline = Instant::now() + Duration::from_secs(a.confirm_secs);
    let ckpt_key = loop {
        if let Some((seg, key)) = newest_checkpoint(&*storage, keys::ckpt_prefix(&ns_key)).await? {
            if seg == marker {
                break key;
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "checkpoint covering the seed was not confirmed in {} s",
                a.confirm_secs
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    drop(ns);
    drop(engine);
    let ckpt_secs = t.elapsed().as_secs_f64();
    let ckpt_size = match storage
        .execute(StorageRequest::Get {
            key: ckpt_key,
            range: None,
        })
        .await
    {
        StorageResponse::Get(Ok(Some(b))) => b.len(),
        other => return Err(format!("checkpoint get failed: {other:?}")),
    };

    // 3. The tail: one op per segment, each of inline puts adding up to `tail_bytes`.
    let puts = a.tail_bytes.div_ceil(INLINE_MAX).max(1);
    let engine = engine_of(storage.clone(), no_compactor(&base));
    let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
    for k in 0..a.tail_segments {
        let mut op = OpBuilder::new("cold");
        let mut left = a.tail_bytes;
        for j in 0..puts {
            let len = left.min(INLINE_MAX);
            left -= len;
            op = op.put(
                &format!("t/{k}/{j}"),
                Bytes::from(vec![b't'; len as usize]),
                Metadata::new(),
            );
        }
        commit(&ns, op).await?;
    }
    drop(ns);
    drop(engine);

    writeln!(
        out,
        "cold-start: {} paths, checkpoint {ckpt_size} B, tail {} segments of {} B",
        a.paths, a.tail_segments, a.tail_bytes
    )
    .map_err(w)?;
    writeln!(
        out,
        "seeding: {seed_secs:.1} s to write, {ckpt_secs:.1} s to confirm the checkpoint\n"
    )
    .map_err(w)?;

    // 4. Timed cold opens.
    let mut rows: Vec<[Option<Duration>; 8]> = vec![];
    let mut notes = vec![];
    let mut failure = None;
    for r in 0..a.repeats {
        let counting = Arc::new(CountingStorage {
            inner: storage.clone(),
            ckpt_prefix: keys::ckpt_prefix(&ns_key).as_str().to_string(),
            log_prefix: keys::log_prefix(&ns_key).as_str().to_string(),
            ckpt_gets: AtomicU64::new(0),
            log_reads: AtomicU64::new(0),
        });
        let engine = engine_of(counting.clone(), base.clone());
        let t = Instant::now();
        let ns = engine.open(&name).await.map_err(|e| e.to_string())?;
        let open = t.elapsed();
        let ckpt_gets = counting.ckpt_gets.load(Ordering::Relaxed);
        let log_reads = counting.log_reads.load(Ordering::Relaxed);
        let timings = ns
            .recovery_timings()
            .ok_or(format!("repeat {}: no recovery timings", r + 1))?;
        let required = |p: &str| {
            timings
                .get(p)
                .ok_or(format!("repeat {}: no {p} timing", r + 1))
        };
        let load = required("load_checkpoint")?;
        let probe = required("probe_tail")?;
        let wall = |p: &str| timings.get(p).map(|s| s.wall);
        rows.push([
            wall("claim_epoch"),
            Some(load.wall.saturating_sub(load.in_handle)),
            Some(load.in_handle),
            Some(probe.wall),
            wall("write_fence"),
            wall("check_fence"),
            wall("check_break"),
            Some(open),
        ]);
        notes.push(format!(
            "repeat {}: checkpoint gets: {ckpt_gets}, tail segments read: {log_reads}",
            r + 1
        ));
        if ckpt_gets != 1 && failure.is_none() {
            failure = Some(format!(
                "repeat {}: expected 1 checkpoint get, saw {ckpt_gets}",
                r + 1
            ));
        }
        let mut probes = vec![];
        if a.paths > 0 {
            probes.push(format!("p/{:09}", a.paths - 1));
        }
        if a.tail_segments > 0 {
            probes.push(format!("t/{}/{}", a.tail_segments - 1, puts - 1));
        }
        for p in probes {
            if ns.read(&p).await.map_err(|e| e.to_string())?.is_none() && failure.is_none() {
                failure = Some(format!("repeat {}: {p} missing after open", r + 1));
            }
        }
    }

    // 5. Report.
    writeln!(
        out,
        "| run | claim_epoch (ms) | ckpt list+get (ms) | ckpt decode (ms) | probe_tail (ms) | write_fence (ms) | check_fence (ms) | check_break (ms) | open total (ms) |\n|---|---|---|---|---|---|---|---|---|"
    )
    .map_err(w)?;
    let line = |label: &str, row: &[Option<Duration>; 8]| {
        let cells: Vec<String> = row.iter().map(|d| ms(*d)).collect();
        format!("| {label} | {} |", cells.join(" | "))
    };
    for (r, row) in rows.iter().enumerate() {
        writeln!(out, "{}", line(&(r + 1).to_string(), row)).map_err(w)?;
    }
    let med: [Option<Duration>; 8] =
        std::array::from_fn(|c| median(rows.iter().filter_map(|row| row[c]).collect()));
    writeln!(out, "{}", line("median", &med)).map_err(w)?;
    writeln!(
        out,
        "\nckpt list+get covers the List of ckpt/ as well as the Get; ckpt decode is time inside the owner (decode and index build); check_fence is the fence witness's List of ckpt/; check_break is the break witness's List of sum/, which only an open that meets a broken hash chain makes (`-` otherwise).\nRepeat 1 reads --tail-segments + 1 tail segments (the tail-writing engine's own fence), and each open writes another empty fence segment, so repeat n reads n - 1 more than repeat 1.\n"
    )
    .map_err(w)?;
    for n in notes {
        writeln!(out, "{n}").map_err(w)?;
    }
    match failure {
        Some(f) => Err(f),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn median_of_odd_and_even_counts() {
        let ms = |v: &[u64]| v.iter().map(|&m| Duration::from_millis(m)).collect();
        assert_eq!(median(ms(&[30, 10, 20])), Some(Duration::from_millis(20)));
        assert_eq!(
            median(ms(&[40, 10, 30, 20])),
            Some(Duration::from_millis(25))
        );
        assert_eq!(median(vec![]), None);
    }
}
