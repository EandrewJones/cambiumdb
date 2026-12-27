//! What a configuration costs on S3: `cost_estimate`, the price table and the presets.
//!
//! This is the cost model (`docs/design/2026-12-03-cost-model.md`, cited as "§n") as a pure
//! function, so it builds for wasm and can be embedded where the formulas are explained. It
//! does no I/O and holds no owner state, so it uses `f64` freely. Its float functions come
//! from `libm`, not std, so the results are bit-identical on every target (budgets derived
//! from them are committed as golden files).
//!
//! The presets live here too ([`Preset`]): they are the single source of the values that
//! `EngineConfig::preset` and the simulator's request budget use.

use crate::checkpoint_policy::CheckpointPolicy;
use crate::compactor::CompactorConfig;
use crate::types::OwnerConfig;
use core::num::NonZeroU32;

/// Seconds in a billing month (730 h, as AWS bills).
const MONTH_S: f64 = 2.628e6;
/// Bytes per GB, as the prices are quoted.
const GB: f64 = 1e9;
/// Log bytes per op beyond the value itself (§2: 252 B for a 200 B put).
const ENTRY_OVERHEAD_BYTES: f64 = 52.0;
/// Segment header bytes, h (§2).
const SEGMENT_HEADER_BYTES: f64 = 70.0;
/// Checkpoint bytes per path and per remembered op id (§2).
const CHECKPOINT_BYTES_PER_PATH: f64 = 30.0;
const CHECKPOINT_BYTES_PER_OUTCOME: f64 = 20.0;
/// PUT-class requests per open: LIST `epoch/`, PUT `epoch/`, LIST `ckpt/`, PUT fence, and
/// the fence witness's LIST `trim/` (§8).
const OPEN_PUT_CLASS_REQUESTS: f64 = 5.0;
/// GETs per open besides the checkpoint, the tail and the probe: the newest `epoch/` record,
/// read to check the namespace's log retention setting (retention spec section 3.6.11; none on
/// a namespace's first open, counted anyway).
const OPEN_EPOCH_RECORD_GETS: f64 = 1.0;
/// PUTs per GC pass, one pass per checkpoint with log retention on: the trim marker
/// `trim/<F>-<q>`, put before any delete (§5.4; retention spec section 3.6.3). Its deletes
/// are free.
const GC_MARKER_PUTS: f64 = 1.0;
/// Euler–Mascheroni constant, for H_k.
const EULER_GAMMA: f64 = 0.577_215_664_901_532_9;

/// Which S3 storage class the namespace lives in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketKind {
    /// S3 Standard: dear PUTs, cheap storage, about 26 ms per segment put.
    Standard,
    /// S3 Express One Zone: cheap PUTs, dearer storage and per-byte fees, about 7 ms per put.
    Express,
}

/// A price table, in US dollars.
#[derive(Debug, Clone, PartialEq)]
pub struct Prices {
    pub storage_gb_month: f64,
    /// PUT, COPY, POST and LIST.
    pub put_per_1000: f64,
    /// GET and HEAD (a 404 is billed as a GET).
    pub get_per_1000: f64,
    pub upload_per_gb: f64,
    pub retrieval_per_gb: f64,
}

impl Prices {
    /// US list prices as verified on 2026-12-03 (§2). **Re-check before relying** on any
    /// dollar figure: request counts and bytes are the durable part of the model; dollars are
    /// those counts times these prices.
    pub fn us_list_2026_12(b: BucketKind) -> Prices {
        match b {
            BucketKind::Standard => Prices {
                storage_gb_month: 0.023,
                put_per_1000: 0.005,
                get_per_1000: 0.0004,
                upload_per_gb: 0.0,
                retrieval_per_gb: 0.0,
            },
            BucketKind::Express => Prices {
                storage_gb_month: 0.11,
                put_per_1000: 0.00113,
                get_per_1000: 0.00003,
                upload_per_gb: 0.0032,
                retrieval_per_gb: 0.0006,
            },
        }
    }

    fn put(&self) -> f64 {
        self.put_per_1000 / 1000.0
    }

    fn get(&self) -> f64 {
        self.get_per_1000 / 1000.0
    }
}

/// A named trade-off between latency, recovery time, memory and cost (§10; spec §4 "Presets").
/// `Balanced` is the default configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Preset {
    /// Short window (none on Express, with a 140 PUT/s cap), short recovery tail, a resident
    /// compactor cache and a 60 s fallback poll.
    LatencyFirst,
    /// The defaults.
    Balanced,
    /// 500 ms window, ratio 1 with a 50,000-segment cap, 10 min op window, keep 1, 1 h poll.
    CostFirst,
}

impl Preset {
    /// The owner's configuration for this preset on this bucket kind.
    pub fn owner_config(self, bucket: BucketKind) -> OwnerConfig {
        let d = OwnerConfig::default();
        match self {
            Preset::Balanced => d,
            Preset::LatencyFirst => {
                // W = 0 is unsafe for cost without a rate cap (§3); 140/s is Express's
                // measured ceiling (spec item 14).
                let (window_us, max_put_rate) = match bucket {
                    BucketKind::Standard => (10_000, None),
                    BucketKind::Express => (0, Some(140)),
                };
                OwnerConfig {
                    window_us,
                    max_put_rate,
                    epoch_check_every: NonZeroU32::MIN,
                    op_retention_ms: 3_600_000,
                    ..d
                }
            }
            Preset::CostFirst => OwnerConfig {
                window_us: 500_000,
                op_retention_ms: 600_000,
                epoch_check_every: NonZeroU32::new(16).expect("16 is nonzero"),
                ..d
            },
        }
    }

    /// The compactor's checkpoint trigger and thinning for this preset.
    pub fn checkpoint_policy(self) -> CheckpointPolicy {
        let d = CheckpointPolicy::default();
        match self {
            Preset::Balanced => d,
            Preset::LatencyFirst => CheckpointPolicy {
                max_segments: 1_000,
                keep_checkpoints: 2,
                ..d
            },
            Preset::CostFirst => CheckpointPolicy {
                ratio_permille: 1_000,
                max_segments: 50_000,
                keep_checkpoints: 1,
                ..d
            },
        }
    }

    /// The compactor's fallback poll (microseconds): 60 s, 300 s or 1 h.
    pub fn fallback_poll_us(self) -> u64 {
        match self {
            Preset::LatencyFirst => 60_000_000,
            Preset::Balanced => 300_000_000,
            Preset::CostFirst => 3_600_000_000,
        }
    }

    /// The compactor's configuration for this preset: its checkpoint policy and fallback poll,
    /// with the defaults for the rest.
    pub fn compactor_config(self) -> CompactorConfig {
        CompactorConfig {
            checkpoint: self.checkpoint_policy(),
            fallback_poll_us: self.fallback_poll_us(),
            ..CompactorConfig::default()
        }
    }

    /// The compactor's resident index budget on a host with `ram_bytes` of memory: RAM/8 for
    /// latency-first, 0 (transient builds only) otherwise.
    pub fn compactor_memory_bytes(self, ram_bytes: u64) -> u64 {
        match self {
            Preset::LatencyFirst => ram_bytes / 8,
            Preset::Balanced | Preset::CostFirst => 0,
        }
    }
}

/// What `cost_estimate` models.
#[derive(Debug, Clone, PartialEq)]
pub struct CostInputs {
    /// λ: ops/s offered to each busy namespace (Poisson arrivals).
    pub ops_per_s: f64,
    /// P: live paths per namespace.
    pub live_paths: u64,
    /// Bytes per put value. Values over `owner.inline_threshold` become blobs.
    pub value_bytes: u64,
    /// n: open namespaces.
    pub namespaces: u64,
    /// Fraction of the namespaces that are open but idle; the rest each take `ops_per_s`.
    pub idle_fraction: f64,
    /// Opens per namespace per month.
    pub opens_per_month: f64,
    /// L: segment put latency, s.
    pub put_latency_s: f64,
    /// GET latency, s (the recovery tail's probe rounds).
    pub get_latency_s: f64,
    /// Which bucket the inputs describe. Informational: `cost_estimate` never reads it; the
    /// prices come from `prices`, and the bucket's owner tuning from `owner`
    /// (`Preset::owner_config`).
    pub bucket: BucketKind,
    pub prices: Prices,
    pub owner: OwnerConfig,
    /// The compactor's checkpoint trigger and thinning (`Preset::checkpoint_policy`).
    pub checkpoint: CheckpointPolicy,
    /// `Some` when a compactor writes the checkpoints (PR 2): its fallback poll, µs. `None`
    /// models the owner checkpointing from its own index (no polls, no checkpoint GETs).
    pub fallback_poll_us: Option<u64>,
    /// The compactor's resident index budget (`Preset::compactor_memory_bytes`). Above 0 the
    /// namespace's index is taken to stay resident, so a checkpoint needs no build reads;
    /// at 0 every checkpoint is built transiently (spec §2, cost model §5.2).
    pub compactor_memory_bytes: u64,
    /// Log retention on: the log below the oldest kept checkpoint is deleted except pins.
    pub log_retention: bool,
}

/// `cost_estimate`'s result. Dollar fields are $/month over all `namespaces`.
#[derive(Debug, Clone, PartialEq)]
pub struct CostBreakdown {
    /// k, for a busy namespace.
    pub ops_per_segment: f64,
    /// s, for a busy namespace.
    pub segments_per_s: f64,
    /// Segment PUTs.
    pub commit_puts: f64,
    /// The successor check: one GET of `epoch/<e+1>` per `epoch_check_every` segments.
    pub successor_checks: f64,
    /// One PUT per value over the inline threshold.
    pub blob_puts: f64,
    /// Upload bytes of segments, blobs and checkpoints (Express only).
    pub upload_bytes: f64,
    /// A LIST of `ckpt/` and a PUT per checkpoint, and with log retention the GC pass's trim
    /// marker PUT.
    pub checkpoint_puts: f64,
    /// The kept checkpoints; with thinning off, a month's checkpoint bytes, added each month.
    pub checkpoint_storage: f64,
    /// The compactor's GETs (with retrieval bytes): the read-back of each checkpoint, and
    /// for a transient build the previous checkpoint and the tail; plus its fallback polls.
    pub compactor_gets: f64,
    /// The requests and retrieval bytes of opens (§8).
    pub opens: f64,
    /// The log: with retention, pinned plus the retained window; without, a month of log,
    /// added each month.
    pub log_storage: f64,
    pub total: f64,
    /// Approximate mean ack latency, s.
    pub ack_p50_s: f64,
    /// The longest replay on open, s: a `checkpoint_max_segments` tail.
    pub worst_recovery_tail_s: f64,
}

/// The monthly cost and the latency of a configuration under a workload (§3 to §8).
pub fn cost_estimate(i: &CostInputs) -> CostBreakdown {
    let o = &i.owner;
    let p = &i.prices;
    let lambda = i.ops_per_s.max(0.0);
    let n = i.namespaces as f64;
    let busy = n * (1.0 - i.idle_fraction.clamp(0.0, 1.0));
    let paths = i.live_paths as f64;

    // §3, group commit. Freezes are at least W apart (the windows do not overlap) and at
    // least L apart (one put in flight). `max_put_rate` spaces freezes from the last freeze,
    // as the in-flight put does, so it acts as a floor on L.
    let w = o.window_us as f64 / 1e6;
    let l = match o.max_put_rate {
        Some(rate) if rate > 0 => i.put_latency_s.max(1.0 / f64::from(rate)),
        _ => i.put_latency_s,
    };
    let k = if w >= l {
        1.0 + lambda * w
    } else {
        lambda * l + libm::exp(-lambda * (l - w))
    };
    let s = lambda / k;

    // Log bytes per op (b) and per segment.
    let blob = i.value_bytes > u64::from(o.inline_threshold);
    let value = i.value_bytes as f64;
    let entry = ENTRY_OVERHEAD_BYTES + if blob { 0.0 } else { value };
    let segment = SEGMENT_HEADER_BYTES + k * entry;

    // §4, the ratio trigger with its caps. C = 30·P + 20·N_out, N_out = min(λT, max_outcomes).
    let retention_s = o.op_retention_ms as f64 / 1e3;
    let outcomes = (lambda * retention_s).min(o.max_outcomes as f64);
    let c = CHECKPOINT_BYTES_PER_PATH * paths + CHECKPOINT_BYTES_PER_OUTCOME * outcomes;
    let cp = &i.checkpoint;
    let ratio = f64::from(cp.ratio_permille) / 1000.0;
    let segments_per_checkpoint = (ratio * c / segment)
        .max(cp.min_segments as f64)
        .min(cp.max_segments as f64)
        .max(1.0);
    let f = s / segments_per_checkpoint;

    let per_busy = busy * MONTH_S;
    let commit_puts = per_busy * s * p.put();
    let successor_checks = per_busy * s / f64::from(o.epoch_check_every.get()) * p.get();
    let blob_puts = if blob {
        per_busy * lambda * p.put()
    } else {
        0.0
    };
    let upload_per_s = s * segment + if blob { lambda * value } else { 0.0 } + f * c;
    let upload_bytes = per_busy * upload_per_s / GB * p.upload_per_gb;
    // Per checkpoint: its `List ckpt/` and PUT, and with log retention the GC pass's trim
    // marker PUT (§5.4; retention spec section 3.6.3).
    let checkpoint_requests = if i.log_retention {
        2.0 + GC_MARKER_PUTS
    } else {
        2.0
    };
    let checkpoint_puts = per_busy * f * checkpoint_requests * p.put();

    // §5.1 and §5.2, as the spec builds them. Every checkpoint is read back after its put
    // (spec, "Calls made without asking" 6). A resident compactor follows the log from the
    // notices' bytes, so that is all. A transient one also GETs the previous checkpoint and
    // every tail segment since it to build the index: one more GET of C per checkpoint and
    // one GET per segment. Polls run once per `fallback_poll_us` per open namespace.
    let compactor_gets = match i.fallback_poll_us {
        Some(poll_us) => {
            let get_c = p.get() + c / GB * p.retrieval_per_gb;
            let get_segment = p.get() + segment / GB * p.retrieval_per_gb;
            let per_s = if i.compactor_memory_bytes > 0 {
                f * get_c
            } else {
                f * 2.0 * get_c + s * get_segment
            };
            let polls = MONTH_S / (poll_us.max(1) as f64 / 1e6);
            per_busy * per_s + n * polls * p.get()
        }
        None => 0.0,
    };

    // §8: an open reads the newest epoch record, the checkpoint and the tail (on average half
    // the segments between checkpoints), plus a probe window of misses.
    let mean_tail = segments_per_checkpoint / 2.0;
    let probe = f64::from(o.probe_window.max(1));
    let open = OPEN_PUT_CLASS_REQUESTS * p.put()
        + (OPEN_EPOCH_RECORD_GETS + 1.0 + mean_tail + 1.0 + probe) * p.get()
        + (c + mean_tail * segment) / GB * p.retrieval_per_gb;
    let opens = n * i.opens_per_month * open;

    // §6, storage. Thinning keeps N checkpoints (0 counts as 1; `u32::MAX` is off).
    let keep = match cp.keep_checkpoints {
        u32::MAX => None,
        keep => Some(f64::from(keep.max(1))),
    };
    let storage = p.storage_gb_month / GB;
    let checkpoint_storage = match keep {
        Some(keep) => n * keep * c * storage,
        None => per_busy * f * c * storage,
    };
    let log_storage = if i.log_retention {
        // Pinned ≈ H_k × live inline bytes under uniform overwrites, plus the window between
        // the oldest kept checkpoint and the head, plus live blobs.
        let pinned = harmonic(k) * paths * entry;
        let interval_s = if f > 0.0 { 1.0 / f } else { 0.0 };
        let window = keep.unwrap_or(1.0) * interval_s * lambda * entry;
        let blobs = if blob { paths * value } else { 0.0 };
        n * (pinned + blobs) * storage + busy * window * storage
    } else {
        per_busy * (s * segment + if blob { lambda * value } else { 0.0 }) * storage
    };

    let total = commit_puts
        + successor_checks
        + blob_puts
        + upload_bytes
        + checkpoint_puts
        + checkpoint_storage
        + compactor_gets
        + opens
        + log_storage;

    // §3, ack latency: the batch's first op (1 in k) waits the window; the others wait about
    // half a freeze interval. Then the put; a blob adds its own put before it (§9).
    let blob_put_s = if blob { i.put_latency_s } else { 0.0 };
    let ack_p50_s = i.put_latency_s + blob_put_s + w / k + (1.0 - 1.0 / k) * w.max(l) / 2.0;

    // §8: ⌈(tail + window) / window⌉ probe rounds of one GET each.
    let worst_tail = cp.max_segments as f64;
    let worst_recovery_tail_s = libm::ceil((worst_tail + probe) / probe) * i.get_latency_s;

    CostBreakdown {
        ops_per_segment: k,
        segments_per_s: s,
        commit_puts,
        successor_checks,
        blob_puts,
        upload_bytes,
        checkpoint_puts,
        checkpoint_storage,
        compactor_gets,
        opens,
        log_storage,
        total,
        ack_p50_s,
        worst_recovery_tail_s,
    }
}

/// H_k, the k-th harmonic number, for real k ≥ 1 (asymptotic expansion, at least 1).
fn harmonic(k: f64) -> f64 {
    let k = k.max(1.0);
    (libm::log(k) + EULER_GAMMA + 1.0 / (2.0 * k) - 1.0 / (12.0 * k * k)).max(1.0)
}
