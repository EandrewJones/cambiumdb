//! The request budget (spec section 1.5): a fixed, fault-free workload per preset, the
//! storage model's request counts per 1,000 ops, and the budgets they must stay within.
//!
//! The committed table `budgets/requests.txt` holds every count and its budget. Write it
//! deliberately with `UPDATE_BUDGETS=1 cargo test -p cambiumdb-sim --test request_budget_test`.
use cambiumdb_core::checkpoint_policy::{checkpoint_due, TriggerState};
use cambiumdb_core::cost::{cost_estimate, BucketKind, CostInputs, Preset, Prices};
use cambiumdb_sim::real::{budget_run, trim_budget_run, RequestCounts, BUDGET_IDLE_US, BUDGET_OPS};
use cambiumdb_sim::stepping::ReqOp;
use std::fmt::Write;

const GOLDEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/budgets/requests.txt");
const PRESETS: [(&str, Preset); 3] = [
    ("latency-first", Preset::LatencyFirst),
    ("balanced", Preset::Balanced),
    ("cost-first", Preset::CostFirst),
];
/// The most LISTs a GC pass that is not a sweep may issue: `sum/` then `ckpt/` (spec section
/// 3.2, steady-state passes need no `log/` LIST).
const LISTS_PER_PASS: f64 = 2.0;
/// Headroom over the formula.
const SLACK: f64 = 1.1;
/// Host memory for the preset's compactor budget; only whether it is 0 matters.
const HOST_RAM_BYTES: u64 = 8 << 30;

fn op_name(op: ReqOp) -> &'static str {
    match op {
        ReqOp::Put => "PUT",
        ReqOp::Get => "GET",
        ReqOp::List => "LIST",
        ReqOp::Delete => "DELETE",
    }
}

/// k_model: ops per segment, from `cost_estimate` at the budget workload (1,000 ops/s of
/// small values, S3 Standard's 26.5 ms put).
fn k_model(preset: Preset) -> f64 {
    let bucket = BucketKind::Standard;
    cost_estimate(&CostInputs {
        ops_per_s: 1_000.0,
        live_paths: 16,
        value_bytes: 32,
        namespaces: 1,
        idle_fraction: 0.0,
        opens_per_month: 0.0,
        put_latency_s: 0.0265,
        get_latency_s: 0.022,
        bucket,
        prices: Prices::us_list_2026_12(bucket),
        owner: preset.owner_config(bucket),
        checkpoint: preset.checkpoint_policy(),
        fallback_poll_us: Some(preset.fallback_poll_us()),
        compactor_memory_bytes: preset.compactor_memory_bytes(HOST_RAM_BYTES),
        log_retention: false,
    })
    .ops_per_segment
}

/// Checkpoint PUTs per 1,000 ops the trigger predicts: the model's segments (ops / k_model)
/// of the run's mean size walked through `checkpoint_due`, the first checkpoint against C = 0
/// and the rest against the run's newest checkpoint size.
fn predicted_ckpt_puts_per_1000(preset: Preset, k: f64, run: &RequestCounts) -> f64 {
    let policy = preset.checkpoint_policy();
    let segments = (f64::from(run.ops) / k).floor() as u64;
    let (mut tail_segments, mut tail_bytes, mut c, mut checkpoints) = (0u64, 0u64, 0u64, 0u32);
    for _ in 0..segments {
        tail_segments += 1;
        tail_bytes += run.mean_segment_bytes;
        let due = checkpoint_due(
            &TriggerState {
                tail_segments,
                tail_bytes,
                last_checkpoint_bytes: c,
            },
            &policy,
        );
        if due {
            checkpoints += 1;
            (tail_segments, tail_bytes, c) = (0, 0, run.last_checkpoint_bytes);
        }
    }
    f64::from(checkpoints) * 1000.0 / f64::from(run.ops)
}

/// The successor check's GETs per 1,000 ops: one `Get epoch/<e+1>` with every
/// `epoch_check_every`-th batch put (the first included), so at most the run's log PUTs over
/// N, rounded up. The count of log PUTs includes the open's fence, which carries no check, so
/// this is at most one over. No other `epoch/` GET is counted: the run's only open is the first
/// (which reads no epoch record), and the final owner's open is left out.
fn check_budget_per_1000(preset: Preset, run: &RequestCounts) -> f64 {
    let n = u64::from(
        preset
            .owner_config(BucketKind::Standard)
            .epoch_check_every
            .get(),
    );
    run.count(ReqOp::Put, "log").div_ceil(n) as f64 * 1000.0 / f64::from(BUDGET_OPS)
}

/// 1.1 times the log-PUT prediction, rounded up to whole segments over the run: a run ends
/// mid-window, so it holds up to one more segment than the rate predicts.
fn log_budget_per_1000(predicted_per_1000: f64) -> f64 {
    let whole = SLACK * predicted_per_1000 * f64::from(BUDGET_OPS) / 1000.0;
    (whole - 1e-9).ceil() * 1000.0 / f64::from(BUDGET_OPS)
}

struct Row {
    preset: &'static str,
    op: ReqOp,
    prefix: &'static str,
    per_1000: f64,
    /// The formula budget, `None` for requests with no formula (the golden file pins them).
    formula: Option<f64>,
}

fn rows() -> Vec<Row> {
    let mut out = Vec::new();
    for (name, preset) in PRESETS {
        let run = budget_run(preset, 1);
        let k = k_model(preset);
        for (&(op, prefix), &n) in &run.counts {
            let formula = match (op, prefix) {
                (ReqOp::Put, "log") => Some(log_budget_per_1000(1000.0 / k)),
                (ReqOp::Put, "ckpt") => Some(SLACK * predicted_ckpt_puts_per_1000(preset, k, &run)),
                (ReqOp::Get, "epoch") => Some(check_budget_per_1000(preset, &run)),
                _ => None,
            };
            out.push(Row {
                preset: name,
                op,
                prefix,
                per_1000: n as f64 * 1000.0 / f64::from(BUDGET_OPS),
                formula,
            });
        }
        // Spec section 1.5: once notices exist, a caught-up compactor reads nothing while the
        // namespace is idle, but for its fallback polls (one GET each). The run ends with
        // `BUDGET_IDLE_US` of idle; its `log/` GETs are counted apart, and budgeted at the
        // polls that fit in it: 0 at Balanced (5 min) and CostFirst (1 h), 1 at LatencyFirst
        // (60 s).
        let polls = BUDGET_IDLE_US / preset.fallback_poll_us();
        out.push(Row {
            preset: name,
            op: ReqOp::Get,
            prefix: "log-while-idle",
            per_1000: run.idle_log_gets as f64 * 1000.0 / f64::from(BUDGET_OPS),
            formula: Some(polls as f64 * 1000.0 / f64::from(BUDGET_OPS)),
        });
        // A prefix with a formula budget and no requests is a count of 0, which the table
        // must still show.
        for (op, prefix) in [(ReqOp::Put, "log"), (ReqOp::Put, "ckpt")] {
            if run.count(op, prefix) == 0 {
                let formula = match prefix {
                    "log" => log_budget_per_1000(1000.0 / k),
                    _ => SLACK * predicted_ckpt_puts_per_1000(preset, k, &run),
                };
                out.push(Row {
                    preset: name,
                    op,
                    prefix,
                    per_1000: 0.0,
                    formula: Some(formula),
                });
            }
        }
    }
    // Log retention on (Balanced, keep 2, the trim profile's frequent trigger and a sweep
    // every 3rd pass): every count is a ratchet, and the most LISTs one steady-state pass
    // issued is budgeted at 2. Those last rows count passes and LISTs, not per 1,000 ops.
    let run = trim_budget_run(1);
    for (&(op, prefix), &n) in &run.counts {
        out.push(Row {
            preset: "trim",
            op,
            prefix,
            per_1000: n as f64 * 1000.0 / f64::from(BUDGET_OPS),
            formula: None,
        });
    }
    let gc = run.gc;
    assert!(gc.passes > 0 && gc.sweeps > 0, "{gc:?}");
    for (prefix, value, formula) in [
        ("gc-passes", gc.passes as f64, None),
        ("gc-sweeps", gc.sweeps as f64, None),
        (
            "per-gc-pass-max",
            gc.max_lists_per_pass as f64,
            Some(LISTS_PER_PASS),
        ),
        (
            "per-gc-sweep",
            gc.sweep_lists as f64 / gc.sweeps as f64,
            None,
        ),
    ] {
        out.push(Row {
            preset: "trim",
            op: ReqOp::List,
            prefix,
            per_1000: value,
            formula,
        });
    }
    out.sort_by_key(|r| (r.preset, r.op, r.prefix));
    out
}

/// One line per row: preset, request, prefix, count per 1,000 ops, budget per 1,000 ops. A row
/// with no formula budget is budgeted at its own count, so any increase is deliberate.
fn table(rows: &[Row]) -> String {
    let mut s = String::from(
        "# preset request prefix count_per_1000_ops budget_per_1000_ops\n\
         # budget: PUT log = 1.1 * 1000 / k_model, rounded up to whole segments per run;\n\
         # PUT ckpt = 1.1 * the trigger's prediction;\n\
         # GET epoch = the successor check, one per epoch_check_every log PUTs, rounded up;\n\
         # GET log-while-idle = the fallback polls in the run's final 60 s of idle (0, but 1\n\
         #   at latency-first's 60 s poll): a caught-up compactor reads nothing else;\n\
         # others = their own count (a ratchet). Rewrite with UPDATE_BUDGETS=1.\n\
         # trim: Balanced with log retention (keep 2, a checkpoint every 1-2 segments, a sweep\n\
         #   every 3rd GC pass); LIST gc-passes / gc-sweeps count passes, per-gc-pass-max is\n\
         #   the most LISTs one steady-state pass issued (budget 2), per-gc-sweep the mean\n\
         #   LISTs of a sweep: these four are not per 1,000 ops.\n",
    );
    for r in rows {
        let budget = r.formula.unwrap_or(r.per_1000);
        writeln!(
            s,
            "{} {} {} {:.3} {:.3}",
            r.preset,
            op_name(r.op),
            r.prefix,
            r.per_1000,
            budget
        )
        .unwrap();
    }
    s
}

// The successor check (#15) added the `GET epoch` rows: 30.1, 4.9 and 0.2 per 1,000 ops at
// N = 1, 4 and 16, one per N batch puts. Its gate (a batch freezes only once the previous
// check has answered) and its draws on the shared random stream also moved batch boundaries:
// Balanced writes 19.5 segments per 1,000 ops (was 19.3) and LatencyFirst 30.2 (was 30.4), and
// the ratchet rows that follow segment timing moved with them (Balanced `GET log`, the
// compactor's reads, 12.5 to 12.9; the trim run's GC rows fell slightly).
#[test]
fn requests_within_budget_per_preset() {
    let rows = rows();
    let table = table(&rows);
    println!("{table}");
    for r in &rows {
        if let Some(budget) = r.formula {
            assert!(
                // The table prints three decimals: half a unit in the last place.
                r.per_1000 <= budget + 0.0005,
                "{}: {} {} is {:.3} per 1,000 ops, over its budget {:.3}\n{table}",
                r.preset,
                op_name(r.op),
                r.prefix,
                r.per_1000,
                budget
            );
        }
    }
    if std::env::var_os("UPDATE_BUDGETS").is_some() {
        std::fs::write(GOLDEN, &table).expect("write the golden file");
        return;
    }
    let golden = std::fs::read_to_string(GOLDEN)
        .expect("budgets/requests.txt is missing: run with UPDATE_BUDGETS=1");
    for (got, want) in table.lines().zip(golden.lines()) {
        assert_eq!(
            got, want,
            "request count or budget changed (rewrite deliberately with UPDATE_BUDGETS=1)\n{table}"
        );
    }
    assert_eq!(table.lines().count(), golden.lines().count(), "{table}");
}
