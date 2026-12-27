//! `cost_estimate` against the cost model (`docs/design/2026-12-03-cost-model.md`).

use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::compactor::CompactorConfig;
use cambiumdb_core::cost::{cost_estimate, BucketKind, CostBreakdown, CostInputs, Preset, Prices};
use cambiumdb_core::types::OwnerConfig;

const MONTH_S: f64 = 2.628e6;
/// Host memory for the presets' compactor budget; only whether it is 0 matters here.
const HOST_RAM_BYTES: u64 = 8 << 30;

/// Segment PUT latency L: about 26 ms on Standard and 7 ms on Express (cost model §2's
/// symbol table, and the ceilings in §3).
fn put_latency(b: BucketKind) -> f64 {
    match b {
        BucketKind::Standard => 0.026,
        BucketKind::Express => 0.007,
    }
}

/// GET latency for the recovery tail: 20 ms on Standard and 5 ms on Express (cost model §8's
/// check against the cold-start table, and §12's harness profiles).
fn get_latency(b: BucketKind) -> f64 {
    match b {
        BucketKind::Standard => 0.020,
        BucketKind::Express => 0.005,
    }
}

/// The workload of cost model §10's preset table: P = 100,000 live paths, 200 B values,
/// retention plus thinning on. The figures are per namespace-month (§10), so one namespace;
/// each row is a sustained rate λ, so no idle fraction; and §8 and §11 say to keep namespaces
/// open rather than reopening them, so no opens.
fn row(preset: Preset, bucket: BucketKind, ops_per_s: f64) -> CostInputs {
    CostInputs {
        ops_per_s,
        live_paths: 100_000,
        value_bytes: 200,
        namespaces: 1,
        idle_fraction: 0.0,
        opens_per_month: 0.0,
        put_latency_s: put_latency(bucket),
        get_latency_s: get_latency(bucket),
        bucket,
        prices: Prices::us_list_2026_12(bucket),
        owner: preset.owner_config(bucket),
        checkpoint: preset.checkpoint_policy(),
        fallback_poll_us: Some(preset.fallback_poll_us()),
        compactor_memory_bytes: preset.compactor_memory_bytes(HOST_RAM_BYTES),
        log_retention: true,
    }
}

/// §10's figures are request cost; storage is reported apart. They predate the successor
/// check (issue 15), so that is reported apart too.
fn request_cost(c: &CostBreakdown) -> f64 {
    c.total - c.log_storage - c.checkpoint_storage - c.successor_checks
}

fn assert_within_5pct(what: &str, got: f64, published: f64) {
    let err = (got - published).abs() / published;
    assert!(
        err <= 0.05,
        "{what}: estimated {got:.3}, published {published}, off by {:.1}%",
        err * 100.0
    );
}

/// Cost model §10, "Predicted request cost per namespace-month", at λ = 1, 100 and 1,000
/// ops/s, and its worst-recovery-tail column. The cells marked * in the doc were corrected
/// to include the compactor's requests (see the note under its table).
#[test]
fn reproduces_the_preset_table() {
    use BucketKind::{Express, Standard};
    use Preset::{Balanced, CostFirst, LatencyFirst};
    let table: [(BucketKind, Preset, [f64; 3], f64); 6] = [
        (Standard, LatencyFirst, [13.0, 470.0, 506.0], 0.65),
        (Standard, Balanced, [13.5, 237.0, 279.0], 6.3),
        (Standard, CostFirst, [9.5, 28.0, 29.0], 31.0),
        (Express, LatencyFirst, [3.0, 245.0, 453.0], 0.17),
        (Express, Balanced, [2.8, 50.0, 68.0], 1.6),
        (Express, CostFirst, [2.0, 6.3, 11.7], 7.8),
    ];
    for (bucket, preset, dollars, tail_s) in table {
        for (lambda, published) in [1.0, 100.0, 1000.0].into_iter().zip(dollars) {
            let c = cost_estimate(&row(preset, bucket, lambda));
            let what = format!("{bucket:?} {preset:?} at {lambda}/s");
            assert_within_5pct(&what, request_cost(&c), published);
            // §10: "storage is under $0.05/month in every row at this P".
            assert!(
                c.log_storage + c.checkpoint_storage < 0.05,
                "{what}: storage {} + {}",
                c.log_storage,
                c.checkpoint_storage
            );
            assert_within_5pct(&what, c.worst_recovery_tail_s, tail_s);
        }
    }
}

/// Cost model §3: the low-load cycle is W + L, but segments/s never exceeds 1/max(W, L),
/// and a rate cap lowers that ceiling to the cap.
#[test]
fn ceiling_is_one_over_max_w_l() {
    for (window_us, latency_s) in [
        (0, 0.026),
        (10_000, 0.026),
        (50_000, 0.007),
        (500_000, 0.026),
    ] {
        let ceiling = 1.0 / (window_us as f64 / 1e6).max(latency_s);
        let mut prev = 0.0;
        for lambda in [0.1, 1.0, 10.0, 100.0, 1e3, 1e4, 1e5] {
            let mut i = row(Preset::Balanced, BucketKind::Standard, lambda);
            i.owner.window_us = window_us;
            i.put_latency_s = latency_s;
            let c = cost_estimate(&i);
            assert!(
                c.segments_per_s <= ceiling * (1.0 + 1e-9),
                "W={window_us} λ={lambda}"
            );
            assert!(c.segments_per_s >= prev, "segments/s rises with load");
            prev = c.segments_per_s;
        }
        let rel = (prev - ceiling).abs() / ceiling;
        assert!(
            rel < 0.01,
            "W={window_us}: {prev} at λ = 1e5 against ceiling {ceiling}"
        );
    }

    // W = 0 on Express with `max_put_rate` 140 (spec item 14): the cap is the ceiling.
    let mut i = row(Preset::LatencyFirst, BucketKind::Express, 1e6);
    i.put_latency_s = 0.001;
    let c = cost_estimate(&i);
    assert!(c.segments_per_s <= 140.0 * (1.0 + 1e-9) && c.segments_per_s > 139.0);
}

/// Cost model §3: as λ → 0, k → 1 and each op costs one PUT, whatever the window.
#[test]
fn lambda_to_zero_costs_one_put_per_op() {
    for bucket in [BucketKind::Standard, BucketKind::Express] {
        for preset in [Preset::LatencyFirst, Preset::Balanced, Preset::CostFirst] {
            let lambda = 1e-6;
            let i = row(preset, bucket, lambda);
            let c = cost_estimate(&i);
            assert!(
                (c.ops_per_segment - 1.0).abs() < 1e-3,
                "{:?}",
                c.ops_per_segment
            );
            let per_op = c.commit_puts / (lambda * MONTH_S);
            let put = i.prices.put_per_1000 / 1000.0;
            assert!(
                (per_op - put).abs() / put < 1e-3,
                "{bucket:?} {preset:?}: {per_op}"
            );
        }
    }
    // $5.00 per million ops on Standard, $1.13 on Express (cost model §1, item 3).
    assert_eq!(
        Prices::us_list_2026_12(BucketKind::Standard).put_per_1000 * 1000.0,
        5.0
    );
    assert!(
        (Prices::us_list_2026_12(BucketKind::Express).put_per_1000 * 1000.0 - 1.13).abs() < 1e-9
    );
}

/// A lone op waits the whole window, then one put (cost model §3: ack ≈ W + L).
#[test]
fn lone_op_acks_after_window_plus_put() {
    let mut i = row(Preset::Balanced, BucketKind::Standard, 1e-6);
    i.put_latency_s = 0.026;
    let c = cost_estimate(&i);
    assert!((c.ack_p50_s - 0.076).abs() < 1e-4, "{}", c.ack_p50_s);
}

/// Cost model §5.1: an idle namespace costs only its fallback polls, 2.628e6 / poll_s GETs a
/// month: $0.0175 at 60 s, $0.0035 at 300 s and $0.0003 at 1 h on Standard (§10).
#[test]
fn idle_namespace_costs_its_fallback_poll() {
    for (preset, dollars) in [
        (Preset::LatencyFirst, 0.0175),
        (Preset::Balanced, 0.0035),
        (Preset::CostFirst, 0.0003),
    ] {
        let mut i = row(preset, BucketKind::Standard, 0.0);
        i.log_retention = true;
        let c = cost_estimate(&i);
        assert_eq!(c.commit_puts, 0.0);
        assert_within_5pct(&format!("{preset:?}"), c.compactor_gets, dollars);
        // Without a compactor (PR 1: the owner checkpoints), nothing polls.
        i.fallback_poll_us = None;
        assert_eq!(cost_estimate(&i).compactor_gets, 0.0);
    }
}

/// One open's requests, counted by pricing one kind at $1 each and the other at nothing: 5
/// PUT-class (LIST `epoch/`, PUT `epoch/`, LIST `ckpt/`, PUT fence, LIST `trim/`) and 135
/// GETs: the newest `epoch/` record (retention spec section 3.6.11), the checkpoint, the
/// 100-segment mean tail, the slot after it and a 32-slot probe window.
#[test]
fn one_open_counts_the_epoch_record_get() {
    let mut i = row(Preset::Balanced, BucketKind::Standard, 0.0);
    i.fallback_poll_us = None;
    i.checkpoint.max_segments = 200;
    i.opens_per_month = 1.0;
    i.prices.put_per_1000 = 0.0;
    i.prices.get_per_1000 = 1000.0;
    assert!(
        (cost_estimate(&i).opens - 135.0).abs() < 1e-9,
        "{}",
        cost_estimate(&i).opens
    );
    i.prices.put_per_1000 = 1000.0;
    i.prices.get_per_1000 = 0.0;
    assert!(
        (cost_estimate(&i).opens - 5.0).abs() < 1e-9,
        "{}",
        cost_estimate(&i).opens
    );
}

/// Cost model §8: one open with a 100-segment tail costs about $0.000079 on Standard (3 LIST,
/// the fence witness's included, 2 PUT, and 135 GETs, the newest `epoch/` record's included).
/// The estimate takes the mean tail, half the segments between checkpoints, so a 200-segment
/// trigger gives a 100-segment tail. Opens are additive, and each namespace pays its own.
#[test]
fn opens_cost_their_requests() {
    let mut i = row(Preset::Balanced, BucketKind::Standard, 0.0);
    i.fallback_poll_us = None;
    i.checkpoint.max_segments = 200;
    i.opens_per_month = 1.0;
    let one = cost_estimate(&i).opens;
    assert_within_5pct("one open", one, 0.000079);
    i.opens_per_month = 10.0;
    i.namespaces = 3;
    assert!((cost_estimate(&i).opens - 30.0 * one).abs() < 1e-12);
}

#[test]
fn balanced_preset_is_the_default() {
    for b in [BucketKind::Standard, BucketKind::Express] {
        assert_eq!(Preset::Balanced.owner_config(b), OwnerConfig::default());
    }
    assert_eq!(
        Preset::Balanced.checkpoint_policy(),
        CheckpointPolicy::default()
    );
    assert_eq!(Preset::Balanced.fallback_poll_us(), 300_000_000);
}

#[test]
fn presets_match_the_spec() {
    let lf_std = Preset::LatencyFirst.owner_config(BucketKind::Standard);
    assert_eq!((lf_std.window_us, lf_std.max_put_rate), (10_000, None));
    let lf_exp = Preset::LatencyFirst.owner_config(BucketKind::Express);
    assert_eq!((lf_exp.window_us, lf_exp.max_put_rate), (0, Some(140)));
    for c in [lf_std, lf_exp] {
        assert_eq!(c.op_retention_ms, 3_600_000);
    }
    let lf = Preset::LatencyFirst.checkpoint_policy();
    assert_eq!(lf.max_segments, 1_000);
    assert_eq!(lf.keep_checkpoints, 2);
    let cf = Preset::CostFirst.owner_config(BucketKind::Express);
    assert_eq!(cf.window_us, 500_000);
    let cfp = Preset::CostFirst.checkpoint_policy();
    assert_eq!(cfp.ratio_permille, 1_000);
    assert_eq!(cfp.max_segments, 50_000);
    assert_eq!(cfp.keep_checkpoints, 1);
    assert_eq!(cf.op_retention_ms, 600_000);
    assert_eq!(Preset::LatencyFirst.fallback_poll_us(), 60_000_000);
    assert_eq!(Preset::CostFirst.fallback_poll_us(), 3_600_000_000);
    assert_eq!(
        Preset::LatencyFirst.compactor_memory_bytes(8 << 30),
        1 << 30
    );
    assert_eq!(Preset::Balanced.compactor_memory_bytes(8 << 30), 0);
    assert_eq!(Preset::CostFirst.compactor_memory_bytes(8 << 30), 0);
}

#[test]
fn compactor_config_carries_the_preset_policy_and_poll() {
    for p in [Preset::LatencyFirst, Preset::Balanced, Preset::CostFirst] {
        let c = p.compactor_config();
        assert_eq!(c.checkpoint, p.checkpoint_policy());
        assert_eq!(c.fallback_poll_us, p.fallback_poll_us());
        let d = CompactorConfig::default();
        assert_eq!(
            (
                c.probe_window,
                c.probe_bytes,
                c.backoff_initial_us,
                c.backoff_max_us
            ),
            (
                d.probe_window,
                d.probe_bytes,
                d.backoff_initial_us,
                d.backoff_max_us
            )
        );
    }
    assert_eq!(
        Preset::Balanced.compactor_config(),
        CompactorConfig::default()
    );
}

/// Without log retention the whole log is kept, so each month adds a month of log to the
/// bill. Cost model §6 gives 66 GB and $1.52 at 100 ops/s on Standard, counting λ·b only;
/// with segment headers (h/k = 12 B per op at k = 6) it is 69 GB and $1.59.
#[test]
fn no_retention_bills_a_month_of_log_growth() {
    let mut i = row(Preset::Balanced, BucketKind::Standard, 100.0);
    i.log_retention = false;
    assert_within_5pct("log growth", cost_estimate(&i).log_storage, 1.59);
}

/// A transient compactor GETs every tail segment to build its index (one GET per PUT, +8% on
/// Standard, cost model §5.1); a resident one follows the notices' bytes and only reads each
/// checkpoint back.
#[test]
fn transient_compactor_reads_the_tail() {
    let mut i = row(Preset::Balanced, BucketKind::Standard, 100.0);
    i.compactor_memory_bytes = 0;
    let transient = cost_estimate(&i);
    i.compactor_memory_bytes = 1 << 30;
    let resident = cost_estimate(&i);
    let tail = transient.segments_per_s * MONTH_S * i.prices.get_per_1000 / 1000.0;
    let extra = transient.compactor_gets - resident.compactor_gets;
    assert!(
        extra > tail && extra < tail * 1.01,
        "{extra} against {tail}"
    );
    assert!((tail / transient.commit_puts - 0.08).abs() < 1e-9);
}

/// Cost model §5.4: with log retention on, a GC pass follows each checkpoint and puts its trim
/// marker before any delete, one more PUT beside the checkpoint's PUT and `List ckpt/`;
/// without log retention there is no GC pass and no marker. Counted by pricing PUT-class
/// requests at $1.
#[test]
fn gc_pass_puts_one_marker_per_checkpoint_with_log_retention() {
    let mut i = row(Preset::Balanced, BucketKind::Standard, 100.0);
    i.prices.put_per_1000 = 1000.0;
    let on = cost_estimate(&i).checkpoint_puts;
    i.log_retention = false;
    let off = cost_estimate(&i).checkpoint_puts;
    // Off: the checkpoint's PUT and its `List ckpt/`, two per checkpoint; on: and the marker.
    assert!(off > 0.0);
    assert!((on / off - 1.5).abs() < 1e-12, "{on} against {off}");
}

#[test]
fn presets_set_epoch_check_every() {
    for b in [BucketKind::Standard, BucketKind::Express] {
        assert_eq!(
            Preset::LatencyFirst.owner_config(b).epoch_check_every.get(),
            1
        );
        assert_eq!(Preset::Balanced.owner_config(b).epoch_check_every.get(), 4);
        assert_eq!(
            Preset::CostFirst.owner_config(b).epoch_check_every.get(),
            16
        );
    }
    assert_eq!(OwnerConfig::default().epoch_check_every.get(), 4);
}

#[test]
fn successor_checks_cost_scales_with_one_over_n() {
    // Same inputs, N = 1 vs N = 4: the check cost divides by 4, and is in the total.
    let at = |n: u32| {
        let mut i = row(Preset::Balanced, BucketKind::Standard, 1000.0);
        i.owner.epoch_check_every = std::num::NonZeroU32::new(n).unwrap();
        i
    };
    let (one, four) = (cost_estimate(&at(1)), cost_estimate(&at(4)));
    assert!(one.successor_checks > 0.0);
    // At N = 1, one GET per segment PUT: the check costs commit PUTs times the GET/PUT ratio.
    let p = Prices::us_list_2026_12(BucketKind::Standard);
    let ratio = p.get_per_1000 / p.put_per_1000;
    assert!((one.successor_checks / one.commit_puts - ratio).abs() < 1e-9);
    assert!((one.successor_checks / four.successor_checks - 4.0).abs() < 1e-9);
    assert!((one.total - four.total - (one.successor_checks - four.successor_checks)).abs() < 1e-9);
}
