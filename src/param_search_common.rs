//! Shared ranking, honest-validation, and CSV logic for the parameter-search
//! binaries (`cpu_param_search`, `gpu_param_search`). Both bins sample the same
//! configs and evaluate them on per-segment backtests (one on CPU rayon, one on
//! the CUDA kernel); everything downstream of "I have per-segment results" is
//! identical and lives here so the two paths cannot drift.
//!
//! The honest-validation pieces (`finalize_validation`) implement the overfit
//! defenses: a multiple-testing deflated-Sharpe haircut across all trials, a
//! per-config bootstrap alpha p-value, and scoring on a truly-locked holdout
//! block the search never saw. See [`crate::validation_stats`].

use crate::walk_forward_kernel::{run_segment, BacktestEnv, SampledConfig, SegmentResult};
use crate::validation_stats;

/// One ranked configuration plus its honest-validation statistics.
#[derive(Debug, Clone)]
pub struct RankedConfig {
    pub config: SampledConfig,
    pub is_robustness: f64,
    pub oos_robustness: f64,
    pub ranking_score: f64,
    pub is_mean_return: f64,
    pub oos_mean_return: f64,
    pub is_worst_return: f64,
    pub oos_worst_return: f64,
    pub is_positive: u32,
    pub oos_positive: u32,
    pub is_total: u32,
    pub oos_total: u32,
    pub mean_dd: f64,
    pub worst_dd: f64,
    // Soft holdout (most-recent K segments) — NEVER used in ranking_score.
    pub holdout_robustness: f64,
    pub holdout_mean_return: f64,
    pub holdout_worst_return: f64,
    pub holdout_positive: u32,
    pub holdout_total: u32,
    pub holdout_bh_mean_return: f64,
    pub holdout_alpha: f64,
    pub holdout_worst_dd: f64,
    pub train_worst_dd: f64,
    /// Segment-level Sharpe over the train window (feeds the deflated-Sharpe
    /// multiple-testing haircut). Computed for every trial.
    pub train_sharpe: f64,
    // ── Post-computed for the top-N only (NaN/0 otherwise). ──
    pub deflated_sharpe: f64,
    pub expected_max_sharpe_null: f64,
    pub probabilistic_sharpe: f64,
    pub alpha_pvalue: f64,
    pub locked_return: f64,
    pub locked_bh_return: f64,
    pub locked_alpha: f64,
    pub gate_pass: bool,
}

pub fn mode_name(m: u32) -> &'static str {
    match m {
        0 => "mean_reversion",
        1 => "trend_follow",
        2 => "adaptive",
        _ => "unknown",
    }
}

fn subset_robustness(returns: &[f64]) -> (f64, f64, f64, u32) {
    if returns.is_empty() {
        return (0.0, 0.0, 0.0, 0);
    }
    let positive = returns.iter().filter(|r| **r > 0.0).count();
    let positive_pct = positive as f64 / returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let worst = returns.iter().cloned().fold(f64::INFINITY, f64::min);
    let mean_term = (mean / 25.0).clamp(0.0, 1.0) * 40.0;
    (positive_pct * 60.0 + mean_term, mean, worst, positive as u32)
}

pub fn worst_dd_over(seg: &[SegmentResult]) -> f64 {
    seg.iter().map(|s| s.max_drawdown_pct).fold(0.0_f64, f64::max)
}

/// Rank a config using ONLY the training segments (first `n - holdout_k`). The
/// most-recent `holdout_k` segments are a soft out-of-sample window: they never
/// influence `ranking_score`, only the reported `holdout_*` metrics. `seg_bh`
/// is per-segment buy-and-hold return %, aligned 1:1 with `seg_results`.
pub fn rank_one(
    cfg: &SampledConfig,
    seg_results: &[SegmentResult],
    seg_bh: &[f64],
    holdout_k: usize,
) -> RankedConfig {
    let n = seg_results.len();
    let train_n = n.saturating_sub(holdout_k).max(1);
    let train = &seg_results[..train_n];
    let holdout = &seg_results[train_n..];

    let split_at = (train.len() + 1) / 2;
    let is_r: Vec<f64> = train[..split_at].iter().map(|s| s.return_pct).collect();
    let oos_r: Vec<f64> = train[split_at..].iter().map(|s| s.return_pct).collect();
    let (is_rob, is_mean, is_worst, is_pos) = subset_robustness(&is_r);
    let (oos_rob, oos_mean, oos_worst, oos_pos) = subset_robustness(&oos_r);
    let mean_dd = train.iter().map(|s| s.max_drawdown_pct).sum::<f64>() / train.len() as f64;
    let worst_dd = worst_dd_over(seg_results);

    let train_returns: Vec<f64> = train.iter().map(|s| s.return_pct).collect();
    let train_sharpe = validation_stats::series_sharpe(&train_returns);

    let holdout_r: Vec<f64> = holdout.iter().map(|s| s.return_pct).collect();
    let (h_rob, h_mean, h_worst, h_pos) = subset_robustness(&holdout_r);
    let h_bh_mean = if holdout.is_empty() {
        0.0
    } else {
        seg_bh[train_n..].iter().sum::<f64>() / holdout.len() as f64
    };

    RankedConfig {
        config: *cfg,
        is_robustness: is_rob,
        oos_robustness: oos_rob,
        ranking_score: is_rob.min(oos_rob),
        is_mean_return: is_mean,
        oos_mean_return: oos_mean,
        is_worst_return: is_worst,
        oos_worst_return: oos_worst,
        is_positive: is_pos,
        oos_positive: oos_pos,
        is_total: split_at as u32,
        oos_total: (train.len() - split_at) as u32,
        mean_dd,
        worst_dd,
        holdout_robustness: h_rob,
        holdout_mean_return: h_mean,
        holdout_worst_return: h_worst,
        holdout_positive: h_pos,
        holdout_total: holdout.len() as u32,
        holdout_bh_mean_return: h_bh_mean,
        holdout_alpha: h_mean - h_bh_mean,
        holdout_worst_dd: worst_dd_over(holdout),
        train_worst_dd: worst_dd_over(train),
        train_sharpe,
        deflated_sharpe: f64::NAN,
        expected_max_sharpe_null: f64::NAN,
        probabilistic_sharpe: f64::NAN,
        alpha_pvalue: f64::NAN,
        locked_return: f64::NAN,
        locked_bh_return: f64::NAN,
        locked_alpha: f64::NAN,
        gate_pass: false,
    }
}

/// Price arrays + segmentation + cost env needed to score the top configs on
/// the locked holdout and recover their per-segment series for the bootstrap.
pub struct ValidationInputs<'a> {
    pub opens: &'a [f64],
    pub highs: &'a [f64],
    pub lows: &'a [f64],
    pub closes: &'a [f64],
    pub volumes: &'a [f64],
    pub segments: &'a [(usize, usize)],
    pub seg_bh: &'a [f64],
    pub env: &'a BacktestEnv,
    pub holdout_segments: usize,
    /// Trailing locked-holdout window [search_n, n_all) — `lock_n == 0` disables.
    pub lock_n: usize,
    pub search_n: usize,
    pub n_all: usize,
    pub bootstrap_resamples: usize,
    pub gate_confidence: f64,
    pub seed: u64,
}

/// Fill in the deflated-Sharpe, bootstrap, locked-holdout and gate fields for
/// the top configs (cheap: re-runs only the top-N on CPU). `all_train_sharpes`
/// is every trial's `train_sharpe` (the multiple-testing null), `n_trials` the
/// search width.
pub fn finalize_validation(
    top: &mut [RankedConfig],
    all_train_sharpes: &[f64],
    n_trials: usize,
    inp: &ValidationInputs<'_>,
) {
    use rand::{rngs::StdRng, SeedableRng};
    for (rank, r) in top.iter_mut().enumerate() {
        let seg_results: Vec<SegmentResult> = inp
            .segments
            .iter()
            .map(|&(s, e)| {
                run_segment(inp.opens, inp.highs, inp.lows, inp.closes, inp.volumes, s, e, &r.config, inp.env)
            })
            .collect();
        let train_n = seg_results.len().saturating_sub(inp.holdout_segments).max(1);
        let train_returns: Vec<f64> = seg_results[..train_n].iter().map(|s| s.return_pct).collect();

        let ds = validation_stats::deflated_sharpe(&train_returns, all_train_sharpes, n_trials);
        r.deflated_sharpe = ds.deflated_sharpe;
        r.expected_max_sharpe_null = ds.expected_max_under_null;
        r.probabilistic_sharpe = ds.probabilistic_sharpe;

        if inp.bootstrap_resamples > 0 {
            let alpha: Vec<f64> = (0..train_n).map(|i| seg_results[i].return_pct - inp.seg_bh[i]).collect();
            let mut rng = StdRng::seed_from_u64(inp.seed ^ 0x9E37_79B9_u64.wrapping_mul(rank as u64 + 1));
            r.alpha_pvalue =
                validation_stats::bootstrap_mean_gt_zero_pvalue(&alpha, inp.bootstrap_resamples, &mut rng);
        }

        if inp.lock_n > 0 {
            let h = run_segment(
                inp.opens, inp.highs, inp.lows, inp.closes, inp.volumes,
                inp.search_n, inp.n_all, &r.config, inp.env,
            );
            r.locked_return = h.return_pct;
            r.locked_bh_return = if inp.closes[inp.search_n] > 0.0 {
                (inp.closes[inp.n_all - 1] / inp.closes[inp.search_n] - 1.0) * 100.0
            } else {
                0.0
            };
            r.locked_alpha = r.locked_return - r.locked_bh_return;
        }

        r.gate_pass = if inp.gate_confidence > 0.0 {
            ds.passes(inp.gate_confidence)
                && (inp.lock_n == 0 || r.locked_alpha > 0.0)
                && (inp.bootstrap_resamples == 0 || r.alpha_pvalue < (1.0 - inp.gate_confidence))
        } else {
            false
        };
    }
}

/// Print the overfitting / honest-validation summary for the winners.
pub fn print_validation_summary(
    top: &[RankedConfig],
    all_train_sharpes: &[f64],
    n_trials: usize,
    lock_n: usize,
    bootstrap_resamples: usize,
    gate_confidence: f64,
) {
    let Some(best) = top.first() else { return };
    println!("\n=== Honest validation (overfitting check) ===");
    println!(
        "Trials searched (N): {}  |  cross-trial Sharpe σ: {:.4}",
        n_trials,
        validation_stats::mean_std(all_train_sharpes).1
    );
    println!("Best config segment-Sharpe:      {:.4}", best.train_sharpe);
    println!("Expected max under null (luck):  {:.4}", best.expected_max_sharpe_null);
    println!(
        "Deflated Sharpe (obs − null):    {:.4}  {}",
        best.deflated_sharpe,
        if best.deflated_sharpe > 0.0 { "(beats best-of-N noise)" } else { "← indistinguishable from luck" }
    );
    println!("Probabilistic Sharpe (vs null):  {:.3}", best.probabilistic_sharpe);
    if bootstrap_resamples > 0 {
        println!(
            "Bootstrap alpha p-value:         {:.3}  (LOW POWER with few segments — coarse filter only)",
            best.alpha_pvalue
        );
    }
    if lock_n > 0 {
        println!(
            "LOCKED holdout return / alpha:   {:.2}% / {:.2}%  (scored once, never searched)",
            best.locked_return, best.locked_alpha
        );
    }
    if gate_confidence > 0.0 {
        let passes = top.iter().filter(|r| r.gate_pass).count();
        println!(
            "GATE @ {:.0}% confidence: {} / {} winners PASS{}",
            gate_confidence * 100.0,
            passes,
            top.len(),
            if passes == 0 { " — ⚠️ NONE survive; do not deploy." } else { "" }
        );
    }
}

/// CSV header shared by both search bins.
pub const CSV_HEADER: &str = "rank,ranking_score,is_robustness,oos_robustness,is_mean_return_pct,oos_mean_return_pct,\
is_worst_return_pct,oos_worst_return_pct,is_positive,is_total,oos_positive,oos_total,\
mean_dd_pct,worst_dd_pct,strategy_mode,threshold,sensitivity_buy,sensitivity_sell,\
ema_exponent,bollinger_exponent,macd_exponent,rsi_exponent,vwap_exponent,ichimoku_exponent,\
buying_exponent,selling_exponent,adx_filter_min,adx_filter_max,regime_adx_threshold,\
ema_short_period,ema_long_period,signal_period,bollinger_period,\
tenkan_period,kijun_period,senkou_span_b_period,donchian_period,adx_period,bollinger_stddev,\
rsi_period,rsi_mode,\
holdout_robustness,holdout_mean_return_pct,holdout_worst_return_pct,holdout_positive,\
holdout_total,holdout_bh_mean_return_pct,holdout_alpha_pct,holdout_worst_dd_pct,train_worst_dd_pct,\
train_sharpe,deflated_sharpe,expected_max_sharpe_null,probabilistic_sharpe,alpha_pvalue,\
locked_return_pct,locked_bh_return_pct,locked_alpha_pct,gate_pass";

/// Format one config as a CSV row matching [`CSV_HEADER`].
pub fn csv_row(rank: usize, r: &RankedConfig) -> String {
    let c = &r.config;
    format!(
        "{},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{},{},{},{},{:.4},{:.4},{},\
         {:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},\
         {},{},{},{},{},{},{},{},{},{:.4},{},{},\
         {:.4},{:.4},{:.4},{},{},{:.4},{:.4},{:.4},{:.4},\
         {:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{}",
        rank, r.ranking_score, r.is_robustness, r.oos_robustness,
        r.is_mean_return, r.oos_mean_return, r.is_worst_return, r.oos_worst_return,
        r.is_positive, r.is_total, r.oos_positive, r.oos_total,
        r.mean_dd, r.worst_dd, mode_name(c.strategy_mode),
        c.threshold, c.sensitivity_buy, c.sensitivity_sell,
        c.ema_exponent, c.bollinger_exponent, c.macd_exponent, c.rsi_exponent,
        c.vwap_exponent, c.ichimoku_exponent,
        c.buying_exponent, c.selling_exponent,
        c.adx_filter_min, c.adx_filter_max, c.regime_adx_threshold,
        c.ema_short_period, c.ema_long_period, c.signal_period, c.bollinger_period,
        c.tenkan_period, c.kijun_period, c.senkou_span_b_period, c.donchian_period, c.adx_period,
        c.bollinger_stddev, c.rsi_period, c.rsi_mode,
        r.holdout_robustness, r.holdout_mean_return, r.holdout_worst_return, r.holdout_positive,
        r.holdout_total, r.holdout_bh_mean_return, r.holdout_alpha, r.holdout_worst_dd, r.train_worst_dd,
        r.train_sharpe, r.deflated_sharpe, r.expected_max_sharpe_null, r.probabilistic_sharpe, r.alpha_pvalue,
        r.locked_return, r.locked_bh_return, r.locked_alpha, r.gate_pass,
    )
}
