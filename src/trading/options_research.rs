//! Options strategy research toolkit — Monte Carlo, walk-forward,
//! sensitivity sweeps, VaR/CVaR.
//!
//! Mirrors the testing surface that [`crate::research`] provides for
//! spot/futures strategies, adapted for the options pipeline. Everything
//! here drives the single-path backtester ([`run_options_backtest`]) under
//! the hood — the value of this module is *what you do with many runs*:
//!
//! * **Monte Carlo** — generate N synthetic GBM price paths, run the
//!   backtest on each, return the distribution of outcomes (mean / median /
//!   percentiles / VaR / CVaR). Tells you whether your edge survives across
//!   plausible alternative histories, not just the one you happened to draw.
//!
//! * **Walk-forward** — slice one path into K contiguous segments, run the
//!   backtest on each, compute a robustness score (consistency × stability,
//!   matching the formula in [`crate::research`]). Tells you whether the
//!   strategy is stable across regimes inside one history.
//!
//! * **Sensitivity** — grid-sweep over `enter_short_zscore`,
//!   `enter_long_zscore`, and `target_expiry_days`. Tells you whether your
//!   chosen parameters sit in a stable plateau or on a knife edge.
//!
//! * **VaR / CVaR** — tail risk on the MC P&L distribution.
//!
//! Robustness score formula matches the bot side exactly:
//!   robustness_score = (0.6 × consistency + 0.4 × stability) × 100, clamped [0, 100]
//!   where:
//!     consistency = fraction of segments with positive P&L  ∈ [0, 1]
//!     stability   = 1 − clamp(stdev / max(|mean|, floor), 0, 1)
//!
//! What's NOT here (scope cap):
//!   * Strategy-parameter optimization (no grid-search-then-pick — the
//!     sensitivity sweep reports the surface; pick the cell yourself).
//!   * IS/OOS split walk-forward — our strategy has no fittable parameters
//!     to calibrate in-sample, so the segments are just sequential backtests.
//!   * Path-aware mid-life option pricing — backtest still holds to expiry.

use anyhow::{anyhow, Result};
use rand::{rngs::StdRng, Rng, RngExt, SeedableRng};

use crate::trading::options_backtest::{
    run_options_backtest, BacktestBar, BacktestConfig, BacktestSummary,
};
use crate::trading::options_strategy::VrpStraddleParams;

/* ===================================================================
 *  Statistical helpers
 * ================================================================ */

/// Bar-by-bar log returns from a price series.
pub fn log_returns(closes: &[f64]) -> Vec<f64> {
    if closes.len() < 2 {
        return Vec::new();
    }
    closes
        .windows(2)
        .filter_map(|w| {
            if w[0] > 0.0 && w[1] > 0.0 && w[0].is_finite() && w[1].is_finite() {
                Some((w[1] / w[0]).ln())
            } else {
                None
            }
        })
        .collect()
}

/// Linearly-interpolated percentile of a *sorted* ascending slice.
/// `p ∈ [0, 1]`. Returns `None` on empty input.
pub fn percentile_sorted_lerp(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let p = p.clamp(0.0, 1.0);
    let n = sorted.len() as f64;
    let pos = p * (n - 1.0);
    let lo = pos.floor() as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    let frac = pos - pos.floor();
    Some(sorted[lo] * (1.0 - frac) + sorted[hi] * frac)
}

/// Sample mean and (Bessel-corrected) stdev of a slice.
fn mean_and_stdev(values: &[f64]) -> (f64, f64) {
    let n = values.len();
    if n == 0 {
        return (0.0, 0.0);
    }
    let mean = values.iter().sum::<f64>() / n as f64;
    if n < 2 {
        return (mean, 0.0);
    }
    let var = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n as f64 - 1.0);
    (mean, var.sqrt())
}

/// VaR / CVaR on a P&L distribution.
///
/// * `var_p`  — the `p`-th percentile of the distribution (typically `p = 0.05`).
///   Conventionally a "loss" so negative numbers are worse.
/// * `cvar_p` — mean of the tail at or below the `p`-th percentile.
///
/// Returns `(None, None)` on empty input.
pub fn var_cvar(pnls: &[f64], p: f64) -> (Option<f64>, Option<f64>) {
    if pnls.is_empty() {
        return (None, None);
    }
    let mut sorted: Vec<f64> = pnls.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let var = percentile_sorted_lerp(&sorted, p);
    let tail_n = ((sorted.len() as f64) * p).ceil() as usize;
    let tail_n = tail_n.max(1).min(sorted.len());
    let cvar = sorted[..tail_n].iter().sum::<f64>() / tail_n as f64;
    (var, Some(cvar))
}

/// Calibrate `(mu_per_bar, sigma_per_bar)` (log-return mean & stdev) from
/// a reference price path. Use this to seed [`PathGenConfig`] so MC paths
/// resemble the underlying you're testing on.
pub fn calibrate_drift_vol(closes: &[f64]) -> Option<(f64, f64)> {
    let returns = log_returns(closes);
    if returns.len() < 2 {
        return None;
    }
    let (mu, sigma) = mean_and_stdev(&returns);
    if !sigma.is_finite() || sigma <= 0.0 {
        return None;
    }
    Some((mu, sigma))
}

/* ===================================================================
 *  Path generation (GBM + intrabar wicks)
 * ================================================================ */

/// Distribution of per-bar log returns in the synthetic path.
///
/// `StudentT` is variance-normalized: the realized stdev of generated returns
/// will match `sigma_per_bar` regardless of `df`, so switching distributions
/// at fixed `sigma` changes the *shape* of the tails but not their *scale*.
/// `df` is rounded to the nearest integer and clamped to ≥ 3 (variance
/// undefined for df ≤ 2). df in 4–6 gives crypto-like fat tails.
#[derive(Debug, Clone)]
pub enum PathDistribution {
    Gaussian,
    StudentT { df: f64 },
}

impl Default for PathDistribution {
    fn default() -> Self {
        PathDistribution::Gaussian
    }
}

/// Synthetic-OHLC path generator.
///
/// Geometric Brownian motion on the close-to-close axis, plus stochastic
/// intra-bar wicks scaled by `intrabar_range_factor × sigma_per_bar`. The
/// wicks matter because the backtester computes RV via the Parkinson
/// estimator, which feeds on high-low ranges. Wick noise is always Gaussian
/// regardless of `distribution`; only the close-to-close return follows it.
#[derive(Debug, Clone)]
pub struct PathGenConfig {
    pub n_bars: usize,
    pub initial_spot: f64,
    /// Per-bar log-return drift (e.g. `0.0` if you want a zero-drift world).
    pub mu_per_bar: f64,
    /// Per-bar log-return stdev. Calibrate from history via [`calibrate_drift_vol`].
    pub sigma_per_bar: f64,
    /// Typical intra-bar range as a multiple of `sigma_per_bar`. Crypto
    /// hourly bars sit around 1.5–2.5. Higher = more "wick" per bar.
    pub intrabar_range_factor: f64,
    /// Return distribution. Default Gaussian; switch to `StudentT` for fat tails.
    pub distribution: PathDistribution,
    pub seed: u64,
}

/// Box-Muller unit normal — single sample (burns one extra uniform).
fn sample_unit_normal<R: Rng + ?Sized>(rng: &mut R) -> f64 {
    let u1 = rng.random::<f64>().max(1e-300);
    let u2 = rng.random::<f64>();
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

/// Standardised Student-t (unit variance). Matches the recipe in
/// [`crate::research::student_t_sample`]: chi-square approximation via
/// summed squared normals (df rounded to integer, clamped to ≥ 3), then
/// the `√(df/(df-2))` rescale that brings variance back to 1.
fn sample_student_t<R: Rng + ?Sized>(rng: &mut R, df: f64) -> f64 {
    let df = df.max(3.0);
    let z = sample_unit_normal(rng);
    let n = df.round() as usize;
    let mut v = 0.0_f64;
    for _ in 0..n.max(1) {
        let zi = sample_unit_normal(rng);
        v += zi * zi;
    }
    let raw = z / (v / df).sqrt().max(1e-9);
    let var_scale = (df / (df - 2.0)).sqrt();
    raw / var_scale
}

fn sample_log_return<R: Rng + ?Sized>(
    rng: &mut R,
    mu: f64,
    sigma: f64,
    dist: &PathDistribution,
) -> f64 {
    let z = match dist {
        PathDistribution::Gaussian => sample_unit_normal(rng),
        PathDistribution::StudentT { df } => sample_student_t(rng, *df),
    };
    mu + sigma * z
}

/// Generate one synthetic OHLC path. Deterministic given the seed.
pub fn generate_gbm_path(config: &PathGenConfig) -> Result<Vec<BacktestBar>> {
    if config.n_bars == 0 {
        return Ok(Vec::new());
    }
    if !(config.initial_spot > 0.0 && config.initial_spot.is_finite()) {
        return Err(anyhow!("initial_spot must be positive and finite"));
    }
    if !(config.sigma_per_bar > 0.0 && config.sigma_per_bar.is_finite()) {
        return Err(anyhow!("sigma_per_bar must be positive and finite"));
    }
    if !(config.intrabar_range_factor >= 0.0 && config.intrabar_range_factor.is_finite()) {
        return Err(anyhow!("intrabar_range_factor must be non-negative and finite"));
    }

    let mut rng = StdRng::seed_from_u64(config.seed);
    let mut bars = Vec::with_capacity(config.n_bars);
    let mut price = config.initial_spot;
    let wick_sigma = config.sigma_per_bar * config.intrabar_range_factor;

    for _ in 0..config.n_bars {
        let r = sample_log_return(
            &mut rng,
            config.mu_per_bar,
            config.sigma_per_bar,
            &config.distribution,
        );
        let open = price;
        let close = open * r.exp();
        // Wicks stay Gaussian — these are intra-bar noise, separate from the
        // close-to-close shape that drives the strategy's RV estimator.
        let upper_wick = (wick_sigma * sample_unit_normal(&mut rng)).abs();
        let lower_wick = (wick_sigma * sample_unit_normal(&mut rng)).abs();
        let high = open.max(close) * (upper_wick).exp();
        let low = open.min(close) * (-lower_wick).exp();
        bars.push(BacktestBar { open, high, low, close });
        price = close;
    }
    Ok(bars)
}

/* ===================================================================
 *  Monte Carlo
 * ================================================================ */

#[derive(Debug, Clone)]
pub struct MonteCarloConfig {
    pub n_paths: usize,
    pub path_gen: PathGenConfig,
    pub backtest: BacktestConfig,
}

#[derive(Debug, Clone)]
pub struct MonteCarloReport {
    pub n_paths: usize,
    pub n_paths_with_trades: usize,
    pub summaries: Vec<BacktestSummary>,
    /// Sorted ascending — useful when caller wants other percentiles.
    pub pnls_sorted: Vec<f64>,
    pub mean_pnl: f64,
    pub stdev_pnl: f64,
    pub p5_pnl: f64,
    pub p25_pnl: f64,
    pub p50_pnl: f64,
    pub p75_pnl: f64,
    pub p95_pnl: f64,
    pub mean_win_rate: f64,
    pub mean_max_drawdown: f64,
    /// 5th-percentile P&L (loss "you won't exceed" with 95% probability).
    pub var_5pct: Option<f64>,
    /// Mean P&L in the worst 5% of paths.
    pub cvar_5pct: Option<f64>,
}

/// Run `n_paths` independent backtests on freshly-generated GBM paths.
/// Each path is seeded as `path_gen.seed + i`, so the run is fully
/// deterministic given the config.
pub fn run_options_monte_carlo(config: &MonteCarloConfig) -> Result<MonteCarloReport> {
    if config.n_paths == 0 {
        return Err(anyhow!("n_paths must be > 0"));
    }

    let mut summaries: Vec<BacktestSummary> = Vec::with_capacity(config.n_paths);
    for i in 0..config.n_paths {
        let path_cfg = PathGenConfig {
            seed: config.path_gen.seed.wrapping_add(i as u64),
            ..config.path_gen.clone()
        };
        let bars = generate_gbm_path(&path_cfg)?;
        let res = run_options_backtest(&bars, &config.backtest)?;
        summaries.push(res.summary);
    }

    let pnls: Vec<f64> = summaries.iter().map(|s| s.total_pnl).collect();
    let mut pnls_sorted = pnls.clone();
    pnls_sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

    let (mean_pnl, stdev_pnl) = mean_and_stdev(&pnls);
    let p5_pnl = percentile_sorted_lerp(&pnls_sorted, 0.05).unwrap_or(0.0);
    let p25_pnl = percentile_sorted_lerp(&pnls_sorted, 0.25).unwrap_or(0.0);
    let p50_pnl = percentile_sorted_lerp(&pnls_sorted, 0.50).unwrap_or(0.0);
    let p75_pnl = percentile_sorted_lerp(&pnls_sorted, 0.75).unwrap_or(0.0);
    let p95_pnl = percentile_sorted_lerp(&pnls_sorted, 0.95).unwrap_or(0.0);

    let n_with_trades = summaries.iter().filter(|s| s.n_trades > 0).count();
    let win_rates: Vec<f64> = summaries
        .iter()
        .filter(|s| s.n_trades > 0)
        .map(|s| s.win_rate)
        .collect();
    let drawdowns: Vec<f64> = summaries
        .iter()
        .filter(|s| s.n_trades > 0)
        .map(|s| s.max_drawdown)
        .collect();
    let mean_win_rate = if win_rates.is_empty() {
        0.0
    } else {
        win_rates.iter().sum::<f64>() / win_rates.len() as f64
    };
    let mean_max_drawdown = if drawdowns.is_empty() {
        0.0
    } else {
        drawdowns.iter().sum::<f64>() / drawdowns.len() as f64
    };

    let (var_5pct, cvar_5pct) = var_cvar(&pnls, 0.05);

    Ok(MonteCarloReport {
        n_paths: config.n_paths,
        n_paths_with_trades: n_with_trades,
        summaries,
        pnls_sorted,
        mean_pnl,
        stdev_pnl,
        p5_pnl,
        p25_pnl,
        p50_pnl,
        p75_pnl,
        p95_pnl,
        mean_win_rate,
        mean_max_drawdown,
        var_5pct,
        cvar_5pct,
    })
}

/* ===================================================================
 *  Walk-forward
 * ================================================================ */

#[derive(Debug, Clone)]
pub struct WalkForwardConfig {
    pub n_segments: usize,
    pub backtest: BacktestConfig,
}

#[derive(Debug, Clone)]
pub struct WalkForwardSegment {
    pub index: usize,
    pub start_bar: usize,
    pub end_bar: usize,
    pub summary: BacktestSummary,
}

#[derive(Debug, Clone)]
pub struct WalkForwardReport {
    pub segments: Vec<WalkForwardSegment>,
    pub n_segments: usize,
    pub n_profitable: usize,
    pub mean_pnl: f64,
    pub stdev_pnl: f64,
    pub best_pnl: f64,
    pub worst_pnl: f64,
    /// Fraction of segments with positive P&L ∈ [0, 1].
    pub consistency: f64,
    /// `1 − clamp(stdev / max(|mean|, 1.0), 0, 1)`. Higher = more stable.
    pub stability: f64,
    /// `(0.6 × consistency + 0.4 × stability) × 100`, clamped [0, 100].
    /// Same formula as [`crate::research`]'s spot/futures walk-forward.
    pub robustness_score: f64,
}

/// Stability denominator floor. Prevents the coefficient of variation from
/// blowing up when mean P&L is near zero. Tuned for P&L in spot units.
const STABILITY_DENOM_FLOOR: f64 = 1.0;

pub fn run_options_walk_forward(
    bars: &[BacktestBar],
    config: &WalkForwardConfig,
) -> Result<WalkForwardReport> {
    if config.n_segments < 2 {
        return Err(anyhow!("n_segments must be >= 2"));
    }
    if bars.len() < config.n_segments * (config.backtest.rv_lookback_bars + 1) {
        return Err(anyhow!(
            "not enough bars ({}) for {} walk-forward segments at rv_lookback={}",
            bars.len(),
            config.n_segments,
            config.backtest.rv_lookback_bars
        ));
    }

    let seg_len = bars.len() / config.n_segments;
    let mut segments = Vec::with_capacity(config.n_segments);
    for i in 0..config.n_segments {
        let start = i * seg_len;
        let end = if i + 1 == config.n_segments {
            bars.len()
        } else {
            (i + 1) * seg_len
        };
        let slice = &bars[start..end];
        let result = run_options_backtest(slice, &config.backtest)?;
        segments.push(WalkForwardSegment {
            index: i,
            start_bar: start,
            end_bar: end,
            summary: result.summary,
        });
    }

    let pnls: Vec<f64> = segments.iter().map(|s| s.summary.total_pnl).collect();
    let n_segments = segments.len();
    let n_profitable = pnls.iter().filter(|p| **p > 0.0).count();
    let (mean_pnl, stdev_pnl) = mean_and_stdev(&pnls);
    let best_pnl = pnls.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let worst_pnl = pnls.iter().cloned().fold(f64::INFINITY, f64::min);

    let consistency = n_profitable as f64 / n_segments as f64;
    let denom = mean_pnl.abs().max(STABILITY_DENOM_FLOOR);
    let cv = (stdev_pnl / denom).clamp(0.0, 1.0);
    let stability = 1.0 - cv;
    let robustness_score =
        ((0.6 * consistency + 0.4 * stability) * 100.0).clamp(0.0, 100.0);

    Ok(WalkForwardReport {
        segments,
        n_segments,
        n_profitable,
        mean_pnl,
        stdev_pnl,
        best_pnl,
        worst_pnl,
        consistency,
        stability,
        robustness_score,
    })
}

/* ===================================================================
 *  Sensitivity
 * ================================================================ */

#[derive(Debug, Clone)]
pub struct SensitivitySweep {
    pub enter_short_zscores: Vec<f64>,
    pub enter_long_zscores: Vec<f64>,
    pub target_expiry_days: Vec<u32>,
}

impl Default for SensitivitySweep {
    fn default() -> Self {
        Self {
            enter_short_zscores: vec![1.0, 1.5, 2.0],
            enter_long_zscores: vec![-0.5, -1.0, -1.5],
            target_expiry_days: vec![7, 14, 30],
        }
    }
}

#[derive(Debug, Clone)]
pub struct SensitivityCell {
    pub enter_short_zscore: f64,
    pub enter_long_zscore: f64,
    pub target_expiry_days: u32,
    pub summary: BacktestSummary,
}

#[derive(Debug, Clone)]
pub struct SensitivityReport {
    pub cells: Vec<SensitivityCell>,
    /// Cell with max total P&L. None when cells is empty.
    pub best: Option<SensitivityCell>,
    /// Cell with min total P&L. None when cells is empty.
    pub worst: Option<SensitivityCell>,
}

/// Run a full Cartesian sweep over the three parameter axes. Other backtest
/// params are inherited from `base_config`.
///
/// Cost is `|short_zs| × |long_zs| × |expiries|` backtests — keep ranges
/// small (≤ 5 values per axis) for snappy turnaround.
pub fn run_options_sensitivity(
    bars: &[BacktestBar],
    base_config: &BacktestConfig,
    sweep: &SensitivitySweep,
) -> Result<SensitivityReport> {
    if sweep.enter_short_zscores.is_empty()
        || sweep.enter_long_zscores.is_empty()
        || sweep.target_expiry_days.is_empty()
    {
        return Err(anyhow!("sensitivity sweep must have ≥1 value on each axis"));
    }

    let mut cells: Vec<SensitivityCell> = Vec::with_capacity(
        sweep.enter_short_zscores.len()
            * sweep.enter_long_zscores.len()
            * sweep.target_expiry_days.len(),
    );
    for &short_z in &sweep.enter_short_zscores {
        for &long_z in &sweep.enter_long_zscores {
            for &expiry in &sweep.target_expiry_days {
                let cfg = BacktestConfig {
                    strategy_params: VrpStraddleParams {
                        enter_short_zscore: short_z,
                        enter_long_zscore: long_z,
                        target_expiry_days: expiry,
                        ..base_config.strategy_params
                    },
                    ..base_config.clone()
                };
                let res = run_options_backtest(bars, &cfg)?;
                cells.push(SensitivityCell {
                    enter_short_zscore: short_z,
                    enter_long_zscore: long_z,
                    target_expiry_days: expiry,
                    summary: res.summary,
                });
            }
        }
    }

    let best = cells.iter().cloned().max_by(|a, b| {
        a.summary
            .total_pnl
            .partial_cmp(&b.summary.total_pnl)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let worst = cells.iter().cloned().min_by(|a, b| {
        a.summary
            .total_pnl
            .partial_cmp(&b.summary.total_pnl)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    Ok(SensitivityReport { cells, best, worst })
}

/* ===================================================================
 *  Tests
 * ================================================================ */

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trading::options_backtest::IvModel;

    fn small_path_cfg(seed: u64, n: usize) -> PathGenConfig {
        PathGenConfig {
            n_bars: n,
            initial_spot: 100.0,
            mu_per_bar: 0.0,
            sigma_per_bar: 0.02,
            intrabar_range_factor: 1.5,
            distribution: PathDistribution::Gaussian,
            seed,
        }
    }

    fn daily_bt() -> BacktestConfig {
        BacktestConfig {
            bars_per_year: 365.0,
            rv_lookback_bars: 20,
            tracker_capacity: 20,
            iv_model: IvModel::RvMultiplier(1.30),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..BacktestConfig::default()
        }
    }

    /* ---- helpers ---- */

    #[test]
    fn log_returns_basic() {
        let lr = log_returns(&[100.0, 110.0, 99.0]);
        assert_eq!(lr.len(), 2);
        assert!((lr[0] - 0.0953102_f64).abs() < 1e-6);
        assert!((lr[1] - (99.0_f64 / 110.0).ln()).abs() < 1e-12);
    }

    #[test]
    fn log_returns_skips_invalid() {
        let lr = log_returns(&[100.0, 0.0, 110.0]);
        // Window (100, 0) skipped; window (0, 110) skipped → no valid windows.
        assert!(lr.is_empty());
    }

    #[test]
    fn percentile_sorted_lerp_endpoints_and_middle() {
        let s = vec![0.0, 10.0, 20.0, 30.0, 40.0];
        assert_eq!(percentile_sorted_lerp(&s, 0.0).unwrap(), 0.0);
        assert_eq!(percentile_sorted_lerp(&s, 1.0).unwrap(), 40.0);
        assert!((percentile_sorted_lerp(&s, 0.5).unwrap() - 20.0).abs() < 1e-12);
    }

    #[test]
    fn percentile_sorted_lerp_empty() {
        let s: Vec<f64> = vec![];
        assert!(percentile_sorted_lerp(&s, 0.5).is_none());
    }

    #[test]
    fn var_cvar_orders_tail_correctly() {
        // 10 outcomes; 5%-tail = worst 1 element = -10.
        let pnls = vec![-10.0, -5.0, -1.0, 0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 10.0];
        let (var, cvar) = var_cvar(&pnls, 0.05);
        // 5th percentile via lerp of sorted endpoint.
        assert!(var.is_some());
        // CVaR is the mean of the bottom slice (ceil(10 * 0.05) = 1) → just -10.
        assert!((cvar.unwrap() - (-10.0)).abs() < 1e-9);
    }

    #[test]
    fn calibrate_drift_vol_returns_sensible_pair() {
        let closes: Vec<f64> = (0..100).map(|i| 100.0 * (1.0 + 0.001 * i as f64).powi(i)).collect();
        let (mu, sigma) = calibrate_drift_vol(&closes).unwrap();
        assert!(mu.is_finite());
        assert!(sigma > 0.0);
    }

    #[test]
    fn calibrate_drift_vol_too_few_points() {
        assert!(calibrate_drift_vol(&[100.0]).is_none());
        assert!(calibrate_drift_vol(&[]).is_none());
    }

    /* ---- path generation ---- */

    #[test]
    fn gbm_path_is_deterministic_given_seed() {
        let cfg = small_path_cfg(42, 50);
        let a = generate_gbm_path(&cfg).unwrap();
        let b = generate_gbm_path(&cfg).unwrap();
        assert_eq!(a.len(), 50);
        for (x, y) in a.iter().zip(b.iter()) {
            assert_eq!(x.open, y.open);
            assert_eq!(x.high, y.high);
            assert_eq!(x.low, y.low);
            assert_eq!(x.close, y.close);
        }
    }

    #[test]
    fn gbm_path_obeys_ohlc_invariants() {
        let cfg = small_path_cfg(123, 200);
        let bars = generate_gbm_path(&cfg).unwrap();
        for b in &bars {
            assert!(b.high >= b.open.max(b.close), "high < max(O,C): {:?}", b);
            assert!(b.low <= b.open.min(b.close), "low > min(O,C): {:?}", b);
            assert!(b.open > 0.0 && b.close > 0.0 && b.low > 0.0);
        }
    }

    #[test]
    fn gbm_path_empty_when_n_zero() {
        let cfg = small_path_cfg(1, 0);
        assert!(generate_gbm_path(&cfg).unwrap().is_empty());
    }

    /// Excess kurtosis of a sample. Gaussian → ≈ 0, Student-t at low df → > 0.
    fn excess_kurtosis(xs: &[f64]) -> f64 {
        let n = xs.len() as f64;
        let mean = xs.iter().sum::<f64>() / n;
        let m2 = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
        let m4 = xs.iter().map(|x| (x - mean).powi(4)).sum::<f64>() / n;
        m4 / (m2 * m2) - 3.0
    }

    #[test]
    fn student_t_has_fatter_tails_than_gaussian() {
        let n = 5_000;
        let mut gauss_cfg = small_path_cfg(2024, n);
        let mut t_cfg = small_path_cfg(2024, n);
        t_cfg.distribution = PathDistribution::StudentT { df: 4.0 };

        let g_bars = generate_gbm_path(&gauss_cfg).unwrap();
        let t_bars = generate_gbm_path(&t_cfg).unwrap();

        let g_rets: Vec<f64> =
            g_bars.windows(2).map(|w| (w[1].close / w[0].close).ln()).collect();
        let t_rets: Vec<f64> =
            t_bars.windows(2).map(|w| (w[1].close / w[0].close).ln()).collect();

        let kg = excess_kurtosis(&g_rets);
        let kt = excess_kurtosis(&t_rets);
        // Gaussian should be near zero; t(df=4) should be materially > Gaussian.
        assert!(kt > kg + 0.5, "kg={} kt={}", kg, kt);
        // And the realized stdev should be comparable (we variance-normalize t).
        let (_, sd_g) = mean_and_stdev(&g_rets);
        let (_, sd_t) = mean_and_stdev(&t_rets);
        let ratio = sd_t / sd_g;
        assert!(ratio > 0.7 && ratio < 1.3, "stdev ratio={}", ratio);

        let _ = &mut gauss_cfg; // silence the "unused mut" lint
    }

    #[test]
    fn gbm_path_rejects_bad_inputs() {
        let mut cfg = small_path_cfg(1, 10);
        cfg.initial_spot = -100.0;
        assert!(generate_gbm_path(&cfg).is_err());

        let mut cfg = small_path_cfg(1, 10);
        cfg.sigma_per_bar = 0.0;
        assert!(generate_gbm_path(&cfg).is_err());
    }

    /* ---- monte carlo ---- */

    #[test]
    fn monte_carlo_aggregates_across_paths() {
        let cfg = MonteCarloConfig {
            n_paths: 20,
            path_gen: small_path_cfg(7, 200),
            backtest: daily_bt(),
        };
        let r = run_options_monte_carlo(&cfg).unwrap();
        assert_eq!(r.n_paths, 20);
        assert_eq!(r.summaries.len(), 20);
        assert_eq!(r.pnls_sorted.len(), 20);
        // sorted ascending
        for w in r.pnls_sorted.windows(2) {
            assert!(w[0] <= w[1]);
        }
        // percentile ordering
        assert!(r.p5_pnl <= r.p25_pnl);
        assert!(r.p25_pnl <= r.p50_pnl);
        assert!(r.p50_pnl <= r.p75_pnl);
        assert!(r.p75_pnl <= r.p95_pnl);
    }

    #[test]
    fn monte_carlo_rejects_zero_paths() {
        let cfg = MonteCarloConfig {
            n_paths: 0,
            path_gen: small_path_cfg(0, 100),
            backtest: daily_bt(),
        };
        assert!(run_options_monte_carlo(&cfg).is_err());
    }

    #[test]
    fn monte_carlo_var_and_cvar_match_tail() {
        let cfg = MonteCarloConfig {
            n_paths: 40,
            path_gen: small_path_cfg(11, 200),
            backtest: daily_bt(),
        };
        let r = run_options_monte_carlo(&cfg).unwrap();
        assert!(r.var_5pct.is_some() && r.cvar_5pct.is_some());
        // CVaR ≤ VaR (CVaR is the mean of the tail; sorted ascending so tail mean ≤ tail boundary).
        assert!(r.cvar_5pct.unwrap() <= r.var_5pct.unwrap() + 1e-9);
    }

    /* ---- walk-forward ---- */

    #[test]
    fn walk_forward_splits_and_scores() {
        let bars = generate_gbm_path(&small_path_cfg(99, 1500)).unwrap();
        let cfg = WalkForwardConfig {
            n_segments: 4,
            backtest: daily_bt(),
        };
        let r = run_options_walk_forward(&bars, &cfg).unwrap();
        assert_eq!(r.n_segments, 4);
        assert_eq!(r.segments.len(), 4);
        // Segments span the full range, contiguously.
        assert_eq!(r.segments[0].start_bar, 0);
        assert_eq!(r.segments.last().unwrap().end_bar, bars.len());
        for w in r.segments.windows(2) {
            assert_eq!(w[0].end_bar, w[1].start_bar);
        }
        // Scores in their declared ranges.
        assert!(r.consistency >= 0.0 && r.consistency <= 1.0);
        assert!(r.stability >= 0.0 && r.stability <= 1.0);
        assert!(r.robustness_score >= 0.0 && r.robustness_score <= 100.0);
    }

    #[test]
    fn walk_forward_rejects_too_few_segments() {
        let bars = generate_gbm_path(&small_path_cfg(1, 500)).unwrap();
        let cfg = WalkForwardConfig {
            n_segments: 1,
            backtest: daily_bt(),
        };
        assert!(run_options_walk_forward(&bars, &cfg).is_err());
    }

    #[test]
    fn walk_forward_rejects_too_few_bars() {
        let bars = generate_gbm_path(&small_path_cfg(1, 30)).unwrap();
        let cfg = WalkForwardConfig {
            n_segments: 4,
            backtest: daily_bt(),
        };
        assert!(run_options_walk_forward(&bars, &cfg).is_err());
    }

    /* ---- sensitivity ---- */

    #[test]
    fn sensitivity_sweep_runs_full_grid() {
        let bars = generate_gbm_path(&small_path_cfg(55, 600)).unwrap();
        let sweep = SensitivitySweep {
            enter_short_zscores: vec![1.0, 2.0],
            enter_long_zscores: vec![-0.5, -1.5],
            target_expiry_days: vec![3, 7],
        };
        let r = run_options_sensitivity(&bars, &daily_bt(), &sweep).unwrap();
        // 2 × 2 × 2 = 8 cells.
        assert_eq!(r.cells.len(), 8);
        assert!(r.best.is_some() && r.worst.is_some());
        let best = r.best.as_ref().unwrap();
        let worst = r.worst.as_ref().unwrap();
        assert!(best.summary.total_pnl >= worst.summary.total_pnl);
    }

    #[test]
    fn sensitivity_rejects_empty_axis() {
        let bars = generate_gbm_path(&small_path_cfg(1, 200)).unwrap();
        let sweep = SensitivitySweep {
            enter_short_zscores: vec![],
            enter_long_zscores: vec![-1.0],
            target_expiry_days: vec![3],
        };
        assert!(run_options_sensitivity(&bars, &daily_bt(), &sweep).is_err());
    }
}
