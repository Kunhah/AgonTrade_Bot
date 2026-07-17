//! Market regime classifier for the adaptive meta-strategy.
//!
//! Given a window of recent klines, computes three features and classifies
//! the market into one of four regimes:
//!
//!   bull_trending   — ADX ≥ threshold, last close > first close
//!   bear_trending   — ADX ≥ threshold, last close < first close
//!   choppy_low_vol  — ADX <  threshold, realized vol below vol_high
//!   choppy_high_vol — ADX <  threshold, realized vol above vol_high
//!
//! The output is a regime per "view point" — we slide the window across
//! history and classify at each step. Phase 2's meta-bot will use this to
//! pick which sub-config to deploy.
//!
//! Notes:
//! - ADX is computed in-module (Wilder's classic smoothing) to avoid coupling
//!   with the bot's incremental indicator engine. The numbers match a TA
//!   library's ADX(14) within rounding.
//! - Realized vol is annualized assuming 1h candles (8760 bars/year).
//! - Phase 1 deliverable: classifier only. No switching logic yet.

use std::collections::{HashMap, HashSet};

use anyhow::{Result, anyhow};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::brokers::{ExecutionCosts, Kline};
use crate::research::{HistoricalRunnerConfig, build_trading_bot, resolve_costs_from_config, run_strategy_backtest_on_klines};
use crate::models::trading_bot::TradingBot;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Regime {
    BullTrending,
    BearTrending,
    ChoppyLowVol,
    ChoppyHighVol,
}

impl Regime {
    pub fn as_str(self) -> &'static str {
        match self {
            Regime::BullTrending => "bull_trending",
            Regime::BearTrending => "bear_trending",
            Regime::ChoppyLowVol => "choppy_low_vol",
            Regime::ChoppyHighVol => "choppy_high_vol",
        }
    }

    pub fn all() -> [Regime; 4] {
        [
            Regime::BullTrending,
            Regime::BearTrending,
            Regime::ChoppyLowVol,
            Regime::ChoppyHighVol,
        ]
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RegimeFeatures {
    /// Wilder's ADX over the window. Conventional reading:
    ///   ≥ 25 = clear trend (direction unknown from this alone).
    ///   15-25 = weak/forming trend.
    ///   < 15 = no trend (chop).
    pub adx: f64,
    /// (last_close - first_close) / first_close × 100. Sign = direction.
    pub price_change_pct: f64,
    /// stdev(log returns) × √8760. ~0.5 = quiet crypto, ~1.5 = wild.
    pub realized_vol_annual: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct RegimeThresholds {
    pub adx_trending: f64,
    pub vol_high: f64,
}

impl Default for RegimeThresholds {
    fn default() -> Self {
        Self {
            // Above 25 is the classic Wilder reading for a developed trend.
            // We set it slightly lower so the bot doesn't sit idle waiting
            // for textbook trends — chop-tolerant strategies still want to
            // see the chop regime when ADX is in the 20-25 grey zone.
            adx_trending: 22.0,
            // Empirically: BTC realized vol on 1h candles averages ~0.7-0.9
            // annualized in normal regimes, jumps to 1.2+ during stress.
            // 0.85 splits "normal chop" from "volatile chop" reasonably.
            vol_high: 0.85,
        }
    }
}

/// Classify a single feature vector. Pure function — no IO, no history.
pub fn classify(features: &RegimeFeatures, thr: &RegimeThresholds) -> Regime {
    if features.adx >= thr.adx_trending {
        if features.price_change_pct >= 0.0 {
            Regime::BullTrending
        } else {
            Regime::BearTrending
        }
    } else if features.realized_vol_annual >= thr.vol_high {
        Regime::ChoppyHighVol
    } else {
        Regime::ChoppyLowVol
    }
}

/// Compute the three regime features over a contiguous window of klines.
/// Returns None if there isn't enough data for a stable ADX (we require
/// at least 2× period + a few bars).
pub fn compute_features(
    window: &[Kline],
    adx_period: usize,
    bars_per_year: f64,
) -> Option<RegimeFeatures> {
    if window.len() < adx_period * 2 + 4 {
        return None;
    }
    let adx = compute_adx_wilder(window, adx_period)?;
    let first_close = window.first()?.close.to_f64()?;
    let last_close = window.last()?.close.to_f64()?;
    if first_close <= 0.0 {
        return None;
    }
    let price_change_pct = (last_close - first_close) / first_close * 100.0;

    // Per-bar log returns.
    let mut log_returns: Vec<f64> = Vec::with_capacity(window.len());
    for w in window.windows(2) {
        let p0 = w[0].close.to_f64().unwrap_or(0.0);
        let p1 = w[1].close.to_f64().unwrap_or(0.0);
        if p0 > 0.0 && p1 > 0.0 {
            log_returns.push((p1 / p0).ln());
        }
    }
    if log_returns.is_empty() {
        return None;
    }
    let mean = log_returns.iter().sum::<f64>() / log_returns.len() as f64;
    let var = log_returns
        .iter()
        .map(|r| (r - mean).powi(2))
        .sum::<f64>()
        / log_returns.len() as f64;
    let per_bar_vol = var.sqrt();
    // Annualize with the stream's ACTUAL bars-per-year, not a hardcoded 8760
    // (1h). On 4h that overstated vol √4×; on 5m it understated ~7×, so the
    // annualized-vol thresholds (vol_high, etc.) misclassified every non-1h
    // stream. `bars_per_year` comes from `vol_targeting::bars_per_year(tf)`.
    let bpy = if bars_per_year > 0.0 { bars_per_year } else { 8760.0 };
    let realized_vol_annual = per_bar_vol * bpy.sqrt();

    Some(RegimeFeatures { adx, price_change_pct, realized_vol_annual })
}

/// Wilder's ADX. Returns the most-recent ADX value over the window.
///
/// Implementation notes:
///   - True Range = max(H-L, |H-prevC|, |L-prevC|)
///   - +DM, -DM: directional movements based on consecutive highs/lows
///   - Wilder smoothing: smooth_new = smooth_prev - smooth_prev/period + value
///   - DX = 100 × |+DI - -DI| / (+DI + -DI)
///   - ADX = simple average of DX over `period` bars (final ADX = average of
///     the last `period` DX values).
fn compute_adx_wilder(window: &[Kline], period: usize) -> Option<f64> {
    let n = window.len();
    if n < period * 2 + 1 {
        return None;
    }

    let mut tr_smooth = 0.0_f64;
    let mut plus_dm_smooth = 0.0_f64;
    let mut minus_dm_smooth = 0.0_f64;
    let mut dx_values: Vec<f64> = Vec::with_capacity(n);

    for i in 1..n {
        let high = window[i].high.to_f64()?;
        let low = window[i].low.to_f64()?;
        let prev_high = window[i - 1].high.to_f64()?;
        let prev_low = window[i - 1].low.to_f64()?;
        let prev_close = window[i - 1].close.to_f64()?;

        let tr = (high - low)
            .max((high - prev_close).abs())
            .max((low - prev_close).abs());

        let up_move = high - prev_high;
        let down_move = prev_low - low;
        let plus_dm = if up_move > down_move && up_move > 0.0 { up_move } else { 0.0 };
        let minus_dm = if down_move > up_move && down_move > 0.0 { down_move } else { 0.0 };

        if i <= period {
            tr_smooth += tr;
            plus_dm_smooth += plus_dm;
            minus_dm_smooth += minus_dm;
        } else {
            let p = period as f64;
            tr_smooth = tr_smooth - (tr_smooth / p) + tr;
            plus_dm_smooth = plus_dm_smooth - (plus_dm_smooth / p) + plus_dm;
            minus_dm_smooth = minus_dm_smooth - (minus_dm_smooth / p) + minus_dm;

            if tr_smooth > 0.0 {
                let plus_di = 100.0 * plus_dm_smooth / tr_smooth;
                let minus_di = 100.0 * minus_dm_smooth / tr_smooth;
                let di_sum = plus_di + minus_di;
                let dx = if di_sum > 0.0 {
                    100.0 * (plus_di - minus_di).abs() / di_sum
                } else {
                    0.0
                };
                dx_values.push(dx);
            }
        }
    }

    if dx_values.is_empty() {
        return None;
    }
    let take_n = dx_values.len().min(period);
    let recent_dx_avg =
        dx_values.iter().rev().take(take_n).sum::<f64>() / take_n as f64;
    Some(recent_dx_avg)
}

/// One classification point in the rolling sweep.
#[derive(Debug, Clone, Copy)]
pub struct RegimePoint {
    pub view_time_ms: i64,
    pub regime: Regime,
    pub features: RegimeFeatures,
}

/// Slide a `window`-sized lookback across the klines, classifying at each
/// step. `step` controls how often we reclassify (e.g. step=24 = once per
/// day on 1h candles).
pub fn classify_history(
    klines: &[Kline],
    window: usize,
    step: usize,
    adx_period: usize,
    thresholds: &RegimeThresholds,
    bars_per_year: f64,
) -> Vec<RegimePoint> {
    let mut out = Vec::new();
    if klines.len() < window {
        return out;
    }
    let mut i = window;
    while i <= klines.len() {
        let slice = &klines[i - window..i];
        if let Some(features) = compute_features(slice, adx_period, bars_per_year) {
            let regime = classify(&features, thresholds);
            out.push(RegimePoint {
                view_time_ms: klines[i - 1].close_time,
                regime,
                features,
            });
        }
        i += step;
    }
    out
}

/// Group a regime history into occupancy percentages.
pub fn occupancy(history: &[RegimePoint]) -> [(Regime, f64); 4] {
    let total = history.len().max(1) as f64;
    let mut counts: [u64; 4] = [0; 4];
    for p in history {
        let idx = match p.regime {
            Regime::BullTrending => 0,
            Regime::BearTrending => 1,
            Regime::ChoppyLowVol => 2,
            Regime::ChoppyHighVol => 3,
        };
        counts[idx] += 1;
    }
    [
        (Regime::BullTrending, counts[0] as f64 / total * 100.0),
        (Regime::BearTrending, counts[1] as f64 / total * 100.0),
        (Regime::ChoppyLowVol, counts[2] as f64 / total * 100.0),
        (Regime::ChoppyHighVol, counts[3] as f64 / total * 100.0),
    ]
}

/// Apply hysteresis to a classification sequence: a candidate regime must
/// be observed for `min_consecutive` consecutive classifications before
/// the active regime actually switches. Prevents whipsaw at single-bar
/// regime flips.
pub fn apply_hysteresis(
    raw: &[RegimePoint],
    min_consecutive: usize,
) -> Vec<RegimePoint> {
    if raw.is_empty() {
        return Vec::new();
    }
    let min = min_consecutive.max(1);
    let mut out: Vec<RegimePoint> = Vec::with_capacity(raw.len());
    // Active regime that the meta-bot is actually using right now.
    let mut active_regime = raw[0].regime;
    // Last raw classification we saw, plus how long it's been consecutively the same.
    let mut last_raw = raw[0].regime;
    let mut streak: usize = 1;
    for p in raw {
        if p.regime == last_raw {
            streak += 1;
        } else {
            last_raw = p.regime;
            streak = 1;
        }
        // Switch only after `min` consecutive classifications agree on the new regime.
        if streak >= min && p.regime != active_regime {
            active_regime = p.regime;
        }
        out.push(RegimePoint {
            view_time_ms: p.view_time_ms,
            regime: active_regime,
            features: p.features,
        });
    }
    out
}

/// One block of klines that the meta-bot will treat as a single regime
/// (and therefore run a single sub-config over).
#[derive(Debug, Clone, Copy)]
pub struct MetaSegment {
    pub start_kline_idx: usize,
    pub end_kline_idx: usize,
    pub regime: Regime,
}

/// Take classifications (post-hysteresis) and group adjacent same-regime
/// classifications into segments aligned with the kline array.
pub fn build_meta_segments(
    klines: &[Kline],
    classifications: &[RegimePoint],
) -> Vec<MetaSegment> {
    let mut out: Vec<MetaSegment> = Vec::new();
    if classifications.is_empty() || klines.is_empty() {
        return out;
    }
    // For each classification, find the kline index whose close_time matches
    // (first kline with close_time >= classification.view_time_ms).
    let idx_for_point = |p: &RegimePoint| -> usize {
        klines.partition_point(|k| k.close_time < p.view_time_ms)
    };
    let mut seg_start = 0usize;
    let mut current_regime = classifications[0].regime;
    for i in 1..classifications.len() {
        if classifications[i].regime != current_regime {
            let switch_idx = idx_for_point(&classifications[i]);
            out.push(MetaSegment {
                start_kline_idx: seg_start,
                end_kline_idx: switch_idx,
                regime: current_regime,
            });
            seg_start = switch_idx;
            current_regime = classifications[i].regime;
        }
    }
    out.push(MetaSegment {
        start_kline_idx: seg_start,
        end_kline_idx: klines.len(),
        regime: current_regime,
    });
    // Drop empty / degenerate segments
    out.retain(|s| s.end_kline_idx > s.start_kline_idx);
    out
}

#[derive(Debug, Clone)]
pub struct MetaSegmentResult {
    pub start_kline_idx: usize,
    pub end_kline_idx: usize,
    pub regime: Regime,
    pub start_balance: f64,
    pub end_balance: f64,
    pub return_pct: f64,
    pub total_trades: u32,
    pub candles: usize,
}

#[derive(Debug, Clone)]
pub struct MetaBacktestReport {
    pub symbol: String,
    pub timeframe: String,
    pub initial_balance: f64,
    pub final_balance: f64,
    pub return_pct: f64,
    pub max_drawdown: f64,
    pub total_trades: u32,
    pub n_segments: u32,
    pub n_regime_switches: u32,
    pub segments: Vec<MetaSegmentResult>,
    /// Per-regime cumulative P&L (final ending balance minus what we'd have
    /// had without trading those segments). Useful for "which regime helped
    /// or hurt the most".
    pub pl_by_regime: HashMap<Regime, f64>,
    /// Per-bar portfolio value across all segments. Same length as input
    /// klines. Non-trading regimes contribute a flat horizontal line at
    /// the segment's start balance.
    pub equity_curve: Vec<f64>,
}

/// Map: which sub-config to use when the active regime is X.
///
/// We re-build the `TradingBot` and `ExecutionCosts` once per (regime,
/// segment) pair from a `HistoricalRunnerConfig` template, so the caller
/// only has to provide the configs — not pre-built bots.
pub type RegimeSubConfigs = HashMap<Regime, HistoricalRunnerConfig>;

/// Chained meta-backtest. Each contiguous-regime segment is backtested with
/// the sub-config assigned to that regime, and the segment's final balance
/// is threaded into the next segment as its starting balance — same as a
/// real meta-bot that flattens on switch and immediately re-enters.
///
/// Caveats:
/// - Each segment's bot starts with no indicator warmup (cold start). For
///   segments < ~50 bars the bot is mostly in warmup mode and won't trade.
///   With reasonable hysteresis the average segment is multiple weeks long
///   and this isn't a big problem in practice, but it IS a real cost.
/// - Drawdown is computed at segment boundaries only (not intra-segment).
///   For a quick directional answer that's fine; for production reporting
///   we'd thread an equity curve through.
pub fn run_meta_backtest_on_klines(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    sub_configs: &RegimeSubConfigs,
    segments: &[MetaSegment],
    initial_balance: f64,
    non_trading_regimes: &HashSet<Regime>,
) -> Result<MetaBacktestReport> {
    if klines.is_empty() {
        return Err(anyhow!("klines is empty"));
    }
    if segments.is_empty() {
        return Err(anyhow!("segments is empty (was the regime trace built?)"));
    }
    for regime in Regime::all() {
        if !sub_configs.contains_key(&regime) {
            return Err(anyhow!("missing sub-config for regime {}", regime.as_str()));
        }
    }

    let mut current_balance = initial_balance;
    let mut peak_balance = initial_balance;
    let mut max_drawdown = 0.0_f64;
    let mut total_trades = 0u32;
    let mut seg_results: Vec<MetaSegmentResult> = Vec::with_capacity(segments.len());
    let mut pl_by_regime: HashMap<Regime, f64> = HashMap::new();
    let mut equity_curve: Vec<f64> = Vec::with_capacity(klines.len());

    for seg in segments {
        let slice = &klines[seg.start_kline_idx..seg.end_kline_idx];
        let bot_config = &sub_configs[&seg.regime];
        let min_bars_to_trade = 60usize;
        let skip_trading = non_trading_regimes.contains(&seg.regime)
            || slice.len() < min_bars_to_trade;
        let (end_balance, trades) = if skip_trading {
            for _ in 0..slice.len() {
                equity_curve.push(current_balance);
            }
            (current_balance, 0u32)
        } else {
            let bot: TradingBot = build_trading_bot(bot_config)?;
            let costs: ExecutionCosts = resolve_costs_from_config(bot_config);
            let report = run_strategy_backtest_on_klines(
                symbol,
                timeframe,
                slice,
                &bot,
                current_balance,
                costs,
            )?;
            if report.equity_curve.len() == slice.len() {
                equity_curve.extend(report.equity_curve.iter().copied());
            } else {
                for _ in 0..slice.len() {
                    equity_curve.push(report.final_balance);
                }
            }
            (report.final_balance, report.total_trades)
        };

        let return_pct = if current_balance > 0.0 {
            (end_balance / current_balance - 1.0) * 100.0
        } else {
            0.0
        };
        let segment_pl = end_balance - current_balance;
        *pl_by_regime.entry(seg.regime).or_insert(0.0) += segment_pl;

        seg_results.push(MetaSegmentResult {
            start_kline_idx: seg.start_kline_idx,
            end_kline_idx: seg.end_kline_idx,
            regime: seg.regime,
            start_balance: current_balance,
            end_balance,
            return_pct,
            total_trades: trades,
            candles: slice.len(),
        });

        // Drawdown sampled at segment boundaries.
        if end_balance > peak_balance {
            peak_balance = end_balance;
        }
        let dd = if peak_balance > 0.0 {
            ((peak_balance - end_balance) / peak_balance) * 100.0
        } else {
            0.0
        };
        if dd > max_drawdown {
            max_drawdown = dd;
        }

        total_trades += trades;
        current_balance = end_balance;
    }

    let return_pct = if initial_balance > 0.0 {
        (current_balance / initial_balance - 1.0) * 100.0
    } else {
        0.0
    };
    let n_segments = seg_results.len() as u32;
    // "Switches" = number of times the regime differs from the previous segment.
    let n_regime_switches = seg_results
        .windows(2)
        .filter(|w| w[0].regime != w[1].regime)
        .count() as u32;

    Ok(MetaBacktestReport {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        initial_balance,
        final_balance: current_balance,
        return_pct,
        max_drawdown,
        total_trades,
        n_segments,
        n_regime_switches,
        segments: seg_results,
        pl_by_regime,
        equity_curve,
    })
}

/// User-facing regime filter config. Lives on the bot config so the user
/// can enable / tune regime-aware trading without touching code. When
/// `enabled == false`, every backtest entry-point routes through the
/// legacy single-config path (zero behavior change). When enabled, the
/// bot classifies the broader market into one of four regimes daily,
/// applies hysteresis, then for each regime:
///   • Holds cash if the regime's `trade_*` toggle is false, OR
///   • Swaps in the regime's `*_indicator_config` override (if set) and
///     trades with that config instead of the bot's base IndicatorConfig.
///     This is the "one bot, many strategies" mechanism — a single bot
///     config can describe a different strategy for each market regime
///     without the user creating four parallel bots.
///
/// Defaults are calibrated from the meta_bot_console "iteration B" run:
/// trade in confirmed bull trends only, with 7-day hysteresis, ADX
/// threshold 22 — the combination that gave +33% portfolio average over
/// 4 years vs -14% for the single-config baseline. The per-regime
/// overrides default to None, meaning the bot's base IndicatorConfig is
/// used in every (tradable) regime — i.e. the same behaviour as before
/// per-regime overrides existed.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RegimeFilterConfig {
    /// Master switch. False = legacy behaviour (no regime gating, no
    /// per-regime config swap).
    pub enabled: bool,
    /// How many consecutive same-regime daily classifications before the
    /// active regime actually switches. Higher = fewer whipsaws, slower
    /// reaction. 7 ≈ "1 week of confirmation".
    pub hysteresis_days: u32,
    /// ADX above this means "trending" (direction split by price change).
    /// Below means "choppy" (direction split by realized vol vs vol_high).
    pub adx_trending_threshold: f64,
    /// Realized-vol (annualised) cutoff between low-vol and high-vol chop.
    pub vol_high_threshold: f64,
    /// Lookback window for regime features (bars).
    pub classification_window_bars: u32,
    /// Per-regime trade toggles. `true` = bot may trade during this regime;
    /// `false` = bot holds cash during this regime.
    pub trade_bull_trending: bool,
    pub trade_bear_trending: bool,
    pub trade_choppy_low_vol: bool,
    pub trade_choppy_high_vol: bool,
}

impl Default for RegimeFilterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            hysteresis_days: 7,
            adx_trending_threshold: 22.0,
            vol_high_threshold: 0.85,
            classification_window_bars: 168,
            trade_bull_trending: true,
            trade_bear_trending: false,
            trade_choppy_low_vol: false,
            trade_choppy_high_vol: false,
        }
    }
}

impl RegimeFilterConfig {
    pub fn non_trading_regimes(&self) -> HashSet<Regime> {
        let mut out = HashSet::new();
        if !self.trade_bull_trending { out.insert(Regime::BullTrending); }
        if !self.trade_bear_trending { out.insert(Regime::BearTrending); }
        if !self.trade_choppy_low_vol { out.insert(Regime::ChoppyLowVol); }
        if !self.trade_choppy_high_vol { out.insert(Regime::ChoppyHighVol); }
        out
    }

    pub fn thresholds(&self) -> RegimeThresholds {
        RegimeThresholds {
            adx_trending: self.adx_trending_threshold,
            vol_high: self.vol_high_threshold,
        }
    }
}

/// Per-bot regime state tracked across live bars. Owned by `TradingEngine`
/// in a `DashMap<Uuid, RegimeRuntimeState>`. The state is initialized on
/// the first classified bar and updated each subsequent bar.
#[derive(Debug, Clone)]
pub struct RegimeRuntimeState {
    /// Currently-active regime (post-hysteresis). This is what governs
    /// trading right now.
    pub active_regime: Regime,
    /// Most-recent raw classification (pre-hysteresis).
    pub last_raw_regime: Regime,
    /// How many bars in a row the raw classification has matched
    /// `last_raw_regime`. When this crosses the hysteresis threshold,
    /// `active_regime` flips.
    pub streak: u32,
}

impl RegimeRuntimeState {
    pub fn new(initial: Regime) -> Self {
        Self {
            active_regime: initial,
            last_raw_regime: initial,
            streak: 1,
        }
    }

    /// Fold a new raw classification into the state, applying the
    /// "N consecutive same-regime bars before switching" hysteresis rule.
    /// Returns true if `active_regime` changed as a result.
    pub fn observe(&mut self, raw: Regime, hysteresis_bars: u32) -> bool {
        if raw == self.last_raw_regime {
            self.streak = self.streak.saturating_add(1);
        } else {
            self.last_raw_regime = raw;
            self.streak = 1;
        }
        let min = hysteresis_bars.max(1);
        if self.streak >= min && raw != self.active_regime {
            self.active_regime = raw;
            true
        } else {
            false
        }
    }
}

/// Approximate bars-per-day for a timeframe string. Used to convert
/// `hysteresis_days` into a bar-count threshold for live classification.
/// Falls back to 24 (1h) for unknown formats.
pub fn bars_per_day_for_timeframe(timeframe: &str) -> u32 {
    match timeframe.trim().to_lowercase().as_str() {
        "1m" => 24 * 60,
        "3m" => 24 * 20,
        "5m" => 24 * 12,
        "15m" => 24 * 4,
        "30m" => 24 * 2,
        "1h" | "60m" => 24,
        "2h" => 12,
        "4h" => 6,
        "6h" => 4,
        "8h" => 3,
        "12h" => 2,
        "1d" | "24h" => 1,
        _ => 24, // safe default — matches the regime engine's daily-step model
    }
}

/// Classify the current regime from a freshly-built kline window. Returns
/// `None` if the window is too short for stable ADX (mirrors
/// `compute_features`).
pub fn classify_current(
    window: &[Kline],
    adx_period: usize,
    thresholds: &RegimeThresholds,
    bars_per_year: f64,
) -> Option<Regime> {
    let features = compute_features(window, adx_period, bars_per_year)?;
    Some(classify(&features, thresholds))
}

/// Top-level entry that consults `filter` and either runs the legacy
/// single-config backtest or the regime-gated meta-backtest with one
/// shared sub-config (the bot's own). Returns the regular `BacktestReport`
/// so callers (API, CLI) don't have to learn a new type.
///
/// When the filter is enabled, max_drawdown is sampled at regime-switch
/// boundaries only (not intra-segment). That's a known limitation — we
/// can thread a full equity curve later if downstream needs it.
pub fn run_regime_filtered_backtest_from_config(
    config: &HistoricalRunnerConfig,
    klines: &[Kline],
) -> Result<crate::research::BacktestReport> {
    let filter = &config.bot.regime_filter;
    if !filter.enabled {
        let bot = build_trading_bot(config)?;
        let costs = resolve_costs_from_config(config);
        return run_strategy_backtest_on_klines(
            &config.symbol,
            &config.timeframe,
            klines,
            &bot,
            config.backtest.initial_balance,
            costs,
        );
    }

    let thresholds = filter.thresholds();
    let window = filter.classification_window_bars as usize;
    // Reclassify once per day and annualize vol — both derived from the config's
    // ACTUAL timeframe, not a hardcoded 1h (step=24, √8760). On 4h, step was
    // reclassifying every 4 days (so hysteresis_days meant 4× as long) and vol
    // was 2× overstated.
    let bars_per_year = crate::trading::vol_targeting::bars_per_year(&config.timeframe);
    let step = (bars_per_day_for_timeframe(&config.timeframe) as usize).max(1);
    let adx_period = 14usize;
    let raw = classify_history(klines, window, step, adx_period, &thresholds, bars_per_year);
    let stable = apply_hysteresis(&raw, filter.hysteresis_days as usize);
    let segments = build_meta_segments(klines, &stable);
    if segments.is_empty() {
        // Not enough history for any classification — fall back to legacy
        // path so the user sees something instead of an empty error.
        let bot = build_trading_bot(config)?;
        let costs = resolve_costs_from_config(config);
        return run_strategy_backtest_on_klines(
            &config.symbol,
            &config.timeframe,
            klines,
            &bot,
            config.backtest.initial_balance,
            costs,
        );
    }

    // Per-regime sub-configs: all use the base config — the only thing
    // the filter does now is gate trading on/off per regime via the
    // `trade_*` toggles.
    let mut sub_configs: RegimeSubConfigs = HashMap::new();
    for r in Regime::all() {
        sub_configs.insert(r, config.clone());
    }
    let non_trading = filter.non_trading_regimes();

    let meta = run_meta_backtest_on_klines(
        &config.symbol,
        &config.timeframe,
        klines,
        &sub_configs,
        &segments,
        config.backtest.initial_balance,
        &non_trading,
    )?;

    // Project the meta report onto BacktestReport so callers see a
    // familiar shape. Sharpe is left as None — we don't thread a full
    // equity curve yet, so an honest Sharpe isn't available here.
    let buy_hold_return_pct = crate::research::buy_hold_return_pct_for_klines(klines);
    let buy_hold_final_balance = meta.initial_balance * (1.0 + buy_hold_return_pct / 100.0);
    let alpha_vs_hold_pct = meta.return_pct - buy_hold_return_pct;
    let cagr_pct = crate::research::cagr_pct_for_window(
        meta.initial_balance,
        meta.final_balance,
        klines.len(),
        8760.0,
    );
    Ok(crate::research::BacktestReport {
        symbol: meta.symbol,
        timeframe: meta.timeframe,
        candles: klines.len(),
        initial_balance: meta.initial_balance,
        final_balance: meta.final_balance,
        return_pct: meta.return_pct,
        total_trades: meta.total_trades,
        round_trips: meta.total_trades / 2,
        winning_trades: 0,
        losing_trades: 0,
        win_rate: 0.0,
        profit_loss: meta.final_balance - meta.initial_balance,
        max_drawdown: meta.max_drawdown,
        sharpe_ratio: None,
        buy_hold_return_pct,
        buy_hold_final_balance,
        alpha_vs_hold_pct,
        slippage_paid: 0.0,
        funding_paid: 0.0,
        stop_loss_hits: 0,
        take_profit_hits: 0,
        liquidations: 0,
        bars_per_year: 8760.0,
        cagr_pct,
        calmar_ratio: crate::research::calmar_ratio_from(cagr_pct, meta.max_drawdown),
        sortino_ratio: crate::research::sortino_from_portfolio_values(&meta.equity_curve, 8760.0),
        // The meta-backtest aggregates sub-runs without per-trade P&L, so
        // profit factor / expectancy would be fabrications here.
        profit_factor: None,
        expectancy: None,
        equity_curve: meta.equity_curve,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn k(open_time: i64, o: f64, h: f64, l: f64, c: f64) -> Kline {
        Kline {
            open_time,
            open: Decimal::try_from(o).unwrap(),
            high: Decimal::try_from(h).unwrap(),
            low: Decimal::try_from(l).unwrap(),
            close: Decimal::try_from(c).unwrap(),
            volume: Decimal::ONE,
            close_time: open_time + 3_600_000,
        }
    }

    #[test]
    fn strong_uptrend_is_bull_trending() {
        // 60 monotonically-rising bars with shallow noise → high ADX + positive trend.
        let bars: Vec<Kline> = (0..60)
            .map(|i| {
                let p = 100.0 + i as f64 * 2.0;
                k(i as i64 * 3_600_000, p, p + 1.0, p - 0.2, p + 1.0)
            })
            .collect();
        let features = compute_features(&bars, 14, 8760.0).expect("features");
        assert!(features.price_change_pct > 50.0);
        assert!(features.adx > 20.0, "adx={}", features.adx);
        let regime = classify(&features, &RegimeThresholds::default());
        assert_eq!(regime, Regime::BullTrending);
    }

    #[test]
    fn sideways_low_vol_is_choppy_low_vol() {
        // 60 bars oscillating in a tight range.
        let bars: Vec<Kline> = (0..60)
            .map(|i| {
                let p = 100.0 + ((i % 2) as f64) * 0.1;
                k(i as i64 * 3_600_000, p, p + 0.05, p - 0.05, p + 0.05)
            })
            .collect();
        let features = compute_features(&bars, 14, 8760.0).expect("features");
        let regime = classify(&features, &RegimeThresholds::default());
        // Either chop regime is acceptable here; we mostly care that we
        // didn't misclassify as trending.
        assert!(
            matches!(regime, Regime::ChoppyLowVol | Regime::ChoppyHighVol),
            "regime={:?} adx={} vol={}",
            regime, features.adx, features.realized_vol_annual
        );
    }

    /// Hysteresis must require N consecutive same-regime classifications
    /// before flipping the active regime. The first observation seeds the
    /// state; subsequent observations either extend a streak or reset it.
    #[test]
    fn regime_runtime_state_hysteresis_flips_only_after_n_consecutive() {
        let mut state = RegimeRuntimeState::new(Regime::BullTrending);
        // Active = Bull, two Bears in a row: not enough to flip with N=3.
        let flipped = state.observe(Regime::BearTrending, 3);
        assert!(!flipped);
        assert_eq!(state.active_regime, Regime::BullTrending);
        let flipped = state.observe(Regime::BearTrending, 3);
        assert!(!flipped);
        assert_eq!(state.active_regime, Regime::BullTrending);
        // Third Bear flips active to Bear.
        let flipped = state.observe(Regime::BearTrending, 3);
        assert!(flipped);
        assert_eq!(state.active_regime, Regime::BearTrending);
        // A single Bull doesn't flip back — streak resets, needs N=3 again.
        let flipped = state.observe(Regime::BullTrending, 3);
        assert!(!flipped);
        assert_eq!(state.active_regime, Regime::BearTrending);
        // A Bear interrupts the Bull streak.
        let flipped = state.observe(Regime::BearTrending, 3);
        assert!(!flipped);
        // Three consecutive Bulls flip back.
        state.observe(Regime::BullTrending, 3);
        state.observe(Regime::BullTrending, 3);
        let flipped = state.observe(Regime::BullTrending, 3);
        assert!(flipped);
        assert_eq!(state.active_regime, Regime::BullTrending);
    }

    /// `bars_per_day_for_timeframe` must map standard timeframe strings
    /// to plausible bar counts; unknown formats fall back to 24 (1h).
    #[test]
    fn bars_per_day_for_timeframe_handles_common_formats() {
        assert_eq!(bars_per_day_for_timeframe("1m"), 24 * 60);
        assert_eq!(bars_per_day_for_timeframe("5m"), 24 * 12);
        assert_eq!(bars_per_day_for_timeframe("15m"), 24 * 4);
        assert_eq!(bars_per_day_for_timeframe("1h"), 24);
        assert_eq!(bars_per_day_for_timeframe("4h"), 6);
        assert_eq!(bars_per_day_for_timeframe("1d"), 1);
        // Case-insensitive + whitespace tolerant.
        assert_eq!(bars_per_day_for_timeframe(" 1H "), 24);
        // Unknown → safe default.
        assert_eq!(bars_per_day_for_timeframe("nonsense"), 24);
    }

    /// The regime-filtered backtest path must run end-to-end without
    /// panicking on a synthetic bull-trending series. Acts as a smoke
    /// test for the trade-toggle filtering after the per-regime
    /// IndicatorConfig override mechanism was removed (2026-05).
    #[test]
    fn run_regime_filtered_backtest_smoke_test() {
        use crate::research::{HistoricalBotConfig, HistoricalRunnerConfig};

        let klines: Vec<Kline> = (0..250)
            .map(|i| {
                let base = 100.0 + i as f64 * 0.5;
                let noise = ((i as f64 * 0.7).sin()) * 0.4;
                let p = base + noise;
                k(i as i64 * 3_600_000, p - 0.1, p + 0.2, p - 0.2, p)
            })
            .collect();

        let mut base_indicator = crate::research::HistoricalIndicatorConfig::default();
        base_indicator.ema_weight = 1.0;
        base_indicator.macd_weight = 1.0;
        base_indicator.rsi_weight = 1.0;
        base_indicator.bollinger_weight = 1.0;
        base_indicator.strategy_mode = Some("trend_follow".to_string());
        base_indicator.buying_exponent = 1.0;
        base_indicator.adx_filter_min = Some(15.0);
        base_indicator.regime_adx_threshold = Some(23.0);

        let regime_filter = RegimeFilterConfig {
            enabled: true,
            hysteresis_days: 1,
            adx_trending_threshold: 10.0,
            vol_high_threshold: 5.0,
            classification_window_bars: 168,
            trade_bull_trending: true,
            trade_bear_trending: true,
            trade_choppy_low_vol: true,
            trade_choppy_high_vol: true,
        };

        let bot_template = HistoricalBotConfig {
            name: "test_bot".to_string(),
            broker: "binance_spot".to_string(),
            watchlist: vec!["TESTUSDT".to_string()],
            ema_short_period: 12,
            ema_long_period: 26,
            bollinger_period: 20,
            signal_period: 9,
            tenkan_period: 9,
            kijun_period: 26,
            senkou_span_b_period: 52,
            chikou_span_period: 26,
            threshold: 0.05,
            quantity: 1.0,
            indicator_config: base_indicator,
            regime_filter,
            ..HistoricalBotConfig::default()
        };

        let runner_template = HistoricalRunnerConfig {
            symbol: "TESTUSDT".to_string(),
            timeframe: "1h".to_string(),
            bot: bot_template,
            ..HistoricalRunnerConfig::default()
        };

        run_regime_filtered_backtest_from_config(&runner_template, &klines)
            .expect("regime-filtered backtest should succeed");
    }
}
