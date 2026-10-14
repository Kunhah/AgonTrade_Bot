//! Production-faithful walk-forward backtest port.
//!
//! This is the Rust REFERENCE implementation of the backtest that the CUDA
//! kernel (kernels/walk_forward_backtest.cu) mirrors. It is written to match
//! the PRODUCTION engine (research::run_strategy_backtest_on_klines +
//! trading/strategies.rs::analyze + trading/indicators.rs) as closely as f64
//! arithmetic allows, so a GPU sweep's winners transfer to the real engine.
//!
//! Parity is verified two ways:
//!   * src/bin/kernel_parity_check.rs   — this port  ≟  production engine
//!   * scripts/check_gpu_cpu_parity.py  — this port  ≟  CUDA kernel
//!
//! Faithfully reproduced production behaviours (the subtle ones that earlier
//! cost a 71→40 score divergence):
//!   * Per-indicator exponents from the BOT (ema_exponent, bollinger_exponent,
//!     macd_exponent, rsi_exponent, vwap_exponent, ichimoku_exponent) — NOT a
//!     single buying_exponent.
//!   * `max_history = ema_long_period.max(50)` bounds the price buffer; RSI and
//!     VWAP are windowed to it.
//!   * RSI uses `calculate_rsi(ema_long_period)` which requires
//!     buffer_len ≥ ema_long+1 — so RSI is DEAD when ema_long ≥ 50 (the buffer
//!     caps at ema_long). We replicate that exactly.
//!   * MACD fast/slow EMAs are EMA(ema_short)/EMA(ema_long) — the same EMAs the
//!     EMA indicator uses; signal line is an EMA of (fast−slow) over signal_period.
//!   * Bollinger uses the configurable stddev multiplier
//!     (cfg.bollinger_stddev = indicator_config.bollinger_stddev; default 2.0).
//!   * Threshold gate is `|buy−sell| > (buy+sell)·threshold`.
//!   * Position-aware pressure (when ≥2 lots): sell += (price/upper_half_avg)^selling_exp,
//!     buy += (lower_half_avg/price)^buying_exp, where upper_half_avg is the avg
//!     of the CHEAPER half of price-sorted lots (legacy naming is inverted).
//!   * FIFO price-sorted lots; SELL pops the cheapest lot's amount.
//!   * half_spread = (rate·0.25).clamp(0,0.10); fill = price·(1±half_spread);
//!     the proportional rate is charged on the SELL leg via apply_to_notional.

use serde::{Deserialize, Serialize};

/// Mirrors the CUDA `SampledConfig`. Field order MUST match (`#[repr(C)]`).
/// These are the parameters that actually drive the production signal.
#[repr(C)]
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct SampledConfig {
    /// 0 = mean_reversion, 1 = trend_follow, 2 = adaptive.
    pub strategy_mode: u32,
    pub threshold: f64,
    pub sensitivity_buy: f64,
    pub sensitivity_sell: f64,
    // Per-indicator exponents (bot-level fields in production).
    pub ema_exponent: f64,
    pub bollinger_exponent: f64,
    pub macd_exponent: f64,
    pub rsi_exponent: f64,
    pub vwap_exponent: f64,
    pub ichimoku_exponent: f64,
    /// Position-aware buy-pressure exponent (indicator_config.buying_exponent).
    pub buying_exponent: f64,
    /// Position-aware sell-pressure exponent (bot.selling_exponent).
    pub selling_exponent: f64,
    pub adx_filter_min: f64,
    pub adx_filter_max: f64,
    pub regime_adx_threshold: f64,
    pub ema_short_period: u32,
    pub ema_long_period: u32,
    pub signal_period: u32,
    pub bollinger_period: u32,
    pub tenkan_period: u32,
    pub kijun_period: u32,
    pub senkou_span_b_period: u32,
    pub donchian_period: u32,
    pub adx_period: u32,
    /// Bollinger stddev multiplier (production `indicator_config.bollinger_stddev`).
    /// Appended 2026-06-04: was previously hardcoded to 2.0 in both engines.
    pub bollinger_stddev: f64,
    /// RSI length used by Wilder mode (production `indicator_config.rsi_period`).
    pub rsi_period: u32,
    /// 0 = legacy full-buffer RSI (period ignored, keyed on ema_long+1 gate —
    /// effectively never fires); 1 = Wilder RSI of length rsi_period.
    pub rsi_mode: u32,
}

// SAFETY: SampledConfig is `#[repr(C)]` with only POD fields, matching the
// CUDA struct layout exactly. cust::DeviceCopy requires Copy (derived) and
// allows trivial bitwise transfer to GPU memory.
#[cfg(feature = "gpu")]
unsafe impl cust::memory::DeviceCopy for SampledConfig {}

/// Mirrors the CUDA `SegmentResult`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct SegmentResult {
    pub final_balance: f64,
    pub max_drawdown_pct: f64,
    pub return_pct: f64,
    pub total_trades: u32,
    pub winning_lots: u32,
    pub losing_lots: u32,
}
#[cfg(feature = "gpu")]
unsafe impl cust::memory::DeviceCopy for SegmentResult {}

/// Cost / sizing inputs. `broker_fee_bps` + `slippage_bps` combine into the
/// production `rate`; quantity is the fixed lot size.
#[derive(Clone, Copy, Debug)]
pub struct BacktestEnv {
    pub initial_balance: f64,
    pub broker_fee_bps: f64,
    pub slippage_bps: f64,
    pub quantity_per_lot: f64,
    pub max_lots_cap: u32,
    /// When true, a bearish signal while flat opens SHORT lots (profit when
    /// price falls); covering on a bullish signal. When false the engine is
    /// long-only and `run_segment` is byte-identical to the validated path.
    /// EXPERIMENTAL — Rust kernel only; NOT yet in the CUDA kernel or the
    /// production engine, so shorting configs are not parity-guaranteed.
    pub allow_short: bool,
}

// ── Indicators (window scans over absolute segment indices) ────────────────

/// Wilder's ADX over the window [win_start, end_idx] — EXACT mirror of
/// production indicators.rs::calculate_adx (which calls the SAME shared
/// `adx_wilder_f64` over its bounded buffer) and regime::compute_adx_wilder.
/// CHANGED 2026-06-04: was a noisy single-window DX (no smoothing); now Wilder
/// smoothed, so the signal path and the regime classifier agree. The window
/// [win_start, end_idx] mirrors production's `max_history`-bounded deque.
/// Returns NaN if the window holds < 2*period+1 bars.
fn compute_adx_wilder(highs: &[f64], lows: &[f64], closes: &[f64], win_start: usize, end_idx: usize, period: u32) -> f64 {
    if end_idx < win_start { return f64::NAN; }
    let n = end_idx - win_start + 1;
    crate::trading::indicators::adx_wilder_f64(
        |i| highs[win_start + i],
        |i| lows[win_start + i],
        |i| closes[win_start + i],
        n,
        period as usize,
    ).unwrap_or(f64::NAN)
}

/// RSI over a window [win_start, end_idx] of all consecutive close changes.
/// Mirrors production: averages over the WHOLE buffer (period arg only gates
/// whether it fires). Returns NaN if window too short.
fn compute_rsi_window(closes: &[f64], win_start: usize, end_idx: usize) -> f64 {
    if end_idx <= win_start { return f64::NAN; }
    let (mut gains, mut losses, mut n) = (0.0_f64, 0.0_f64, 0u32);
    for i in (win_start + 1)..=end_idx {
        let ch = closes[i] - closes[i - 1];
        if ch > 0.0 { gains += ch; } else { losses += -ch; }
        n += 1;
    }
    if n == 0 { return f64::NAN; }
    let avg_gain = gains / n as f64;
    let avg_loss = losses / n as f64;
    if avg_loss == 0.0 { return 100.0; }
    let rs = avg_gain / avg_loss;
    100.0 - 100.0 / (1.0 + rs)
}

/// Wilder RSI of length `period` over the window [win_start, end_idx] — EXACT
/// mirror of production indicators.rs::calculate_rsi_wilder (shared
/// rsi_wilder_f64). Returns NaN if the window holds < period+1 bars.
fn compute_rsi_wilder(closes: &[f64], win_start: usize, end_idx: usize, period: u32) -> f64 {
    if end_idx < win_start { return f64::NAN; }
    let n = end_idx - win_start + 1;
    crate::trading::indicators::rsi_wilder_f64(|i| closes[win_start + i], n, period as usize)
        .unwrap_or(f64::NAN)
}

/// VWAP = Σ(close·vol)/Σ(vol) over [win_start, end_idx]. Production uses
/// close·volume (the `price` arg of add_price_data is the close), NOT typical price.
fn compute_vwap_window(closes: &[f64], volumes: &[f64], win_start: usize, end_idx: usize) -> f64 {
    let mut pv = 0.0_f64;
    let mut v = 0.0_f64;
    for i in win_start..=end_idx {
        pv += closes[i] * volumes[i];
        v += volumes[i];
    }
    if v == 0.0 { return f64::NAN; }
    pv / v
}

/// Bollinger over last `period` closes ending at end_idx. `std_dev` is the
/// configurable multiplier (production indicator_config.bollinger_stddev).
fn compute_bollinger(closes: &[f64], end_idx: usize, period: u32, std_dev: f64) -> (f64, f64) {
    if period == 0 || end_idx + 1 < period as usize { return (f64::NAN, f64::NAN); }
    let start = end_idx + 1 - period as usize;
    let mut sum = 0.0;
    for i in start..=end_idx { sum += closes[i]; }
    let mean = sum / period as f64;
    let mut var = 0.0;
    for i in start..=end_idx { let d = closes[i] - mean; var += d * d; }
    let sd = (var / period as f64).sqrt();
    (mean + sd * std_dev, mean - sd * std_dev)
}

/// Highest high / lowest low over `period` bars ending `offset` bars before end_idx.
fn highest_high(highs: &[f64], end_idx: usize, period: u32, offset: usize) -> Option<f64> {
    let len = end_idx + 1;
    if len < period as usize + offset || period == 0 { return None; }
    let e = len - offset;
    let s = e - period as usize;
    let mut m = f64::NEG_INFINITY;
    for i in s..e { if highs[i] > m { m = highs[i]; } }
    Some(m)
}
fn lowest_low(lows: &[f64], end_idx: usize, period: u32, offset: usize) -> Option<f64> {
    let len = end_idx + 1;
    if len < period as usize + offset || period == 0 { return None; }
    let e = len - offset;
    let s = e - period as usize;
    let mut m = f64::INFINITY;
    for i in s..e { if lows[i] < m { m = lows[i]; } }
    Some(m)
}
fn midpoint(highs: &[f64], lows: &[f64], end_idx: usize, period: u32, offset: usize) -> Option<f64> {
    Some((highest_high(highs, end_idx, period, offset)? + lowest_low(lows, end_idx, period, offset)?) / 2.0)
}

/// Ichimoku cloud_top / cloud_bottom. displacement = kijun (matches production).
/// Returns None when the buffer lacks `senkou_b.max(kijun).max(tenkan)+kijun` bars.
fn compute_ichimoku(highs: &[f64], lows: &[f64], end_idx: usize, tenkan: u32, kijun: u32, senkou_b: u32) -> Option<(f64, f64)> {
    let displacement = kijun as usize;
    let needed = senkou_b.max(kijun).max(tenkan) as usize + displacement;
    if end_idx + 1 < needed { return None; }
    let tenkan_disp = midpoint(highs, lows, end_idx, tenkan, displacement)?;
    let kijun_disp = midpoint(highs, lows, end_idx, kijun, displacement)?;
    let senkou_a = (tenkan_disp + kijun_disp) / 2.0;
    let senkou_b_val = midpoint(highs, lows, end_idx, senkou_b, displacement)?;
    Some((senkou_a.max(senkou_b_val), senkou_a.min(senkou_b_val)))
}

#[inline]
fn ema_update(prev: f64, price: f64, period: u32, init: bool) -> f64 {
    if !init { return price; }
    let a = 2.0 / (period as f64 + 1.0);
    a * price + (1.0 - a) * prev
}

#[inline]
fn adaptive_blend(adx: f64, cutoff: f64) -> f64 {
    1.0 / (1.0 + (-(adx - cutoff) / 5.0).exp())
}

/// A pyramid lot: fixed `amount` bought at `price` (the half-spread fill price).
#[derive(Clone, Copy)]
struct Lot { price: f64, amount: f64 }

/// Insert keeping the vec sorted ascending by price (production insert_lot_sorted).
fn insert_lot_sorted(lots: &mut Vec<Lot>, lot: Lot) {
    let pos = lots.partition_point(|l| l.price < lot.price);
    lots.insert(pos, lot);
}
/// Avg price of the CHEAPER half (production `upper_half_avg`: take(len/2) of ascending).
fn upper_half_avg(lots: &[Lot]) -> f64 {
    let half = lots.len() / 2;
    if half == 0 { return 0.0; }
    lots.iter().take(half).map(|l| l.price).sum::<f64>() / half as f64
}
/// Avg price of the PRICIER half (production `lower_half_avg`: rev().take(len/2)).
fn lower_half_avg(lots: &[Lot]) -> f64 {
    let half = lots.len() / 2;
    if half == 0 { return 0.0; }
    lots.iter().rev().take(half).map(|l| l.price).sum::<f64>() / half as f64
}

const MAX_LOTS: usize = 4096;

/// Per-trade trace flag, cached so the sweep hot-loop doesn't read env per call.
/// Set AGON_TRADE_TRACE=1 to print one line per BUY/SELL (parity debugging).
fn trade_trace_enabled() -> bool {
    use std::sync::OnceLock;
    static FLAG: OnceLock<bool> = OnceLock::new();
    *FLAG.get_or_init(|| std::env::var("AGON_TRADE_TRACE").is_ok())
}

/// Per-bar indicator snapshot — used by the parity harness to diff against the
/// production calculator and pinpoint which indicator diverges.
#[derive(Debug, Clone, Copy, Default)]
pub struct KernelSnapshot {
    pub ema_short: f64,
    pub ema_long: f64,
    pub macd_line: f64,
    pub macd_signal: f64,
    pub bb_upper: f64,
    pub bb_lower: f64,
    pub vwap: f64,
    pub adx: f64,
    pub cloud_top: f64,
    pub cloud_bottom: f64,
    pub rsi_fired: bool,
}

/// Compute the kernel's indicator values at absolute index `bar`, replaying the
/// running EMAs from `seg_start`. Mirrors run_segment's per-bar indicator math.
pub fn snapshot_at(
    highs: &[f64], lows: &[f64], closes: &[f64], volumes: &[f64],
    seg_start: usize, bar: usize, cfg: &SampledConfig,
) -> KernelSnapshot {
    let max_history = (cfg.ema_long_period as usize).max(50);
    let (mut ema_short, mut ema_long, mut macd_signal) = (0.0, 0.0, 0.0);
    let (mut ws, mut wl, mut wm) = (false, false, false);
    let mut macd_line = 0.0;
    for i in seg_start..=bar {
        let c = closes[i];
        ema_short = ema_update(ema_short, c, cfg.ema_short_period, ws); ws = true;
        ema_long = ema_update(ema_long, c, cfg.ema_long_period, wl); wl = true;
        macd_line = ema_short - ema_long;
        macd_signal = ema_update(macd_signal, macd_line, cfg.signal_period, wm); wm = true;
    }
    let win_start = if bar + 1 > max_history { bar + 1 - max_history } else { seg_start };
    let buffer_len = bar - win_start + 1;
    let (bb_upper, bb_lower) = if buffer_len >= cfg.bollinger_period as usize {
        compute_bollinger(closes, bar, cfg.bollinger_period, cfg.bollinger_stddev)
    } else { (f64::NAN, f64::NAN) };
    let vwap = compute_vwap_window(closes, volumes, win_start, bar);
    let adx = compute_adx_wilder(highs, lows, closes, win_start, bar, cfg.adx_period);
    let ich_needed = cfg.senkou_span_b_period.max(cfg.kijun_period).max(cfg.tenkan_period) as usize
        + cfg.kijun_period as usize;
    let (cloud_top, cloud_bottom) = if buffer_len >= ich_needed {
        compute_ichimoku(highs, lows, bar, cfg.tenkan_period, cfg.kijun_period, cfg.senkou_span_b_period)
            .unwrap_or((f64::NAN, f64::NAN))
    } else { (f64::NAN, f64::NAN) };
    KernelSnapshot {
        ema_short, ema_long, macd_line, macd_signal,
        bb_upper, bb_lower, vwap, adx, cloud_top, cloud_bottom,
        rsi_fired: if cfg.rsi_mode == 1 {
            buffer_len >= cfg.rsi_period as usize + 1
        } else {
            buffer_len >= cfg.ema_long_period as usize + 1
        },
    }
}

/// Run ONE segment of the production-faithful backtest for ONE config.
pub fn run_segment(
    _opens: &[f64], highs: &[f64], lows: &[f64], closes: &[f64], volumes: &[f64],
    seg_start: usize, seg_end: usize, cfg: &SampledConfig, env: &BacktestEnv,
) -> SegmentResult {
    if seg_end <= seg_start || seg_end > closes.len() {
        return SegmentResult { final_balance: env.initial_balance, ..Default::default() };
    }

    let trace = trade_trace_enabled();
    // Cost model (mirrors fee_schedules::combined_rate + apply_to_notional).
    let rate = ((env.broker_fee_bps.max(0.0) + env.slippage_bps.max(0.0)) / 10_000.0).min(0.99);
    let half_spread = (rate * 0.25).clamp(0.0, 0.10);

    // Buffer bound: production sets max_history = ema_long.max(50).
    let max_history = (cfg.ema_long_period as usize).max(50);
    let user_lot = env.quantity_per_lot;
    let lot_cap = (env.max_lots_cap as usize).min(MAX_LOTS);

    // Running state.
    let mut cash = env.initial_balance;
    let mut ema_short = 0.0; let mut warm_s = false;
    let mut ema_long = 0.0;  let mut warm_l = false;
    let mut macd_signal = 0.0; let mut warm_macd = false;
    let mut lots: Vec<Lot> = Vec::new();
    // Short book (only used when env.allow_short). Each short lot records the
    // entry (sale) price and amount; P&L = (entry - cover_fill) * amount.
    let mut shorts: Vec<Lot> = Vec::new();
    let mut peak_equity = env.initial_balance;
    let mut max_dd = 0.0_f64;
    let mut total_trades = 0u32;
    let mut winning = 0u32;
    let mut losing = 0u32;

    for bar in seg_start..seg_end {
        let cur = closes[bar];
        // Running EMAs (continuous from segment start, like the production cache).
        ema_short = ema_update(ema_short, cur, cfg.ema_short_period, warm_s); warm_s = true;
        ema_long  = ema_update(ema_long,  cur, cfg.ema_long_period,  warm_l); warm_l = true;
        let macd_line = ema_short - ema_long;
        macd_signal = ema_update(macd_signal, macd_line, cfg.signal_period, warm_macd); warm_macd = true;

        // Window for buffer-bounded indicators: last `max_history` bars.
        let win_start = if bar + 1 > max_history { bar + 1 - max_history } else { seg_start };
        let buffer_len = bar - win_start + 1;

        let sb = cfg.sensitivity_buy;
        let ss = cfg.sensitivity_sell;
        let regime_cutoff = cfg.regime_adx_threshold;
        let needs_adx = cfg.strategy_mode == 2 || cfg.adx_filter_min > 0.0 || cfg.adx_filter_max > 0.0;
        let adx_now = if needs_adx {
            let a = compute_adx_wilder(highs, lows, closes, win_start, bar, cfg.adx_period);
            if a.is_nan() { None } else { Some(a) }
        } else { None };
        let mode_blend = match cfg.strategy_mode {
            1 => 1.0,
            2 => adaptive_blend(adx_now.unwrap_or(regime_cutoff), regime_cutoff),
            _ => 0.0,
        };
        let mr_w = 1.0 - mode_blend;
        let tf_w = mode_blend;

        let mut buy_pts = 0.0_f64;
        let mut sell_pts = 0.0_f64;

        if cur > 0.0 {
            // EMA + Bollinger now contribute (the production self.calculator
            // bug at strategies.rs:289-298 / :308-309 was fixed 2026-05-28 by
            // switching to the populated `calculator` parameter; the kernel
            // mirrors the FIXED engine).
            //
            // EMA. Mean-reversion direction = buy dips (long > short → buy);
            // trend-follow direction = buy momentum.
            if ema_short > 0.0 && ema_long > 0.0 {
                let dip = (ema_long / ema_short).max(0.0).powf(cfg.ema_exponent);
                let mom = (ema_short / ema_long).max(0.0).powf(cfg.ema_exponent);
                buy_pts += (mr_w * dip + tf_w * mom) * (1.0 + sb);
                sell_pts += (mr_w * mom + tf_w * dip) * (1.0 + ss);
            }
            // Bollinger (needs bollinger_period bars in buffer).
            if buffer_len >= cfg.bollinger_period as usize {
                let (upper, lower) = compute_bollinger(closes, bar, cfg.bollinger_period, cfg.bollinger_stddev);
                if !upper.is_nan() && upper > 0.0 && lower > 0.0 {
                    let be = cfg.bollinger_exponent;
                    let buy_dip = (lower / cur).max(0.0).powf(be);
                    let buy_brk = (cur / upper).max(0.0).powf(be);
                    let sell_rip = (cur / upper).max(0.0).powf(be);
                    let sell_brk = (lower / cur).max(0.0).powf(be);
                    buy_pts += (mr_w * buy_dip + tf_w * buy_brk) * (1.0 + sb);
                    sell_pts += (mr_w * sell_rip + tf_w * sell_brk) * (1.0 + ss);
                }
            }
            // MACD (fast=EMA(short), slow=EMA(long), signal EMA over signal_period).
            if macd_signal.abs() > 0.0 {
                buy_pts += (macd_line / macd_signal).max(0.0).powf(cfg.macd_exponent) * (1.0 + sb);
            }
            if macd_line.abs() > 0.0 {
                sell_pts += (macd_signal / macd_line).max(0.0).powf(cfg.macd_exponent) * (1.0 + ss);
            }
            // RSI. Legacy mode (rsi_mode==0): full-buffer RSI gated on
            // buffer_len >= ema_long+1 — with max_history = ema_long this needs
            // ema_long < 50, so for the searched range it never fires. Wilder
            // mode (rsi_mode==1): standard Wilder RSI of length rsi_period,
            // gated on buffer_len >= rsi_period+1.
            let rsi = if cfg.rsi_mode == 1 {
                if buffer_len >= cfg.rsi_period as usize + 1 {
                    compute_rsi_wilder(closes, win_start, bar, cfg.rsi_period)
                } else { f64::NAN }
            } else if buffer_len >= cfg.ema_long_period as usize + 1 {
                compute_rsi_window(closes, win_start, bar)
            } else { f64::NAN };
            if !rsi.is_nan() {
                let re = cfg.rsi_exponent;
                buy_pts += (((30.0 - rsi) / 120.0 + 1.0).max(0.0) / 10.0).powf(re) * (1.0 + sb);
                sell_pts += (((rsi - 70.0) / 120.0 + 1.0).max(0.0) / 10.0).powf(re) * (1.0 + ss);
            }
            // VWAP over the buffer window.
            let vwap = compute_vwap_window(closes, volumes, win_start, bar);
            if !vwap.is_nan() && vwap > 0.0 {
                let ve = cfg.vwap_exponent;
                let below = (vwap / cur).max(0.0).powf(ve);
                let above = (cur / vwap).max(0.0).powf(ve);
                buy_pts += (mr_w * below + tf_w * above) * (1.0 + sb);
                sell_pts += (mr_w * above + tf_w * below) * (1.0 + ss);
            }
            // Ichimoku — gated by the BUFFER length, not absolute history.
            // Production reads from a deque capped at max_history; if the cloud
            // needs more bars than the buffer holds it returns None. e.g. with
            // senkou_b=120, kijun=60 the cloud needs 180 bars but the buffer
            // caps at ema_long (168) → Ichimoku never fires. Replicate exactly.
            let ich_needed = cfg.senkou_span_b_period.max(cfg.kijun_period).max(cfg.tenkan_period) as usize
                + cfg.kijun_period as usize;
            if buffer_len >= ich_needed {
                if let Some((cloud_top, cloud_bottom)) =
                    compute_ichimoku(highs, lows, bar, cfg.tenkan_period, cfg.kijun_period, cfg.senkou_span_b_period)
                {
                    let ie = cfg.ichimoku_exponent;
                    if cloud_top > 0.0 {
                        buy_pts += (cur / cloud_top).max(0.0).powf(ie) * (1.0 + sb);
                    }
                    sell_pts += (cloud_bottom / cur).max(0.0).powf(ie) * (1.0 + ss);
                }
            }
            // Donchian breakout boost (only when tf_w > 0).
            if tf_w > 0.0 {
                let dn = (cfg.donchian_period).max(20);
                if buffer_len >= dn as usize {
                    let upper = highest_high(highs, bar, dn, 0).unwrap_or(0.0);
                    let lower = lowest_low(lows, bar, dn, 0).unwrap_or(0.0);
                    let adx_scale = match adx_now {
                        Some(a) if a > 0.0 => (a / regime_cutoff).max(1.0).min(4.0),
                        _ => 1.0,
                    };
                    let be = cfg.bollinger_exponent;
                    if upper > 0.0 && cur > upper {
                        buy_pts += tf_w * (cur / upper).max(0.0).powf(be) * (1.0 + sb) * adx_scale;
                    }
                    if lower > 0.0 && cur < lower {
                        sell_pts += tf_w * (lower / cur).max(0.0).powf(be) * (1.0 + ss) * adx_scale;
                    }
                }
            }
            // Soft ADX gate.
            let mut adx_w = 1.0;
            if let Some(adx) = adx_now {
                if cfg.adx_filter_min > 0.0 { adx_w *= (adx / cfg.adx_filter_min).clamp(0.25, 1.5); }
                if cfg.adx_filter_max > 0.0 { adx_w *= (cfg.adx_filter_max / adx.max(1e-6)).clamp(0.25, 1.5); }
            }
            buy_pts *= adx_w;
            sell_pts *= adx_w;
        }

        // Position-aware pressure (only with >= 2 lots; sensitivity NOT applied).
        // Exponents clamped to production caps: selling ≤ 5.0, buying ≤ 2.5.
        let selling_exp = cfg.selling_exponent.max(0.0).min(5.0);
        let buying_exp = cfg.buying_exponent.max(0.0).min(2.5);
        if lots.len() >= 2 {
            if selling_exp > 0.0 {
                let uha = upper_half_avg(&lots);
                if uha > 0.0 {
                    let extra = (cur / uha).max(0.0).powf(selling_exp);
                    if extra.is_finite() && extra > 0.0 { sell_pts += extra; }
                }
            }
            if buying_exp > 0.0 {
                let lha = lower_half_avg(&lots);
                if lha > 0.0 && cur > 0.0 {
                    let extra = (lha / cur).max(0.0).powf(buying_exp);
                    if extra.is_finite() && extra > 0.0 { buy_pts += extra; }
                }
            }
        }

        // Threshold gate: |buy-sell| > (buy+sell)*threshold.
        let total = buy_pts + sell_pts;
        let diff = buy_pts - sell_pts;
        let triggered = total > 0.0 && diff.abs() > total * cfg.threshold;
        if triggered {
            // Bullish: first cover any open shorts, THEN open/add longs.
            if diff > 0.0 && env.allow_short && !shorts.is_empty() {
                let fill = cur * (1.0 + half_spread); // buy-to-cover pays the ask
                // Cover the most-profitable shorts first (highest entry price):
                // shorts are kept ascending by entry, so pop from the back.
                let amount = shorts.last().map(|l| l.amount).unwrap_or(0.0);
                if amount > 0.0 {
                    let mut to_cover = amount;
                    let mut pnl = 0.0;
                    while to_cover > 0.0 && !shorts.is_empty() {
                        let i = shorts.len() - 1;
                        let back = shorts[i];
                        let take = back.amount.min(to_cover);
                        // short P&L = (entry - cover_fill) * qty, minus round-trip cost.
                        pnl += (back.price - fill) * take;
                        if take >= back.amount - 1e-12 { shorts.pop(); }
                        else { shorts[i].amount -= take; }
                        to_cover -= take;
                    }
                    let cost = (amount * fill) * rate; // fee on cover notional
                    cash += pnl - cost;
                    total_trades += 1;
                    if pnl - cost > 0.0 { winning += 1; } else { losing += 1; }
                    if trace { eprintln!("KTRACE bar={} side=COVER price={:.4} shorts={} pnl={:.4}", bar - seg_start, cur, shorts.len(), pnl); }
                }
            } else if diff > 0.0 && lots.len() < lot_cap {
                let fill = cur * (1.0 + half_spread);
                if fill > 0.0 && cash > 0.0 {
                    let max_aff = (cash * 0.99) / fill;
                    let target = if user_lot > 0.0 { user_lot.min(max_aff) } else { (cash * 0.10) / fill };
                    let notional = target * fill;
                    if target > 0.0 && notional >= 1.0 {
                        cash -= notional;
                        insert_lot_sorted(&mut lots, Lot { price: fill, amount: target });
                        total_trades += 1;
                        if trace { eprintln!("KTRACE bar={} side=BUY price={:.4} lots={} buy={:.6} sell={:.6}", bar - seg_start, cur, lots.len(), buy_pts, sell_pts); }
                    }
                }
            } else if diff < 0.0 && lots.is_empty() && env.allow_short && shorts.len() < lot_cap {
                // Flat and bearish → open/add a SHORT lot. Cash is unchanged
                // (proceeds offset by the liability); P&L realised on cover.
                let fill = cur * (1.0 - half_spread); // sell-to-open hits the bid
                if fill > 0.0 {
                    let max_aff = (cash * 0.99) / fill;
                    let target = if user_lot > 0.0 { user_lot.min(max_aff.max(0.0)) } else { (cash * 0.10) / fill };
                    let notional = target * fill;
                    if target > 0.0 && notional >= 1.0 {
                        cash -= notional * rate; // entry fee only
                        insert_lot_sorted(&mut shorts, Lot { price: fill, amount: target });
                        total_trades += 1;
                        if trace { eprintln!("KTRACE bar={} side=SHORT price={:.4} shorts={} buy={:.6} sell={:.6}", bar - seg_start, cur, shorts.len(), buy_pts, sell_pts); }
                    }
                }
            } else if diff < 0.0 && !lots.is_empty() {
                let fill = cur * (1.0 - half_spread);
                let amount = lots.first().map(|l| l.amount).unwrap_or(0.0);
                if amount > 0.0 {
                    // sell_lots_fifo: pop `amount` from the cheapest lots.
                    let mut to_sell = amount;
                    let mut gross = 0.0;
                    let mut basis = 0.0;
                    while to_sell > 0.0 && !lots.is_empty() {
                        let front = lots[0];
                        let take = front.amount.min(to_sell);
                        gross += take * fill;
                        basis += take * front.price;
                        if take >= front.amount - 1e-12 { lots.remove(0); }
                        else { lots[0].amount -= take; }
                        to_sell -= take;
                    }
                    let net = (gross * (1.0 - rate)).max(0.0);
                    cash += net;
                    let real = gross - basis;
                    total_trades += 1;
                    if real > 0.0 { winning += 1; } else { losing += 1; }
                    if trace { eprintln!("KTRACE bar={} side=SELL price={:.4} lots={} buy={:.6} sell={:.6}", bar - seg_start, cur, lots.len(), buy_pts, sell_pts); }
                }
            }
        }

        // Mark-to-market equity + drawdown. Shorts add unrealised
        // (entry - cur) * qty on top of cash.
        let pos_qty: f64 = lots.iter().map(|l| l.amount).sum();
        let short_pnl: f64 = shorts.iter().map(|l| (l.price - cur) * l.amount).sum();
        let equity = cash + pos_qty * cur + short_pnl;
        if equity > peak_equity { peak_equity = equity; }
        if peak_equity > 0.0 {
            let dd = (peak_equity - equity) / peak_equity * 100.0;
            if dd > max_dd { max_dd = dd; }
        }
    }

    // Flatten remaining lots at the last close (mark-to-market realisation).
    if !lots.is_empty() {
        let fill = closes[seg_end - 1] * (1.0 - half_spread);
        let gross: f64 = lots.iter().map(|l| l.amount * fill).sum();
        let basis: f64 = lots.iter().map(|l| l.amount * l.price).sum();
        cash += (gross * (1.0 - rate)).max(0.0);
        if gross - basis > 0.0 { winning += 1; } else { losing += 1; }
        total_trades += 1;
        lots.clear();
    }
    // Cover any open shorts at the last close.
    if !shorts.is_empty() {
        let fill = closes[seg_end - 1] * (1.0 + half_spread);
        let pnl: f64 = shorts.iter().map(|l| (l.price - fill) * l.amount).sum();
        let notional: f64 = shorts.iter().map(|l| l.amount * fill).sum();
        cash += pnl - notional * rate;
        if pnl > 0.0 { winning += 1; } else { losing += 1; }
        total_trades += 1;
        shorts.clear();
    }

    let final_balance = cash;
    let return_pct = if env.initial_balance > 0.0 {
        (final_balance - env.initial_balance) / env.initial_balance * 100.0
    } else { 0.0 };
    SegmentResult { final_balance, max_drawdown_pct: max_dd, return_pct, total_trades, winning_lots: winning, losing_lots: losing }
}

/// Sample one configuration uniformly from a sensible search space. Used by
/// both cpu_param_search and gpu_param_search so they explore the same space
/// for the same seed. Bounds are calibrated to the production engine's actual
/// scoring (per-indicator exponents, period ranges that converge inside the
/// `max_history = ema_long.max(50)` buffer, etc.).
pub fn sample_config<R: rand::Rng>(rng: &mut R) -> SampledConfig {
    use rand::RngExt;
    let strategy_mode = rng.random_range(0u32..3u32);
    let threshold = rng.random_range(0.30..0.70);
    let sensitivity_buy = rng.random_range(0.4..1.7);
    let sensitivity_sell = rng.random_range(0.4..1.7);
    // Per-indicator exponents — production calibration centred near 1.2-1.5.
    let ema_exponent = rng.random_range(1.0..2.5);
    let bollinger_exponent = rng.random_range(1.0..2.0);
    let macd_exponent = rng.random_range(1.0..2.0);
    let rsi_exponent = rng.random_range(1.0..2.0);
    let vwap_exponent = rng.random_range(1.0..2.5);
    let ichimoku_exponent = rng.random_range(1.0..2.0);
    // Position-aware pressure exponents (clamped server-side to 2.5 / 5.0).
    let buying_exponent = rng.random_range(0.5..2.5);
    let selling_exponent = rng.random_range(0.5..4.5);
    // ADX kind: (none, none) | (floor, none) | (none, cap) | (floor, cap).
    let adx_kind = rng.random_range(0u32..4u32);
    let (adx_filter_min, adx_filter_max) = match adx_kind {
        0 => (0.0, 0.0),
        1 => (rng.random_range(5.0..35.0), 0.0),
        2 => (0.0, rng.random_range(20.0..60.0)),
        _ => {
            let lo = rng.random_range(5.0..25.0);
            (lo, lo + rng.random_range(6.0..40.0))
        }
    };
    let regime_adx_threshold = rng.random_range(12.0..40.0);
    // Indicator periods. ema_long stays modest so the bounded buffer +
    // Ichimoku-needed (≤ ema_long) constraint is satisfiable some of the
    // time; otherwise Ichimoku is silently off in production.
    let ema_short_period = rng.random_range(8u32..40u32);
    let ema_long_period = ema_short_period + rng.random_range(40u32..160u32);
    let signal_period = rng.random_range(7u32..40u32);
    let bollinger_period = rng.random_range(15u32..60u32);
    let tenkan_period = rng.random_range(7u32..15u32);
    let kijun_period = rng.random_range(20u32..40u32);
    let senkou_span_b_period = rng.random_range(40u32..80u32);
    let donchian_period = rng.random_range(20u32..60u32);
    let adx_period = 14u32;
    // Bollinger stddev multiplier — now a live search dimension (was hardcoded 2.0).
    let bollinger_stddev = rng.random_range(1.5..3.0);
    // RSI: explore legacy (dead for this ema_long range) vs Wilder of length
    // rsi_period — so the search can A/B whether activating RSI helps.
    let rsi_period = rng.random_range(7u32..28u32);
    let rsi_mode = rng.random_range(0u32..2u32);
    SampledConfig {
        strategy_mode, threshold,
        sensitivity_buy, sensitivity_sell,
        ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
        vwap_exponent, ichimoku_exponent,
        buying_exponent, selling_exponent,
        adx_filter_min, adx_filter_max, regime_adx_threshold,
        ema_short_period, ema_long_period, signal_period, bollinger_period,
        tenkan_period, kijun_period, senkou_span_b_period, donchian_period,
        adx_period,
        bollinger_stddev,
        rsi_period, rsi_mode,
    }
}

/// Half-open segment boundaries [start, end) of equal length over `n_bars`.
pub fn make_segments(n_bars: usize, n_segments: usize) -> Vec<(usize, usize)> {
    let per = n_bars / n_segments;
    (0..n_segments).map(|i| (i * per, if i == n_segments - 1 { n_bars } else { (i + 1) * per })).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_cfg() -> SampledConfig {
        SampledConfig {
            strategy_mode: 1, threshold: 0.5,
            sensitivity_buy: 1.2, sensitivity_sell: 0.4,
            ema_exponent: 1.5, bollinger_exponent: 1.15, macd_exponent: 1.25,
            rsi_exponent: 1.15, vwap_exponent: 1.2, ichimoku_exponent: 1.2,
            buying_exponent: 0.0, selling_exponent: 0.0,
            adx_filter_min: 0.0, adx_filter_max: 0.0, regime_adx_threshold: 25.0,
            ema_short_period: 24, ema_long_period: 168, signal_period: 30,
            bollinger_period: 48, tenkan_period: 24, kijun_period: 60,
            senkou_span_b_period: 120, donchian_period: 20, adx_period: 14,
            bollinger_stddev: 2.0,
            rsi_period: 14, rsi_mode: 0,
        }
    }

    #[test]
    fn impossible_threshold_no_trades() {
        let mut cfg = base_cfg();
        cfg.threshold = 0.999;
        let env = BacktestEnv { initial_balance: 10_000.0, broker_fee_bps: 6.0, slippage_bps: 10.0, quantity_per_lot: 1.0, max_lots_cap: 100, allow_short: false };
        let n = 400;
        let closes: Vec<f64> = (0..n).map(|i| 100.0 + i as f64 * 0.5).collect();
        let highs: Vec<f64> = closes.iter().map(|c| c + 0.3).collect();
        let lows: Vec<f64> = closes.iter().map(|c| c - 0.3).collect();
        let opens = closes.clone();
        let vols = vec![1.0; n];
        let r = run_segment(&opens, &highs, &lows, &closes, &vols, 0, n, &cfg, &env);
        assert_eq!(r.total_trades, 0);
        assert!((r.final_balance - 10_000.0).abs() < 0.01);
    }

    #[test]
    fn trend_follow_uptrend_trades() {
        let cfg = base_cfg();
        let env = BacktestEnv { initial_balance: 10_000.0, broker_fee_bps: 6.0, slippage_bps: 10.0, quantity_per_lot: 1.0, max_lots_cap: 50, allow_short: false };
        let n = 600;
        let closes: Vec<f64> = (0..n).map(|i| 100.0 + i as f64 * 0.5 + ((i as f64 * 0.4).sin()) * 0.5).collect();
        let highs: Vec<f64> = closes.iter().map(|c| c + 0.3).collect();
        let lows: Vec<f64> = closes.iter().map(|c| c - 0.3).collect();
        let opens = closes.clone();
        let vols = vec![1.0; n];
        let r = run_segment(&opens, &highs, &lows, &closes, &vols, 0, n, &cfg, &env);
        assert!(r.total_trades > 0, "should trade on an uptrend");
        assert!(r.max_drawdown_pct >= 0.0 && r.max_drawdown_pct <= 100.0);
    }

    #[test]
    fn rsi_dead_when_ema_long_ge_50() {
        // ema_long >= 50 => max_history = ema_long => buffer never reaches
        // ema_long+1 => RSI never fires. We can't observe RSI directly, but the
        // gate `buffer_len >= ema_long+1` should be unsatisfiable here.
        let cfg = base_cfg(); // ema_long = 168
        let max_history = (cfg.ema_long_period as usize).max(50);
        assert_eq!(max_history, 168);
        // buffer_len caps at max_history = 168 < 169 = ema_long+1.
        assert!(max_history < cfg.ema_long_period as usize + 1);
    }

    #[test]
    fn segments_partition() {
        let s = make_segments(100, 6);
        assert_eq!(s.len(), 6);
        for i in 0..5 { assert_eq!(s[i].1, s[i + 1].0); }
        assert_eq!(s.last().unwrap().1, 100);
    }
}
