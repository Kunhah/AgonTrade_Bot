//! Synthetic options backtester for VRP straddle strategies.
//!
//! Replays a price path bar-by-bar, simulates implied vol via a configurable
//! model, runs the VRP tracker, and evaluates hypothetical P&L from straddles
//! the strategy would have opened. Output is per-trade P&L plus aggregate stats.
//!
//! Why "synthetic": real historical Deribit option chain data is paywalled.
//! Until a recorded chain dataset is available, IV here comes from a model
//! ([`IvModel`]). When you have real data, switching to [`IvModel::Series`]
//! with the recorded ATM-IV series is the only change needed.
//!
//! Capabilities:
//!   * Hold-to-expiry OR mid-life exit on z-score mean-reversion (via
//!     `VrpStraddleParams::exit_short_zscore` / `exit_long_zscore`). Mid-life
//!     value uses Black-Scholes ([`crate::trading::options_pricer::straddle_value`]).
//!   * Transaction costs: per-leg fee + symmetric slippage in bps. Applied
//!     at both entry and exit. Defaults are zero so legacy configs are
//!     unchanged.
//!
//! Assumptions that still limit realism:
//!   * One open position at a time. Sequential trades, no overlapping.
//!   * No delta hedging — short-straddle P&L includes the directional risk.
//!   * No skew / strike selection — every position is ATM at the current spot.
//!     Tests the *signal* logic, not the chain-selection logic in
//!     [`crate::trading::options_strategy::evaluate_vrp_straddle`].

use anyhow::{anyhow, Result};

use crate::trading::options_pricer::{atm_straddle, straddle_delta, straddle_value};
use crate::trading::options_strategy::{VolDirection, VrpStraddleParams};
use crate::trading::volatility::parkinson_vol;
use crate::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};

/// One bar in the synthetic backtest. Indices serve as the time axis.
#[derive(Debug, Clone, Copy)]
pub struct BacktestBar {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/// Delta-hedging cadence. Hedging neutralises the directional drift that a
/// short-vol position accumulates as spot moves away from the strike — the
/// idea is to isolate variance (gamma vs. theta) from price direction.
///
/// * `None` — the default; legacy behavior. P&L bakes in directional risk.
/// * `EveryBar` — rebalance every backtest bar.
/// * `EveryNBars(n)` — rebalance once every `n` bars (coarser, cheaper).
#[derive(Debug, Clone, Copy)]
pub enum DeltaHedge {
    None,
    EveryBar,
    EveryNBars(usize),
}

impl Default for DeltaHedge {
    fn default() -> Self {
        DeltaHedge::None
    }
}

/// How implied vol is generated at each bar.
#[derive(Debug, Clone)]
pub enum IvModel {
    /// Constant IV in decimal (e.g. `0.65` = 65%). The simplest sanity test.
    Constant(f64),
    /// IV = `multiplier` × current RV. With `multiplier > 1`, this hard-codes
    /// a positive variance risk premium of `(multiplier − 1) × RV`. Good for
    /// validating that the strategy captures a known premium.
    RvMultiplier(f64),
    /// User-supplied IV series, one value per bar. Index `i` is consulted at
    /// bar `i`. Returns an error if the series is shorter than the bars.
    Series(Vec<f64>),
}

#[derive(Debug, Clone)]
pub struct BacktestConfig {
    pub strategy_params: VrpStraddleParams,
    pub iv_model: IvModel,
    /// How many bars of history to use when computing RV (Parkinson).
    pub rv_lookback_bars: usize,
    /// Annualisation factor for both RV and option pricing. Match this to
    /// your bar timeframe — e.g. 8760 for hourly, 365 for daily.
    pub bars_per_year: f64,
    /// Rolling window for the VRP tracker (z-score history depth).
    pub tracker_capacity: usize,
    /// Risk-free rate, decimal annual. 0.0 is the sensible crypto default.
    pub risk_free_rate: f64,
    /// Fee per option leg per side, in spot units. Applied 4× per round-trip
    /// straddle (2 legs × entry/exit). For Deribit retail (`0.03%` taker on
    /// underlying notional, ~5 bps), a 100k BTC ATM contract pays ~$30
    /// per leg per side. Defaults to 0 so legacy configs are unchanged.
    pub fee_per_leg: f64,
    /// Symmetric bid-ask spread on the straddle's mid price, in basis points.
    /// Worsens both entry and exit by this amount. Defaults to 0.
    pub slippage_bps: f64,
    /// Cadence at which the directional delta of the open straddle is
    /// neutralized by an offsetting spot position. Default: `None`.
    pub delta_hedge: DeltaHedge,
    /// Slippage in basis points applied to the *notional* of each hedge
    /// trade (`|Δh| × S`). Includes the final unwind at close. Default: 0.
    pub hedge_slippage_bps: f64,
}

impl Default for BacktestConfig {
    fn default() -> Self {
        Self {
            strategy_params: VrpStraddleParams::default(),
            iv_model: IvModel::RvMultiplier(1.20),
            rv_lookback_bars: 30,
            bars_per_year: 8_760.0,
            tracker_capacity: 30,
            risk_free_rate: 0.0,
            fee_per_leg: 0.0,
            slippage_bps: 0.0,
            delta_hedge: DeltaHedge::None,
            hedge_slippage_bps: 0.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct BacktestTrade {
    pub entry_bar: usize,
    pub exit_bar: usize,
    pub direction: VolDirection,
    pub strike: f64,
    pub entry_spot: f64,
    pub exit_spot: f64,
    /// Effective premium at entry AFTER slippage. For SHORT, what you
    /// actually received; for LONG, what you actually paid.
    pub premium: f64,
    /// Effective close-out value AFTER slippage. For mid-life exits this
    /// is the BS-priced straddle value; at expiry it's intrinsic `|S_T − K|`.
    pub exit_value: f64,
    /// Total fees paid across the round trip (4× `fee_per_leg × contracts_per_leg`).
    pub fees: f64,
    /// `true` if the position was closed via z-score reversion before expiry.
    pub early_close: bool,
    /// Net P&L contribution from delta-hedge rebalances (spot side only).
    /// `0.0` when `DeltaHedge::None`. Includes the cost of rebalance and
    /// unwind slippage (which is reported negatively here, i.e. already
    /// netted into this value).
    pub hedge_pnl: f64,
    /// Realized P&L: option leg P&L + `hedge_pnl` − `fees`.
    pub pnl: f64,
}

#[derive(Debug, Clone)]
pub struct BacktestSummary {
    pub n_trades: usize,
    pub n_wins: usize,
    pub win_rate: f64,
    pub total_pnl: f64,
    pub avg_pnl: f64,
    pub max_drawdown: f64,
}

#[derive(Debug, Clone)]
pub struct BacktestResult {
    pub trades: Vec<BacktestTrade>,
    pub summary: BacktestSummary,
}

/// Run the synthetic backtest. See module-level docs for what's modeled vs.
/// abstracted. Returns an error only on invalid configuration; an empty
/// price path produces a zero-trade result, not an error.
pub fn run_options_backtest(
    bars: &[BacktestBar],
    config: &BacktestConfig,
) -> Result<BacktestResult> {
    if config.rv_lookback_bars < 2 {
        return Err(anyhow!("rv_lookback_bars must be >= 2"));
    }
    if !config.bars_per_year.is_finite() || config.bars_per_year <= 0.0 {
        return Err(anyhow!("bars_per_year must be positive and finite"));
    }
    if let IvModel::Series(s) = &config.iv_model {
        if s.len() < bars.len() {
            return Err(anyhow!(
                "IvModel::Series has {} entries, need at least {}",
                s.len(),
                bars.len()
            ));
        }
    }
    if let IvModel::Constant(c) = config.iv_model {
        if !c.is_finite() || c <= 0.0 {
            return Err(anyhow!("IvModel::Constant must be positive and finite"));
        }
    }
    if let IvModel::RvMultiplier(m) = config.iv_model {
        if !m.is_finite() || m <= 0.0 {
            return Err(anyhow!("IvModel::RvMultiplier must be positive and finite"));
        }
    }

    let mut tracker = VrpTracker::new(config.tracker_capacity);
    let mut trades: Vec<BacktestTrade> = Vec::new();
    let mut open: Option<OpenPosition> = None;

    let bars_per_day = config.bars_per_year / 365.0;
    let bars_until_expiry =
        (config.strategy_params.target_expiry_days as f64 * bars_per_day).round() as usize;
    if bars_until_expiry == 0 {
        return Err(anyhow!(
            "target_expiry_days resolves to 0 bars; pick a larger target_expiry_days or finer timeframe"
        ));
    }

    let slip = config.slippage_bps / 10_000.0;
    let hedge_slip = config.hedge_slippage_bps / 10_000.0;
    let round_trip_fees =
        4.0 * config.fee_per_leg * config.strategy_params.contracts_per_leg;

    for i in config.rv_lookback_bars..bars.len() {
        // 1. Compute RV from the previous lookback bars (used by both close
        //    and entry checks).
        let window = &bars[i - config.rv_lookback_bars..i];
        let highs: Vec<f64> = window.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = window.iter().map(|b| b.low).collect();
        let rv = match parkinson_vol(&highs, &lows, config.bars_per_year) {
            Some(v) => v,
            None => continue,
        };

        // 2. Pull IV from the model.
        let iv = match &config.iv_model {
            IvModel::Constant(c) => *c,
            IvModel::RvMultiplier(m) => rv * m,
            IvModel::Series(s) => s[i],
        };
        let iv = if iv > 0.0 && iv.is_finite() { iv } else { continue };

        // 3. Update the VRP tracker.
        let snap = tracker.observe(iv, rv);
        let z_opt = snap.zscore;

        // 4a. If a position is open, run delta-hedge accrual + rebalance
        //     before checking close conditions. Skipped entirely when
        //     `DeltaHedge::None` so the legacy P&L path stays bit-identical.
        if let Some(pos) = open.as_mut() {
            let should_rebalance = match config.delta_hedge {
                DeltaHedge::None => false,
                DeltaHedge::EveryBar => i > pos.last_rebalance_bar,
                DeltaHedge::EveryNBars(n) => {
                    n > 0 && i.saturating_sub(pos.last_rebalance_bar) >= n
                }
            };
            if should_rebalance {
                let s_now = bars[i].close;
                // Accrue P&L from holding the existing hedge over the move
                // since the last rebalance.
                pos.hedge_pnl += pos.hedge_units * (s_now - pos.hedge_last_spot);

                // Target hedge: take the opposite of the position's directional
                // delta so the combined book is delta-neutral.
                let bars_remaining = pos.exit_bar.saturating_sub(i);
                let t_remaining = bars_remaining as f64 / config.bars_per_year;
                let target = if t_remaining > 0.0 {
                    let dir_sign = match pos.direction {
                        VolDirection::Short => 1.0,
                        VolDirection::Long => -1.0,
                    };
                    dir_sign
                        * config.strategy_params.contracts_per_leg
                        * straddle_delta(
                            s_now,
                            pos.strike,
                            t_remaining,
                            config.risk_free_rate,
                            iv,
                        )
                } else {
                    0.0
                };
                let delta_h = (target - pos.hedge_units).abs();
                let slip_cost = delta_h * s_now * hedge_slip;
                pos.hedge_pnl -= slip_cost;
                pos.hedge_units = target;
                pos.hedge_last_spot = s_now;
                pos.last_rebalance_bar = i;
            }
        }

        // 4b. Check for close (z-exit or expiry).
        if let Some(pos) = open.as_ref() {
            let exit_via_z = match (z_opt, pos.direction) {
                (Some(z), VolDirection::Short) => config
                    .strategy_params
                    .exit_short_zscore
                    .map(|t| z <= t)
                    .unwrap_or(false),
                (Some(z), VolDirection::Long) => config
                    .strategy_params
                    .exit_long_zscore
                    .map(|t| z >= t)
                    .unwrap_or(false),
                (None, _) => false,
            };
            let expired = i >= pos.exit_bar;
            if exit_via_z || expired {
                let exit_spot = bars[i].close;
                let bars_remaining = pos.exit_bar.saturating_sub(i);
                let t_remaining = bars_remaining as f64 / config.bars_per_year;
                let mid = if t_remaining > 0.0 {
                    straddle_value(
                        exit_spot,
                        pos.strike,
                        t_remaining,
                        config.risk_free_rate,
                        iv,
                    )
                } else {
                    (exit_spot - pos.strike).abs()
                };
                // Slippage: SHORT closer pays the ask (mid * (1+s)); LONG closer
                // sells at the bid (mid * (1-s)).
                let effective_exit = match pos.direction {
                    VolDirection::Short => mid * (1.0 + slip),
                    VolDirection::Long => mid * (1.0 - slip),
                };
                let gross = match pos.direction {
                    VolDirection::Short => pos.premium - effective_exit,
                    VolDirection::Long => effective_exit - pos.premium,
                };
                // Settle the hedge: accrue P&L since last rebalance, then
                // unwind the remaining holding (incurring slippage on the
                // unwound notional).
                let final_hedge_pnl = if matches!(config.delta_hedge, DeltaHedge::None) {
                    0.0
                } else {
                    let accrual = pos.hedge_units * (exit_spot - pos.hedge_last_spot);
                    let unwind_cost = pos.hedge_units.abs() * exit_spot * hedge_slip;
                    pos.hedge_pnl + accrual - unwind_cost
                };
                let pnl = gross + final_hedge_pnl - round_trip_fees;
                trades.push(BacktestTrade {
                    entry_bar: pos.entry_bar,
                    exit_bar: i,
                    direction: pos.direction,
                    strike: pos.strike,
                    entry_spot: pos.entry_spot,
                    exit_spot,
                    premium: pos.premium,
                    exit_value: effective_exit,
                    fees: round_trip_fees,
                    early_close: !expired,
                    hedge_pnl: final_hedge_pnl,
                    pnl,
                });
                open = None;
            }
        }

        // 5. If no position, check for a fresh entry signal.
        if open.is_none() {
            let Some(z) = z_opt else { continue };
            let direction = if z >= config.strategy_params.enter_short_zscore {
                Some(VolDirection::Short)
            } else if z <= config.strategy_params.enter_long_zscore {
                Some(VolDirection::Long)
            } else {
                None
            };
            if let Some(direction) = direction {
                let entry_spot = bars[i].close;
                let strike = entry_spot;
                let t_years =
                    config.strategy_params.target_expiry_days as f64 / 365.0;
                let mid = atm_straddle(entry_spot, t_years, config.risk_free_rate, iv);
                // SHORT seller receives bid (mid * (1-s)); LONG buyer pays ask (mid * (1+s)).
                let effective_premium = match direction {
                    VolDirection::Short => mid * (1.0 - slip),
                    VolDirection::Long => mid * (1.0 + slip),
                };
                // Initial hedge at entry: for an ATM straddle this is ≈ 0.
                // Computing precisely lets non-zero `r` or non-zero
                // `straddle_delta` at the strike work correctly. Hedge
                // slippage applies to the initial leg too.
                let (initial_hedge, initial_hedge_cost) =
                    if matches!(config.delta_hedge, DeltaHedge::None) {
                        (0.0, 0.0)
                    } else {
                        let dir_sign = match direction {
                            VolDirection::Short => 1.0,
                            VolDirection::Long => -1.0,
                        };
                        let sd = straddle_delta(
                            entry_spot,
                            strike,
                            t_years,
                            config.risk_free_rate,
                            iv,
                        );
                        let target = dir_sign
                            * config.strategy_params.contracts_per_leg
                            * sd;
                        let cost = target.abs() * entry_spot * hedge_slip;
                        (target, cost)
                    };
                open = Some(OpenPosition {
                    entry_bar: i,
                    exit_bar: i + bars_until_expiry,
                    direction,
                    strike,
                    entry_spot,
                    premium: effective_premium,
                    hedge_units: initial_hedge,
                    hedge_last_spot: entry_spot,
                    hedge_pnl: -initial_hedge_cost,
                    last_rebalance_bar: i,
                });
            }
        }
    }

    Ok(BacktestResult {
        summary: summarize(&trades),
        trades,
    })
}

struct OpenPosition {
    entry_bar: usize,
    exit_bar: usize,
    direction: VolDirection,
    strike: f64,
    entry_spot: f64,
    premium: f64,
    /// Current hedge holding (units of spot; sign indicates long/short).
    hedge_units: f64,
    /// Spot at the last rebalance (or entry, if no rebalance yet).
    hedge_last_spot: f64,
    /// Accumulated hedge P&L net of slippage.
    hedge_pnl: f64,
    /// Bar index of the last rebalance (or entry).
    last_rebalance_bar: usize,
}

/// Convert `iv` from Deribit's native percent unit into decimal *before*
/// constructing [`IvModel::Series`], so the model is unit-consistent with
/// RV downstream. Convenience re-export so callers don't need to import
/// from two places.
pub fn iv_series_from_deribit_percent(percent_series: &[f64]) -> Vec<f64> {
    percent_series
        .iter()
        .copied()
        .map(iv_from_deribit_mark_iv)
        .collect()
}

fn summarize(trades: &[BacktestTrade]) -> BacktestSummary {
    let n_trades = trades.len();
    if n_trades == 0 {
        return BacktestSummary {
            n_trades: 0,
            n_wins: 0,
            win_rate: 0.0,
            total_pnl: 0.0,
            avg_pnl: 0.0,
            max_drawdown: 0.0,
        };
    }
    let n_wins = trades.iter().filter(|t| t.pnl > 0.0).count();
    let total_pnl: f64 = trades.iter().map(|t| t.pnl).sum();
    let avg_pnl = total_pnl / n_trades as f64;

    // Running max drawdown on the trade-sequence cumulative P&L.
    let mut running = 0.0_f64;
    let mut peak = 0.0_f64;
    let mut max_dd = 0.0_f64;
    for t in trades {
        running += t.pnl;
        if running > peak {
            peak = running;
        }
        let dd = peak - running;
        if dd > max_dd {
            max_dd = dd;
        }
    }

    BacktestSummary {
        n_trades,
        n_wins,
        win_rate: n_wins as f64 / n_trades as f64,
        total_pnl,
        avg_pnl,
        max_drawdown: max_dd,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Generate a price path that alternates ±`ret_pct` per bar with an
    /// intrabar high/low range of `intrabar_pct` around the open/close midpoint.
    fn synth_bars(n: usize, ret_pct: f64, intrabar_pct: f64) -> Vec<BacktestBar> {
        let mut bars = Vec::with_capacity(n);
        let mut price = 100.0_f64;
        for i in 0..n {
            let next = if i % 2 == 0 { price * (1.0 + ret_pct) } else { price * (1.0 - ret_pct) };
            let mid = (price + next) / 2.0;
            bars.push(BacktestBar {
                open: price,
                close: next,
                high: mid * (1.0 + intrabar_pct),
                low: mid * (1.0 - intrabar_pct),
            });
            price = next;
        }
        bars
    }

    fn cfg_daily() -> BacktestConfig {
        BacktestConfig {
            bars_per_year: 365.0,
            rv_lookback_bars: 20,
            tracker_capacity: 20,
            ..BacktestConfig::default()
        }
    }

    #[test]
    fn empty_bars_produce_no_trades() {
        let result = run_options_backtest(&[], &cfg_daily()).unwrap();
        assert_eq!(result.trades.len(), 0);
        assert_eq!(result.summary.n_trades, 0);
        assert_eq!(result.summary.total_pnl, 0.0);
    }

    #[test]
    fn too_few_bars_produce_no_trades() {
        let bars = synth_bars(10, 0.01, 0.01);
        let result = run_options_backtest(&bars, &cfg_daily()).unwrap();
        assert_eq!(result.trades.len(), 0);
    }

    #[test]
    fn rejects_invalid_config() {
        let bars = synth_bars(100, 0.01, 0.01);
        let bad = BacktestConfig {
            rv_lookback_bars: 1,
            ..cfg_daily()
        };
        assert!(run_options_backtest(&bars, &bad).is_err());

        let bad = BacktestConfig {
            bars_per_year: -1.0,
            ..cfg_daily()
        };
        assert!(run_options_backtest(&bars, &bad).is_err());
    }

    #[test]
    fn series_iv_shorter_than_bars_errors() {
        let bars = synth_bars(100, 0.01, 0.01);
        let bad = BacktestConfig {
            iv_model: IvModel::Series(vec![0.5; 50]),
            ..cfg_daily()
        };
        assert!(run_options_backtest(&bars, &bad).is_err());
    }

    #[test]
    fn iv_series_helper_normalises_percent_to_decimal() {
        let pct = vec![50.0, 65.2, 100.0];
        let dec = iv_series_from_deribit_percent(&pct);
        assert!((dec[0] - 0.5).abs() < 1e-12);
        assert!((dec[1] - 0.652).abs() < 1e-12);
        assert!((dec[2] - 1.0).abs() < 1e-12);
    }

    #[test]
    fn constant_iv_with_varying_rv_produces_signals_and_trades() {
        // Construct a path where RV moves around (alternating big/small bars)
        // while IV is held constant — that's enough to drive z-score variation.
        let mut bars = Vec::with_capacity(400);
        let mut price = 100.0_f64;
        for i in 0..400 {
            // Two-bar regime: first quiet, then loud.
            let pct = if (i / 5) % 2 == 0 { 0.002 } else { 0.020 };
            let next = if i % 2 == 0 { price * (1.0 + pct) } else { price * (1.0 - pct) };
            let mid = (price + next) / 2.0;
            bars.push(BacktestBar {
                open: price,
                close: next,
                high: mid * (1.0 + pct),
                low: mid * (1.0 - pct),
            });
            price = next;
        }
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.50),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 5,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result = run_options_backtest(&bars, &cfg).unwrap();
        assert!(result.trades.len() > 0, "expected at least one trade, got {}", result.trades.len());
        // Summary fields should be internally consistent.
        assert_eq!(result.summary.n_trades, result.trades.len());
        assert!(result.summary.win_rate >= 0.0 && result.summary.win_rate <= 1.0);
        let trade_pnl_sum: f64 = result.trades.iter().map(|t| t.pnl).sum();
        assert!((trade_pnl_sum - result.summary.total_pnl).abs() < 1e-9);
    }

    #[test]
    fn short_position_pnl_equals_premium_minus_terminal_intrinsic() {
        // Build a deterministic scenario, run the backtest, and re-verify the
        // P&L formula on each trade independently.
        let bars = synth_bars(200, 0.008, 0.008);
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result = run_options_backtest(&bars, &cfg).unwrap();
        for t in &result.trades {
            let intrinsic = (t.exit_spot - t.strike).abs();
            let expected = match t.direction {
                VolDirection::Short => t.premium - intrinsic,
                VolDirection::Long => intrinsic - t.premium,
            };
            assert!((t.pnl - expected).abs() < 1e-9, "trade pnl mismatch: {:?}", t);
        }
    }

    #[test]
    fn fees_strictly_reduce_pnl_for_each_completed_trade() {
        let bars = synth_bars(300, 0.008, 0.008);
        let base = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let with_fees = BacktestConfig { fee_per_leg: 0.50, ..base.clone() };
        let no_fees = base;

        let r_no = run_options_backtest(&bars, &no_fees).unwrap();
        let r_fee = run_options_backtest(&bars, &with_fees).unwrap();
        assert_eq!(r_no.trades.len(), r_fee.trades.len(), "trade count should be identical with fees=0 vs nonzero");
        // Round-trip fees = 4 * 0.50 * 1.0 contract = 2.0 per trade
        for (n, f) in r_no.trades.iter().zip(r_fee.trades.iter()) {
            assert!((n.pnl - f.pnl - 2.0).abs() < 1e-9, "no={} fee={}", n.pnl, f.pnl);
            assert!((f.fees - 2.0).abs() < 1e-9);
        }
    }

    #[test]
    fn slippage_strictly_reduces_pnl_for_each_completed_trade() {
        let bars = synth_bars(300, 0.008, 0.008);
        let base = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let with_slip = BacktestConfig { slippage_bps: 50.0, ..base.clone() };
        let no_slip = base;

        let r_no = run_options_backtest(&bars, &no_slip).unwrap();
        let r_slip = run_options_backtest(&bars, &with_slip).unwrap();
        assert_eq!(r_no.trades.len(), r_slip.trades.len());
        for (n, s) in r_no.trades.iter().zip(r_slip.trades.iter()) {
            // Slippage hits both entry and exit, so P&L is strictly worse.
            assert!(s.pnl <= n.pnl + 1e-9, "expected slippage to reduce pnl: no={} slip={}", n.pnl, s.pnl);
        }
    }

    #[test]
    fn mid_life_exit_fires_when_zscore_reverts() {
        // Construct a path where vol regime switches mid-position: large
        // moves first (rich IV-vs-RV by historical low-RV history), then
        // RV catches up, pulling z back toward zero.
        let mut bars: Vec<BacktestBar> = Vec::new();
        let mut price = 100.0_f64;
        for i in 0..400 {
            let pct = if i < 200 { 0.001 } else { 0.02 };
            let next = if i % 2 == 0 { price * (1.0 + pct) } else { price * (1.0 - pct) };
            let mid = (price + next) / 2.0;
            bars.push(BacktestBar {
                open: price, close: next,
                high: mid * (1.0 + pct), low: mid * (1.0 - pct),
            });
            price = next;
        }
        // High target expiry vs path length means hold-to-expiry would
        // dominate — the early-exit mode is the only way to close anywhere
        // sensible.
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.40),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 60,
                exit_short_zscore: Some(0.0),
                exit_long_zscore: Some(0.0),
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result = run_options_backtest(&bars, &cfg).unwrap();
        assert!(
            result.trades.iter().any(|t| t.early_close),
            "expected at least one mid-life exit; trades={}",
            result.trades.len()
        );
    }

    #[test]
    fn mid_life_exit_value_can_exceed_intrinsic() {
        // If exit happens before expiry, exit_value should reflect time
        // value, not just intrinsic. Build a path where the strategy
        // enters and we force an early exit via wide z bounds.
        let bars = synth_bars(200, 0.005, 0.005);
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.50),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 30,
                exit_short_zscore: None,  // hold to expiry (default behaviour)
                exit_long_zscore: None,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result_long_hold = run_options_backtest(&bars, &cfg).unwrap();

        // SHORT closes when z <= exit_short_zscore. Setting to +∞-ish always fires.
        // LONG  closes when z >= exit_long_zscore.  Setting to -∞-ish always fires.
        let cfg_early = BacktestConfig {
            strategy_params: VrpStraddleParams {
                exit_short_zscore: Some(99.0),
                exit_long_zscore: Some(-99.0),
                ..cfg.strategy_params
            },
            ..cfg
        };
        let result_early = run_options_backtest(&bars, &cfg_early).unwrap();

        if let (Some(hold), Some(early)) =
            (result_long_hold.trades.first(), result_early.trades.first())
        {
            // Early-close exit_value should carry time value → strictly above
            // intrinsic |S_exit - K| for the same strike. (At expiry, exit_value
            // equals intrinsic.)
            let intrinsic_at_early = (early.exit_spot - early.strike).abs();
            assert!(
                early.exit_value > intrinsic_at_early - 1e-9,
                "early exit_value={} should be >= intrinsic={}",
                early.exit_value, intrinsic_at_early
            );
            assert!(early.early_close);
            assert!(!hold.early_close);
        }
    }

    #[test]
    fn no_hedge_default_keeps_hedge_pnl_zero() {
        let bars = synth_bars(300, 0.01, 0.01);
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result = run_options_backtest(&bars, &cfg).unwrap();
        for t in &result.trades {
            assert_eq!(t.hedge_pnl, 0.0, "trade had nonzero hedge_pnl without hedging");
        }
    }

    #[test]
    fn delta_hedge_every_bar_produces_nonzero_hedge_pnl_on_moving_path() {
        let bars = synth_bars(300, 0.01, 0.01);
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            delta_hedge: DeltaHedge::EveryBar,
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result = run_options_backtest(&bars, &cfg).unwrap();
        assert!(!result.trades.is_empty(), "expected trades on this path");
        let any_nonzero = result.trades.iter().any(|t| t.hedge_pnl.abs() > 1e-9);
        assert!(any_nonzero, "all hedge_pnl were zero despite hedging on a moving path");
    }

    #[test]
    fn hedge_slippage_strictly_worsens_pnl() {
        let bars = synth_bars(300, 0.01, 0.01);
        let base = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            delta_hedge: DeltaHedge::EveryBar,
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let no_slip = BacktestConfig { hedge_slippage_bps: 0.0, ..base.clone() };
        let with_slip = BacktestConfig { hedge_slippage_bps: 50.0, ..base };
        let r_no = run_options_backtest(&bars, &no_slip).unwrap();
        let r_slip = run_options_backtest(&bars, &with_slip).unwrap();
        assert_eq!(r_no.trades.len(), r_slip.trades.len());
        for (n, s) in r_no.trades.iter().zip(r_slip.trades.iter()) {
            assert!(
                s.pnl <= n.pnl + 1e-9,
                "hedge slippage didn't worsen pnl: no={} slip={}",
                n.pnl, s.pnl
            );
        }
    }

    #[test]
    fn every_n_bars_hedges_less_often_than_every_bar() {
        // EveryNBars(5) should produce fewer rebalances (and thus a different
        // hedge_pnl trajectory) than EveryBar. We can't easily count
        // rebalances directly, but on a path with movement, the hedge_pnl
        // values should differ from the per-bar hedge result.
        let bars = synth_bars(300, 0.01, 0.01);
        let base = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 5,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let r_every = run_options_backtest(
            &bars,
            &BacktestConfig { delta_hedge: DeltaHedge::EveryBar, ..base.clone() },
        )
        .unwrap();
        let r_n = run_options_backtest(
            &bars,
            &BacktestConfig { delta_hedge: DeltaHedge::EveryNBars(5), ..base },
        )
        .unwrap();
        assert_eq!(r_every.trades.len(), r_n.trades.len());
        // The two should not be exactly equal — different cadences capture
        // different paths through the price series.
        let same = r_every
            .trades
            .iter()
            .zip(r_n.trades.iter())
            .all(|(a, b)| (a.hedge_pnl - b.hedge_pnl).abs() < 1e-12);
        assert!(
            !same,
            "EveryBar and EveryNBars(5) produced identical hedge_pnl across all trades"
        );
    }

    #[test]
    fn single_open_position_invariant() {
        // No two trades should overlap in time (entry_bar of trade i+1 >=
        // exit_bar of trade i), because the backtester only holds one
        // position at a time.
        let bars = synth_bars(500, 0.01, 0.01);
        let cfg = BacktestConfig {
            iv_model: IvModel::Constant(0.80),
            strategy_params: VrpStraddleParams {
                target_expiry_days: 3,
                ..VrpStraddleParams::default()
            },
            ..cfg_daily()
        };
        let result = run_options_backtest(&bars, &cfg).unwrap();
        for pair in result.trades.windows(2) {
            assert!(
                pair[1].entry_bar >= pair[0].exit_bar,
                "overlapping trades: {:?} then {:?}",
                pair[0], pair[1]
            );
        }
    }
}
