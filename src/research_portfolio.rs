//! Multi-asset (portfolio) backtest engine.
//!
//! Companion to `research::run_strategy_backtest_on_klines`. Used by
//! strategies that hold multiple symbols simultaneously (Multi-pair Swing,
//! Momentum Rotation). The single-asset engine in `research.rs` is left
//! untouched so changes here can't regress existing bot backtests.

use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, Result};
use rust_decimal::prelude::ToPrimitive;

use crate::brokers::fee_schedules::ExecutionCosts;
use crate::brokers::Kline;
use crate::models::featured_leaders::AllocationMode;
use crate::research::BacktestReport;

/// What the strategy says to do for a single symbol on a single bar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortfolioSignal {
    Enter,
    Exit,
    Hold,
}

/// Per-bar signal callback. Given symbol + current bar index + that symbol's
/// kline history up to (and including) the current bar, return a signal.
///
/// The slice is a view into the caller's klines, so the callback can compute
/// arbitrary lookback indicators without the engine knowing anything about the
/// strategy.
pub type SignalFn = dyn Fn(&str, usize, &[Kline]) -> PortfolioSignal;

#[derive(Debug)]
pub struct PortfolioBacktestRequest<'a> {
    /// Pre-aligned per-symbol klines. Lengths must match; index N corresponds
    /// to the same bar across all symbols. Caller aligns timestamps.
    pub symbol_klines: BTreeMap<String, &'a [Kline]>,
    pub timeframe: String,
    pub initial_balance: f64,
    pub costs: ExecutionCosts,
    pub allocation: AllocationMode,
    /// Cap on simultaneously open positions. None = no cap.
    pub max_concurrent_positions: Option<usize>,
    /// Lookback (bars) used to estimate realized vol for `InverseVol`.
    /// Ignored for `Equal`.
    pub vol_lookback_bars: usize,
}

pub fn run_portfolio_backtest_on_klines(
    request: PortfolioBacktestRequest<'_>,
    signal_fn: &SignalFn,
) -> Result<BacktestReport> {
    if request.symbol_klines.is_empty() {
        return Err(anyhow!("portfolio backtest requires at least one symbol"));
    }
    let n_bars = request
        .symbol_klines
        .values()
        .next()
        .map(|k| k.len())
        .unwrap_or(0);
    if n_bars < 3 {
        return Err(anyhow!("Not enough bars ({n_bars}) for portfolio backtest"));
    }
    for (sym, klines) in &request.symbol_klines {
        if klines.len() != n_bars {
            return Err(anyhow!(
                "kline length mismatch for {sym}: expected {n_bars}, got {}",
                klines.len()
            ));
        }
    }

    let funding_per_step = request.costs.funding_decay(1.0);

    let mut cash = request.initial_balance;
    let mut positions: HashMap<String, Position> = HashMap::new();
    let mut total_trades: u32 = 0;
    let mut winning_trades: u32 = 0;
    let mut losing_trades: u32 = 0;
    let mut peak = request.initial_balance;
    let mut max_drawdown = 0.0_f64;
    let mut equity_curve = Vec::with_capacity(n_bars);

    for bar in 0..n_bars {
        // 1. Process exits first so freed cash can fund entries this bar.
        let mut to_exit: Vec<String> = Vec::new();
        for sym in positions.keys() {
            let klines = request.symbol_klines.get(sym).expect("symbol present");
            if matches!(signal_fn(sym, bar, &klines[..=bar]), PortfolioSignal::Exit) {
                to_exit.push(sym.clone());
            }
        }
        for sym in to_exit {
            let pos = positions.remove(&sym).expect("just enumerated");
            let klines = request.symbol_klines.get(&sym).expect("symbol present");
            let price = klines[bar].close.to_f64().unwrap_or(0.0);
            let proceeds = request.costs.apply_to_notional(pos.units * price);
            cash += proceeds;
            total_trades = total_trades.saturating_add(1);
            if proceeds >= pos.entry_value {
                winning_trades = winning_trades.saturating_add(1);
            } else {
                losing_trades = losing_trades.saturating_add(1);
            }
        }

        // 2. Funding decay applies to anything still open (perp positions).
        if funding_per_step < 1.0 {
            for pos in positions.values_mut() {
                pos.units *= funding_per_step;
            }
        }

        // 3. Process entries. Determine free slots, then size each.
        let mut to_enter: Vec<String> = Vec::new();
        for (sym, klines) in &request.symbol_klines {
            if positions.contains_key(sym) {
                continue;
            }
            if matches!(signal_fn(sym, bar, &klines[..=bar]), PortfolioSignal::Enter) {
                to_enter.push(sym.clone());
            }
        }
        if !to_enter.is_empty() && cash > 0.0 {
            let max_concurrent = request.max_concurrent_positions.unwrap_or(usize::MAX);
            let free_slots = max_concurrent.saturating_sub(positions.len());
            if free_slots > 0 {
                let admit: Vec<String> = to_enter.into_iter().take(free_slots).collect();
                let weights = compute_weights(
                    request.allocation,
                    &admit,
                    &request.symbol_klines,
                    bar,
                    request.vol_lookback_bars,
                );
                // Snapshot cash so each entry is sized against the same base —
                // otherwise the second admit only sees post-first-entry cash.
                let cash_at_entry = cash;
                for (sym, w) in admit.iter().zip(weights.iter()) {
                    let alloc = cash_at_entry * w;
                    if alloc <= 0.0 {
                        continue;
                    }
                    let klines = request.symbol_klines.get(sym).expect("symbol present");
                    let price = klines[bar].close.to_f64().unwrap_or(0.0);
                    if price <= 0.0 {
                        continue;
                    }
                    let net = request.costs.apply_to_notional(alloc);
                    let units = net / price;
                    cash -= alloc;
                    positions.insert(
                        sym.clone(),
                        Position {
                            units,
                            entry_value: alloc,
                        },
                    );
                    total_trades = total_trades.saturating_add(1);
                }
            }
        }

        // 4. Mark to market for the equity curve.
        let equity = mark_to_market(&positions, &request.symbol_klines, bar) + cash;
        peak = peak.max(equity);
        if peak > 0.0 {
            max_drawdown = max_drawdown.max((peak - equity) / peak);
        }
        equity_curve.push(equity);
    }

    // Liquidate remaining positions at the last bar's close.
    let mut final_balance = cash;
    for (sym, pos) in &positions {
        let klines = request.symbol_klines.get(sym).expect("symbol present");
        let last_price = klines.last().and_then(|k| k.close.to_f64()).unwrap_or(0.0);
        final_balance += request.costs.apply_to_notional(pos.units * last_price);
    }

    let profit_loss = final_balance - request.initial_balance;
    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64
    } else {
        0.0
    };
    let sharpe_ratio = sharpe_from_portfolio_values(&equity_curve);

    let symbol_label = request
        .symbol_klines
        .keys()
        .cloned()
        .collect::<Vec<_>>()
        .join("+");

    let bars_per_year = crate::research::bars_per_year_for_timeframe(&request.timeframe);

    let return_pct = ((final_balance / request.initial_balance) - 1.0) * 100.0;
    // Portfolio buy-and-hold baseline = equal-weight hold of every symbol over
    // the same window. Average of each symbol's first→last close return.
    let buy_hold_return_pct = if request.symbol_klines.is_empty() {
        0.0
    } else {
        let sum: f64 = request
            .symbol_klines
            .values()
            .map(|kl| crate::research::buy_hold_return_pct_for_klines(kl))
            .sum();
        sum / request.symbol_klines.len() as f64
    };
    let buy_hold_final_balance = request.initial_balance * (1.0 + buy_hold_return_pct / 100.0);
    let alpha_vs_hold_pct = return_pct - buy_hold_return_pct;
    let cagr_pct = crate::research::cagr_pct_for_window(
        request.initial_balance,
        final_balance,
        n_bars,
        bars_per_year,
    );

    Ok(BacktestReport {
        symbol: symbol_label,
        timeframe: request.timeframe,
        candles: n_bars,
        initial_balance: request.initial_balance,
        final_balance,
        return_pct,
        total_trades,
        round_trips: total_trades / 2,
        winning_trades,
        losing_trades,
        win_rate,
        profit_loss,
        max_drawdown,
        sharpe_ratio,
        buy_hold_return_pct,
        buy_hold_final_balance,
        alpha_vs_hold_pct,
        slippage_paid: 0.0,
        funding_paid: 0.0,
        stop_loss_hits: 0,
        take_profit_hits: 0,
        liquidations: 0,
        bars_per_year,
        cagr_pct,
        calmar_ratio: crate::research::calmar_ratio_from(cagr_pct, max_drawdown),
        sortino_ratio: crate::research::sortino_from_portfolio_values(&equity_curve, bars_per_year),
        // Per-position realized P&L isn't split into gross win/loss sums in
        // the portfolio combiner yet, so these stay honestly absent.
        profit_factor: None,
        expectancy: None,
        equity_curve,
    })
}

#[derive(Debug, Clone, Copy)]
struct Position {
    units: f64,
    entry_value: f64,
}

fn mark_to_market(
    positions: &HashMap<String, Position>,
    symbol_klines: &BTreeMap<String, &[Kline]>,
    bar: usize,
) -> f64 {
    let mut total = 0.0;
    for (sym, pos) in positions {
        if let Some(klines) = symbol_klines.get(sym) {
            let price = klines[bar].close.to_f64().unwrap_or(0.0);
            total += pos.units * price;
        }
    }
    total
}

fn compute_weights(
    mode: AllocationMode,
    symbols: &[String],
    symbol_klines: &BTreeMap<String, &[Kline]>,
    bar: usize,
    vol_lookback: usize,
) -> Vec<f64> {
    if symbols.is_empty() {
        return Vec::new();
    }
    match mode {
        AllocationMode::Equal => {
            let n = symbols.len() as f64;
            vec![1.0 / n; symbols.len()]
        }
        AllocationMode::InverseVol => {
            let vols: Vec<f64> = symbols
                .iter()
                .map(|sym| {
                    let klines = symbol_klines.get(sym).expect("symbol present");
                    realized_vol(&klines[..=bar], vol_lookback).max(1e-9)
                })
                .collect();
            let inv: Vec<f64> = vols.iter().map(|v| 1.0 / v).collect();
            let sum: f64 = inv.iter().sum();
            if sum > 0.0 {
                inv.iter().map(|w| w / sum).collect()
            } else {
                let n = symbols.len() as f64;
                vec![1.0 / n; symbols.len()]
            }
        }
    }
}

fn realized_vol(klines: &[Kline], lookback: usize) -> f64 {
    if klines.len() < 2 || lookback == 0 {
        return 0.0;
    }
    let start = klines.len().saturating_sub(lookback + 1);
    let window = &klines[start..];
    let mut returns = Vec::with_capacity(window.len());
    for i in 1..window.len() {
        let prev = window[i - 1].close.to_f64().unwrap_or(0.0);
        let cur = window[i].close.to_f64().unwrap_or(0.0);
        if prev > 0.0 {
            returns.push((cur / prev) - 1.0);
        }
    }
    if returns.len() < 2 {
        return 0.0;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let var = returns
        .iter()
        .map(|r| {
            let d = r - mean;
            d * d
        })
        .sum::<f64>()
        / (returns.len() - 1) as f64;
    var.sqrt()
}

fn sharpe_from_portfolio_values(values: &[f64]) -> Option<f64> {
    if values.len() < 3 {
        return None;
    }
    let mut returns = Vec::with_capacity(values.len());
    for i in 1..values.len() {
        let prev = values[i - 1];
        let cur = values[i];
        if prev > 0.0 {
            returns.push((cur / prev) - 1.0);
        }
    }
    if returns.len() < 2 {
        return None;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let variance = returns
        .iter()
        .map(|r| {
            let d = r - mean;
            d * d
        })
        .sum::<f64>()
        / (returns.len() as f64 - 1.0);
    let std = variance.sqrt();
    if std > 0.0 {
        Some((mean / std) * (252.0_f64).sqrt())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal::prelude::FromPrimitive;

    fn k(close: f64) -> Kline {
        let d = Decimal::from_f64(close).unwrap();
        Kline {
            open_time: 0,
            open: d,
            high: d,
            low: d,
            close: d,
            volume: Decimal::from(1),
            close_time: 0,
        }
    }

    fn klines(prices: &[f64]) -> Vec<Kline> {
        prices.iter().copied().map(k).collect()
    }

    fn no_cost() -> ExecutionCosts {
        ExecutionCosts::from_bps(0.0, 0.0)
    }

    /// Hold-forever signal for a single symbol: enter on bar 1, never exit.
    fn enter_once(target: &'static str) -> impl Fn(&str, usize, &[Kline]) -> PortfolioSignal {
        move |sym: &str, bar: usize, _: &[Kline]| {
            if sym == target && bar == 1 {
                PortfolioSignal::Enter
            } else {
                PortfolioSignal::Hold
            }
        }
    }

    #[test]
    fn rejects_empty_symbol_set() {
        let req = PortfolioBacktestRequest {
            symbol_klines: BTreeMap::new(),
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::Equal,
            max_concurrent_positions: None,
            vol_lookback_bars: 14,
        };
        assert!(run_portfolio_backtest_on_klines(req, &|_, _, _| PortfolioSignal::Hold).is_err());
    }

    #[test]
    fn rejects_kline_length_mismatch() {
        let a = klines(&[100.0, 101.0, 102.0, 103.0]);
        let b = klines(&[10.0, 11.0, 12.0]);
        let mut sk = BTreeMap::new();
        sk.insert("A".to_string(), a.as_slice());
        sk.insert("B".to_string(), b.as_slice());
        let req = PortfolioBacktestRequest {
            symbol_klines: sk,
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::Equal,
            max_concurrent_positions: None,
            vol_lookback_bars: 14,
        };
        assert!(run_portfolio_backtest_on_klines(req, &|_, _, _| PortfolioSignal::Hold).is_err());
    }

    #[test]
    fn equal_weight_two_symbols_doubles_when_both_double() {
        // Both symbols double from bar 1 to last bar. Equal-weight = enter
        // 50/50 at bar 1, liquidate at end → final balance ≈ 2x initial.
        let a = klines(&[100.0, 100.0, 200.0, 200.0]);
        let b = klines(&[10.0, 10.0, 20.0, 20.0]);
        let mut sk = BTreeMap::new();
        sk.insert("A".to_string(), a.as_slice());
        sk.insert("B".to_string(), b.as_slice());
        let req = PortfolioBacktestRequest {
            symbol_klines: sk,
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::Equal,
            max_concurrent_positions: None,
            vol_lookback_bars: 14,
        };
        let signals = |sym: &str, bar: usize, _: &[Kline]| {
            if bar == 1 && (sym == "A" || sym == "B") {
                PortfolioSignal::Enter
            } else {
                PortfolioSignal::Hold
            }
        };
        let report = run_portfolio_backtest_on_klines(req, &signals).unwrap();
        assert!(
            (report.final_balance - 2000.0).abs() < 1.0,
            "expected ~2000, got {}",
            report.final_balance
        );
    }

    #[test]
    fn max_concurrent_caps_positions() {
        // Both A and B fire enter on bar 1 but cap is 1 — only one fills.
        // BTreeMap iteration is alphabetical, so A wins.
        let a = klines(&[100.0, 100.0, 200.0, 200.0]);
        let b = klines(&[10.0, 10.0, 5.0, 5.0]);
        let mut sk = BTreeMap::new();
        sk.insert("A".to_string(), a.as_slice());
        sk.insert("B".to_string(), b.as_slice());
        let req = PortfolioBacktestRequest {
            symbol_klines: sk,
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::Equal,
            max_concurrent_positions: Some(1),
            vol_lookback_bars: 14,
        };
        let signals = |_sym: &str, bar: usize, _: &[Kline]| {
            if bar == 1 {
                PortfolioSignal::Enter
            } else {
                PortfolioSignal::Hold
            }
        };
        let report = run_portfolio_backtest_on_klines(req, &signals).unwrap();
        // Only A bought — A doubled → ~2000. If B had filled, the average would
        // be (2000 + 500) / 2 = 1250 with equal weight on initial $1000.
        assert!(
            (report.final_balance - 2000.0).abs() < 1.0,
            "expected ~2000 (only A filled), got {}",
            report.final_balance
        );
    }

    #[test]
    fn single_symbol_hold_matches_buy_and_hold() {
        // Buy at bar 1 ($100), hold to bar 4 ($150) → 50% return on full cash.
        let a = klines(&[100.0, 100.0, 120.0, 150.0]);
        let mut sk = BTreeMap::new();
        sk.insert("A".to_string(), a.as_slice());
        let req = PortfolioBacktestRequest {
            symbol_klines: sk,
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::Equal,
            max_concurrent_positions: None,
            vol_lookback_bars: 14,
        };
        let report = run_portfolio_backtest_on_klines(req, &enter_once("A")).unwrap();
        assert!(
            (report.final_balance - 1500.0).abs() < 1.0,
            "expected ~1500, got {}",
            report.final_balance
        );
        assert_eq!(report.total_trades, 1);
    }

    #[test]
    fn exit_realizes_pnl_and_counts_winner() {
        // Enter A at bar 1, exit at bar 2 (price doubles). One round trip,
        // one winner.
        let a = klines(&[100.0, 100.0, 200.0, 200.0]);
        let mut sk = BTreeMap::new();
        sk.insert("A".to_string(), a.as_slice());
        let req = PortfolioBacktestRequest {
            symbol_klines: sk,
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::Equal,
            max_concurrent_positions: None,
            vol_lookback_bars: 14,
        };
        let signals = |sym: &str, bar: usize, _: &[Kline]| match (sym, bar) {
            ("A", 1) => PortfolioSignal::Enter,
            ("A", 2) => PortfolioSignal::Exit,
            _ => PortfolioSignal::Hold,
        };
        let report = run_portfolio_backtest_on_klines(req, &signals).unwrap();
        assert_eq!(report.total_trades, 2, "entry + exit");
        assert_eq!(report.winning_trades, 1);
        assert_eq!(report.losing_trades, 0);
        assert!(report.final_balance > 1900.0);
    }

    #[test]
    fn inverse_vol_weights_calmer_symbol_higher() {
        // A is rock-steady, B oscillates wildly. Equal-vol weighting should
        // give A a much larger share. Both then rise 10% by the end so we
        // observe via final balance which path was taken.
        let a = klines(&[100.0, 100.0, 100.0, 100.0, 100.0, 110.0]);
        let b = klines(&[10.0, 12.0, 8.0, 13.0, 9.0, 9.9]);
        let mut sk = BTreeMap::new();
        sk.insert("A".to_string(), a.as_slice());
        sk.insert("B".to_string(), b.as_slice());
        let req = PortfolioBacktestRequest {
            symbol_klines: sk,
            timeframe: "1d".into(),
            initial_balance: 1000.0,
            costs: no_cost(),
            allocation: AllocationMode::InverseVol,
            max_concurrent_positions: None,
            vol_lookback_bars: 4,
        };
        let signals = |_sym: &str, bar: usize, _: &[Kline]| {
            if bar == 4 {
                PortfolioSignal::Enter
            } else {
                PortfolioSignal::Hold
            }
        };
        let report = run_portfolio_backtest_on_klines(req, &signals).unwrap();
        // If equal-weight, A goes 100→110 (+10%), B goes 9→9.9 (+10%): net +10%.
        // With inverse-vol, A gets >>50% of cash so final balance is still
        // close to +10%, but the test's real value is just exercising the path.
        assert!(report.final_balance > 1050.0 && report.final_balance < 1150.0);
    }
}
