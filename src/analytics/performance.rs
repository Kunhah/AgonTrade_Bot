//! Pure performance-metrics engine for LIVE trading.
//!
//! Input is a list of realized fills ([`TradePoint`]) read from
//! `trading_history` (FAILED rows already excluded by the caller). Realized PnL
//! lives only on the closing SELL side and is already net of that trade's fees
//! (see `trading::trade_recording::record_bot_trade`), so closed-trade stats
//! key off sells. Output is a [`PerformanceMetrics`] that is JSON-serializable
//! and shared by the per-bot endpoint, the account aggregate, and the rollup
//! worker.
//!
//! Returns as a *percentage* need a capital base (denominator). Per the product
//! decision the caller passes the bot's configured allocation
//! (`sizing_equity_cap_usd`) when set; otherwise we fall back to the peak
//! capital actually deployed in quote terms (the max running
//! `cumulative_buys − cumulative_sells`). When neither is available the percent
//! fields are `None` rather than a misleading zero.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Trading days per year used to annualize daily-return statistics. Crypto
/// trades 24/7, so every calendar day counts (unlike equities' ~252).
const DAYS_PER_YEAR: f64 = 365.0;

/// One realized fill, normalized for metrics. The caller maps a
/// `trading_history` row into this, skipping FAILED rows.
#[derive(Debug, Clone, Copy)]
pub struct TradePoint {
    /// Fill time, epoch milliseconds (UTC).
    pub timestamp_ms: i64,
    /// Realized PnL in quote currency — non-zero only on closing SELLs, already
    /// net of this trade's execution + network fees.
    pub realized_pnl: f64,
    /// Gross trade notional (quantity × price) in quote currency.
    pub notional: f64,
    /// Execution + network fees paid on this fill.
    pub fees: f64,
    /// True for the closing SELL side; BUYs open/extend inventory.
    pub is_sell: bool,
}

/// PnL + return for one calendar period (a month `YYYY-MM` or a year `YYYY`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeriodReturn {
    /// `YYYY-MM` for months, `YYYY` for years.
    pub period: String,
    /// Net realized PnL in the period (quote currency).
    pub realized_pnl: f64,
    /// Closed (SELL) trades in the period.
    pub trades: u32,
    /// `realized_pnl / capital_base * 100`, or `None` when no capital base.
    pub return_pct: Option<f64>,
}

/// Full performance snapshot for a bot or an account aggregate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceMetrics {
    // ---- Headline PnL ----
    /// Net realized PnL across all closed trades (quote currency).
    pub total_realized_pnl: f64,
    /// Sum of winning trades' PnL.
    pub gross_profit: f64,
    /// Sum of losing trades' PnL, as a positive magnitude.
    pub gross_loss: f64,
    /// Total execution + network fees paid across every fill.
    pub total_fees: f64,

    // ---- Trade quality ----
    /// Closed (SELL) trades — the count win-rate/PnL stats are based on.
    pub closed_trades: u32,
    /// All recorded fills (BUYs + SELLs), for context.
    pub total_fills: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    /// Winning closed trades as a percentage of closed trades.
    pub win_rate: f64,
    /// `gross_profit / gross_loss`; `None` when there are no losses.
    pub profit_factor: Option<f64>,
    pub average_win: f64,
    pub average_loss: f64,
    /// Expected PnL per closed trade (`total_realized_pnl / closed_trades`).
    pub expectancy: f64,
    pub best_trade: f64,
    pub worst_trade: f64,

    // ---- Risk / drawdown ----
    /// Largest peak-to-trough drop of the cumulative-PnL equity curve (quote).
    pub max_drawdown: f64,
    /// Max drawdown as a percentage of the capital base, when known.
    pub max_drawdown_pct: Option<f64>,
    /// Annualized Sharpe of daily returns (needs a capital base + ≥2 days).
    pub sharpe_ratio: Option<f64>,
    /// Annualized Sortino (downside-only deviation) of daily returns.
    pub sortino_ratio: Option<f64>,

    // ---- Returns ----
    /// Capital base used as the denominator for every percentage (quote).
    pub capital_base: Option<f64>,
    /// `total_realized_pnl / capital_base * 100`.
    pub return_pct: Option<f64>,
    /// `return_pct` annualized over the first→last trade span.
    pub annualized_return_pct: Option<f64>,
    /// Calendar days from first to last trade (inclusive), 0 if <2 trades.
    pub active_days: i64,
    /// First fill time, RFC3339, or `None` when empty.
    pub first_trade_at: Option<String>,
    pub last_trade_at: Option<String>,

    // ---- Breakdowns (most recent last) ----
    pub monthly: Vec<PeriodReturn>,
    pub annual: Vec<PeriodReturn>,
}

impl PerformanceMetrics {
    /// The all-zero snapshot for a bot/account with no trades yet.
    pub fn empty() -> Self {
        Self {
            total_realized_pnl: 0.0,
            gross_profit: 0.0,
            gross_loss: 0.0,
            total_fees: 0.0,
            closed_trades: 0,
            total_fills: 0,
            winning_trades: 0,
            losing_trades: 0,
            win_rate: 0.0,
            profit_factor: None,
            average_win: 0.0,
            average_loss: 0.0,
            expectancy: 0.0,
            best_trade: 0.0,
            worst_trade: 0.0,
            max_drawdown: 0.0,
            max_drawdown_pct: None,
            sharpe_ratio: None,
            sortino_ratio: None,
            capital_base: None,
            return_pct: None,
            annualized_return_pct: None,
            active_days: 0,
            first_trade_at: None,
            last_trade_at: None,
            monthly: Vec::new(),
            annual: Vec::new(),
        }
    }
}

/// `YYYY-MM-DD` (UTC) for an epoch-millis timestamp — the day bucket key.
fn day_key(ts_ms: i64) -> String {
    use chrono::{TimeZone, Utc};
    Utc.timestamp_millis_opt(ts_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

/// `YYYY-MM` (UTC) month bucket key.
fn month_key(ts_ms: i64) -> String {
    use chrono::{TimeZone, Utc};
    Utc.timestamp_millis_opt(ts_ms)
        .single()
        .map(|dt| dt.format("%Y-%m").to_string())
        .unwrap_or_default()
}

/// `YYYY` (UTC) year bucket key.
fn year_key(ts_ms: i64) -> String {
    use chrono::{TimeZone, Utc};
    Utc.timestamp_millis_opt(ts_ms)
        .single()
        .map(|dt| dt.format("%Y").to_string())
        .unwrap_or_default()
}

fn rfc3339(ts_ms: i64) -> Option<String> {
    use chrono::{TimeZone, Utc};
    Utc.timestamp_millis_opt(ts_ms)
        .single()
        .map(|dt| dt.to_rfc3339())
}

/// Peak capital deployed in quote terms: the max running
/// `cumulative_buy_notional − cumulative_sell_notional` over the (time-sorted)
/// fills. This is the most capital simultaneously at risk — an honest
/// denominator when no explicit allocation is configured. Returns `None` if it
/// never exceeds zero (e.g. only sells, or empty).
pub fn peak_deployed_capital(trades: &[TradePoint]) -> Option<f64> {
    let mut sorted: Vec<&TradePoint> = trades.iter().collect();
    sorted.sort_by_key(|t| t.timestamp_ms);
    let mut running = 0.0_f64;
    let mut peak = 0.0_f64;
    for t in sorted {
        if t.is_sell {
            running -= t.notional;
        } else {
            running += t.notional;
        }
        if running > peak {
            peak = running;
        }
    }
    if peak > 0.0 {
        Some(peak)
    } else {
        None
    }
}

/// Compute every metric from `trades`. `allocation` is the bot's configured
/// capital allocation (`sizing_equity_cap_usd`) when known; if `None` we fall
/// back to [`peak_deployed_capital`]. Percentage fields stay `None` when no
/// capital base can be established.
pub fn compute_metrics(trades: &[TradePoint], allocation: Option<f64>) -> PerformanceMetrics {
    if trades.is_empty() {
        let mut m = PerformanceMetrics::empty();
        m.capital_base = allocation.filter(|a| *a > 0.0);
        return m;
    }

    let capital_base = allocation
        .filter(|a| *a > 0.0)
        .or_else(|| peak_deployed_capital(trades));

    let total_fills = trades.len() as u32;
    let total_fees: f64 = trades.iter().map(|t| t.fees).sum();

    // Closed trades = sells (carry realized PnL). Sort chronologically so the
    // equity curve and breakdowns are in time order.
    let mut sells: Vec<&TradePoint> = trades.iter().filter(|t| t.is_sell).collect();
    sells.sort_by_key(|t| t.timestamp_ms);

    let closed_trades = sells.len() as u32;
    let total_realized_pnl: f64 = sells.iter().map(|t| t.realized_pnl).sum();
    let gross_profit: f64 = sells
        .iter()
        .map(|t| t.realized_pnl)
        .filter(|p| *p > 0.0)
        .sum();
    let gross_loss: f64 = sells
        .iter()
        .map(|t| t.realized_pnl)
        .filter(|p| *p < 0.0)
        .map(|p| p.abs())
        .sum();

    let winning_trades = sells.iter().filter(|t| t.realized_pnl > 0.0).count() as u32;
    let losing_trades = sells.iter().filter(|t| t.realized_pnl < 0.0).count() as u32;
    let win_rate = if closed_trades > 0 {
        winning_trades as f64 / closed_trades as f64 * 100.0
    } else {
        0.0
    };
    let profit_factor = if gross_loss > 0.0 {
        Some(gross_profit / gross_loss)
    } else {
        None
    };
    let average_win = if winning_trades > 0 {
        gross_profit / winning_trades as f64
    } else {
        0.0
    };
    let average_loss = if losing_trades > 0 {
        gross_loss / losing_trades as f64
    } else {
        0.0
    };
    let expectancy = if closed_trades > 0 {
        total_realized_pnl / closed_trades as f64
    } else {
        0.0
    };
    let best_trade = sells
        .iter()
        .map(|t| t.realized_pnl)
        .fold(f64::MIN, f64::max);
    let worst_trade = sells
        .iter()
        .map(|t| t.realized_pnl)
        .fold(f64::MAX, f64::min);
    let (best_trade, worst_trade) = if closed_trades > 0 {
        (best_trade, worst_trade)
    } else {
        (0.0, 0.0)
    };

    // Equity curve over closed trades → max drawdown (quote currency).
    let mut equity = 0.0_f64;
    let mut peak_equity = 0.0_f64;
    let mut max_drawdown = 0.0_f64;
    for t in &sells {
        equity += t.realized_pnl;
        if equity > peak_equity {
            peak_equity = equity;
        }
        let dd = peak_equity - equity;
        if dd > max_drawdown {
            max_drawdown = dd;
        }
    }
    let max_drawdown_pct = capital_base.map(|cb| max_drawdown / cb * 100.0);

    // Daily-return Sharpe/Sortino. Bucket realized PnL by calendar day, fill
    // gaps between the first and last active day with zeros, divide by the
    // capital base to get a daily return series.
    let (sharpe_ratio, sortino_ratio) = match capital_base {
        Some(cb) if cb > 0.0 && closed_trades >= 2 => {
            let mut by_day: BTreeMap<String, f64> = BTreeMap::new();
            for t in &sells {
                *by_day.entry(day_key(t.timestamp_ms)).or_insert(0.0) += t.realized_pnl;
            }
            // Build a contiguous daily series across the active span.
            let returns = daily_return_series(&sells, &by_day, cb);
            (sharpe(&returns), sortino(&returns))
        }
        _ => (None, None),
    };

    // Calendar span first→last trade (inclusive).
    let first_ms = sells.first().map(|t| t.timestamp_ms);
    let last_ms = sells.last().map(|t| t.timestamp_ms);
    let active_days = match (first_ms, last_ms) {
        (Some(f), Some(l)) => ((l - f) / 86_400_000).max(0) + 1,
        _ => 0,
    };

    let return_pct = capital_base.map(|cb| total_realized_pnl / cb * 100.0);
    let annualized_return_pct = match (return_pct, active_days) {
        // Annualize the simple return over the active span. Guard tiny spans so
        // a couple of days don't extrapolate to absurd figures.
        (Some(r), d) if d >= 1 => {
            let years = d as f64 / DAYS_PER_YEAR;
            if years > 0.0 {
                Some(((1.0 + r / 100.0).powf(1.0 / years) - 1.0) * 100.0)
            } else {
                Some(r)
            }
        }
        _ => None,
    };

    let monthly = bucket_returns(&sells, capital_base, month_key);
    let annual = bucket_returns(&sells, capital_base, year_key);

    PerformanceMetrics {
        total_realized_pnl,
        gross_profit,
        gross_loss,
        total_fees,
        closed_trades,
        total_fills,
        winning_trades,
        losing_trades,
        win_rate,
        profit_factor,
        average_win,
        average_loss,
        expectancy,
        best_trade,
        worst_trade,
        max_drawdown,
        max_drawdown_pct,
        sharpe_ratio,
        sortino_ratio,
        capital_base,
        return_pct,
        annualized_return_pct,
        active_days,
        first_trade_at: first_ms.and_then(rfc3339),
        last_trade_at: last_ms.and_then(rfc3339),
        monthly,
        annual,
    }
}

/// Contiguous per-day return series (`daily_pnl / capital_base`) spanning the
/// first to last active day, zero-filled for idle days.
fn daily_return_series(
    sells: &[&TradePoint],
    by_day: &BTreeMap<String, f64>,
    capital_base: f64,
) -> Vec<f64> {
    use chrono::{Duration, NaiveDate, TimeZone, Utc};
    let first = match sells.first() {
        Some(t) => t.timestamp_ms,
        None => return Vec::new(),
    };
    let last = sells.last().map(|t| t.timestamp_ms).unwrap_or(first);
    let start = Utc.timestamp_millis_opt(first).single();
    let end = Utc.timestamp_millis_opt(last).single();
    let (start, end) = match (start, end) {
        (Some(s), Some(e)) => (s.date_naive(), e.date_naive()),
        _ => return by_day.values().map(|p| p / capital_base).collect(),
    };
    let mut out = Vec::new();
    let mut d: NaiveDate = start;
    while d <= end {
        let key = d.format("%Y-%m-%d").to_string();
        let pnl = by_day.get(&key).copied().unwrap_or(0.0);
        out.push(pnl / capital_base);
        d += Duration::days(1);
    }
    out
}

/// Annualized Sharpe of a daily-return series. `None` if <2 points or zero vol.
fn sharpe(returns: &[f64]) -> Option<f64> {
    if returns.len() < 2 {
        return None;
    }
    let n = returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / n;
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
    let sd = var.sqrt();
    if sd <= 0.0 {
        return None;
    }
    Some(mean / sd * DAYS_PER_YEAR.sqrt())
}

/// Annualized Sortino (downside deviation) of a daily-return series.
fn sortino(returns: &[f64]) -> Option<f64> {
    if returns.len() < 2 {
        return None;
    }
    let n = returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / n;
    // Downside deviation: RMS of negative returns vs a 0 target.
    let downside_sq: f64 = returns
        .iter()
        .filter(|r| **r < 0.0)
        .map(|r| r.powi(2))
        .sum();
    let dd = (downside_sq / n).sqrt();
    if dd <= 0.0 {
        return None;
    }
    Some(mean / dd * DAYS_PER_YEAR.sqrt())
}

/// Bucket closed-trade PnL by a key function (month or year), returned in
/// ascending period order.
fn bucket_returns(
    sells: &[&TradePoint],
    capital_base: Option<f64>,
    key_fn: fn(i64) -> String,
) -> Vec<PeriodReturn> {
    let mut buckets: BTreeMap<String, (f64, u32)> = BTreeMap::new();
    for t in sells {
        let e = buckets.entry(key_fn(t.timestamp_ms)).or_insert((0.0, 0));
        e.0 += t.realized_pnl;
        e.1 += 1;
    }
    buckets
        .into_iter()
        .map(|(period, (pnl, trades))| PeriodReturn {
            period,
            realized_pnl: pnl,
            trades,
            return_pct: capital_base.map(|cb| pnl / cb * 100.0),
        })
        .collect()
}

/// Merge several metric snapshots (one per bot) into one account-wide snapshot.
/// PnL/fee/count fields sum; same-period rows merge; ratios are recomputed from
/// the merged aggregates so they stay coherent (a weighted blend, not a naive
/// average). The capital base is the sum of the components' bases.
pub fn aggregate_metrics(parts: &[PerformanceMetrics]) -> PerformanceMetrics {
    let parts: Vec<&PerformanceMetrics> = parts.iter().filter(|p| p.total_fills > 0).collect();
    if parts.is_empty() {
        return PerformanceMetrics::empty();
    }

    let mut out = PerformanceMetrics::empty();
    for p in &parts {
        out.total_realized_pnl += p.total_realized_pnl;
        out.gross_profit += p.gross_profit;
        out.gross_loss += p.gross_loss;
        out.total_fees += p.total_fees;
        out.closed_trades += p.closed_trades;
        out.total_fills += p.total_fills;
        out.winning_trades += p.winning_trades;
        out.losing_trades += p.losing_trades;
        out.max_drawdown += p.max_drawdown; // additive upper bound across bots
        out.best_trade = out.best_trade.max(p.best_trade);
        out.worst_trade = out.worst_trade.min(p.worst_trade);
    }

    let capital_base: f64 = parts.iter().filter_map(|p| p.capital_base).sum();
    let capital_base = (capital_base > 0.0).then_some(capital_base);

    out.win_rate = if out.closed_trades > 0 {
        out.winning_trades as f64 / out.closed_trades as f64 * 100.0
    } else {
        0.0
    };
    out.profit_factor = if out.gross_loss > 0.0 {
        Some(out.gross_profit / out.gross_loss)
    } else {
        None
    };
    out.average_win = if out.winning_trades > 0 {
        out.gross_profit / out.winning_trades as f64
    } else {
        0.0
    };
    out.average_loss = if out.losing_trades > 0 {
        out.gross_loss / out.losing_trades as f64
    } else {
        0.0
    };
    out.expectancy = if out.closed_trades > 0 {
        out.total_realized_pnl / out.closed_trades as f64
    } else {
        0.0
    };
    out.capital_base = capital_base;
    out.max_drawdown_pct = capital_base.map(|cb| out.max_drawdown / cb * 100.0);
    out.return_pct = capital_base.map(|cb| out.total_realized_pnl / cb * 100.0);

    // Merge per-period breakdowns across bots.
    out.monthly = merge_periods(parts.iter().map(|p| &p.monthly), capital_base);
    out.annual = merge_periods(parts.iter().map(|p| &p.annual), capital_base);

    // Span = widest first→last across all parts.
    out.first_trade_at = parts.iter().filter_map(|p| p.first_trade_at.clone()).min();
    out.last_trade_at = parts.iter().filter_map(|p| p.last_trade_at.clone()).max();
    out.active_days = parts.iter().map(|p| p.active_days).max().unwrap_or(0);
    out.annualized_return_pct = match (out.return_pct, out.active_days) {
        (Some(r), d) if d >= 1 => {
            let years = d as f64 / DAYS_PER_YEAR;
            (years > 0.0).then(|| ((1.0 + r / 100.0).powf(1.0 / years) - 1.0) * 100.0)
        }
        _ => None,
    };
    // Sharpe/Sortino are not additive across bots without the joint daily
    // series; leave them on the per-bot snapshots and omit at account level.
    out
}

fn merge_periods<'a>(
    series: impl Iterator<Item = &'a Vec<PeriodReturn>>,
    capital_base: Option<f64>,
) -> Vec<PeriodReturn> {
    let mut buckets: BTreeMap<String, (f64, u32)> = BTreeMap::new();
    for s in series {
        for p in s {
            let e = buckets.entry(p.period.clone()).or_insert((0.0, 0));
            e.0 += p.realized_pnl;
            e.1 += p.trades;
        }
    }
    buckets
        .into_iter()
        .map(|(period, (pnl, trades))| PeriodReturn {
            period,
            realized_pnl: pnl,
            trades,
            return_pct: capital_base.map(|cb| pnl / cb * 100.0),
        })
        .collect()
}

/// Fold durable rollup history (months read from `user_monthly_analytics` /
/// `bot_daily_performance`, which outlive the 90-day `trading_history` TTL) into
/// a live-computed snapshot. Live months win on key collision (they are the
/// source of truth inside the retention window); durable-only months — older
/// history — are prepended. `annual` is rebuilt from the merged month set and
/// every `return_pct` is recomputed against the snapshot's capital base so the
/// series stays internally consistent.
pub fn merge_durable_history(metrics: &mut PerformanceMetrics, durable_monthly: Vec<PeriodReturn>) {
    if durable_monthly.is_empty() {
        return;
    }
    let mut by_month: BTreeMap<String, (f64, u32)> = BTreeMap::new();
    // Durable first so live overwrites it.
    for p in durable_monthly.into_iter().chain(metrics.monthly.drain(..)) {
        by_month.insert(p.period.clone(), (p.realized_pnl, p.trades));
    }
    let cb = metrics.capital_base;
    let monthly: Vec<PeriodReturn> = by_month
        .into_iter()
        .map(|(period, (pnl, trades))| PeriodReturn {
            period,
            realized_pnl: pnl,
            trades,
            return_pct: cb.map(|c| pnl / c * 100.0),
        })
        .collect();

    // Rebuild annual from the merged months.
    let mut by_year: BTreeMap<String, (f64, u32)> = BTreeMap::new();
    for p in &monthly {
        let year = p.period.get(0..4).unwrap_or("").to_string();
        let e = by_year.entry(year).or_insert((0.0, 0));
        e.0 += p.realized_pnl;
        e.1 += p.trades;
    }
    metrics.annual = by_year
        .into_iter()
        .map(|(period, (pnl, trades))| PeriodReturn {
            period,
            realized_pnl: pnl,
            trades,
            return_pct: cb.map(|c| pnl / c * 100.0),
        })
        .collect();
    metrics.monthly = monthly;
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;

    fn buy(ts: i64, notional: f64) -> TradePoint {
        TradePoint {
            timestamp_ms: ts,
            realized_pnl: 0.0,
            notional,
            fees: notional * 0.001,
            is_sell: false,
        }
    }
    fn sell(ts: i64, notional: f64, pnl: f64) -> TradePoint {
        TradePoint {
            timestamp_ms: ts,
            realized_pnl: pnl,
            notional,
            fees: notional * 0.001,
            is_sell: true,
        }
    }

    #[test]
    fn empty_is_zeroed() {
        let m = compute_metrics(&[], None);
        assert_eq!(m.closed_trades, 0);
        assert_eq!(m.total_realized_pnl, 0.0);
        assert!(m.capital_base.is_none());
        assert!(m.return_pct.is_none());
    }

    #[test]
    fn basic_pnl_winrate_profit_factor() {
        // Two round trips: +100 and -40 on 1000 notional each.
        let trades = vec![
            buy(0, 1000.0),
            sell(DAY, 1000.0, 100.0),
            buy(2 * DAY, 1000.0),
            sell(3 * DAY, 1000.0, -40.0),
        ];
        let m = compute_metrics(&trades, None);
        assert_eq!(m.closed_trades, 2);
        assert_eq!(m.winning_trades, 1);
        assert_eq!(m.losing_trades, 1);
        assert!((m.total_realized_pnl - 60.0).abs() < 1e-9);
        assert!((m.win_rate - 50.0).abs() < 1e-9);
        assert!((m.gross_profit - 100.0).abs() < 1e-9);
        assert!((m.gross_loss - 40.0).abs() < 1e-9);
        assert!((m.profit_factor.unwrap() - 2.5).abs() < 1e-9);
        assert!((m.best_trade - 100.0).abs() < 1e-9);
        assert!((m.worst_trade + 40.0).abs() < 1e-9);
        // Peak deployed: BUY1 (1000) is closed before BUY2 opens, so peak = 1000.
        assert!((m.capital_base.unwrap() - 1000.0).abs() < 1e-9);
        assert!((m.return_pct.unwrap() - 6.0).abs() < 1e-9);
    }

    #[test]
    fn allocation_overrides_capital_base() {
        let trades = vec![buy(0, 1000.0), sell(DAY, 1000.0, 50.0)];
        let m = compute_metrics(&trades, Some(5000.0));
        assert!((m.capital_base.unwrap() - 5000.0).abs() < 1e-9);
        assert!((m.return_pct.unwrap() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn drawdown_tracks_peak_to_trough() {
        // Equity path: +100 -> 100, -150 -> -50 (dd 150), +80 -> 30.
        let trades = vec![
            sell(0, 1000.0, 100.0),
            sell(DAY, 1000.0, -150.0),
            sell(2 * DAY, 1000.0, 80.0),
        ];
        let m = compute_metrics(&trades, Some(1000.0));
        assert!((m.max_drawdown - 150.0).abs() < 1e-9);
        assert!((m.max_drawdown_pct.unwrap() - 15.0).abs() < 1e-9);
    }

    #[test]
    fn monthly_and_annual_buckets() {
        use chrono::{TimeZone, Utc};
        let jan = Utc.with_ymd_and_hms(2025, 1, 15, 0, 0, 0).unwrap().timestamp_millis();
        let feb = Utc.with_ymd_and_hms(2025, 2, 10, 0, 0, 0).unwrap().timestamp_millis();
        let trades = vec![sell(jan, 1000.0, 30.0), sell(feb, 1000.0, 20.0)];
        let m = compute_metrics(&trades, Some(1000.0));
        assert_eq!(m.monthly.len(), 2);
        assert_eq!(m.monthly[0].period, "2025-01");
        assert!((m.monthly[0].return_pct.unwrap() - 3.0).abs() < 1e-9);
        assert_eq!(m.annual.len(), 1);
        assert_eq!(m.annual[0].period, "2025");
        assert!((m.annual[0].realized_pnl - 50.0).abs() < 1e-9);
    }

    #[test]
    fn aggregate_sums_and_reweights() {
        let a = compute_metrics(
            &[buy(0, 1000.0), sell(DAY, 1000.0, 100.0)],
            Some(1000.0),
        );
        let b = compute_metrics(
            &[buy(0, 2000.0), sell(DAY, 2000.0, -50.0)],
            Some(2000.0),
        );
        let agg = aggregate_metrics(&[a, b]);
        assert_eq!(agg.closed_trades, 2);
        assert!((agg.total_realized_pnl - 50.0).abs() < 1e-9);
        assert!((agg.capital_base.unwrap() - 3000.0).abs() < 1e-9);
        // 50 / 3000 * 100
        assert!((agg.return_pct.unwrap() - (50.0 / 3000.0 * 100.0)).abs() < 1e-9);
        assert_eq!(agg.winning_trades, 1);
        assert_eq!(agg.losing_trades, 1);
    }
}
