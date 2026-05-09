//! Featured leaders recompute worker.
//!
//! Periodically backtests each entry in the featured-leaders registry and
//! writes results to Cassandra (`featured_leader_metrics`). The Frontend
//! backend serves these via `/api/featured-leaders` with Valkey caching.
//!
//! Phase 1 status:
//!   - 8 strategies wired to real backtests using the existing engines and
//!     past_data CSVs: Trend Follower, Leveraged Trend, Multi-pair Swing,
//!     Momentum Rotation, Conservative DCA, Mean Reversion (RSI-2), Grid,
//!     Breakout Scalper.
//!   - 4 strategies still on `NotYetImplemented` because they require data
//!     ingestion that doesn't exist yet (Phase 2): Single-Venue Funding
//!     Arbitrage, Cross-Exchange Funding Hunter, Sentiment Swing,
//!     Stablecoin Yield.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use rust_decimal::prelude::ToPrimitive;
use scylla::statement::Consistency;
use tokio::time::sleep;

use crate::brokers::fee_schedules::ExecutionCosts;
use crate::brokers::Kline;
use crate::data_sources::defillama;
use crate::models::featured_leaders::{
    featured_leaders, AllocationMode, BreakoutScalperParams, DcaParams, FeaturedLeader,
    GridStrategyParams, LeveragedTrendParams, MeanReversionRsiParams,
    MomentumRotationParams, MultiAssetSwingParams, RiskTier, StablecoinYieldParams,
    StrategyKind, TrendFollowerParams,
};
use crate::research::{
    load_klines_from_runner_config, run_backtest_on_klines, BacktestConfig,
    HistoricalRunnerConfig,
};
use crate::research_portfolio::{
    run_portfolio_backtest_on_klines, PortfolioBacktestRequest, PortfolioSignal,
};
use crate::workers::WorkerContext;

const DEFAULT_RECOMPUTE_INTERVAL_SECS: u64 = 3600;
/// Single-partition snapshot key. Lets the endpoint fetch all 12 rows in one
/// CQL request. Bumping this string is how we'd cut a new snapshot version
/// without dropping the table.
pub const SNAPSHOT_KEY: &str = "v1";

const INITIAL_BALANCE: f64 = 10_000.0;
const BASELINE_FEE_BPS: f64 = 6.0;
const BASELINE_SLIPPAGE_BPS: f64 = 10.0;
/// past_data ships 5m CSVs; everything else is resampled up.
const RECOMPUTE_DATA_TIMEFRAME: &str = "5m";

pub async fn run_featured_leaders_recompute(context: Arc<WorkerContext>) {
    let interval_secs = std::env::var("FEATURED_LEADERS_RECOMPUTE_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_RECOMPUTE_INTERVAL_SECS);

    tracing::info!(
        "Featured leaders recompute worker started (interval = {}s, snapshot = {})",
        interval_secs,
        SNAPSHOT_KEY,
    );

    loop {
        match recompute_all(&context).await {
            Ok(n) => tracing::info!("Recomputed {n} featured leader metrics"),
            Err(e) => tracing::error!("Featured leaders recompute failed: {e:?}"),
        }
        sleep(Duration::from_secs(interval_secs)).await;
    }
}

async fn recompute_all(context: &WorkerContext) -> Result<usize> {
    let leaders = featured_leaders();
    let computed_at = Utc::now().timestamp_millis();
    let mut written = 0usize;

    for leader in &leaders {
        let row = compute_metrics_with_ingestion(leader).await;
        if let Err(e) = write_row(context, &row, computed_at).await {
            tracing::warn!(
                "Failed to write featured leader metrics for {}: {e:?}",
                row.leader_id
            );
            continue;
        }
        written += 1;
    }
    Ok(written)
}

/// Async wrapper around `compute_metrics` for strategies that need to fetch
/// external data. Sync strategies (the 8 wired in Phase 1) bypass the
/// async layer entirely. Phase 2 strategies (currently just Stablecoin
/// Yield) live here and do their own HTTP fetches.
pub(crate) async fn compute_metrics_with_ingestion(leader: &FeaturedLeader) -> LeaderMetricsRow {
    if let StrategyKind::StablecoinYield(p) = &leader.params {
        let base = base_row(leader);
        return apply_result(base, run_stablecoin_yield(p).await);
    }
    compute_metrics(leader)
}

/// Construct the always-present skeleton fields of a leader row from the
/// registry entry. Used by both sync and async dispatch paths.
fn base_row(leader: &FeaturedLeader) -> LeaderMetricsRow {
    LeaderMetricsRow {
        leader_id: leader.id.clone(),
        name: leader.name.clone(),
        symbol_label: leader.symbol_label.clone(),
        style: leader.style.clone(),
        risk_tier: risk_tier_label(leader.risk_tier).to_string(),
        monthly_return_pct: None,
        max_drawdown_pct: None,
        win_rate_pct: None,
        sharpe_ratio: None,
        total_trades: None,
        backtest_window_start: None,
        backtest_window_end: None,
        status: LeaderStatus::NotYetImplemented,
        error_message: None,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LeaderMetricsRow {
    pub leader_id: String,
    pub name: String,
    pub symbol_label: String,
    pub style: String,
    pub risk_tier: String,
    pub monthly_return_pct: Option<f64>,
    pub max_drawdown_pct: Option<f64>,
    pub win_rate_pct: Option<f64>,
    pub sharpe_ratio: Option<f64>,
    pub total_trades: Option<i32>,
    pub backtest_window_start: Option<i64>,
    pub backtest_window_end: Option<i64>,
    pub status: LeaderStatus,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaderStatus {
    Ok,
    NotYetImplemented,
    Error,
}

impl LeaderStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::NotYetImplemented => "not_yet_implemented",
            Self::Error => "error",
        }
    }
}

fn risk_tier_label(tier: RiskTier) -> &'static str {
    match tier {
        RiskTier::Low => "low",
        RiskTier::Medium => "medium",
        RiskTier::High => "high",
    }
}

/// Result of a successful per-strategy backtest, ready to fold into a row.
#[derive(Debug, Clone)]
pub(crate) struct ComputedMetrics {
    pub monthly_return_pct: f64,
    pub max_drawdown_pct: f64,
    pub win_rate_pct: f64,
    pub sharpe_ratio: Option<f64>,
    pub total_trades: i32,
    pub backtest_window_start: i64,
    pub backtest_window_end: i64,
}

pub(crate) fn compute_metrics(leader: &FeaturedLeader) -> LeaderMetricsRow {
    let base = LeaderMetricsRow {
        leader_id: leader.id.clone(),
        name: leader.name.clone(),
        symbol_label: leader.symbol_label.clone(),
        style: leader.style.clone(),
        risk_tier: risk_tier_label(leader.risk_tier).to_string(),
        monthly_return_pct: None,
        max_drawdown_pct: None,
        win_rate_pct: None,
        sharpe_ratio: None,
        total_trades: None,
        backtest_window_start: None,
        backtest_window_end: None,
        status: LeaderStatus::NotYetImplemented,
        error_message: None,
    };

    match &leader.params {
        StrategyKind::TrendFollower(p) => apply_result(base, run_trend_follower(p)),
        StrategyKind::LeveragedTrend(p) => apply_result(base, run_leveraged_trend(p)),
        StrategyKind::MultiAssetSwing(p) => apply_result(base, run_multi_asset_swing(p)),
        StrategyKind::MomentumRotation(p) => apply_result(base, run_momentum_rotation(p)),
        StrategyKind::Dca(p) => apply_result(base, run_dca(p)),
        StrategyKind::MeanReversionRsi(p) => apply_result(base, run_mean_reversion_rsi(p)),
        StrategyKind::Grid(p) => apply_result(base, run_grid(p)),
        StrategyKind::BreakoutScalper(p) => apply_result(base, run_breakout_scalper(p)),
        // Phase 2: requires data ingestion (funding rates, sentiment, on-chain APR).
        StrategyKind::SingleVenueFundingArbitrage(_)
        | StrategyKind::CrossExchangeFundingHunter(_)
        | StrategyKind::SentimentSwing(_)
        | StrategyKind::StablecoinYield(_) => base,
    }
}

fn apply_result(base: LeaderMetricsRow, result: Result<ComputedMetrics>) -> LeaderMetricsRow {
    match result {
        Ok(m) => LeaderMetricsRow {
            monthly_return_pct: Some(m.monthly_return_pct),
            max_drawdown_pct: Some(m.max_drawdown_pct),
            win_rate_pct: Some(m.win_rate_pct),
            sharpe_ratio: m.sharpe_ratio,
            total_trades: Some(m.total_trades),
            backtest_window_start: Some(m.backtest_window_start),
            backtest_window_end: Some(m.backtest_window_end),
            status: LeaderStatus::Ok,
            ..base
        },
        Err(e) => LeaderMetricsRow {
            status: LeaderStatus::Error,
            error_message: Some(e.to_string()),
            ..base
        },
    }
}

// ----- Shared infrastructure -----------------------------------------------

fn baseline_costs() -> ExecutionCosts {
    ExecutionCosts::from_bps(BASELINE_FEE_BPS, BASELINE_SLIPPAGE_BPS)
}

/// Load past_data CSVs for `symbol` and resample from 5m to `timeframe`.
fn load_symbol_klines(symbol: &str, timeframe: &str) -> Result<Vec<Kline>> {
    let config = HistoricalRunnerConfig {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        data_timeframe: Some(RECOMPUTE_DATA_TIMEFRAME.to_string()),
        max_candles: Some(50_000),
        ..Default::default()
    };
    let klines = load_klines_from_runner_config(&config)?;
    if klines.is_empty() {
        return Err(anyhow!("no klines for {symbol} {timeframe}"));
    }
    Ok(klines)
}

/// Geometric monthly return over the backtest window. Returns 0 for
/// degenerate inputs so the worker never produces NaN/Inf rows.
fn annualize_to_monthly_pct(
    initial: f64,
    final_: f64,
    window_start_ms: i64,
    window_end_ms: i64,
) -> f64 {
    if initial <= 0.0 || final_ <= 0.0 || window_end_ms <= window_start_ms {
        return 0.0;
    }
    let ms_per_month = 30.4 * 86_400_000.0;
    let months = ((window_end_ms - window_start_ms) as f64 / ms_per_month).max(1.0 / 30.0);
    ((final_ / initial).powf(1.0 / months) - 1.0) * 100.0
}

/// Annualized Sharpe assuming 252 trading days per year. Returns None if
/// fewer than 2 returns or zero volatility.
fn sharpe_from_values(values: &[f64]) -> Option<f64> {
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
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (returns.len() - 1) as f64;
    let std = var.sqrt();
    if std > 0.0 {
        Some((mean / std) * (252.0_f64).sqrt())
    } else {
        None
    }
}

/// Walk an equity curve and return max drawdown as a fraction in [0, 1].
fn max_drawdown_from_curve(values: &[f64], initial: f64) -> f64 {
    let mut peak = initial.max(0.0);
    let mut max_dd = 0.0_f64;
    for &v in values {
        peak = peak.max(v);
        if peak > 0.0 {
            max_dd = max_dd.max((peak - v) / peak);
        }
    }
    max_dd
}

fn close_f64(k: &Kline) -> f64 {
    k.close.to_f64().unwrap_or(0.0)
}

// ----- Strategy 1.1: BTC Trend Follower ------------------------------------

fn run_trend_follower(p: &TrendFollowerParams) -> Result<ComputedMetrics> {
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    let need = p.ema_long_period as usize + 5;
    if klines.len() < need {
        return Err(anyhow!(
            "not enough klines for EMA {} (have {}, need >= {})",
            p.ema_long_period,
            klines.len(),
            need,
        ));
    }
    let backtest_config = BacktestConfig {
        initial_balance: INITIAL_BALANCE,
        short_window: p.ema_short_period as usize,
        long_window: p.ema_long_period as usize,
        broker_fee_bps: BASELINE_FEE_BPS,
        slippage_bps: BASELINE_SLIPPAGE_BPS,
        gas_cost_quote: 0.0,
        funding_bps_per_day: 0.0,
    };
    let report = run_backtest_on_klines(&p.symbol, &p.timeframe, &klines, backtest_config)?;
    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);
    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            report.initial_balance,
            report.final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: report.max_drawdown * 100.0,
        win_rate_pct: report.win_rate * 100.0,
        sharpe_ratio: report.sharpe_ratio,
        total_trades: report.total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Strategy 1.8: Leverage Trend Pro ------------------------------------
// Same MA crossover as Trend Follower but isolated-margin leveraged with a
// drawdown circuit breaker. Not delegating to research::run_strategy_*
// because that engine is indicator-weighted; here we want the simple SMA
// crossover signal.

fn run_leveraged_trend(p: &LeveragedTrendParams) -> Result<ComputedMetrics> {
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    let short_w = p.ema_short_period as usize;
    let long_w = p.ema_long_period as usize;
    if klines.len() < long_w + 5 || short_w >= long_w {
        return Err(anyhow!("invalid window sizes or not enough klines"));
    }
    let costs = baseline_costs();
    let leverage = (p.leverage as f64).max(1.0);
    let breaker = p.drawdown_circuit_breaker_pct;

    let closes: Vec<f64> = klines.iter().map(close_f64).collect();
    let mut cash = INITIAL_BALANCE;
    let mut entry_collateral = 0.0_f64;
    let mut entry_price = 0.0_f64;
    let mut in_position = false;
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut peak = INITIAL_BALANCE;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(closes.len());
    let mut halted = false;

    for i in long_w..closes.len() {
        let price = closes[i];
        if price <= 0.0 {
            continue;
        }

        // Liquidation: if collateral × (1 + L × pct) ≤ 0, blow up.
        if in_position && entry_price > 0.0 {
            let pct = (price - entry_price) / entry_price;
            let equity = entry_collateral * (1.0 + leverage * pct);
            if equity <= 0.0 {
                cash = 0.0;
                entry_collateral = 0.0;
                in_position = false;
                total_trades = total_trades.saturating_add(1);
            }
        }

        let short_avg = closes[i - short_w..i].iter().sum::<f64>() / short_w as f64;
        let long_avg = closes[i - long_w..i].iter().sum::<f64>() / long_w as f64;

        if !halted {
            if short_avg > long_avg && !in_position && cash > 0.0 {
                entry_collateral = costs.apply_to_notional(cash);
                entry_price = price;
                cash = 0.0;
                in_position = true;
                total_trades = total_trades.saturating_add(1);
            } else if short_avg < long_avg && in_position {
                let pct = (price - entry_price) / entry_price;
                let equity = (entry_collateral * (1.0 + leverage * pct)).max(0.0);
                cash = costs.apply_to_notional(equity);
                in_position = false;
                total_trades = total_trades.saturating_add(1);
                if cash >= entry_collateral {
                    winning_trades = winning_trades.saturating_add(1);
                }
            }
        }

        let value = if in_position {
            let pct = (price - entry_price) / entry_price;
            (entry_collateral * (1.0 + leverage * pct)).max(0.0)
        } else {
            cash
        };
        peak = peak.max(value);
        equity_curve.push(value);

        if !halted && peak > 0.0 && (peak - value) / peak >= breaker {
            if in_position {
                cash = costs.apply_to_notional(value);
                in_position = false;
                total_trades = total_trades.saturating_add(1);
                if cash >= entry_collateral {
                    winning_trades = winning_trades.saturating_add(1);
                }
            }
            halted = true;
        }
    }

    let last_price = *closes.last().unwrap_or(&0.0);
    let final_balance = if in_position && entry_price > 0.0 {
        let pct = (last_price - entry_price) / entry_price;
        let equity = (entry_collateral * (1.0 + leverage * pct)).max(0.0);
        costs.apply_to_notional(equity)
    } else {
        cash
    };

    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);
    let win_rate = if total_trades > 0 {
        (winning_trades as f64 / total_trades as f64) * 100.0
    } else {
        0.0
    };
    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            INITIAL_BALANCE,
            final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: max_drawdown_from_curve(&equity_curve, INITIAL_BALANCE) * 100.0,
        win_rate_pct: win_rate,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades: total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Helpers for portfolio-engine strategies -----------------------------

/// Truncate a per-symbol kline map to the shortest length so all symbols
/// share an aligned timeline. Symbols are kept in the input order.
fn align_to_min_len<'a>(
    by_symbol: &'a HashMap<String, Vec<Kline>>,
) -> BTreeMap<String, &'a [Kline]> {
    let min_len = by_symbol
        .values()
        .map(|v| v.len())
        .min()
        .unwrap_or(0);
    let mut out = BTreeMap::new();
    for (sym, klines) in by_symbol {
        out.insert(sym.clone(), &klines[..min_len]);
    }
    out
}

/// Compute the simple moving average crossover signal for one symbol on a
/// single bar — used as the EMA approximation in the multi-asset paths.
fn ma_cross_signal(closes: &[f64], bar: usize, short: usize, long: usize, was_in: bool) -> PortfolioSignal {
    if bar < long || closes.len() <= bar {
        return PortfolioSignal::Hold;
    }
    let short_avg = closes[bar - short..bar].iter().sum::<f64>() / short as f64;
    let long_avg = closes[bar - long..bar].iter().sum::<f64>() / long as f64;
    match (short_avg > long_avg, was_in) {
        (true, false) => PortfolioSignal::Enter,
        (false, true) => PortfolioSignal::Exit,
        _ => PortfolioSignal::Hold,
    }
}

// ----- Strategy 1.6: ETH Multi-pair Swing ----------------------------------

fn run_multi_asset_swing(p: &MultiAssetSwingParams) -> Result<ComputedMetrics> {
    let mut per_symbol: HashMap<String, Vec<Kline>> = HashMap::new();
    for sym in &p.symbols {
        per_symbol.insert(sym.clone(), load_symbol_klines(sym, &p.timeframe)?);
    }
    let aligned = align_to_min_len(&per_symbol);
    let n_bars = aligned.values().next().map(|s| s.len()).unwrap_or(0);
    if n_bars < (p.ema_long_period as usize + 5) {
        return Err(anyhow!("not enough aligned bars: {n_bars}"));
    }

    // Pre-extract closes per symbol so signal_fn doesn't reparse Decimals.
    let closes_by_symbol: HashMap<String, Vec<f64>> = aligned
        .iter()
        .map(|(sym, ks)| (sym.clone(), ks.iter().map(|k| close_f64(k)).collect()))
        .collect();

    // Track in-position per symbol so we emit Enter/Exit only on transitions.
    let in_position = std::cell::RefCell::new(HashSet::<String>::new());
    let short_w = p.ema_short_period as usize;
    let long_w = p.ema_long_period as usize;

    let signal_fn = move |sym: &str, bar: usize, _ks: &[Kline]| -> PortfolioSignal {
        let closes = match closes_by_symbol.get(sym) {
            Some(c) => c,
            None => return PortfolioSignal::Hold,
        };
        let was_in = in_position.borrow().contains(sym);
        let signal = ma_cross_signal(closes, bar, short_w, long_w, was_in);
        match signal {
            PortfolioSignal::Enter => {
                in_position.borrow_mut().insert(sym.to_string());
            }
            PortfolioSignal::Exit => {
                in_position.borrow_mut().remove(sym);
            }
            PortfolioSignal::Hold => {}
        }
        signal
    };

    let request = PortfolioBacktestRequest {
        symbol_klines: aligned,
        timeframe: p.timeframe.clone(),
        initial_balance: INITIAL_BALANCE,
        costs: baseline_costs(),
        allocation: p.allocation,
        max_concurrent_positions: Some(p.max_concurrent_positions),
        vol_lookback_bars: 14,
    };
    let first_kline = per_symbol.values().next().and_then(|v| v.first()).cloned();
    let last_kline = per_symbol.values().next().and_then(|v| v.last()).cloned();
    let report = run_portfolio_backtest_on_klines(request, &signal_fn)?;

    let window_start = first_kline.as_ref().map(|k| k.open_time).unwrap_or(0);
    let window_end = last_kline
        .as_ref()
        .map(|k| k.close_time)
        .unwrap_or(window_start);
    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            report.initial_balance,
            report.final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: report.max_drawdown * 100.0,
        win_rate_pct: report.win_rate * 100.0,
        sharpe_ratio: report.sharpe_ratio,
        total_trades: report.total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Strategy 1.7: Altcoin Momentum --------------------------------------

fn run_momentum_rotation(p: &MomentumRotationParams) -> Result<ComputedMetrics> {
    // Use 1d candles so lookback_days/rebalance_days line up cleanly with bars.
    let timeframe = "1d".to_string();
    let mut per_symbol: HashMap<String, Vec<Kline>> = HashMap::new();
    for sym in &p.universe {
        match load_symbol_klines(sym, &timeframe) {
            Ok(k) => {
                per_symbol.insert(sym.clone(), k);
            }
            Err(e) => {
                tracing::warn!("momentum: skipping {sym}: {e:?}");
            }
        }
    }
    if per_symbol.len() < p.top_n {
        return Err(anyhow!(
            "momentum needs at least top_n ({}) symbols, only {} loaded",
            p.top_n,
            per_symbol.len()
        ));
    }
    let aligned = align_to_min_len(&per_symbol);
    let n_bars = aligned.values().next().map(|s| s.len()).unwrap_or(0);
    if n_bars < (p.lookback_days as usize + p.rebalance_days as usize + 1) {
        return Err(anyhow!("not enough aligned bars for momentum"));
    }

    // Pre-compute the active set per bar based on rebalance schedule.
    let lookback = p.lookback_days as usize;
    let rebalance = p.rebalance_days as usize;
    let symbols_ordered: Vec<String> = aligned.keys().cloned().collect();
    let closes_by_sym: HashMap<String, Vec<f64>> = aligned
        .iter()
        .map(|(sym, ks)| (sym.clone(), ks.iter().map(close_f64).collect()))
        .collect();

    let mut active_at_bar: Vec<HashSet<String>> = vec![HashSet::new(); n_bars];
    let mut current_active: HashSet<String> = HashSet::new();
    for bar in 0..n_bars {
        let is_rebalance = bar >= lookback && (bar - lookback) % rebalance == 0;
        if is_rebalance {
            let mut ranked: Vec<(String, f64)> = Vec::new();
            for sym in &symbols_ordered {
                let closes = &closes_by_sym[sym];
                let prev = closes[bar - lookback];
                let now = closes[bar];
                let ret = if prev > 0.0 { (now / prev) - 1.0 } else { -1.0 };
                ranked.push((sym.clone(), ret));
            }
            ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            current_active = ranked.into_iter().take(p.top_n).map(|(s, _)| s).collect();
        }
        active_at_bar[bar] = current_active.clone();
    }

    let active_at_bar = std::sync::Arc::new(active_at_bar);
    let signal_fn = {
        let active_at_bar = active_at_bar.clone();
        move |sym: &str, bar: usize, _ks: &[Kline]| -> PortfolioSignal {
            let was = if bar > 0 {
                active_at_bar[bar - 1].contains(sym)
            } else {
                false
            };
            let now = active_at_bar[bar].contains(sym);
            match (was, now) {
                (false, true) => PortfolioSignal::Enter,
                (true, false) => PortfolioSignal::Exit,
                _ => PortfolioSignal::Hold,
            }
        }
    };

    let first_kline = per_symbol.values().next().and_then(|v| v.first()).cloned();
    let last_kline = per_symbol.values().next().and_then(|v| v.last()).cloned();

    let request = PortfolioBacktestRequest {
        symbol_klines: aligned,
        timeframe,
        initial_balance: INITIAL_BALANCE,
        costs: baseline_costs(),
        allocation: p.allocation,
        max_concurrent_positions: Some(p.top_n),
        vol_lookback_bars: 14,
    };
    let report = run_portfolio_backtest_on_klines(request, &signal_fn)?;

    let window_start = first_kline.as_ref().map(|k| k.open_time).unwrap_or(0);
    let window_end = last_kline
        .as_ref()
        .map(|k| k.close_time)
        .unwrap_or(window_start);
    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            report.initial_balance,
            report.final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: report.max_drawdown * 100.0,
        win_rate_pct: report.win_rate * 100.0,
        sharpe_ratio: report.sharpe_ratio,
        total_trades: report.total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Strategy 1.2: Conservative DCA --------------------------------------
// Buys a fixed dollar amount of each symbol every N bars (1d granularity).
// If trend_filter_ma_period is set, skips a buy when price is below the MA.

fn run_dca(p: &DcaParams) -> Result<ComputedMetrics> {
    let timeframe = "1d".to_string();
    let mut per_symbol: HashMap<String, Vec<Kline>> = HashMap::new();
    for sym in &p.symbols {
        per_symbol.insert(sym.clone(), load_symbol_klines(sym, &timeframe)?);
    }
    let aligned = align_to_min_len(&per_symbol);
    let n_bars = aligned.values().next().map(|s| s.len()).unwrap_or(0);
    let interval = p.interval_days.max(1) as usize;
    let trend_ma = p.trend_filter_ma_period.map(|x| x as usize);
    if n_bars < interval + trend_ma.unwrap_or(0) + 2 {
        return Err(anyhow!("not enough bars for DCA"));
    }

    let closes_by_sym: HashMap<String, Vec<f64>> = aligned
        .iter()
        .map(|(sym, ks)| (sym.clone(), ks.iter().map(close_f64).collect()))
        .collect();
    let symbols: Vec<String> = aligned.keys().cloned().collect();
    let costs = baseline_costs();

    // Each buy uses an equal slice of the per-interval budget so the total
    // dollar exposure across the run is bounded by INITIAL_BALANCE.
    let n_intervals_max = (n_bars / interval).max(1);
    let budget_per_interval = INITIAL_BALANCE / n_intervals_max as f64;
    let per_buy = budget_per_interval / symbols.len() as f64;

    let mut cash = INITIAL_BALANCE;
    let mut units: HashMap<String, f64> = symbols.iter().map(|s| (s.clone(), 0.0)).collect();
    let mut total_trades = 0_u32;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(n_bars);

    for bar in 0..n_bars {
        if bar > 0 && bar % interval == 0 {
            for sym in &symbols {
                let closes = &closes_by_sym[sym];
                let price = closes[bar];
                if price <= 0.0 || cash < per_buy {
                    continue;
                }
                if let Some(ma_len) = trend_ma {
                    if bar < ma_len {
                        continue;
                    }
                    let ma = closes[bar - ma_len..bar].iter().sum::<f64>() / ma_len as f64;
                    if price < ma {
                        continue;
                    }
                }
                let net = costs.apply_to_notional(per_buy);
                let qty = net / price;
                cash -= per_buy;
                *units.get_mut(sym).unwrap() += qty;
                total_trades = total_trades.saturating_add(1);
            }
        }

        // Mark to market.
        let mut equity = cash;
        for sym in &symbols {
            equity += units[sym] * closes_by_sym[sym][bar];
        }
        equity_curve.push(equity);
    }

    // Liquidate at the end.
    let mut final_balance = cash;
    for sym in &symbols {
        let last = *closes_by_sym[sym].last().unwrap_or(&0.0);
        final_balance += costs.apply_to_notional(units[sym] * last);
    }

    let first_kline = per_symbol.values().next().and_then(|v| v.first()).cloned();
    let last_kline = per_symbol.values().next().and_then(|v| v.last()).cloned();
    let window_start = first_kline.as_ref().map(|k| k.open_time).unwrap_or(0);
    let window_end = last_kline
        .as_ref()
        .map(|k| k.close_time)
        .unwrap_or(window_start);

    // DCA isn't trade-pair-based so "winning trades" is meaningless; report
    // it as % of bars where equity was above initial as a proxy.
    let bars_above_initial = equity_curve.iter().filter(|&&v| v >= INITIAL_BALANCE).count();
    let win_rate = if !equity_curve.is_empty() {
        bars_above_initial as f64 / equity_curve.len() as f64 * 100.0
    } else {
        0.0
    };

    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            INITIAL_BALANCE,
            final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: max_drawdown_from_curve(&equity_curve, INITIAL_BALANCE) * 100.0,
        win_rate_pct: win_rate,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades: total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Strategy 1.3: BTC Mean Reversion (RSI-2) ----------------------------

fn run_mean_reversion_rsi(p: &MeanReversionRsiParams) -> Result<ComputedMetrics> {
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    let period = p.rsi_period.max(2) as usize;
    if klines.len() < period + 5 {
        return Err(anyhow!("not enough klines for RSI({period})"));
    }
    let closes: Vec<f64> = klines.iter().map(close_f64).collect();
    let costs = baseline_costs();
    let mut cash = INITIAL_BALANCE;
    let mut units = 0.0_f64;
    let mut entry_value = 0.0_f64;
    let mut in_position = false;
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(closes.len());

    for i in period..closes.len() {
        let price = closes[i];
        if price <= 0.0 {
            continue;
        }
        let rsi = simple_rsi(&closes[i - period..=i]);

        if rsi < p.oversold_threshold && !in_position && cash > 0.0 {
            let net = costs.apply_to_notional(cash);
            units = net / price;
            entry_value = cash;
            cash = 0.0;
            in_position = true;
            total_trades = total_trades.saturating_add(1);
        } else if rsi > p.overbought_threshold && in_position {
            cash = costs.apply_to_notional(units * price);
            units = 0.0;
            in_position = false;
            total_trades = total_trades.saturating_add(1);
            if cash >= entry_value {
                winning_trades = winning_trades.saturating_add(1);
            }
        }

        let value = if in_position { units * price } else { cash };
        equity_curve.push(value);
    }

    let last_price = *closes.last().unwrap_or(&0.0);
    let final_balance = if in_position {
        costs.apply_to_notional(units * last_price)
    } else {
        cash
    };
    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);
    let win_rate = if total_trades > 0 {
        (winning_trades as f64 / total_trades as f64) * 100.0
    } else {
        0.0
    };

    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            INITIAL_BALANCE,
            final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: max_drawdown_from_curve(&equity_curve, INITIAL_BALANCE) * 100.0,
        win_rate_pct: win_rate,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades: total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

/// Wilder-style RSI on a sliding window. Window length is `period + 1`
/// (caller passes `&closes[i-period..=i]`); returns 50.0 for degenerate
/// windows so a non-signal is the safe default.
fn simple_rsi(window: &[f64]) -> f64 {
    if window.len() < 2 {
        return 50.0;
    }
    let mut gain = 0.0_f64;
    let mut loss = 0.0_f64;
    for i in 1..window.len() {
        let delta = window[i] - window[i - 1];
        if delta > 0.0 {
            gain += delta;
        } else {
            loss -= delta;
        }
    }
    if gain + loss == 0.0 {
        return 50.0;
    }
    if loss == 0.0 {
        return 100.0;
    }
    let rs = gain / loss;
    100.0 - (100.0 / (1.0 + rs))
}

// ----- Strategy 1.4: ETH Grid Bot ------------------------------------------
// Static grid: buy levels evenly placed in [lower_price, upper_price]. When
// price crosses below an unfilled buy level, fill at that level price; when
// price reaches that fill's entry + grid_step, sell. Adaptive bands ignored
// in v1.

fn run_grid(p: &GridStrategyParams) -> Result<ComputedMetrics> {
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    if p.grid_levels < 2 || p.upper_price <= p.lower_price {
        return Err(anyhow!("invalid grid configuration"));
    }
    let costs = baseline_costs();
    let levels = p.grid_levels as usize;
    let step = (p.upper_price - p.lower_price) / (levels as f64 - 1.0);
    let buy_levels: Vec<f64> = (0..levels)
        .map(|i| p.lower_price + step * i as f64)
        .collect();
    let per_level_budget = INITIAL_BALANCE / levels as f64;

    let closes: Vec<f64> = klines.iter().map(close_f64).collect();
    let mut cash = INITIAL_BALANCE;
    // Each open position remembers the level it was bought at + units.
    let mut open: Vec<(usize, f64)> = Vec::new(); // (level_idx, units)
    let mut filled_at_level: HashSet<usize> = HashSet::new();
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(closes.len());

    for &price in &closes {
        if price <= 0.0 {
            continue;
        }
        // Buys: any unfilled buy level that's currently >= price gets filled.
        for (idx, &level) in buy_levels.iter().enumerate() {
            if !filled_at_level.contains(&idx) && price <= level && cash >= per_level_budget {
                let net = costs.apply_to_notional(per_level_budget);
                let units = net / price;
                cash -= per_level_budget;
                open.push((idx, units));
                filled_at_level.insert(idx);
                total_trades = total_trades.saturating_add(1);
            }
        }
        // Sells: any open position whose target (entry-level + step) is hit.
        let mut still_open: Vec<(usize, f64)> = Vec::new();
        for (idx, units) in open.drain(..) {
            let target = buy_levels[idx] + step;
            if price >= target {
                let proceeds = costs.apply_to_notional(units * price);
                cash += proceeds;
                filled_at_level.remove(&idx);
                total_trades = total_trades.saturating_add(1);
                if proceeds >= per_level_budget {
                    winning_trades = winning_trades.saturating_add(1);
                }
            } else {
                still_open.push((idx, units));
            }
        }
        open = still_open;

        let mut equity = cash;
        for (_, units) in &open {
            equity += units * price;
        }
        equity_curve.push(equity);
    }

    let last_price = *closes.last().unwrap_or(&0.0);
    let mut final_balance = cash;
    for (_, units) in &open {
        final_balance += costs.apply_to_notional(units * last_price);
    }

    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);
    let win_rate = if total_trades > 0 {
        (winning_trades as f64 / total_trades as f64) * 100.0
    } else {
        0.0
    };

    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            INITIAL_BALANCE,
            final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: max_drawdown_from_curve(&equity_curve, INITIAL_BALANCE) * 100.0,
        win_rate_pct: win_rate,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades: total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Strategy 1.5: SOL Scalper -------------------------------------------
// Donchian breakout (long-only) with ATR stop and time-based exit. Source
// is native 5m past_data — no resampling needed.

fn run_breakout_scalper(p: &BreakoutScalperParams) -> Result<ComputedMetrics> {
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    let lookback = p.breakout_lookback as usize;
    let atr_n = p.atr_period as usize;
    let time_stop = p.time_stop_bars as usize;
    if klines.len() < lookback.max(atr_n) + 5 {
        return Err(anyhow!("not enough klines for breakout"));
    }
    let costs = baseline_costs();
    let highs: Vec<f64> = klines.iter().map(|k| k.high.to_f64().unwrap_or(0.0)).collect();
    let lows: Vec<f64> = klines.iter().map(|k| k.low.to_f64().unwrap_or(0.0)).collect();
    let closes: Vec<f64> = klines.iter().map(close_f64).collect();

    let mut cash = INITIAL_BALANCE;
    let mut units = 0.0_f64;
    let mut entry_price = 0.0_f64;
    let mut entry_value = 0.0_f64;
    let mut entry_bar = 0usize;
    let mut stop_price = 0.0_f64;
    let mut in_position = false;
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(closes.len());

    for i in lookback.max(atr_n)..closes.len() {
        let price = closes[i];
        if price <= 0.0 {
            continue;
        }

        // Forced exits first: stop hit or time expired.
        if in_position {
            let bars_held = i.saturating_sub(entry_bar);
            if price <= stop_price || bars_held >= time_stop {
                cash = costs.apply_to_notional(units * price);
                units = 0.0;
                in_position = false;
                total_trades = total_trades.saturating_add(1);
                if cash >= entry_value {
                    winning_trades = winning_trades.saturating_add(1);
                }
            }
        }

        // Entry: close breaks above the prior `lookback` bars' high.
        if !in_position && cash > 0.0 {
            let window_high = highs[i - lookback..i]
                .iter()
                .copied()
                .fold(f64::NEG_INFINITY, f64::max);
            if price > window_high {
                let atr = average_true_range(&highs, &lows, &closes, i, atr_n);
                if atr > 0.0 {
                    let net = costs.apply_to_notional(cash);
                    units = net / price;
                    entry_value = cash;
                    entry_price = price;
                    entry_bar = i;
                    stop_price = entry_price - p.atr_stop_mult * atr;
                    cash = 0.0;
                    in_position = true;
                    total_trades = total_trades.saturating_add(1);
                }
            }
        }

        let value = if in_position { units * price } else { cash };
        equity_curve.push(value);
    }

    let _ = entry_price; // silenced; useful for logging when wired
    let last_price = *closes.last().unwrap_or(&0.0);
    let final_balance = if in_position {
        costs.apply_to_notional(units * last_price)
    } else {
        cash
    };
    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);
    let win_rate = if total_trades > 0 {
        (winning_trades as f64 / total_trades as f64) * 100.0
    } else {
        0.0
    };
    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            INITIAL_BALANCE,
            final_balance,
            window_start,
            window_end,
        ),
        max_drawdown_pct: max_drawdown_from_curve(&equity_curve, INITIAL_BALANCE) * 100.0,
        win_rate_pct: win_rate,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades: total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

// ----- Strategy 2.4: Stablecoin Yield (Phase 2, async) ---------------------
// Fetches the current APY of a Curve stablecoin LP from DefiLlama and
// projects it forward across the BTC-CSV time window so metrics line up
// with the other featured leaders. v1 limitations:
//   - Uses *current* APY only (no APY history). DefiLlama also exposes
//     `chart/<pool_id>` for the time-series; bigger Phase 2.4.x can swap
//     it in without changing the strategy contract.
//   - Stablecoin LP IL/drawdown is treated as ~0 (true for normal
//     conditions; would need depeg modeling for stress windows).
//   - funding_capture_enabled is ignored; that's a separate Phase 2 work
//     item that needs perp funding history.

async fn run_stablecoin_yield(p: &StablecoinYieldParams) -> Result<ComputedMetrics> {
    let pools = defillama::fetch_pools().await?;
    let pool = defillama::pick_stable_lp_pool(&pools, &p.pool)
        .ok_or_else(|| anyhow!("no curve stable pool match for hint '{}'", p.pool))?;
    let apy_pct = pool
        .apy
        .ok_or_else(|| anyhow!("pool has no apy: {}", pool.symbol))?;

    // Anchor the window to BTC daily klines so this leader's metrics
    // describe the same period as the other featured leaders.
    let btc_klines = load_symbol_klines("BTCUSDT", "1d")?;
    let window_start = btc_klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = btc_klines
        .last()
        .map(|k| k.close_time)
        .unwrap_or(window_start);

    let n_days = ((window_end - window_start) as f64 / 86_400_000.0).max(1.0);
    let daily_rate = apy_pct / 100.0 / 365.0;
    let final_balance = INITIAL_BALANCE * (1.0 + daily_rate).powf(n_days);

    Ok(ComputedMetrics {
        monthly_return_pct: annualize_to_monthly_pct(
            INITIAL_BALANCE,
            final_balance,
            window_start,
            window_end,
        ),
        // Stable-stable LPs run with ~0 drawdown unless one leg depegs.
        // v1 doesn't model depeg events, so report 0 honestly.
        max_drawdown_pct: 0.0,
        // LP yield always accrues positive in the projection model.
        win_rate_pct: 100.0,
        // No volatility modeled → Sharpe is mathematically undefined; the
        // dashboard renders "—" for None.
        sharpe_ratio: None,
        total_trades: 0,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

/// Simple Wilder ATR over the last `n` bars ending at index `i` (exclusive).
fn average_true_range(highs: &[f64], lows: &[f64], closes: &[f64], i: usize, n: usize) -> f64 {
    if i < n + 1 || n == 0 {
        return 0.0;
    }
    let mut sum = 0.0_f64;
    for k in (i - n)..i {
        let prev_close = closes[k - 1].max(0.0);
        let tr = (highs[k] - lows[k])
            .max((highs[k] - prev_close).abs())
            .max((lows[k] - prev_close).abs());
        sum += tr;
    }
    sum / n as f64
}

// ----- Cassandra write -----------------------------------------------------

async fn write_row(
    context: &WorkerContext,
    row: &LeaderMetricsRow,
    computed_at: i64,
) -> Result<()> {
    let query = "INSERT INTO featured_leader_metrics (\
        snapshot, leader_id, name, symbol_label, style, risk_tier, \
        monthly_return_pct, max_drawdown_pct, win_rate_pct, sharpe_ratio, \
        total_trades, backtest_window_start, backtest_window_end, \
        status, error_message, computed_at\
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    context
        .cassandra
        .execute_void(
            query,
            (
                SNAPSHOT_KEY,
                row.leader_id.as_str(),
                row.name.as_str(),
                row.symbol_label.as_str(),
                row.style.as_str(),
                row.risk_tier.as_str(),
                row.monthly_return_pct,
                row.max_drawdown_pct,
                row.win_rate_pct,
                row.sharpe_ratio,
                row.total_trades,
                row.backtest_window_start,
                row.backtest_window_end,
                row.status.as_str(),
                row.error_message.as_deref(),
                computed_at,
            ),
            Consistency::One,
        )
        .await
        .map_err(|e| anyhow::anyhow!("cassandra write failed: {e:?}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_tier_labels_are_lowercase() {
        assert_eq!(risk_tier_label(RiskTier::Low), "low");
        assert_eq!(risk_tier_label(RiskTier::Medium), "medium");
        assert_eq!(risk_tier_label(RiskTier::High), "high");
    }

    #[test]
    fn leader_status_strings_match_endpoint_contract() {
        assert_eq!(LeaderStatus::Ok.as_str(), "ok");
        assert_eq!(LeaderStatus::NotYetImplemented.as_str(), "not_yet_implemented");
        assert_eq!(LeaderStatus::Error.as_str(), "error");
    }

    #[test]
    fn snapshot_key_is_stable() {
        assert_eq!(SNAPSHOT_KEY, "v1");
    }

    #[test]
    fn dispatch_emits_one_row_per_leader_in_a_valid_status() {
        let leaders = featured_leaders();
        assert_eq!(leaders.len(), 12);
        for leader in &leaders {
            let row = compute_metrics(leader);
            assert_eq!(row.leader_id, leader.id);
            assert_eq!(row.name, leader.name);
            assert!(matches!(
                row.status,
                LeaderStatus::Ok | LeaderStatus::NotYetImplemented | LeaderStatus::Error
            ));
        }
    }

    #[test]
    fn phase1_strategies_are_either_ok_or_error_not_stubs() {
        // Phase 1 promotes 8 strategies out of NotYetImplemented. Phase 2
        // (the data-source-dependent 4) stay on stubs until ingestion lands.
        let phase1_promoted = [
            "btc_trend_follower",
            "leverage_trend_pro",
            "eth_multi_pair_swing",
            "altcoin_momentum",
            "conservative_dca",
            "btc_mean_reversion",
            "eth_grid",
            "sol_scalper",
        ];
        for leader in featured_leaders() {
            if phase1_promoted.contains(&leader.id.as_str()) {
                let row = compute_metrics(&leader);
                assert!(
                    matches!(row.status, LeaderStatus::Ok | LeaderStatus::Error),
                    "{} should not be NotYetImplemented after Phase 1; got {:?} (err: {:?})",
                    leader.id,
                    row.status,
                    row.error_message,
                );
            }
        }
    }

    #[test]
    fn phase2_strategies_in_sync_path_remain_not_yet_implemented() {
        // The sync `compute_metrics` dispatch only handles strategies that
        // can be backtested from local CSVs alone. Phase 2 strategies live
        // in the async `compute_metrics_with_ingestion` wrapper because
        // they need external HTTP fetches.
        //
        // Stablecoin Yield is wired in the async path (Phase 2.4); the
        // other three still need their data sources built. This test only
        // pins the sync layer — promotion to "Ok" happens via the async
        // layer, exercised by `stablecoin_yield_via_defillama_succeeds`
        // (gated on LIVE_HTTP_TESTS=1).
        let sync_should_stub = [
            "btc_funding_arb",
            "perp_funding_hunter",
            "news_driven_swing",
            "stablecoin_yield",
        ];
        for leader in featured_leaders() {
            if sync_should_stub.contains(&leader.id.as_str()) {
                let row = compute_metrics(&leader);
                assert_eq!(
                    row.status,
                    LeaderStatus::NotYetImplemented,
                    "{} should stay NotYetImplemented in the sync dispatch",
                    leader.id,
                );
            }
        }
    }

    #[tokio::test]
    async fn stablecoin_yield_via_defillama_succeeds() {
        // Hits live DefiLlama. Skipped by default so CI / offline runs
        // don't depend on network. Set LIVE_HTTP_TESTS=1 locally to
        // exercise the full Phase 2.4 path (HTTP fetch → pool selection
        // → APY projection → ComputedMetrics).
        if std::env::var("LIVE_HTTP_TESTS").is_err() {
            eprintln!("skipping stablecoin_yield live test (set LIVE_HTTP_TESTS=1 to enable)");
            return;
        }
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "stablecoin_yield")
            .expect("stablecoin_yield in registry");
        let row = compute_metrics_with_ingestion(&leader).await;
        assert_eq!(
            row.status,
            LeaderStatus::Ok,
            "stablecoin yield failed: {:?}",
            row.error_message,
        );
        let monthly = row.monthly_return_pct.expect("monthly return");
        // Stable LP APY is generally 1-15% annualized, i.e. ~0.1-1.2%
        // monthly. Guard against runaway numbers from a parsing bug.
        assert!(
            (0.01..=2.0).contains(&monthly),
            "monthly return out of expected stable-LP range: {monthly}",
        );
        assert_eq!(row.max_drawdown_pct, Some(0.0));
        assert_eq!(row.win_rate_pct, Some(100.0));
    }

    #[test]
    fn trend_follower_produces_real_metrics_against_past_data() {
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "btc_trend_follower")
            .expect("btc_trend_follower in registry");
        let row = compute_metrics(&leader);
        assert_eq!(
            row.status,
            LeaderStatus::Ok,
            "trend follower failed: {:?}",
            row.error_message
        );
        let dd = row.max_drawdown_pct.expect("dd");
        let win = row.win_rate_pct.expect("win");
        let trades = row.total_trades.expect("trades");
        assert!(dd >= 0.0 && dd <= 100.0, "dd out of range: {dd}");
        assert!(win >= 0.0 && win <= 100.0, "win out of range: {win}");
        assert!(trades >= 0);
        assert!(row.backtest_window_end.unwrap() > row.backtest_window_start.unwrap());
    }

    #[test]
    fn multi_asset_swing_runs_through_portfolio_engine() {
        // End-to-end check that the multi-asset path loads several symbols,
        // aligns them, walks the portfolio engine with our EMA signal_fn,
        // and produces a sane row.
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "eth_multi_pair_swing")
            .expect("eth_multi_pair_swing in registry");
        let row = compute_metrics(&leader);
        assert_eq!(
            row.status,
            LeaderStatus::Ok,
            "multi-pair swing failed: {:?}",
            row.error_message
        );
        let dd = row.max_drawdown_pct.expect("dd");
        assert!(dd >= 0.0 && dd <= 100.0);
    }

    #[test]
    fn annualize_to_monthly_recovers_known_returns() {
        let monthly = annualize_to_monthly_pct(1000.0, 2000.0, 0, 365_i64 * 86_400_000_i64);
        assert!(
            (monthly - 5.95).abs() < 0.05,
            "expected ~5.95% monthly, got {monthly}"
        );
        let flat = annualize_to_monthly_pct(1000.0, 1000.0, 0, 30_i64 * 86_400_000_i64);
        assert!(flat.abs() < 1e-6);
    }

    #[test]
    fn annualize_to_monthly_handles_degenerate_inputs() {
        assert_eq!(annualize_to_monthly_pct(1000.0, 2000.0, 100, 100), 0.0);
        assert_eq!(annualize_to_monthly_pct(0.0, 100.0, 0, 1_000_000_i64), 0.0);
        assert_eq!(annualize_to_monthly_pct(100.0, 0.0, 0, 1_000_000_i64), 0.0);
    }

    #[test]
    fn rsi_recovers_known_values() {
        // Strict downtrend → RSI near 0; strict uptrend → near 100.
        let down = vec![100.0, 90.0, 80.0, 70.0, 60.0];
        let up = vec![60.0, 70.0, 80.0, 90.0, 100.0];
        assert!(simple_rsi(&down) < 5.0, "downtrend rsi: {}", simple_rsi(&down));
        assert!(simple_rsi(&up) > 95.0, "uptrend rsi: {}", simple_rsi(&up));
        // Flat → 50 (no signal).
        let flat = vec![100.0, 100.0, 100.0];
        assert_eq!(simple_rsi(&flat), 50.0);
    }
}
