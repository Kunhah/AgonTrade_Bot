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
use crate::data_sources::{binance_funding, bybit_funding, defillama};
use crate::models::featured_leaders::{
    featured_leaders, AllocationMode, BreakoutScalperParams,
    ContinuousRatioParams, CrossExchangeFundingHunterParams, DcaParams, FeaturedLeader,
    GridStrategyParams, LeveragedTrendParams, MeanReversionRsiParams,
    MomentumRotationParams, MultiAssetSwingParams, RiskTier, SentimentSwingParams,
    SingleVenueFundingArbParams, StablecoinYieldParams, StrategyKind,
    TrendFollowerParams,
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
    let mut ok_count = 0usize;
    let mut error_count = 0usize;
    let mut not_yet_count = 0usize;

    for leader in &leaders {
        let row = compute_metrics_with_ingestion(leader).await;
        // Log every per-leader outcome so an operator can grep bot logs
        // for "featured_leaders:" and immediately see whether the worker
        // is producing real metrics, hitting NotYetImplemented stubs, or
        // erroring on every load (typically: past_data not reachable).
        match row.status {
            LeaderStatus::Ok => {
                ok_count += 1;
                tracing::info!(
                    "featured_leaders: ok {} (monthly={:?}%, dd={:?}%, win={:?}%, sharpe={:?}, trades={:?})",
                    row.leader_id,
                    row.monthly_return_pct,
                    row.max_drawdown_pct,
                    row.win_rate_pct,
                    row.sharpe_ratio,
                    row.total_trades,
                );
            }
            LeaderStatus::NotYetImplemented => {
                not_yet_count += 1;
                tracing::info!(
                    "featured_leaders: not_yet_implemented {}",
                    row.leader_id
                );
            }
            LeaderStatus::Error => {
                error_count += 1;
                tracing::warn!(
                    "featured_leaders: error {} — {}",
                    row.leader_id,
                    row.error_message.as_deref().unwrap_or("(no message)"),
                );
            }
        }
        if let Err(e) = write_row(context, &row, computed_at).await {
            tracing::warn!(
                "featured_leaders: cassandra write failed for {}: {e:?}",
                row.leader_id
            );
            continue;
        }
        written += 1;
    }
    tracing::info!(
        "featured_leaders: wrote {written}/{} rows (ok={ok_count}, not_yet={not_yet_count}, errored={error_count})",
        leaders.len()
    );
    Ok(written)
}

/// Async wrapper around `compute_metrics` for strategies that need to fetch
/// external data. Sync strategies (the 8 wired in Phase 1) bypass the
/// async layer entirely. Phase 2 strategies live here and do their own
/// HTTP fetches.
pub async fn compute_metrics_with_ingestion(leader: &FeaturedLeader) -> LeaderMetricsRow {
    let base = base_row(leader);
    match &leader.params {
        StrategyKind::StablecoinYield(p) => apply_result(base, run_stablecoin_yield(p).await),
        StrategyKind::SingleVenueFundingArbitrage(p) => {
            apply_result(base, run_funding_arbitrage(p).await)
        }
        StrategyKind::CrossExchangeFundingHunter(p) => {
            apply_result(base, run_funding_hunter(p).await)
        }
        // Sentiment Swing is async to keep symmetry, but its v1 doesn't
        // hit any HTTP — the proxy is computed from kline data alone.
        StrategyKind::SentimentSwing(p) => apply_result(base, run_sentiment_swing(p).await),
        _ => compute_metrics(leader),
    }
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
        mc_iterations: None,
        mc_expected_monthly_return_pct: None,
        mc_max_drawdown_pct: None,
        mc_win_rate_pct: None,
        mc_sharpe_ratio: None,
        mc_final_balance_p05: None,
        mc_final_balance_p50: None,
        mc_final_balance_p95: None,
    }
}

#[derive(Debug, Clone)]
pub struct LeaderMetricsRow {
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
    // Monte Carlo simulation metrics: stochastic projection from
    // calibrated mu/sigma over the same kline window as the backtest.
    // Provides a forward-looking view that complements the single-path
    // historical backtest above. Optional so legacy rows / strategies
    // without MC support stay None.
    pub mc_iterations: Option<i32>,
    pub mc_expected_monthly_return_pct: Option<f64>,
    pub mc_max_drawdown_pct: Option<f64>,
    pub mc_win_rate_pct: Option<f64>,
    pub mc_sharpe_ratio: Option<f64>,
    pub mc_final_balance_p05: Option<f64>,
    pub mc_final_balance_p50: Option<f64>,
    pub mc_final_balance_p95: Option<f64>,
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
    /// Optional Monte Carlo projection summary. Strategy runners that
    /// produce a single-asset HistoricalRunnerConfig run MC alongside the
    /// backtest and fill these in; runners that don't (cross-asset, ad-hoc
    /// or HTTP-only strategies) leave it None.
    pub monte_carlo: Option<MonteCarloSummary>,
}

/// Trimmed projection of `research::MonteCarloReport` carrying only the
/// fields the dashboard surfaces. Keeps the Cassandra footprint small
/// and avoids leaking the full MC report shape to the Frontend.
#[derive(Debug, Clone)]
pub(crate) struct MonteCarloSummary {
    pub iterations: i32,
    pub expected_monthly_return_pct: f64,
    pub max_drawdown_pct: f64,
    pub win_rate_pct: f64,
    pub sharpe_ratio: Option<f64>,
    pub final_balance_p05: f64,
    pub final_balance_p50: f64,
    pub final_balance_p95: f64,
}

pub(crate) fn compute_metrics(leader: &FeaturedLeader) -> LeaderMetricsRow {
    let base = base_row(leader);

    match &leader.params {
        StrategyKind::TrendFollower(p) => apply_result(base, run_trend_follower(p)),
        StrategyKind::LeveragedTrend(p) => apply_result(base, run_leveraged_trend(p)),
        StrategyKind::MultiAssetSwing(p) => apply_result(base, run_multi_asset_swing(p)),
        StrategyKind::MomentumRotation(p) => apply_result(base, run_momentum_rotation(p)),
        StrategyKind::Dca(p) => apply_result(base, run_dca(p)),
        StrategyKind::MeanReversionRsi(p) => apply_result(base, run_mean_reversion_rsi(p)),
        StrategyKind::Grid(p) => apply_result(base, run_grid(p)),
        StrategyKind::BreakoutScalper(p) => apply_result(base, run_breakout_scalper(p)),
        StrategyKind::ContinuousRatio(p) => apply_result(base, run_continuous_ratio(p)),
        // Phase 2: requires data ingestion (funding rates, sentiment, on-chain APR).
        StrategyKind::SingleVenueFundingArbitrage(_)
        | StrategyKind::CrossExchangeFundingHunter(_)
        | StrategyKind::SentimentSwing(_)
        | StrategyKind::StablecoinYield(_) => base,
    }
}

fn apply_result(base: LeaderMetricsRow, result: Result<ComputedMetrics>) -> LeaderMetricsRow {
    match result {
        Ok(m) => {
            let mc = m.monte_carlo.as_ref();
            LeaderMetricsRow {
                monthly_return_pct: Some(m.monthly_return_pct),
                max_drawdown_pct: Some(m.max_drawdown_pct),
                win_rate_pct: Some(m.win_rate_pct),
                sharpe_ratio: m.sharpe_ratio,
                total_trades: Some(m.total_trades),
                backtest_window_start: Some(m.backtest_window_start),
                backtest_window_end: Some(m.backtest_window_end),
                status: LeaderStatus::Ok,
                mc_iterations: mc.map(|s| s.iterations),
                mc_expected_monthly_return_pct: mc.map(|s| s.expected_monthly_return_pct),
                mc_max_drawdown_pct: mc.map(|s| s.max_drawdown_pct),
                mc_win_rate_pct: mc.map(|s| s.win_rate_pct),
                mc_sharpe_ratio: mc.and_then(|s| s.sharpe_ratio),
                mc_final_balance_p05: mc.map(|s| s.final_balance_p05),
                mc_final_balance_p50: mc.map(|s| s.final_balance_p50),
                mc_final_balance_p95: mc.map(|s| s.final_balance_p95),
                ..base
            }
        }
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

/// Resolve where the worker should look for past_data CSVs. In dev,
/// `CARGO_MANIFEST_DIR/past_data` works; in deployed environments
/// (Docker, k8s, bare binary on a server) that path doesn't exist, so
/// the operator must point at the runtime location via env var.
fn past_data_dir() -> String {
    if let Ok(p) = std::env::var("EPOCHALQUANT_PAST_DATA_DIR") {
        return p;
    }
    // HistoricalRunnerConfig::default() uses this same compile-time path.
    // Kept as the dev fallback so `cargo test` from the repo Just Works.
    format!("{}/past_data", env!("CARGO_MANIFEST_DIR"))
}

/// Load past_data CSVs for `symbol` and resample from 5m to `timeframe`.
fn load_symbol_klines(symbol: &str, timeframe: &str) -> Result<Vec<Kline>> {
    let config = HistoricalRunnerConfig {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        data_timeframe: Some(RECOMPUTE_DATA_TIMEFRAME.to_string()),
        max_candles: Some(50_000),
        data_dir: past_data_dir(),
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
        monte_carlo: None,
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
        monte_carlo: None,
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
        monte_carlo: None,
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
        monte_carlo: None,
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
        monte_carlo: None,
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
        monte_carlo: None,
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
        monte_carlo: None,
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
        monte_carlo: None,
    })
}

// ----- Strategy 1.9: Continuous-ratio (legacy-formula) bots ----------------
// Dispatches to the same `EnhancedTradingStrategy::analyze` engine used by
// user-created bots and copy-trade source bots, so a featured leader and a
// live bot with identical params produce identical trades. The validated
// per-archetype winners (BTC trend_follow / ETH adaptive / DOGE pyramid)
// from the optimizer sweep land here.

fn run_continuous_ratio(p: &ContinuousRatioParams) -> Result<ComputedMetrics> {
    // Build a HistoricalRunnerConfig that points the shared backtest
    // engine at this leader's parameters. The `indicator_config` blob
    // carries the mode + ADX filter + buying_exponent / regime threshold
    // bits that the engine reads on every bar.
    let mut config = HistoricalRunnerConfig::default();
    config.symbol = p.symbol.clone();
    config.timeframe = p.timeframe.clone();
    config.max_candles = Some(105_000);

    let bot = &mut config.bot;
    bot.name = format!("featured_leader_{}_{}", p.symbol, p.strategy_mode);
    bot.broker = "binance_spot".to_string();
    bot.watchlist = vec![p.symbol.clone()];
    bot.simulation_mode = true;
    bot.sensitivity_buy = p.sensitivity_buy;
    bot.sensitivity_sell = p.sensitivity_sell;
    bot.threshold = p.threshold;
    bot.quantity = p.quantity;
    bot.position_sizing_mode = "fixed_quantity".to_string();
    bot.balance_allocation_pct = None;
    bot.risk_per_trade_pct = None;
    bot.stop_loss_partial = 0.0;
    bot.stop_loss_lower_half_average = 0.0;
    bot.stop_loss_last = 0.0;
    bot.stop_loss_trailing_start = 0.0;
    bot.stop_loss_trailing_end = 0.0;
    bot.take_profit_partial = 0.0;
    bot.take_profit_lower_half_average = 0.0;
    bot.take_profit_last = 0.0;
    bot.take_profit_trailing_start = 0.0;
    bot.take_profit_trailing_end = 0.0;
    bot.ema_short_period = p.ema_short_period;
    bot.ema_long_period = p.ema_long_period;
    bot.bollinger_period = (p.ema_long_period / 4).max(20);
    bot.signal_period = (p.ema_long_period / 5).max(9);
    bot.tenkan_period = (p.ema_long_period * 9 / 89).max(9);
    bot.kijun_period = (p.ema_long_period * 26 / 89).max(20);
    bot.senkou_span_b_period = (p.ema_long_period * 52 / 89).max(40);
    bot.chikou_span_period = bot.kijun_period;
    bot.ema_exponent = 1.5;
    bot.bollinger_exponent = 1.15;
    bot.macd_exponent = 1.25;
    bot.rsi_exponent = 1.15;
    bot.vwap_exponent = 1.2;
    bot.ichimoku_exponent = 1.2;
    bot.selling_exponent = p.selling_exponent;

    let ic = &mut bot.indicator_config;
    ic.strategy_mode = Some(p.strategy_mode.clone());
    ic.buying_exponent = p.buying_exponent;
    ic.regime_adx_threshold = Some(p.regime_adx_threshold);
    ic.adx_filter_min = p.adx_filter_min;
    ic.macd_fast = Some(p.ema_short_period as usize);
    ic.macd_slow = Some(p.ema_long_period as usize);
    ic.macd_signal = Some(bot.signal_period as usize);

    config.backtest.initial_balance = INITIAL_BALANCE;
    config.backtest.broker_fee_bps = Some(BASELINE_FEE_BPS);
    config.backtest.slippage_bps = Some(BASELINE_SLIPPAGE_BPS);
    config.monte_carlo.initial_balance = INITIAL_BALANCE;
    config.monte_carlo.broker_fee_bps = Some(BASELINE_FEE_BPS);
    config.monte_carlo.slippage_bps = Some(BASELINE_SLIPPAGE_BPS);

    // Make sure the MC settings produce a meaningful projection. The
    // defaults on MonteCarloRunSettings are conservative (100 iterations,
    // 288 steps) which is fine for a 1h backtest but underwhelming for
    // featured-leaders. Bump iterations + horizon so the percentile
    // bands are stable.
    config.monte_carlo.iterations = 500;
    config.monte_carlo.horizon_steps = 365; // ~1 year of daily steps

    let report = crate::research::run_strategy_backtest_from_config(&config)?;
    // Pull the actual price window from the source klines so
    // `annualize_to_monthly_pct` gets a real timespan — passing zeros makes
    // its `window_end_ms <= window_start_ms` guard return 0% return even
    // when the strategy actually made money.
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);

    // Run MC alongside the historical backtest. MC is best-effort — if it
    // errors (e.g. not enough data to calibrate mu/sigma), keep the
    // backtest row and skip the MC fields rather than failing the leader.
    let monte_carlo = match crate::research::run_monte_carlo_from_runner_config(&config) {
        Ok(mc) => Some(summarize_monte_carlo(&mc, window_start, window_end, p.timeframe.as_str())),
        Err(e) => {
            tracing::warn!(
                "featured_leaders: MC failed for continuous_ratio {} {}: {e:?}",
                p.symbol,
                p.strategy_mode
            );
            None
        }
    };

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
        monte_carlo,
    })
}

/// Boil a `MonteCarloReport` down to the dashboard-relevant subset.
/// Expected monthly return is derived from the avg final balance over
/// the horizon, geometrically annualized so it lines up directly with
/// the backtest's monthly_return_pct.
fn summarize_monte_carlo(
    mc: &crate::research::MonteCarloReport,
    window_start_ms: i64,
    window_end_ms: i64,
    timeframe: &str,
) -> MonteCarloSummary {
    // MC's horizon is `horizon_steps * days_per_step` days. Use the actual
    // historical window if available (so MC vs backtest is apples-to-apples),
    // otherwise fall back to days inferred from timeframe.
    let window_months = if window_end_ms > window_start_ms {
        ((window_end_ms - window_start_ms) as f64 / (30.4 * 86_400_000.0)).max(1.0 / 30.0)
    } else {
        let days_per_step = match timeframe {
            "1m" => 1.0 / 1440.0,
            "5m" => 5.0 / 1440.0,
            "15m" => 15.0 / 1440.0,
            "1h" => 1.0 / 24.0,
            "4h" => 4.0 / 24.0,
            "1d" => 1.0,
            _ => 1.0 / 24.0,
        };
        ((mc.horizon_steps as f64 * days_per_step) / 30.4).max(1.0 / 30.0)
    };
    let expected_monthly = if mc.initial_balance > 0.0 && mc.final_balance_avg > 0.0 {
        ((mc.final_balance_avg / mc.initial_balance).powf(1.0 / window_months) - 1.0) * 100.0
    } else {
        0.0
    };
    MonteCarloSummary {
        iterations: mc.iterations as i32,
        expected_monthly_return_pct: expected_monthly,
        max_drawdown_pct: mc.max_drawdown * 100.0,
        win_rate_pct: mc.win_rate * 100.0,
        sharpe_ratio: mc.sharpe_ratio,
        final_balance_p05: mc.final_balance_p05,
        final_balance_p50: mc.final_balance_p50,
        final_balance_p95: mc.final_balance_p95,
    }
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
        monte_carlo: None,
    })
}

// ----- Strategy 2.1: BTC Funding Arbitrage (Phase 2, async) ----------------
// Long spot + short perp on a single venue. Funding rate flows to whichever
// side is short of the imbalance — historically positive on average for
// BTC perps, so the short-perp leg earns. We fetch the live Binance
// funding history, filter to events above min_funding_bps, and treat each
// kept event as a +rate*hedge_ratio increment to equity.

async fn run_funding_arbitrage(p: &SingleVenueFundingArbParams) -> Result<ComputedMetrics> {
    if !p.venue.eq_ignore_ascii_case("binance_futures") {
        return Err(anyhow!(
            "Phase 2.1 v1 only supports venue=binance_futures (got '{}')",
            p.venue
        ));
    }
    let points = binance_funding::fetch_funding_history(&p.symbol, 1000).await?;
    if points.is_empty() {
        return Err(anyhow!("binance returned no funding events for {}", p.symbol));
    }
    let min_rate = p.min_funding_bps / 10_000.0;
    let kept: Vec<binance_funding::FundingPoint> = points
        .iter()
        .copied()
        .filter(|pt| pt.rate.abs() >= min_rate)
        .collect();

    // Equity curve: walk events in time order, compounding the per-event
    // rate × hedge_ratio. Cost model: deduct a tiny per-event cost (the
    // basis trade pays one taker fee per leg per rebalance — modeled as
    // 1bp per kept event, conservative).
    let cost_per_event = 0.0001;
    let mut equity = INITIAL_BALANCE;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(kept.len());
    let mut wins: u32 = 0;
    for pt in &kept {
        let net = (pt.rate * p.hedge_ratio) - cost_per_event;
        equity *= 1.0 + net;
        equity_curve.push(equity);
        if pt.rate > 0.0 {
            wins += 1;
        }
    }
    let final_balance = equity;

    let window_start = points.first().map(|p| p.time_ms).unwrap_or(0);
    let window_end = points.last().map(|p| p.time_ms).unwrap_or(window_start);
    let total_trades = kept.len() as i32;
    let win_rate_pct = if total_trades > 0 {
        (wins as f64 / total_trades as f64) * 100.0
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
        win_rate_pct,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
        monte_carlo: None,
    })
}

// ----- Strategy 2.2: Perp Funding Hunter (Phase 2, async) ------------------
// Cross-exchange funding spread arbitrage. Concept: short on the venue
// paying the highest funding (longs pay shorts), long on the venue paying
// the lowest (or charging less). Net = spread, captured each settlement.
//
// v1 simplifications:
//   - Only Binance + Bybit (OKX deferred to a follow-up). Both export
//     similar 8h schedules.
//   - Aligns events by 8h bucket (each event is rounded to the nearest
//     8h boundary so the two venues' settlements line up).
//   - Capture per aligned bucket = spread × hedge ratio (1.0 implied).
//   - Cost: 2bp per bucket (two legs, taker on both, plus borrow drift).

async fn run_funding_hunter(p: &CrossExchangeFundingHunterParams) -> Result<ComputedMetrics> {
    let venues_lower: Vec<String> = p.venues.iter().map(|v| v.to_lowercase()).collect();
    let want_binance = venues_lower.iter().any(|v| v.contains("binance"));
    let want_bybit = venues_lower.iter().any(|v| v.contains("bybit"));
    if !(want_binance && want_bybit) {
        return Err(anyhow!(
            "Phase 2.2 v1 requires both binance and bybit in venues (got {:?})",
            p.venues
        ));
    }
    let bybit_symbol = if p.symbol.ends_with("USDT") {
        p.symbol.clone()
    } else {
        format!("{}USDT", p.symbol.trim_end_matches('-'))
    };
    let (binance_pts, bybit_pts) = tokio::try_join!(
        binance_funding::fetch_funding_history(&p.symbol, 1000),
        bybit_funding::fetch_funding_history(&bybit_symbol, 200),
    )?;
    if binance_pts.is_empty() || bybit_pts.is_empty() {
        return Err(anyhow!(
            "missing venue data: binance={}, bybit={}",
            binance_pts.len(),
            bybit_pts.len()
        ));
    }

    // Bucket each event into the 8h window it settles in. Both venues
    // generally use 00:00, 08:00, 16:00 UTC — the bucket alignment makes
    // small clock skews irrelevant.
    let bucket_ms: i64 = 8 * 60 * 60 * 1000;
    let mut binance_by_bucket: std::collections::HashMap<i64, f64> =
        std::collections::HashMap::new();
    for pt in &binance_pts {
        binance_by_bucket.insert(pt.time_ms / bucket_ms, pt.rate);
    }
    let mut spreads: Vec<(i64, f64)> = Vec::new();
    for pt in &bybit_pts {
        let bucket = pt.time_ms / bucket_ms;
        if let Some(&binance_rate) = binance_by_bucket.get(&bucket) {
            spreads.push((bucket * bucket_ms, (binance_rate - pt.rate).abs()));
        }
    }
    if spreads.is_empty() {
        return Err(anyhow!("no overlapping funding buckets between venues"));
    }
    spreads.sort_by_key(|&(t, _)| t);

    let threshold = p.spread_threshold_bps / 10_000.0;
    let cost_per_capture = 0.0002;
    let mut equity = INITIAL_BALANCE;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(spreads.len());
    let mut wins: u32 = 0;
    let mut captures: u32 = 0;
    for &(_, spread) in &spreads {
        if spread >= threshold {
            let net = spread - cost_per_capture;
            equity *= 1.0 + net;
            captures = captures.saturating_add(1);
            if net > 0.0 {
                wins = wins.saturating_add(1);
            }
        }
        equity_curve.push(equity);
    }
    let final_balance = equity;
    let window_start = spreads.first().map(|&(t, _)| t).unwrap_or(0);
    let window_end = spreads.last().map(|&(t, _)| t).unwrap_or(window_start);
    let total_trades = captures as i32;
    let win_rate_pct = if total_trades > 0 {
        (wins as f64 / total_trades as f64) * 100.0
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
        win_rate_pct,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
        monte_carlo: None,
    })
}

// ----- Strategy 2.3: News-Driven Swing (Phase 2 v1: proxy, no HTTP) --------
// HONEST LABELING: the registry advertises "sentiment + price action" but
// v1 does NOT use a real sentiment provider. Instead it uses a price + volume
// momentum proxy that approximates what a sentiment-driven trader would do.
// The dispatch infrastructure is the value here; Phase 2.3.x can swap in a
// real sentiment source (CryptoPanic/Santiment/NLP) without touching the
// surrounding plumbing.
//
// Proxy signal: rolling N-bar return × volume z-score. If both are
// strongly positive AND price is above its long MA, Enter. Reverse → Exit.

async fn run_sentiment_swing(p: &SentimentSwingParams) -> Result<ComputedMetrics> {
    let klines = load_symbol_klines(&p.symbol, &p.timeframe)?;
    let n = p.confirmation_period as usize;
    let lookback = (n * 5).max(20);
    if klines.len() < lookback + 5 {
        return Err(anyhow!(
            "not enough klines for sentiment swing (have {}, need >= {})",
            klines.len(),
            lookback + 5
        ));
    }
    let closes: Vec<f64> = klines.iter().map(close_f64).collect();
    let volumes: Vec<f64> = klines
        .iter()
        .map(|k| k.volume.to_f64().unwrap_or(0.0))
        .collect();
    let costs = baseline_costs();

    let mut cash = INITIAL_BALANCE;
    let mut units = 0.0_f64;
    let mut entry_value = 0.0_f64;
    let mut in_position = false;
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut equity_curve: Vec<f64> = Vec::with_capacity(closes.len());

    let long_ma_len = lookback;
    for i in long_ma_len..closes.len() {
        let price = closes[i];
        if price <= 0.0 {
            continue;
        }
        // Proxy "sentiment": recent N-bar return × normalized volume.
        let prev = closes[i - n];
        let recent_return = if prev > 0.0 { (price / prev) - 1.0 } else { 0.0 };
        let vol_window = &volumes[i - lookback..i];
        let vol_mean = vol_window.iter().sum::<f64>() / vol_window.len() as f64;
        let vol_std = {
            let m = vol_mean;
            let var = vol_window.iter().map(|v| (v - m).powi(2)).sum::<f64>()
                / (vol_window.len() as f64 - 1.0).max(1.0);
            var.sqrt()
        };
        let vol_z = if vol_std > 0.0 {
            (volumes[i] - vol_mean) / vol_std
        } else {
            0.0
        };
        let sentiment = recent_return * 100.0 * vol_z; // scaled into a comparable range
        let long_ma = closes[i - long_ma_len..i].iter().sum::<f64>() / long_ma_len as f64;

        let bullish = sentiment >= p.sentiment_threshold && price > long_ma;
        let bearish = sentiment <= -p.sentiment_threshold || price < long_ma;

        if bullish && !in_position && cash > 0.0 {
            let net = costs.apply_to_notional(cash);
            units = net / price;
            entry_value = cash;
            cash = 0.0;
            in_position = true;
            total_trades = total_trades.saturating_add(1);
        } else if bearish && in_position {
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
    let win_rate_pct = if total_trades > 0 {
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
        win_rate_pct,
        sharpe_ratio: sharpe_from_values(&equity_curve),
        total_trades: total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
        monte_carlo: None,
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

/// Public entry point so the `recompute_featured_leaders` CLI binary can
/// persist a row without going through the worker loop. Stamps
/// computed_at with the current time.
pub async fn write_row_for_cli(
    context: &WorkerContext,
    row: &LeaderMetricsRow,
) -> Result<()> {
    write_row(context, row, Utc::now().timestamp_millis()).await
}

/// Wire-format struct for the INSERT. Uses derive(SerializeRow) because
/// the column list (24 with MC) exceeds scylla's tuple SerializeRow
/// impl arity (16). Field order doesn't matter for derive(SerializeRow);
/// the macro matches by name against the named-bind query.
#[derive(scylla::SerializeRow)]
struct FeaturedLeaderInsertRow<'a> {
    snapshot: &'a str,
    leader_id: &'a str,
    name: &'a str,
    symbol_label: &'a str,
    style: &'a str,
    risk_tier: &'a str,
    monthly_return_pct: Option<f64>,
    max_drawdown_pct: Option<f64>,
    win_rate_pct: Option<f64>,
    sharpe_ratio: Option<f64>,
    total_trades: Option<i32>,
    backtest_window_start: Option<scylla::value::CqlTimestamp>,
    backtest_window_end: Option<scylla::value::CqlTimestamp>,
    status: &'a str,
    error_message: Option<&'a str>,
    computed_at: scylla::value::CqlTimestamp,
    mc_iterations: Option<i32>,
    mc_expected_monthly_return_pct: Option<f64>,
    mc_max_drawdown_pct: Option<f64>,
    mc_win_rate_pct: Option<f64>,
    mc_sharpe_ratio: Option<f64>,
    mc_final_balance_p05: Option<f64>,
    mc_final_balance_p50: Option<f64>,
    mc_final_balance_p95: Option<f64>,
}

async fn write_row(
    context: &WorkerContext,
    row: &LeaderMetricsRow,
    computed_at: i64,
) -> Result<()> {
    let query = "INSERT INTO featured_leader_metrics (\
        snapshot, leader_id, name, symbol_label, style, risk_tier, \
        monthly_return_pct, max_drawdown_pct, win_rate_pct, sharpe_ratio, \
        total_trades, backtest_window_start, backtest_window_end, \
        status, error_message, computed_at, \
        mc_iterations, mc_expected_monthly_return_pct, mc_max_drawdown_pct, \
        mc_win_rate_pct, mc_sharpe_ratio, \
        mc_final_balance_p05, mc_final_balance_p50, mc_final_balance_p95\
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    use scylla::value::CqlTimestamp;
    let params = FeaturedLeaderInsertRow {
        snapshot: SNAPSHOT_KEY,
        leader_id: row.leader_id.as_str(),
        name: row.name.as_str(),
        symbol_label: row.symbol_label.as_str(),
        style: row.style.as_str(),
        risk_tier: row.risk_tier.as_str(),
        monthly_return_pct: row.monthly_return_pct,
        max_drawdown_pct: row.max_drawdown_pct,
        win_rate_pct: row.win_rate_pct,
        sharpe_ratio: row.sharpe_ratio,
        total_trades: row.total_trades,
        backtest_window_start: row.backtest_window_start.map(CqlTimestamp),
        backtest_window_end: row.backtest_window_end.map(CqlTimestamp),
        status: row.status.as_str(),
        error_message: row.error_message.as_deref(),
        computed_at: CqlTimestamp(computed_at),
        mc_iterations: row.mc_iterations,
        mc_expected_monthly_return_pct: row.mc_expected_monthly_return_pct,
        mc_max_drawdown_pct: row.mc_max_drawdown_pct,
        mc_win_rate_pct: row.mc_win_rate_pct,
        mc_sharpe_ratio: row.mc_sharpe_ratio,
        mc_final_balance_p05: row.mc_final_balance_p05,
        mc_final_balance_p50: row.mc_final_balance_p50,
        mc_final_balance_p95: row.mc_final_balance_p95,
    };

    context
        .cassandra
        .execute_void(query, params, Consistency::One)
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
        // The registry is curated (losers get delisted), so no fixed count —
        // just "every listed leader yields a well-formed row".
        assert!(!leaders.is_empty());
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
    async fn sentiment_swing_proxy_runs_offline() {
        // Phase 2.3 v1 doesn't hit any HTTP — it's a price+volume momentum
        // proxy for sentiment. Should always succeed (Ok or Error from
        // CSV load) regardless of network.
        let Some(leader) = featured_leaders()
            .into_iter()
            .find(|l| l.id == "news_driven_swing")
        else {
            // Currently delisted from the registry (sentiment ingestion not
            // wired). The test resumes automatically when it's re-listed.
            eprintln!("news_driven_swing is delisted; skipping");
            return;
        };
        let row = compute_metrics_with_ingestion(&leader).await;
        assert_eq!(
            row.status,
            LeaderStatus::Ok,
            "sentiment swing proxy failed: {:?}",
            row.error_message,
        );
        let dd = row.max_drawdown_pct.expect("dd");
        let win = row.win_rate_pct.expect("win");
        assert!(dd >= 0.0 && dd <= 100.0);
        assert!(win >= 0.0 && win <= 100.0);
    }

    #[tokio::test]
    async fn funding_arbitrage_via_binance_succeeds() {
        if std::env::var("LIVE_HTTP_TESTS").is_err() {
            eprintln!("skipping funding_arbitrage live test (set LIVE_HTTP_TESTS=1 to enable)");
            return;
        }
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "btc_funding_arb")
            .expect("btc_funding_arb in registry");
        let row = compute_metrics_with_ingestion(&leader).await;
        assert_eq!(
            row.status,
            LeaderStatus::Ok,
            "funding arb failed: {:?}",
            row.error_message,
        );
        // Funding earnings should be small (basis trades typically yield
        // single-digit % annual). Bound checks catch parse-shifted numbers.
        let monthly = row.monthly_return_pct.expect("monthly");
        assert!(
            monthly.abs() < 5.0,
            "funding arb monthly out of plausible range: {monthly}"
        );
        assert!(row.total_trades.unwrap_or(0) > 0);
    }

    #[tokio::test]
    async fn funding_hunter_via_binance_and_bybit_succeeds() {
        if std::env::var("LIVE_HTTP_TESTS").is_err() {
            eprintln!("skipping funding_hunter live test (set LIVE_HTTP_TESTS=1 to enable)");
            return;
        }
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "perp_funding_hunter")
            .expect("perp_funding_hunter in registry");
        let row = compute_metrics_with_ingestion(&leader).await;
        assert_eq!(
            row.status,
            LeaderStatus::Ok,
            "funding hunter failed: {:?}",
            row.error_message,
        );
        let monthly = row.monthly_return_pct.expect("monthly");
        assert!(
            monthly.abs() < 5.0,
            "funding hunter monthly out of plausible range: {monthly}"
        );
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
        let Some(leader) = featured_leaders()
            .into_iter()
            .find(|l| l.id == "btc_trend_follower")
        else {
            // Currently delisted from the registry pending a fresh optimizer
            // pass. The test resumes automatically when it's re-listed.
            eprintln!("btc_trend_follower is delisted; skipping");
            return;
        };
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
