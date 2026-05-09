//! Featured leaders recompute worker.
//!
//! Periodically backtests each entry in the featured-leaders registry and
//! writes results to Cassandra (`featured_leader_metrics`). The Frontend
//! backend serves these via `/api/featured-leaders` with Valkey caching.
//!
//! Phase 0 scope: the worker, schema, and dispatch shell. Every strategy
//! currently returns `Status::NotYetImplemented` — Phase 1 PRs replace each
//! stub with a real backtest. Writing all 12 rows even when not yet
//! implemented lets the endpoint distinguish "leader exists, metric pending"
//! from "leader missing", so the dashboard can render "Coming soon" reliably.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use scylla::statement::Consistency;
use tokio::time::sleep;

use crate::models::featured_leaders::{
    featured_leaders, FeaturedLeader, RiskTier, StrategyKind, TrendFollowerParams,
};
use crate::research::{
    load_klines_from_runner_config, run_backtest_on_klines, BacktestConfig,
    HistoricalRunnerConfig,
};
use crate::workers::WorkerContext;

const DEFAULT_RECOMPUTE_INTERVAL_SECS: u64 = 3600;
/// Single-partition snapshot key. Lets the endpoint fetch all 12 rows in one
/// CQL request. Bumping this string is how we'd cut a new snapshot version
/// without dropping the table.
pub const SNAPSHOT_KEY: &str = "v1";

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
        let row = compute_metrics(leader);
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

/// Translate a registry RiskTier to its persisted string label.
fn risk_tier_label(tier: RiskTier) -> &'static str {
    match tier {
        RiskTier::Low => "low",
        RiskTier::Medium => "medium",
        RiskTier::High => "high",
    }
}

/// Result of a successful per-strategy backtest, ready to be folded into a
/// `LeaderMetricsRow`.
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

/// Compute metrics for a single leader. Each match arm dispatches to the
/// strategy-specific backtest. Variants still on Phase 0 stubs return the
/// base row with `NotYetImplemented`; failures (CSV missing, backtest
/// error, etc.) get logged into `error_message` with status `Error` so the
/// dashboard can render the row instead of dropping it.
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
        StrategyKind::SingleVenueFundingArbitrage(_)
        | StrategyKind::MultiAssetSwing(_)
        | StrategyKind::BreakoutScalper(_)
        | StrategyKind::Dca(_)
        | StrategyKind::MomentumRotation(_)
        | StrategyKind::MeanReversionRsi(_)
        | StrategyKind::Grid(_)
        | StrategyKind::CrossExchangeFundingHunter(_)
        | StrategyKind::LeveragedTrend(_)
        | StrategyKind::SentimentSwing(_)
        | StrategyKind::StablecoinYield(_) => base,
    }
}

/// Fold a backtest result into an existing base row.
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

/// BTC Trend Follower: simple EMA short/long crossover via the existing
/// MA-crossover engine. Source data is whatever 5m CSV is checked into
/// `past_data/<symbol>/`; the loader resamples to the strategy's target
/// timeframe.
fn run_trend_follower(p: &TrendFollowerParams) -> Result<ComputedMetrics> {
    let config = HistoricalRunnerConfig {
        symbol: p.symbol.clone(),
        timeframe: p.timeframe.clone(),
        // past_data ships 5m CSVs; let the loader resample up to whatever
        // the strategy wants (1h, 4h, 1d, etc.).
        data_timeframe: Some("5m".to_string()),
        max_candles: Some(50_000),
        ..Default::default()
    };

    let klines = load_klines_from_runner_config(&config)?;
    if klines.len() < (p.ema_long_period as usize + 5) {
        return Err(anyhow!(
            "not enough klines for EMA {} (have {}, need >= {})",
            p.ema_long_period,
            klines.len(),
            p.ema_long_period as usize + 5
        ));
    }

    let backtest_config = BacktestConfig {
        initial_balance: 10_000.0,
        short_window: p.ema_short_period as usize,
        long_window: p.ema_long_period as usize,
        broker_fee_bps: 6.0,    // baseline retail taker
        slippage_bps: 10.0,     // retail-ish slippage
        gas_cost_quote: 0.0,    // CEX
        funding_bps_per_day: 0.0, // spot
    };

    let report = run_backtest_on_klines(&p.symbol, &p.timeframe, &klines, backtest_config)?;

    let window_start = klines.first().map(|k| k.open_time).unwrap_or(0);
    let window_end = klines.last().map(|k| k.close_time).unwrap_or(window_start);
    let monthly_return_pct = annualize_to_monthly_pct(
        report.initial_balance,
        report.final_balance,
        window_start,
        window_end,
    );

    Ok(ComputedMetrics {
        monthly_return_pct,
        max_drawdown_pct: report.max_drawdown * 100.0,
        win_rate_pct: report.win_rate * 100.0,
        sharpe_ratio: report.sharpe_ratio,
        total_trades: report.total_trades as i32,
        backtest_window_start: window_start,
        backtest_window_end: window_end,
    })
}

/// Geometric monthly return over the backtest window.
/// Returns 0 if window is degenerate or initial balance is non-positive.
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
        // The frontend will switch on these literal strings to render
        // "Coming soon" badges and error states. Lock them down.
        assert_eq!(LeaderStatus::Ok.as_str(), "ok");
        assert_eq!(LeaderStatus::NotYetImplemented.as_str(), "not_yet_implemented");
        assert_eq!(LeaderStatus::Error.as_str(), "error");
    }

    #[test]
    fn dispatch_emits_one_row_per_leader_in_a_valid_status() {
        // Every registered leader must produce exactly one row, in one of
        // the three known statuses, and the row's identity fields must
        // round-trip from the registry.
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
        // Phase 1 promotes specific leaders out of NotYetImplemented. Pin
        // them here so a regression that drops the dispatch back to a stub
        // surfaces immediately.
        let phase1_promoted = ["btc_trend_follower"];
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
    fn trend_follower_produces_real_metrics_against_past_data() {
        // End-to-end check: the Trend Follower dispatch loads BTCUSDT 5m
        // CSVs from past_data/, resamples to 1h, runs the MA crossover
        // backtest, and returns sane metrics (drawdown/win-rate/trades).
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
        assert!(trades >= 0, "negative trade count: {trades}");
        assert!(row.backtest_window_end.unwrap() > row.backtest_window_start.unwrap());
    }

    #[test]
    fn annualize_to_monthly_recovers_known_returns() {
        // 100% over 12 months → ~5.95% monthly geometric return.
        let monthly = annualize_to_monthly_pct(
            1000.0,
            2000.0,
            0,
            365_i64 * 86_400_000_i64,
        );
        assert!(
            (monthly - 5.95).abs() < 0.05,
            "expected ~5.95% monthly, got {monthly}"
        );

        // Flat → 0% monthly.
        let flat = annualize_to_monthly_pct(1000.0, 1000.0, 0, 30_i64 * 86_400_000_i64);
        assert!(flat.abs() < 1e-6);
    }

    #[test]
    fn annualize_to_monthly_handles_degenerate_inputs() {
        // Degenerate window: start >= end → 0 (no NaN/inf leaking out).
        assert_eq!(annualize_to_monthly_pct(1000.0, 2000.0, 100, 100), 0.0);
        // Non-positive balances → 0.
        assert_eq!(annualize_to_monthly_pct(0.0, 100.0, 0, 1_000_000_i64), 0.0);
        assert_eq!(annualize_to_monthly_pct(100.0, 0.0, 0, 1_000_000_i64), 0.0);
    }

    #[test]
    fn snapshot_key_is_stable() {
        // Bumping this is intentional and breaking — the endpoint reads the
        // same constant. Pin it so accidental changes are surfaced in CI.
        assert_eq!(SNAPSHOT_KEY, "v1");
    }
}
