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

use anyhow::Result;
use chrono::Utc;
use scylla::statement::Consistency;
use tokio::time::sleep;

use crate::models::featured_leaders::{featured_leaders, FeaturedLeader, RiskTier, StrategyKind};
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

/// Compute metrics for a single leader. Phase 0 returns
/// `NotYetImplemented` for everything; Phase 1 PRs replace each match arm.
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
        StrategyKind::TrendFollower(_)
        | StrategyKind::SingleVenueFundingArbitrage(_)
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
    fn phase0_dispatch_emits_one_row_per_leader_with_not_yet_implemented() {
        let leaders = featured_leaders();
        assert_eq!(leaders.len(), 12);
        for leader in &leaders {
            let row = compute_metrics(leader);
            assert_eq!(row.leader_id, leader.id);
            assert_eq!(row.name, leader.name);
            assert_eq!(row.status, LeaderStatus::NotYetImplemented);
            assert!(row.monthly_return_pct.is_none());
            assert!(row.sharpe_ratio.is_none());
            assert!(row.error_message.is_none());
        }
    }

    #[test]
    fn snapshot_key_is_stable() {
        // Bumping this is intentional and breaking — the endpoint reads the
        // same constant. Pin it so accidental changes are surfaced in CI.
        assert_eq!(SNAPSHOT_KEY, "v1");
    }
}
