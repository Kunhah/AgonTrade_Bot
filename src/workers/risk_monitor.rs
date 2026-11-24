//! Independent equity-drawdown risk monitor ("Risk Management Layer" §2).
//!
//! The tiered drawdown breakers are also evaluated inline on the order path, but
//! that only fires while a bot is actively trading. If a strategy goes quiet
//! during a crash, the order path never runs — so this worker polls each active
//! bot's mark-to-market equity on a slow cadence and feeds it to the same
//! breakers, so a halt (and, when configured, an auto-liquidation) can trip even
//! with zero order flow. Defense in depth, exactly as the spec intends.
//!
//! Opt-in via `RISK_MONITOR_ENABLED=1` (default off) since it builds a broker
//! and polls balances/positions per bot. Cadence: `RISK_MONITOR_INTERVAL_SECS`
//! (default 120s). Each bot is gated behind the shared execution lease so only
//! one replica polls a given bot.

use std::sync::Arc;
use std::time::Duration;

use super::WorkerContext;
use crate::trading::execution::run_breaker_check_for_bot;

fn enabled() -> bool {
    std::env::var("RISK_MONITOR_ENABLED")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn interval_secs() -> u64 {
    std::env::var("RISK_MONITOR_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v >= 15)
        .unwrap_or(120)
}

pub async fn run_risk_monitor(context: Arc<WorkerContext>) {
    if !enabled() {
        tracing::info!("risk monitor disabled (set RISK_MONITOR_ENABLED=1 to enable)");
        return;
    }
    let period = interval_secs();
    tracing::info!(period_secs = period, "risk monitor started");
    let mut ticker = tokio::time::interval(Duration::from_secs(period));
    loop {
        ticker.tick().await;
        if let Err(err) = run_once(&context).await {
            tracing::warn!(error = %err, "risk monitor pass failed");
        }
    }
}

async fn run_once(context: &Arc<WorkerContext>) -> anyhow::Result<()> {
    let bots = context.bot_cache.get_active_bots().await.unwrap_or_default();
    let mut checked = 0usize;
    for bot in bots {
        if !bot.is_active {
            continue;
        }
        // At-most-one-replica gate, mirroring the trading engine.
        if !context.should_execute(bot.bot_id).await {
            continue;
        }
        match run_breaker_check_for_bot(&context.cassandra, bot.user_id, bot.bot_id).await {
            Ok(()) => checked += 1,
            Err(err) => {
                // Warn, not debug: a bot whose breaker can't be evaluated is a
                // bot running without drawdown protection.
                tracing::warn!(bot_id = %bot.bot_id, error = %err, "risk monitor: breaker check FAILED for bot — drawdown protection not evaluated this pass");
            }
        }
    }
    if checked > 0 {
        tracing::debug!(checked, "risk monitor: equity/breaker pass complete");
    }
    Ok(())
}
