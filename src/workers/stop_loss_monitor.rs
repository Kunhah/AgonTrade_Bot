//! Independent protective-exit monitor.
//!
//! The protective stop is evaluated inline on each bot's bar, but a bar only
//! arrives on the bot's timeframe — a 1h bot's stop would otherwise sit
//! unchecked for up to an hour. This worker polls every active bot's open
//! position on a short interval and runs the SAME protective-exit evaluation,
//! so a fast move is caught between bars. Belt and suspenders with the on-tick
//! path; both share `run_protective_exit_for_bot`, so their behavior is
//! identical (and idempotent — whichever fires first closes the position and
//! clears the state).
//!
//! Opt-in via `STOP_LOSS_MONITOR_ENABLED=1` (default off). Cadence:
//! `STOP_LOSS_MONITOR_INTERVAL_SECS` (default 30). Each bot is gated behind the
//! shared execution lease so only one replica polls it. `advance_bar = false`
//! here: only the on-tick path advances the time-stop's bar counter.

use std::sync::Arc;
use std::time::Duration;

use super::WorkerContext;
use crate::trading::execution::run_protective_exit_for_bot;

fn enabled() -> bool {
    std::env::var("STOP_LOSS_MONITOR_ENABLED")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn interval_secs() -> u64 {
    std::env::var("STOP_LOSS_MONITOR_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v >= 5)
        .unwrap_or(30)
}

pub async fn run_stop_loss_monitor(context: Arc<WorkerContext>) {
    if !enabled() {
        tracing::info!("stop-loss monitor disabled (set STOP_LOSS_MONITOR_ENABLED=1 to enable)");
        return;
    }
    let period = interval_secs();
    tracing::info!(period_secs = period, "stop-loss monitor started");
    let mut ticker = tokio::time::interval(Duration::from_secs(period));
    loop {
        ticker.tick().await;
        if let Err(err) = run_once(&context).await {
            tracing::warn!(error = %err, "stop-loss monitor pass failed");
        }
    }
}

async fn run_once(context: &Arc<WorkerContext>) -> anyhow::Result<()> {
    let bots = context.bot_cache.get_active_bots().await.unwrap_or_default();
    let mut acted = 0usize;
    for bot in bots {
        if !bot.is_active {
            continue;
        }
        if !context.should_execute(bot.bot_id).await {
            continue;
        }
        // price_hint = None → the entrypoint fetches the current market price;
        // advance_bar = false → the monitor never advances the time-stop bars.
        match run_protective_exit_for_bot(&context.cassandra, bot.user_id, bot.bot_id, None, false).await {
            Ok(true) => acted += 1,
            Ok(false) => {}
            Err(err) => {
                tracing::debug!(bot_id = %bot.bot_id, error = %err, "stop-loss monitor: check skipped for bot");
            }
        }
    }
    if acted > 0 {
        tracing::info!(acted, "stop-loss monitor: protective exits fired this pass");
    }
    Ok(())
}
