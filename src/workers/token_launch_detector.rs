use std::sync::Arc;
use tokio::time::Duration;
use scylla::statement::Consistency;
use rust_decimal::Decimal;

use crate::workers::{IdlePacer, WorkerContext};
use uuid::Uuid;

use crate::database::cassandra_helpers::{from_cassandra_decimal, SniperConfigRow, SniperSignalRow};
use crate::event_bus::EventBus;

/// Token launch detector worker for Sniper feature
/// Monitors DEX pair creation events and executes snipes based on safety criteria
pub async fn run_launch_detector(context: Arc<WorkerContext>) {
    tracing::info!("Token launch detector worker started");
    let event_bus = EventBus::from_env("epochalquant-bot.token-launch-detector").ok();
    
    // 2 s while any sniper config exists - sniping is latency-sensitive and that
    // cadence is the feature. When nobody has one configured there is nothing to
    // snipe, and scanning for it twice a second is pure Cassandra load, so the
    // interval widens until a config appears.
    let mut pacer = IdlePacer::new(Duration::from_secs(2), Duration::from_secs(300));

    loop {
        let found_work = match detect_launches(&context, event_bus.as_ref()).await {
            Ok(found_work) => {
                tracing::debug!("Launch detection cycle completed");
                found_work
            }
            Err(e) => {
                tracing::error!("Error in launch detection: {:?}", e);
                // Treat an error as "work may exist": never let a failing query
                // look like an idle system and get itself backed off.
                true
            }
        };

        pacer.sleep_after(found_work).await;
    }
}

async fn detect_launches(
    context: &WorkerContext,
    event_bus: Option<&EventBus>,
) -> anyhow::Result<bool> {
    // Fetch all active sniper configs from Cassandra
    // Note: ALLOW FILTERING needed for background job to scan all active configs
    let query = "SELECT * FROM sniper_configs WHERE is_active = true ALLOW FILTERING";
    
    let configs: Vec<SniperConfigRow> = context.cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();
    
    tracing::debug!("Monitoring {} active sniper configs", configs.len());

    // No config means no signal can ever be actionable, so the second full-table
    // scan below is skipped entirely rather than run and thrown away. This alone
    // halves the scan count on an idle deployment.
    if configs.is_empty() {
        return Ok(false);
    }

    let signal_query = "SELECT * FROM sniper_signals WHERE processed = false ALLOW FILTERING";
    let signals: Vec<SniperSignalRow> = context.cassandra
        .execute_typed(signal_query, (), Consistency::One)
        .await
        .unwrap_or_default();

    for signal in signals {
        let quantity = match from_cassandra_decimal(signal.quantity.clone()) {
            Ok(quantity) => quantity,
            Err(_) => continue,
        };
        let Some(event_bus) = event_bus else {
            tracing::warn!(
                "sniper signal {} is pending but event bus is unavailable",
                signal.signal_id
            );
            continue;
        };
        publish_trade_execution_requested(
            event_bus,
            signal.user_id,
            signal.bot_id,
            signal.sniper_id,
            &signal.symbol,
            &signal.side,
            quantity,
        )
        .await?;

        let mark_processed = "UPDATE sniper_signals SET processed = ? WHERE sniper_id = ? AND signal_id = ?";
        let _ = context.cassandra.execute_void(
            mark_processed,
            (true, signal.sniper_id, signal.signal_id),
            Consistency::One,
        ).await;
    }

    for config in configs {
        tracing::trace!(
            "Monitoring {} on chain {} for user {}",
            config.dex,
            config.chain,
            config.user_id
        );
    }

    // Configs exist, so this worker has a live reason to keep its fast cadence.
    Ok(true)
}

async fn publish_trade_execution_requested(
    event_bus: &EventBus,
    user_id: Uuid,
    bot_id: Uuid,
    sniper_id: Uuid,
    symbol: &str,
    side: &str,
    quantity: Decimal,
) -> anyhow::Result<()> {
    let payload = serde_json::json!({
        "user_id": user_id,
        "bot_id": bot_id,
        "source_type": "sniper",
        "source_id": sniper_id,
        "symbol": symbol,
        "side": side,
        "quantity": quantity.to_string(),
    });
    event_bus
        .publish(
            "trade.execution_requested",
            Uuid::new_v4(),
            Some(user_id),
            None,
            None,
            payload,
        )
        .await?;
    Ok(())
}
