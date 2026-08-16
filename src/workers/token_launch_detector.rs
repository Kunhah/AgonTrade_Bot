use std::sync::Arc;
use tokio::time::{sleep, Duration};
use scylla::statement::Consistency;
use rust_decimal::Decimal;

use crate::workers::WorkerContext;
use uuid::Uuid;

use crate::database::cassandra_helpers::{from_cassandra_decimal, SniperConfigRow, SniperSignalRow};
use crate::event_bus::EventBus;

/// Token launch detector worker for Sniper feature
/// Monitors DEX pair creation events and executes snipes based on safety criteria
pub async fn run_launch_detector(context: Arc<WorkerContext>) {
    tracing::info!("Token launch detector worker started");
    let event_bus = EventBus::from_env("epochalquant-bot.token-launch-detector").ok();
    
    loop {
        match detect_launches(&context, event_bus.as_ref()).await {
            Ok(_) => {
                tracing::debug!("Launch detection cycle completed");
            }
            Err(e) => {
                tracing::error!("Error in launch detection: {:?}", e);
            }
        }
        
        // Poll every 2 seconds for new pair creations (fast for sniping)
        sleep(Duration::from_secs(2)).await;
    }
}

async fn detect_launches(
    context: &WorkerContext,
    event_bus: Option<&EventBus>,
) -> anyhow::Result<()> {
    // Fetch all active sniper configs from Cassandra
    // Note: ALLOW FILTERING needed for background job to scan all active configs
    let query = "SELECT * FROM sniper_configs WHERE is_active = true ALLOW FILTERING";
    
    let configs: Vec<SniperConfigRow> = context.cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();
    
    tracing::debug!("Monitoring {} active sniper configs", configs.len());
    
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
    
    Ok(())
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
