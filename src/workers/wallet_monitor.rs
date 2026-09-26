use std::sync::Arc;
use tokio::time::Duration;
use scylla::statement::Consistency;
use rust_decimal::Decimal;

use crate::workers::{IdlePacer, WorkerContext};
use uuid::Uuid;

use crate::database::cassandra_helpers::{
    CopyTradingConfigRow, CopyTradeSignalRow, from_cassandra_decimal,
};
use crate::event_bus::EventBus;

#[derive(scylla::DeserializeRow)]
struct BotTradeRow {
    timestamp: scylla::value::CqlTimestamp,
    trade_id: Uuid,
    order_type: String,
    quantity: scylla::value::CqlDecimal,
    // A FAILED leader attempt never filled — followers must not mirror it.
    status: Option<String>,
}

#[derive(scylla::DeserializeRow)]
struct BotSymbolRow {
    symbol: String,
}

/// Wallet monitoring worker for Copy Trading feature
/// Monitors on-chain transactions for tracked wallets and replicates trades
pub async fn run_wallet_monitor(context: Arc<WorkerContext>) {
    tracing::info!("Wallet monitor worker started");
    let event_bus = EventBus::from_env("epochalquant-bot.wallet-monitor").ok();
    
    // 5 s while any copy-trading config exists - a follower should mirror a
    // leader promptly. With none configured there is no leader to mirror, so the
    // two full-table scans below stop running on a timer for nobody.
    let mut pacer = IdlePacer::new(Duration::from_secs(5), Duration::from_secs(300));

    loop {
        let found_work = match monitor_wallets(&context, event_bus.as_ref()).await {
            Ok(found_work) => {
                tracing::debug!("Wallet monitoring cycle completed");
                found_work
            }
            Err(e) => {
                tracing::error!("Error in wallet monitoring: {:?}", e);
                // A failing query must not be mistaken for an idle system.
                true
            }
        };

        pacer.sleep_after(found_work).await;
    }
}

async fn monitor_wallets(
    context: &WorkerContext,
    event_bus: Option<&EventBus>,
) -> anyhow::Result<bool> {
    // Fetch all active copy trading configs from Cassandra
    // Note: ALLOW FILTERING needed here since we're scanning for all active configs
    // This is acceptable for background jobs (not user-facing queries)
    let query = "SELECT * FROM copy_trading_configs WHERE is_active = true ALLOW FILTERING";
    
    let configs: Vec<CopyTradingConfigRow> = context.cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();
    
    tracing::debug!("Monitoring {} active copy trading configs", configs.len());

    // With no follower configured, no leader signal can be actionable - skip the
    // second scan rather than fetching rows only to discard them.
    if configs.is_empty() {
        return Ok(false);
    }

    let signal_query = "SELECT * FROM copy_trade_signals WHERE processed = false ALLOW FILTERING";
    let signals: Vec<CopyTradeSignalRow> = context.cassandra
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
                "copy trade signal {} is pending but event bus is unavailable",
                signal.signal_id
            );
            continue;
        };
        publish_trade_execution_requested(
            event_bus,
            signal.user_id,
            signal.bot_id,
            "copy_trading",
            signal.config_id,
            &signal.symbol,
            &signal.side,
            quantity,
        )
        .await?;

        let mark_processed = "UPDATE copy_trade_signals SET processed = ? WHERE config_id = ? AND signal_id = ?";
        let _ = context.cassandra.execute_void(
            mark_processed,
            (true, signal.config_id, signal.signal_id),
            Consistency::One,
        ).await;
    }

    for config in configs {
        if let Some(source_bot_id) = config.source_bot_id {
            enqueue_source_bot_trades(context, event_bus, &config, source_bot_id).await?;
        } else {
            tracing::trace!(
                "Monitoring wallet {} on chain {} for user {}",
                config.wallet_address,
                config.chain,
                config.user_id
            );
        }
    }

    // Configs exist, so keep the fast cadence.
    Ok(true)
}

async fn enqueue_source_bot_trades(
    context: &WorkerContext,
    event_bus: Option<&EventBus>,
    config: &CopyTradingConfigRow,
    source_bot_id: Uuid,
) -> anyhow::Result<()> {
    let trades: Vec<BotTradeRow> = context
        .cassandra
        .execute_typed(
            "SELECT timestamp, trade_id, order_type, quantity, status FROM trading_history WHERE bot_id = ? LIMIT ?",
            (source_bot_id, 25_i32),
            Consistency::One,
        )
        .await
        .unwrap_or_default();

    // Drop FAILED leader attempts so followers only mirror real fills.
    let trades: Vec<BotTradeRow> = trades
        .into_iter()
        .filter(|t| !crate::trading::trade_recording::is_failed_status(t.status.as_deref()))
        .collect();

    if trades.is_empty() {
        return Ok(());
    }

    let last_seen: i64 = config.last_source_trade_at.map(|t| t.0).unwrap_or(0);
    let target_symbol_rows: Vec<BotSymbolRow> = context
        .cassandra
        .execute_typed(
            "SELECT symbol FROM trading_bots WHERE user_id = ? AND bot_id = ?",
            (config.user_id, config.bot_id),
            Consistency::One,
        )
        .await
        .unwrap_or_default();
    let Some(target_symbol) = target_symbol_rows.into_iter().next().map(|row| row.symbol) else {
        return Ok(());
    };

    let copy_percentage = from_cassandra_decimal(config.copy_percentage.clone())?;
    let max_amount_per_trade = from_cassandra_decimal(config.max_amount_per_trade.clone())?;
    let min_amount_per_trade = from_cassandra_decimal(config.min_amount_per_trade.clone())?;
    let mut newest_seen = last_seen;

    for trade in trades.into_iter().rev() {
        if trade.timestamp.0 <= last_seen {
            continue;
        }
        let original_quantity = match from_cassandra_decimal(trade.quantity) {
            Ok(quantity) => quantity,
            Err(_) => continue,
        };
        let mut copied_quantity = original_quantity * copy_percentage;
        if copied_quantity <= Decimal::ZERO {
            continue;
        }
        if copied_quantity < min_amount_per_trade {
            copied_quantity = min_amount_per_trade;
        }
        if max_amount_per_trade > Decimal::ZERO && copied_quantity > max_amount_per_trade {
            copied_quantity = max_amount_per_trade;
        }
        let Some(event_bus) = event_bus else {
            tracing::warn!(
                "source bot trade {} is ready to copy but event bus is unavailable",
                trade.trade_id
            );
            continue;
        };
        publish_trade_execution_requested(
            event_bus,
            config.user_id,
            config.bot_id,
            "copy_trading",
            config.config_id,
            &target_symbol,
            &trade.order_type.to_lowercase(),
            copied_quantity,
        )
        .await?;
        newest_seen = newest_seen.max(trade.timestamp.0);
    }

    if newest_seen > last_seen {
        let _ = context
            .cassandra
            .execute_void(
                "UPDATE copy_trading_configs SET last_source_trade_at = ?, updated_at = ? WHERE user_id = ? AND config_id = ?",
                (
                    scylla::value::CqlTimestamp(newest_seen),
                    scylla::value::CqlTimestamp(chrono::Utc::now().timestamp_millis()),
                    config.user_id,
                    config.config_id,
                ),
                Consistency::One,
            )
            .await;
    }

    Ok(())
}

async fn publish_trade_execution_requested(
    event_bus: &EventBus,
    user_id: Uuid,
    bot_id: Uuid,
    source_type: &str,
    source_id: Uuid,
    symbol: &str,
    side: &str,
    quantity: Decimal,
) -> anyhow::Result<()> {
    let payload = serde_json::json!({
        "user_id": user_id,
        "bot_id": bot_id,
        "source_type": source_type,
        "source_id": source_id,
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
