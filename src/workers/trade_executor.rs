use std::sync::Arc;
use tokio::time::{sleep, Duration};
use uuid::Uuid;
use rust_decimal::Decimal;

use crate::workers::WorkerContext;
use crate::brokers::traits::OrderSide;
use crate::database::cassandra_helpers::{CopyTradingConfigRow, TradeTaskRow, from_cassandra_decimal, to_cassandra_decimal};
use crate::trading::execute_market_order;

/// Trade executor worker
/// Processes queued trades from Copy Trading and Sniper features
pub async fn run_trade_executor(context: Arc<WorkerContext>) {
    tracing::info!("Trade executor worker started");
    
    loop {
        match process_trade_queue(&context).await {
            Ok(_) => {
                tracing::debug!("Trade execution cycle completed");
            }
            Err(e) => {
                tracing::error!("Error in trade execution: {:?}", e);
            }
        }
        
        // Process queue every 500ms for fast execution
        sleep(Duration::from_millis(500)).await;
    }
}

async fn process_trade_queue(context: &WorkerContext) -> anyhow::Result<()> {
    let query = "SELECT * FROM trade_tasks WHERE status = 'PENDING' ALLOW FILTERING";
    let tasks: Vec<TradeTaskRow> = context.cassandra
        .execute_typed(query, (), scylla::statement::Consistency::One)
        .await
        .unwrap_or_default();

    if tasks.is_empty() {
        tracing::trace!("Trade executor idle - no queued trades");
        return Ok(());
    }

    for task in tasks {
        let now = chrono::Utc::now().timestamp_millis();
        let update_status = "UPDATE trade_tasks SET status = ?, updated_at = ? WHERE task_id = ?";
        let _ = context.cassandra
            .execute_void(update_status, ("PROCESSING", now, task.task_id), scylla::statement::Consistency::One)
            .await;

        let quantity = match from_cassandra_decimal(task.quantity) {
            Ok(value) => value,
            Err(_) => {
                let _ = context.cassandra
                    .execute_void(update_status, ("FAILED", now, task.task_id), scylla::statement::Consistency::One)
                    .await;
                continue;
            }
        };

        let side = match task.side.to_lowercase().as_str() {
            "sell" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };

        match execute_market_order(&context.cassandra, task.user_id, task.bot_id, side, quantity).await {
            Ok(execution) => {
                let _ = context.cassandra
                    .execute_void(update_status, ("COMPLETED", now, task.task_id), scylla::statement::Consistency::One)
                    .await;

                if task.source_type == "copy_trading" {
                    let config_query = "SELECT * FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";
                    let configs: Vec<CopyTradingConfigRow> = context.cassandra
                        .execute_typed(config_query, (task.user_id, task.source_id), scylla::statement::Consistency::One)
                        .await
                        .unwrap_or_default();

                    let wallet_address = configs.first().map(|c| c.wallet_address.clone()).unwrap_or_default();
                    let update_config = r#"
                        UPDATE copy_trading_configs SET
                            total_trades_copied = ?,
                            successful_copies = ?,
                            updated_at = ?
                        WHERE user_id = ? AND config_id = ?
                    "#;
                    if let Some(config) = configs.first() {
                        let _ = context.cassandra.execute_void(
                            update_config,
                            (
                                config.total_trades_copied + 1,
                                config.successful_copies + 1,
                                now,
                                task.user_id,
                                task.source_id,
                            ),
                            scylla::statement::Consistency::One,
                        ).await;
                    }

                    let execution_id = Uuid::new_v4();
                    let insert_exec = r#"
                        INSERT INTO copy_trade_executions (
                            config_id, execution_id, wallet_address,
                            token_symbol, side, original_quantity, copied_quantity,
                            original_price, executed_price, profit_loss, timestamp
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    "#;
                    let original_quantity = to_cassandra_decimal(&quantity);
                    let copied_quantity = to_cassandra_decimal(&execution.filled_quantity);
                    let executed_price = to_cassandra_decimal(&execution.price);
                    let profit_loss = to_cassandra_decimal(&Decimal::ZERO);
                    if let (Ok(original_quantity), Ok(copied_quantity), Ok(executed_price), Ok(profit_loss)) =
                        (original_quantity, copied_quantity, executed_price, profit_loss)
                    {
                        let _ = context.cassandra.execute_void(
                            insert_exec,
                            (
                                task.source_id,
                                execution_id,
                                wallet_address.as_str(),
                                task.symbol.as_str(),
                                task.side.as_str(),
                                original_quantity,
                                copied_quantity,
                                executed_price.clone(),
                                executed_price,
                                profit_loss,
                                now,
                            ),
                            scylla::statement::Consistency::One,
                        ).await;
                    }
                } else if task.source_type == "sniper" {
                    let update_config = r#"
                        UPDATE sniper_configs SET
                            total_snipes = total_snipes + 1,
                            successful_snipes = successful_snipes + 1,
                            updated_at = ?
                        WHERE user_id = ? AND sniper_id = ?
                    "#;
                    let _ = context.cassandra.execute_void(
                        update_config,
                        (now, task.user_id, task.source_id),
                        scylla::statement::Consistency::One,
                    ).await;
                }
            }
            Err(err) => {
                let update_status = "UPDATE trade_tasks SET status = ?, error_message = ?, updated_at = ? WHERE task_id = ?";
                let _ = context.cassandra
                    .execute_void(update_status, ("FAILED", Some(err.to_string()), now, task.task_id), scylla::statement::Consistency::One)
                    .await;

                if task.source_type == "copy_trading" {
                    let update_config = r#"
                        UPDATE copy_trading_configs SET
                            total_trades_copied = total_trades_copied + 1,
                            failed_copies = failed_copies + 1,
                            updated_at = ?
                        WHERE user_id = ? AND config_id = ?
                    "#;
                    let _ = context.cassandra.execute_void(
                        update_config,
                        (now, task.user_id, task.source_id),
                        scylla::statement::Consistency::One,
                    ).await;
                } else if task.source_type == "sniper" {
                    let update_config = r#"
                        UPDATE sniper_configs SET
                            total_snipes = total_snipes + 1,
                            failed_snipes = failed_snipes + 1,
                            updated_at = ?
                        WHERE user_id = ? AND sniper_id = ?
                    "#;
                    let _ = context.cassandra.execute_void(
                        update_config,
                        (now, task.user_id, task.source_id),
                        scylla::statement::Consistency::One,
                    ).await;
                }
            }
        }
    }
    
    Ok(())
}
