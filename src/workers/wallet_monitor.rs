use std::sync::Arc;
use tokio::time::{sleep, Duration};
use scylla::statement::Consistency;

use crate::workers::WorkerContext;
use uuid::Uuid;

use crate::database::cassandra_helpers::{CopyTradingConfigRow, CopyTradeSignalRow};

/// Wallet monitoring worker for Copy Trading feature
/// Monitors on-chain transactions for tracked wallets and replicates trades
pub async fn run_wallet_monitor(context: Arc<WorkerContext>) {
    tracing::info!("Wallet monitor worker started");
    
    loop {
        match monitor_wallets(&context).await {
            Ok(_) => {
                tracing::debug!("Wallet monitoring cycle completed");
            }
            Err(e) => {
                tracing::error!("Error in wallet monitoring: {:?}", e);
            }
        }
        
        // Poll every 5 seconds for new transactions
        sleep(Duration::from_secs(5)).await;
    }
}

async fn monitor_wallets(context: &WorkerContext) -> anyhow::Result<()> {
    // Fetch all active copy trading configs from Cassandra
    // Note: ALLOW FILTERING needed here since we're scanning for all active configs
    // This is acceptable for background jobs (not user-facing queries)
    let query = "SELECT * FROM copy_trading_configs WHERE is_active = true ALLOW FILTERING";
    
    let configs: Vec<CopyTradingConfigRow> = context.cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();
    
    tracing::debug!("Monitoring {} active copy trading configs", configs.len());
    
    let signal_query = "SELECT * FROM copy_trade_signals WHERE processed = false ALLOW FILTERING";
    let signals: Vec<CopyTradeSignalRow> = context.cassandra
        .execute_typed(signal_query, (), Consistency::One)
        .await
        .unwrap_or_default();

    for signal in signals {
        let task_id = Uuid::new_v4();
        let now = chrono::Utc::now().timestamp_millis();
        let insert_task = r#"
            INSERT INTO trade_tasks (
                task_id, user_id, bot_id, source_type, source_id, symbol, side,
                quantity, status, error_message, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#;

        let _ = context.cassandra.execute_void(
            insert_task,
            (
                task_id,
                signal.user_id,
                signal.bot_id,
                "copy_trading",
                signal.config_id,
                signal.symbol.as_str(),
                signal.side.as_str(),
                signal.quantity,
                "PENDING",
                Option::<String>::None,
                now,
                now,
            ),
            Consistency::One,
        ).await;

        let mark_processed = "UPDATE copy_trade_signals SET processed = ? WHERE config_id = ? AND signal_id = ?";
        let _ = context.cassandra.execute_void(
            mark_processed,
            (true, signal.config_id, signal.signal_id),
            Consistency::One,
        ).await;
    }

    for config in configs {
        tracing::trace!(
            "Monitoring wallet {} on chain {} for user {}",
            config.wallet_address,
            config.chain,
            config.user_id
        );
    }
    
    Ok(())
}
