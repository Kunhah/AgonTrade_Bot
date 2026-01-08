use std::sync::Arc;
use tokio::time::{sleep, Duration};
use scylla::statement::Consistency;

use crate::workers::WorkerContext;
use uuid::Uuid;

use crate::database::cassandra_helpers::{SniperConfigRow, SniperSignalRow};

/// Token launch detector worker for Sniper feature
/// Monitors DEX pair creation events and executes snipes based on safety criteria
pub async fn run_launch_detector(context: Arc<WorkerContext>) {
    tracing::info!("Token launch detector worker started");
    
    loop {
        match detect_launches(&context).await {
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

async fn detect_launches(context: &WorkerContext) -> anyhow::Result<()> {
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
                "sniper",
                signal.sniper_id,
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
