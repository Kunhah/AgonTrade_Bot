use std::sync::Arc;
use tokio::time::Duration;
use chrono::Duration as ChronoDuration;
use scylla::statement::Consistency;

use crate::workers::{IdlePacer, WorkerContext};
use crate::database::cassandra_helpers::{from_cassandra_decimal, DCAStrategyRow};
use crate::event_bus::EventBus;

/// DCA scheduler worker
/// Executes recurring dollar-cost averaging buys at scheduled intervals
pub async fn run_dca_scheduler(context: Arc<WorkerContext>) {
    tracing::info!("DCA scheduler worker started");
    let event_bus = EventBus::from_env("epochalquant-bot.dca-scheduler").ok();
    
    // 10 s while any DCA strategy is active. DCA intervals are minutes to days,
    // so with none configured there is nothing this scan can ever find, and it
    // widens instead of full-scanning `dca_strategies` six times a minute
    // forever.
    let mut pacer = IdlePacer::new(Duration::from_secs(10), Duration::from_secs(300));

    loop {
        let found_work = match execute_due_dca_strategies(&context, event_bus.as_ref()).await {
            Ok(found_work) => {
                tracing::debug!("DCA execution cycle completed");
                found_work
            }
            Err(e) => {
                tracing::error!("Error in DCA execution: {:?}", e);
                // A failing query must not be mistaken for an idle system.
                true
            }
        };

        pacer.sleep_after(found_work).await;
    }
}

async fn execute_due_dca_strategies(
    context: &WorkerContext,
    event_bus: Option<&EventBus>,
) -> anyhow::Result<bool> {
    // Fetch all active DCA strategies from Cassandra
    // Note: ALLOW FILTERING for background job scanning
    let query = "SELECT * FROM dca_strategies WHERE is_active = true ALLOW FILTERING";
    
    let strategies: Vec<DCAStrategyRow> = context.cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();
    
    tracing::debug!("Checking {} active DCA strategies", strategies.len());

    if strategies.is_empty() {
        return Ok(false);
    }
    
    let now = chrono::Utc::now().timestamp_millis();
    
    for strategy in strategies {
        if let Some(expires_at) = strategy.expires_at {
            if expires_at.0 <= now {
                let deactivate_query = "UPDATE dca_strategies SET is_active = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
                let _ = context.cassandra
                    .execute_void(
                        deactivate_query,
                        (false, scylla::value::CqlTimestamp(now), strategy.user_id, strategy.strategy_id),
                        Consistency::One,
                    )
                    .await;
                continue;
            }
        }

        // Check if execution is due
        if strategy.next_execution_at.0 > now {
            continue;
        }
        if let Some(event_bus) = event_bus {
            let payload = serde_json::json!({
                "strategy_id": strategy.strategy_id,
                "bot_id": strategy.bot_id,
                "symbol": strategy.symbol,
                "next_execution_at": strategy.next_execution_at.0,
            });
            if let Err(err) = event_bus
                .publish(
                    "dca.execution_due",
                    uuid::Uuid::new_v4(),
                    Some(strategy.user_id),
                    None,
                    None,
                    payload,
                )
                .await
            {
                tracing::warn!(
                    "failed to publish DCA due event for strategy {}: {err:?}",
                    strategy.strategy_id
                );
            }
        }

        let amount_per_execution = match from_cassandra_decimal(strategy.amount_per_execution) {
            Ok(value) => value,
            Err(_) => continue,
        };
        let remaining_budget = match from_cassandra_decimal(strategy.remaining_budget) {
            Ok(value) => value,
            Err(_) => continue,
        };

        if remaining_budget < amount_per_execution {
            let deactivate_query = "UPDATE dca_strategies SET is_active = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
            let _ = context.cassandra
                .execute_void(deactivate_query, (false, now, strategy.user_id, strategy.strategy_id), Consistency::One)
                .await;
            continue;
        }

        // Multi-replica safety: only the lease-holding replica emits the
        // execution request, so the same DCA buy isn't fired N times when
        // scaled. (The downstream trade executor uses a consumer group, but the
        // *publish* happens on every replica, so we gate here.)
        if !context.should_execute(strategy.bot_id).await {
            continue;
        }

        let Some(event_bus) = event_bus else {
            tracing::warn!(
                "DCA strategy {} is due but event bus is unavailable; skipping execution request",
                strategy.strategy_id
            );
            continue;
        };
        let request_event_id = uuid::Uuid::new_v4();
        let payload = serde_json::json!({
            "user_id": strategy.user_id,
            "bot_id": strategy.bot_id,
            "source_type": "dca",
            "source_id": strategy.strategy_id,
            "symbol": strategy.symbol,
            "side": "buy",
            "quantity": amount_per_execution.to_string(),
        });
        if let Err(err) = event_bus
            .publish(
                "trade.execution_requested",
                request_event_id,
                Some(strategy.user_id),
                None,
                None,
                payload,
            )
            .await
        {
            tracing::warn!(
                "failed to publish trade execution request for DCA strategy {}: {err:?}",
                strategy.strategy_id
            );
            continue;
        }

        let next_execution = match strategy.interval_type.as_str() {
            "minutes" => chrono::Utc::now() + ChronoDuration::minutes(strategy.interval_value as i64),
            "hours" => chrono::Utc::now() + ChronoDuration::hours(strategy.interval_value as i64),
            "days" => chrono::Utc::now() + ChronoDuration::days(strategy.interval_value as i64),
            _ => chrono::Utc::now(),
        };
        let update_q = r#"
            UPDATE dca_strategies SET
                next_execution_at = ?,
                updated_at = ?,
                last_error = ?
            WHERE user_id = ? AND strategy_id = ?
        "#;
        let _ = context
            .cassandra
            .execute_void(
                update_q,
                (
                    next_execution.timestamp_millis(),
                    now,
                    Option::<String>::None,
                    strategy.user_id,
                    strategy.strategy_id,
                ),
                Consistency::One,
            )
            .await;
    }

    // Strategies exist, so keep the fast cadence.
    Ok(true)
}
