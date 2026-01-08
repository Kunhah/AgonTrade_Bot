use std::sync::Arc;
use tokio::time::{sleep, Duration};
use chrono::Duration as ChronoDuration;
use scylla::statement::Consistency;

use crate::workers::WorkerContext;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;

use crate::database::cassandra_helpers::{DCAStrategyRow, from_cassandra_decimal, to_cassandra_decimal};
use crate::brokers::traits::OrderSide;
use crate::trading::execute_market_order;

/// DCA scheduler worker
/// Executes recurring dollar-cost averaging buys at scheduled intervals
pub async fn run_dca_scheduler(context: Arc<WorkerContext>) {
    tracing::info!("DCA scheduler worker started");
    
    loop {
        match execute_due_dca_strategies(&context).await {
            Ok(_) => {
                tracing::debug!("DCA execution cycle completed");
            }
            Err(e) => {
                tracing::error!("Error in DCA execution: {:?}", e);
            }
        }
        
        // Check every 10 seconds for due executions
        sleep(Duration::from_secs(10)).await;
    }
}

async fn execute_due_dca_strategies(context: &WorkerContext) -> anyhow::Result<()> {
    // Fetch all active DCA strategies from Cassandra
    // Note: ALLOW FILTERING for background job scanning
    let query = "SELECT * FROM dca_strategies WHERE is_active = true ALLOW FILTERING";
    
    let strategies: Vec<DCAStrategyRow> = context.cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();
    
    tracing::debug!("Checking {} active DCA strategies", strategies.len());
    
    let now = chrono::Utc::now().timestamp_millis();
    
    for strategy in strategies {
        if let Some(expires_at) = strategy.expires_at {
            if expires_at <= now {
                let deactivate_query = "UPDATE dca_strategies SET is_active = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
                let _ = context.cassandra
                    .execute_void(deactivate_query, (false, now, strategy.user_id, strategy.strategy_id), Consistency::One)
                    .await;
                continue;
            }
        }

        // Check if execution is due
        if strategy.next_execution_at > now {
            continue;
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

        let execution_result = execute_market_order(
            &context.cassandra,
            strategy.user_id,
            strategy.bot_id,
            OrderSide::Buy,
            amount_per_execution,
        ).await;

        match execution_result {
            Ok(response) => {
                let total_invested = from_cassandra_decimal(strategy.total_invested)
                    .unwrap_or(Decimal::ZERO);
                let average_buy_price = from_cassandra_decimal(strategy.average_buy_price)
                    .unwrap_or(Decimal::ZERO);
                let executed_value = response.price * response.filled_quantity;
                let new_total_invested = total_invested + executed_value;
                let new_total_executions = strategy.total_executions + 1;
                let new_successes = strategy.successful_executions + 1;
                let new_average = if new_total_executions > 0 {
                    let prior_weight = Decimal::from_i32(strategy.total_executions).unwrap_or(Decimal::ZERO);
                    let new_weight = Decimal::from_i32(new_total_executions).unwrap_or(Decimal::ONE);
                    ((average_buy_price * prior_weight) + response.price) / new_weight
                } else {
                    response.price
                };
                let next_execution = match strategy.interval_type.as_str() {
                    "minutes" => chrono::Utc::now() + ChronoDuration::minutes(strategy.interval_value as i64),
                    "hours" => chrono::Utc::now() + ChronoDuration::hours(strategy.interval_value as i64),
                    "days" => chrono::Utc::now() + ChronoDuration::days(strategy.interval_value as i64),
                    _ => chrono::Utc::now(),
                };
                let new_remaining = remaining_budget - amount_per_execution;
                let mut is_active = strategy.is_active;
                if new_remaining < amount_per_execution {
                    is_active = false;
                }
                let remaining_dec = match to_cassandra_decimal(&new_remaining) {
                    Ok(value) => value,
                    Err(_) => continue,
                };
                let total_invested_dec = match to_cassandra_decimal(&new_total_invested) {
                    Ok(value) => value,
                    Err(_) => continue,
                };
                let average_dec = match to_cassandra_decimal(&new_average) {
                    Ok(value) => value,
                    Err(_) => continue,
                };

                let update_q = r#"
                    UPDATE dca_strategies SET
                        total_executions = ?,
                        successful_executions = ?,
                        remaining_budget = ?,
                        total_invested = ?,
                        average_buy_price = ?,
                        next_execution_at = ?,
                        last_execution_at = ?,
                        updated_at = ?,
                        is_active = ?,
                        last_error = ?
                    WHERE user_id = ? AND strategy_id = ?
                "#;

                let _ = context.cassandra.execute_void(
                    update_q,
                    (
                        new_total_executions,
                        new_successes,
                        remaining_dec,
                        total_invested_dec,
                        average_dec,
                        next_execution.timestamp_millis(),
                        now,
                        now,
                        is_active,
                        Option::<String>::None,
                        strategy.user_id,
                        strategy.strategy_id,
                    ),
                    Consistency::One,
                ).await;
            }
            Err(err) => {
                let update_q = r#"
                    UPDATE dca_strategies SET
                        failed_executions = ?,
                        last_error = ?,
                        updated_at = ?
                    WHERE user_id = ? AND strategy_id = ?
                "#;
                let _ = context.cassandra.execute_void(
                    update_q,
                    (
                        strategy.failed_executions + 1,
                        Some(err.to_string()),
                        now,
                        strategy.user_id,
                        strategy.strategy_id,
                    ),
                    Consistency::One,
                ).await;
            }
        }
    }
    
    Ok(())
}
