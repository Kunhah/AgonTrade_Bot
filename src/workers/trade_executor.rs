use std::sync::Arc;
use std::str::FromStr;
use chrono::Duration as ChronoDuration;
use scylla::value::CqlTimestamp;
use serde::Deserialize;
use sqlx::PgPool;
use tokio::time::{sleep, Duration};
use uuid::Uuid;
use rust_decimal::Decimal;

use crate::workers::{IdlePacer, WorkerContext};
use crate::brokers::traits::{OrderResponse, OrderSide};
use crate::database::cassandra_helpers::{
    CopyTradingConfigRow, DCAStrategyRow, TradeTaskRow, from_cassandra_decimal,
    to_cassandra_decimal,
};
use crate::event_bus::{EventBus, EventEnvelope};
use crate::trading::execute_market_order;

const TRADE_EXECUTOR_GROUP: &str = "epochalquant-trade-executor";
const TRADE_EXECUTOR_CONSUMER_ENV: &str = "TRADE_EXECUTOR_CONSUMER";

#[derive(Debug, Deserialize)]
struct TradeExecutionRequest {
    user_id: Option<Uuid>,
    bot_id: Uuid,
    source_type: String,
    source_id: Uuid,
    symbol: String,
    side: String,
    quantity: String,
}

/// Trade executor worker
/// Processes queued trades from Copy Trading and Sniper features
pub async fn run_trade_executor(context: Arc<WorkerContext>) {
    tracing::info!("Trade executor worker started");
    let event_bus = EventBus::from_env("epochalquant-bot.trade-executor").ok();
    let pg_pool = create_optional_pg_pool().await;
    let db_polling_fallback = std::env::var("TRADE_EXECUTOR_DB_POLLING_FALLBACK")
        .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    if let Some(event_bus) = event_bus.as_ref() {
        if let Err(err) = event_bus.ensure_group(TRADE_EXECUTOR_GROUP).await {
            tracing::warn!("trade executor stream group setup failed: {err:?}");
        }
    }
    
    // This DB path is a fallback for when the event bus is unavailable, and it
    // full-scans `trade_tasks` with ALLOW FILTERING. At a flat 500 ms that is two
    // scans a second for as long as the bus stays down - the queue is empty on
    // almost all of them. Stay at 500 ms while tasks are actually queued; widen
    // when the queue is empty.
    let mut fallback_pacer = IdlePacer::new(Duration::from_millis(500), Duration::from_secs(15));

    loop {
        if let Some(event_bus) = event_bus.as_ref() {
            let consumer = trade_executor_consumer_name();
            match event_bus
                .read_group(TRADE_EXECUTOR_GROUP, &consumer, 25, 5_000)
                .await
            {
                Ok(events) => {
                    for event in events {
                        let stream_id = event.stream_id.clone();
                        match process_trade_execution_event(
                            &context,
                            pg_pool.as_ref(),
                            event_bus,
                            event.envelope,
                        )
                        .await
                        {
                            Ok(()) => {
                                if let Err(err) =
                                    event_bus.ack(TRADE_EXECUTOR_GROUP, &stream_id).await
                                {
                                    tracing::warn!(
                                        "failed to ack trade executor stream entry {}: {err:?}",
                                        stream_id
                                    );
                                }
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "trade executor stream entry {} failed: {err:?}",
                                    stream_id
                                );
                            }
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!("trade executor stream read failed: {err:?}");
                    sleep(Duration::from_secs(2)).await;
                }
            }
        }

        if db_polling_fallback || event_bus.is_none() {
            let found_work = match process_trade_queue(&context, event_bus.as_ref()).await {
                Ok(found_work) => {
                    tracing::debug!("Trade execution DB fallback cycle completed");
                    found_work
                }
                Err(e) => {
                    tracing::error!("Error in trade execution DB fallback: {:?}", e);
                    // A failing query must not be mistaken for an empty queue.
                    true
                }
            };
            fallback_pacer.sleep_after(found_work).await;
        }
    }
}

async fn create_optional_pg_pool() -> Option<PgPool> {
    let database_url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .ok()?;
    // Shared, lazily-connected pool rather than a private one — see
    // `database::shared_pool`.
    match crate::database::shared_pool(&database_url) {
        Ok(pool) => Some(pool),
        Err(err) => {
            tracing::warn!("trade executor Postgres pool unavailable: {err:?}");
            None
        }
    }
}

fn trade_executor_consumer_name() -> String {
    std::env::var(TRADE_EXECUTOR_CONSUMER_ENV).unwrap_or_else(|_| {
        format!(
            "trade-executor-{}",
            std::env::var("HOSTNAME").unwrap_or_else(|_| std::process::id().to_string())
        )
    })
}

async fn process_trade_execution_event(
    context: &WorkerContext,
    pg_pool: Option<&PgPool>,
    event_bus: &EventBus,
    envelope: EventEnvelope,
) -> anyhow::Result<()> {
    if envelope.event_type != "trade.execution_requested" {
        return Ok(());
    }
    if !event_bus
        .claim_idempotency_key(&envelope.idempotency_key, 60 * 60 * 24)
        .await?
    {
        tracing::info!("duplicate trade execution event skipped: {}", envelope.idempotency_key);
        return Ok(());
    }

    let mut request: TradeExecutionRequest = serde_json::from_value(envelope.payload.clone())?;
    let user_id = envelope
        .user_id
        .or(request.user_id)
        .ok_or_else(|| anyhow::anyhow!("trade execution request missing user_id"))?;
    request.user_id = Some(user_id);
    let quantity = Decimal::from_str(&request.quantity)?;
    let side = parse_order_side(&request.side);

    publish_order_requested(event_bus, &envelope, user_id, &request).await;
    match execute_market_order(&context.cassandra, user_id, request.bot_id, side, quantity).await {
        Ok(execution) => {
            publish_order_executed(event_bus, &envelope, user_id, &request, &execution).await;
            match request.source_type.as_str() {
                "dca" => update_dca_after_success(context, &request, execution.price, execution.filled_quantity).await,
                "limit_order" => mark_limit_order_executed(pg_pool, request.source_id, execution.price, execution.filled_quantity).await,
                "copy_trading" => update_copy_trading_after_success(context, &request, &execution, quantity).await,
                "sniper" => update_sniper_after_success(context, &request).await,
                "webhook" => clear_webhook_token_error(pg_pool, request.source_id).await,
                "trigger" => clear_trigger_error(pg_pool, request.source_id).await,
                _ => {}
            }
        }
        Err(err) => {
            publish_order_failed(event_bus, &envelope, user_id, &request, &err.to_string()).await;
            match request.source_type.as_str() {
                "dca" => update_dca_after_failure(context, &request, err.to_string()).await,
                "limit_order" => mark_limit_order_failed(pg_pool, request.source_id, &err.to_string()).await,
                "copy_trading" => update_copy_trading_after_failure(context, &request).await,
                "sniper" => update_sniper_after_failure(context, &request).await,
                "webhook" => record_webhook_token_error(pg_pool, request.source_id, &err.to_string()).await,
                "trigger" => record_trigger_error(pg_pool, request.source_id, &err.to_string()).await,
                _ => {}
            }
        }
    }
    Ok(())
}

fn parse_order_side(side: &str) -> OrderSide {
    match side.to_lowercase().as_str() {
        "sell" => OrderSide::Sell,
        _ => OrderSide::Buy,
    }
}

async fn publish_order_requested(
    event_bus: &EventBus,
    envelope: &EventEnvelope,
    user_id: Uuid,
    request: &TradeExecutionRequest,
) {
    let payload = serde_json::json!({
        "bot_id": request.bot_id,
        "symbol": request.symbol,
        "side": request.side,
        "source_type": request.source_type,
        "source_id": request.source_id,
        "quantity": request.quantity,
    });
    if let Err(err) = event_bus
        .publish(
            "order.requested",
            Uuid::new_v4(),
            Some(user_id),
            envelope.org_id,
            Some(envelope.event_id),
            payload,
        )
        .await
    {
        tracing::warn!("failed to publish order requested event: {err:?}");
    }
}

async fn publish_order_executed(
    event_bus: &EventBus,
    envelope: &EventEnvelope,
    user_id: Uuid,
    request: &TradeExecutionRequest,
    execution: &OrderResponse,
) {
    let payload = serde_json::json!({
        "bot_id": request.bot_id,
        "symbol": request.symbol,
        "side": request.side,
        "source_type": request.source_type,
        "source_id": request.source_id,
        "order_id": execution.id,
        "filled_quantity": execution.filled_quantity,
        "price": execution.price,
    });
    if let Err(err) = event_bus
        .publish(
            "order.executed",
            Uuid::new_v4(),
            Some(user_id),
            envelope.org_id,
            Some(envelope.event_id),
            payload,
        )
        .await
    {
        tracing::warn!("failed to publish order executed event: {err:?}");
    }
}

async fn publish_order_failed(
    event_bus: &EventBus,
    envelope: &EventEnvelope,
    user_id: Uuid,
    request: &TradeExecutionRequest,
    error: &str,
) {
    let payload = serde_json::json!({
        "bot_id": request.bot_id,
        "symbol": request.symbol,
        "side": request.side,
        "source_type": request.source_type,
        "source_id": request.source_id,
        "error": error,
    });
    if let Err(err) = event_bus
        .publish(
            "order.failed",
            Uuid::new_v4(),
            Some(user_id),
            envelope.org_id,
            Some(envelope.event_id),
            payload,
        )
        .await
    {
        tracing::warn!("failed to publish order failed event: {err:?}");
    }
}

async fn update_dca_after_success(
    context: &WorkerContext,
    request: &TradeExecutionRequest,
    price: Decimal,
    filled_quantity: Decimal,
) {
    let query = "SELECT * FROM dca_strategies WHERE user_id = ? AND strategy_id = ?";
    let Some(user_id) = request.user_id else {
        return;
    };
    let strategies: Vec<DCAStrategyRow> = context
        .cassandra
        .execute_typed(query, (user_id, request.source_id), scylla::statement::Consistency::One)
        .await
        .unwrap_or_default();
    let Some(strategy) = strategies.first() else {
        return;
    };
    let now = chrono::Utc::now().timestamp_millis();
    let amount_per_execution = from_cassandra_decimal(strategy.amount_per_execution.clone())
        .unwrap_or(Decimal::ZERO);
    let remaining_budget =
        from_cassandra_decimal(strategy.remaining_budget.clone()).unwrap_or(Decimal::ZERO);
    let total_invested =
        from_cassandra_decimal(strategy.total_invested.clone()).unwrap_or(Decimal::ZERO);
    let average_buy_price =
        from_cassandra_decimal(strategy.average_buy_price.clone()).unwrap_or(Decimal::ZERO);
    let executed_value = price * filled_quantity;
    let new_total_invested = total_invested + executed_value;
    let new_total_executions = strategy.total_executions + 1;
    let new_successes = strategy.successful_executions + 1;
    let new_average = if new_total_executions > 0 {
        let prior_weight = Decimal::from(strategy.total_executions);
        let new_weight = Decimal::from(new_total_executions);
        ((average_buy_price * prior_weight) + price) / new_weight
    } else {
        price
    };
    let new_remaining = remaining_budget - amount_per_execution;
    let is_active = strategy.is_active && new_remaining >= amount_per_execution;
    let next_execution = match strategy.interval_type.as_str() {
        "minutes" => chrono::Utc::now() + ChronoDuration::minutes(strategy.interval_value as i64),
        "hours" => chrono::Utc::now() + ChronoDuration::hours(strategy.interval_value as i64),
        "days" => chrono::Utc::now() + ChronoDuration::days(strategy.interval_value as i64),
        _ => chrono::Utc::now(),
    };

    let (Ok(remaining_dec), Ok(total_invested_dec), Ok(average_dec)) = (
        to_cassandra_decimal(&new_remaining),
        to_cassandra_decimal(&new_total_invested),
        to_cassandra_decimal(&new_average),
    ) else {
        return;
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
    let _ = context
        .cassandra
        .execute_void(
            update_q,
            (
                new_total_executions,
                new_successes,
                remaining_dec,
                total_invested_dec,
                average_dec,
                CqlTimestamp(next_execution.timestamp_millis()),
                CqlTimestamp(now),
                CqlTimestamp(now),
                is_active,
                Option::<String>::None,
                user_id,
                request.source_id,
            ),
            scylla::statement::Consistency::One,
        )
        .await;
}

async fn update_dca_after_failure(
    context: &WorkerContext,
    request: &TradeExecutionRequest,
    error: String,
) {
    let Some(user_id) = request.user_id else {
        return;
    };
    let query = "SELECT * FROM dca_strategies WHERE user_id = ? AND strategy_id = ?";
    let strategies: Vec<DCAStrategyRow> = context
        .cassandra
        .execute_typed(query, (user_id, request.source_id), scylla::statement::Consistency::One)
        .await
        .unwrap_or_default();
    let Some(strategy) = strategies.first() else {
        return;
    };
    let update_q = r#"
        UPDATE dca_strategies SET
            failed_executions = ?,
            last_error = ?,
            updated_at = ?
        WHERE user_id = ? AND strategy_id = ?
    "#;
    let _ = context
        .cassandra
        .execute_void(
            update_q,
            (
                strategy.failed_executions + 1,
                Some(error),
                CqlTimestamp(chrono::Utc::now().timestamp_millis()),
                user_id,
                request.source_id,
            ),
            scylla::statement::Consistency::One,
        )
        .await;
}

async fn mark_limit_order_executed(
    pg_pool: Option<&PgPool>,
    order_id: Uuid,
    price: Decimal,
    quantity: Decimal,
) {
    let Some(pg_pool) = pg_pool else {
        return;
    };
    let _ = sqlx::query(
        r#"
        UPDATE limit_orders
        SET status = 'executed',
            executed_at = NOW(),
            execution_price = $2,
            execution_quantity = $3,
            updated_at = NOW()
        WHERE order_id = $1
        "#,
    )
    .bind(order_id)
    .bind(price)
    .bind(quantity)
    .execute(pg_pool)
    .await;
}

async fn mark_limit_order_failed(pg_pool: Option<&PgPool>, order_id: Uuid, error: &str) {
    let Some(pg_pool) = pg_pool else {
        return;
    };
    let _ = sqlx::query(
        r#"
        UPDATE limit_orders
        SET status = 'failed',
            is_active = FALSE,
            error_message = $2,
            updated_at = NOW()
        WHERE order_id = $1
        "#,
    )
    .bind(order_id)
    .bind(error)
    .execute(pg_pool)
    .await;
}

/// Surface the execution outcome back on the webhook token.
///
/// The receiver returns 202 before the order is placed, so the HTTP response
/// cannot carry a fill or a rejection. TradingView shows the user nothing
/// either way. Without this write-back a webhook that queues fine but fails at
/// the exchange every time looks identical to one that works, which is the
/// worst possible failure mode for a fire-and-forget integration.
async fn record_webhook_token_error(pg_pool: Option<&PgPool>, token_id: Uuid, error: &str) {
    let Some(pg_pool) = pg_pool else {
        return;
    };
    let _ = sqlx::query(
        "UPDATE bot_webhook_tokens SET last_error = $2, updated_at = NOW() WHERE token_id = $1",
    )
    .bind(token_id)
    .bind(error)
    .execute(pg_pool)
    .await;
}

/// Clear a stale `last_error` once a fire succeeds, so the panel shows the
/// current state rather than the last thing that ever went wrong.
async fn clear_webhook_token_error(pg_pool: Option<&PgPool>, token_id: Uuid) {
    let Some(pg_pool) = pg_pool else {
        return;
    };
    let _ = sqlx::query(
        "UPDATE bot_webhook_tokens SET last_error = NULL, updated_at = NOW() WHERE token_id = $1 AND last_error IS NOT NULL",
    )
    .bind(token_id)
    .execute(pg_pool)
    .await;
}

/// Write a trigger-sourced execution outcome back onto the trigger row. Same
/// rationale as the webhook write-back: the trigger fired asynchronously, so
/// its `last_error` is the only place a user sees that the queued order failed
/// at the exchange.
async fn record_trigger_error(pg_pool: Option<&PgPool>, trigger_id: Uuid, error: &str) {
    let Some(pg_pool) = pg_pool else {
        return;
    };
    let _ = sqlx::query(
        "UPDATE market_triggers SET last_error = $2, updated_at = NOW() WHERE trigger_id = $1",
    )
    .bind(trigger_id)
    .bind(error)
    .execute(pg_pool)
    .await;
}

async fn clear_trigger_error(pg_pool: Option<&PgPool>, trigger_id: Uuid) {
    let Some(pg_pool) = pg_pool else {
        return;
    };
    let _ = sqlx::query(
        "UPDATE market_triggers SET last_error = NULL, updated_at = NOW() WHERE trigger_id = $1 AND last_error IS NOT NULL",
    )
    .bind(trigger_id)
    .execute(pg_pool)
    .await;
}

async fn update_copy_trading_after_success(
    context: &WorkerContext,
    request: &TradeExecutionRequest,
    execution: &OrderResponse,
    original_quantity: Decimal,
) {
    let Some(user_id) = request.user_id else {
        return;
    };
    let config_query = "SELECT * FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";
    let configs: Vec<CopyTradingConfigRow> = context
        .cassandra
        .execute_typed(
            config_query,
            (user_id, request.source_id),
            scylla::statement::Consistency::One,
        )
        .await
        .unwrap_or_default();
    let Some(config) = configs.first() else {
        return;
    };
    let now = chrono::Utc::now().timestamp_millis();
    let update_config = r#"
        UPDATE copy_trading_configs SET
            total_trades_copied = ?,
            successful_copies = ?,
            last_copied_at = ?,
            updated_at = ?
        WHERE user_id = ? AND config_id = ?
    "#;
    let _ = context
        .cassandra
        .execute_void(
            update_config,
            (
                config.total_trades_copied + 1,
                config.successful_copies + 1,
                CqlTimestamp(now),
                CqlTimestamp(now),
                user_id,
                request.source_id,
            ),
            scylla::statement::Consistency::One,
        )
        .await;

    let execution_id = Uuid::new_v4();
    let insert_exec = r#"
        INSERT INTO copy_trade_executions (
            config_id, execution_id, wallet_address,
            token_symbol, side, original_quantity, copied_quantity,
            original_price, executed_price, profit_loss, timestamp
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    let original_quantity = to_cassandra_decimal(&original_quantity);
    let copied_quantity = to_cassandra_decimal(&execution.filled_quantity);
    let executed_price = to_cassandra_decimal(&execution.price);
    let profit_loss = to_cassandra_decimal(&Decimal::ZERO);
    if let (Ok(original_quantity), Ok(copied_quantity), Ok(executed_price), Ok(profit_loss)) =
        (original_quantity, copied_quantity, executed_price, profit_loss)
    {
        let _ = context
            .cassandra
            .execute_void(
                insert_exec,
                (
                    request.source_id,
                    execution_id,
                    config.wallet_address.as_str(),
                    request.symbol.as_str(),
                    request.side.as_str(),
                    original_quantity,
                    copied_quantity,
                    executed_price.clone(),
                    executed_price,
                    profit_loss,
                    CqlTimestamp(now),
                ),
                scylla::statement::Consistency::One,
            )
            .await;
    }
}

async fn update_copy_trading_after_failure(context: &WorkerContext, request: &TradeExecutionRequest) {
    let Some(user_id) = request.user_id else {
        return;
    };
    let update_config = r#"
        UPDATE copy_trading_configs SET
            total_trades_copied = total_trades_copied + 1,
            failed_copies = failed_copies + 1,
            updated_at = ?
        WHERE user_id = ? AND config_id = ?
    "#;
    let _ = context
        .cassandra
        .execute_void(
            update_config,
            (
                CqlTimestamp(chrono::Utc::now().timestamp_millis()),
                user_id,
                request.source_id,
            ),
            scylla::statement::Consistency::One,
        )
        .await;
}

async fn update_sniper_after_success(context: &WorkerContext, request: &TradeExecutionRequest) {
    let Some(user_id) = request.user_id else {
        return;
    };
    let update_config = r#"
        UPDATE sniper_configs SET
            total_snipes = total_snipes + 1,
            successful_snipes = successful_snipes + 1,
            last_snipe_at = ?,
            updated_at = ?
        WHERE user_id = ? AND sniper_id = ?
    "#;
    let now = chrono::Utc::now().timestamp_millis();
    let _ = context
        .cassandra
        .execute_void(
            update_config,
            (CqlTimestamp(now), CqlTimestamp(now), user_id, request.source_id),
            scylla::statement::Consistency::One,
        )
        .await;
}

async fn update_sniper_after_failure(context: &WorkerContext, request: &TradeExecutionRequest) {
    let Some(user_id) = request.user_id else {
        return;
    };
    let update_config = r#"
        UPDATE sniper_configs SET
            total_snipes = total_snipes + 1,
            failed_snipes = failed_snipes + 1,
            updated_at = ?
        WHERE user_id = ? AND sniper_id = ?
    "#;
    let _ = context
        .cassandra
        .execute_void(
            update_config,
            (
                CqlTimestamp(chrono::Utc::now().timestamp_millis()),
                user_id,
                request.source_id,
            ),
            scylla::statement::Consistency::One,
        )
        .await;
}

async fn process_trade_queue(
    context: &WorkerContext,
    event_bus: Option<&EventBus>,
) -> anyhow::Result<bool> {
    let query = "SELECT * FROM trade_tasks WHERE status = 'PENDING' ALLOW FILTERING";
    let tasks: Vec<TradeTaskRow> = context.cassandra
        .execute_typed(query, (), scylla::statement::Consistency::One)
        .await
        .unwrap_or_default();

    if tasks.is_empty() {
        tracing::trace!("Trade executor idle - no queued trades");
        return Ok(false);
    }

    for task in tasks {
        // CqlTimestamp wrapper — every use of `now` below binds into a
        // Cassandra `Timestamp` column. The driver no longer auto-converts
        // i64 → Timestamp.
        let now = CqlTimestamp(chrono::Utc::now().timestamp_millis());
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
        let task_event_id = Uuid::new_v4();
        if let Some(event_bus) = event_bus {
            let payload = serde_json::json!({
                "task_id": task.task_id,
                "bot_id": task.bot_id,
                "symbol": task.symbol.clone(),
                "side": task.side.clone(),
                "source_type": task.source_type.clone(),
                "source_id": task.source_id,
            });
            if let Err(err) = event_bus
                .publish(
                    "order.requested",
                    task_event_id,
                    Some(task.user_id),
                    None,
                    None,
                    payload,
                )
                .await
            {
                tracing::warn!(
                    "failed to publish order requested event for task {}: {err:?}",
                    task.task_id
                );
            }
        }

        match execute_market_order(&context.cassandra, task.user_id, task.bot_id, side, quantity).await {
            Ok(execution) => {
                if let Some(event_bus) = event_bus {
                    let payload = serde_json::json!({
                        "task_id": task.task_id,
                        "bot_id": task.bot_id,
                        "symbol": task.symbol.clone(),
                        "side": task.side.clone(),
                        "order_id": execution.id,
                        "filled_quantity": execution.filled_quantity,
                        "price": execution.price,
                    });
                    if let Err(err) = event_bus
                        .publish(
                            "order.executed",
                            Uuid::new_v4(),
                            Some(task.user_id),
                            None,
                            Some(task_event_id),
                            payload,
                        )
                        .await
                    {
                        tracing::warn!(
                            "failed to publish order executed event for task {}: {err:?}",
                            task.task_id
                        );
                    }
                }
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
                if let Some(event_bus) = event_bus {
                    let payload = serde_json::json!({
                        "task_id": task.task_id,
                        "bot_id": task.bot_id,
                        "symbol": task.symbol.clone(),
                        "side": task.side.clone(),
                        "error": err.to_string(),
                    });
                    if let Err(publish_err) = event_bus
                        .publish(
                            "order.failed",
                            Uuid::new_v4(),
                            Some(task.user_id),
                            None,
                            Some(task_event_id),
                            payload,
                        )
                        .await
                    {
                        tracing::warn!(
                            "failed to publish order failed event for task {}: {publish_err:?}",
                            task.task_id
                        );
                    }
                }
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
    
    // Tasks were queued this cycle, so stay on the fast cadence.
    Ok(true)
}
