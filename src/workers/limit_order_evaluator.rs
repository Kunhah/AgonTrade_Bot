use std::sync::Arc;

use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use crate::event_bus::{EventBus, EventEnvelope};
use crate::workers::WorkerContext;

const LIMIT_ORDER_GROUP: &str = "epochalquant-limit-orders";
const LIMIT_ORDER_CONSUMER_ENV: &str = "LIMIT_ORDER_CONSUMER";

#[derive(Debug, FromRow)]
struct PgLimitOrderRow {
    order_id: Uuid,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: String,
    side: String,
    trigger_type: String,
    trigger_price: Option<Decimal>,
    quantity: Decimal,
}

/// Limit order evaluator worker.
/// Reacts to market events and only evaluates active orders for the event symbol.
pub async fn run_limit_order_evaluator(context: Arc<WorkerContext>) {
    tracing::info!("Limit order evaluator worker started");

    let database_url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
    // Shared, lazily-connected pool rather than a private one — see
    // `database::shared_pool`. A per-worker pool pins `min_connections` idle
    // backends open for the process's lifetime.
    let pg_pool = match crate::database::shared_pool(&database_url) {
        Ok(pool) => pool,
        Err(err) => {
            tracing::error!("Failed to initialize Postgres pool for limit order evaluator: {err:?}");
            return;
        }
    };
    let event_bus = EventBus::from_env("epochalquant-bot.limit-order-evaluator").ok();
    let db_polling_fallback = std::env::var("LIMIT_ORDER_DB_POLLING_FALLBACK")
        .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    if let Some(event_bus) = event_bus.as_ref() {
        if let Err(err) = event_bus.ensure_group(LIMIT_ORDER_GROUP).await {
            tracing::warn!("limit order stream group setup failed: {err:?}");
        }
    }

    loop {
        if let Some(event_bus) = event_bus.as_ref() {
            let consumer = limit_order_consumer_name();
            match event_bus
                .read_group(LIMIT_ORDER_GROUP, &consumer, 50, 5_000)
                .await
            {
                Ok(events) => {
                    for event in events {
                        let stream_id = event.stream_id.clone();
                        match process_market_event(&context, &pg_pool, event_bus, event.envelope).await {
                            Ok(()) => {
                                if let Err(err) = event_bus.ack(LIMIT_ORDER_GROUP, &stream_id).await
                                {
                                    tracing::warn!(
                                        "failed to ack limit order stream entry {}: {err:?}",
                                        stream_id
                                    );
                                }
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "limit order stream entry {} failed: {err:?}",
                                    stream_id
                                );
                            }
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!("limit order stream read failed: {err:?}");
                    sleep(Duration::from_secs(2)).await;
                }
            }
        }

        if db_polling_fallback || event_bus.is_none() {
            match evaluate_all_limit_orders(&pg_pool).await {
                Ok(_) => tracing::debug!("Limit order DB fallback cycle completed"),
                Err(err) => tracing::error!("Error in limit order DB fallback: {err:?}"),
            }
            sleep(Duration::from_secs(1)).await;
        }
    }
}

fn limit_order_consumer_name() -> String {
    std::env::var(LIMIT_ORDER_CONSUMER_ENV).unwrap_or_else(|_| {
        format!(
            "limit-orders-{}",
            std::env::var("HOSTNAME").unwrap_or_else(|_| std::process::id().to_string())
        )
    })
}

async fn process_market_event(
    context: &Arc<WorkerContext>,
    pg_pool: &PgPool,
    event_bus: &EventBus,
    envelope: EventEnvelope,
) -> anyhow::Result<()> {
    if envelope.event_type != "market.kline_closed" {
        return Ok(());
    }
    let symbol = envelope
        .payload
        .get("symbol")
        .and_then(|value| value.as_str())
        .ok_or_else(|| anyhow::anyhow!("market event missing symbol"))?;
    let price = envelope
        .payload
        .get("kline")
        .and_then(|kline| kline.get("close"))
        .and_then(parse_decimal_value)
        .ok_or_else(|| anyhow::anyhow!("market event missing close price"))?;
    evaluate_limit_orders_for_symbol(context, pg_pool, event_bus, symbol, price).await
}

async fn evaluate_all_limit_orders(pg_pool: &PgPool) -> anyhow::Result<()> {
    expire_due_limit_orders(pg_pool, None).await?;
    let rows: Vec<(String, Decimal)> = sqlx::query_as(
        r#"
        SELECT symbol, COALESCE(trigger_price, 0) AS price
        FROM limit_orders
        WHERE is_active = TRUE
        GROUP BY symbol, trigger_price
        "#,
    )
    .fetch_all(pg_pool)
    .await?;
    tracing::debug!("DB fallback observed {} active limit order buckets", rows.len());
    Ok(())
}

async fn evaluate_limit_orders_for_symbol(
    context: &Arc<WorkerContext>,
    pg_pool: &PgPool,
    event_bus: &EventBus,
    symbol: &str,
    current_price: Decimal,
) -> anyhow::Result<()> {
    expire_due_limit_orders(pg_pool, Some(symbol)).await?;
    let orders: Vec<PgLimitOrderRow> = sqlx::query_as(
        r#"
        SELECT order_id, user_id, bot_id, symbol, side, trigger_type, trigger_price, quantity
        FROM limit_orders
        WHERE is_active = TRUE
          AND lower(symbol) = lower($1)
          AND (expires_at IS NULL OR expires_at > NOW())
        ORDER BY created_at ASC
        "#,
    )
    .bind(symbol)
    .fetch_all(pg_pool)
    .await?;

    for order in orders {
        if !limit_order_triggered(&order, current_price) {
            continue;
        }
        let result = sqlx::query(
            r#"
            UPDATE limit_orders
            SET status = 'triggered',
                is_active = FALSE,
                triggered_at = NOW(),
                updated_at = NOW()
            WHERE order_id = $1 AND is_active = TRUE
            "#,
        )
        .bind(order.order_id)
        .execute(pg_pool)
        .await?;
        if result.rows_affected() == 0 {
            continue;
        }
        // Defensive multi-replica gate: the market-event stream already
        // dedups via a consumer group, but gate the execution-request publish
        // on the per-bot lease too so a future code path can't double-fire.
        if !context.should_execute(order.bot_id).await {
            continue;
        }
        publish_limit_order_triggered(event_bus, &order, current_price).await;
        publish_trade_execution_requested(event_bus, &order).await;
    }

    Ok(())
}

async fn expire_due_limit_orders(pg_pool: &PgPool, symbol: Option<&str>) -> anyhow::Result<()> {
    match symbol {
        Some(symbol) => {
            sqlx::query(
                r#"
                UPDATE limit_orders
                SET status = 'expired', is_active = FALSE, updated_at = NOW()
                WHERE is_active = TRUE AND lower(symbol) = lower($1) AND expires_at <= NOW()
                "#,
            )
            .bind(symbol)
            .execute(pg_pool)
            .await?;
        }
        None => {
            sqlx::query(
                r#"
                UPDATE limit_orders
                SET status = 'expired', is_active = FALSE, updated_at = NOW()
                WHERE is_active = TRUE AND expires_at <= NOW()
                "#,
            )
            .execute(pg_pool)
            .await?;
        }
    }
    Ok(())
}

fn limit_order_triggered(order: &PgLimitOrderRow, current_price: Decimal) -> bool {
    if order.trigger_type != "price" && order.trigger_type != "limit" {
        return false;
    }
    let Some(trigger_price) = order.trigger_price else {
        return false;
    };
    match order.side.to_lowercase().as_str() {
        "sell" => current_price <= trigger_price,
        _ => current_price >= trigger_price,
    }
}

async fn publish_limit_order_triggered(
    event_bus: &EventBus,
    order: &PgLimitOrderRow,
    current_price: Decimal,
) {
    let payload = serde_json::json!({
        "order_id": order.order_id,
        "bot_id": order.bot_id,
        "symbol": order.symbol,
        "side": order.side,
        "trigger_price": order.trigger_price,
        "market_price": current_price,
    });
    if let Err(err) = event_bus
        .publish(
            "limit_order.triggered",
            Uuid::new_v4(),
            Some(order.user_id),
            None,
            None,
            payload,
        )
        .await
    {
        tracing::warn!("failed to publish limit order triggered event: {err:?}");
    }
}

async fn publish_trade_execution_requested(event_bus: &EventBus, order: &PgLimitOrderRow) {
    let payload = serde_json::json!({
        "user_id": order.user_id,
        "bot_id": order.bot_id,
        "source_type": "limit_order",
        "source_id": order.order_id,
        "symbol": order.symbol,
        "side": order.side,
        "quantity": order.quantity.to_string(),
    });
    if let Err(err) = event_bus
        .publish(
            "trade.execution_requested",
            Uuid::new_v4(),
            Some(order.user_id),
            None,
            None,
            payload,
        )
        .await
    {
        tracing::warn!(
            "failed to publish trade execution request for limit order {}: {err:?}",
            order.order_id
        );
    }
}

fn parse_decimal_value(value: &Value) -> Option<Decimal> {
    if let Some(text) = value.as_str() {
        return text.parse().ok();
    }
    value.as_f64().and_then(Decimal::from_f64)
}
