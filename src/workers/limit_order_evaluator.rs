use std::sync::Arc;

use sqlx::{FromRow, PgPool};
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use crate::workers::WorkerContext;

#[derive(Debug, FromRow)]
struct PgLimitOrderRow {
    order_id: Uuid,
    user_id: Uuid,
    symbol: String,
}

/// Limit order evaluator worker
/// Monitors active limit orders and triggers execution when conditions are met
pub async fn run_limit_order_evaluator(context: Arc<WorkerContext>) {
    tracing::info!("Limit order evaluator worker started");

    let database_url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
    let pg_pool = match crate::database::create_pool(&database_url).await {
        Ok(pool) => pool,
        Err(err) => {
            tracing::error!("Failed to initialize Postgres pool for limit order evaluator: {err:?}");
            return;
        }
    };

    loop {
        match evaluate_limit_orders(&context, &pg_pool).await {
            Ok(_) => {
                tracing::debug!("Limit order evaluation cycle completed");
            }
            Err(e) => {
                tracing::error!("Error in limit order evaluation: {:?}", e);
            }
        }

        // Evaluate every 1 second for price triggers
        sleep(Duration::from_secs(1)).await;
    }
}

async fn evaluate_limit_orders(_context: &WorkerContext, pg_pool: &PgPool) -> anyhow::Result<()> {
    // Fetch all active limit orders from Postgres.
    let orders: Vec<PgLimitOrderRow> = sqlx::query_as(
        "SELECT order_id, user_id, symbol FROM limit_orders WHERE is_active = TRUE ORDER BY created_at DESC",
    )
    .fetch_all(pg_pool)
    .await?;

    tracing::debug!("Evaluating {} active limit orders", orders.len());

    for order in orders {
        // TODO: Implementation steps:
        // 1. Fetch current price from broker (Binance/Coinbase/Kraken)
        // 2. Check trigger conditions:
        //    - trigger_price: current_price >= trigger_price (buy) or <= trigger_price (sell)
        //    - trigger_percentage: price change % threshold
        //    - trigger_market_cap: market cap threshold via CoinGecko API
        // 3. If triggered:
        //    a. Execute trade via broker API
        //    b. Update order: status = "executed", executed_at = now, execution_price
        //    c. Set is_active = false
        // 4. Check expiration: if expires_at < now, mark as "expired"

        tracing::trace!(
            "Would evaluate order {} for user {} on {}",
            order.order_id,
            order.user_id,
            order.symbol
        );
    }

    Ok(())
}
