//! Subscription-expiry worker: auto-downgrades users whose tier has lapsed.
//!
//! Crypto/operator-confirmed tiers carry a `users.tier_expires_at`. Stripe
//! autopay leaves it NULL (Stripe manages renewal), as does the free tier. This
//! worker periodically downgrades any user whose `tier_expires_at` is in the
//! past back to the free tier and logs a `subscription_events` row — making
//! crypto subscriptions self-enforcing without an on-chain verifier (the actual
//! recurring charge is still operator/externally confirmed for now).

use std::sync::Arc;

use redis::AsyncCommands;
use tokio::time::{sleep, Duration};

use crate::workers::WorkerContext;

/// How often to sweep for lapsed subscriptions. Expiry is a daily-scale event,
/// so a few minutes of granularity is ample.
const SWEEP_INTERVAL_SECS: u64 = 300;

pub async fn run_subscription_expiry(context: Arc<WorkerContext>) {
    let database_url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| {
            "postgres://postgres:postgres@localhost:5432/epochalquant".to_string()
        });
    // WorkerContext has no Postgres pool, so build our own (lazy — same pattern
    // as AuditService::new).
    let pool = match crate::database::create_pool_disabled(&database_url) {
        Ok(p) => p,
        Err(e) => {
            tracing::error!("subscription_expiry: failed to build Postgres pool: {e:?}");
            return;
        }
    };
    // Best-effort event bus for downgrade notifications. The notification
    // worker (Frontend) consumes `subscription.expired` from the shared stream.
    // If it can't be built we still downgrade — notifications are non-critical.
    let event_bus = match crate::event_bus::EventBus::from_env("subscription_expiry") {
        Ok(bus) => Some(bus),
        Err(e) => {
            tracing::warn!("subscription_expiry: event bus unavailable, downgrade notifications disabled: {e:?}");
            None
        }
    };
    tracing::info!("subscription expiry worker started");
    loop {
        if let Err(e) = sweep_expired(&pool, &context, event_bus.as_ref()).await {
            tracing::error!("subscription_expiry: sweep error: {e:?}");
        }
        sleep(Duration::from_secs(SWEEP_INTERVAL_SECS)).await;
    }
}

async fn sweep_expired(
    pool: &sqlx::PgPool,
    context: &WorkerContext,
    event_bus: Option<&crate::event_bus::EventBus>,
) -> anyhow::Result<()> {
    let expired: Vec<(uuid::Uuid, i32)> = sqlx::query_as(
        r#"
        SELECT id, tier FROM users
        WHERE tier > 0 AND tier_expires_at IS NOT NULL AND tier_expires_at <= NOW()
        "#,
    )
    .fetch_all(pool)
    .await?;
    if expired.is_empty() {
        return Ok(());
    }

    // Reuse the canonical free-tier billing profile so a downgrade lands a user
    // in exactly the same state as a fresh tier-0 account.
    let (billing_model, payment_mode, default_payment_method, allowed, fee_bps, enterprise) =
        crate::api::users::billing_profile_for_tier(0);

    for (user_id, from_tier) in expired {
        let res = sqlx::query(
            r#"
            UPDATE users
            SET tier = 0,
                billing_model = $1,
                payment_mode = $2,
                default_payment_method = $3,
                allowed_payment_methods = $4,
                performance_fee_bps = $5,
                enterprise_config = $6,
                tier_expires_at = NULL,
                updated_at = NOW()
            WHERE id = $7
            "#,
        )
        .bind(billing_model)
        .bind(payment_mode)
        .bind(default_payment_method)
        .bind(&allowed)
        .bind(fee_bps)
        .bind(&enterprise)
        .bind(user_id)
        .execute(pool)
        .await;

        match res {
            Ok(_) => {
                // Bust the cached tier so the next request sees the downgrade.
                if let Ok(mut conn) = context.valkey.get_conn().await {
                    let _: redis::RedisResult<()> =
                        conn.del(format!("auth:user_tier:{}", user_id)).await;
                }
                crate::api::users::record_subscription_event(
                    pool,
                    user_id,
                    Some(from_tier),
                    0,
                    "crypto_subscription_expired",
                    None,
                )
                .await;
                if let Some(bus) = event_bus {
                    if let Err(e) = bus
                        .publish(
                            "subscription.expired",
                            uuid::Uuid::new_v4(),
                            Some(user_id),
                            None,
                            None,
                            serde_json::json!({ "from_tier": from_tier, "to_tier": 0 }),
                        )
                        .await
                    {
                        tracing::warn!(user = %user_id, error = ?e, "subscription_expiry: failed to publish expiry event");
                    }
                }
                tracing::info!(user = %user_id, from_tier, "subscription expired -> downgraded to free tier");
            }
            Err(e) => {
                tracing::warn!(user = %user_id, error = ?e, "subscription_expiry: downgrade UPDATE failed");
            }
        }
    }
    Ok(())
}
