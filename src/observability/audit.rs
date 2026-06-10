use anyhow::Result;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use crate::event_bus::EventBus;

/// A live order accepted by the venue but not yet confirmed/recorded by us.
/// Surfaced to the reconciliation worker when it outlives its grace window.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PendingOrder {
    pub id: Uuid,
    pub user_id: Uuid,
    pub org_id: Option<Uuid>,
    pub bot_id: Uuid,
    pub broker_type: String,
    pub venue_symbol: String,
    pub venue_order_id: String,
    pub side: String,
    pub quantity: Decimal,
    pub attempts: i32,
}

pub struct AuditService {
    pg_pool: PgPool,
    event_bus: Option<EventBus>,
}

impl AuditService {
    pub fn new() -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
        let pg_pool = crate::database::create_pool_disabled(&database_url)
            .expect("Failed to initialize Postgres pool for AuditService");
        let event_bus = EventBus::from_env("epochalquant-bot.audit").ok();
        Self { pg_pool, event_bus }
    }

    pub async fn record_event(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        actor_id: Option<Uuid>,
        action: &str,
        resource: &str,
        metadata: serde_json::Value,
    ) -> Result<()> {
        let event_id = Uuid::new_v4();
        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_audit_events (org_id, event_id, actor_id, action, resource, metadata, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                "#,
            )
            .bind(org_id)
            .bind(event_id)
            .bind(actor_id)
            .bind(action)
            .bind(resource)
            .bind(&metadata)
            .execute(&self.pg_pool)
            .await?;
        } else {
            sqlx::query(
                r#"
                INSERT INTO audit_events (user_id, event_id, actor_id, action, resource, metadata, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                "#,
            )
            .bind(user_id)
            .bind(event_id)
            .bind(actor_id)
            .bind(action)
            .bind(resource)
            .bind(&metadata)
            .execute(&self.pg_pool)
            .await?;
        }

        if let Some(event_bus) = &self.event_bus {
            let payload = json!({
                "action": action,
                "resource": resource,
                "metadata": metadata,
            });
            if let Err(err) = event_bus
                .publish(
                    "audit.event_recorded",
                    event_id,
                    Some(user_id),
                    org_id,
                    None,
                    payload,
                )
                .await
            {
                tracing::warn!("failed to publish audit event {event_id}: {err:?}");
            }
        }

        Ok(())
    }
}

pub struct OrderLifecycleService {
    pg_pool: PgPool,
    event_bus: Option<EventBus>,
}

impl OrderLifecycleService {
    pub fn new() -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
        let pg_pool = crate::database::create_pool_disabled(&database_url)
            .expect("Failed to initialize Postgres pool for OrderLifecycleService");
        let event_bus = EventBus::from_env("epochalquant-bot.order-lifecycle").ok();
        Self { pg_pool, event_bus }
    }

    pub async fn record_event(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        order_id: &str,
        status: &str,
        reason: Option<&str>,
        metadata: serde_json::Value,
    ) -> Result<()> {
        let event_id = Uuid::new_v4();
        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_order_lifecycle_events (org_id, order_id, event_id, status, reason, metadata, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                "#,
            )
            .bind(org_id)
            .bind(order_id)
            .bind(event_id)
            .bind(status)
            .bind(reason)
            .bind(&metadata)
            .execute(&self.pg_pool)
            .await?;
        } else {
            sqlx::query(
                r#"
                INSERT INTO order_lifecycle_events (user_id, order_id, event_id, status, reason, metadata, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                "#,
            )
            .bind(user_id)
            .bind(order_id)
            .bind(event_id)
            .bind(status)
            .bind(reason)
            .bind(&metadata)
            .execute(&self.pg_pool)
            .await?;
        }

        if let Some(event_bus) = &self.event_bus {
            let payload = json!({
                "order_id": order_id,
                "status": status,
                "reason": reason,
                "metadata": metadata,
            });
            if let Err(err) = event_bus
                .publish(
                    "order.lifecycle_changed",
                    event_id,
                    Some(user_id),
                    org_id,
                    None,
                    payload,
                )
                .await
            {
                tracing::warn!("failed to publish order lifecycle event {event_id}: {err:?}");
            }
        }

        Ok(())
    }

    /// Record an in-flight order the instant the venue accepts it, before we
    /// poll/settle it. Returns the internal id used to resolve it. If this
    /// write fails we still proceed with the trade (the row is a safety net,
    /// not a gate) — the caller logs and continues.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_pending_order(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        bot_id: Uuid,
        broker_type: &str,
        venue_symbol: &str,
        venue_order_id: &str,
        side: &str,
        quantity: Decimal,
    ) -> Result<Uuid> {
        let id = Uuid::new_v4();
        sqlx::query(
            r#"
            INSERT INTO pending_orders
                (id, user_id, org_id, bot_id, broker_type, venue_symbol, venue_order_id, side, quantity, status, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'pending', NOW())
            "#,
        )
        .bind(id)
        .bind(user_id)
        .bind(org_id)
        .bind(bot_id)
        .bind(broker_type)
        .bind(venue_symbol)
        .bind(venue_order_id)
        .bind(side)
        .bind(quantity)
        .execute(&self.pg_pool)
        .await?;
        Ok(id)
    }

    /// Mark a pending order resolved once we've confirmed and recorded its
    /// outcome (`filled`, `rejected`, `canceled`, `abandoned`). Idempotent.
    pub async fn resolve_pending_order(&self, id: Uuid, status: &str) -> Result<()> {
        sqlx::query(
            "UPDATE pending_orders SET status = $1, resolved_at = NOW() WHERE id = $2 AND status = 'pending'",
        )
        .bind(status)
        .bind(id)
        .execute(&self.pg_pool)
        .await?;
        Ok(())
    }

    /// Pending orders older than `grace_secs` that the reconciliation worker
    /// should re-check against the venue. Bumps `attempts`/`last_checked_at` so
    /// the same row isn't hammered every tick and runaway rows can be capped.
    pub async fn claim_stale_pending_orders(
        &self,
        grace_secs: i64,
        limit: i64,
    ) -> Result<Vec<PendingOrder>> {
        let rows = sqlx::query_as::<_, PendingOrder>(
            r#"
            UPDATE pending_orders
            SET attempts = attempts + 1, last_checked_at = NOW()
            WHERE id IN (
                SELECT id FROM pending_orders
                WHERE status = 'pending'
                  AND created_at < NOW() - make_interval(secs => $1)
                ORDER BY created_at ASC
                LIMIT $2
            )
            RETURNING id, user_id, org_id, bot_id, broker_type, venue_symbol, venue_order_id, side, quantity, attempts
            "#,
        )
        .bind(grace_secs as f64)
        .bind(limit)
        .fetch_all(&self.pg_pool)
        .await?;
        Ok(rows)
    }
}
