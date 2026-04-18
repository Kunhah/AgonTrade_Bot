use anyhow::Result;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use crate::event_bus::EventBus;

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
}
