use anyhow::Result;
use sqlx::PgPool;
use uuid::Uuid;

pub struct AuditService {
    pg_pool: PgPool,
}

impl AuditService {
    pub fn new() -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
        let pg_pool = crate::database::create_pool_disabled(&database_url)
            .expect("Failed to initialize Postgres pool for AuditService");
        Self { pg_pool }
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
        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_audit_events (org_id, event_id, actor_id, action, resource, metadata, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                "#,
            )
            .bind(org_id)
            .bind(Uuid::new_v4())
            .bind(actor_id)
            .bind(action)
            .bind(resource)
            .bind(metadata)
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
            .bind(Uuid::new_v4())
            .bind(actor_id)
            .bind(action)
            .bind(resource)
            .bind(metadata)
            .execute(&self.pg_pool)
            .await?;
        }

        Ok(())
    }
}

pub struct OrderLifecycleService {
    pg_pool: PgPool,
}

impl OrderLifecycleService {
    pub fn new() -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
        let pg_pool = crate::database::create_pool_disabled(&database_url)
            .expect("Failed to initialize Postgres pool for OrderLifecycleService");
        Self { pg_pool }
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
        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_order_lifecycle_events (org_id, order_id, event_id, status, reason, metadata, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                "#,
            )
            .bind(org_id)
            .bind(order_id)
            .bind(Uuid::new_v4())
            .bind(status)
            .bind(reason)
            .bind(metadata)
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
            .bind(Uuid::new_v4())
            .bind(status)
            .bind(reason)
            .bind(metadata)
            .execute(&self.pg_pool)
            .await?;
        }

        Ok(())
    }
}
