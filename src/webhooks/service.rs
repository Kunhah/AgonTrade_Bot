use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::Value;
use sqlx::PgPool;
use sqlx::types::Json as SqlxJson;
use uuid::Uuid;

use crate::security::crypto::{decrypt_api_key, encrypt_api_key};
use crate::webhooks::model::{Webhook, WebhookDelivery};
use crate::webhooks::signing::retry_after_for_attempt;

#[derive(Clone)]
pub struct WebhookService {
    pool: PgPool,
    master_key: String,
}

impl WebhookService {
    pub fn new(pool: PgPool) -> Result<Self> {
        let master_key = std::env::var("MASTER_ENCRYPTION_KEY").or_else(|_| {
            std::env::var("ENCRYPTION_KEY").map_err(|_| {
                anyhow!("MASTER_ENCRYPTION_KEY (or ENCRYPTION_KEY) must be set for webhooks")
            })
        })?;
        Ok(Self { pool, master_key })
    }

    pub fn with_master_key(pool: PgPool, master_key: String) -> Self {
        Self { pool, master_key }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn decrypt_secret(&self, encrypted: &str) -> Result<String> {
        decrypt_api_key(encrypted, &self.master_key)
            .context("failed to decrypt webhook signing secret")
    }

    pub fn encrypt_secret(&self, plaintext: &str) -> Result<String> {
        encrypt_api_key(plaintext, &self.master_key)
            .context("failed to encrypt webhook signing secret")
    }

    /// Create a new webhook subscription. Returns the persisted row plus
    /// the freshly-generated plaintext signing secret. The plaintext is
    /// returned exactly once — the API surfaces it in the create
    /// response and never again. `rotate_secret` is the only way to get
    /// a new plaintext value.
    pub async fn create(
        &self,
        org_id: Uuid,
        name: String,
        url: String,
        event_types: Vec<String>,
        max_attempts: i32,
        created_by: Option<Uuid>,
    ) -> Result<(Webhook, String)> {
        let secret = generate_signing_secret();
        let encrypted = self.encrypt_secret(&secret)?;
        let row = sqlx::query_as::<_, Webhook>(
            r#"
            INSERT INTO org_webhooks (
                org_id, name, url, signing_secret_encrypted,
                event_types, max_attempts, created_by
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(name)
        .bind(url)
        .bind(encrypted)
        .bind(event_types)
        .bind(max_attempts)
        .bind(created_by)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert org_webhooks row")?;
        Ok((row, secret))
    }

    pub async fn list(&self, org_id: Uuid) -> Result<Vec<Webhook>> {
        let rows = sqlx::query_as::<_, Webhook>(
            "SELECT * FROM org_webhooks WHERE org_id = $1 ORDER BY created_at DESC",
        )
        .bind(org_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to list webhooks")?;
        Ok(rows)
    }

    pub async fn get(&self, org_id: Uuid, webhook_id: Uuid) -> Result<Option<Webhook>> {
        let row = sqlx::query_as::<_, Webhook>(
            "SELECT * FROM org_webhooks WHERE org_id = $1 AND webhook_id = $2",
        )
        .bind(org_id)
        .bind(webhook_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to fetch webhook")?;
        Ok(row)
    }

    pub async fn update(
        &self,
        org_id: Uuid,
        webhook_id: Uuid,
        name: Option<String>,
        url: Option<String>,
        event_types: Option<Vec<String>>,
        is_active: Option<bool>,
        max_attempts: Option<i32>,
    ) -> Result<Option<Webhook>> {
        let row = sqlx::query_as::<_, Webhook>(
            r#"
            UPDATE org_webhooks SET
                name = COALESCE($3, name),
                url = COALESCE($4, url),
                event_types = COALESCE($5, event_types),
                is_active = COALESCE($6, is_active),
                max_attempts = COALESCE($7, max_attempts),
                updated_at = NOW()
            WHERE org_id = $1 AND webhook_id = $2
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(webhook_id)
        .bind(name)
        .bind(url)
        .bind(event_types)
        .bind(is_active)
        .bind(max_attempts)
        .fetch_optional(&self.pool)
        .await
        .context("failed to update webhook")?;
        Ok(row)
    }

    pub async fn delete(&self, org_id: Uuid, webhook_id: Uuid) -> Result<bool> {
        let res = sqlx::query(
            "DELETE FROM org_webhooks WHERE org_id = $1 AND webhook_id = $2",
        )
        .bind(org_id)
        .bind(webhook_id)
        .execute(&self.pool)
        .await
        .context("failed to delete webhook")?;
        Ok(res.rows_affected() > 0)
    }

    /// Generate a new signing secret, encrypt it, and persist. Returns
    /// the new plaintext for one-time display.
    pub async fn rotate_secret(&self, org_id: Uuid, webhook_id: Uuid) -> Result<Option<String>> {
        let secret = generate_signing_secret();
        let encrypted = self.encrypt_secret(&secret)?;
        let res = sqlx::query(
            r#"
            UPDATE org_webhooks SET
                signing_secret_encrypted = $3,
                updated_at = NOW()
            WHERE org_id = $1 AND webhook_id = $2
            "#,
        )
        .bind(org_id)
        .bind(webhook_id)
        .bind(encrypted)
        .execute(&self.pool)
        .await
        .context("failed to rotate webhook secret")?;
        Ok(if res.rows_affected() > 0 { Some(secret) } else { None })
    }

    /// Enqueue a delivery row. Idempotent on `(webhook_id, event_id)` —
    /// duplicate enqueues for the same event are silently swallowed.
    /// Returns the new row id, or None if a row already existed.
    pub async fn enqueue_delivery(
        &self,
        webhook_id: Uuid,
        org_id: Uuid,
        event_id: Uuid,
        event_type: &str,
        payload: &Value,
    ) -> Result<Option<Uuid>> {
        let row: Option<(Uuid,)> = sqlx::query_as(
            r#"
            INSERT INTO webhook_deliveries (
                webhook_id, org_id, event_id, event_type, payload
            )
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (webhook_id, event_id) DO NOTHING
            RETURNING delivery_id
            "#,
        )
        .bind(webhook_id)
        .bind(org_id)
        .bind(event_id)
        .bind(event_type)
        .bind(SqlxJson(payload.clone()))
        .fetch_optional(&self.pool)
        .await
        .context("failed to enqueue webhook delivery")?;
        Ok(row.map(|(id,)| id))
    }

    /// Find webhooks for `(org_id, event_type)` that should receive this
    /// event. Empty `event_types` on a row means "subscribe to all".
    pub async fn matching_webhooks(
        &self,
        org_id: Uuid,
        event_type: &str,
    ) -> Result<Vec<Webhook>> {
        let rows = sqlx::query_as::<_, Webhook>(
            r#"
            SELECT * FROM org_webhooks
            WHERE org_id = $1
              AND is_active = TRUE
              AND (cardinality(event_types) = 0 OR $2 = ANY(event_types))
            "#,
        )
        .bind(org_id)
        .bind(event_type)
        .fetch_all(&self.pool)
        .await
        .context("failed to find matching webhooks")?;
        Ok(rows)
    }

    /// Claim the next batch of due deliveries by transitioning them
    /// from `queued|failed` to `in_flight` atomically. The `FOR UPDATE
    /// SKIP LOCKED` clause means concurrent dispatchers safely grab
    /// disjoint batches without coordination.
    pub async fn claim_due(&self, limit: i64) -> Result<Vec<WebhookDelivery>> {
        let rows = sqlx::query_as::<_, WebhookDelivery>(
            r#"
            WITH due AS (
                SELECT delivery_id FROM webhook_deliveries
                WHERE status IN ('queued', 'failed') AND next_attempt_at <= NOW()
                ORDER BY next_attempt_at
                FOR UPDATE SKIP LOCKED
                LIMIT $1
            )
            UPDATE webhook_deliveries SET
                status = 'in_flight',
                updated_at = NOW()
            FROM due
            WHERE webhook_deliveries.delivery_id = due.delivery_id
            RETURNING webhook_deliveries.*
            "#,
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context("failed to claim due webhook deliveries")?;
        Ok(rows)
    }

    pub async fn mark_success(
        &self,
        delivery_id: Uuid,
        http_status: i32,
        response_body: Option<&str>,
        duration_ms: i32,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let webhook_id: (Uuid,) = sqlx::query_as(
            r#"
            UPDATE webhook_deliveries SET
                status = 'succeeded',
                attempt_count = attempt_count + 1,
                last_http_status = $2,
                last_response_body = $3,
                duration_ms = $4,
                completed_at = NOW(),
                updated_at = NOW()
            WHERE delivery_id = $1
            RETURNING webhook_id
            "#,
        )
        .bind(delivery_id)
        .bind(http_status)
        .bind(response_body)
        .bind(duration_ms)
        .fetch_one(&mut *tx)
        .await
        .context("failed to mark webhook delivery succeeded")?;
        sqlx::query(
            r#"
            UPDATE org_webhooks SET
                last_success_at = NOW(),
                consecutive_failures = 0,
                updated_at = NOW()
            WHERE webhook_id = $1
            "#,
        )
        .bind(webhook_id.0)
        .execute(&mut *tx)
        .await
        .context("failed to update org_webhooks last_success_at")?;
        tx.commit().await?;
        Ok(())
    }

    /// Bump attempt_count, schedule next retry, and possibly transition
    /// to `dead` if `attempt_count >= max_attempts`. Returns the new
    /// status string so the dispatcher can log it.
    pub async fn mark_failure(
        &self,
        delivery: &WebhookDelivery,
        max_attempts: i32,
        http_status: Option<i32>,
        response_body: Option<&str>,
        error: &str,
        duration_ms: i32,
    ) -> Result<&'static str> {
        let next_attempt_count = delivery.attempt_count + 1;
        let is_dead = next_attempt_count >= max_attempts;
        let backoff = retry_after_for_attempt(delivery.attempt_count);
        let next_at: DateTime<Utc> = Utc::now()
            + ChronoDuration::from_std(backoff)
                .unwrap_or_else(|_| ChronoDuration::seconds(86_400));
        let status_str: &'static str = if is_dead { "dead" } else { "failed" };
        let completed = if is_dead { Some(Utc::now()) } else { None };

        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            UPDATE webhook_deliveries SET
                status = $2,
                attempt_count = $3,
                next_attempt_at = $4,
                last_http_status = $5,
                last_response_body = $6,
                last_error = $7,
                duration_ms = $8,
                completed_at = $9,
                updated_at = NOW()
            WHERE delivery_id = $1
            "#,
        )
        .bind(delivery.delivery_id)
        .bind(status_str)
        .bind(next_attempt_count)
        .bind(next_at)
        .bind(http_status)
        .bind(response_body)
        .bind(error)
        .bind(duration_ms)
        .bind(completed)
        .execute(&mut *tx)
        .await
        .context("failed to mark webhook delivery failure")?;

        sqlx::query(
            r#"
            UPDATE org_webhooks SET
                last_failure_at = NOW(),
                consecutive_failures = consecutive_failures + 1,
                updated_at = NOW()
            WHERE webhook_id = $1
            "#,
        )
        .bind(delivery.webhook_id)
        .execute(&mut *tx)
        .await
        .context("failed to update org_webhooks last_failure_at")?;

        tx.commit().await?;
        Ok(status_str)
    }

    pub async fn list_deliveries(
        &self,
        org_id: Uuid,
        webhook_id: Uuid,
        limit: i64,
    ) -> Result<Vec<WebhookDelivery>> {
        let rows = sqlx::query_as::<_, WebhookDelivery>(
            r#"
            SELECT * FROM webhook_deliveries
            WHERE org_id = $1 AND webhook_id = $2
            ORDER BY created_at DESC
            LIMIT $3
            "#,
        )
        .bind(org_id)
        .bind(webhook_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context("failed to list webhook deliveries")?;
        Ok(rows)
    }

    /// Manually reset a `failed` or `dead` delivery so the dispatcher
    /// picks it up on the next poll. No-op for terminal `succeeded`.
    pub async fn requeue_delivery(
        &self,
        org_id: Uuid,
        delivery_id: Uuid,
    ) -> Result<bool> {
        let res = sqlx::query(
            r#"
            UPDATE webhook_deliveries SET
                status = 'queued',
                next_attempt_at = NOW(),
                completed_at = NULL,
                updated_at = NOW()
            WHERE org_id = $1 AND delivery_id = $2 AND status IN ('failed', 'dead')
            "#,
        )
        .bind(org_id)
        .bind(delivery_id)
        .execute(&self.pool)
        .await
        .context("failed to requeue webhook delivery")?;
        Ok(res.rows_affected() > 0)
    }
}

/// 32 random bytes encoded as `whsec_<64 hex chars>`.
fn generate_signing_secret() -> String {
    let bytes: [u8; 32] = rand::random();
    format!("whsec_{}", hex::encode(bytes))
}
