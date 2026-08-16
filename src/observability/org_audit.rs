//! Org audit event writer — single choke point for `org_audit_events`.
//!
//! Every org-scoped audit write goes through [`record`], which:
//!   1. inserts the row (with a per-org tamper-evidence hash chain when
//!      `ORG_AUDIT_HASH_CHAIN` is enabled: `row_hash = sha256(prev_hash ||
//!      canonical(row))`, serialized per org with an advisory lock), and
//!   2. publishes an `audit.event_recorded` envelope to the event bus, which
//!      the webhook dispatcher fans out to the org's subscribed webhooks with
//!      an HMAC signature — the SIEM stream.
//!
//! [`verify_chain`] recomputes the whole chain for one org and reports the
//! first break, so tamper-evidence is *provable* to the customer, not just
//! claimed.

use std::sync::OnceLock;

use chrono::{DateTime, SubsecRound, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::event_bus::EventBus;

pub fn hash_chain_enabled() -> bool {
    std::env::var("ORG_AUDIT_HASH_CHAIN")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

fn event_bus() -> Option<&'static EventBus> {
    static BUS: OnceLock<Option<EventBus>> = OnceLock::new();
    BUS.get_or_init(|| EventBus::from_env("epochalquant-bot.org-audit").ok())
        .as_ref()
}

/// Canonical digest input. Every field that makes the row meaningful is
/// hashed; `created_at` is pinned by the writer (microsecond-truncated to
/// match what Postgres stores) so verification recomputes byte-identical
/// digests.
fn compute_row_hash(
    prev_hash: Option<&str>,
    org_id: Uuid,
    event_id: Uuid,
    actor_id: Option<Uuid>,
    action: &str,
    resource: &str,
    metadata: &serde_json::Value,
    created_at: DateTime<Utc>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.unwrap_or("genesis").as_bytes());
    hasher.update(org_id.as_bytes());
    hasher.update(event_id.as_bytes());
    hasher.update(
        actor_id
            .map(|a| a.to_string())
            .unwrap_or_default()
            .as_bytes(),
    );
    hasher.update(action.as_bytes());
    hasher.update(resource.as_bytes());
    hasher.update(serde_json::to_string(metadata).unwrap_or_default().as_bytes());
    hasher.update(created_at.timestamp_micros().to_be_bytes());
    format!("{:x}", hasher.finalize())
}

/// Insert one org audit event (chained when enabled) and publish it to the
/// event bus for webhook/SIEM delivery. Returns the event id.
pub async fn record(
    pg: &PgPool,
    org_id: Uuid,
    actor_id: Option<Uuid>,
    action: &str,
    resource: &str,
    metadata: serde_json::Value,
) -> Result<Uuid, sqlx::Error> {
    let event_id = Uuid::new_v4();

    if hash_chain_enabled() {
        // Serialize chain appends per org: the advisory lock key is the low
        // 64 bits of the org UUID, scoped to this transaction.
        let mut tx = pg.begin().await?;
        let lock_key = i64::from_be_bytes(org_id.as_bytes()[8..16].try_into().unwrap_or([0; 8]));
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(lock_key)
            .execute(&mut *tx)
            .await?;
        let prev_hash: Option<String> = sqlx::query_scalar(
            "SELECT row_hash FROM org_audit_events WHERE org_id = $1 ORDER BY chain_seq DESC LIMIT 1",
        )
        .bind(org_id)
        .fetch_optional(&mut *tx)
        .await?
        .flatten();
        let created_at = Utc::now().trunc_subsecs(6);
        let row_hash = compute_row_hash(
            prev_hash.as_deref(),
            org_id,
            event_id,
            actor_id,
            action,
            resource,
            &metadata,
            created_at,
        );
        sqlx::query(
            r#"
            INSERT INTO org_audit_events (org_id, event_id, actor_id, action, resource, metadata, created_at, prev_hash, row_hash)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            "#,
        )
        .bind(org_id)
        .bind(event_id)
        .bind(actor_id)
        .bind(action)
        .bind(resource)
        .bind(&metadata)
        .bind(created_at)
        .bind(&prev_hash)
        .bind(&row_hash)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    } else {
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
        .execute(pg)
        .await?;
    }

    // SIEM stream: the webhook dispatcher fans this envelope out to the
    // org's webhooks subscribed to `audit.event_recorded`, signed with the
    // per-webhook secret. Best-effort — the audit row is already durable.
    if let Some(bus) = event_bus() {
        let payload = serde_json::json!({
            "action": action,
            "resource": resource,
            "actor_id": actor_id,
            "metadata": metadata,
        });
        if let Err(err) = bus
            .publish(
                "audit.event_recorded",
                event_id,
                actor_id,
                Some(org_id),
                None,
                payload,
            )
            .await
        {
            tracing::warn!(org = %org_id, error = ?err, "org_audit: event bus publish failed");
        }
    }

    Ok(event_id)
}

// ─────────────────────────── verification ───────────────────────────

#[derive(Debug, Serialize)]
pub struct ChainVerification {
    /// Whether the deployment currently writes chained rows.
    pub chaining_enabled: bool,
    pub total_rows: i64,
    /// Rows carrying hashes (rows written before the chain was enabled have
    /// NULL hashes and are reported, not treated as breaks).
    pub chained_rows: i64,
    pub valid: bool,
    /// chain_seq of the first row whose recomputed hash mismatches, if any.
    pub first_break_seq: Option<i64>,
    /// The chain head — publish/archive this externally to anchor the chain.
    pub head_hash: Option<String>,
}

#[derive(sqlx::FromRow)]
struct ChainRow {
    chain_seq: i64,
    event_id: Uuid,
    actor_id: Option<Uuid>,
    action: String,
    resource: String,
    metadata: serde_json::Value,
    created_at: DateTime<Utc>,
    prev_hash: Option<String>,
    row_hash: Option<String>,
}

/// Recompute one org's whole chain in order and report the first break.
pub async fn verify_chain(pg: &PgPool, org_id: Uuid) -> Result<ChainVerification, sqlx::Error> {
    let rows: Vec<ChainRow> = sqlx::query_as(
        r#"
        SELECT chain_seq, event_id, actor_id, action, resource, metadata, created_at, prev_hash, row_hash
        FROM org_audit_events
        WHERE org_id = $1
        ORDER BY chain_seq ASC
        "#,
    )
    .bind(org_id)
    .fetch_all(pg)
    .await?;

    let total_rows = rows.len() as i64;
    let mut chained_rows = 0i64;
    let mut expected_prev: Option<String> = None;
    let mut first_break_seq: Option<i64> = None;
    let mut head_hash: Option<String> = None;

    for row in &rows {
        let Some(stored_hash) = row.row_hash.as_deref() else {
            // Pre-chain row: fine, but it resets the linkage expectation —
            // the chain (re)starts at the next hashed row.
            expected_prev = None;
            continue;
        };
        chained_rows += 1;
        // Linkage: this row's prev_hash must equal the previous chained
        // row's row_hash (when we have seen one).
        if let Some(expected) = expected_prev.as_deref() {
            if row.prev_hash.as_deref() != Some(expected) && first_break_seq.is_none() {
                first_break_seq = Some(row.chain_seq);
            }
        }
        // Integrity: the stored hash must match a recomputation over the
        // stored fields.
        let recomputed = compute_row_hash(
            row.prev_hash.as_deref(),
            org_id,
            row.event_id,
            row.actor_id,
            &row.action,
            &row.resource,
            &row.metadata,
            row.created_at,
        );
        if recomputed != stored_hash && first_break_seq.is_none() {
            first_break_seq = Some(row.chain_seq);
        }
        expected_prev = Some(stored_hash.to_string());
        head_hash = Some(stored_hash.to_string());
    }

    Ok(ChainVerification {
        chaining_enabled: hash_chain_enabled(),
        total_rows,
        chained_rows,
        valid: first_break_seq.is_none(),
        first_break_seq,
        head_hash,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_hash_changes_with_any_field() {
        let org = Uuid::new_v4();
        let event = Uuid::new_v4();
        let at = Utc::now().trunc_subsecs(6);
        let meta = serde_json::json!({"k": "v"});
        let base = compute_row_hash(None, org, event, None, "a", "r", &meta, at);
        assert_ne!(
            base,
            compute_row_hash(Some("x"), org, event, None, "a", "r", &meta, at)
        );
        assert_ne!(
            base,
            compute_row_hash(None, org, event, None, "b", "r", &meta, at)
        );
        assert_ne!(
            base,
            compute_row_hash(
                None,
                org,
                event,
                None,
                "a",
                "r",
                &serde_json::json!({"k": "w"}),
                at
            )
        );
    }

    #[test]
    fn row_hash_is_deterministic() {
        let org = Uuid::new_v4();
        let event = Uuid::new_v4();
        let at = Utc::now().trunc_subsecs(6);
        let meta = serde_json::json!({"k": "v"});
        assert_eq!(
            compute_row_hash(Some("p"), org, event, None, "a", "r", &meta, at),
            compute_row_hash(Some("p"), org, event, None, "a", "r", &meta, at)
        );
    }
}
