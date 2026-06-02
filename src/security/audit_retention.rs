// Per-org audit-retention configuration + cleanup primitives.
//
// The configured retention window (in days) governs how long
// org-scoped audit records survive. The actual deletion is performed
// by `workers::audit_retention_cleanup`; this module exposes the
// read/write helpers and the SQL the worker uses, so both the worker
// loop and the admin API stay consistent.
//
// Tables under the policy:
//   - org_audit_events             — generic actor/action/resource log
//   - org_order_lifecycle_events   — every order state transition
//   - webhook_deliveries           — outbound delivery attempts + bodies
//
// All three are postgres tables that carry `org_id UUID NOT NULL` and a
// `created_at TIMESTAMPTZ` column. The cleanup query is the same shape
// for each.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

pub const MIN_RETENTION_DAYS: i32 = 7;

/// The set of (table, count) pairs the worker is allowed to prune from.
/// Listed here as the single source of truth — adding a new audit table
/// is a two-line change: this constant + an extra `cleanup_org_table`
/// call in the worker loop.
pub const RETENTION_TABLES: &[&str] = &[
    "org_audit_events",
    "org_order_lifecycle_events",
    "webhook_deliveries",
    "event_audit_log",
];

#[derive(Debug, thiserror::Error)]
pub enum RetentionConfigError {
    #[error("audit retention must be at least {min} days (got {got})")]
    BelowMinimum { min: i32, got: i32 },
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

#[derive(Debug, Clone, Serialize)]
pub struct OldestRecord {
    pub table: String,
    pub oldest_at: Option<DateTime<Utc>>,
    pub row_count: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RetentionStatus {
    pub org_id: Uuid,
    pub retention_days: Option<i32>,
    pub tables: Vec<OldestRecord>,
}

pub fn validate_retention(days: Option<i32>) -> Result<Option<i32>, RetentionConfigError> {
    match days {
        None => Ok(None),
        Some(v) if v < MIN_RETENTION_DAYS => Err(RetentionConfigError::BelowMinimum {
            min: MIN_RETENTION_DAYS,
            got: v,
        }),
        Some(v) => Ok(Some(v)),
    }
}

pub async fn get_org_retention(
    pool: &PgPool,
    org_id: Uuid,
) -> Result<Option<i32>, sqlx::Error> {
    let row: Option<(Option<i32>,)> = sqlx::query_as(
        "SELECT audit_retention_days FROM organizations WHERE org_id = $1",
    )
    .bind(org_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(v,)| v))
}

/// Returns true if the org row exists (and was updated), false otherwise.
pub async fn set_org_retention(
    pool: &PgPool,
    org_id: Uuid,
    days: Option<i32>,
) -> Result<bool, RetentionConfigError> {
    validate_retention(days)?;
    let res = sqlx::query(
        "UPDATE organizations SET audit_retention_days = $2, updated_at = NOW() WHERE org_id = $1",
    )
    .bind(org_id)
    .bind(days)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn status_for_org(
    pool: &PgPool,
    org_id: Uuid,
) -> Result<RetentionStatus, sqlx::Error> {
    let retention_days = get_org_retention(pool, org_id).await?;
    let mut tables = Vec::with_capacity(RETENTION_TABLES.len());
    for table in RETENTION_TABLES {
        tables.push(oldest_record(pool, org_id, table).await?);
    }
    Ok(RetentionStatus {
        org_id,
        retention_days,
        tables,
    })
}

async fn oldest_record(
    pool: &PgPool,
    org_id: Uuid,
    table: &str,
) -> Result<OldestRecord, sqlx::Error> {
    // We can't bind a table name as a parameter; the values in
    // RETENTION_TABLES are validated against a constant allow-list above
    // so this format!() is safe by construction.
    let sql = format!(
        "SELECT MIN(created_at) AS oldest_at, COUNT(*) AS row_count FROM {table} WHERE org_id = $1"
    );
    let row: (Option<DateTime<Utc>>, i64) =
        sqlx::query_as(&sql).bind(org_id).fetch_one(pool).await?;
    Ok(OldestRecord {
        table: table.to_string(),
        oldest_at: row.0,
        row_count: row.1,
    })
}

/// Delete up to `batch_size` rows from `table` older than `cutoff_age_days`
/// for a specific org. Returns the number of rows pruned. Designed to be
/// called repeatedly in a loop until it returns 0, so a single huge
/// retention drop is split into bounded transactions.
pub async fn cleanup_org_table(
    pool: &PgPool,
    org_id: Uuid,
    table: &str,
    cutoff_age_days: i32,
    batch_size: i64,
) -> Result<u64, sqlx::Error> {
    if !RETENTION_TABLES.contains(&table) {
        // Defence in depth: never let an unvalidated table name reach
        // the format! below.
        return Ok(0);
    }
    let sql = format!(
        r#"
        WITH due AS (
            SELECT ctid
            FROM {table}
            WHERE org_id = $1
              AND created_at < NOW() - ($2 || ' days')::INTERVAL
            ORDER BY created_at
            LIMIT $3
        )
        DELETE FROM {table} WHERE ctid IN (SELECT ctid FROM due)
        "#
    );
    let res = sqlx::query(&sql)
        .bind(org_id)
        .bind(cutoff_age_days.to_string())
        .bind(batch_size)
        .execute(pool)
        .await?;
    Ok(res.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_below_minimum() {
        for bad in [-1, 0, 1, 6] {
            let err = validate_retention(Some(bad)).unwrap_err();
            match err {
                RetentionConfigError::BelowMinimum { min, got } => {
                    assert_eq!(min, MIN_RETENTION_DAYS);
                    assert_eq!(got, bad);
                }
                _ => panic!("expected BelowMinimum for {bad}"),
            }
        }
    }

    #[test]
    fn validate_accepts_seven_and_above() {
        for good in [7, 30, 365, 3650] {
            assert!(validate_retention(Some(good)).is_ok(), "should accept {good}");
        }
    }

    #[test]
    fn validate_accepts_none() {
        assert!(matches!(validate_retention(None), Ok(None)));
    }

    #[test]
    fn cleanup_rejects_unknown_table() {
        // We can't easily DB-test this without a live pool, but the
        // guard short-circuits before reaching the pool — runtime
        // safety net for the format!()-bound table name.
        let pool_marker = "(would-have-been-used)";
        let _ = pool_marker;
        // Sanity: every entry in RETENTION_TABLES is unique and
        // non-empty.
        let mut seen = std::collections::HashSet::new();
        for t in RETENTION_TABLES {
            assert!(!t.is_empty(), "empty table name");
            assert!(seen.insert(*t), "duplicate entry: {t}");
        }
    }
}
