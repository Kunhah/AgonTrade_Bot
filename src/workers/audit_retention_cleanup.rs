// Audit-retention cleanup worker.
//
// Runs once per hour. For each org that has `audit_retention_days` set,
// it deletes rows older than that window from the audit tables listed
// in `security::audit_retention::RETENTION_TABLES`. Deletions are
// batched (4_000 rows per call) and re-run until the table is below the
// cutoff, so a single large retention drop never holds a huge
// transaction or a long lock.

use std::time::Duration;

use sqlx::PgPool;
use tokio::time::sleep;
use uuid::Uuid;

use crate::security::audit_retention::{cleanup_org_table, RETENTION_TABLES};

const CLEANUP_INTERVAL_SECS: u64 = 3_600;
const BATCH_SIZE: i64 = 4_000;
const STARTUP_DELAY_SECS: u64 = 30;

pub async fn run_audit_retention_cleanup() {
    tracing::info!("Audit retention cleanup worker started");
    sleep(Duration::from_secs(STARTUP_DELAY_SECS)).await;

    let pool = match create_pool().await {
        Some(p) => p,
        None => {
            tracing::warn!(
                "audit retention cleanup disabled: POSTGRES_DATABASE_URL / DATABASE_URL not set"
            );
            return;
        }
    };

    loop {
        match run_one_cycle(&pool).await {
            Ok(report) => {
                if report.orgs_processed > 0 || report.total_deleted > 0 {
                    tracing::info!(
                        orgs_processed = report.orgs_processed,
                        total_deleted = report.total_deleted,
                        per_table = ?report.per_table,
                        "audit retention cleanup cycle complete"
                    );
                } else {
                    tracing::debug!("audit retention cleanup cycle: nothing to do");
                }
            }
            Err(err) => {
                tracing::warn!("audit retention cleanup cycle failed: {err:?}");
            }
        }
        sleep(Duration::from_secs(CLEANUP_INTERVAL_SECS)).await;
    }
}

/// The process-wide shared pool, not a private one.
///
/// Each worker used to build its own `create_pool`, which carries
/// `min_connections(5)` — so N workers in one process pinned 5N idle Postgres
/// backends open forever, for a database that is CPU-capped. They all talk to
/// the same database with the same credentials, so one lazily-connected pool
/// serves all of them and holds nothing while they are idle.
async fn create_pool() -> Option<PgPool> {
    let url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .ok()?;
    match crate::database::shared_pool(&url) {
        Ok(pool) => Some(pool),
        Err(err) => {
            tracing::warn!("audit retention cleanup Postgres pool unavailable: {err:?}");
            None
        }
    }
}

#[derive(Debug, Default)]
struct CleanupReport {
    orgs_processed: usize,
    total_deleted: u64,
    per_table: std::collections::BTreeMap<String, u64>,
}

async fn run_one_cycle(pool: &PgPool) -> Result<CleanupReport, sqlx::Error> {
    let orgs: Vec<(Uuid, i32)> = sqlx::query_as(
        r#"
        SELECT org_id, audit_retention_days
        FROM organizations
        WHERE audit_retention_days IS NOT NULL
        "#,
    )
    .fetch_all(pool)
    .await?;

    let mut report = CleanupReport::default();
    for (org_id, retention_days) in orgs {
        report.orgs_processed += 1;
        for table in RETENTION_TABLES {
            let deleted = drain_org_table(pool, org_id, table, retention_days).await?;
            if deleted > 0 {
                report.total_deleted += deleted;
                *report.per_table.entry(table.to_string()).or_default() += deleted;
            }
        }
    }
    Ok(report)
}

/// Repeatedly delete up to `BATCH_SIZE` due rows until a batch comes
/// back empty. Bounded total work per cycle via the outer hourly loop;
/// bounded per-statement work via `BATCH_SIZE`.
async fn drain_org_table(
    pool: &PgPool,
    org_id: Uuid,
    table: &str,
    retention_days: i32,
) -> Result<u64, sqlx::Error> {
    let mut total = 0u64;
    loop {
        let deleted = cleanup_org_table(pool, org_id, table, retention_days, BATCH_SIZE).await?;
        total += deleted;
        if (deleted as i64) < BATCH_SIZE {
            break;
        }
    }
    Ok(total)
}
