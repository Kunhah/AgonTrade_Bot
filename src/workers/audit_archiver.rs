// Audit archiver.
//
// Consumes every envelope on `eq:events:bot` and persists it into
// Postgres `event_audit_log` for long-term, queryable storage. The
// Valkey stream is a bounded-retention transport; this worker is what
// makes "show me what happened last Tuesday" possible.
//
// Delivery semantics:
//   - XREADGROUP under its own consumer group → at-least-once from Valkey.
//   - INSERT ... ON CONFLICT (event_id) DO NOTHING → at-most-once in Postgres.
//   - XACK only on a successful INSERT outcome (success OR conflict).
//     If Postgres is down, we don't ack; the message stays in the PEL
//     and gets retried on the next loop iteration.
//
// This mirrors the structure of workers::webhook_dispatcher so the
// retry / pool / consumer-name conventions are consistent.

use std::time::Duration;

use sqlx::PgPool;
use tokio::time::sleep;

use crate::event_bus::{EventBus, EventEnvelope};

const AUDIT_ARCHIVER_GROUP: &str = "epochalquant-audit-archiver";
const AUDIT_ARCHIVER_CONSUMER_ENV: &str = "AUDIT_ARCHIVER_CONSUMER";

const READ_BATCH: usize = 100;
const READ_BLOCK_MS: usize = 5_000;

pub async fn run_audit_archiver() {
    tracing::info!("Audit archiver worker started");

    let pool = match create_pool().await {
        Some(pool) => pool,
        None => {
            tracing::warn!(
                "audit archiver disabled: POSTGRES_DATABASE_URL / DATABASE_URL not set"
            );
            return;
        }
    };

    let event_bus = match EventBus::from_env("epochalquant-bot.audit-archiver") {
        Ok(bus) => bus,
        Err(err) => {
            tracing::warn!("audit archiver disabled: {err:?}");
            return;
        }
    };

    if let Err(err) = event_bus.ensure_group(AUDIT_ARCHIVER_GROUP).await {
        // Non-fatal: read_group also self-heals NOGROUP. Logged so a
        // misconfigured Valkey doesn't fail silently.
        tracing::warn!("audit archiver consumer group setup failed: {err:?}");
    }

    let consumer = consumer_name();
    tracing::info!(
        consumer = %consumer,
        group = AUDIT_ARCHIVER_GROUP,
        "audit archiver consuming events"
    );

    loop {
        match event_bus
            .read_group(AUDIT_ARCHIVER_GROUP, &consumer, READ_BATCH, READ_BLOCK_MS)
            .await
        {
            Ok(events) => {
                for entry in events {
                    let stream_id = entry.stream_id.clone();
                    match archive_event(&pool, &stream_id, &entry.envelope).await {
                        Ok(()) => {
                            if let Err(err) =
                                event_bus.ack(AUDIT_ARCHIVER_GROUP, &stream_id).await
                            {
                                // Ack failure is rare; safe to retry — the
                                // INSERT was ON CONFLICT DO NOTHING.
                                tracing::warn!(
                                    "failed to ack audit archive entry {stream_id}: {err:?}"
                                );
                            }
                        }
                        Err(err) => {
                            // Don't ack — the stream entry stays in the
                            // PEL and is re-delivered. Postgres-side
                            // backpressure governs the rate.
                            tracing::warn!(
                                "failed to archive event {} (stream {stream_id}): {err:?}",
                                entry.envelope.event_id
                            );
                        }
                    }
                }
            }
            Err(err) => {
                tracing::warn!("audit archiver stream read failed: {err:?}");
                sleep(Duration::from_secs(2)).await;
            }
        }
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
            tracing::warn!("audit archiver Postgres pool unavailable: {err:?}");
            None
        }
    }
}

fn consumer_name() -> String {
    std::env::var(AUDIT_ARCHIVER_CONSUMER_ENV).unwrap_or_else(|_| {
        format!(
            "audit-archiver-{}",
            std::env::var("HOSTNAME").unwrap_or_else(|_| std::process::id().to_string())
        )
    })
}

async fn archive_event(
    pool: &PgPool,
    stream_id: &str,
    envelope: &EventEnvelope,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        INSERT INTO event_audit_log (
            event_id, event_type, occurred_at, producer,
            user_id, org_id, correlation_id, idempotency_key,
            payload, stream_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (event_id) DO NOTHING
        "#,
    )
    .bind(envelope.event_id)
    .bind(&envelope.event_type)
    .bind(envelope.occurred_at)
    .bind(&envelope.producer)
    .bind(envelope.user_id)
    .bind(envelope.org_id)
    .bind(envelope.correlation_id)
    .bind(&envelope.idempotency_key)
    .bind(&envelope.payload)
    .bind(stream_id)
    .execute(pool)
    .await?;
    Ok(())
}
