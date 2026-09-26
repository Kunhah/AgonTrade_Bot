// Engine heartbeat worker.
//
// Writes one row per UTC minute into `engine_heartbeats` whenever it
// successfully completes a loop tick. The /api/sla endpoint reads
// those rows to compute uptime over standard windows.
//
// We poll every HEARTBEAT_INTERVAL_SECS = 30 seconds — twice per
// minute. That gives us safety margin: a brief blip (e.g. one tick
// gets stuck for 45s on a long-running query) doesn't lose the minute
// because the second poll fills it in. The INSERT is idempotent on
// the minute bucket, so this is harmless.
//
// Once an hour the worker also prunes heartbeats older than
// HEARTBEAT_RETAIN_DAYS, keeping the table bounded at ~144k rows.

use std::time::Duration;

use sqlx::PgPool;
use tokio::time::{sleep, Instant};

use crate::observability::sla::{prune_old_heartbeats, record_heartbeat};

pub const HEARTBEAT_INTERVAL_SECS: u64 = 30;
const HEARTBEAT_SOURCE: &str = "epochalquant-bot.engine-heartbeat";
const HEARTBEAT_RETAIN_DAYS: i64 = 100;
const PRUNE_INTERVAL_SECS: u64 = 3_600;

pub async fn run_engine_heartbeat() {
    tracing::info!("Engine heartbeat worker started");

    let pool = match create_pool().await {
        Some(p) => p,
        None => {
            tracing::warn!(
                "engine heartbeat disabled: POSTGRES_DATABASE_URL / DATABASE_URL not set"
            );
            return;
        }
    };

    let mut last_prune = Instant::now() - Duration::from_secs(PRUNE_INTERVAL_SECS);
    loop {
        match record_heartbeat(&pool, HEARTBEAT_SOURCE).await {
            Ok(true) => tracing::debug!("engine heartbeat: new minute bucket"),
            Ok(false) => tracing::trace!("engine heartbeat: bucket already recorded"),
            Err(err) => tracing::warn!("engine heartbeat write failed: {err:?}"),
        }

        if last_prune.elapsed().as_secs() >= PRUNE_INTERVAL_SECS {
            match prune_old_heartbeats(&pool, HEARTBEAT_RETAIN_DAYS).await {
                Ok(deleted) if deleted > 0 => {
                    tracing::info!(deleted, "engine heartbeat: pruned old rows");
                }
                Ok(_) => {}
                Err(err) => tracing::warn!("engine heartbeat prune failed: {err:?}"),
            }
            last_prune = Instant::now();
        }

        sleep(Duration::from_secs(HEARTBEAT_INTERVAL_SECS)).await;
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
            tracing::warn!("engine heartbeat Postgres pool unavailable: {err:?}");
            None
        }
    }
}
