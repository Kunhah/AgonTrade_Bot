//! Periodically refreshes configured portfolio sources.
//!
//! Syncing is read-only at the venue and uses the same authoritative
//! reconciliation path as the user-facing `/api/portfolio/sync` endpoint.

use std::{collections::HashSet, sync::Arc};

use scylla::statement::Consistency;
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use crate::{
    api::portfolio::sync_portfolio_for_user,
    database::cassandra_helpers::PortfolioSourceRow,
    workers::WorkerContext,
};

const TICK_INTERVAL_SECS: u64 = 300;

pub async fn run_portfolio_sync(context: Arc<WorkerContext>) {
    tracing::info!(interval_secs = TICK_INTERVAL_SECS, "portfolio sync worker started");
    loop {
        if let Err(err) = tick(&context).await {
            tracing::error!(error = ?err, "portfolio sync worker tick failed");
        }
        sleep(Duration::from_secs(TICK_INTERVAL_SECS)).await;
    }
}

async fn tick(context: &WorkerContext) -> anyhow::Result<()> {
    // Cassandra does not have a source-by-time index. This bounded periodic
    // scan is acceptable at the current product scale; a dedicated index or
    // job table should replace it before a high-cardinality rollout.
    let sources: Vec<PortfolioSourceRow> = context
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_sources ALLOW FILTERING",
            (),
            Consistency::One,
        )
        .await?;
    let users: HashSet<Uuid> = sources.into_iter().map(|source| source.user_id).collect();

    for user_id in users {
        match sync_portfolio_for_user(context.cassandra.as_ref(), user_id).await {
            Ok(report) if !report.errors.is_empty() => {
                tracing::warn!(%user_id, errors = ?report.errors, "portfolio sync completed with errors");
            }
            Ok(_) => {}
            Err(status) => {
                tracing::warn!(%user_id, %status, "portfolio sync failed");
            }
        }
    }
    Ok(())
}
