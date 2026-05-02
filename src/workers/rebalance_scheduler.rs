//! Polls active rebalance plans, executes one drift-check per cooldown
//! window, and records each attempt in `rebalance_events`.

use std::sync::Arc;

use scylla::statement::Consistency;
use tokio::time::{sleep, Duration};

use crate::database::cassandra_helpers::RebalancePlanRow;
use crate::portfolio::rebalance::{
    cooldown_elapsed, execute_rebalance, persist_outcome, plan_from_row, record_plan_error,
};
use crate::workers::WorkerContext;

const TICK_INTERVAL_SECS: u64 = 30;

pub async fn run_rebalance_scheduler(context: Arc<WorkerContext>) {
    tracing::info!("Rebalance scheduler worker started");
    loop {
        if let Err(err) = tick(&context).await {
            tracing::error!("rebalance scheduler tick failed: {err:?}");
        }
        sleep(Duration::from_secs(TICK_INTERVAL_SECS)).await;
    }
}

async fn tick(context: &WorkerContext) -> anyhow::Result<()> {
    let query = "SELECT * FROM rebalance_plans WHERE is_active = true ALLOW FILTERING";
    let rows: Vec<RebalancePlanRow> = context
        .cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();

    if rows.is_empty() {
        return Ok(());
    }
    tracing::debug!("rebalance scheduler scanning {} active plans", rows.len());

    let now_ms = chrono::Utc::now().timestamp_millis();
    for row in rows {
        let plan = match plan_from_row(row) {
            Ok(p) => p,
            Err(err) => {
                tracing::warn!("skipping unreadable rebalance plan: {err:?}");
                continue;
            }
        };
        if !cooldown_elapsed(&plan, now_ms) {
            continue;
        }
        match execute_rebalance(context.cassandra.clone(), &plan, false).await {
            Ok(report) => {
                if let Err(err) = persist_outcome(context.cassandra.as_ref(), &plan, &report).await
                {
                    tracing::warn!(
                        "failed to persist rebalance outcome for plan {}: {err:?}",
                        plan.plan_id
                    );
                }
            }
            Err(err) => {
                tracing::warn!(
                    "rebalance plan {} failed before order placement: {err:?}",
                    plan.plan_id
                );
                if let Err(persist_err) =
                    record_plan_error(context.cassandra.as_ref(), &plan, &err.to_string()).await
                {
                    tracing::warn!(
                        "failed to record rebalance error for plan {}: {persist_err:?}",
                        plan.plan_id
                    );
                }
            }
        }
    }
    Ok(())
}
