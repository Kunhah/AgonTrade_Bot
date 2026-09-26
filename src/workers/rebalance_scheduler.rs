//! Polls active rebalance plans, executes one drift-check per cooldown
//! window, and records each attempt in `rebalance_events`.

use std::sync::Arc;

use scylla::statement::Consistency;
use tokio::time::Duration;

use crate::database::cassandra_helpers::RebalancePlanRow;
use crate::portfolio::rebalance::{
    cooldown_elapsed, execute_rebalance, persist_outcome, plan_from_row, record_plan_error,
};
use crate::workers::{IdlePacer, WorkerContext};

const TICK_INTERVAL_SECS: u64 = 30;

pub async fn run_rebalance_scheduler(context: Arc<WorkerContext>) {
    tracing::info!("Rebalance scheduler worker started");
    // 30 s while plans exist; widens when none do, so the `rebalance_plans`
    // full scan stops running twice a minute for an empty table.
    let mut pacer = IdlePacer::new(
        Duration::from_secs(TICK_INTERVAL_SECS),
        Duration::from_secs(300),
    );
    loop {
        let found_work = match tick(&context).await {
            Ok(found_work) => found_work,
            Err(err) => {
                tracing::error!("rebalance scheduler tick failed: {err:?}");
                // A failing query must not be mistaken for an idle system.
                true
            }
        };
        pacer.sleep_after(found_work).await;
    }
}

async fn tick(context: &WorkerContext) -> anyhow::Result<bool> {
    let query = "SELECT * FROM rebalance_plans WHERE is_active = true ALLOW FILTERING";
    let rows: Vec<RebalancePlanRow> = context
        .cassandra
        .execute_typed(query, (), Consistency::One)
        .await
        .unwrap_or_default();

    if rows.is_empty() {
        return Ok(false);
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
    // Plans exist, so keep the fast cadence.
    Ok(true)
}
