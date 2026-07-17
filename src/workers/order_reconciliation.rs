// Order reconciliation worker.
//
// The execution path writes a `pending_orders` row the instant the venue
// accepts a live order, and resolves it once the fill is confirmed and
// recorded. If the process dies (or a settle-stage error slips through) in
// between, the row is left `pending`. This worker re-queries the venue for any
// such row past its grace window and reconciles the books: a genuine fill that
// was never recorded is recovered (keeping PnL/counters honest), an order that
// died on the venue is recorded FAILED, and a market order still resting past
// the window is canceled to avoid leaking it. Transient failures are retried up
// to a cap, after which the row is marked `abandoned` for manual venue review.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::sleep;

use crate::observability::OrderLifecycleService;
use crate::trading::execution::{reconcile_pending_order, ReconcileOutcome};
use crate::workers::WorkerContext;

const TICK_SECS: u64 = 30;
/// Only reconcile orders older than this — younger ones are still being settled
/// on the normal path.
const GRACE_SECS: i64 = 60;
const BATCH_LIMIT: i64 = 50;
/// After this many failed re-check attempts, stop retrying and flag the row.
const MAX_ATTEMPTS: i32 = 10;

pub async fn run_order_reconciliation(context: Arc<WorkerContext>) {
    tracing::info!("Order reconciliation worker started");
    let lifecycle = OrderLifecycleService::new();

    loop {
        sleep(Duration::from_secs(TICK_SECS)).await;

        let stale = match lifecycle
            .claim_stale_pending_orders(GRACE_SECS, BATCH_LIMIT)
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!("order reconciliation: claim failed: {err:?}");
                continue;
            }
        };
        if stale.is_empty() {
            continue;
        }
        tracing::info!(
            count = stale.len(),
            "order reconciliation: re-checking pending orders against venues"
        );

        for po in stale {
            let outcome = reconcile_pending_order(
                &context.cassandra,
                po.user_id,
                po.bot_id,
                po.org_id,
                &po.venue_symbol,
                &po.venue_order_id,
                po.client_order_id.as_deref(),
                &po.side,
                po.quantity,
            )
            .await;

            match outcome {
                ReconcileOutcome::Filled => {
                    let _ = lifecycle.resolve_pending_order(po.id, "filled").await;
                }
                ReconcileOutcome::Failed(_) => {
                    let _ = lifecycle.resolve_pending_order(po.id, "rejected").await;
                }
                ReconcileOutcome::StillPending => {
                    if po.attempts >= MAX_ATTEMPTS {
                        tracing::error!(
                            bot_id = %po.bot_id,
                            venue_order_id = %po.venue_order_id,
                            attempts = po.attempts,
                            "order reconciliation: giving up after {MAX_ATTEMPTS} attempts — \
                             marking abandoned (MANUAL venue check required)"
                        );
                        let _ = lifecycle.resolve_pending_order(po.id, "abandoned").await;
                    }
                    // Otherwise leave it pending; the next tick retries.
                }
            }
        }
    }
}
