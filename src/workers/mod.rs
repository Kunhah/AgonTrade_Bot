pub mod wallet_monitor;
pub mod token_launch_detector;
pub mod limit_order_evaluator;
pub mod dca_scheduler;
pub mod trade_executor;
pub mod rebalance_scheduler;
pub mod portfolio_sync;
pub mod featured_leaders_recompute;
pub mod webhook_dispatcher;
pub mod audit_archiver;
pub mod audit_retention_cleanup;
pub mod engine_heartbeat;
pub mod options_manager;
pub mod correlation_refresh;
pub mod copy_leaderboard_ingestor;
pub mod order_reconciliation;
pub mod alerting;
pub mod subscription_expiry;
pub mod analytics_rollup;
pub mod risk_monitor;
pub mod stop_loss_monitor;
pub mod trigger_evaluator;

use std::sync::Arc;

use crate::database::{CassandraClient, ValkeyClient, BotCacheValkey};
use crate::utils::{InstanceManager, InstanceMembership};

pub struct WorkerContext {
    pub cassandra: Arc<CassandraClient>,
    pub valkey: Arc<ValkeyClient>,
    pub bot_cache: Arc<BotCacheValkey>,
    /// Shared per-replica execution-lease membership. Built ONCE here so every
    /// worker in this process agrees on this replica's instance id; workers that
    /// place orders gate on `acquire_execution_lease(bot_id)` so only one
    /// replica fires for a given bot. See `should_execute`.
    pub membership: InstanceMembership,
}

impl WorkerContext {
    pub fn new(
        cassandra: Arc<CassandraClient>,
        valkey: Arc<ValkeyClient>,
        bot_cache: Arc<BotCacheValkey>,
    ) -> Self {
        let instance_id = InstanceManager::new()
            .map(|m| m.get_instance_id().to_string())
            .unwrap_or_else(|_| "worker-instance".to_string());
        let membership = InstanceMembership::new(valkey.clone(), instance_id);
        Self {
            cassandra,
            valkey,
            bot_cache,
            membership,
        }
    }

    /// At-most-one-replica gate for placing an order for `bot_id`. Mirrors the
    /// trading engine's lease gate. Fails open on a Valkey error (we'd rather
    /// risk a rare duplicate during a cache outage than silently halt all
    /// scheduled orders) unless `EXECUTION_LEASE_STRICT` is set.
    pub async fn should_execute(&self, bot_id: uuid::Uuid) -> bool {
        match self
            .membership
            .acquire_execution_lease(&bot_id, 45)
            .await
        {
            Ok(held) => held,
            Err(err) => {
                let strict = std::env::var("EXECUTION_LEASE_STRICT")
                    .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                    .unwrap_or(false);
                tracing::warn!(%bot_id, error = %err, strict, "worker lease check failed");
                !strict
            }
        }
    }
}

/// Initialize and spawn all background workers
pub async fn start_all_workers(context: Arc<WorkerContext>) {
    tracing::info!("Starting background workers...");
    
    // Spawn wallet monitoring worker for Copy Trading
    let wallet_context = context.clone();
    tokio::spawn(async move {
        wallet_monitor::run_wallet_monitor(wallet_context).await;
    });

    // Spawn the autonomous options manager (opt-in via OPTIONS_AUTO_MANAGE=1;
    // returns immediately when disabled).
    let options_context = context.clone();
    tokio::spawn(async move {
        options_manager::run_options_manager(options_context).await;
    });
    
    // Spawn token launch detector for Sniper
    let sniper_context = context.clone();
    tokio::spawn(async move {
        token_launch_detector::run_launch_detector(sniper_context).await;
    });
    
    // Spawn limit order evaluator
    let limit_order_context = context.clone();
    tokio::spawn(async move {
        limit_order_evaluator::run_limit_order_evaluator(limit_order_context).await;
    });
    
    // Spawn DCA scheduler
    let dca_context = context.clone();
    tokio::spawn(async move {
        dca_scheduler::run_dca_scheduler(dca_context).await;
    });

    // Spawn subscription-expiry worker (downgrades lapsed crypto/operator tiers)
    let subscription_expiry_context = context.clone();
    tokio::spawn(async move {
        subscription_expiry::run_subscription_expiry(subscription_expiry_context).await;
    });
    
    // Spawn trade executor
    let executor_context = context.clone();
    tokio::spawn(async move {
        trade_executor::run_trade_executor(executor_context).await;
    });

    // Spawn rebalance scheduler
    let rebalance_context = context.clone();
    tokio::spawn(async move {
        rebalance_scheduler::run_rebalance_scheduler(rebalance_context).await;
    });

    // Refresh CEX/DeFi portfolio sources on a bounded cadence. This is
    // read-only at connected venues and reconciles sold CEX assets.
    let portfolio_sync_context = context.clone();
    tokio::spawn(async move {
        portfolio_sync::run_portfolio_sync(portfolio_sync_context).await;
    });

    // Spawn featured leaders recompute worker
    let featured_leaders_context = context.clone();
    tokio::spawn(async move {
        featured_leaders_recompute::run_featured_leaders_recompute(featured_leaders_context).await;
    });

    // Spawn webhook dispatcher (independent of WorkerContext — uses its
    // own Postgres pool + Valkey stream)
    tokio::spawn(async move {
        webhook_dispatcher::run_webhook_dispatcher().await;
    });

    // Spawn audit archiver — persists every event_bus envelope to
    // Postgres event_audit_log for queryable long-term storage.
    tokio::spawn(async move {
        audit_archiver::run_audit_archiver().await;
    });

    // Spawn audit-retention cleanup (hourly; reads
    // organizations.audit_retention_days and prunes old org-scoped
    // audit rows in bounded batches)
    tokio::spawn(async move {
        audit_retention_cleanup::run_audit_retention_cleanup().await;
    });

    // Spawn the equity-drawdown risk monitor (opt-in via RISK_MONITOR_ENABLED;
    // returns immediately when disabled). Catches drawdowns even when a bot has
    // stopped trading and the inline order-path breaker never runs.
    let risk_monitor_context = context.clone();
    tokio::spawn(async move {
        risk_monitor::run_risk_monitor(risk_monitor_context).await;
    });

    // Spawn the protective-exit monitor (opt-in via STOP_LOSS_MONITOR_ENABLED;
    // returns immediately when disabled). Evaluates every active bot's stop-loss
    // / take-profit / trailing rules between bars so a fast move can't slip past.
    let stop_loss_context = context.clone();
    tokio::spawn(async move {
        stop_loss_monitor::run_stop_loss_monitor(stop_loss_context).await;
    });

    // Spawn engine heartbeat (writes a minute-bucketed row that
    // powers /api/sla)
    tokio::spawn(async move {
        engine_heartbeat::run_engine_heartbeat().await;
    });

    // Spawn the real copy-trading leaderboard ingestor + mirror driver
    // (refreshes lead_traders, mirrors followed leaders into subscriber
    // accounts; disable with COPY_TRADING_INGEST_DISABLED=1).
    let copy_ingest_context = context.clone();
    tokio::spawn(async move {
        copy_leaderboard_ingestor::run_copy_leaderboard_ingestor(copy_ingest_context).await;
    });

    // Spawn order reconciliation — re-queries the venue for any in-flight order
    // whose local settle/record never completed (crash/restart) so a real fill
    // is never silently lost.
    let reconciliation_context = context.clone();
    tokio::spawn(async move {
        order_reconciliation::run_order_reconciliation(reconciliation_context).await;
    });

    // Spawn alerting — watches for consecutive fill failures and engine
    // downtime and pushes an alert to ALERT_WEBHOOK_URL (no-op if unset).
    let alerting_context = context.clone();
    tokio::spawn(async move {
        alerting::run_alerting(alerting_context).await;
    });

    // Spawn the durable performance-rollup worker — folds trading_history into
    // bot_daily_performance + user_monthly_analytics so monthly/annual PnL
    // history survives the 90-day trading_history TTL.
    let rollup_context = context.clone();
    tokio::spawn(async move {
        analytics_rollup::run_analytics_rollup(rollup_context).await;
    });

    // Spawn the event-based trigger evaluator (opt-in via
    // MARKET_TRIGGERS_ENABLED; idle when unset). Consumes market.kline_closed
    // and fires user-defined indicator triggers as notifications or trades
    // through the normal execution bus.
    let trigger_context = context.clone();
    tokio::spawn(async move {
        trigger_evaluator::run_trigger_evaluator(trigger_context).await;
    });

    tracing::info!("All background workers started");
}
