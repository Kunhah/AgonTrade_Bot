pub mod wallet_monitor;
pub mod token_launch_detector;
pub mod limit_order_evaluator;
pub mod dca_scheduler;
pub mod trade_executor;
pub mod rebalance_scheduler;
pub mod featured_leaders_recompute;
pub mod webhook_dispatcher;
pub mod audit_archiver;
pub mod audit_retention_cleanup;
pub mod engine_heartbeat;
pub mod options_manager;
pub mod correlation_refresh;
pub mod copy_leaderboard_ingestor;

use std::sync::Arc;

use crate::database::{CassandraClient, ValkeyClient, BotCacheValkey};

pub struct WorkerContext {
    pub cassandra: Arc<CassandraClient>,
    pub valkey: Arc<ValkeyClient>,
    pub bot_cache: Arc<BotCacheValkey>,
}

impl WorkerContext {
    pub fn new(
        cassandra: Arc<CassandraClient>,
        valkey: Arc<ValkeyClient>,
        bot_cache: Arc<BotCacheValkey>,
    ) -> Self {
        Self {
            cassandra,
            valkey,
            bot_cache,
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

    tracing::info!("All background workers started");
}
