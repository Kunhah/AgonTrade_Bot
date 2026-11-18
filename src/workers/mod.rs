pub mod wallet_monitor;
pub mod token_launch_detector;
pub mod limit_order_evaluator;
pub mod dca_scheduler;
pub mod trade_executor;
pub mod rebalance_scheduler;
pub mod portfolio_sync;
pub mod featured_leaders_recompute;
pub mod strategy_matrix;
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
pub mod agon_desk;

use std::sync::Arc;
use std::time::Duration;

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

    // Shared strategy x pair backtest grid for the bot terminal.
    let strategy_matrix_context = context.clone();
    tokio::spawn(async move {
        strategy_matrix::run_strategy_matrix(strategy_matrix_context).await;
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

    // Agon risk desk: collects exchange/peg/news/governance/X signals, proposes
    // de-risking, settles every call. Opt-in via AGON_DESK_ENABLED=1.
    let agon_context = context.clone();
    tokio::spawn(async move {
        agon_desk::run_agon_desk(agon_context).await;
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

/// Paces a polling worker according to whether there is anything to poll for.
///
/// Several workers scan Cassandra on a fixed timer with `ALLOW FILTERING`,
/// which is a full-table scan: every partition read, every row deserialized,
/// filtered on the coordinator. `token_launch_detector` ran two such scans
/// every 2 s, `wallet_monitor` two every 5 s, `dca_scheduler` one every 10 s -
/// continuously, whether or not a single user had the feature configured. On an
/// idle deployment that is the dominant Cassandra CPU load, and it gets *worse*
/// over time rather than better: deleted rows leave tombstones, and a filtering
/// scan pays for those too.
///
/// The fix is not a longer fixed interval, which would trade away latency the
/// features actually need. It is to notice that these workers have a cheap
/// "is there any work configured at all?" answer, and to let a negative answer
/// widen the interval. A deployment where nobody uses copy-trading stops
/// scanning for copy-trading; the moment a config appears, the next scan finds
/// it and the cadence snaps back to `base`.
///
/// Backoff is exponential to `max` and jittered, so workers that started
/// together do not resynchronize into a periodic thundering herd against a
/// single-node Cassandra.
pub struct IdlePacer {
    base: Duration,
    max: Duration,
    consecutive_idle: u32,
}

impl IdlePacer {
    /// `base` is the cadence while there is work configured; `max` is the
    /// slowest the worker will ever poll while there is none.
    pub fn new(base: Duration, max: Duration) -> Self {
        Self {
            base,
            max: max.max(base),
            consecutive_idle: 0,
        }
    }

    /// Sleep for the interval this cycle earned. `found_work` means "something
    /// is configured that this worker exists to service" - not "an order was
    /// placed" - so an active-but-quiet feature keeps its fast cadence.
    pub async fn sleep_after(&mut self, found_work: bool) {
        if found_work {
            self.consecutive_idle = 0;
        } else {
            self.consecutive_idle = self.consecutive_idle.saturating_add(1);
        }
        tokio::time::sleep(self.next_delay()).await;
    }

    fn next_delay(&self) -> Duration {
        if self.consecutive_idle == 0 {
            return self.base;
        }

        // Saturating doubling: shift past u32 width would wrap to a *short*
        // delay, which is the opposite of backing off.
        let factor = 1u32.checked_shl(self.consecutive_idle.min(16)).unwrap_or(u32::MAX);
        let scaled = self.base.checked_mul(factor).unwrap_or(self.max);

        // Clamp *after* jittering: jitter adds up to +12.5%, so clamping first
        // would let the delay exceed the `max` the caller asked for. This way
        // `max` is a real ceiling and jitter near it only ever spreads downward.
        jitter(scaled.min(self.max)).min(self.max)
    }
}

/// ±12.5%, so co-started workers drift apart instead of scanning in lockstep.
fn jitter(delay: Duration) -> Duration {
    let millis = delay.as_millis().min(u128::from(u64::MAX)) as u64;
    let spread = millis / 8;
    if spread == 0 {
        return delay;
    }
    let offset = rand::random_range(0..=spread * 2);
    Duration::from_millis(millis.saturating_sub(spread).saturating_add(offset))
}

#[cfg(test)]
mod idle_pacer_tests {
    use super::*;

    const BASE: Duration = Duration::from_secs(2);
    const MAX: Duration = Duration::from_secs(300);

    /// A worker with work configured must not be slowed down at all - the
    /// whole point is that backoff is invisible to anyone actually using the
    /// feature.
    #[test]
    fn work_keeps_the_base_cadence_exactly() {
        let mut pacer = IdlePacer::new(BASE, MAX);
        pacer.consecutive_idle = 0;
        assert_eq!(pacer.next_delay(), BASE);

        // Even after a long idle stretch, one cycle with work resets fully.
        pacer.consecutive_idle = 12;
        pacer.consecutive_idle = 0;
        assert_eq!(pacer.next_delay(), BASE);
    }

    #[test]
    fn idle_cycles_back_off_and_cap_at_max() {
        let mut pacer = IdlePacer::new(BASE, MAX);

        pacer.consecutive_idle = 1;
        let first = pacer.next_delay();
        pacer.consecutive_idle = 4;
        let later = pacer.next_delay();

        assert!(first > Duration::ZERO && first < later, "{first:?} !< {later:?}");
        assert!(later <= MAX);

        // Far past the point where naive shifting would overflow.
        for idle in [16u32, 31, 32, 64, u32::MAX] {
            pacer.consecutive_idle = idle;
            let delay = pacer.next_delay();
            assert!(
                delay <= MAX && delay > Duration::ZERO,
                "idle={idle} produced {delay:?}"
            );
        }
    }

    /// Guards the specific hazard: `1 << 32` is undefined-shift territory and a
    /// wrapping implementation would hand back a *tiny* delay, turning a long
    /// idle period into the tightest scan loop in the system.
    #[test]
    fn a_long_idle_streak_never_collapses_to_a_fast_poll() {
        let mut pacer = IdlePacer::new(BASE, MAX);
        for idle in 1..=200u32 {
            pacer.consecutive_idle = idle;
            let delay = pacer.next_delay();
            assert!(
                delay >= BASE,
                "idle={idle} polled faster than base: {delay:?}"
            );
        }
    }

    #[test]
    fn jitter_stays_within_band_and_is_not_degenerate() {
        let delay = Duration::from_secs(8);
        let mut seen_distinct = std::collections::HashSet::new();
        for _ in 0..64 {
            let jittered = jitter(delay);
            assert!(jittered >= Duration::from_secs(7));
            assert!(jittered <= Duration::from_secs(9));
            seen_distinct.insert(jittered);
        }
        assert!(seen_distinct.len() > 1, "jitter produced a constant");
    }
}
