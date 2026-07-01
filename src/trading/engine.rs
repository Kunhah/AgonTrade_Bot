use tokio::sync::broadcast;
use uuid::Uuid;
use rust_decimal::{Decimal, prelude::FromPrimitive};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use anyhow::Result;
use serde_json::json;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;

use crate::database::cassandra_helpers::to_cassandra_decimal;
use crate::trading::decision_log::{self, DecisionRecord};

#[derive(Debug, scylla::DeserializeRow)]
struct EngineMlModelRow {
    ml_model: Option<String>,
}

async fn load_persisted_ml_model(
    cassandra: &std::sync::Arc<crate::database::CassandraClient>,
    bot_id: uuid::Uuid,
) -> Option<crate::trading::ml::MlModelSnapshot> {
    let q = "SELECT ml_model FROM trading_bots WHERE id = ?";
    let rows: Vec<EngineMlModelRow> = match cassandra
        .execute_typed(q, (bot_id,), scylla::statement::Consistency::Quorum)
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!(?err, %bot_id, "load_persisted_ml_model: cassandra query failed");
            return None;
        }
    };
    rows.into_iter()
        .next()
        .and_then(|row| row.ml_model)
        .and_then(|json| {
            serde_json::from_str::<crate::trading::ml::MlModelSnapshot>(&json).ok()
        })
}
use crate::models::TradingBot;
use crate::trading::strategies::{EnhancedTradingStrategy, TradingSignal};
use crate::trading::ml;
use crate::trading::indicators::TechnicalIndicatorCalculator;
use crate::trading::bot_distributor::BotDistributor;
use crate::trading::grid::{self, GridAction, GridOrderStatus, GridSide, GridState};
use crate::brokers::traits::{Broker, WebSocketSignal, BrokerType};
use crate::brokers::binance_spot::BinanceSpotBroker;
use crate::brokers::binance_futures::BinanceFuturesBroker;
use crate::brokers::coinbase::CoinbaseBroker;
use crate::brokers::kraken::KrakenBroker;
use crate::brokers::kucoin::KuCoinBroker;
use crate::brokers::coinex::CoinExBroker;
use crate::brokers::coinw::CoinWBroker;
use crate::brokers::mexc::MexcBroker;
use crate::brokers::okx::OkxBroker;
use crate::brokers::pancakeswap::PancakeSwapBroker;
use crate::brokers::sushiswap::SushiSwapBroker;
use crate::utils::{InstanceManager, InstanceMembership};
use crate::database::{BotCacheValkey, CassandraClient};
use crate::event_bus::EventBus;

const RECONCILE_INTERVAL_SECS: u64 = 300;

/// TTL of the per-bot Valkey execution lease. Must comfortably exceed the
/// recheck interval so an actively-trading owner never lets its own lease
/// lapse, yet stay short enough that a crashed instance's leases free up
/// quickly for the survivor to claim.
const EXECUTION_LEASE_TTL_SECS: u64 = 45;

/// How often (per bot) we re-confirm the execution lease against Valkey. A
/// confirmation is cached locally for this long so a high-frequency kline
/// stream issues at most one lease EVAL per bot per interval, keeping Valkey
/// load flat regardless of tick rate.
const EXECUTION_LEASE_RECHECK_SECS: u64 = 10;

// Broker instance identifier
#[derive(Hash, Eq, PartialEq, Clone, Debug)]
pub struct BrokerInstanceKey {
    pub broker_type: BrokerType,
    pub symbol: String,
    pub timeframe: String,
}

#[derive(Hash, Eq, PartialEq, Clone, Debug)]
pub struct BotSymbolKey {
    pub bot_id: Uuid,
    pub symbol: String,
}

/// Identifies a unique market-data stream `(broker, symbol, timeframe)`.
/// One indicator calculator is shared across every bot subscribed to the
/// same stream — they all see the same OHLCV history, so they should
/// also share the indicator buffers + per-period caches.
///
/// This is Phase 2 of the performance work: previously the engine kept
/// one `TechnicalIndicatorCalculator` per `(bot_id, symbol)` and each
/// bot independently recomputed the same indicators on every kline.
/// With a per-stream shared calculator, 20 bots on BTCUSDT/1m hit the
/// calculator's internal per-period cache after the first one computes,
/// turning 20× indicator math into 1× math + 19 cache reads.
#[derive(Hash, Eq, PartialEq, Clone, Debug)]
pub struct StreamKey {
    pub broker_type: BrokerType,
    pub symbol: String,
    pub timeframe: String,
}

// Shared broker instance that can serve multiple bots
pub struct SharedBrokerInstance {
    pub key: BrokerInstanceKey,
    pub broker: Box<dyn Broker>,
    pub bot_ids: Vec<Uuid>,
    pub websocket_started: bool,
}

/// Owned snapshot of indicator values used by the broadcast path.
/// Lets us extract from the (DashMap-protected) calculator while holding
/// the RefMut briefly, then release the guard and broadcast asynchronously
/// without risk of holding a shard lock across an .await.
///
/// Future work (Phase 2): expand this snapshot, build it once per
/// (broker, symbol, timeframe, kline) in `process_websocket_signal`, and
/// pass it into `strategy.analyze` so that 20 bots on BTCUSDT/1m don't
/// each recompute the same EMA/RSI/MACD/etc. Estimated 30-50% additional
/// CPU savings, but requires refactoring ~29 `self.calculator` usages
/// inside `strategies.rs` and careful validation — out of scope for the
/// Phase 1 optimization that ships parallel dispatch + DashMap + tracing.
#[derive(Debug, Clone)]
pub struct IndicatorSnapshot {
    pub macd_line: Decimal,
    pub signal_line: Decimal,
    pub vwap: Decimal,
    pub volume: Decimal,
    pub rsi: Decimal,
    pub short_ema: Decimal,
}

/// What the spot position-aware gate decided for a single signal, so the caller
/// can journal an accurate verdict (the decision row is written *after* the
/// trade attempt). `Placed`/`Failed` keep the TRADE verdict; the `Suppressed*`
/// variants downgrade it to SUPPRESSED with a precise reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TradeOutcome {
    /// Order was submitted to the broker (fill recorded on success).
    Placed,
    /// Order was submitted but the broker/risk layer rejected it.
    Failed,
    /// Spot SELL vetoed: the bot holds no position to close.
    SuppressedFlat,
    /// Spot BUY vetoed: the bot is already in position.
    SuppressedInPosition,
}

pub struct TradingEngine {
    pub broadcast_tx: broadcast::Sender<String>,
    pub cassandra: Arc<CassandraClient>,
    // Hot-path maps moved from Arc<RwLock<HashMap>> to DashMap so that
    // per-bot signal dispatch can mutate disjoint keys in parallel.
    // RwLock<HashMap> serialized every write across the whole map;
    // DashMap shards by key (default 16 shards) so 16 concurrent writes
    // to different keys don't contend at all.
    pub strategies: Arc<dashmap::DashMap<BotSymbolKey, EnhancedTradingStrategy>>,
    // Phase 2: calculators are now keyed by stream (broker, symbol, tf)
    // instead of per-bot. All bots subscribed to the same stream share
    // ONE calculator and benefit from its per-period cache.
    pub calculators: Arc<dashmap::DashMap<StreamKey, TechnicalIndicatorCalculator>>,
    pub signal_scores: Arc<dashmap::DashMap<BotSymbolKey, Decimal>>,
    pub active_bots: Arc<RwLock<HashMap<Uuid, TradingBot>>>,
    pub broker_instances: Arc<RwLock<HashMap<BrokerInstanceKey, SharedBrokerInstance>>>,
    pub websocket_rx: broadcast::Receiver<WebSocketSignal>,
    pub websocket_tx: broadcast::Sender<WebSocketSignal>,
    pub use_predefined: bool,
    /// Multi-timeframe aggregation manager. Only used when
    /// `TIMEFRAME_AGGREGATION_ENABLED=true`; otherwise the legacy
    /// per-tf WS code path runs. See `docs/TIMEFRAME_AGGREGATION.md`.
    pub symbol_subscriptions: Arc<crate::trading::symbol_subscription::SymbolSubscriptionManager>,
    /// Captured at engine init so per-bot decisions stay consistent
    /// across the engine's lifetime.
    pub aggregation_enabled: bool,
    pub bot_distributor: BotDistributor,
    pub instance_manager: InstanceManager,
    pub membership: InstanceMembership,
    pub bot_cache: Arc<BotCacheValkey>,
    pub event_bus: Option<EventBus>,
    /// Per-bot regime tracker for bots with `regime_filter.enabled = true`.
    /// Updated each bar in `process_signal_for_bot` to drive per-regime
    /// IndicatorConfig swaps and trade-vs-cash gating. Bots without an
    /// enabled regime filter never get an entry here.
    pub regime_states: Arc<dashmap::DashMap<Uuid, crate::regime::RegimeRuntimeState>>,
    /// Local cache of when this instance last confirmed its Valkey execution
    /// lease for a bot. Bounds lease checks to one EVAL per bot per
    /// `EXECUTION_LEASE_RECHECK_SECS` even under fast kline streams. See
    /// `may_execute`.
    pub execution_lease_checked: Arc<dashmap::DashMap<Uuid, std::time::Instant>>,
    /// Per-bot in-cash flag for the slow-trend exit-to-cash gate
    /// (`indicator_config.trend_filter_ma_bars`). True once we've sold to cash
    /// below the trend MA; cleared when price reclaims it. Lets the engine act
    /// only on above→below transitions (one liquidation, then suppress) instead
    /// of fetching balances / re-selling every bar.
    pub trend_gate_cash: Arc<dashmap::DashMap<Uuid, bool>>,
    /// Heartbeat throttle for the decision journal. Maps bot_id → (instant of
    /// the last journal row we wrote, the action it recorded). Lets
    /// `record_decision` collapse long runs of an unchanged "resting" decision
    /// (HOLD / WARMUP / REGIME_HOLD / SUPPRESSED) into a periodic heartbeat:
    /// always write on a state CHANGE, otherwise only once per
    /// `DECISION_HEARTBEAT_SECS`. Keeps the journal honest ("still alive,
    /// still holding, here's why") without one row per candle.
    pub decision_last: Arc<dashmap::DashMap<Uuid, (std::time::Instant, &'static str)>>,
}

/// What the two-sided slow-trend gate should do this bar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrendGateAction {
    /// Flat and price is above the trend → buy the full (vol-target) position.
    Enter,
    /// Holding and price dropped below the trend → sell to cash.
    Exit,
    /// Holding above the trend, or already flat below it → do nothing.
    Hold,
}

/// Pure two-sided trend-gate rule (the validated "Drawdown Shield" mechanism):
/// be fully long while `above` the slow trend MA, in cash while below it. The
/// only trades are the cross-up (Enter) and cross-down (Exit); every other bar
/// Holds. `in_cash` is the bot's current flat/holding state. A gate-enabled bot
/// is driven ENTIRELY by this rule — its indicator strategy does not run — so
/// the live behaviour reproduces the hold-above / cash-below overlay that was
/// walk-forward-validated, rather than churning on indicator signals.
pub(crate) fn trend_gate_action(above: bool, in_cash: bool) -> TrendGateAction {
    match (above, in_cash) {
        (true, true) => TrendGateAction::Enter,
        (false, false) => TrendGateAction::Exit,
        _ => TrendGateAction::Hold,
    }
}

impl TradingEngine {
    pub fn new(
        broadcast_tx: broadcast::Sender<String>,
        cassandra: Arc<CassandraClient>,
        bot_cache: Arc<BotCacheValkey>,
        use_predefined: bool,
    ) -> Result<Self> {
        let (websocket_tx, websocket_rx) = broadcast::channel(1000);
        let instance_manager = InstanceManager::new()?;
        let membership = InstanceMembership::new(
            bot_cache.valkey().clone(),
            instance_manager.get_instance_id().to_string(),
        );
        let bot_distributor = BotDistributor::new(cassandra.clone(), membership.clone());
        let event_bus = EventBus::from_env("epochalquant-bot.trading-engine").ok();
        let aggregation_enabled = crate::trading::symbol_subscription::aggregation_enabled();
        let symbol_subscriptions =
            crate::trading::symbol_subscription::SymbolSubscriptionManager::new(websocket_tx.clone());

        tracing::info!(
            aggregation_enabled,
            "trading engine: timeframe aggregation {}",
            if aggregation_enabled { "ENABLED — multi-tf bots on the same (broker, symbol) share one WS" } else { "disabled — using legacy per-tf WS path" }
        );

        Ok(Self {
            broadcast_tx,
            cassandra,
            strategies: Arc::new(dashmap::DashMap::new()),
            calculators: Arc::new(dashmap::DashMap::new()),
            signal_scores: Arc::new(dashmap::DashMap::new()),
            active_bots: Arc::new(RwLock::new(HashMap::new())),
            broker_instances: Arc::new(RwLock::new(HashMap::new())),
            websocket_rx,
            websocket_tx,
            use_predefined,
            symbol_subscriptions,
            aggregation_enabled,
            bot_distributor,
            instance_manager,
            membership,
            bot_cache,
            event_bus,
            regime_states: Arc::new(dashmap::DashMap::new()),
            execution_lease_checked: Arc::new(dashmap::DashMap::new()),
            trend_gate_cash: Arc::new(dashmap::DashMap::new()),
            decision_last: Arc::new(dashmap::DashMap::new()),
        })
    }

    // Create simple engine with predefined settings
    pub fn new_simple(
        broadcast_tx: broadcast::Sender<String>,
        cassandra: Arc<CassandraClient>,
        bot_cache: Arc<BotCacheValkey>,
    ) -> Result<Self> {
        Self::new(broadcast_tx, cassandra, bot_cache, true)
    }

    // Create advanced engine with customizable settings
    pub fn new_advanced(
        broadcast_tx: broadcast::Sender<String>,
        cassandra: Arc<CassandraClient>,
        bot_cache: Arc<BotCacheValkey>,
    ) -> Result<Self> {
        Self::new(broadcast_tx, cassandra, bot_cache, false)
    }

    pub async fn start(&self) -> Result<()> {
        tracing::info!(
            "🚦 Trading engine: registering instance {} and reconciling owned bots",
            self.instance_manager.get_instance_id()
        );

        // Register membership and start the heartbeat before reconciling so
        // other instances see us in the live set immediately.
        self.membership.heartbeat().await?;
        self.membership.start_heartbeat_task();

        self.reconcile().await?;
        self.start_reconcile_task();
        self.start_bot_changes_subscriber();

        // Start the main WebSocket signal processing loop
        let engine = self.clone();
        tokio::spawn(async move {
            engine.websocket_signal_loop().await;
        });

        tracing::info!("✅ Trading engine started successfully");
        Ok(())
    }

    /// Diff the desired set (HRW-owned active bots from Cassandra) against
    /// what's currently running on this instance and apply the difference.
    pub async fn reconcile(&self) -> Result<()> {
        let desired = self.bot_distributor.desired_bot_ids().await?;
        let current: std::collections::HashSet<Uuid> = {
            let active = self.active_bots.read().await;
            active.keys().copied().collect()
        };

        let to_remove: Vec<Uuid> = current.difference(&desired).copied().collect();
        let to_add: Vec<Uuid> = desired.difference(&current).copied().collect();

        tracing::info!(
            instance = %self.instance_manager.get_instance_id(),
            desired = desired.len(),
            current = current.len(),
            to_add = to_add.len(),
            to_remove = to_remove.len(),
            "reconcile: starting"
        );
        if !to_add.is_empty() {
            tracing::info!(bot_ids = ?to_add, "reconcile: bots to add");
        }
        if !to_remove.is_empty() {
            tracing::info!(bot_ids = ?to_remove, "reconcile: bots to remove");
        }

        for bot_id in &to_remove {
            if let Err(err) = self.remove_bot_internal(*bot_id).await {
                tracing::warn!("reconcile: failed to drop bot {}: {err:?}", bot_id);
            }
        }

        if !to_add.is_empty() {
            let bots = self.bot_distributor.fetch_bots(&to_add).await?;
            for bot in bots {
                if let Err(err) = self.add_bot_internal(bot).await {
                    tracing::warn!("reconcile: failed to add bot: {err:?}");
                }
            }
        }

        tracing::info!(
            "🔁 Reconciled instance {}: +{} -{} (running={})",
            self.instance_manager.get_instance_id(),
            to_add.len(),
            to_remove.len(),
            self.active_bots.read().await.len()
        );
        Ok(())
    }

    fn start_reconcile_task(&self) {
        let engine = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(
                RECONCILE_INTERVAL_SECS,
            ));
            interval.tick().await; // skip the immediate fire; we already reconciled
            loop {
                interval.tick().await;
                if let Err(err) = engine.reconcile().await {
                    tracing::warn!("periodic reconcile failed: {err:?}");
                }
            }
        });
    }

    fn start_bot_changes_subscriber(&self) {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Uuid>(256);
        let _handle = self.bot_cache.valkey().spawn_bot_changes_subscriber(tx);
        let engine = self.clone();
        tokio::spawn(async move {
            while let Some(bot_id) = rx.recv().await {
                if let Err(err) = engine.apply_bot_change(bot_id).await {
                    tracing::warn!("bot_change apply failed for {}: {err:?}", bot_id);
                }
            }
        });
    }

    /// Process a single bot lifecycle event: figure out whether this instance
    /// should now be running it, and add or remove accordingly. Idempotent.
    async fn apply_bot_change(&self, bot_id: Uuid) -> Result<()> {
        let should_own = self.bot_distributor.should_own(&bot_id).await.unwrap_or(false);
        let currently_running = self.active_bots.read().await.contains_key(&bot_id);
        tracing::info!(
            instance = %self.instance_manager.get_instance_id(),
            %bot_id,
            should_own,
            currently_running,
            "apply_bot_change: decision"
        );

        match (should_own, currently_running) {
            (true, false) => {
                match self.bot_distributor.fetch_bot(&bot_id).await? {
                    Some(bot) => {
                        tracing::info!(%bot_id, name = %bot.name, "apply_bot_change: adding bot");
                        self.add_bot_internal(bot).await?;
                    }
                    None => {
                        tracing::warn!(%bot_id, "apply_bot_change: should_own=true but bot not found in Cassandra");
                    }
                }
            }
            (false, true) => {
                tracing::info!(%bot_id, "apply_bot_change: removing bot (no longer owned)");
                self.remove_bot_internal(bot_id).await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn add_bot_internal(&self, bot: TradingBot) -> Result<()> {
        // Determine timeframe based on engine type
        let timeframe = if self.use_predefined {
            "1m".to_string() // Simple engine uses fixed 1-minute timeframe
        } else {
            bot.timeframe.clone() // Advanced engine uses bot's custom timeframe
        };

        let symbols = self.symbols_for_bot(&bot);
        let broker_type = self.parse_broker_type(&bot.broker);
        tracing::info!(
            bot_id = %bot.id,
            name = %bot.name,
            broker = %bot.broker,
            ?broker_type,
            timeframe = %timeframe,
            symbols = ?symbols,
            "add_bot_internal: configuring bot"
        );

        for symbol in symbols {
            // Create broker instance key
            let broker_key = BrokerInstanceKey {
                broker_type: broker_type.clone(),
                symbol: symbol.clone(),
                timeframe: timeframe.clone(),
            };

            // Check if broker instance already exists
            let mut broker_instances = self.broker_instances.write().await;
            let broker_exists = broker_instances.contains_key(&broker_key);

            if broker_exists {
                // Add bot to existing broker instance
                if let Some(instance) = broker_instances.get_mut(&broker_key) {
                    instance.bot_ids.push(bot.id);
                    tracing::info!(
                        bot_id = %bot.id,
                        ?broker_key,
                        "add_bot_internal: joined existing broker instance"
                    );
                }
            } else {
                // Create new broker instance
                let broker = self.create_broker_for_bot(&bot)?;
                let instance = SharedBrokerInstance {
                    key: broker_key.clone(),
                    broker,
                    bot_ids: vec![bot.id],
                    websocket_started: false,
                };
                broker_instances.insert(broker_key.clone(), instance);
                tracing::info!(
                    bot_id = %bot.id,
                    ?broker_key,
                    "add_bot_internal: created new broker instance"
                );
            }

            // Start WebSocket if not already started.
            //
            // Two paths:
            //   * Legacy (default): one WS per (broker, symbol, timeframe).
            //   * Aggregated (TIMEFRAME_AGGREGATION_ENABLED=true): one WS
            //     per (broker, symbol) at the finest active tf; higher
            //     tfs are synthesized locally by
            //     `SymbolSubscriptionManager`. The `broker_instances`
            //     map is still populated per (broker, symbol, tf) so
            //     downstream dispatch in `process_websocket_signal` works
            //     unchanged.
            if let Some(instance) = broker_instances.get_mut(&broker_key) {
                if !instance.websocket_started {
                    let venue_symbol = crate::brokers::canonical_broker_symbol(
                        instance.broker.get_type(),
                        &broker_key.symbol,
                    );

                    if self.aggregation_enabled {
                        // The manager owns WS lifecycle for this
                        // (broker, symbol). It may open a fresh WS, or
                        // attach this new derived tf to an existing
                        // base subscription, or restart the WS at a
                        // finer base — caller doesn't need to know.
                        match self
                            .symbol_subscriptions
                            .add_bot(
                                instance.broker.get_type(),
                                &venue_symbol,
                                &timeframe,
                                bot.id,
                                instance.broker.as_ref(),
                            )
                            .await
                        {
                            Ok(()) => {
                                instance.websocket_started = true;
                                tracing::info!(
                                    bot_id = %bot.id,
                                    ?broker_key,
                                    %venue_symbol,
                                    "add_bot_internal: kline ws routed through aggregator"
                                );
                            }
                            Err(err) => {
                                tracing::warn!(
                                    bot_id = %bot.id,
                                    ?broker_key,
                                    %venue_symbol,
                                    error = %err,
                                    "add_bot_internal: aggregator path failed — falling back to legacy"
                                );
                                // Fall through to legacy path below.
                                if let Err(err2) = instance
                                    .broker
                                    .start_kline_websocket(
                                        &venue_symbol,
                                        &timeframe,
                                        bot.id,
                                        self.websocket_tx.clone(),
                                    )
                                    .await
                                {
                                    tracing::error!(
                                        bot_id = %bot.id,
                                        ?broker_key,
                                        %venue_symbol,
                                        error = %err2,
                                        "add_bot_internal: legacy fallback also failed"
                                    );
                                    return Err(anyhow::anyhow!("{}", err2));
                                }
                                instance.websocket_started = true;
                            }
                        }
                    } else {
                        // Legacy path: one WS per (broker, symbol, tf).
                        match instance
                            .broker
                            .start_kline_websocket(
                                &venue_symbol,
                                &timeframe,
                                bot.id,
                                self.websocket_tx.clone(),
                            )
                            .await
                        {
                            Ok(()) => {
                                instance.websocket_started = true;
                                tracing::info!(
                                    bot_id = %bot.id,
                                    ?broker_key,
                                    %venue_symbol,
                                    "add_bot_internal: kline websocket started"
                                );
                            }
                            Err(err) => {
                                tracing::error!(
                                    bot_id = %bot.id,
                                    ?broker_key,
                                    %venue_symbol,
                                    error = %err,
                                    "add_bot_internal: kline websocket failed to start"
                                );
                                return Err(anyhow::anyhow!("{}", err));
                            }
                        }
                    }
                }
            }

            // Phase 2: calculators are now per-(broker, symbol, timeframe),
            // NOT per-bot. Only seed the calculator if this is the first
            // bot for this stream — subsequent bots reuse the same buffer.
            let stream_key = StreamKey {
                broker_type: broker_type.clone(),
                symbol: symbol.clone(),
                timeframe: timeframe.clone(),
            };
            if !self.calculators.contains_key(&stream_key) {
                match self.initialize_calculator_for_bot(&bot, &symbol, &timeframe).await {
                    Ok(calculator) => {
                        self.calculators.insert(stream_key, calculator);
                        tracing::info!(
                            bot_id = %bot.id,
                            %symbol,
                            "add_bot_internal: indicator calculator seeded from historical klines (per-stream)"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            bot_id = %bot.id,
                            %symbol,
                            error = %err,
                            "add_bot_internal: failed to seed calculator from historical klines — stream will start with empty indicators"
                        );
                    }
                }
            } else {
                // The stream was seeded by a prior bot. If THIS bot needs a
                // longer lookback than the existing buffer currently holds, the
                // shared calculator would leave this bot stuck in WARMUP (or
                // computing indicators on too little data) even though it's
                // "reusing" a populated buffer. Re-seed (with a fetch sized for
                // this bot) when the buffer is too short — fresh klines include
                // the latest bars, so nothing is lost.
                let need = Self::required_history_bars(&bot);
                let have = self
                    .calculators
                    .get(&stream_key)
                    .map(|c| c.prices.len())
                    .unwrap_or(0);
                if need > have {
                    match self.initialize_calculator_for_bot(&bot, &symbol, &timeframe).await {
                        Ok(calculator) => {
                            self.calculators.insert(stream_key, calculator);
                            tracing::info!(
                                bot_id = %bot.id,
                                %symbol,
                                need,
                                have,
                                "add_bot_internal: re-seeded shared calculator with deeper history for this bot's trend MA"
                            );
                        }
                        Err(err) => {
                            tracing::warn!(
                                bot_id = %bot.id,
                                %symbol,
                                error = %err,
                                "add_bot_internal: failed to re-seed shared calculator with deeper history — bot will warm up from live bars"
                            );
                        }
                    }
                } else {
                    tracing::debug!(
                        bot_id = %bot.id,
                        %symbol,
                        "add_bot_internal: stream calculator already seeded by a prior bot — reusing"
                    );
                }
            }
        }
        
        // Add to active bots and strategies
        let mut strategy_keys: Vec<String> = Vec::new();
        for symbol in self.symbols_for_bot(&bot) {
            let key = BotSymbolKey { bot_id: bot.id, symbol: symbol.clone() };
            self.strategies.insert(key, EnhancedTradingStrategy::new());
            strategy_keys.push(symbol);
        }
        {
            let mut active_bots = self.active_bots.write().await;
            active_bots.insert(bot.id, bot.clone());
        }
        // Bookend log so an operator searching for "bot active" can confirm
        // the whole start-up sequence (websocket + calculator seed +
        // strategy registration + active_bots insert) finished without a
        // silent gap. If indicators never appear in the frontend after this
        // line logs, the issue is downstream (the kline pipeline or the
        // INSERT into technical_indicators).
        tracing::info!(
            bot_id = %bot.id,
            name = %bot.name,
            symbols = ?strategy_keys,
            timeframe = %bot.timeframe,
            broker = %bot.broker,
            "add_bot_internal: bot ACTIVE — websocket + calculator + strategy wired"
        );

        if let Some(indicator_cfg) = bot.indicator_config.clone() {
            if let Some(ml_config) = indicator_cfg.ml_config.clone() {
                if ml_config.enabled {
                    let bot_clone = bot.clone();
                    let bot_id = bot_clone.id;
                    let strategies = self.strategies.clone();
                    let cassandra = self.cassandra.clone();
                    tokio::spawn(async move {
                        // Prefer the persisted snapshot if it's still
                        // structurally compatible with the current bot config
                        // (same feature keys, etc.) — retraining on every
                        // engine restart wastes minutes of CPU per bot.
                        let saved = load_persisted_ml_model(&cassandra, bot_id).await;
                        let model = match saved {
                            Some(snapshot) => Some(ml::MlModel::from_snapshot(snapshot)),
                            None => {
                                let bot_for_training = bot_clone.clone();
                                let cfg_for_training = indicator_cfg.clone();
                                let ml_for_training = ml_config.clone();
                                let train_result = tokio::task::spawn_blocking(move || {
                                    ml::train_model_for_bot(
                                        &bot_for_training,
                                        &cfg_for_training,
                                        &ml_for_training,
                                    )
                                })
                                .await;
                                match train_result {
                                    Ok(Ok(model)) => Some(model),
                                    Ok(Err(err)) => {
                                        tracing::warn!(
                                            "⚠️ ML training failed for bot {}: {}",
                                            bot_id,
                                            err
                                        );
                                        None
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            "⚠️ ML training task failed for bot {}: {}",
                                            bot_id,
                                            err
                                        );
                                        None
                                    }
                                }
                            }
                        };

                        if let Some(model) = model {
                            for mut entry in strategies.iter_mut() {
                                if entry.key().bot_id == bot_id {
                                    entry.value_mut().set_ml_model(model.clone());
                                }
                            }
                            tracing::info!("✅ ML model wired for bot {}", bot_id);
                        }
                    });
                }
            }
        }
        
        Ok(())
    }
    
    pub async fn remove_bot(&self, bot_id: Uuid) -> Result<()> {
        self.remove_bot_internal(bot_id).await
    }
    
    async fn remove_bot_internal(&self, bot_id: Uuid) -> Result<()> {
        let bot = {
            let mut active_bots = self.active_bots.write().await;
            active_bots.remove(&bot_id)
        };

        if let Some(bot) = bot {
            let timeframe = if self.use_predefined {
                "1m".to_string()
            } else {
                bot.timeframe.clone()
            };
            let broker_type = self.parse_broker_type(&bot.broker);
            for symbol in self.symbols_for_bot(&bot) {
                let broker_key = BrokerInstanceKey {
                    broker_type: broker_type.clone(),
                    symbol,
                    timeframe: timeframe.clone(),
                };

                let mut broker_instances = self.broker_instances.write().await;
                
                // Remove bot from broker instance
                if let Some(instance) = broker_instances.get_mut(&broker_key) {
                    instance.bot_ids.retain(|&id| id != bot_id);
                    
                    // If no more bots using this instance, remove it and stop WebSocket
                    if instance.bot_ids.is_empty() {
                        instance.broker.stop_kline_websocket(bot_id).await.map_err(|e| anyhow::anyhow!("{}", e))?;
                        broker_instances.remove(&broker_key);
                        // Also drop the shared stream calculator — no bots
                        // remain to consume its indicators. If a new bot
                        // is added later for the same (broker, symbol, tf),
                        // add_bot_internal will re-seed it from history.
                        let stream_key = StreamKey {
                            broker_type: broker_key.broker_type.clone(),
                            symbol: broker_key.symbol.clone(),
                            timeframe: broker_key.timeframe.clone(),
                        };
                        self.calculators.remove(&stream_key);
                        tracing::info!(
                            ?broker_key,
                            "remove_bot_internal: dropped broker instance and stream calculator (no remaining bots)"
                        );
                    }
                }
            }
        }

        // Remove from per-bot collections (DashMap retain is thread-safe
        // and synchronous — no .await needed). Note: calculators are now
        // per-stream, not per-bot, so we don't remove from `self.calculators`
        // here; cleanup of stream calculators with no remaining subscribers
        // is handled by the broker_instances teardown loop above (which
        // already drops the stream when its bot_ids list empties).
        self.strategies.retain(|key, _| key.bot_id != bot_id);
        self.signal_scores.retain(|key, _| key.bot_id != bot_id);
        // Drop regime hysteresis state — a fresh bot at this id should
        // re-classify from the next bar, not inherit the previous bot's
        // active regime / streak.
        self.regime_states.remove(&bot_id);

        // Release the execution lease so the bot's new owner can start trading
        // immediately rather than waiting for the TTL to lapse. Best-effort:
        // if Valkey is unreachable the lease simply expires on its own.
        self.execution_lease_checked.remove(&bot_id);
        if let Err(err) = self.membership.release_execution_lease(&bot_id).await {
            tracing::warn!(%bot_id, error = %err, "remove_bot_internal: failed to release execution lease (will expire via TTL)");
        }

        tracing::info!(%bot_id, "remove_bot_internal: bot removed");
        Ok(())
    }

    /// The bot's enabled risk-distributor config, or `None` when absent/disabled.
    /// Both the multi-pair symbol fan-out and the concurrent-trading gate key off
    /// this.
    fn risk_distribution_cfg(
        bot: &TradingBot,
    ) -> Option<&crate::trading::risk_distributor::RiskDistributionConfig> {
        bot.indicator_config
            .as_ref()
            .and_then(|c| c.risk_distribution.as_ref())
            .filter(|rd| rd.enabled)
    }

    fn symbols_for_bot(&self, bot: &TradingBot) -> Vec<String> {
        let mut symbols: Vec<String> = Vec::new();
        // Fan out to the whole watchlist when the bot is in a multi-pair mode:
        // legacy `only_best_signal` (pick the single best) OR the automatic risk
        // distributor (trade several pairs concurrently, capital-weighted).
        let multi_pair = bot.only_best_signal || Self::risk_distribution_cfg(bot).is_some();
        if multi_pair {
            if let Some(list) = bot.watchlist.clone() {
                for symbol in list {
                    if !symbols.contains(&symbol) {
                        symbols.push(symbol);
                    }
                }
            }
        }

        if symbols.is_empty() {
            symbols.push(bot.symbol.clone());
        } else if !symbols.contains(&bot.symbol) {
            symbols.insert(0, bot.symbol.clone());
        }

        symbols
    }

    /// How many historical bars the calculator must hold so EVERY lookback in
    /// this bot's config can be evaluated on the first live bar. Used to size the
    /// seed fetch — too small a seed leaves trend-gated bots stuck in WARMUP
    /// (the original "no indicators, empty history" bug) and other indicators
    /// running on too little data.
    ///
    /// Two families of fields:
    ///   * Pure bar-count windows (trend MA, vol lookback, regime window) need
    ///     exactly that many bars → used verbatim.
    ///   * Period-style indicators need a warm-up margin: Wilder ADX/ATR want
    ///     ~2*period+1 and Ichimoku wants span_b + displacement, so periods get
    ///     a `2*p + 5` margin which dominates all of these.
    ///
    /// The caller clamps the result into [200, 1000].
    fn required_history_bars(bot: &TradingBot) -> usize {
        required_history_bars_for(
            bot.indicator_config.as_ref(),
            bot.ema_long_period,
            bot.senkou_span_b_period,
            bot.bollinger_period,
        )
    }

    async fn initialize_calculator_for_bot(&self, bot: &TradingBot, symbol: &str, timeframe: &str) -> Result<TechnicalIndicatorCalculator> {
        let broker = self.create_broker_for_bot(bot)?;
        let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), symbol);

        // Seed enough history to satisfy the bot's LONGEST lookback so every
        // indicator can compute on the first live bar. The dangerous case is the
        // trend-filter MA: trend-gated presets (Drawdown Shield = 400, Balanced
        // Shield = 800, Trend Participation) are driven ENTIRELY by
        // `calculate_sma(trend_filter_ma_bars)`, which HARD-returns `None` below
        // that many bars — so with the old fixed 200-bar seed they sat in WARMUP
        // (no indicators, no trades) for the hours/days it took live bars to
        // accumulate. Other lookbacks (vol target, regime window, a long EMA,
        // donchian, etc.) degrade more gracefully but still misbehave when they
        // exceed the seed. `required_history_bars` takes the max over all of
        // them. Clamp to 1000 (the common single-request klines cap on Binance
        // et al.); curated presets top out at an 800-bar MA so one request fits.
        let warmup_bars = Self::required_history_bars(bot);
        let limit = warmup_bars.saturating_add(5).clamp(200, 1000) as u32;
        if warmup_bars > 1000 {
            tracing::warn!(
                bot_id = %bot.id,
                warmup_bars,
                "initialize_calculator_for_bot: longest lookback exceeds the 1000-bar seed cap — bot will still need live bars to warm up fully"
            );
        }

        let klines = broker.get_klines(&venue_symbol, timeframe, Some(limit)).await.map_err(|e| anyhow::anyhow!("{}", e))?;

        let mut calculator = TechnicalIndicatorCalculator::default();
        for kline in klines {
            calculator.add_price_data(kline.open, kline.close, kline.volume, kline.high, kline.low);
        }

        Ok(calculator)
    }

    /// Runtime self-heal for the "not enough history" stall. A bot whose stream
    /// calculator holds fewer bars than its longest lookback can't leave WARMUP
    /// from live bars alone for hours/days. Rather than wait, fetch the missing
    /// history from the exchange's past klines and re-seed the shared stream
    /// calculator (fresh klines include the latest closed bars, so the live bar
    /// just appended by `process_websocket_signal` is not lost). This is the
    /// per-bar guarantee behind "if the data isn't there, pull it from the past"
    /// — the startup seed in `initialize_calculator_for_bot` is only best-effort
    /// (it silently no-ops on a failed fetch, and never runs for a stream whose
    /// buffer was lost on restart or a bot created before seeding existed). Cheap
    /// (one length check) and a no-op once the buffer is deep enough, so it only
    /// pays for a fetch while genuinely short.
    async fn backfill_stream_history_if_short(
        &self,
        bot: &TradingBot,
        stream_key: &StreamKey,
        symbol: &str,
        timeframe: &str,
    ) {
        let need = Self::required_history_bars(bot);
        let have = self
            .calculators
            .get(stream_key)
            .map(|c| c.prices.len())
            .unwrap_or(0);
        if have >= need {
            return;
        }
        match self.initialize_calculator_for_bot(bot, symbol, timeframe).await {
            Ok(calculator) => {
                let filled = calculator.prices.len();
                self.calculators.insert(stream_key.clone(), calculator);
                tracing::info!(
                    bot_id = %bot.id, %symbol, need, have, filled,
                    "backfill_stream_history_if_short: pulled past klines to fill the warmup gap (runtime self-heal)"
                );
            }
            Err(err) => {
                tracing::warn!(
                    bot_id = %bot.id, %symbol, need, have, error = %err,
                    "backfill_stream_history_if_short: could not pull past klines — bot stays in warmup until the next bar"
                );
            }
        }
    }

    fn parse_broker_type(&self, broker: &str) -> BrokerType {
        match broker {
            // "binance" is an accepted alias (validate_broker allows it) → spot.
            "binance" | "binance_spot" => BrokerType::BinanceSpot,
            "binance_futures" => BrokerType::BinanceFutures,
            "coinbase" => BrokerType::Coinbase,
            "kraken" => BrokerType::Kraken,
            "kucoin" => BrokerType::KuCoin,
            "coinex" => BrokerType::CoinEx,
            "coinw" => BrokerType::CoinW,
            "mexc" => BrokerType::MEXC,
            "okx" => BrokerType::OKX,
            "pancakeswap" => BrokerType::PancakeSwap,
            "sushiswap" => BrokerType::SushiSwap,
            _ => BrokerType::BinanceSpot, // Default fallback
        }
    }

    fn create_broker_for_bot(&self, bot: &TradingBot) -> Result<Box<dyn Broker>> {
        let api_key = bot.api_key_encrypted.clone().unwrap_or_default();
        let secret_key = bot.secret_key_encrypted.clone().unwrap_or_default();
        let passphrase = bot.passphrase_encrypted.clone().unwrap_or_default();

        if self.use_predefined {
            // Simple engine with predefined demo credentials
            let broker: Box<dyn Broker> = match bot.broker.as_str() {
                "binance" | "binance_spot" => Box::new(BinanceSpotBroker::new("demo_key".to_string(), "demo_secret".to_string())),
                "binance_futures" => Box::new(BinanceFuturesBroker::new("demo_key".to_string(), "demo_secret".to_string())),
                "coinbase" => Box::new(CoinbaseBroker::new("demo_key".to_string(), "demo_secret".to_string(), "demo_passphrase".to_string())),
                "kraken" => Box::new(KrakenBroker::new("demo_key".to_string(), "demo_secret".to_string())),
                "kucoin" => Box::new(KuCoinBroker::new("demo_key".to_string(), "demo_secret".to_string(), "demo_passphrase".to_string())),
                "coinex" => Box::new(CoinExBroker::new("demo_key".to_string(), "demo_secret".to_string())),
                "coinw" => Box::new(CoinWBroker::new("demo_key".to_string(), "demo_secret".to_string())),
                "mexc" => Box::new(MexcBroker::new("demo_key".to_string(), "demo_secret".to_string())),
                "okx" => Box::new(OkxBroker::new("demo_key".to_string(), "demo_secret".to_string(), "demo_passphrase".to_string())),
                "pancakeswap" => Box::new(PancakeSwapBroker::new()),
                "sushiswap" => Box::new(SushiSwapBroker::new()),
                _ => return Err(anyhow::anyhow!("Unsupported broker for simple engine")),
            };
            Ok(broker)
        } else {
            // Advanced engine with custom credentials
            let broker: Box<dyn Broker> = match bot.broker.as_str() {
                "binance" | "binance_spot" => Box::new(BinanceSpotBroker::new(api_key, secret_key)),
                "binance_futures" => Box::new(BinanceFuturesBroker::new(api_key, secret_key)),
                "coinbase" => Box::new(CoinbaseBroker::new(api_key, secret_key, passphrase)),
                "kraken" => Box::new(KrakenBroker::new(api_key, secret_key)),
                "kucoin" => Box::new(KuCoinBroker::new(api_key, secret_key, passphrase)),
                "coinex" => Box::new(CoinExBroker::new(api_key, secret_key)),
                "coinw" => Box::new(CoinWBroker::new(api_key, secret_key)),
                "mexc" => Box::new(MexcBroker::new(api_key, secret_key)),
                "okx" => Box::new(OkxBroker::new(api_key, secret_key, passphrase)),
                "pancakeswap" => Box::new(PancakeSwapBroker::new()),
                "sushiswap" => Box::new(SushiSwapBroker::new()),
                _ => return Err(anyhow::anyhow!("Unsupported broker")),
            };
            Ok(broker)
        }
    }

    async fn websocket_signal_loop(&self) {
        let mut rx = self.websocket_tx.subscribe();
        tracing::info!(
            instance = %self.instance_manager.get_instance_id(),
            "websocket_signal_loop: started, waiting for kline signals"
        );

        loop {
            match rx.recv().await {
                Ok(signal) => {
                    if let Err(e) = self.process_websocket_signal(signal).await {
                        tracing::error!(error = %e, "websocket_signal_loop: error processing signal");
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    // Channel buffer (1000) overflowed — caller fell behind.
                    tracing::warn!(
                        skipped,
                        "websocket_signal_loop: lagged on broadcast channel"
                    );
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::error!("websocket_signal_loop: broadcast channel closed, exiting");
                    return;
                }
            }
        }
    }

    async fn process_websocket_signal(&self, signal: WebSocketSignal) -> Result<()> {
        if let Some(event_bus) = &self.event_bus {
            let payload = json!({
                "broker_type": format!("{:?}", signal.broker_type),
                "symbol": signal.symbol.clone(),
                "timeframe": signal.timeframe.clone(),
                "kline": signal.kline.clone(),
            });
            if let Err(err) = event_bus
                .publish(
                    "market.kline_closed",
                    Uuid::new_v4(),
                    None,
                    None,
                    None,
                    payload,
                )
                .await
            {
                tracing::warn!("failed to publish market kline event: {err:?}");
            }
        }

        // Find all bots that should receive this signal
        let broker_key = BrokerInstanceKey {
            broker_type: signal.broker_type.clone(),
            symbol: signal.symbol.clone(),
            timeframe: signal.timeframe.clone(),
        };

        let (bot_ids, instances_known) = {
            let broker_instances = self.broker_instances.read().await;
            let bot_ids = broker_instances
                .get(&broker_key)
                .map(|instance| instance.bot_ids.clone())
                .unwrap_or_default();
            (bot_ids, broker_instances.len())
        };

        if bot_ids.is_empty() {
            // Bumped to info so it's visible without RUST_LOG=debug — the
            // "indicators don't show" investigation needs to be able to tell
            // at-a-glance whether klines are landing but going to nobody.
            tracing::info!(
                ?broker_key,
                instances_known,
                "process_websocket_signal: kline arrived but NO bots are subscribed for this (broker, symbol, timeframe)"
            );
        } else {
            tracing::info!(
                ?broker_key,
                bots = bot_ids.len(),
                close = %signal.kline.close,
                "process_websocket_signal: dispatching kline to bot(s)"
            );
        }

        // Phase 2: update the SHARED stream calculator ONCE per kline,
        // before per-bot dispatch. Previously each bot updated its own
        // per-bot calculator — 20 bots on BTCUSDT/1m did the same buffer
        // append 20 times. Now the stream calculator absorbs the kline
        // once, and every bot reads from the same cached indicator state.
        let stream_key = StreamKey {
            broker_type: signal.broker_type.clone(),
            symbol: signal.symbol.clone(),
            timeframe: signal.timeframe.clone(),
        };
        if let Some(mut calculator) = self.calculators.get_mut(&stream_key) {
            calculator.add_price_data(
                signal.kline.open,
                signal.kline.close,
                signal.kline.volume,
                signal.kline.high,
                signal.kline.low,
            );
        } else {
            tracing::warn!(
                ?stream_key,
                "process_websocket_signal: no stream calculator — kline will not be folded into indicator buffers"
            );
        }

        // Process signal for each bot concurrently. Bots subscribed to the
        // same (broker, symbol, tf) are independent — they touch their own
        // per-bot keys in DashMap-protected maps. Running them in parallel
        // turns a 20-bot kline-tick burst from "20 × per-bot-cost"
        // sequential wall-clock into "max(per-bot-cost)" wall-clock.
        //
        // Use `FuturesUnordered` rather than `tokio::join_all` so that we
        // start polling each future immediately and propagate the first
        // error without waiting for the rest. Errors from individual bots
        // are logged but do NOT abort the others — one bad bot must not
        // poison the kline for everyone else.
        use futures::stream::{FuturesUnordered, StreamExt};
        let mut tasks: FuturesUnordered<_> = bot_ids
            .into_iter()
            .map(|bot_id| {
                let signal_ref = &signal;
                async move {
                    let result = self.process_signal_for_bot(bot_id, signal_ref).await;
                    (bot_id, result)
                }
            })
            .collect();
        while let Some((bot_id, result)) = tasks.next().await {
            if let Err(err) = result {
                tracing::warn!(
                    %bot_id,
                    error = %err,
                    "process_websocket_signal: per-bot dispatch failed (others continue)"
                );
            }
        }

        Ok(())
    }

    /// Classify the current market regime from the shared stream
    /// calculator's recent OHLC buffer, fold the result into per-bot
    /// hysteresis state, and return the bot's currently-active regime.
    ///
    /// Returns `None` when the buffer doesn't yet hold enough bars for a
    /// stable classification (mirrors `compute_features`'s minimum-window
    /// requirement). Callers should fall back to the bot's base
    /// IndicatorConfig and trade normally during warmup.
    ///
    /// This function is intentionally synchronous and pure-on-shared-state:
    /// it takes a brief DashMap shard lock on the calculator (read-only)
    /// and another on `regime_states` (one-key write). Both locks are
    /// dropped before returning, so it's safe to call inside the
    /// signal-dispatch hot path.
    fn update_regime_for_bot(
        &self,
        bot_id: Uuid,
        stream_key: &StreamKey,
        timeframe: &str,
        filter: &crate::regime::RegimeFilterConfig,
    ) -> Option<crate::regime::Regime> {
        use crate::brokers::Kline;
        use crate::regime::{
            RegimeRuntimeState, bars_per_day_for_timeframe, classify_current,
        };

        // Build a Kline window from the calculator's OHLC deques. The
        // classifier only consumes high/low/close (+ inter-bar deltas) —
        // open is unused, and open_time/close_time are only relevant for
        // historical sweeps. We synthesize timestamps from a bar index so
        // the deltas stay monotonic.
        let window_bars = filter.classification_window_bars.max(50) as usize;
        let klines: Vec<Kline> = {
            let calc = self.calculators.get(stream_key)?;
            let n = calc.prices.len();
            if n == 0 {
                return None;
            }
            let take = window_bars.min(n);
            let start = n - take;
            (start..n)
                .map(|i| Kline {
                    open_time: i as i64 * 3_600_000,
                    open: calc.opens.get(i).copied().unwrap_or(calc.prices[i]),
                    high: calc.highs.get(i).copied().unwrap_or(calc.prices[i]),
                    low: calc.lows.get(i).copied().unwrap_or(calc.prices[i]),
                    close: calc.prices[i],
                    volume: calc.volumes.get(i).copied().unwrap_or(rust_decimal::Decimal::ZERO),
                    close_time: i as i64 * 3_600_000 + 3_600_000,
                })
                .collect()
        };

        let thresholds = filter.thresholds();
        let raw = classify_current(&klines, 14, &thresholds)?;

        // Convert hysteresis_days into a bar count for this stream's
        // timeframe. 7 days @ 1h = 168 bars; @ 5m = 2016. The mapping is
        // approximate (assumes 24h trading) — close enough for crypto.
        let hysteresis_bars =
            filter.hysteresis_days.saturating_mul(bars_per_day_for_timeframe(timeframe));

        let active = match self.regime_states.get_mut(&bot_id) {
            Some(mut state) => {
                let switched = state.observe(raw, hysteresis_bars);
                if switched {
                    tracing::info!(
                        %bot_id,
                        new_regime = state.active_regime.as_str(),
                        previous_raw = state.last_raw_regime.as_str(),
                        hysteresis_bars,
                        "regime_filter: active regime switched"
                    );
                }
                state.active_regime
            }
            None => {
                // First classified bar — adopt the raw regime immediately
                // (no hysteresis on cold start). Subsequent bars enforce
                // confirmation as usual.
                let state = RegimeRuntimeState::new(raw);
                let active = state.active_regime;
                self.regime_states.insert(bot_id, state);
                tracing::info!(
                    %bot_id,
                    regime = active.as_str(),
                    "regime_filter: initial regime classified"
                );
                active
            }
        };
        Some(active)
    }

    /// At-most-one-executor gate for `bot_id`. Returns true if this instance
    /// currently holds the Valkey execution lease and may place orders.
    ///
    /// HRW ownership decides which instance *runs* a bot, but during a
    /// membership change two instances can transiently both have it in
    /// `active_bots`; the lease guarantees only one of them trades. Results are
    /// cached locally for `EXECUTION_LEASE_RECHECK_SECS` to keep Valkey load
    /// flat under fast streams.
    ///
    /// On a Valkey error we cannot prove sole ownership. Default is fail-open —
    /// we only reach here because reconcile believes this instance owns the bot,
    /// and halting all trading on a transient cache blip is worse than the rare
    /// tail of a Valkey outage coinciding with a rebalance. Operators who prefer
    /// to halt trading instead can set `EXECUTION_LEASE_STRICT=true`.
    /// Release every execution lease this instance currently holds. Called on
    /// graceful shutdown so a redeploy fails over to the surviving replica
    /// immediately rather than waiting out the lease TTL.
    pub async fn release_all_leases(&self) {
        let bot_ids: Vec<Uuid> = self
            .execution_lease_checked
            .iter()
            .map(|entry| *entry.key())
            .collect();
        let count = bot_ids.len();
        for bot_id in bot_ids {
            let _ = self.membership.release_execution_lease(&bot_id).await;
        }
        self.execution_lease_checked.clear();
        if count > 0 {
            tracing::info!(count, "released execution leases on shutdown");
        }
    }

    async fn may_execute(&self, bot_id: Uuid) -> bool {
        if let Some(last) = self.execution_lease_checked.get(&bot_id) {
            if last.elapsed().as_secs() < EXECUTION_LEASE_RECHECK_SECS {
                return true;
            }
        }
        match self
            .membership
            .acquire_execution_lease(&bot_id, EXECUTION_LEASE_TTL_SECS)
            .await
        {
            Ok(true) => {
                self.execution_lease_checked
                    .insert(bot_id, std::time::Instant::now());
                true
            }
            Ok(false) => {
                self.execution_lease_checked.remove(&bot_id);
                tracing::debug!(
                    %bot_id,
                    instance = %self.instance_manager.get_instance_id(),
                    "may_execute: another instance holds the execution lease — skipping"
                );
                false
            }
            Err(err) => {
                let strict = std::env::var("EXECUTION_LEASE_STRICT")
                    .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                    .unwrap_or(false);
                tracing::warn!(
                    %bot_id,
                    error = %err,
                    strict,
                    "may_execute: execution-lease check failed"
                );
                !strict
            }
        }
    }

    async fn process_signal_for_bot(&self, bot_id: Uuid, signal: &WebSocketSignal) -> Result<()> {
        // Distributed safety gate: only the lease-holding instance processes
        // signals (and therefore places trades) for this bot. Prevents
        // duplicate execution when 2+ replicas transiently share a bot during a
        // membership rebalance. Checked before any work so non-owners exit fast.
        if !self.may_execute(bot_id).await {
            return Ok(());
        }

        let mut bot = {
            let active_bots = self.active_bots.read().await;
            match active_bots.get(&bot_id) {
                Some(bot) => bot.clone(),
                None => return Ok(()), // Bot no longer active
            }
        };

        // Grid bots take a completely different path — no indicator strategy, no signal scoring.
        if matches!(bot_type_of(&bot), Some("grid")) {
            if let Err(err) = self.process_grid_for_bot(&bot, signal.kline.close).await {
                tracing::warn!("grid tick failed for bot {}: {err:?}", bot.id);
            }
            return Ok(());
        }

        // Cash-and-carry funding-yield bots are delta-neutral (long spot / short
        // perp) — also not a signal-scoring strategy. The handler hard-gates live
        // execution until the dual-leg coordinator is validated.
        if matches!(bot_type_of(&bot), Some("cash_carry")) {
            if let Err(err) = self.process_cash_carry_for_bot(&bot, signal.kline.close).await {
                tracing::warn!("cash_carry tick failed for bot {}: {err:?}", bot.id);
            }
            return Ok(());
        }

        // Funding-fade bots are directional (fade the funding z-score) — the
        // platform's one validated return edge. The handler hard-gates live
        // execution (paper-only) until the live-order integration gate clears.
        if matches!(bot_type_of(&bot), Some("funding_fade")) {
            if let Err(err) = self.process_funding_fade_for_bot(&bot).await {
                tracing::warn!("funding_fade tick failed for bot {}: {err:?}", bot.id);
            }
            return Ok(());
        }

        let key = BotSymbolKey {
            bot_id,
            symbol: signal.symbol.clone(),
        };

        // Phase 2: the stream calculator was already updated with this
        // kline's data by `process_websocket_signal` BEFORE dispatching.
        // We just need to look it up by stream key and pass a RefMut
        // into strategy.analyze.
        let stream_key = StreamKey {
            broker_type: signal.broker_type.clone(),
            symbol: signal.symbol.clone(),
            timeframe: signal.timeframe.clone(),
        };

        // Runtime self-heal: if this stream's calculator holds fewer bars than
        // the bot's longest lookback needs, pull the missing history from the
        // exchange's PAST klines now instead of leaving the bot stuck in WARMUP
        // for hours/days while live bars trickle in (the trend-gated 400/800-bar
        // shields are the worst case — they trade NOTHING until the MA exists).
        // This is the per-bar counterpart to the best-effort startup seed; it
        // covers bots created before seeding existed, a failed startup fetch, or
        // a buffer lost on restart. A no-op (one length check) once the buffer is
        // full, so it only costs a fetch while genuinely short.
        self.backfill_stream_history_if_short(&bot, &stream_key, &signal.symbol, &signal.timeframe)
            .await;

        // Two-sided slow-trend gate (the validated "Drawdown Shield"). When
        // `indicator_config.trend_filter_ma_bars` is set, the bot is driven
        // ENTIRELY by the trend: fully long (vol-target sized) above the SMA of
        // that many bars, in cash below it. The only trades are the cross-up
        // (buy) and cross-down (sell); every other bar holds. The indicator
        // strategy does NOT run for these bots — that's what makes live behaviour
        // reproduce the hold-above / cash-below overlay that was walk-forward-
        // validated, instead of churning on indicator signals. Bots without
        // `trend_filter_ma_bars` skip this block entirely (unchanged behaviour).
        if let Some(n) = bot
            .indicator_config
            .as_ref()
            .and_then(|c| c.trend_filter_ma_bars)
            .filter(|n| *n >= 2)
        {
            // Compute the SMA in a tight block so the DashMap guard drops before
            // any .await (holding it across await risks a shard-cycle deadlock).
            let sma = self
                .calculators
                .get(&stream_key)
                .and_then(|c| c.calculate_sma(n));
            match sma {
                None => {
                    // warmup: not enough history → stay flat, no trade. Record it
                    // so the bot isn't silent while it accumulates the trend MA.
                    self.record_decision(
                        bot_id,
                        true,
                        DecisionRecord::new(
                            decision_log::action::WARMUP,
                            format!(
                                "Warming up — collecting price history for the {n}-bar trend MA before this bot can trade"
                            ),
                            &signal.symbol,
                            signal.kline.close,
                        ),
                    )
                    .await;
                    return Ok(());
                }
                Some(sma) => {
                    let above = signal.kline.close >= sma;

                    // Balanced Shield: partial de-risk. With `trend_below_exposure`
                    // = k in (0,1], the bot targets a FULL position above the trend
                    // and a k-fraction position below it (instead of all-cash). We
                    // rebalance to the target only on trend crossings (and first
                    // sighting), trading just the delta — restart-safe and low-
                    // turnover. k == 0 / None falls through to the binary
                    // Drawdown-Shield path below (unchanged, validated).
                    let k = bot
                        .indicator_config
                        .as_ref()
                        .and_then(|c| c.trend_below_exposure)
                        .unwrap_or(0.0)
                        .clamp(0.0, 1.0);
                    if k > 0.0 {
                        let now_below = !above;
                        let pct = (k * 100.0).round() as i64;
                        if self.trend_gate_cash.get(&bot_id).map(|v| *v) != Some(now_below) {
                            let target = if above { 1.0 } else { k };
                            tracing::info!(%bot_id, close = %signal.kline.close, sma = %sma, bars = n, target,
                                "balanced shield: trend crossing — rebalancing to target exposure");
                            let reason = if above {
                                format!("Price reclaimed the {n}-bar trend MA — rebalancing to a FULL position")
                            } else {
                                format!("Price fell below the {n}-bar trend MA — de-risking to {pct}% exposure")
                            };
                            match crate::trading::execution::rebalance_to_target_weight_for_bot(
                                &self.cassandra,
                                bot.user_id,
                                bot.id,
                                target,
                            )
                            .await
                            {
                                Ok(_) => {
                                    self.trend_gate_cash.insert(bot_id, now_below);
                                    self.record_decision(
                                        bot_id,
                                        false,
                                        DecisionRecord::new(decision_log::action::REBALANCE, reason, &signal.symbol, signal.kline.close)
                                            .with_trend(sma, above),
                                    )
                                    .await;
                                }
                                Err(err) => {
                                    tracing::error!(%bot_id, error = ?err, "balanced shield: rebalance failed — will retry next crossing eval");
                                    self.record_decision(
                                        bot_id,
                                        false,
                                        DecisionRecord::new(
                                            decision_log::action::ERROR,
                                            format!("Rebalance to target exposure failed ({err}); will retry on the next crossing"),
                                            &signal.symbol,
                                            signal.kline.close,
                                        )
                                        .with_trend(sma, above),
                                    )
                                    .await;
                                }
                            }
                        } else {
                            // Already at the target exposure for this side of the
                            // trend — the resting state. Heartbeat so the user sees
                            // the bot is alive and why it's holding.
                            let reason = if above {
                                format!("Holding a full position — price is above the {n}-bar trend MA")
                            } else {
                                format!("Holding {pct}% exposure — price is below the {n}-bar trend MA")
                            };
                            self.record_decision(
                                bot_id,
                                true,
                                DecisionRecord::new(decision_log::action::HOLD, reason, &signal.symbol, signal.kline.close)
                                    .with_trend(sma, above),
                            )
                            .await;
                        }
                        return Ok(()); // gate-driven bot: indicator strategy never runs
                    }

                    // The in-cash flag lives only in memory. On the first bar we
                    // see this bot in this process (e.g. after a restart) the map
                    // is empty — reconstruct the flag from the live account rather
                    // than assuming cash, or a bot that is already holding would
                    // re-enter and DOUBLE its position. On a read error, skip this
                    // bar and retry next tick (never guess "flat").
                    let in_cash = match self.trend_gate_cash.get(&bot_id).map(|v| *v) {
                        Some(v) => v,
                        None => match crate::trading::execution::trend_gate_is_holding(
                            &self.cassandra,
                            bot.user_id,
                            bot.id,
                            signal.kline.close,
                        )
                        .await
                        {
                            Ok(holding) => {
                                let derived = !holding;
                                self.trend_gate_cash.insert(bot_id, derived);
                                derived
                            }
                            Err(err) => {
                                tracing::warn!(%bot_id, error = ?err,
                                    "trend gate: cannot derive in-cash state from account — skipping bar, will retry");
                                return Ok(());
                            }
                        },
                    };
                    match trend_gate_action(above, in_cash) {
                        TrendGateAction::Enter => {
                            tracing::info!(%bot_id, close = %signal.kline.close, sma = %sma, bars = n,
                                "trend gate: price above trend MA & flat — entering full (vol-target) position");
                            // Only commit the state transition once the order
                            // succeeds — otherwise a failed buy would leave the
                            // gate believing it holds, suppressing the retry.
                            match crate::trading::execute_market_order_for_bot(
                                &self.cassandra,
                                bot.user_id,
                                bot.id,
                                crate::brokers::traits::OrderSide::Buy,
                            )
                            .await
                            {
                                Ok(_) => {
                                    self.trend_gate_cash.insert(bot_id, false);
                                    self.record_decision(
                                        bot_id,
                                        false,
                                        DecisionRecord::new(
                                            decision_log::action::ENTER,
                                            format!("Price rose above the {n}-bar trend MA — entering a full position"),
                                            &signal.symbol,
                                            signal.kline.close,
                                        )
                                        .with_trend(sma, true),
                                    )
                                    .await;
                                }
                                Err(err) => {
                                    tracing::error!(%bot_id, error = ?err, "trend gate: entry buy failed — staying flat, will retry");
                                    self.record_decision(
                                        bot_id,
                                        false,
                                        DecisionRecord::new(
                                            decision_log::action::ERROR,
                                            format!("Entry buy failed ({err}); staying flat and will retry next bar"),
                                            &signal.symbol,
                                            signal.kline.close,
                                        )
                                        .with_trend(sma, true),
                                    )
                                    .await;
                                }
                            }
                        }
                        TrendGateAction::Exit => {
                            tracing::info!(%bot_id, close = %signal.kline.close, sma = %sma, bars = n,
                                "trend gate: price below trend MA — exiting to cash");
                            // Only mark in-cash once the exit actually completes
                            // (Ok(None) = already flat counts as success). A failed
                            // close must leave the flag holding so the next bar
                            // retries instead of stranding an open position.
                            match crate::trading::execute_full_exit_for_bot(
                                &self.cassandra,
                                bot.user_id,
                                bot.id,
                            )
                            .await
                            {
                                Ok(_) => {
                                    self.trend_gate_cash.insert(bot_id, true);
                                    self.record_decision(
                                        bot_id,
                                        false,
                                        DecisionRecord::new(
                                            decision_log::action::EXIT,
                                            format!("Price dropped below the {n}-bar trend MA — exiting to cash to protect capital"),
                                            &signal.symbol,
                                            signal.kline.close,
                                        )
                                        .with_trend(sma, false),
                                    )
                                    .await;
                                }
                                Err(err) => {
                                    tracing::error!(%bot_id, error = ?err, "trend gate: exit-to-cash failed — staying in position, will retry");
                                    self.record_decision(
                                        bot_id,
                                        false,
                                        DecisionRecord::new(
                                            decision_log::action::ERROR,
                                            format!("Exit-to-cash failed ({err}); still holding and will retry next bar"),
                                            &signal.symbol,
                                            signal.kline.close,
                                        )
                                        .with_trend(sma, false),
                                    )
                                    .await;
                                }
                            }
                        }
                        TrendGateAction::Hold => {
                            // Resting state — heartbeat so the bot isn't silent
                            // between crossings (which can be weeks apart).
                            let reason = if in_cash {
                                format!("Holding cash — price is below the {n}-bar trend MA")
                            } else {
                                format!("Holding the position — price is above the {n}-bar trend MA")
                            };
                            self.record_decision(
                                bot_id,
                                true,
                                DecisionRecord::new(decision_log::action::HOLD, reason, &signal.symbol, signal.kline.close)
                                    .with_trend(sma, above),
                            )
                            .await;
                        }
                    }
                    // Gate-driven bot: the indicator strategy never runs.
                    return Ok(());
                }
            }
        }

        // Regime filter — adaptive per-bar strategy swap. When the bot's
        // `indicator_config.regime_filter.enabled` is true, classify the
        // current market regime from the shared calculator's recent bars,
        // apply hysteresis, and either:
        //   • Skip this bar (return Ok) if the active regime is flagged
        //     non-trading — the bot holds cash.
        //   • Swap `bot.indicator_config` for the regime's override (if
        //     the user provided one). The downstream `strategy.analyze`
        //     clones `bot.indicator_config` at strategies.rs:216, so the
        //     swap takes effect for this bar without touching the
        //     persisted bot.
        // Bots without `regime_filter.enabled` skip this block entirely.
        if let Some(base_cfg) = bot.indicator_config.as_ref() {
            if let Some(filter) = base_cfg.regime_filter.clone() {
                if filter.enabled {
                    let active_regime = self.update_regime_for_bot(
                        bot_id,
                        &stream_key,
                        &signal.timeframe,
                        &filter,
                    );
                    if let Some(regime) = active_regime {
                        if filter.non_trading_regimes().contains(&regime) {
                            tracing::trace!(
                                %bot_id,
                                regime = regime.as_str(),
                                "process_signal_for_bot: regime is non-trading — holding cash"
                            );
                            self.record_decision(
                                bot_id,
                                true,
                                DecisionRecord::new(
                                    decision_log::action::REGIME_HOLD,
                                    format!(
                                        "Market regime is '{}', which this bot treats as non-trading — holding cash",
                                        regime.as_str()
                                    ),
                                    &signal.symbol,
                                    signal.kline.close,
                                ),
                            )
                            .await;
                            return Ok(());
                        }
                    }
                }
            }
        }

        // Generate trading signal. Hold the stream calculator's RefMut
        // and the strategy's RefMut at the same time (different DashMaps,
        // so different shard locks — no deadlock risk). Drop both before
        // any .await.
        let trading_signal = {
            if let (Some(mut strategy), Some(mut calculator)) = (
                self.strategies.get_mut(&key),
                self.calculators.get_mut(&stream_key),
            ) {
                Some(strategy.analyze(
                    &bot,
                    &mut *calculator,
                    signal.kline.open,
                    signal.kline.close,
                    signal.kline.volume,
                    signal.kline.high,
                    signal.kline.low,
                ))
            } else {
                tracing::warn!(
                    %bot_id,
                    symbol = %signal.symbol,
                    ?stream_key,
                    "process_signal_for_bot: missing strategy or stream calculator — no signal generated"
                );
                None
            }
        };
        if let Some(s) = trading_signal.as_ref() {
            tracing::debug!(
                %bot_id,
                symbol = %signal.symbol,
                recommendation = %s.recommendation,
                confidence = %s.confidence,
                "process_signal_for_bot: strategy emitted signal"
            );
        }

        // Capture the strategy-path outcome so we can journal it ONCE below,
        // after the indicator snapshot is extracted — that way the row carries
        // the indicator values the decision was actually based on. Gate-driven
        // bots already returned above and never reach here.
        let mut strat_action = decision_log::action::NO_SIGNAL;
        let mut strat_reason =
            "No signal this bar — the strategy or market-data stream isn't ready yet".to_string();
        let mut strat_signal: Option<(String, Decimal)> = None;

        // Execute trade if signal is strong enough
        if let Some(trading_signal) = trading_signal.as_ref() {
            if let Some(event_bus) = &self.event_bus {
                let payload = json!({
                    "bot_id": bot.id,
                    "symbol": signal.symbol.clone(),
                    "price": signal.kline.close,
                    "volume": signal.kline.volume,
                    "recommendation": trading_signal.recommendation.clone(),
                    "confidence": trading_signal.confidence,
                    "buy_strength": trading_signal.buy_strength,
                    "sell_strength": trading_signal.sell_strength,
                    "reasons": trading_signal.reasons.clone(),
                });
                if let Err(err) = event_bus
                    .publish(
                        "strategy.signal_generated",
                        Uuid::new_v4(),
                        Some(bot.user_id),
                        None,
                        None,
                        payload,
                    )
                    .await
                {
                    tracing::warn!(
                        "failed to publish strategy signal event for bot {}: {err:?}",
                        bot.id
                    );
                }
            }
            // Decide trade eligibility WITHOUT holding the DashMap ref across
            // the .await on should_execute_for_symbol() (that fn itself
            // acquires signal_scores, so holding strategies here would also
            // risk a shard-cycle deadlock).
            let strategy_says_execute = self
                .strategies
                .get(&key)
                .map(|strategy| strategy.should_execute_trade(&trading_signal, &bot))
                .unwrap_or(false);

            let symbol_gate_ok = strategy_says_execute
                && self.should_execute_for_symbol(&bot, &signal.symbol, &trading_signal).await;

            tracing::info!(
                %bot_id,
                symbol = %signal.symbol,
                recommendation = %trading_signal.recommendation,
                confidence = %trading_signal.confidence,
                strategy_says_execute,
                symbol_gate_ok,
                will_trade = symbol_gate_ok,
                "process_signal_for_bot: trade decision — will_trade=true means execute_trade is invoked; false means the signal was generated but suppressed (recommendation HOLD, confidence too low, or only_best_signal gate)"
            );

            // Record the signal + a plain-language verdict for the journal.
            strat_signal = Some((
                trading_signal.recommendation.clone(),
                trading_signal.confidence,
            ));
            let detail = trading_signal.reasons.first().cloned().unwrap_or_default();
            if symbol_gate_ok {
                strat_action = decision_log::action::TRADE;
                strat_reason =
                    format!("{} signal cleared all gates — placing order", trading_signal.recommendation);
            } else {
                strat_action = decision_log::action::SUPPRESSED;
                strat_reason = if trading_signal.recommendation.eq_ignore_ascii_case("HOLD") {
                    "Strategy recommends HOLD — no trade this bar".to_string()
                } else if !strategy_says_execute {
                    format!(
                        "{} signal too weak to act on (below the strategy's execution threshold)",
                        trading_signal.recommendation
                    )
                } else {
                    format!(
                        "{} signal generated but suppressed by the best-signal / symbol gate",
                        trading_signal.recommendation
                    )
                };
                if !detail.is_empty() {
                    strat_reason.push_str(&format!(" — {detail}"));
                }
            }

            if symbol_gate_ok {
                match self
                    .execute_trade(&bot, &signal.symbol, &trading_signal, signal.kline.close)
                    .await?
                {
                    // Order was placed (or failed at the broker) — keep the TRADE
                    // verdict the gate already recorded.
                    TradeOutcome::Placed | TradeOutcome::Failed => {}
                    // The spot position gate vetoed the order after the fact, so
                    // correct the journal verdict from TRADE to a precise reason
                    // instead of claiming an order was placed.
                    TradeOutcome::SuppressedFlat => {
                        strat_action = decision_log::action::SUPPRESSED;
                        strat_reason = format!(
                            "{} signal but the bot holds no position to close — a spot bot can't sell what it doesn't own",
                            trading_signal.recommendation
                        );
                    }
                    TradeOutcome::SuppressedInPosition => {
                        strat_action = decision_log::action::SUPPRESSED;
                        strat_reason = format!(
                            "{} signal but the bot is already in position — holding rather than stacking another buy",
                            trading_signal.recommendation
                        );
                    }
                }
            }
        }

        // Broadcast technical indicators. Pattern: take a synchronous
        // snapshot under the DashMap guard (in a tight block) so the
        // guard drops before we hit the .await inside the broadcast,
        // which writes to Cassandra and sends to a broadcast channel.
        // Holding the guard across that await could deadlock with another
        // task touching the same DashMap shard.
        let snapshot = {
            // Use the SHARED stream calculator (Phase 2). All bots on the
            // same stream see the same indicator state, so the broadcast
            // payload is consistent across bots and computed once per
            // kline rather than per bot.
            self.calculators.get_mut(&stream_key).map(|mut calculator| {
                Self::extract_indicator_snapshot(&bot, &mut *calculator, signal.kline.close)
            })
        };
        match &snapshot {
            Some(snap) => tracing::info!(
                %bot_id,
                symbol = %signal.symbol,
                rsi = %snap.rsi,
                macd = %snap.macd_line,
                short_ema = %snap.short_ema,
                "process_signal_for_bot: indicator snapshot extracted"
            ),
            None => tracing::warn!(
                %bot_id,
                symbol = %signal.symbol,
                "process_signal_for_bot: no calculator → no indicator snapshot to broadcast (frontend will see empty values)"
            ),
        }
        // Journal the strategy-path decision with the indicators it was based
        // on. TRADE is always written; HOLD/SUPPRESSED/NO_SIGNAL are collapsed
        // to a heartbeat so an idle indicator bot shows "still evaluating, here
        // is the latest read" without a row every candle.
        {
            let mut rec =
                DecisionRecord::new(strat_action, strat_reason, &signal.symbol, signal.kline.close);
            if let Some((recommendation, confidence)) = strat_signal {
                rec = rec.with_signal(recommendation, confidence);
            }
            if let Some(snap) = snapshot.as_ref() {
                rec = rec.with_indicators(snap.rsi, snap.macd_line, snap.short_ema, snap.vwap);
            }
            let collapsible = strat_action != decision_log::action::TRADE;
            self.record_decision(bot_id, collapsible, rec).await;
        }

        if let Some(snapshot) = snapshot {
            self.broadcast_technical_indicators(
                &bot,
                &signal.symbol,
                snapshot,
                signal.kline.close,
                trading_signal.as_ref(),
            )
            .await?;
        }

        Ok(())
    }

    async fn execute_trade(&self, bot: &TradingBot, symbol: &str, signal: &crate::trading::strategies::TradingSignal, current_price: Decimal) -> Result<TradeOutcome> {
        let side = match signal.recommendation.as_str() {
            "BUY" | "STRONG_BUY" => "BUY",
            "SELL" | "STRONG_SELL" => "SELL",
            _ => return Ok(TradeOutcome::Placed),
        };

        let order_side = match side {
            "BUY" => crate::brokers::traits::OrderSide::Buy,
            "SELL" => crate::brokers::traits::OrderSide::Sell,
            _ => return Ok(TradeOutcome::Placed),
        };

        // Position-aware gate for long-only SPOT bots. Without it the engine
        // fired a market order on every signal regardless of what the bot held,
        // so a trend-follower stuck in a downtrend (MACD < 0 → SELL every bar)
        // placed an endless stream of SELLs — in sim mode each one was recorded
        // as a FILLED trade with $0 realized PnL (no BUY cost basis to match),
        // which is exactly the "60 SELLs, all +$0.00" history on the dashboard.
        // The fix: a spot SELL may only *close* a held long (sized to the held
        // quantity so the round-trip realizes real PnL), and a spot BUY is
        // suppressed while already in position so buys don't stack. Futures/perp
        // bots are exempt — there a SELL legitimately opens a short.
        let mut quantity_override: Option<Decimal> = None;
        if crate::trading::execution::is_long_only_spot(&bot.broker, bot.leverage) {
            let held = crate::trading::trade_recording::net_open_position_quantity(
                &self.cassandra,
                bot.id,
            )
            .await
            .unwrap_or_else(|err| {
                // Fail closed on a position-read error: treat the bot as flat so
                // we never place an unbacked SELL we can't verify.
                tracing::warn!(
                    bot_id = %bot.id, error = ?err,
                    "execute_trade: could not read net position — treating bot as flat (fail-closed)"
                );
                Decimal::ZERO
            });
            // Dust floor: a sub-$1 residual must not count as "holding".
            let holding = held * current_price > Decimal::ONE;
            match order_side {
                crate::brokers::traits::OrderSide::Sell if !holding => {
                    tracing::info!(
                        bot_id = %bot.id, symbol = %symbol, %held,
                        "execute_trade: SELL suppressed — spot bot holds no position to close"
                    );
                    return Ok(TradeOutcome::SuppressedFlat);
                }
                crate::brokers::traits::OrderSide::Sell => {
                    // Close the full held position so PnL realizes cleanly.
                    quantity_override = Some(held);
                }
                crate::brokers::traits::OrderSide::Buy if holding => {
                    tracing::info!(
                        bot_id = %bot.id, symbol = %symbol, %held,
                        "execute_trade: BUY suppressed — spot bot already in position (not stacking)"
                    );
                    return Ok(TradeOutcome::SuppressedInPosition);
                }
                _ => {}
            }
        }

        // Use tracing (async-friendly via the subscriber's background flush)
        // rather than println! (synchronous OS write that blocks the executor
        // thread inside the per-bot dispatch hot path).
        tracing::info!(
            bot_id = %bot.id,
            bot_name = %bot.name,
            symbol = %symbol,
            side,
            price = %current_price,
            close_quantity = ?quantity_override,
            "executing trade"
        );
        // Target the pair that fired the signal. For single-pair / legacy bots
        // this equals `bot.symbol`; for multi-pair (risk-distributor) bots it
        // routes the order to the active watchlist pair.
        let symbol_override = (!symbol.eq_ignore_ascii_case(&bot.symbol)).then(|| symbol.to_string());
        match crate::trading::execute_market_order_for_bot_symbol(
            &self.cassandra,
            bot.user_id,
            bot.id,
            symbol_override,
            order_side,
            quantity_override,
        )
        .await
        {
            Ok(resp) => {
                tracing::info!(
                    bot_id = %bot.id,
                    side,
                    order_id = %resp.id,
                    filled_quantity = %resp.filled_quantity,
                    status = ?resp.status,
                    "execute_trade: order completed — see record_bot_trade log for trading_history write"
                );
                Ok(TradeOutcome::Placed)
            }
            Err(err) => {
                // Don't abort the signal loop on a single failed trade; log it
                // loudly so the operator can see WHY no history row appeared
                // (risk denial, broker rejection, market-data failure, etc.).
                tracing::error!(
                    bot_id = %bot.id,
                    side,
                    error = ?err,
                    "execute_trade: order FAILED — no trading_history row written for this signal"
                );
                Ok(TradeOutcome::Failed)
            }
        }
    }

    async fn should_execute_for_symbol(
        &self,
        bot: &TradingBot,
        symbol: &str,
        signal: &crate::trading::strategies::TradingSignal,
    ) -> bool {
        // Automatic risk distributor: trade EVERY watchlist pair concurrently
        // (each order is sized to that pair's capital weight), rather than the
        // `only_best_signal` winner-take-all gate. Optionally cap how many pairs
        // may hold a position at once via `max_concurrent_pairs`.
        if let Some(rd) = Self::risk_distribution_cfg(bot) {
            let is_buy = matches!(
                signal.recommendation.as_str(),
                "BUY" | "STRONG_BUY" | "WEAK_BUY"
            );
            // Exits are never gated — always allow a pair to close.
            if !is_buy {
                return true;
            }
            if let Some(max) = rd.max_concurrent_pairs.filter(|m| *m >= 1) {
                match crate::trading::execution::held_watchlist_pairs(
                    &self.cassandra,
                    bot.user_id,
                    bot.id,
                )
                .await
                {
                    Ok(held) => {
                        let already_here = held.iter().any(|s| s.eq_ignore_ascii_case(symbol));
                        if !already_here && held.len() >= max {
                            tracing::info!(
                                bot_id = %bot.id, symbol = %symbol, held = held.len(), max,
                                "risk distributor: max_concurrent_pairs reached — suppressing new pair entry"
                            );
                            return false;
                        }
                    }
                    Err(err) => {
                        // Fail closed: if we can't confirm how many pairs are
                        // open, don't risk exceeding the cap with a new entry.
                        tracing::warn!(
                            bot_id = %bot.id, symbol = %symbol, error = ?err,
                            "risk distributor: could not count held pairs — suppressing new entry (fail-closed)"
                        );
                        return false;
                    }
                }
            }
            return true;
        }

        if !bot.only_best_signal {
            return true;
        }

        let is_buy = matches!(
            signal.recommendation.as_str(),
            "BUY" | "STRONG_BUY" | "WEAK_BUY"
        );
        if !is_buy {
            return true;
        }

        let score = signal.confidence;
        let key = BotSymbolKey {
            bot_id: bot.id,
            symbol: symbol.to_string(),
        };
        // Sync upsert — DashMap's `insert` does not require .await.
        self.signal_scores.insert(key.clone(), score);

        // Scan the bot's watchlist for the best score. Each `get` acquires
        // and releases a per-shard read lock, so we don't hold any guard
        // across the loop iterations.
        let mut best = score;
        for sym in self.symbols_for_bot(bot) {
            let check_key = BotSymbolKey {
                bot_id: bot.id,
                symbol: sym,
            };
            if let Some(value) = self.signal_scores.get(&check_key) {
                if *value > best {
                    best = *value;
                }
            }
        }

        score >= best
    }

    /// Owned snapshot of indicator values for broadcast.
    /// Built by `extract_indicator_snapshot` while holding the DashMap
    /// RefMut briefly, then passed to `broadcast_technical_indicators`
    /// which can safely await without holding any DashMap guard.
    fn extract_indicator_snapshot(
        bot: &TradingBot,
        calculator: &mut TechnicalIndicatorCalculator,
        current_price: Decimal,
    ) -> IndicatorSnapshot {
        let (macd_line, signal_line, _histogram) = calculator
            .calculate_macd(12, 26, 9)
            .unwrap_or((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
        let vwap = calculator.calculate_vwap().unwrap_or(current_price);
        let volume = calculator.volumes.back().copied().unwrap_or(Decimal::from(1000));
        let rsi = calculator.calculate_rsi(14).unwrap_or(Decimal::from(50));
        let short_ema = calculator
            .calculate_ema(bot.ema_short_period as usize)
            .unwrap_or(current_price);
        IndicatorSnapshot {
            macd_line,
            signal_line,
            vwap,
            volume,
            rsi,
            short_ema,
        }
    }

    /// Heartbeat interval (seconds) for collapsing repeated resting decisions
    /// in the journal. Override with `DECISION_HEARTBEAT_SECS`; default 15 min.
    fn decision_heartbeat_secs() -> u64 {
        static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        *V.get_or_init(|| {
            std::env::var("DECISION_HEARTBEAT_SECS")
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|n| *n > 0)
                .unwrap_or(900)
        })
    }

    /// Whether a *collapsible* decision should be written this bar. Always true
    /// on the first sighting of a bot or when the action differs from the last
    /// one we logged (a state change); otherwise only once the heartbeat
    /// interval has elapsed. Non-collapsible actions bypass this entirely.
    fn decision_due(&self, bot_id: Uuid, action: &'static str) -> bool {
        match self.decision_last.get(&bot_id) {
            None => true,
            Some(entry) => {
                let (last_instant, last_action) = *entry;
                last_action != action
                    || last_instant.elapsed()
                        >= std::time::Duration::from_secs(Self::decision_heartbeat_secs())
            }
        }
    }

    /// Record one decision to the journal (`bot_decision_log`). When
    /// `collapsible` is true the write is throttled by [`Self::decision_due`]
    /// so long unchanged HOLD/WARMUP/SUPPRESSED runs become a periodic
    /// heartbeat instead of one row per candle. State-changing actions
    /// (ENTER/EXIT/REBALANCE/TRADE/ERROR) pass `collapsible = false` and are
    /// always written. A failed write is logged, never propagated — the
    /// journal must never affect a trading decision.
    async fn record_decision(
        &self,
        bot_id: Uuid,
        collapsible: bool,
        rec: crate::trading::decision_log::DecisionRecord,
    ) {
        if collapsible && !self.decision_due(bot_id, rec.action) {
            return;
        }
        // Update the heartbeat timer for every write (collapsible or not) so a
        // resting decision that follows a trade re-starts its interval cleanly.
        self.decision_last
            .insert(bot_id, (std::time::Instant::now(), rec.action));
        if let Err(e) =
            crate::trading::decision_log::write_decision(&self.cassandra, bot_id, &rec).await
        {
            tracing::warn!(
                %bot_id,
                action = rec.action,
                error = ?e,
                "decision_log: write failed — the activity feed will miss this bar"
            );
        }
    }

    async fn broadcast_technical_indicators(
        &self,
        bot: &TradingBot,
        symbol: &str,
        snapshot: IndicatorSnapshot,
        current_price: Decimal,
        signal: Option<&TradingSignal>,
    ) -> Result<()> {
        let IndicatorSnapshot {
            macd_line,
            signal_line,
            vwap,
            volume,
            rsi,
            short_ema,
        } = snapshot;
        let upper_band = current_price * Decimal::new(102, 2);
        let lower_band = current_price * Decimal::new(98, 2);
        let tenkan_sen = current_price;
        let kijun_sen = current_price;
        let senkou_span_a = current_price;
        let senkou_span_b = current_price;
        let trading_signal = signal.cloned().unwrap_or_else(TradingSignal::new);
        let timestamp = chrono::Utc::now();

        let insert_q = r#"
            INSERT INTO technical_indicators (
                bot_id, timestamp, price, volume, short_ema,
                upper_band, lower_band, macd, signal, rsi, vwap,
                tenkan_sen, kijun_sen, senkou_span_a, senkou_span_b
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#;
        // Surface write failures — silently swallowing this was the prime
        // suspect for "indicators never appear in the frontend": if the
        // INSERT fails (column type drift, Cassandra unreachable, etc.) the
        // GET /api/bots/:id/technical-indicators returns the empty
        // `{}` because no row was written, and the user sees blank values
        // with zero hint as to why.
        match self
            .cassandra
            .execute_write(
                insert_q,
                (
                    bot.id,
                    CqlTimestamp(timestamp.timestamp_millis()),
                    to_cassandra_decimal(&current_price)?,
                    to_cassandra_decimal(&volume)?,
                    to_cassandra_decimal(&short_ema)?,
                    to_cassandra_decimal(&upper_band)?,
                    to_cassandra_decimal(&lower_band)?,
                    to_cassandra_decimal(&macd_line)?,
                    to_cassandra_decimal(&signal_line)?,
                    to_cassandra_decimal(&rsi)?,
                    to_cassandra_decimal(&vwap)?,
                    to_cassandra_decimal(&tenkan_sen)?,
                    to_cassandra_decimal(&kijun_sen)?,
                    to_cassandra_decimal(&senkou_span_a)?,
                    to_cassandra_decimal(&senkou_span_b)?,
                ),
                Consistency::One,
            )
            .await
        {
            Ok(_) => {
                tracing::debug!(
                    bot_id = %bot.id,
                    %symbol,
                    rsi = ?rsi,
                    macd = ?macd_line,
                    short_ema = ?short_ema,
                    "technical_indicators: row persisted"
                );
            }
            Err(e) => {
                tracing::error!(
                    bot_id = %bot.id,
                    %symbol,
                    error = ?e,
                    "technical_indicators: INSERT failed — indicators will appear blank in the frontend"
                );
            }
        }

        let message = serde_json::json!({
            "type": "technical_indicators",
            "bot_id": bot.id.to_string(),
            "symbol": symbol,
            "timestamp": timestamp.to_rfc3339(),
            "data": {
                "price": current_price,
                "volume": volume,
                "rsi": rsi,
                "vwap": vwap,
                "macd": macd_line,
                "signal": signal_line,
                "ema_short": short_ema,
                "bollinger_upper": upper_band,
                "bollinger_lower": lower_band,
                "ichimoku": {
                    "tenkan_sen": tenkan_sen,
                    "kijun_sen": kijun_sen,
                    "senkou_span_a": senkou_span_a,
                    "senkou_span_b": senkou_span_b
                },
                "signals": {
                    "buy_strength": trading_signal.buy_strength,
                    "sell_strength": trading_signal.sell_strength,
                    "recommendation": trading_signal.recommendation,
                    "confidence": trading_signal.confidence,
                    "reasons": trading_signal.reasons,
                }
            }
        });

        let _ = self.broadcast_tx.send(message.to_string());
        Ok(())
    }

    pub async fn get_active_bots(&self) -> Vec<TradingBot> {
        let active_bots = self.active_bots.read().await;
        active_bots.values().cloned().collect()
    }

    pub async fn get_bot_count(&self) -> usize {
        let active_bots = self.active_bots.read().await;
        active_bots.len()
    }

    pub async fn get_broker_instance_count(&self) -> usize {
        let broker_instances = self.broker_instances.read().await;
        broker_instances.len()
    }

    /// Drive one tick of a grid-trading bot. Called from `process_signal_for_bot` when
    /// `bot.indicator_config.bot_type == "grid"`.
    ///
    /// Per tick:
    ///   1. Load (or initialize) grid state from Valkey.
    ///   2. If price has breached a stop bound — cancel everything and halt.
    ///   3. If uninitialized — bootstrap the grid (place buys at-or-below current price).
    ///   4. Otherwise — poll each open order's status and place opposing orders for any fills.
    ///
    /// Polling open orders every kline tick is rate-limit-friendly enough for typical 1m+
    /// timeframes; switching to a fill-event websocket is a future optimization.
    async fn process_grid_for_bot(&self, bot: &TradingBot, current_price: Decimal) -> Result<()> {
        let cfg = bot
            .indicator_config
            .as_ref()
            .and_then(|c| c.grid_config.clone())
            .ok_or_else(|| anyhow::anyhow!("grid bot {} has no grid_config", bot.id))?;

        let mut state = self
            .bot_cache
            .get_grid_state(&bot.id)
            .await
            .unwrap_or(None)
            .unwrap_or_default();

        if state.halted {
            self.record_decision(
                bot.id,
                true,
                DecisionRecord::new(
                    decision_log::action::HOLD,
                    "Grid is halted (price left its configured bounds) — holding until you reset it",
                    &bot.symbol,
                    current_price,
                ),
            )
            .await;
            return Ok(());
        }

        // Stop-bounds check.
        if let Some(GridAction::CancelAll) = grid::check_stops(&state, &cfg, current_price) {
            self.cancel_all_grid_orders(bot, &mut state).await;
            state.halted = true;
            self.bot_cache.set_grid_state(&bot.id, &state).await?;
            tracing::info!(
                "grid bot {} halted: price {} outside [{:?}, {:?}]",
                bot.id,
                current_price,
                cfg.stop_lower,
                cfg.stop_upper
            );
            self.record_decision(
                bot.id,
                false,
                DecisionRecord::new(
                    decision_log::action::EXIT,
                    format!(
                        "Price {current_price} left the grid bounds [{:?}, {:?}] — cancelled all orders and halted",
                        cfg.stop_lower, cfg.stop_upper
                    ),
                    &bot.symbol,
                    current_price,
                ),
            )
            .await;
            return Ok(());
        }

        if !state.initialized {
            let actions = grid::bootstrap(&mut state, &cfg, current_price);
            let placed = actions.len();
            self.bot_cache.set_grid_state(&bot.id, &state).await?;
            self.apply_grid_actions(
                bot,
                &mut state,
                actions,
                cfg.price_scale,
                cfg.quantity_scale,
            )
            .await;
            self.bot_cache.set_grid_state(&bot.id, &state).await?;
            self.record_decision(
                bot.id,
                false,
                DecisionRecord::new(
                    decision_log::action::ENTER,
                    format!("Starting the grid — placing the initial ladder of {placed} order(s) around {current_price}"),
                    &bot.symbol,
                    current_price,
                ),
            )
            .await;
            return Ok(());
        }

        // Poll every Open order; treat status == Filled as a fill event.
        let pending_followups = self.poll_and_record_fills(bot, &mut state).await;
        let followups = pending_followups.len();
        if !pending_followups.is_empty() {
            self.apply_grid_actions(
                bot,
                &mut state,
                pending_followups,
                cfg.price_scale,
                cfg.quantity_scale,
            )
            .await;
        }
        self.bot_cache.set_grid_state(&bot.id, &state).await?;
        if followups > 0 {
            self.record_decision(
                bot.id,
                false,
                DecisionRecord::new(
                    decision_log::action::TRADE,
                    format!(
                        "Grid order(s) filled at {current_price} — placed {followups} follow-up order(s); realized P&L {}",
                        state.realized_quote_pnl
                    ),
                    &bot.symbol,
                    current_price,
                ),
            )
            .await;
        } else {
            self.record_decision(
                bot.id,
                true,
                DecisionRecord::new(
                    decision_log::action::HOLD,
                    format!(
                        "Grid active with {} level(s) — waiting for the next fill; realized P&L {}",
                        state.levels.len(),
                        state.realized_quote_pnl
                    ),
                    &bot.symbol,
                    current_price,
                ),
            )
            .await;
        }
        Ok(())
    }

    /// Cash-and-carry funding-yield handler. Delta-neutral: long spot + short perp
    /// of equal size, collecting the funding longs pay.
    ///
    /// SAFETY GATE: live dual-leg execution is intentionally NOT enabled yet. A
    /// `cash_carry` bot can be created and run in **simulation** (paper) mode, but
    /// this handler will never place real orders until the basis-validation +
    /// integration-test gate is cleared and the live coordinator lands. This is
    /// defense-in-depth behind the frontend's disabled Live toggle: even a bot
    /// created live-by-API is refused execution here.
    async fn process_cash_carry_for_bot(
        &self,
        bot: &TradingBot,
        current_price: Decimal,
    ) -> Result<()> {
        let cfg = bot
            .indicator_config
            .as_ref()
            .and_then(|c| c.cash_carry_config.clone())
            .ok_or_else(|| anyhow::anyhow!("cash_carry bot {} has no cash_carry_config", bot.id))?;

        if !bot.simulation_mode {
            tracing::warn!(
                "cash_carry bot {} is LIVE but live dual-leg execution is gated — no orders placed",
                bot.id
            );
            self.record_decision(
                bot.id,
                true,
                DecisionRecord::new(
                    decision_log::action::HOLD,
                    "Cash-and-carry live execution is gated for safety — running as paper only; no real orders placed",
                    &bot.symbol,
                    current_price,
                ),
            )
            .await;
            return Ok(());
        }
        let _ = current_price; // sim accrual is funding-driven, not price-driven

        // SIMULATION: maintain a per-bot paper ledger of collected funding.
        // Funding rates are refreshed (and legs re-selected) at most hourly; the
        // accrued P&L is integrated pro-rata over time between refreshes so the
        // simulated yield curve is smooth. No orders are ever placed.
        use crate::trading::funding_yield;
        let now = chrono::Utc::now().timestamp_millis();
        let mut state = self
            .bot_cache
            .get_carry_state(&bot.id)
            .await
            .unwrap_or(None)
            .unwrap_or_default();

        let needs_refresh = !state.initialized || now - state.last_fetch_ms >= 3_600_000;
        let mut reselected = false;
        if needs_refresh {
            let mut rates: Vec<(String, Decimal)> = Vec::new();
            for sym in &cfg.symbols {
                match crate::data_sources::binance_funding::fetch_funding_history(sym, 1).await {
                    Ok(points) => {
                        if let Some(p) = points.last() {
                            if let Some(r) = Decimal::from_f64_retain(p.rate) {
                                rates.push((sym.clone(), r));
                            }
                        }
                    }
                    Err(e) => {
                        tracing::debug!("cash_carry funding fetch failed for {sym}: {e}");
                    }
                }
            }
            if !rates.is_empty() {
                // Accrue under the OLD legs up to now, then re-select.
                funding_yield::accrue(&mut state, now);
                state.legs = funding_yield::select_notional_legs(&cfg, &rates);
                state.last_fetch_ms = now;
                state.initialized = true;
                reselected = true;
            }
        }

        // Integrate funding since the last accrual.
        funding_yield::accrue(&mut state, now);
        if let Err(e) = self.bot_cache.set_carry_state(&bot.id, &state).await {
            tracing::warn!("cash_carry bot {} failed to persist carry state: {e}", bot.id);
        }
        tracing::debug!(
            "cash_carry sim bot {} legs={} accrued_pnl={}",
            bot.id,
            state.legs.len(),
            state.accrued_pnl
        );
        if reselected {
            self.record_decision(
                bot.id,
                false,
                DecisionRecord::event(
                    decision_log::action::REBALANCE,
                    format!(
                        "Refreshed funding rates — re-selected {} delta-neutral leg(s); simulated P&L {}",
                        state.legs.len(),
                        state.accrued_pnl
                    ),
                    &bot.symbol,
                ),
            )
            .await;
        } else {
            self.record_decision(
                bot.id,
                true,
                DecisionRecord::event(
                    decision_log::action::HOLD,
                    format!(
                        "Collecting funding on {} delta-neutral leg(s) — simulated P&L {}",
                        state.legs.len(),
                        state.accrued_pnl
                    ),
                    &bot.symbol,
                ),
            )
            .await;
        }
        Ok(())
    }

    /// Funding-fade handler — the validated contrarian funding-rate fade. Goes
    /// short when the trailing funding z-score is high (longs crowded), long
    /// when it is very negative, gated to top-conviction |z|, held 24h, equal
    /// weight across the pool.
    ///
    /// LIVE GATE: real order placement requires a TRIPLE gate — the bot is live
    /// (`!simulation_mode`), the user acknowledged risk (enforced at create), AND
    /// the operator env `FUNDING_FADE_LIVE_ENABLED=true`. Default-off means a live
    /// bot still runs as a faithful PAPER simulation until an operator flips the
    /// env flag per deployment. Same `decide()` drives both modes.
    async fn process_funding_fade_for_bot(&self, bot: &TradingBot) -> Result<()> {
        let cfg = bot
            .indicator_config
            .as_ref()
            .and_then(|c| c.funding_fade_config.clone())
            .ok_or_else(|| {
                anyhow::anyhow!("funding_fade bot {} has no funding_fade_config", bot.id)
            })?;

        // Triple gate (see doc). Default-off env flag is the operator master switch.
        let go_live = !bot.simulation_mode
            && std::env::var("FUNDING_FADE_LIVE_ENABLED").ok().as_deref() == Some("true");

        use crate::trading::funding_fade::{self, SymbolObs};
        let now = chrono::Utc::now().timestamp_millis();
        let mut state = self
            .bot_cache
            .get_fade_state(&bot.id)
            .await
            .unwrap_or(None)
            .unwrap_or_default();

        // Evaluate (and hit Binance) at most hourly — z only moves on 8h
        // settlements and holds are 24h, so a per-kline cadence would be wasteful
        // and rate-limit-prone. A position closes within an hour of its 24h mark.
        let needs_refresh = !state.initialized || now - state.last_fetch_ms >= 3_600_000;
        if !needs_refresh {
            self.record_decision(
                bot.id,
                true,
                DecisionRecord::event(
                    decision_log::action::HOLD,
                    format!(
                        "Holding between hourly funding checks — {} open position(s)",
                        state.positions.len()
                    ),
                    &bot.symbol,
                ),
            )
            .await;
            return Ok(());
        }
        // Recompute the per-symbol conviction gate from the historical |z|
        // distribution at most daily (it's stable; the live z is what moves).
        let recompute_gate = state.gate.is_empty() || now - state.last_gate_ms >= 86_400_000;

        let zw = cfg.z_window();
        let cum = crate::trading::funding_fade::DEFAULT_CUM_WINDOW;
        let q = cfg.gate_quantile();

        let mut observations: Vec<SymbolObs> = Vec::new();
        for sym in &cfg.symbols {
            // One page (~1000 settlements ≈ 333d) feeds both the live z and the
            // gate's historical |z| distribution.
            let funding =
                match crate::data_sources::binance_funding::fetch_funding_history(sym, 1000).await {
                    Ok(f) if !f.is_empty() => f,
                    Ok(_) => continue,
                    Err(e) => {
                        tracing::debug!("funding_fade funding fetch failed for {sym}: {e}");
                        continue;
                    }
                };

            // Live trailing z at `now` (same validated function as the research).
            let live = crate::research::ic::align_funding(&[now], &funding, zw, cum);
            let z = live.zscore.first().copied().unwrap_or(f64::NAN);

            if recompute_gate {
                let times: Vec<i64> = funding.iter().map(|p| p.time_ms).collect();
                let zs = crate::research::ic::align_funding(&times, &funding, zw, cum).zscore;
                let gate = funding_fade::gate_threshold(&zs, q);
                state.gate.insert(sym.clone(), gate);
            }
            let gate = state.gate.get(sym).copied().unwrap_or(f64::INFINITY);

            let price = match crate::data_sources::binance_funding::fetch_mark_price(sym).await {
                Ok(p) if p > 0.0 => p,
                _ => {
                    tracing::debug!("funding_fade price fetch failed for {sym}");
                    continue;
                }
            };

            // Live order-flow z for the divergence filter — only fetched when the
            // filter is on (an extra klines call per symbol). On failure leave it
            // None; `decide` then fail-closes that symbol's entry (no fade without
            // flow confirmation). The 1h timeframe matches the validated research.
            let ofi_z = if cfg.ofi_divergence_filter() {
                match crate::data_sources::binance_funding::fetch_recent_ofi_z(sym, "1h", now).await {
                    Ok(v) if v.is_finite() => Some(v),
                    other => {
                        if let Err(e) = other {
                            tracing::debug!("funding_fade ofi_z fetch failed for {sym}: {e}");
                        }
                        None
                    }
                }
            } else {
                None
            };

            observations.push(SymbolObs {
                symbol: sym.clone(),
                z,
                gate,
                price,
                ofi_z,
            });
        }

        // How many positions we opened/closed this cycle, plus a one-line summary
        // for the journal — captured across both the live and paper branches.
        let acted;
        let summary;
        if go_live {
            // LIVE: plan intent on a clone so nothing is committed until orders
            // fill. Real `state` is the source of truth for what we hold;
            // broker positions are reality at flatten time. Commit per fill so a
            // crash/restart can't desync the ledger from the venue.
            let mut planned = state.clone();
            let actions = funding_fade::decide(&mut planned, &cfg, &observations, now);
            for action in &actions {
                self.apply_funding_fade_live_action(bot, &cfg, action, now, &mut state)
                    .await;
            }
            if !actions.is_empty() {
                tracing::info!(
                    "funding_fade LIVE bot {} actions={:?} open_positions={}",
                    bot.id,
                    actions,
                    state.positions.len()
                );
            }
            acted = actions.len();
            summary = format!("{} open position(s) (live)", state.positions.len());
        } else {
            // PAPER: decide() runs the state machine; book net paper P&L per close.
            let actions = funding_fade::decide(&mut state, &cfg, &observations, now);
            for action in &actions {
                state.realized_pnl += funding_fade::paper_pnl(action);
            }
            if !actions.is_empty() {
                tracing::info!(
                    "funding_fade sim bot {} actions={:?} open_positions={} realized_pnl={:.2}",
                    bot.id,
                    actions,
                    state.positions.len(),
                    state.realized_pnl
                );
            }
            acted = actions.len();
            summary = format!(
                "{} open position(s), realized P&L {:.2} (paper)",
                state.positions.len(),
                state.realized_pnl
            );
        }

        if acted > 0 {
            self.record_decision(
                bot.id,
                false,
                DecisionRecord::event(
                    decision_log::action::TRADE,
                    format!("Funding-fade acted on {acted} position(s) this cycle — {summary}"),
                    &bot.symbol,
                ),
            )
            .await;
        } else {
            self.record_decision(
                bot.id,
                true,
                DecisionRecord::event(
                    decision_log::action::HOLD,
                    format!("Re-evaluated funding z-scores — no trade this cycle; {summary}"),
                    &bot.symbol,
                ),
            )
            .await;
        }

        if recompute_gate {
            state.last_gate_ms = now;
        }
        state.last_fetch_ms = now;
        state.initialized = true;
        if let Err(e) = self.bot_cache.set_fade_state(&bot.id, &state).await {
            tracing::warn!("funding_fade bot {} failed to persist state: {e}", bot.id);
        }
        Ok(())
    }

    /// Translate one planned funding-fade `FadeAction` into a real perp order and,
    /// only on success, commit the matching change to the persisted `state`.
    /// Failures are logged and left for the next tick to retry (open is skipped;
    /// close keeps the position so it's re-attempted).
    async fn apply_funding_fade_live_action(
        &self,
        bot: &TradingBot,
        cfg: &crate::trading::funding_fade::FundingFadeConfig,
        action: &crate::trading::funding_fade::FadeAction,
        now: i64,
        state: &mut crate::trading::funding_fade::FundingFadeState,
    ) {
        use crate::trading::funding_fade::{FadeAction, FadePosition};
        use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
        match action {
            FadeAction::Closed { symbol, .. } => {
                match crate::trading::execution::flatten_perp_for_symbol(
                    &self.cassandra,
                    bot.user_id,
                    bot.id,
                    symbol,
                )
                .await
                {
                    Ok(_) => state.positions.retain(|p| &p.symbol != symbol),
                    Err(e) => tracing::warn!(
                        "funding_fade live flatten {symbol} failed for bot {}: {e}",
                        bot.id
                    ),
                }
            }
            FadeAction::Opened {
                symbol,
                dir,
                notional,
                entry_price,
            } => {
                if state.positions.iter().any(|p| &p.symbol == symbol) {
                    return; // already holding — defensive
                }
                let side = if *dir > 0.0 {
                    crate::brokers::traits::OrderSide::Buy
                } else {
                    crate::brokers::traits::OrderSide::Sell
                };
                let qty = Decimal::from_f64_retain(notional / entry_price)
                    .map(|d| {
                        d.round_dp_with_strategy(
                            cfg.quantity_scale(),
                            rust_decimal::RoundingStrategy::ToZero,
                        )
                    })
                    .unwrap_or(Decimal::ZERO);
                if qty <= Decimal::ZERO {
                    tracing::warn!(
                        "funding_fade live open {symbol} skipped for bot {}: rounded qty <= 0",
                        bot.id
                    );
                    return;
                }
                match crate::trading::execution::place_perp_market_for_symbol(
                    &self.cassandra,
                    bot.user_id,
                    bot.id,
                    symbol,
                    side,
                    qty,
                    1, // validated 1x notional
                )
                .await
                {
                    Ok(resp) => {
                        let fill_price = resp.price.to_f64().filter(|p| *p > 0.0).unwrap_or(*entry_price);
                        let filled = if resp.filled_quantity > Decimal::ZERO {
                            resp.filled_quantity
                        } else {
                            qty
                        };
                        let real_notional =
                            (resp.price * filled).to_f64().unwrap_or(*notional);
                        state.positions.push(FadePosition {
                            symbol: symbol.clone(),
                            dir: *dir,
                            entry_ms: now,
                            entry_price: fill_price,
                            notional: real_notional,
                        });
                    }
                    Err(e) => tracing::warn!(
                        "funding_fade live open {symbol} failed for bot {}: {e}",
                        bot.id
                    ),
                }
            }
        }
    }

    /// Sends each `PlaceLimit` action to the broker and stores the resulting order id back
    /// onto the matching pending entry in `state.orders`. Marks failures as Canceled so the
    /// runner doesn't keep retrying forever.
    async fn apply_grid_actions(
        &self,
        bot: &TradingBot,
        state: &mut GridState,
        actions: Vec<GridAction>,
        price_scale: Option<u32>,
        quantity_scale: Option<u32>,
    ) {
        for action in actions {
            match action {
                GridAction::PlaceLimit { level_index, side, price, quantity } => {
                    let order_side = match side {
                        GridSide::Buy => crate::brokers::traits::OrderSide::Buy,
                        GridSide::Sell => crate::brokers::traits::OrderSide::Sell,
                    };
                    // Snap to the venue's tick if configured, so the price
                    // satisfies PRICE_FILTER. Maker rounding keeps the limit
                    // safely on the passive side of the touch.
                    let send_price = match price_scale {
                        Some(scale) => crate::brokers::symbols::round_price_to_tick(
                            price,
                            scale,
                            order_side,
                            crate::brokers::symbols::OrderRole::Maker,
                        ),
                        None => price,
                    };
                    // Snap qty down to the venue's LOT_SIZE step. ToZero is
                    // critical: rust_decimal division produces scale=28 strings
                    // that trip Binance's -1100 ("illegal characters") and
                    // -1013 ("LOT_SIZE"); rounding UP could also overshoot
                    // available balance.
                    let send_quantity = match quantity_scale {
                        Some(scale) => quantity.round_dp_with_strategy(
                            scale,
                            rust_decimal::RoundingStrategy::ToZero,
                        ),
                        None => quantity,
                    };
                    if send_quantity <= Decimal::ZERO {
                        if let Some(entry) = state.orders.iter_mut().rev().find(|o| {
                            o.level_index == level_index
                                && o.side == side
                                && o.status == GridOrderStatus::Pending
                        }) {
                            entry.status = GridOrderStatus::Canceled;
                        }
                        tracing::warn!(
                            "grid bot {} skipping {:?} at {}: rounded quantity {} <= 0",
                            bot.id,
                            side,
                            send_price,
                            send_quantity
                        );
                        continue;
                    }
                    let result = crate::trading::execution::place_limit_order_for_bot(
                        &self.cassandra,
                        bot.user_id,
                        bot.id,
                        order_side,
                        send_price,
                        send_quantity,
                    )
                    .await;
                    // Find the most recent matching pending entry for this level+side and
                    // attach the broker order id (or mark canceled on failure).
                    if let Some(entry) = state
                        .orders
                        .iter_mut()
                        .rev()
                        .find(|o| {
                            o.level_index == level_index
                                && o.side == side
                                && o.status == GridOrderStatus::Pending
                        })
                    {
                        match result {
                            Ok(resp) => {
                                entry.broker_order_id = Some(resp.id);
                                entry.status = GridOrderStatus::Open;
                            }
                            Err(err) => {
                                entry.status = GridOrderStatus::Canceled;
                                let reason = err.to_string();
                                tracing::warn!(
                                    "grid bot {} failed to place {:?} at {}: {reason}",
                                    bot.id,
                                    side,
                                    send_price,
                                );
                                // Surface the venue's actual rejection reason on
                                // the order lifecycle log so the dashboard can
                                // show *why* (e.g. PRICE_FILTER, LOT_SIZE,
                                // insufficient balance) instead of a bare
                                // "canceled".
                                let lifecycle =
                                    crate::observability::audit::OrderLifecycleService::new();
                                let _ = lifecycle
                                    .record_event(
                                        bot.user_id,
                                        bot.org_id,
                                        &format!("grid-{}-{}", bot.id, level_index),
                                        "rejected",
                                        Some(&reason),
                                        serde_json::json!({
                                            "bot_id": bot.id.to_string(),
                                            "symbol": bot.symbol,
                                            "side": format!("{:?}", side).to_lowercase(),
                                            "price": send_price.to_string(),
                                            "quantity": send_quantity.to_string(),
                                            "level_index": level_index,
                                        }),
                                    )
                                    .await;
                            }
                        }
                    }
                }
                GridAction::CancelAll => {
                    self.cancel_all_grid_orders(bot, state).await;
                }
            }
        }
    }

    async fn cancel_all_grid_orders(&self, bot: &TradingBot, state: &mut GridState) {
        for order in state.orders.iter_mut() {
            if order.status != GridOrderStatus::Open {
                continue;
            }
            if let Some(id) = order.broker_order_id.as_deref() {
                if let Err(err) = crate::trading::execution::cancel_order_for_bot(
                    &self.cassandra,
                    bot.user_id,
                    bot.id,
                    id,
                )
                .await
                {
                    tracing::warn!("grid bot {} cancel failed for {}: {err:?}", bot.id, id);
                }
            }
            order.status = GridOrderStatus::Canceled;
        }
    }

    /// Poll each Open order's broker status. For each one that has filled, mutate the state
    /// and accumulate the follow-up `PlaceLimit` actions. Returns those follow-ups so the
    /// caller can apply them through `apply_grid_actions` (which attaches broker order ids).
    async fn poll_and_record_fills(
        &self,
        bot: &TradingBot,
        state: &mut GridState,
    ) -> Vec<GridAction> {
        let open_indices: Vec<usize> = state
            .orders
            .iter()
            .enumerate()
            .filter(|(_, o)| o.status == GridOrderStatus::Open && o.broker_order_id.is_some())
            .map(|(i, _)| i)
            .collect();

        let mut followups = Vec::new();
        for idx in open_indices {
            let order_id = match state.orders[idx].broker_order_id.clone() {
                Some(id) => id,
                None => continue,
            };
            let resp = match crate::trading::execution::get_order_status_for_bot(
                &self.cassandra,
                bot.user_id,
                bot.id,
                &order_id,
            )
            .await
            {
                Ok(r) => r,
                Err(err) => {
                    tracing::debug!(
                        "grid bot {} status poll failed for order {}: {err:?}",
                        bot.id,
                        order_id
                    );
                    continue;
                }
            };
            match resp.status {
                crate::brokers::traits::OrderStatus::Filled => {
                    state.orders[idx].status = GridOrderStatus::Filled;
                    // Persist the grid fill so it lands in trading_history and
                    // the bot's performance counters, same as the market-order
                    // path. Best-effort: a recording failure is logged but must
                    // not abort fill processing / follow-up placement.
                    match crate::trading::trade_recording::record_bot_trade(
                        &self.cassandra,
                        bot.id,
                        &self.parse_broker_type(&bot.broker),
                        resp.side,
                        resp.filled_quantity,
                        resp.price,
                        resp.quoted_price,
                        resp.execution_fee_cost,
                        resp.network_cost,
                        // Grid bots run on CEX venues (resting limit orders),
                        // so there is no chain for on-chain gas estimation.
                        None,
                    )
                    .await
                    {
                        Ok(outcome) => {
                            // Roll realized PnL into risk_daily_metrics so the
                            // daily-loss / give-back circuit breakers see this
                            // engine fill (the engine path previously never
                            // called record_daily_trade, leaving them blind).
                            crate::trading::trade_recording::record_daily_metrics_best_effort(
                                self.cassandra.clone(),
                                bot.org_id,
                                bot.user_id,
                                bot.id,
                                &outcome,
                            )
                            .await;
                        }
                        Err(err) => {
                            tracing::warn!(
                                bot_id = %bot.id,
                                order_id = %order_id,
                                error = ?err,
                                "failed to record grid fill to trading_history — dashboard history/counters will be missing this fill"
                            );
                        }
                    }
                    if let Some(action) = grid::on_fill(state, idx) {
                        followups.push(action);
                    }
                }
                crate::brokers::traits::OrderStatus::Canceled
                | crate::brokers::traits::OrderStatus::Rejected
                | crate::brokers::traits::OrderStatus::Expired => {
                    state.orders[idx].status = GridOrderStatus::Canceled;
                }
                _ => {}
            }
        }
        followups
    }
}

/// Pull the bot type discriminator out of the indicator-config JSON blob. `None` or
/// `Some("signal")` use the indicator strategy engine; `Some("grid")` activates grid mode.
fn bot_type_of(bot: &TradingBot) -> Option<&str> {
    bot.indicator_config
        .as_ref()
        .and_then(|c| c.bot_type.as_deref())
}

/// Pure core of [`TradingEngine::required_history_bars`] — split out so it can be
/// unit-tested against the real strategy presets without constructing a full
/// `TradingBot`. See the method's doc comment for the semantics of the two field
/// families (verbatim bar-count windows vs. period-style lookbacks with a
/// `2*p + 5` warm-up margin).
fn required_history_bars_for(
    cfg: Option<&crate::models::trading_bot::IndicatorConfig>,
    ema_long_period: i32,
    senkou_span_b_period: i32,
    bollinger_period: i32,
) -> usize {
    // Bar-count windows: needed verbatim.
    let mut windows: Vec<usize> = Vec::new();
    // Period-style lookbacks: the warm-up margin is applied below.
    let mut periods: Vec<usize> = vec![
        ema_long_period.max(0) as usize,
        senkou_span_b_period.max(0) as usize,
        bollinger_period.max(0) as usize,
    ];

    if let Some(c) = cfg {
        windows.extend(c.trend_filter_ma_bars);
        windows.extend(c.vol_lookback_bars);
        if let Some(f) = c.regime_filter.as_ref() {
            if f.enabled {
                windows.push(f.classification_window_bars as usize);
            }
        }
        periods.extend(
            [
                c.adx_period,
                c.atr_period,
                c.donchian_period,
                c.support_resistance_lookback,
                c.momentum_period,
                c.roc_period,
                c.cci_period,
                c.mfi_period,
                c.stoch_rsi_period,
                c.supertrend_period,
                c.volume_osc_long,
                c.cmf_period,
            ]
            .into_iter()
            .flatten(),
        );
        if let (Some(slow), Some(sig)) = (c.macd_slow, c.macd_signal) {
            periods.push(slow.saturating_add(sig));
        }
    }

    let from_windows = windows.into_iter().max().unwrap_or(0);
    let from_periods = periods
        .into_iter()
        .map(|p| p.saturating_mul(2).saturating_add(5))
        .max()
        .unwrap_or(0);
    from_windows.max(from_periods)
}

impl Clone for TradingEngine {
    fn clone(&self) -> Self {
        Self {
            broadcast_tx: self.broadcast_tx.clone(),
            cassandra: Arc::clone(&self.cassandra),
            strategies: Arc::clone(&self.strategies),
            calculators: Arc::clone(&self.calculators),
            signal_scores: Arc::clone(&self.signal_scores),
            active_bots: Arc::clone(&self.active_bots),
            broker_instances: Arc::clone(&self.broker_instances),
            websocket_rx: self.websocket_tx.subscribe(),
            websocket_tx: self.websocket_tx.clone(),
            use_predefined: self.use_predefined,
            symbol_subscriptions: Arc::clone(&self.symbol_subscriptions),
            aggregation_enabled: self.aggregation_enabled,
            bot_distributor: self.bot_distributor.clone(),
            instance_manager: self.instance_manager.clone(),
            membership: self.membership.clone(),
            bot_cache: self.bot_cache.clone(),
            event_bus: self.event_bus.clone(),
            regime_states: Arc::clone(&self.regime_states),
            execution_lease_checked: Arc::clone(&self.execution_lease_checked),
            trend_gate_cash: Arc::clone(&self.trend_gate_cash),
            decision_last: Arc::clone(&self.decision_last),
        }
    }
}

#[cfg(test)]
mod trend_gate_tests {
    use super::{trend_gate_action, TrendGateAction};

    #[test]
    fn flat_and_above_enters() {
        assert_eq!(trend_gate_action(true, true), TrendGateAction::Enter);
    }

    #[test]
    fn holding_and_below_exits() {
        assert_eq!(trend_gate_action(false, false), TrendGateAction::Exit);
    }

    #[test]
    fn holding_above_holds() {
        assert_eq!(trend_gate_action(true, false), TrendGateAction::Hold);
    }

    #[test]
    fn flat_below_holds_no_spurious_sell() {
        // Fresh bot starts flat; a first bar below the MA must NOT sell.
        assert_eq!(trend_gate_action(false, true), TrendGateAction::Hold);
    }

    // After a restart the in-memory in-cash flag is rebuilt from the live
    // account: in_cash = !holding. These encode that a restarted bot which is
    // ALREADY holding must never re-enter (the position-doubling bug), and must
    // still exit when the trend has since broken down.
    #[test]
    fn restart_holding_above_does_not_double() {
        let holding = true;
        let in_cash = !holding; // = false
        // Price reclaimed/above the MA while we already hold → Hold, not Enter.
        assert_eq!(trend_gate_action(true, in_cash), TrendGateAction::Hold);
    }

    #[test]
    fn restart_holding_below_exits() {
        let holding = true;
        let in_cash = !holding; // = false
        // Trend broke down while we were offline → close on the next bar.
        assert_eq!(trend_gate_action(false, in_cash), TrendGateAction::Exit);
    }

    #[test]
    fn restart_flat_above_enters() {
        let holding = false;
        let in_cash = !holding; // = true
        assert_eq!(trend_gate_action(true, in_cash), TrendGateAction::Enter);
    }
}

#[cfg(test)]
mod warmup_seed_tests {
    use super::required_history_bars_for;
    use crate::models::trading_bot::IndicatorConfig;

    /// Mirror the clamp the engine applies in `initialize_calculator_for_bot`.
    fn seed_limit(need: usize) -> usize {
        need.saturating_add(5).clamp(200, 1000)
    }

    fn cfg(id: &str) -> IndicatorConfig {
        crate::strategy_library::build_config(id, &serde_json::Value::Null)
            .unwrap_or_else(|e| panic!("preset {id} should build: {e}"))
    }

    /// The reported bug: Balanced Shield needs an 800-bar SMA; the seed must
    /// cover it so the bot never starts life stuck in WARMUP.
    #[test]
    fn balanced_shield_seed_covers_800_bar_trend_ma() {
        let need = required_history_bars_for(Some(&cfg("balanced_shield")), 0, 0, 0);
        assert!(need >= 800, "balanced_shield needs >= 800 bars, got {need}");
        assert!(seed_limit(need) >= 800, "seed must fetch >= 800 bars");
    }

    /// The other hard-gated trend preset: Drawdown Shield (400-bar SMA).
    #[test]
    fn drawdown_shield_seed_covers_400_bar_trend_ma() {
        let dd = required_history_bars_for(Some(&cfg("drawdown_shield")), 0, 0, 0);
        assert!(dd >= 400, "drawdown_shield needs >= 400 bars, got {dd}");
        assert!(seed_limit(dd) >= 400, "seed must fetch >= 400 bars");
    }

    /// Trend Participation is regime-based (not a trend_filter_ma_bars gate); its
    /// binding lookback is the 168-bar vol window, comfortably under the floor.
    #[test]
    fn trend_participation_seed_honors_vol_window() {
        let tp = required_history_bars_for(Some(&cfg("trend_participation")), 0, 0, 0);
        assert!(tp >= 168, "trend_participation vol window should require >= 168, got {tp}");
        assert_eq!(seed_limit(tp), 200, "still clamps up to the 200-bar floor");
    }

    /// A non-trend preset (regime-gated) and the no-config case still seed at
    /// least the 200-bar floor for the standard indicator strategies.
    #[test]
    fn regime_and_default_seed_at_least_floor() {
        let rg = required_history_bars_for(Some(&cfg("regime_defensive")), 0, 0, 0);
        assert!(seed_limit(rg) >= 200);
        let none = required_history_bars_for(None, 0, 0, 0);
        assert_eq!(seed_limit(none), 200, "a bare bot still seeds the 200 floor");
    }

    /// The generalization: a large NON-trend lookback (e.g. a user-tuned long
    /// EMA or vol window) must also drive the seed, not just trend_filter_ma_bars.
    #[test]
    fn large_custom_lookbacks_drive_the_seed() {
        let mut c = IndicatorConfig::default();
        c.vol_lookback_bars = Some(600);
        let need = required_history_bars_for(Some(&c), 0, 0, 0);
        assert!(need >= 600, "vol_lookback_bars=600 should require >= 600, got {need}");

        // A long EMA carried on the bot itself (period-style → 2*p margin).
        let need_ema = required_history_bars_for(None, 300, 0, 0);
        assert!(need_ema >= 300, "ema_long_period=300 should require >= 300, got {need_ema}");
    }
}
