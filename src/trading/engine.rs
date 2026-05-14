use tokio::sync::broadcast;
use uuid::Uuid;
use rust_decimal::{Decimal, prelude::FromPrimitive};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use anyhow::Result;
use serde_json::json;
use scylla::statement::Consistency;

use crate::database::cassandra_helpers::to_cassandra_decimal;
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

// Shared broker instance that can serve multiple bots
pub struct SharedBrokerInstance {
    pub key: BrokerInstanceKey,
    pub broker: Box<dyn Broker>,
    pub bot_ids: Vec<Uuid>,
    pub websocket_started: bool,
}

pub struct TradingEngine {
    pub broadcast_tx: broadcast::Sender<String>,
    pub cassandra: Arc<CassandraClient>,
    pub strategies: Arc<RwLock<HashMap<BotSymbolKey, EnhancedTradingStrategy>>>,
    pub calculators: Arc<RwLock<HashMap<BotSymbolKey, TechnicalIndicatorCalculator>>>,
    pub signal_scores: Arc<RwLock<HashMap<BotSymbolKey, Decimal>>>,
    pub active_bots: Arc<RwLock<HashMap<Uuid, TradingBot>>>,
    pub broker_instances: Arc<RwLock<HashMap<BrokerInstanceKey, SharedBrokerInstance>>>,
    pub websocket_rx: broadcast::Receiver<WebSocketSignal>,
    pub websocket_tx: broadcast::Sender<WebSocketSignal>,
    pub use_predefined: bool,
    pub bot_distributor: BotDistributor,
    pub instance_manager: InstanceManager,
    pub membership: InstanceMembership,
    pub bot_cache: Arc<BotCacheValkey>,
    pub event_bus: Option<EventBus>,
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

        Ok(Self {
            broadcast_tx,
            cassandra,
            strategies: Arc::new(RwLock::new(HashMap::new())),
            calculators: Arc::new(RwLock::new(HashMap::new())),
            signal_scores: Arc::new(RwLock::new(HashMap::new())),
            active_bots: Arc::new(RwLock::new(HashMap::new())),
            broker_instances: Arc::new(RwLock::new(HashMap::new())),
            websocket_rx,
            websocket_tx,
            use_predefined,
            bot_distributor,
            instance_manager,
            membership,
            bot_cache,
            event_bus,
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

        match (should_own, currently_running) {
            (true, false) => {
                if let Some(bot) = self.bot_distributor.fetch_bot(&bot_id).await? {
                    self.add_bot_internal(bot).await?;
                }
            }
            (false, true) => {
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
                    println!("Bot {} added to existing broker instance {:?}", bot.name, broker_key);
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
                println!("Created new broker instance {:?} for bot {}", broker_key, bot.name);
            }

            // Start WebSocket if not already started
            if let Some(instance) = broker_instances.get_mut(&broker_key) {
                if !instance.websocket_started {
                    let venue_symbol = crate::brokers::canonical_broker_symbol(
                        instance.broker.get_type(),
                        &broker_key.symbol,
                    );
                    instance.broker.start_kline_websocket(
                        &venue_symbol,
                        &timeframe,
                        bot.id,
                        self.websocket_tx.clone(),
                    ).await.map_err(|e| anyhow::anyhow!("{}", e))?;
                    instance.websocket_started = true;
                    println!("Started WebSocket for broker instance {:?}", broker_key);
                }
            }

            // Initialize calculator with historical data per symbol
            if let Ok(calculator) = self.initialize_calculator_for_bot(&bot, &symbol, &timeframe).await {
                let mut calculators = self.calculators.write().await;
                let key = BotSymbolKey { bot_id: bot.id, symbol: symbol.clone() };
                calculators.insert(key, calculator);
            }
        }
        
        // Add to active bots and strategies
        {
            let mut active_bots = self.active_bots.write().await;
            let mut strategies = self.strategies.write().await;

            for symbol in self.symbols_for_bot(&bot) {
                let key = BotSymbolKey { bot_id: bot.id, symbol };
                strategies.insert(key, EnhancedTradingStrategy::new());
            }
            active_bots.insert(bot.id, bot.clone());
        }

        if let Some(indicator_cfg) = bot.indicator_config.clone() {
            if let Some(ml_config) = indicator_cfg.ml_config.clone() {
                if ml_config.enabled {
                    let bot_clone = bot.clone();
                    let bot_id = bot_clone.id;
                    let strategies = self.strategies.clone();
                    tokio::spawn(async move {
                        let bot_for_training = bot_clone.clone();
                        let train_result = tokio::task::spawn_blocking(move || {
                            ml::train_model_for_bot(&bot_for_training, &indicator_cfg, &ml_config)
                        })
                        .await;

                        match train_result {
                            Ok(Ok(model)) => {
                                let mut strategies = strategies.write().await;
                                for (key, strategy) in strategies.iter_mut() {
                                    if key.bot_id == bot_id {
                                        strategy.set_ml_model(model.clone());
                                    }
                                }
                                tracing::info!("✅ ML model trained for bot {}", bot_id);
                            }
                            Ok(Err(err)) => {
                                tracing::warn!(
                                    "⚠️ ML training failed for bot {}: {}",
                                    bot_id,
                                    err
                                );
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "⚠️ ML training task failed for bot {}: {}",
                                    bot_id,
                                    err
                                );
                            }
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
                        println!("Removed broker instance {:?} - no more bots using it", broker_key);
                    }
                }
            }
        }

        // Remove from other collections
        let mut strategies = self.strategies.write().await;
        let mut calculators = self.calculators.write().await;
        let mut signal_scores = self.signal_scores.write().await;

        strategies.retain(|key, _| key.bot_id != bot_id);
        calculators.retain(|key, _| key.bot_id != bot_id);
        signal_scores.retain(|key, _| key.bot_id != bot_id);
        
        println!("Removed bot {}", bot_id);
        Ok(())
    }

    fn symbols_for_bot(&self, bot: &TradingBot) -> Vec<String> {
        let mut symbols: Vec<String> = Vec::new();
        if bot.only_best_signal {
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

    async fn initialize_calculator_for_bot(&self, bot: &TradingBot, symbol: &str, timeframe: &str) -> Result<TechnicalIndicatorCalculator> {
        let broker = self.create_broker_for_bot(bot)?;
        let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), symbol);

        let klines = broker.get_klines(&venue_symbol, timeframe, Some(200)).await.map_err(|e| anyhow::anyhow!("{}", e))?;
        
        let mut calculator = TechnicalIndicatorCalculator::default();
        for kline in klines {
            calculator.add_price_data(kline.open, kline.close, kline.volume, kline.high, kline.low);
        }

        Ok(calculator)
    }

    fn parse_broker_type(&self, broker: &str) -> BrokerType {
        match broker {
            "binance_spot" => BrokerType::BinanceSpot,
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
                "binance_spot" => Box::new(BinanceSpotBroker::new("demo_key".to_string(), "demo_secret".to_string())),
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
                "binance_spot" => Box::new(BinanceSpotBroker::new(api_key, secret_key)),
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
        
        while let Ok(signal) = rx.recv().await {
            if let Err(e) = self.process_websocket_signal(signal).await {
                eprintln!("Error processing WebSocket signal: {}", e);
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

        let bot_ids = {
            let broker_instances = self.broker_instances.read().await;
            broker_instances.get(&broker_key)
                .map(|instance| instance.bot_ids.clone())
                .unwrap_or_default()
        };

        // Process signal for each bot using this broker instance
        for bot_id in bot_ids {
            self.process_signal_for_bot(bot_id, &signal).await?;
        }

        Ok(())
    }

    async fn process_signal_for_bot(&self, bot_id: Uuid, signal: &WebSocketSignal) -> Result<()> {
        let bot = {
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

        let key = BotSymbolKey {
            bot_id,
            symbol: signal.symbol.clone(),
        };

        // Update calculator with new kline data
        {
            let mut calculators = self.calculators.write().await;
            if let Some(calculator) = calculators.get_mut(&key) {
                calculator.add_price_data(signal.kline.open, signal.kline.close, signal.kline.volume, signal.kline.high, signal.kline.low);
            }
        }

        // Generate trading signal using updated calculator
        let trading_signal = {
            let mut strategies = self.strategies.write().await;
            
            if let Some(strategy) = strategies.get_mut(&key) {
                Some(strategy.analyze(&bot, signal.kline.open, signal.kline.close, signal.kline.volume, signal.kline.high, signal.kline.low))
            } else {
                None
            }
        };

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
            let strategies = self.strategies.read().await;
            if let Some(strategy) = strategies.get(&key) {
                if self.should_execute_for_symbol(&bot, &signal.symbol, &trading_signal).await
                    && strategy.should_execute_trade(&trading_signal, &bot)
                {
                    self.execute_trade(&bot, &trading_signal, signal.kline.close).await?;
                }
            }
        }

        // Broadcast technical indicators
        let mut calculators = self.calculators.write().await;
        if let Some(calculator) = calculators.get_mut(&key) {
            self.broadcast_technical_indicators(
                &bot,
                &signal.symbol,
                calculator,
                signal.kline.close,
                trading_signal.as_ref(),
            )
            .await?;
        }

        Ok(())
    }

    async fn execute_trade(&self, bot: &TradingBot, signal: &crate::trading::strategies::TradingSignal, current_price: Decimal) -> Result<()> {
        let side = match signal.recommendation.as_str() {
            "BUY" | "STRONG_BUY" => "BUY",
            "SELL" | "STRONG_SELL" => "SELL",
            _ => return Ok(()),
        };

        println!("Executing {} trade for bot {} at price {}", side, bot.name, current_price);
        let order_side = match side {
            "BUY" => crate::brokers::traits::OrderSide::Buy,
            "SELL" => crate::brokers::traits::OrderSide::Sell,
            _ => return Ok(()),
        };
        crate::trading::execute_market_order_for_bot(
            &self.cassandra,
            bot.user_id,
            bot.id,
            order_side,
        )
        .await?;
        Ok(())
    }

    async fn should_execute_for_symbol(
        &self,
        bot: &TradingBot,
        symbol: &str,
        signal: &crate::trading::strategies::TradingSignal,
    ) -> bool {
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
        let mut scores = self.signal_scores.write().await;
        scores.insert(key.clone(), score);

        let mut best = score;
        for sym in self.symbols_for_bot(bot) {
            let check_key = BotSymbolKey {
                bot_id: bot.id,
                symbol: sym,
            };
            if let Some(value) = scores.get(&check_key) {
                if *value > best {
                    best = *value;
                }
            }
        }

        score >= best
    }

    async fn broadcast_technical_indicators(
        &self,
        bot: &TradingBot,
        symbol: &str,
        calculator: &mut TechnicalIndicatorCalculator,
        current_price: Decimal,
        signal: Option<&TradingSignal>,
    ) -> Result<()> {
        let (macd_line, signal_line, _histogram) = calculator
            .calculate_macd(12, 26, 9)
            .unwrap_or((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
        let vwap = calculator.calculate_vwap().unwrap_or(current_price);
        let volume = calculator.volumes.back().copied().unwrap_or(Decimal::from(1000));
        let rsi = calculator.calculate_rsi(14).unwrap_or(Decimal::from(50));
        let short_ema = calculator
            .calculate_ema(bot.ema_short_period as usize)
            .unwrap_or(current_price);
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
        let _ = self
            .cassandra
            .execute_write(
                insert_q,
                (
                    bot.id,
                    timestamp.timestamp_millis(),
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
            .await;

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
            return Ok(());
        }

        if !state.initialized {
            let actions = grid::bootstrap(&mut state, &cfg, current_price);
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
            return Ok(());
        }

        // Poll every Open order; treat status == Filled as a fill event.
        let pending_followups = self.poll_and_record_fills(bot, &mut state).await;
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
        Ok(())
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
            bot_distributor: self.bot_distributor.clone(),
            instance_manager: self.instance_manager.clone(),
            membership: self.membership.clone(),
            bot_cache: self.bot_cache.clone(),
            event_bus: self.event_bus.clone(),
        }
    }
}
