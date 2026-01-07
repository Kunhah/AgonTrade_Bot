use tokio::sync::broadcast;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use uuid::Uuid;
use rust_decimal::Decimal;

use crate::models::TradingBot;
use crate::brokers::traits::{Broker, Kline, BrokerType};
use crate::brokers::{BinanceSpot, BinanceFutures, CoinbasePro, Kraken, KuCoin, CoinEx, PancakeSwap, SushiSwap};
use crate::trading::indicators::TechnicalIndicatorCalculator;

#[derive(Debug, Clone)]
pub struct MarketDataUpdate {
    pub symbol: String,
    pub timeframe: String,
    pub kline: Kline,
    pub bot_ids: Vec<Uuid>,
}

pub struct MarketDataManager {
    pub broadcast_tx: broadcast::Sender<MarketDataUpdate>,
    pub bot_calculators: Arc<RwLock<HashMap<Uuid, TechnicalIndicatorCalculator>>>,
    pub broker_instances: Arc<RwLock<HashMap<String, Box<dyn Broker>>>>,
}

impl MarketDataManager {
    pub fn new() -> Self {
        let (broadcast_tx, _) = broadcast::channel(1000);
        
        Self {
            broadcast_tx,
            bot_calculators: Arc::new(RwLock::new(HashMap::new())),
            broker_instances: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn initialize_bot_calculator(&self, bot: &TradingBot) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let broker = self.get_broker_for_bot(bot).await?;
        
        // Get historical klines to initialize calculator
        let klines = broker.get_klines(&bot.symbol, &bot.timeframe, Some(200)).await?;
        
        let mut calculator = TechnicalIndicatorCalculator::default();
        
        // Load historical data into calculator
        for kline in klines {
            calculator.add_price_data(kline.close, kline.volume, kline.high, kline.low);
        }
        
        let mut calculators = self.bot_calculators.write().await;
        calculators.insert(bot.id, calculator);
        
        Ok(())
    }

    pub async fn get_broker_for_bot(&self, bot: &TradingBot) -> Result<Box<dyn Broker>, Box<dyn std::error::Error + Send + Sync>> {
        let broker_key = format!("{}_{}", bot.broker, bot.id);
        
        {
            let brokers = self.broker_instances.read().await;
            if let Some(broker) = brokers.get(&broker_key) {
                // Note: This is simplified - in reality you'd need to clone or return a reference
                // For now, we'll create a new instance each time
            }
        }
        
        // Create broker instance with bot's credentials
        let api_key = bot.api_key_encrypted.clone().unwrap_or_default();
        let secret_key = bot.secret_key_encrypted.clone().unwrap_or_default();
        let passphrase = bot.passphrase_encrypted.clone();
        
        let broker: Box<dyn Broker> = match bot.broker.as_str() {
            "binance_spot" => Box::new(BinanceSpot::new(api_key.clone(), secret_key.clone())),
            "binance_futures" => Box::new(BinanceFutures::new(api_key.clone(), secret_key.clone())),
            "coinbase" => Box::new(CoinbasePro::new(api_key.clone(), secret_key.clone(), passphrase.clone().unwrap_or_default())),
            "kraken" => Box::new(Kraken::new(api_key.clone(), secret_key.clone())),
            "kucoin" => Box::new(KuCoin::new(api_key.clone(), secret_key.clone())),
            "coinex" => Box::new(CoinEx::new(api_key.clone(), secret_key.clone())),
            "pancakeswap" => Box::new(PancakeSwap::new()),
            "sushiswap" => Box::new(SushiSwap::new()),
            _ => return Err("Unsupported broker".into()),
        };
        
        // Cache the broker instance
        let mut brokers = self.broker_instances.write().await;
        brokers.insert(broker_key, broker);
        
        // Return a new instance (this is a simplified approach)
        let broker: Box<dyn Broker> = match bot.broker.as_str() {
            "binance_spot" => Box::new(BinanceSpot::new(api_key, secret_key)),
            "binance_futures" => Box::new(BinanceFutures::new(api_key, secret_key)),
            "coinbase" => Box::new(CoinbasePro::new(api_key, secret_key, passphrase.unwrap_or_default())),
            "kraken" => Box::new(Kraken::new(api_key, secret_key)),
            "kucoin" => Box::new(KuCoin::new(api_key, secret_key)),
            "coinex" => Box::new(CoinEx::new(api_key, secret_key)),
            "pancakeswap" => Box::new(PancakeSwap::new()),
            "sushiswap" => Box::new(SushiSwap::new()),
            _ => return Err("Unsupported broker".into()),
        };
        
        Ok(broker)
    }

    pub async fn get_current_price(&self, bot: &TradingBot) -> Result<Decimal, Box<dyn std::error::Error + Send + Sync>> {
        let broker = self.get_broker_for_bot(bot).await?;
        let market_data = broker.get_market_data(&bot.symbol).await?;
        Ok(market_data.price)
    }

    pub async fn get_latest_kline(&self, bot: &TradingBot) -> Result<Kline, Box<dyn std::error::Error + Send + Sync>> {
        let broker = self.get_broker_for_bot(bot).await?;
        let klines = broker.get_klines(&bot.symbol, &bot.timeframe, Some(1)).await?;
        
        klines.into_iter().next()
            .ok_or_else(|| "No kline data available".into())
    }

    pub async fn update_bot_calculator(&self, bot_id: Uuid, kline: &Kline) -> Result<(), Box<dyn std::error::Error>> {
        let mut calculators = self.bot_calculators.write().await;
        
        if let Some(calculator) = calculators.get_mut(&bot_id) {
            calculator.add_price_data(kline.close, kline.volume, kline.high, kline.low);
        }
        
        Ok(())
    }

    pub async fn get_calculator(&self, bot_id: Uuid) -> Option<TechnicalIndicatorCalculator> {
        let calculators = self.bot_calculators.read().await;
        calculators.get(&bot_id).cloned()
    }

    // Start WebSocket connections for real-time data
    pub async fn start_websocket_streams(&self, bots: Vec<TradingBot>) -> Result<(), Box<dyn std::error::Error>> {
        // Group bots by broker and symbol+timeframe
        let mut broker_streams: HashMap<String, Vec<(String, String)>> = HashMap::new();
        
        for bot in &bots {
            let broker_key = bot.broker.clone();
            let stream_key = format!("{}@{}", bot.symbol.to_lowercase(), bot.timeframe);
            
            broker_streams.entry(broker_key)
                .or_insert_with(Vec::new)
                .push((bot.symbol.clone(), bot.timeframe.clone()));
        }
        
        // Start WebSocket for each broker
        for (broker_type, streams) in broker_streams {
            let manager = self.clone();
            let bots_clone = bots.clone();
            
            tokio::spawn(async move {
                manager.start_broker_websocket(broker_type, streams, bots_clone).await;
            });
        }
        
        Ok(())
    }

    async fn start_broker_websocket(&self, broker_type: String, streams: Vec<(String, String)>, bots: Vec<TradingBot>) {
        // This would implement actual WebSocket connections per broker
        // For now, we'll simulate with periodic updates
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(1));
        
        loop {
            interval.tick().await;
            
            for (symbol, timeframe) in &streams {
                // Find bots that match this symbol and timeframe
                let matching_bots: Vec<Uuid> = bots.iter()
                    .filter(|bot| bot.symbol == *symbol && bot.timeframe == *timeframe && bot.broker == broker_type)
                    .map(|bot| bot.id)
                    .collect();
                
                if !matching_bots.is_empty() {
                    // Simulate getting latest kline data
                    if let Some(bot) = bots.iter().find(|b| b.symbol == *symbol && b.timeframe == *timeframe) {
                        if let Ok(kline) = self.get_latest_kline(bot).await {
                            // Update calculators for all matching bots
                            for bot_id in &matching_bots {
                                let _ = self.update_bot_calculator(*bot_id, &kline).await;
                            }
                            
                            // Broadcast the update
                            let update = MarketDataUpdate {
                                symbol: symbol.clone(),
                                timeframe: timeframe.clone(),
                                kline: kline.clone(),
                                bot_ids: matching_bots.clone(),
                            };
                            
                            let _ = self.broadcast_tx.send(update);
                        }
                    }
                }
            }
        }
    }
}

impl Clone for MarketDataManager {
    fn clone(&self) -> Self {
        Self {
            broadcast_tx: self.broadcast_tx.clone(),
            bot_calculators: self.bot_calculators.clone(),
            broker_instances: self.broker_instances.clone(),
        }
    }
}
