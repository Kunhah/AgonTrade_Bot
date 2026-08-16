use anyhow::Result;
use async_trait::async_trait;
use ethers::types::{Address, U256};
use rust_decimal::Decimal;
use rust_decimal::prelude::Zero;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::brokers::traits::{Broker, Kline, OrderSide, OrderStatus, OrderType, BrokerType, OrderRequest, OrderResponse, MarketData, Position, AccountBalance, WebSocketSignal};
use tokio::sync::broadcast;
use uuid::Uuid;
use crate::web3::{SwapContract, SwapAggregator, OnChainConfig, OnChainTradingPair, SwapResult, Swap};
use crate::web3::aggregator::RoutePreferences;

/// On-chain broker implementation that executes trades through smart contracts
pub struct OnChainBroker {
    swap_contract: Arc<SwapContract>,
    aggregator: SwapAggregator,
    config: OnChainConfig,
    trading_pairs: Arc<RwLock<HashMap<String, OnChainTradingPair>>>,
    wallet_address: Address,
    // Cache for recent prices and market data
    price_cache: Arc<RwLock<HashMap<String, Decimal>>>,
    route_preferences: RoutePreferences,
}

impl OnChainBroker {
    /// Create a new OnChainBroker instance
    pub async fn new(
        config: OnChainConfig,
        private_key: &str,
        wallet_address: Address,
    ) -> Result<Self> {
        let swap_contract = Arc::new(SwapContract::new(config.clone(), private_key).await?);
        let rpc_endpoint = config
            .private_rpc_url
            .clone()
            .unwrap_or_else(|| config.rpc_url.clone());
        let aggregator = SwapAggregator::new(false, config.chain_id, rpc_endpoint); // Use private RPC for quote reads too when available
        
        Ok(OnChainBroker {
            swap_contract,
            aggregator,
            config,
            trading_pairs: Arc::new(RwLock::new(HashMap::new())),
            wallet_address,
            price_cache: Arc::new(RwLock::new(HashMap::new())),
            route_preferences: RoutePreferences::default(),
        })
    }
    
    /// Add a trading pair for on-chain trading
    pub async fn add_trading_pair(&self, symbol: &str, pair: OnChainTradingPair) {
        let mut pairs = self.trading_pairs.write().await;
        pairs.insert(symbol.to_string(), pair);
    }
    
    /// Get trading pair configuration
    async fn get_trading_pair(&self, symbol: &str) -> Result<OnChainTradingPair> {
        let pairs = self.trading_pairs.read().await;
        pairs.get(symbol)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Trading pair not found: {}", symbol))
    }
    
    /// Convert trading bot order to on-chain swap
    async fn create_swap_from_order(&self, symbol: &str, side: OrderSide, quantity: Decimal) -> Result<Swap> {
        let pair = self.get_trading_pair(symbol).await?;
        let amount = self.decimal_to_u256(quantity)?;
        
        let (token_in, token_out) = match side {
            OrderSide::Buy => (pair.quote_token, pair.base_token),  // Buy base with quote
            OrderSide::Sell => (pair.base_token, pair.quote_token), // Sell base for quote
        };
        
        // Find optimal route through aggregator
        let route = self.aggregator.find_optimal_route(
            token_in,
            token_out,
            amount,
            self.config.slippage_tolerance,
        ).await?;
        
        Ok(Swap {
            sender: self.wallet_address,
            swap_steps: route.steps,
            amount,
        })
    }
    
    /// Convert Decimal to U256 (assuming 18 decimals)
    fn decimal_to_u256(&self, value: Decimal) -> Result<U256> {
        let scaled = value * Decimal::new(10_i64.pow(18), 0);
        let bytes = scaled.to_string().parse::<u128>()
            .map_err(|_| anyhow::anyhow!("Failed to convert decimal to U256"))?;
        Ok(U256::from(bytes))
    }
    
    /// Convert U256 to Decimal (assuming 18 decimals)
    fn u256_to_decimal(&self, value: U256) -> Decimal {
        let scaled = Decimal::new(value.as_u128() as i64, 18);
        scaled
    }
    
    /// Check if wallet has sufficient balance and allowance
    async fn check_balance_and_allowance(&self, token: Address, amount: U256) -> Result<()> {
        // Check balance
        let balance = self.swap_contract.get_token_balance(token, self.wallet_address).await?;
        if balance < amount {
            return Err(anyhow::anyhow!("Insufficient balance: {} < {}", balance, amount));
        }
        
        // Check allowance
        let allowance = self.swap_contract.check_allowance(token, self.wallet_address).await?;
        if allowance < amount {
            return Err(anyhow::anyhow!(
                "Insufficient allowance: {} < {}. User needs to approve token spending.",
                allowance, amount
            ));
        }
        
        Ok(())
    }
    
    /// Simulate a swap to estimate output and validate
    pub async fn simulate_swap(&self, symbol: &str, side: OrderSide, quantity: Decimal) -> Result<SwapResult> {
        let swap = self.create_swap_from_order(symbol, side, quantity).await?;
        
        // Get route options and select best
        let pair = self.get_trading_pair(symbol).await?;
        let (token_in, token_out) = match side {
            OrderSide::Buy => (pair.quote_token, pair.base_token),
            OrderSide::Sell => (pair.base_token, pair.quote_token),
        };
        
        let routes = self.aggregator.get_route_options(
            token_in,
            token_out,
            swap.amount,
            self.config.slippage_tolerance,
        ).await?;
        
        let best_route = self.aggregator.select_best_route(routes, self.route_preferences.clone())
            .ok_or_else(|| anyhow::anyhow!("No valid route found"))?;
        
        // Return simulation result
        Ok(SwapResult {
            success: true,
            transaction_hash: "simulation".to_string(),
            amount_in: swap.amount,
            amount_out: best_route.expected_output,
            gas_used: best_route.gas_estimate,
            error: None,
        })
    }
    
    /// Update price cache from recent swap data
    async fn update_price_cache(&self, symbol: &str, price: Decimal) {
        let mut cache = self.price_cache.write().await;
        cache.insert(symbol.to_string(), price);
    }
    
    /// Get cached price or estimate from DEX
    async fn get_current_price(&self, symbol: &str) -> Result<Decimal> {
        // Try cache first
        {
            let cache = self.price_cache.read().await;
            if let Some(price) = cache.get(symbol) {
                return Ok(*price);
            }
        }
        
        // Estimate price by simulating a small trade
        let small_amount = Decimal::new(1, 3); // 0.001 units
        match self.simulate_swap(symbol, OrderSide::Buy, small_amount).await {
            Ok(result) => {
                let price = self.u256_to_decimal(result.amount_out) / small_amount;
                self.update_price_cache(symbol, price).await;
                Ok(price)
            },
            Err(e) => {
                // No silent fallback: a fabricated price (previously 1.0) would
                // feed pricing/sizing decisions with a bogus number. Surface the
                // failure so callers can skip rather than trade on a fake quote.
                Err(anyhow::anyhow!(
                    "On-chain price unavailable for {symbol}: swap simulation failed: {e}"
                ))
            }
        }
    }
}

#[async_trait]
impl Broker for OnChainBroker {
    async fn place_order(&self, order: OrderRequest) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>> {
        // On-chain trading only supports market orders for now
        if !matches!(order.order_type, OrderType::Market) {
            return Err("Only MARKET orders are supported for on-chain trading right now".into());
        }
        
        let swap = self.create_swap_from_order(&order.symbol, order.side, order.quantity).await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        
        // Check balance and allowance before executing
        let pair = self.get_trading_pair(&order.symbol).await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        let token_in = match order.side {
            OrderSide::Buy => pair.quote_token,
            OrderSide::Sell => pair.base_token,
        };
        
        self.check_balance_and_allowance(token_in, swap.amount).await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        
        // Execute the swap. SwapNoFee takes no fee, so there's no per-user tier
        // context to resolve here.
        let result = self.swap_contract.single_swap(swap).await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        
        // Update price cache
        if result.success && result.amount_out > U256::zero() {
            let executed_price = self.u256_to_decimal(result.amount_out) / order.quantity;
            self.update_price_cache(&order.symbol, executed_price).await;
        }
        
        Ok(OrderResponse {
            id: result.transaction_hash.clone(),
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: if result.success { order.quantity } else { Decimal::zero() },
            price: if result.success { 
                self.u256_to_decimal(result.amount_out) / order.quantity
            } else { order.price.unwrap_or_default() },
            quoted_price: order.price,
            execution_fee_cost: None,
            network_cost: None,
            status: if result.success { OrderStatus::Filled } else { OrderStatus::Rejected },
            created_at: chrono::Utc::now(),
        })
    }
    
    fn get_type(&self) -> BrokerType {
        BrokerType::OnChain
    }
    
    async fn get_symbols(&self) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let pairs = self.trading_pairs.read().await;
        Ok(pairs.keys().cloned().collect())
    }
    
    async fn get_market_data(&self, symbol: &str) -> Result<MarketData, Box<dyn std::error::Error + Send + Sync>> {
        let price = self.get_current_price(symbol).await?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price: price * Decimal::new(9995, 4), // 0.05% below
            ask_price: price * Decimal::new(10005, 4), // 0.05% above
            // DEX swaps expose no trailing volume here. Report 0 (unknown)
            // rather than a fabricated figure that could feed liquidity checks.
            volume: Decimal::zero(),
            timestamp: chrono::Utc::now(),
        })
    }
    
    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // On-chain orders cannot be cancelled once submitted
        Err("On-chain orders cannot be cancelled".into())
    }
    
    async fn get_order(&self, _symbol: &str, _order_id: &str) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>> {
        // For on-chain, we'd need to query transaction status
        Err("Order retrieval not implemented for on-chain broker".into())
    }
    
    async fn get_balances(&self) -> Result<Vec<AccountBalance>, Box<dyn std::error::Error + Send + Sync>> {
        // Query real on-chain balances for the tokens across configured trading
        // pairs (previously this returned a hardcoded "1 ETH"). Each pair's
        // base/quote token is read from chain via the swap contract; the trade
        // path (`check_balance_and_allowance`) uses the same source, so this is
        // consistent with what actually gates execution.
        let pairs = self.trading_pairs.read().await;
        let mut seen: HashMap<Address, String> = HashMap::new();
        for (symbol, pair) in pairs.iter() {
            let (base, quote) = symbol.split_once('/').unwrap_or((symbol.as_str(), "QUOTE"));
            seen.entry(pair.base_token).or_insert_with(|| base.to_string());
            seen.entry(pair.quote_token).or_insert_with(|| quote.to_string());
        }
        drop(pairs);

        let mut balances = Vec::new();
        for (token, asset) in seen {
            let raw = self
                .swap_contract
                .get_token_balance(token, self.wallet_address)
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                    format!("Failed to read on-chain balance for {asset}: {e}").into()
                })?;
            balances.push(AccountBalance {
                asset,
                free: self.u256_to_decimal(raw),
                locked: Decimal::zero(),
            });
        }
        Ok(balances)
    }
    
    async fn get_positions(&self) -> Result<Vec<Position>, Box<dyn std::error::Error + Send + Sync>> {
        // On-chain spot trading doesn't have positions in the traditional sense
        Ok(Vec::new())
    }
    
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err("Leverage not applicable for on-chain spot trading".into())
    }
    
    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // On-chain brokers would need to subscribe to DEX events or price oracles
        println!("Starting on-chain price feed");
        Ok(())
    }
    
    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Stop price feed
        println!("Stopping on-chain price feed");
        Ok(())
    }
    
    async fn get_klines(&self, _symbol: &str, _interval: &str, _limit: Option<u32>) -> Result<Vec<Kline>, Box<dyn std::error::Error + Send + Sync>> {
        // On-chain brokers don't provide historical klines. Previously this
        // synthesized a single flat bar from the current price — garbage that
        // any indicator strategy would silently run on. Fail honestly instead;
        // OHLC for on-chain markets must come from a real data source (price
        // oracle / DEX subgraph), not fabricated here.
        Err("On-chain broker does not provide historical kline data".into())
    }
}
