use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: Decimal,
    pub price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub time_in_force: Option<TimeInForce>,
    pub leverage: Option<u32>, // For futures trading
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderResponse {
    pub id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub filled_quantity: Decimal,
    pub price: Decimal,
    pub status: OrderStatus,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderType {
    #[serde(alias = "MARKET", alias = "market")]
    Market,
    #[serde(alias = "LIMIT", alias = "limit")]
    Limit,
    #[serde(
        alias = "STOP",
        alias = "stop",
        alias = "STOP_LOSS",
        alias = "stop_loss",
        alias = "TAKE_PROFIT",
        alias = "take_profit"
    )]
    Stop,
    #[serde(
        alias = "STOP_LIMIT",
        alias = "stop_limit",
        alias = "STOPLIMIT",
        alias = "stoplimit",
        alias = "STOP_LOSS_LIMIT",
        alias = "stop_loss_limit",
        alias = "TAKE_PROFIT_LIMIT",
        alias = "take_profit_limit"
    )]
    StopLimit,
}

impl OrderType {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_uppercase().replace('-', "_").as_str() {
            "MARKET" => Some(Self::Market),
            "LIMIT" => Some(Self::Limit),
            "STOP" | "STOP_LOSS" | "TAKE_PROFIT" => Some(Self::Stop),
            "STOP_LIMIT" | "STOPLIMIT" | "STOP_LOSS_LIMIT" | "TAKE_PROFIT_LIMIT" => {
                Some(Self::StopLimit)
            }
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Market => "MARKET",
            Self::Limit => "LIMIT",
            Self::Stop => "STOP",
            Self::StopLimit => "STOP_LIMIT",
        }
    }

    pub fn requires_price(self) -> bool {
        matches!(self, Self::Limit | Self::StopLimit)
    }

    pub fn requires_stop_price(self) -> bool {
        matches!(self, Self::Stop | Self::StopLimit)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderStatus {
    New,
    PartiallyFilled,
    Filled,
    Canceled,
    Rejected,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TimeInForce {
    GTC, // Good Till Canceled
    IOC, // Immediate Or Cancel
    FOK, // Fill Or Kill
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketData {
    pub symbol: String,
    pub price: Decimal,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub volume: Decimal,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountBalance {
    pub asset: String,
    pub free: Decimal,
    pub locked: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub symbol: String,
    pub side: OrderSide,
    pub size: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
    pub unrealized_pnl: Decimal,
    pub leverage: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub enum BrokerType {
    BinanceSpot,
    BinanceFutures,
    Coinbase,
    Kraken,
    KrakenFutures,
    KuCoin,
    CoinEx,
    PancakeSwap,
    SushiSwap,
    OnChain,
}

#[async_trait]
pub trait Broker: Send + Sync {
    /// Get broker type
    fn get_type(&self) -> BrokerType;

    /// Get supported trading pairs
    async fn get_symbols(&self) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>>;

    /// Get current market data for a symbol
    async fn get_market_data(
        &self,
        symbol: &str,
    ) -> Result<MarketData, Box<dyn std::error::Error + Send + Sync>>;

    /// Place a new order
    async fn place_order(
        &self,
        order: OrderRequest,
    ) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>>;

    /// Place an order through the fastest broker-specific path available.
    async fn place_order_fast(
        &self,
        order: OrderRequest,
    ) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>> {
        self.place_order(order).await
    }

    /// Cancel an existing order
    async fn cancel_order(
        &self,
        symbol: &str,
        order_id: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Get order status
    async fn get_order(
        &self,
        symbol: &str,
        order_id: &str,
    ) -> Result<OrderResponse, Box<dyn std::error::Error + Send + Sync>>;

    /// Get account balances
    async fn get_balances(
        &self,
    ) -> Result<Vec<AccountBalance>, Box<dyn std::error::Error + Send + Sync>>;

    /// Get open positions (for futures trading)
    async fn get_positions(
        &self,
    ) -> Result<Vec<Position>, Box<dyn std::error::Error + Send + Sync>>;

    /// Set leverage for a symbol (futures only)
    async fn set_leverage(
        &self,
        symbol: &str,
        leverage: u32,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Get historical kline data
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> Result<Vec<Kline>, Box<dyn std::error::Error + Send + Sync>>;

    /// Start WebSocket stream for real-time kline data
    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Start WebSocket stream for real-time quote data.
    async fn start_quote_websocket(
        &self,
        _symbol: &str,
        _signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err("quote websocket not implemented for this broker".into())
    }

    /// Stop WebSocket stream for a bot
    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Kline {
    pub open_time: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub close_time: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketSignal {
    pub bot_id: Uuid,
    pub symbol: String,
    pub timeframe: String,
    pub kline: Kline,
    pub broker_type: BrokerType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteSignal {
    pub symbol: String,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub broker_type: BrokerType,
}

pub type BrokerResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
