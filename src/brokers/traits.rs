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
    pub leverage: Option<u32>,
    #[serde(default)]
    pub contract_type: ContractType,
    pub margin_mode: Option<MarginMode>,
    /// Optional collateral amount (in quote asset) for on-chain perps where the
    /// position size is determined by collateral × leverage rather than `quantity`.
    pub collateral: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ContractType {
    #[default]
    #[serde(alias = "SPOT", alias = "spot")]
    Spot,
    #[serde(
        alias = "PERP",
        alias = "perp",
        alias = "PERPETUAL",
        alias = "perpetual",
        alias = "LINEAR",
        alias = "linear",
        alias = "LINEAR_PERPETUAL"
    )]
    LinearPerpetual,
    #[serde(
        alias = "FUTURES",
        alias = "futures",
        alias = "LINEAR_FUTURES"
    )]
    LinearFutures,
}

impl ContractType {
    pub fn is_derivative(self) -> bool {
        !matches!(self, ContractType::Spot)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ContractType::Spot => "spot",
            ContractType::LinearPerpetual => "linear_perpetual",
            ContractType::LinearFutures => "linear_futures",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarginMode {
    #[serde(alias = "ISOLATED", alias = "isolated")]
    Isolated,
    #[serde(alias = "CROSS", alias = "CROSSED", alias = "cross")]
    Cross,
}

impl Default for MarginMode {
    fn default() -> Self {
        MarginMode::Isolated
    }
}

impl MarginMode {
    pub fn as_str(self) -> &'static str {
        match self {
            MarginMode::Isolated => "isolated",
            MarginMode::Cross => "cross",
        }
    }
}

/// Unsigned EVM transaction payload returned to the frontend for wallet signing.
/// Used by on-chain brokers that delegate signing to the user's MetaMask / WalletConnect.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnsignedEvmOrder {
    pub chain_id: u64,
    pub to: String,
    /// Hex-encoded calldata (with 0x prefix).
    pub data: String,
    /// Decimal-string wei amount to send with the call (0 if none).
    pub value: String,
    /// Optional gas hint (caller-side wallets usually estimate).
    pub gas_limit: Option<u64>,
    /// Human-readable description of what the user is about to sign — surfaced in the UI.
    pub description: String,
    /// Echo of the order intent so the UI can confirm details before signing.
    pub intent: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderResponse {
    pub id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub filled_quantity: Decimal,
    pub price: Decimal,
    /// Best-effort pre-trade reference price in quote terms.
    pub quoted_price: Option<Decimal>,
    /// Best-effort execution fee in quote terms.
    pub execution_fee_cost: Option<Decimal>,
    /// Best-effort network / gas fee in quote terms.
    pub network_cost: Option<Decimal>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub enum BrokerType {
    BinanceSpot,
    BinanceFutures,
    Coinbase,
    Kraken,
    KrakenFutures,
    KuCoin,
    CoinEx,
    CoinW,
    MEXC,
    OKX,
    Bybit,
    Bitget,
    PancakeSwap,
    SushiSwap,
    OnChain,
    GmxV2,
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

    /// Set margin mode (isolated / cross) for a symbol on derivatives venues.
    /// Default no-op so spot brokers don't need to implement it.
    async fn set_margin_mode(
        &self,
        _symbol: &str,
        _margin_mode: MarginMode,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// On-chain brokers that defer signing to the user's wallet (e.g. GMX V2 via
    /// MetaMask/WalletConnect on the frontend) build an unsigned transaction here.
    /// Returns the calldata payload the frontend should ask the wallet to sign and
    /// broadcast. Default is "not supported" for CEX brokers.
    async fn prepare_evm_order(
        &self,
        _order: OrderRequest,
        _wallet_address: &str,
    ) -> Result<UnsignedEvmOrder, Box<dyn std::error::Error + Send + Sync>> {
        Err("This broker does not support unsigned EVM order preparation".into())
    }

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
