use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;
use rust_decimal::Decimal;

#[derive(Debug, Clone, FromRow, Serialize, Deserialize)]
pub struct TradingHistory {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub order_type: String, // BUY, SELL
    pub quantity: Decimal,
    pub price: Decimal,
    pub total_amount: Decimal,
    pub profit_loss: Option<Decimal>,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTradeOrder {
    pub bot_id: Uuid,
    pub order_type: String,
    pub quantity: Decimal,
    pub order_side: String, // MARKET, LIMIT
    pub enable_mev_protection: Option<bool>,
    pub enable_slippage_minimization: Option<bool>,
    pub max_slippage_bps: Option<u16>,
    pub execution_slices: Option<u8>,
    pub mev_price_guard_bps: Option<u16>,
}

#[derive(Debug, Serialize)]
pub struct TradeOrderResponse {
    pub success: bool,
    pub message: String,
    pub trade_id: Option<Uuid>,
    pub executed_price: Option<Decimal>,
    pub executed_quantity: Option<Decimal>,
}

#[derive(Debug, Serialize)]
pub struct TradingPerformance {
    pub bot_id: Uuid,
    pub total_trades: i32,
    pub winning_trades: i32,
    pub losing_trades: i32,
    pub win_rate: f64,
    pub total_profit: Decimal,
    pub total_loss: Decimal,
    pub net_profit: Decimal,
    pub average_win: Decimal,
    pub average_loss: Decimal,
    pub profit_factor: f64,
    pub max_consecutive_wins: i32,
    pub max_consecutive_losses: i32,
    pub largest_win: Decimal,
    pub largest_loss: Decimal,
}
