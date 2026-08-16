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
    pub quoted_price: Option<Decimal>,
    pub execution_fee_cost: Option<Decimal>,
    pub network_cost: Option<Decimal>,
    pub timestamp: DateTime<Utc>,
    /// "FILLED" for a confirmed fill, "FAILED" for a rejected/aborted attempt.
    /// None for legacy rows written before the column existed (treat as filled).
    #[serde(default)]
    pub status: Option<String>,
    /// Broker/risk rejection reason on a FAILED row; None for fills.
    #[serde(default)]
    pub error_message: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTradeOrder {
    pub bot_id: Uuid,
    pub order_type: String,
    pub quantity: Decimal,
    #[serde(alias = "order_side")]
    pub execution_type: String, // MARKET, LIMIT, STOP, STOP_LIMIT
    pub price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    /// Optional semantic reason for SELL exits.
    /// Accepted values include: stop_loss, take_profit, trailing_stop, manual, signal, risk.
    pub exit_reason: Option<String>,
    pub enable_mev_protection: Option<bool>,
    pub enable_slippage_minimization: Option<bool>,
    pub max_slippage_bps: Option<u16>,
    pub execution_slices: Option<u8>,
    pub mev_price_guard_bps: Option<u16>,
    /// Contract type: "spot" (default), "linear_perpetual" (perp), or "linear_futures".
    /// Determines whether the bot uses spot, perpetual, or dated-futures venues.
    #[serde(alias = "contractType")]
    pub contract_type: Option<String>,
    /// Margin mode for derivatives: "isolated" (default) or "cross".
    #[serde(alias = "marginMode")]
    pub margin_mode: Option<String>,
    /// Per-trade leverage override. Capped server-side at the broker's max
    /// (and at the bot row's leverage column if set).
    pub leverage: Option<u32>,
    /// Quote-asset collateral (e.g. USDC) for on-chain perps where position
    /// size = collateral × leverage. Ignored for CEX brokers that derive size
    /// from `quantity`.
    pub collateral: Option<Decimal>,
}

impl CreateTradeOrder {
    pub fn execution_type(&self) -> &str {
        &self.execution_type
    }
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
