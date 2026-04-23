use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};

#[derive(Debug, Deserialize)]
pub struct CreateCopyTradingConfig {
    pub bot_id: Uuid,
    pub wallet_address: Option<String>,
    pub chain: Option<String>,
    pub source_bot_id: Option<Uuid>,
    pub source_strategy_id: Option<Uuid>,
    
    pub copy_percentage: Decimal,
    pub max_amount_per_trade: Decimal,
    pub min_amount_per_trade: Decimal,
    
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct UpdateCopyTradingConfig {
    pub is_active: Option<bool>,
    pub copy_percentage: Option<Decimal>,
    pub max_amount_per_trade: Option<Decimal>,
    pub min_amount_per_trade: Option<Decimal>,
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CopyTradingConfigResponse {
    pub config_id: Uuid,
    pub bot_id: Uuid,
    pub source_bot_id: Option<Uuid>,
    pub source_strategy_id: Option<Uuid>,
    pub wallet_address: String,
    pub chain: String,
    pub is_active: bool,
    
    pub copy_percentage: Decimal,
    pub max_amount_per_trade: Decimal,
    pub min_amount_per_trade: Decimal,
    
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: Decimal,
    
    pub total_trades_copied: i32,
    pub successful_copies: i32,
    pub failed_copies: i32,
    pub total_profit_loss: Decimal,
    pub last_copied_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PublicCopyTradingSourceResponse {
    pub bot_id: Uuid,
    pub name: String,
    pub symbol: String,
    pub broker: String,
    pub description: String,
    pub is_active: bool,
    pub simulation_mode: bool,
    pub total_trades: i32,
    pub winning_trades: i32,
    pub win_rate: Decimal,
    pub profit: Decimal,
}

#[derive(Debug, Clone, Serialize)]
pub struct FollowCopyTradingSourceResponse {
    pub config_id: Uuid,
    pub bot_id: Uuid,
    pub source_bot_id: Uuid,
    pub created_new_bot: bool,
    pub message: String,
}
