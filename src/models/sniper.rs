use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};

#[derive(Debug, Deserialize)]
pub struct CreateSniperConfig {
    pub bot_id: Uuid,
    pub chain: String,
    pub dex: String,
    
    // buy configuration
    pub buy_amount: Decimal,
    pub max_slippage: Decimal,
    pub gas_limit: Option<i64>,
    pub gas_priority_fee: Option<Decimal>,
    pub gas_max_fee: Option<Decimal>,
    pub gas_price_multiplier: Decimal,
    
    // selling configuration
    pub auto_sell: bool,
    pub take_profit_percentage: Option<Decimal>,
    pub stop_loss_percentage: Option<Decimal>,
    pub trailing_stop_percentage: Option<Decimal>,
    
    // behavior configuration
    pub max_retries: Option<i32>,
    pub retry_delay_ms: Option<i32>,
    pub snipe_delay_ms: Option<i32>,
    
    // asset constraints
    pub max_market_cap: Option<Decimal>,
    pub min_liquidity: Decimal,
    pub max_buy_tax: Decimal,
    pub max_sell_tax: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct UpdateSniperConfig {
    pub is_active: Option<bool>,

    // buy configuration
    pub buy_amount: Option<Decimal>,
    pub max_slippage: Option<Decimal>,
    pub gas_limit: Option<i64>,
    pub gas_priority_fee: Option<Decimal>,
    pub gas_max_fee: Option<Decimal>,
    pub gas_price_multiplier: Option<Decimal>,

    // selling configuration
    pub auto_sell: Option<bool>,
    pub take_profit_percentage: Option<Decimal>,
    pub stop_loss_percentage: Option<Decimal>,
    pub trailing_stop_percentage: Option<Decimal>,

    // behavior configuration
    pub max_retries: Option<i32>,
    pub retry_delay_ms: Option<i32>,
    pub snipe_delay_ms: Option<i32>,

    // asset constraints
    pub max_market_cap: Option<Decimal>,
    pub min_liquidity: Option<Decimal>,
    pub max_buy_tax: Option<Decimal>,
    pub max_sell_tax: Option<Decimal>,

    // metadata
    pub updated_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SniperConfigResponse {
    pub sniper_id: Uuid,
    pub bot_id: Uuid,
    pub chain: String,
    pub dex: String,
    pub is_active: bool,
    
    // buy configuration
    pub buy_amount: Decimal,
    pub max_slippage: Decimal,
    pub gas_limit: Option<i64>,
    pub gas_priority_fee: Option<Decimal>,
    pub gas_max_fee: Option<Decimal>,
    pub gas_price_multiplier: Decimal,
    
    // selling configuration
    pub auto_sell: bool,
    pub take_profit_percentage: Option<Decimal>,
    pub stop_loss_percentage: Option<Decimal>,
    pub trailing_stop_percentage: Option<Decimal>,
    
    // behavior configuration
    pub max_retries: Option<i32>,
    pub retry_delay_ms: Option<i32>,
    pub snipe_delay_ms: Option<i32>,
    
    // asset constraints
    pub max_market_cap: Option<Decimal>,
    pub min_liquidity: Decimal,
    pub max_buy_tax: Decimal,
    pub max_sell_tax: Decimal,
    
    // performance metrics
    pub total_snipes: i32,
    pub successful_snipes: i32,
    pub failed_snipes: i32,
    pub total_profit_loss: Decimal,
    pub last_snipe_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

fn default_max_slippage() -> Decimal {
    Decimal::new(10, 2)
}

fn default_true() -> bool {
    true
}