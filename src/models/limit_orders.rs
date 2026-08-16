use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitOrder {
    pub user_id: Uuid,
    pub order_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
    pub order_type: String,
    pub is_active: bool,
    
    pub trigger_type: String,
    pub trigger_price: Option<Decimal>,
    pub trigger_percentage: Option<Decimal>,
    pub trigger_market_cap: Option<Decimal>,
    
    pub side: String,
    pub quantity: Decimal,
    pub max_slippage: Decimal,
    
    pub status: String,
    pub triggered_at: Option<DateTime<Utc>>,
    pub executed_at: Option<DateTime<Utc>>,
    pub executed_price: Option<Decimal>,
    pub executed_quantity: Option<Decimal>,
    
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct CreateLimitOrder {
    pub bot_id: Uuid,
    pub symbol: String,
    pub trigger_type: String,
    pub trigger_price: Option<Decimal>,
    pub trigger_percentage: Option<Decimal>,
    pub trigger_market_cap: Option<Decimal>,
    
    pub side: String,
    pub quantity: Decimal,
    #[serde(default = "default_max_slippage")]
    pub max_slippage: Decimal,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateLimitOrder {
    pub is_active: Option<bool>,
    pub trigger_price: Option<Decimal>,
    pub trigger_percentage: Option<Decimal>,
    pub trigger_market_cap: Option<Decimal>,
    pub quantity: Option<Decimal>,
    pub max_slippage: Option<Decimal>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct LimitOrderResponse {
    pub success: bool,
    pub message: String,
    pub order_id: Option<Uuid>,
    pub status: Option<String>,
}

fn default_max_slippage() -> Decimal {
    Decimal::new(5, 2)
}
