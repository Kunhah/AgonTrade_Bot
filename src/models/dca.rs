use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DCAStrategy {
    pub user_id: Uuid,
    pub strategy_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
    pub is_active: bool,
    
    pub interval_type: String,
    pub interval_value: i32,
    pub next_execution_at: DateTime<Utc>,
    
    pub amount_per_execution: Decimal,
    pub total_budget: Decimal,
    pub remaining_budget: Decimal,
    
    pub total_executions: i32,
    pub successful_executions: i32,
    pub failed_executions: i32,
    pub total_invested: Decimal,
    pub average_buy_price: Decimal,
    
    pub created_at: DateTime<Utc>,
    pub last_execution_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct CreateDCAStrategy {
    pub bot_id: Uuid,
    pub symbol: String,
    pub interval_type: String,
    pub interval_value: i32,
    pub amount_per_execution: Decimal,
    pub total_budget: Decimal,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateDCAStrategy {
    pub is_active: Option<bool>,
    pub interval_type: Option<String>,
    pub interval_value: Option<i32>,
    pub amount_per_execution: Option<Decimal>,
    pub total_budget: Option<Decimal>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct DCAStrategyResponse {
    pub success: bool,
    pub message: String,
    pub strategy_id: Option<Uuid>,
    pub next_execution_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct DCAExecutionHistory {
    pub strategy_id: Uuid,
    pub execution_id: Uuid,
    pub executed_at: DateTime<Utc>,
    pub amount: Decimal,
    pub price: Decimal,
    pub quantity: Decimal,
    pub success: bool,
    pub error_message: Option<String>,
}
