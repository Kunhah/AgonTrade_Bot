use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Single asset target in a rebalance plan.
///
/// `weight` is a fraction in [0, 1]. The sum across a plan's targets must be
/// ~1.0 (validated on create/update with a small tolerance).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RebalanceTarget {
    pub symbol: String,
    pub weight: Decimal,
}

#[derive(Debug, Clone, Serialize)]
pub struct RebalancePlan {
    pub user_id: Uuid,
    pub plan_id: Uuid,
    pub bot_id: Uuid,
    pub name: String,
    pub quote_asset: String,
    pub targets: Vec<RebalanceTarget>,
    pub drift_threshold: Decimal,
    pub min_trade_value: Decimal,
    pub cooldown_seconds: i32,
    pub is_active: bool,
    pub last_rebalanced_at: Option<DateTime<Utc>>,
    pub last_check_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct CreateRebalancePlan {
    pub bot_id: Uuid,
    pub name: String,
    pub quote_asset: String,
    pub targets: Vec<RebalanceTarget>,
    pub drift_threshold: Decimal,
    pub min_trade_value: Option<Decimal>,
    pub cooldown_seconds: Option<i32>,
    pub is_active: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateRebalancePlan {
    pub name: Option<String>,
    pub targets: Option<Vec<RebalanceTarget>>,
    pub drift_threshold: Option<Decimal>,
    pub min_trade_value: Option<Decimal>,
    pub cooldown_seconds: Option<i32>,
    pub is_active: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct RebalancePlanResponse {
    pub success: bool,
    pub message: String,
    pub plan_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
pub struct RebalanceOrderOutcome {
    pub symbol: String,
    pub side: String,
    pub quantity: Decimal,
    pub price: Decimal,
    pub status: String,
    pub broker_order_id: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RebalanceDriftEntry {
    pub symbol: String,
    pub current_weight: Decimal,
    pub target_weight: Decimal,
    pub drift: Decimal,
}

#[derive(Debug, Serialize)]
pub struct RebalanceOutcome {
    pub plan_id: Uuid,
    pub event_type: String,
    pub total_value: Decimal,
    pub drift: Vec<RebalanceDriftEntry>,
    pub orders: Vec<RebalanceOrderOutcome>,
    pub error: Option<String>,
}
