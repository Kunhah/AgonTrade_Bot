use async_trait::async_trait;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::brokers::traits::{OrderSide, OrderType};

#[derive(Debug, Clone)]
pub struct RiskContext {
    pub tenant_id: Uuid,
    pub account_id: Uuid,
    pub strategy_id: Option<Uuid>,
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: Decimal,
    pub notional: Option<Decimal>,
    pub leverage: Option<u32>,
}

#[derive(Debug, Clone)]
pub struct RiskLimits {
    pub max_position_size: Option<Decimal>,
    pub max_daily_loss: Option<Decimal>,
    pub max_notional_per_order: Option<Decimal>,
    pub max_open_orders: Option<u32>,
    pub max_leverage: Option<u32>,
}

#[derive(Debug, Clone)]
pub enum RiskDecision {
    Allow,
    Deny { reason: String },
    Modify { max_quantity: Decimal, reason: String },
}

#[async_trait]
pub trait RiskEngine: Send + Sync {
    async fn evaluate(&self, context: RiskContext) -> Result<RiskDecision, anyhow::Error>;
    async fn get_limits(&self, tenant_id: Uuid, account_id: Uuid, strategy_id: Option<Uuid>) -> Result<RiskLimits, anyhow::Error>;
    async fn record_fill(&self, tenant_id: Uuid, account_id: Uuid, strategy_id: Option<Uuid>, quantity: Decimal, pnl: Decimal) -> Result<(), anyhow::Error>;
}
