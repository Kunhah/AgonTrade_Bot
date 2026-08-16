use async_trait::async_trait;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::brokers::traits::{OrderRequest, OrderResponse, OrderStatus};

#[derive(Debug, Clone)]
pub struct ExecutionRequest {
    pub tenant_id: Uuid,
    pub account_id: Uuid,
    pub strategy_id: Option<Uuid>,
    pub idempotency_key: String,
    pub client_order_id: Option<String>,
    pub request: OrderRequest,
}

#[derive(Debug, Clone)]
pub struct ExecutionReceipt {
    pub execution_id: Uuid,
    pub order_id: String,
    pub status: OrderStatus,
    pub filled_quantity: Decimal,
}

#[derive(Debug, Clone)]
pub struct OrderLifecycleEvent {
    pub execution_id: Uuid,
    pub order_id: String,
    pub status: OrderStatus,
    pub reason: Option<String>,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
}

#[async_trait]
pub trait ExecutionEngine: Send + Sync {
    async fn submit_order(&self, request: ExecutionRequest) -> Result<ExecutionReceipt, anyhow::Error>;
    async fn cancel_order(&self, tenant_id: Uuid, account_id: Uuid, order_id: &str) -> Result<(), anyhow::Error>;
    async fn get_order(&self, tenant_id: Uuid, account_id: Uuid, order_id: &str) -> Result<OrderResponse, anyhow::Error>;
    async fn record_lifecycle_event(&self, event: OrderLifecycleEvent) -> Result<(), anyhow::Error>;
}
