use async_trait::async_trait;
use uuid::Uuid;

use crate::brokers::traits::{OrderRequest, OrderSide};

#[derive(Debug, Clone)]
pub struct StrategyDescriptor {
    pub id: Uuid,
    pub name: String,
    pub version: String,
    pub tenant_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct StrategySignal {
    pub strategy_id: Uuid,
    pub symbol: String,
    pub side: OrderSide,
    pub request: OrderRequest,
    pub produced_at: chrono::DateTime<chrono::Utc>,
}

#[async_trait]
pub trait StrategyRuntime: Send + Sync {
    async fn start(&self, strategy_id: Uuid) -> Result<(), anyhow::Error>;
    async fn stop(&self, strategy_id: Uuid) -> Result<(), anyhow::Error>;
    async fn health(&self, strategy_id: Uuid) -> Result<StrategyHealth, anyhow::Error>;
}

#[derive(Debug, Clone)]
pub struct StrategyHealth {
    pub strategy_id: Uuid,
    pub status: StrategyStatus,
    pub message: Option<String>,
}

#[derive(Debug, Clone)]
pub enum StrategyStatus {
    Running,
    Stopped,
    Failed,
}

#[async_trait]
pub trait StrategySignalProvider: Send + Sync {
    async fn ingest_signal(&self, signal: StrategySignal) -> Result<(), anyhow::Error>;
}
