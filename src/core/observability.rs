use async_trait::async_trait;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct AuditEvent {
    pub tenant_id: Uuid,
    pub actor_id: Option<Uuid>,
    pub action: String,
    pub resource: String,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    pub metadata: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct TradeReportRequest {
    pub tenant_id: Uuid,
    pub account_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub from: chrono::DateTime<chrono::Utc>,
    pub to: chrono::DateTime<chrono::Utc>,
}

#[async_trait]
pub trait AuditTrail: Send + Sync {
    async fn record_event(&self, event: AuditEvent) -> Result<(), anyhow::Error>;
}

#[async_trait]
pub trait Reporting: Send + Sync {
    async fn export_trades_csv(&self, request: TradeReportRequest) -> Result<Vec<u8>, anyhow::Error>;
    async fn export_trades_json(&self, request: TradeReportRequest) -> Result<serde_json::Value, anyhow::Error>;
}
