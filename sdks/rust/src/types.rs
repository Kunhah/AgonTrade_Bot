//! Response shapes returned by the EpochalQuant API. Keep in sync
//! with the Rust `Serialize` types on the server side.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// -- Webhooks ----------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Webhook {
    pub webhook_id: Uuid,
    pub org_id: Uuid,
    pub name: String,
    pub url: String,
    pub event_types: Vec<String>,
    pub is_active: bool,
    pub max_attempts: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub last_success_at: Option<DateTime<Utc>>,
    pub last_failure_at: Option<DateTime<Utc>>,
    pub consecutive_failures: i32,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct CreateWebhookRequest {
    pub name: String,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<i32>,
}

/// Response from `webhooks().create()`. The plaintext `signing_secret`
/// is returned **exactly once** — persist it before discarding.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateWebhookResponse {
    #[serde(flatten)]
    pub webhook: Webhook,
    pub signing_secret: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct UpdateWebhookRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_active: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<i32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebhookDelivery {
    pub delivery_id: Uuid,
    pub webhook_id: Uuid,
    pub org_id: Uuid,
    pub event_id: Uuid,
    pub event_type: String,
    pub payload: serde_json::Value,
    pub status: String,
    pub attempt_count: i32,
    pub next_attempt_at: DateTime<Utc>,
    pub last_http_status: Option<i32>,
    pub last_response_body: Option<String>,
    pub last_error: Option<String>,
    pub duration_ms: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RotateSecretResponse {
    pub webhook_id: Uuid,
    pub signing_secret: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TestPingResponse {
    pub webhook_id: Uuid,
    pub delivery_id: Option<Uuid>,
    pub already_enqueued: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DeliveriesEnvelope {
    pub deliveries: Vec<WebhookDelivery>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RequeueDeliveryResponse {
    pub delivery_id: Uuid,
    pub requeued: bool,
}

// -- Desks -------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Desk {
    pub desk_id: Uuid,
    pub org_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct NewDesk {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct UpdateDesk {
    pub name: Option<String>,
    /// `None` = leave alone; `Some(None)` = clear; `Some(Some(value))` = set.
    pub description: Option<Option<String>>,
    pub is_active: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BotDeskAssignment {
    pub bot_id: Uuid,
    pub desk_id: Uuid,
    pub org_id: Uuid,
    pub assigned_by: Option<Uuid>,
    pub assigned_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DeskBotsEnvelope {
    pub bots: Vec<BotDeskAssignment>,
}

// -- Limits ------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct ExchangeCapStatus {
    pub scope: String,
    pub cap: u32,
    pub in_use: u32,
    pub source: String,
    pub active_brokers: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UserCapStatus {
    pub org_id: Uuid,
    pub cap: Option<u32>,
    pub in_use: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetentionTableSnapshot {
    pub table: String,
    pub oldest_at: Option<DateTime<Utc>>,
    pub row_count: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetentionStatus {
    pub org_id: Uuid,
    pub retention_days: Option<i32>,
    pub tables: Vec<RetentionTableSnapshot>,
}

// -- Branding ----------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Branding {
    pub org_id: Uuid,
    pub brand_name: Option<String>,
    pub accent_color: Option<String>,
    pub secondary_color: Option<String>,
    pub logo_url: Option<String>,
    pub favicon_url: Option<String>,
    pub theme_mode: Option<String>,
}

/// Partial branding update. `None` leaves a field alone; `Some(None)`
/// clears it; `Some(Some(value))` sets it.
#[derive(Debug, Clone, Default)]
pub struct BrandingPatch {
    pub brand_name: Option<Option<String>>,
    pub accent_color: Option<Option<String>>,
    pub secondary_color: Option<Option<String>>,
    pub logo_url: Option<Option<String>>,
    pub favicon_url: Option<Option<String>>,
    pub theme_mode: Option<Option<String>>,
}

// -- SAML --------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct SamlIdpConfig {
    pub org_id: Uuid,
    pub is_enabled: bool,
    pub idp_entity_id: String,
    pub idp_sso_url: String,
    pub idp_slo_url: Option<String>,
    pub idp_x509_certificate: String,
    pub name_id_format: String,
    pub attribute_mapping: serde_json::Value,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub sp_entity_id: String,
    pub sp_acs_url: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct NewSamlIdpConfig {
    pub idp_entity_id: String,
    pub idp_sso_url: String,
    pub idp_x509_certificate: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idp_slo_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name_id_format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribute_mapping: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_enabled: Option<bool>,
}

// -- SLA ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineStatus {
    Up,
    Degraded,
    Down,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WindowUptime {
    pub label: String,
    pub window_minutes: i64,
    pub up_minutes: i64,
    pub uptime_ratio: f64,
    pub meets_target: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SlaReport {
    pub target: f64,
    pub current_status: EngineStatus,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub windows: Vec<WindowUptime>,
}

// -- API Keys ----------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct ApiKeyView {
    pub key_id: Uuid,
    pub org_id: Uuid,
    pub user_id: Uuid,
    pub prefix: String,
    pub label: Option<String>,
    pub scopes: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct NewApiKey {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateApiKeyResponse {
    pub key_id: Uuid,
    pub prefix: String,
    pub label: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    /// Plaintext API key. Surfaced **exactly once** at creation.
    pub api_key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RevokeApiKeyResponse {
    pub key_id: Uuid,
    pub revoked: bool,
}

// -- Audit -------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct AuditEvent {
    pub event_id: Uuid,
    pub user_id: Uuid,
    pub org_id: Option<Uuid>,
    pub actor_id: Option<Uuid>,
    pub action: String,
    pub resource: String,
    pub metadata: serde_json::Value,
    pub created_at: DateTime<Utc>,
}
