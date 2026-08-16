//! DTOs for **real** copy trading: browsing live exchange lead traders and
//! managing a user's subscriptions to them. Distinct from `copy_trading` (the
//! preset catalog) — these mirror real traders' live positions.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A lead trader surfaced to the UI from the cached `lead_traders` table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeadTraderResponse {
    pub exchange: String,
    pub uid: String,
    pub display_name: String,
    pub instrument_type: String,
    pub roi_pct: f64,
    pub pnl_usd: f64,
    pub win_rate_pct: f64,
    pub aum_usd: f64,
    pub followers: i64,
    pub trade_days: i64,
    pub max_drawdown_pct: f64,
    pub symbols: Vec<String>,
    pub profile_url: Option<String>,
    /// Composite ranking score (see `copytrade::leader_score`).
    pub score: f64,
    /// When this row was last refreshed by the ingestion worker (RFC3339).
    pub snapshot_at: Option<String>,
}

/// One of a leader's current open positions (for the detail view).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeadTraderPositionResponse {
    pub symbol: String,
    pub side: String,
    pub size: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
    pub leverage: Option<i32>,
}

/// Leader detail = metadata + current positions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeadTraderDetailResponse {
    #[serde(flatten)]
    pub trader: LeadTraderResponse,
    pub positions: Vec<LeadTraderPositionResponse>,
}

/// Create a subscription that mirrors a lead trader into the user's account.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateCopySubscription {
    pub exchange: String,
    pub leader_uid: String,
    /// Vault credential the follower trades with. Optional only when
    /// `simulation_mode` is true (paper mirror needs no key).
    pub follower_credential_id: Option<Uuid>,
    /// "fixed_notional" (USD per copied position) or "proportional" (multiplier).
    #[serde(default = "default_copy_mode")]
    pub copy_mode: String,
    pub allocation: Decimal,
    #[serde(default)]
    pub max_notional_per_trade: Option<Decimal>,
    #[serde(default)]
    pub max_open_positions: Option<i32>,
    #[serde(default)]
    pub leverage_cap: Option<i32>,
    #[serde(default)]
    pub include_symbols: Vec<String>,
    #[serde(default)]
    pub exclude_symbols: Vec<String>,
    /// Defaults to true: new subscriptions paper-trade until the user goes live.
    #[serde(default = "default_true")]
    pub simulation_mode: bool,
}

fn default_copy_mode() -> String {
    "fixed_notional".to_string()
}

fn default_true() -> bool {
    true
}

/// Patch a subscription. All fields optional.
#[derive(Debug, Clone, Deserialize)]
pub struct UpdateCopySubscription {
    pub is_active: Option<bool>,
    pub simulation_mode: Option<bool>,
    pub copy_mode: Option<String>,
    pub allocation: Option<Decimal>,
    pub max_notional_per_trade: Option<Decimal>,
    pub max_open_positions: Option<i32>,
    pub leverage_cap: Option<i32>,
    pub include_symbols: Option<Vec<String>>,
    pub exclude_symbols: Option<Vec<String>>,
    pub follower_credential_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CopySubscriptionResponse {
    pub sub_id: Uuid,
    pub exchange: String,
    pub leader_uid: String,
    pub leader_name: String,
    pub follower_credential_id: Option<Uuid>,
    pub follower_broker: String,
    pub copy_mode: String,
    pub allocation: Decimal,
    pub max_notional_per_trade: Decimal,
    pub max_open_positions: i32,
    pub leverage_cap: Option<i32>,
    pub include_symbols: Vec<String>,
    pub exclude_symbols: Vec<String>,
    pub simulation_mode: bool,
    pub is_active: bool,
    pub total_mirrored: i32,
    pub successful_mirrors: i32,
    pub failed_mirrors: i32,
    pub total_profit_loss: Decimal,
    pub last_mirrored_at: Option<String>,
    pub created_at: Option<String>,
}
