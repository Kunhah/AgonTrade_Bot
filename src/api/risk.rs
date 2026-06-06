use axum::{
    Json as JsonBody,
    extract::{Extension, Query, State},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::AppState;
use crate::risk::{RiskLimits, RiskService};
use crate::security::auth::{OrgRole, UserInfo, require_org_role};

#[derive(Debug, Deserialize)]
pub struct RiskLimitUpsertRequest {
    pub org_id: Option<Uuid>,
    pub scope_type: String,
    pub scope_id: Uuid,
    pub max_position_size: Option<rust_decimal::Decimal>,
    pub max_daily_loss: Option<rust_decimal::Decimal>,
    pub max_notional_per_order: Option<rust_decimal::Decimal>,
    pub max_daily_notional: Option<rust_decimal::Decimal>,
    pub max_open_orders: Option<i32>,
    pub max_leverage: Option<i32>,
    pub allowed_margin_types: Option<Vec<String>>,
    pub kill_switch: Option<bool>,
    pub is_paused: Option<bool>,
    #[serde(default)]
    pub max_aggregate_notional: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub max_symbol_notional: Option<rust_decimal::Decimal>,
    /// Auto circuit breaker: trip after this many consecutive losing closes.
    #[serde(default)]
    pub max_consecutive_losses: Option<i32>,
    /// Auto circuit breaker: trip on this fractional give-back (0..1) from the
    /// day's intraday peak realized PnL.
    #[serde(default)]
    pub max_daily_drawdown_pct: Option<rust_decimal::Decimal>,
    /// Cap on variance-based effective exposure across correlated positions.
    #[serde(default)]
    pub max_correlation_adjusted_notional: Option<rust_decimal::Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct RiskLimitQuery {
    pub org_id: Option<Uuid>,
    pub scope_type: String,
    pub scope_id: Uuid,
}

#[derive(Debug, Serialize)]
pub struct RiskLimitResponse {
    pub success: bool,
}

pub async fn upsert_risk_limits(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<RiskLimitUpsertRequest>,
) -> Result<Json<RiskLimitResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let service = RiskService::new(app_state.cassandra.clone());
    let limits = RiskLimits {
        max_position_size: request.max_position_size,
        max_daily_loss: request.max_daily_loss,
        max_notional_per_order: request.max_notional_per_order,
        max_daily_notional: request.max_daily_notional,
        max_open_orders: request.max_open_orders,
        max_leverage: request.max_leverage,
        allowed_margin_types: request.allowed_margin_types,
        kill_switch: request.kill_switch,
        is_paused: request.is_paused,
        max_aggregate_notional: request.max_aggregate_notional,
        max_symbol_notional: request.max_symbol_notional,
        max_consecutive_losses: request.max_consecutive_losses,
        max_daily_drawdown_pct: request.max_daily_drawdown_pct,
        max_correlation_adjusted_notional: request.max_correlation_adjusted_notional,
    };

    if let Some(org_id) = request.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        service
            .upsert_org_limits(org_id, &request.scope_type, request.scope_id, limits)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    } else {
        service
            .upsert_limits(user_id, &request.scope_type, request.scope_id, limits)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    Ok(Json(RiskLimitResponse { success: true }))
}

pub async fn get_risk_limits(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(request): Query<RiskLimitQuery>,
) -> Result<Json<RiskLimits>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let service = RiskService::new(app_state.cassandra.clone());
    let limits = if let Some(org_id) = request.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        service
            .get_org_limits(org_id, &request.scope_type, request.scope_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    } else {
        service
            .get_limits(user_id, &request.scope_type, request.scope_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    Ok(Json(limits))
}
