use axum::{
    extract::{Extension, Query, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::AppState;
use crate::risk::{RiskLimits, RiskService};
use crate::security::auth::{require_org_role, OrgRole, UserInfo};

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

    // ── "Risk Management Layer" (Phase 5) — portfolio-level percentage caps ──
    #[serde(default)]
    pub max_total_exposure_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub max_single_position_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub max_concurrent_positions: Option<i32>,
    #[serde(default)]
    pub max_daily_trades: Option<i32>,
    #[serde(default)]
    pub max_portfolio_leverage: Option<rust_decimal::Decimal>,

    // ── Position-level rules ──
    #[serde(default)]
    pub require_stop_loss: Option<bool>,
    #[serde(default)]
    pub min_position_usd: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub gap_risk_multiplier: Option<rust_decimal::Decimal>,

    // ── Tiered equity-drawdown circuit breakers ──
    #[serde(default)]
    pub daily_dd_reduce_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub daily_dd_halt_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub weekly_dd_reduce_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub weekly_dd_halt_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub peak_dd_halt_pct: Option<rust_decimal::Decimal>,
    #[serde(default)]
    pub dd_reduce_size_mult: Option<rust_decimal::Decimal>,
    /// `"halt_only"` (default) or `"auto_liquidate"`.
    #[serde(default)]
    pub breaker_action: Option<String>,
    /// Operators may set/clear the hard-halt latch directly (the peak-DD breaker
    /// sets it automatically; use the reset endpoint to clear it).
    #[serde(default)]
    pub hard_halted: Option<bool>,
    /// Max tolerated slippage (bps) — market orders become LIMIT-IOC at
    /// quote±bps. `None` leaves orders as plain MARKET.
    #[serde(default)]
    pub max_slippage_bps: Option<rust_decimal::Decimal>,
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
        max_total_exposure_pct: request.max_total_exposure_pct,
        max_single_position_pct: request.max_single_position_pct,
        max_concurrent_positions: request.max_concurrent_positions,
        max_daily_trades: request.max_daily_trades,
        max_portfolio_leverage: request.max_portfolio_leverage,
        require_stop_loss: request.require_stop_loss,
        min_position_usd: request.min_position_usd,
        gap_risk_multiplier: request.gap_risk_multiplier,
        daily_dd_reduce_pct: request.daily_dd_reduce_pct,
        daily_dd_halt_pct: request.daily_dd_halt_pct,
        weekly_dd_reduce_pct: request.weekly_dd_reduce_pct,
        weekly_dd_halt_pct: request.weekly_dd_halt_pct,
        peak_dd_halt_pct: request.peak_dd_halt_pct,
        dd_reduce_size_mult: request.dd_reduce_size_mult,
        breaker_action: request.breaker_action,
        hard_halted: request.hard_halted,
        max_slippage_bps: request.max_slippage_bps,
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

#[derive(Debug, Deserialize)]
pub struct ResetHardHaltRequest {
    pub org_id: Option<Uuid>,
    pub scope_type: String,
    pub scope_id: Uuid,
}

/// Clear the peak-drawdown hard-halt latch (and any active reduce/halt windows)
/// for a scope. This is the explicit manual reset the breaker requires before
/// trading can resume. Org scope needs Admin; user scope needs only the caller.
pub async fn reset_hard_halt(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<ResetHardHaltRequest>,
) -> Result<Json<RiskLimitResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let service = RiskService::new(app_state.cassandra.clone());
    if let Some(org_id) = request.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        service
            .reset_hard_halt(org_id, "org", &request.scope_type, request.scope_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    } else {
        service
            .reset_hard_halt(user_id, "user", &request.scope_type, request.scope_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    Ok(Json(RiskLimitResponse { success: true }))
}

// ── External cash flows (deposits / withdrawals) ────────────────────────────
//
// The account-scope drawdown breaker measures an exchange account's equity
// curve. Moving money in or out changes equity without any trading gain or
// loss, so it must be recorded here: a withdrawal otherwise reads as a
// drawdown (and can latch the peak hard halt), and a deposit lifts the peak
// and masks later losses. Flows are identified by the bot whose exchange
// account they hit (all bots sharing a stored credential share one account).

#[derive(Debug, Deserialize)]
pub struct CashFlowRequest {
    /// Any bot trading on the affected exchange account.
    pub bot_id: Uuid,
    /// Signed amount in the quote currency (USD-equivalent): deposit > 0,
    /// withdrawal < 0.
    pub amount: rust_decimal::Decimal,
    /// When the transfer happened (defaults to now).
    #[serde(default)]
    pub occurred_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Caller-supplied idempotency key (e.g. the exchange's transfer id).
    /// A repeat with the same key is ignored.
    #[serde(default)]
    pub external_id: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CashFlowRecordResponse {
    pub success: bool,
    /// False when this `external_id` was already recorded.
    pub recorded: bool,
    pub account_scope_id: Uuid,
}

#[derive(Debug, Deserialize)]
pub struct CashFlowQuery {
    pub bot_id: Uuid,
    #[serde(default)]
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct CashFlowListResponse {
    pub account_scope_id: Uuid,
    pub flows: Vec<crate::risk::CashFlow>,
}

#[derive(scylla::DeserializeRow)]
struct BotAccountRow {
    broker: String,
    simulation_mode: bool,
    credential_id: Option<Uuid>,
    api_key_encrypted: Option<String>,
}

/// Resolve (and authorize — the row must belong to the caller) the exchange
/// account a bot trades on.
async fn account_scope_for_bot(app_state: &AppState, user_id: Uuid, bot_id: Uuid) -> Result<Uuid, StatusCode> {
    let rows: Vec<BotAccountRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT broker, simulation_mode, credential_id, api_key_encrypted FROM trading_bots WHERE user_id = ? AND bot_id = ?",
            (user_id, bot_id),
            scylla::statement::Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if row.simulation_mode {
        // Paper bots have no exchange account curve.
        return Err(StatusCode::UNPROCESSABLE_ENTITY);
    }
    Ok(crate::risk::account_scope_id(
        user_id,
        &row.broker,
        row.credential_id,
        row.api_key_encrypted.as_deref(),
    ))
}

pub async fn record_cash_flow(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CashFlowRequest>,
) -> Result<Json<CashFlowRecordResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    if request.amount.is_zero() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let account_scope_id = account_scope_for_bot(&app_state, user_id, request.bot_id).await?;
    let external_id = request
        .external_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let recorded = RiskService::new(app_state.cassandra.clone())
        .record_cash_flow(
            user_id,
            account_scope_id,
            request.amount,
            request.occurred_at.unwrap_or_else(chrono::Utc::now),
            "manual",
            &external_id,
            request.note.as_deref(),
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(CashFlowRecordResponse { success: true, recorded, account_scope_id }))
}

pub async fn list_cash_flows(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(query): Query<CashFlowQuery>,
) -> Result<Json<CashFlowListResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let account_scope_id = account_scope_for_bot(&app_state, user_id, query.bot_id).await?;
    let flows = RiskService::new(app_state.cassandra.clone())
        .list_cash_flows(user_id, account_scope_id, query.limit.unwrap_or(50))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(CashFlowListResponse { account_scope_id, flows }))
}
