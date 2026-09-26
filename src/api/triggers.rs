//! Event-based triggers — management API.
//!
//! CRUD over `market_triggers`. The evaluation and firing live in
//! `workers::trigger_evaluator`; the edge-trigger state machine lives in
//! `trading::triggers`. This module only validates and persists a user's
//! trigger definitions.

use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::FromRow;
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{UserInfo, UserTier};
use crate::security::feature_gate::{require, Feature};
use crate::trading::scanner::ScanFilter;
use crate::trading::triggers::TriggerAction;

/// How many active triggers a tier may run. Each is evaluated on every matching
/// kline event, so this is a real cost bound and a natural upgrade lever —
/// higher tiers watch more markets at once.
fn max_active_triggers_for_tier(tier: &UserTier) -> i64 {
    match tier {
        // Notify alerts are free — everyone gets a few; the count scales up.
        UserTier::Free => 3,
        UserTier::Basic => 10,
        UserTier::Pro => 30,
        UserTier::Advanced => 75,
        UserTier::VIP => 150,
        UserTier::Fund | UserTier::Enterprise => 500,
    }
}

/// Cooldown floor. Below this a trigger firing at a market boundary could still
/// thrash despite the edge-trigger machine, because a fast oscillation across
/// the threshold produces genuine rising edges.
const MIN_COOLDOWN_SECONDS: i32 = 60;

#[derive(Debug, FromRow)]
struct TriggerRow {
    trigger_id: Uuid,
    name: String,
    symbol: String,
    timeframe: String,
    condition: Value,
    action: Value,
    state: String,
    cooldown_seconds: i32,
    is_active: bool,
    fire_count: i64,
    last_fired_at: Option<DateTime<Utc>>,
    last_evaluated_at: Option<DateTime<Utc>>,
    last_error: Option<String>,
    expires_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct TriggerView {
    pub trigger_id: Uuid,
    pub name: String,
    pub symbol: String,
    pub timeframe: String,
    pub condition: Value,
    pub action: Value,
    pub state: String,
    pub cooldown_seconds: i32,
    pub is_active: bool,
    pub fire_count: i64,
    pub last_fired_at: Option<DateTime<Utc>>,
    pub last_evaluated_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

impl From<TriggerRow> for TriggerView {
    fn from(row: TriggerRow) -> Self {
        Self {
            trigger_id: row.trigger_id,
            name: row.name,
            symbol: row.symbol,
            timeframe: row.timeframe,
            condition: row.condition,
            action: row.action,
            state: row.state,
            cooldown_seconds: row.cooldown_seconds,
            is_active: row.is_active,
            fire_count: row.fire_count,
            last_fired_at: row.last_fired_at,
            last_evaluated_at: row.last_evaluated_at,
            last_error: row.last_error,
            expires_at: row.expires_at,
            created_at: row.created_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateTriggerRequest {
    pub name: Option<String>,
    pub symbol: String,
    pub timeframe: Option<String>,
    /// The condition — a scanner filter (metric + op + value).
    pub condition: ScanFilter,
    /// What to do when the condition crosses true.
    pub action: TriggerAction,
    pub cooldown_seconds: Option<i32>,
    pub expires_at: Option<DateTime<Utc>>,
}

pub async fn create_trigger(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateTriggerRequest>,
) -> Result<Json<Value>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    // Tier gate: any trigger requires Basic+; a trigger that PLACES TRADES
    // requires Pro+, since it moves real money on autopilot. Both checked
    // before validation so a lower tier gets a clean upgrade prompt.
    require(&user.tier, Feature::MarketTriggers)?;
    if matches!(request.action, TriggerAction::Trade { .. }) {
        require(&user.tier, Feature::TradeTriggers)?;
    }

    request
        .condition
        .validate()
        .map_err(|reason| bad_request(&format!("condition: {reason}")))?;
    request
        .action
        .validate()
        .map_err(|reason| bad_request(&format!("action: {reason}")))?;

    // A trade action must target a bot the caller owns, checked here so a bad
    // trigger is rejected at creation rather than silently no-op'ing forever in
    // the worker.
    if let TriggerAction::Trade { bot_id, .. } = &request.action {
        if !user_owns_bot(&app_state, user_id, *bot_id).await {
            return Err(bad_request(
                "action targets a bot that does not exist or is not yours",
            ));
        }
    }

    let symbol = request.symbol.trim().to_uppercase();
    if symbol.is_empty() {
        return Err(bad_request("symbol is required"));
    }

    let timeframe = request
        .timeframe
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("1h")
        .to_string();

    let cooldown = request
        .cooldown_seconds
        .unwrap_or(3600)
        .max(MIN_COOLDOWN_SECONDS);

    let max_active = max_active_triggers_for_tier(&user.tier);
    let active_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM market_triggers WHERE user_id = $1 AND is_active = TRUE",
    )
    .bind(user_id)
    .fetch_one(app_state.pg_reader())
    .await
    .map_err(|_| internal("failed to count triggers"))?;
    if active_count >= max_active {
        return Err(bad_request(&format!(
            "Your plan allows {max_active} active triggers and you're at the limit. Delete one or upgrade for more."
        )));
    }

    let condition_json =
        serde_json::to_value(&request.condition).map_err(|_| internal("bad condition"))?;
    let action_json = serde_json::to_value(&request.action).map_err(|_| internal("bad action"))?;

    let name = request
        .name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Trigger")
        .to_string();

    let row: TriggerRow = sqlx::query_as(
        r#"
        INSERT INTO market_triggers (
            user_id, name, symbol, timeframe, condition, action, cooldown_seconds, expires_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        RETURNING trigger_id, name, symbol, timeframe, condition, action, state,
                  cooldown_seconds, is_active, fire_count, last_fired_at,
                  last_evaluated_at, last_error, expires_at, created_at
        "#,
    )
    .bind(user_id)
    .bind(&name)
    .bind(&symbol)
    .bind(&timeframe)
    .bind(&condition_json)
    .bind(&action_json)
    .bind(cooldown)
    .bind(request.expires_at)
    .fetch_one(app_state.pg_writer())
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to create trigger");
        internal("failed to create trigger")
    })?;

    Ok(Json(json!({
        "success": true,
        "trigger": TriggerView::from(row),
    })))
}

pub async fn list_triggers(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Value>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    let rows: Vec<TriggerRow> = sqlx::query_as(
        r#"
        SELECT trigger_id, name, symbol, timeframe, condition, action, state,
               cooldown_seconds, is_active, fire_count, last_fired_at,
               last_evaluated_at, last_error, expires_at, created_at
        FROM market_triggers
        WHERE user_id = $1
        ORDER BY created_at DESC
        "#,
    )
    .bind(user_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| internal("failed to list triggers"))?;

    let triggers: Vec<TriggerView> = rows.into_iter().map(TriggerView::from).collect();
    Ok(Json(json!({ "success": true, "triggers": triggers })))
}

#[derive(Debug, Deserialize)]
pub struct UpdateTriggerRequest {
    pub is_active: Option<bool>,
    pub cooldown_seconds: Option<i32>,
    pub name: Option<String>,
}

pub async fn update_trigger(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(trigger_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateTriggerRequest>,
) -> Result<Json<Value>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    // Re-activating a trigger re-arms it. A trigger that was disabled while in
    // the `fired` state would otherwise resume already-fired and never trigger
    // until it happened to re-arm — surprising, and the opposite of what
    // "turn it back on" means.
    let rearm = request.is_active == Some(true);

    let result = sqlx::query(
        r#"
        UPDATE market_triggers
        SET is_active = COALESCE($3, is_active),
            cooldown_seconds = GREATEST(COALESCE($4, cooldown_seconds), $5),
            name = COALESCE($6, name),
            state = CASE WHEN $7 THEN 'armed' ELSE state END,
            updated_at = NOW()
        WHERE trigger_id = $1 AND user_id = $2
        "#,
    )
    .bind(trigger_id)
    .bind(user_id)
    .bind(request.is_active)
    .bind(request.cooldown_seconds)
    .bind(MIN_COOLDOWN_SECONDS)
    .bind(
        request
            .name
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty()),
    )
    .bind(rearm)
    .execute(app_state.pg_writer())
    .await
    .map_err(|_| internal("failed to update trigger"))?;

    if result.rows_affected() == 0 {
        return Err(not_found("trigger not found"));
    }
    Ok(Json(json!({ "success": true, "trigger_id": trigger_id })))
}

pub async fn delete_trigger(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(trigger_id): Path<Uuid>,
) -> Result<Json<Value>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    let result = sqlx::query("DELETE FROM market_triggers WHERE trigger_id = $1 AND user_id = $2")
        .bind(trigger_id)
        .bind(user_id)
        .execute(app_state.pg_writer())
        .await
        .map_err(|_| internal("failed to delete trigger"))?;

    if result.rows_affected() == 0 {
        return Err(not_found("trigger not found"));
    }
    Ok(Json(json!({ "success": true, "deleted": trigger_id })))
}

async fn user_owns_bot(app_state: &AppState, user_id: Uuid, bot_id: Uuid) -> bool {
    #[derive(scylla::DeserializeRow)]
    struct Exists {
        #[allow(dead_code)]
        bot_id: Uuid,
    }
    let rows: Vec<Exists> = app_state
        .cassandra
        .execute_typed(
            "SELECT bot_id FROM trading_bots WHERE user_id = ? AND bot_id = ?",
            (user_id, bot_id),
            scylla::statement::Consistency::One,
        )
        .await
        .unwrap_or_default();
    !rows.is_empty()
}

fn bad_request(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

fn not_found(message: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

fn internal(message: &str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}
