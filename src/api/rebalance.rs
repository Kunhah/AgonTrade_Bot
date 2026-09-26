//! HTTP handlers for rebalance plans.
//!
//! Surface mirrors the DCA / limit-orders endpoints: create / list / get /
//! update / delete, plus a manual `execute` trigger that bypasses the drift
//! threshold (still respects `min_trade_value` and broker simulation_mode).

use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::api::AppState;
use crate::database::cassandra_helpers::{
    from_cassandra_decimal, to_cassandra_decimal, RebalancePlanRow,
};
use crate::models::{
    CreateRebalancePlan, RebalancePlanResponse, RebalanceTarget, UpdateRebalancePlan,
};
use crate::portfolio::rebalance::{
    execute_rebalance, persist_outcome, plan_from_row, validate_targets,
};
use crate::security::auth::UserInfo;

#[derive(scylla::SerializeRow)]
struct InsertRebalancePlanParams {
    user_id: Uuid,
    plan_id: Uuid,
    bot_id: Uuid,
    name: String,
    quote_asset: String,
    targets: String,
    drift_threshold: CqlDecimal,
    min_trade_value: CqlDecimal,
    cooldown_seconds: i32,
    is_active: bool,
    last_rebalanced_at: Option<CqlTimestamp>,
    last_check_at: Option<CqlTimestamp>,
    last_error: Option<String>,
    created_at: CqlTimestamp,
    updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, DeserializeRow)]
struct BotExistsRow {
    // Empty Cassandra rows aren't supported by the typed deserializer; this
    // field is selected to confirm the bot exists and is otherwise unused.
    #[allow(dead_code)]
    bot_id: Uuid,
}

pub async fn create_rebalance_plan(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateRebalancePlan>,
) -> Result<Json<RebalancePlanResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    if let Err(err) = validate_targets(&request.targets, &request.quote_asset) {
        tracing::warn!("rejecting rebalance plan: {err}");
        return Err(StatusCode::BAD_REQUEST);
    }
    if request.drift_threshold <= Decimal::ZERO || request.drift_threshold > Decimal::ONE {
        return Err(StatusCode::BAD_REQUEST);
    }
    let min_trade_value = request.min_trade_value.unwrap_or(Decimal::ZERO);
    if min_trade_value < Decimal::ZERO {
        return Err(StatusCode::BAD_REQUEST);
    }
    let cooldown_seconds = request.cooldown_seconds.unwrap_or(300);
    if cooldown_seconds < 0 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let bot_check_q = "SELECT bot_id FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let bot_rows: Vec<BotExistsRow> = app_state
        .cassandra
        .execute_typed(bot_check_q, (user_id, request.bot_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if bot_rows.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }

    let plan_id = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let targets_json =
        serde_json::to_string(&request.targets).map_err(|_| StatusCode::BAD_REQUEST)?;
    let drift_threshold_dec =
        to_cassandra_decimal(&request.drift_threshold).map_err(|_| StatusCode::BAD_REQUEST)?;
    let min_trade_value_dec =
        to_cassandra_decimal(&min_trade_value).map_err(|_| StatusCode::BAD_REQUEST)?;

    let insert_q = r#"
        INSERT INTO rebalance_plans (
            user_id, plan_id, bot_id, name, quote_asset, targets,
            drift_threshold, min_trade_value, cooldown_seconds, is_active,
            last_rebalanced_at, last_check_at, last_error,
            created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    let params = InsertRebalancePlanParams {
        user_id,
        plan_id,
        bot_id: request.bot_id,
        name: request.name,
        quote_asset: request.quote_asset.to_uppercase(),
        targets: targets_json,
        drift_threshold: drift_threshold_dec,
        min_trade_value: min_trade_value_dec,
        cooldown_seconds,
        is_active: request.is_active.unwrap_or(true),
        last_rebalanced_at: None,
        last_check_at: None,
        last_error: None,
        created_at: CqlTimestamp(now),
        updated_at: None,
    };
    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(RebalancePlanResponse {
        success: true,
        message: "Rebalance plan created".to_string(),
        plan_id: Some(plan_id),
    }))
}

pub async fn list_rebalance_plans(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let query = "SELECT * FROM rebalance_plans WHERE user_id = ?";
    let rows: Vec<RebalancePlanRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut plans = Vec::with_capacity(rows.len());
    for row in rows {
        plans.push(row_to_response_json(row).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?);
    }
    Ok(Json(plans))
}

pub async fn get_rebalance_plan(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(plan_id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let query = "SELECT * FROM rebalance_plans WHERE user_id = ? AND plan_id = ?";
    let rows: Vec<RebalancePlanRow> = app_state
        .cassandra
        .execute_typed(query, (user_id, plan_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(
        row_to_response_json(row).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
    ))
}

pub async fn update_rebalance_plan(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(plan_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateRebalancePlan>,
) -> Result<Json<RebalancePlanResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();
    let load_q = "SELECT * FROM rebalance_plans WHERE user_id = ? AND plan_id = ?";
    let rows: Vec<RebalancePlanRow> = app_state
        .cassandra
        .execute_typed(load_q, (user_id, plan_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let existing = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    let quote_asset = existing.quote_asset.clone();

    if let Some(name) = request.name {
        app_state
            .cassandra
            .execute_void(
                "UPDATE rebalance_plans SET name = ?, updated_at = ? WHERE user_id = ? AND plan_id = ?",
                (name, now, user_id, plan_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(targets) = request.targets {
        validate_targets(&targets, &quote_asset).map_err(|_| StatusCode::BAD_REQUEST)?;
        let json = serde_json::to_string(&targets).map_err(|_| StatusCode::BAD_REQUEST)?;
        app_state
            .cassandra
            .execute_void(
                "UPDATE rebalance_plans SET targets = ?, updated_at = ? WHERE user_id = ? AND plan_id = ?",
                (json, now, user_id, plan_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(threshold) = request.drift_threshold {
        if threshold <= Decimal::ZERO || threshold > Decimal::ONE {
            return Err(StatusCode::BAD_REQUEST);
        }
        let dec = to_cassandra_decimal(&threshold).map_err(|_| StatusCode::BAD_REQUEST)?;
        app_state
            .cassandra
            .execute_void(
                "UPDATE rebalance_plans SET drift_threshold = ?, updated_at = ? WHERE user_id = ? AND plan_id = ?",
                (dec, now, user_id, plan_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(min_trade_value) = request.min_trade_value {
        if min_trade_value < Decimal::ZERO {
            return Err(StatusCode::BAD_REQUEST);
        }
        let dec = to_cassandra_decimal(&min_trade_value).map_err(|_| StatusCode::BAD_REQUEST)?;
        app_state
            .cassandra
            .execute_void(
                "UPDATE rebalance_plans SET min_trade_value = ?, updated_at = ? WHERE user_id = ? AND plan_id = ?",
                (dec, now, user_id, plan_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(cooldown_seconds) = request.cooldown_seconds {
        if cooldown_seconds < 0 {
            return Err(StatusCode::BAD_REQUEST);
        }
        app_state
            .cassandra
            .execute_void(
                "UPDATE rebalance_plans SET cooldown_seconds = ?, updated_at = ? WHERE user_id = ? AND plan_id = ?",
                (cooldown_seconds, now, user_id, plan_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(is_active) = request.is_active {
        app_state
            .cassandra
            .execute_void(
                "UPDATE rebalance_plans SET is_active = ?, updated_at = ? WHERE user_id = ? AND plan_id = ?",
                (is_active, now, user_id, plan_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    Ok(Json(RebalancePlanResponse {
        success: true,
        message: "Rebalance plan updated".to_string(),
        plan_id: Some(plan_id),
    }))
}

pub async fn delete_rebalance_plan(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(plan_id): Path<Uuid>,
) -> Result<Json<RebalancePlanResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    app_state
        .cassandra
        .execute_void(
            "DELETE FROM rebalance_plans WHERE user_id = ? AND plan_id = ?",
            (user_id, plan_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(RebalancePlanResponse {
        success: true,
        message: "Rebalance plan deleted".to_string(),
        plan_id: Some(plan_id),
    }))
}

pub async fn execute_rebalance_plan(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(plan_id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let load_q = "SELECT * FROM rebalance_plans WHERE user_id = ? AND plan_id = ?";
    let rows: Vec<RebalancePlanRow> = app_state
        .cassandra
        .execute_typed(load_q, (user_id, plan_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    let plan = plan_from_row(row).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let report = execute_rebalance(app_state.cassandra.clone(), &plan, true)
        .await
        .map_err(|err| {
            tracing::warn!("manual rebalance failed for plan {}: {err:?}", plan.plan_id);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    if let Err(err) = persist_outcome(app_state.cassandra.as_ref(), &plan, &report).await {
        tracing::warn!(
            "failed to persist manual rebalance outcome for plan {}: {err:?}",
            plan.plan_id
        );
    }
    Ok(Json(json!({
        "success": true,
        "plan_id": plan.plan_id,
        "event_type": report.outcome.event_type,
        "total_value": report.outcome.total_value,
        "drift": report.outcome.drift,
        "orders": report.outcome.orders,
    })))
}

fn row_to_response_json(row: RebalancePlanRow) -> anyhow::Result<Value> {
    let targets: Vec<RebalanceTarget> = serde_json::from_str(&row.targets)?;
    let drift_threshold = from_cassandra_decimal(row.drift_threshold)?;
    let min_trade_value = from_cassandra_decimal(row.min_trade_value)?;
    let last_rebalanced_at = row
        .last_rebalanced_at
        .map(|t| t.0)
        .and_then(DateTime::<Utc>::from_timestamp_millis);
    let last_check_at = row
        .last_check_at
        .map(|t| t.0)
        .and_then(DateTime::<Utc>::from_timestamp_millis);
    let created_at = DateTime::<Utc>::from_timestamp_millis(row.created_at.0);
    let updated_at = row
        .updated_at
        .map(|t| t.0)
        .and_then(DateTime::<Utc>::from_timestamp_millis);
    Ok(json!({
        "plan_id": row.plan_id,
        "bot_id": row.bot_id,
        "name": row.name,
        "quote_asset": row.quote_asset,
        "targets": targets,
        "drift_threshold": drift_threshold,
        "min_trade_value": min_trade_value,
        "cooldown_seconds": row.cooldown_seconds,
        "is_active": row.is_active,
        "last_rebalanced_at": last_rebalanced_at,
        "last_check_at": last_check_at,
        "last_error": row.last_error,
        "created_at": created_at,
        "updated_at": updated_at,
    }))
}
