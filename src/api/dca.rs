use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::api::{lead_scoring, AppState};
use crate::database::cassandra_helpers::{
    from_cassandra_decimal, to_cassandra_decimal, DCAStrategyRow,
};
use crate::models::{CreateDCAStrategy, DCAStrategyResponse, UpdateDCAStrategy};
use crate::security::auth::UserInfo;

#[derive(scylla::SerializeRow)]
struct InsertParams<'a> {
    user_id: Uuid,
    strategy_id: Uuid,
    bot_id: Uuid,
    broker: String,
    symbol: &'a str,
    active: bool,
    interval_type: &'a str,
    interval_value: i32,
    next_execution: i64,
    amount_per_execution: CqlDecimal,
    total_budget: CqlDecimal,
    remaining_budget: CqlDecimal,
    executions: i32,
    successes: i32,
    failures: i32,
    zero1: CqlDecimal,
    zero2: CqlDecimal,
    last_error: Option<String>,
    created_at: CqlTimestamp,
    last_execution_at: Option<CqlTimestamp>,
    updated_at: Option<CqlTimestamp>,
    expires_at: Option<CqlTimestamp>,
}

#[derive(Debug, DeserializeRow)]
struct BotBrokerRow {
    broker: String,
}

pub async fn create_dca_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateDCAStrategy>,
) -> Result<Json<DCAStrategyResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let bot_query = "SELECT broker FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let bot_rows: Vec<BotBrokerRow> = app_state
        .cassandra
        .execute_typed(bot_query, (user_id, request.bot_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_row = bot_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    let broker = bot_row.broker;

    let strategy_id = Uuid::new_v4();
    let now = Utc::now();

    let next_execution = match request.interval_type.as_str() {
        "minutes" => now + Duration::minutes(request.interval_value as i64),
        "hours" => now + Duration::hours(request.interval_value as i64),
        "days" => now + Duration::days(request.interval_value as i64),
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    let amount_per_execution =
        to_cassandra_decimal(&request.amount_per_execution).map_err(|_| StatusCode::BAD_REQUEST)?;
    let total_budget =
        to_cassandra_decimal(&request.total_budget).map_err(|_| StatusCode::BAD_REQUEST)?;
    let zero_decimal =
        to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let insert_q = r#"
        INSERT INTO dca_strategies (
            user_id, strategy_id, bot_id, broker, symbol, is_active,
            interval_type, interval_value, next_execution_at,
            amount_per_execution, total_budget, remaining_budget,
            total_executions, successful_executions, failed_executions,
            total_invested, average_buy_price, last_error,
            created_at, last_execution_at, updated_at, expires_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let params = InsertParams {
        user_id,
        strategy_id,
        bot_id: request.bot_id,
        broker,
        symbol: request.symbol.as_str(),
        active: true,
        interval_type: request.interval_type.as_str(),
        interval_value: request.interval_value,
        next_execution: next_execution.timestamp_millis(),
        amount_per_execution: amount_per_execution.clone(),
        total_budget: total_budget.clone(),
        remaining_budget: total_budget,
        executions: 0,
        successes: 0,
        failures: 0,
        zero1: zero_decimal.clone(),
        zero2: zero_decimal,
        last_error: None,
        created_at: CqlTimestamp(now.timestamp_millis()),
        last_execution_at: None,
        updated_at: None,
        expires_at: request
            .expires_at
            .map(|dt| CqlTimestamp(dt.timestamp_millis())),
    };

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "dca_created",
    )
    .await;

    Ok(Json(DCAStrategyResponse {
        success: true,
        message: "DCA strategy created successfully".to_string(),
        strategy_id: Some(strategy_id),
        next_execution_at: Some(next_execution),
    }))
}

pub async fn list_dca_strategies(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM dca_strategies WHERE user_id = ?";

    let rows: Vec<DCAStrategyRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut strategies = Vec::with_capacity(rows.len());

    for row in rows {
        let amount_per_execution = from_cassandra_decimal(row.amount_per_execution)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let total_budget = from_cassandra_decimal(row.total_budget)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let remaining_budget = from_cassandra_decimal(row.remaining_budget)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let next_execution_at = DateTime::<Utc>::from_timestamp_millis(row.next_execution_at.0);
        let created_at = DateTime::<Utc>::from_timestamp_millis(row.created_at.0);
        let last_execution_at = row
            .last_execution_at
            .map(|t| t.0)
            .and_then(DateTime::<Utc>::from_timestamp_millis);
        let updated_at = row
            .updated_at
            .map(|t| t.0)
            .and_then(DateTime::<Utc>::from_timestamp_millis);

        strategies.push(json!({
            "strategy_id": row.strategy_id,
            "bot_id": row.bot_id,
            "broker": row.broker,
            "symbol": row.symbol,
            "interval_type": row.interval_type,
            "interval_value": row.interval_value,
            "amount_per_execution": amount_per_execution,
            "total_budget": total_budget,
            "remaining_budget": remaining_budget,
            "total_executions": row.total_executions,
            "successful_executions": row.successful_executions,
            "failed_executions": row.failed_executions,
            "total_invested": from_cassandra_decimal(row.total_invested)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            "average_buy_price": from_cassandra_decimal(row.average_buy_price)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            "is_active": row.is_active,
            "next_execution_at": next_execution_at,
            "created_at": created_at,
            "last_execution_at": last_execution_at,
            "updated_at": updated_at,
            "expires_at": row.expires_at.map(|t| t.0).and_then(DateTime::<Utc>::from_timestamp_millis),
        }));
    }

    Ok(Json(strategies))
}

pub async fn get_dca_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM dca_strategies WHERE user_id = ? AND strategy_id = ?";

    let rows: Vec<DCAStrategyRow> = app_state
        .cassandra
        .execute_typed(query, (user_id, strategy_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let amount = from_cassandra_decimal(row.amount_per_execution)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let total_budget =
        from_cassandra_decimal(row.total_budget).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let remaining = from_cassandra_decimal(row.remaining_budget)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let next_execution_at = DateTime::<Utc>::from_timestamp_millis(row.next_execution_at.0);
    let created_at = DateTime::<Utc>::from_timestamp_millis(row.created_at.0);
    let last_execution_at = row
        .last_execution_at
        .map(|t| t.0)
        .and_then(DateTime::<Utc>::from_timestamp_millis);
    let updated_at = row
        .updated_at
        .map(|t| t.0)
        .and_then(DateTime::<Utc>::from_timestamp_millis);

    Ok(Json(json!({
        "strategy_id": row.strategy_id,
        "bot_id": row.bot_id,
        "broker": row.broker,
        "symbol": row.symbol,
        "interval_type": row.interval_type,
        "interval_value": row.interval_value,
        "amount_per_execution": amount,
        "total_budget": total_budget,
        "remaining_budget": remaining,
        "total_executions": row.total_executions,
        "successful_executions": row.successful_executions,
        "failed_executions": row.failed_executions,
        "total_invested": from_cassandra_decimal(row.total_invested)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        "average_buy_price": from_cassandra_decimal(row.average_buy_price)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        "is_active": row.is_active,
        "next_execution_at": next_execution_at,
        "created_at": created_at,
        "last_execution_at": last_execution_at,
        "updated_at": updated_at,
        "expires_at": row.expires_at.map(|t| t.0).and_then(DateTime::<Utc>::from_timestamp_millis),
    })))
}

pub async fn update_dca_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateDCAStrategy>,
) -> Result<Json<DCAStrategyResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let check_query = "SELECT * FROM dca_strategies WHERE user_id = ? AND strategy_id = ?";
    let rows: Vec<DCAStrategyRow> = app_state
        .cassandra
        .execute_typed(check_query, (user_id, strategy_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    let now = Utc::now().timestamp_millis();
    let current_interval_type = row.interval_type.clone();
    let current_interval_value = row.interval_value;
    let current_remaining_budget = from_cassandra_decimal(row.remaining_budget)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let Some(is_active) = request.is_active {
        let update_query = "UPDATE dca_strategies SET is_active = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
        app_state
            .cassandra
            .execute_void(
                update_query,
                (is_active, now, user_id, strategy_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(amount_per_execution) = request.amount_per_execution {
        let dec =
            to_cassandra_decimal(&amount_per_execution).map_err(|_| StatusCode::BAD_REQUEST)?;
        let update_query = "UPDATE dca_strategies SET amount_per_execution = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
        app_state
            .cassandra
            .execute_void(
                update_query,
                (dec, now, user_id, strategy_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(total_budget) = request.total_budget {
        let total_budget_dec =
            to_cassandra_decimal(&total_budget).map_err(|_| StatusCode::BAD_REQUEST)?;
        let adjusted_remaining = if current_remaining_budget > total_budget {
            total_budget
        } else {
            current_remaining_budget
        };
        let remaining_budget_dec =
            to_cassandra_decimal(&adjusted_remaining).map_err(|_| StatusCode::BAD_REQUEST)?;
        let update_query = "UPDATE dca_strategies SET total_budget = ?, remaining_budget = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
        app_state
            .cassandra
            .execute_void(
                update_query,
                (
                    total_budget_dec,
                    remaining_budget_dec,
                    now,
                    user_id,
                    strategy_id,
                ),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if request.interval_type.is_some() || request.interval_value.is_some() {
        let interval_type = request
            .interval_type
            .as_deref()
            .unwrap_or(current_interval_type.as_str());
        let interval_value = request.interval_value.unwrap_or(current_interval_value);
        let base = Utc::now();
        let next_execution = match interval_type {
            "minutes" => base + Duration::minutes(interval_value as i64),
            "hours" => base + Duration::hours(interval_value as i64),
            "days" => base + Duration::days(interval_value as i64),
            _ => return Err(StatusCode::BAD_REQUEST),
        };
        let update_query = "UPDATE dca_strategies SET interval_type = ?, interval_value = ?, next_execution_at = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
        app_state
            .cassandra
            .execute_void(
                update_query,
                (
                    interval_type,
                    interval_value,
                    next_execution.timestamp_millis(),
                    now,
                    user_id,
                    strategy_id,
                ),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(expires_at) = request.expires_at {
        let update_query = "UPDATE dca_strategies SET expires_at = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?";
        app_state
            .cassandra
            .execute_void(
                update_query,
                (expires_at.timestamp_millis(), now, user_id, strategy_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    let refreshed_rows: Vec<DCAStrategyRow> = app_state
        .cassandra
        .execute_typed(check_query, (user_id, strategy_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let refreshed = refreshed_rows.into_iter().next();
    let next_execution_at = refreshed
        .and_then(|updated| DateTime::<Utc>::from_timestamp_millis(updated.next_execution_at.0));

    Ok(Json(DCAStrategyResponse {
        success: true,
        message: "DCA strategy updated successfully".to_string(),
        strategy_id: Some(strategy_id),
        next_execution_at,
    }))
}

pub async fn delete_dca_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
) -> Result<Json<DCAStrategyResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let query = "DELETE FROM dca_strategies WHERE user_id = ? AND strategy_id = ?";

    app_state
        .cassandra
        .execute_void(query, (user_id, strategy_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(DCAStrategyResponse {
        success: true,
        message: "DCA strategy deleted successfully".to_string(),
        strategy_id: Some(strategy_id),
        next_execution_at: None,
    }))
}
