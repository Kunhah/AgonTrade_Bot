use axum::{
    Json as JsonBody,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
};
use chrono::{DateTime, Utc};
use scylla::DeserializeRow;
use serde_json::{Value, json};
use sqlx::FromRow;
use uuid::Uuid;

use crate::api::{AppState, lead_scoring};
use crate::models::{CreateLimitOrder, LimitOrderResponse, UpdateLimitOrder};
use crate::risk::{RiskDecision, RiskService};
use crate::security::auth::UserInfo;

#[derive(Debug, DeserializeRow)]
struct BotOwnerRow {
    broker: String,
    strategy_id: Option<Uuid>,
    leverage: Option<i32>,
    margin_type: Option<String>,
    org_id: Option<Uuid>,
}

#[derive(Debug, FromRow)]
struct LimitOrderRow {
    order_id: Uuid,
    bot_id: Uuid,
    broker: String,
    symbol: String,
    side: String,
    trigger_type: String,
    trigger_price: Option<rust_decimal::Decimal>,
    trigger_percentage: Option<rust_decimal::Decimal>,
    trigger_market_cap: Option<rust_decimal::Decimal>,
    quantity: rust_decimal::Decimal,
    max_slippage: rust_decimal::Decimal,
    status: String,
    is_active: bool,
    created_at: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
}

pub async fn create_limit_order(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateLimitOrder>,
) -> Result<Json<LimitOrderResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let check_q = "SELECT broker, strategy_id, leverage, margin_type, org_id FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(
            check_q,
            (user_id, request.bot_id),
            scylla::statement::Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let bot = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let order_id = Uuid::new_v4();

    let notional = request.trigger_price.map(|price| price * request.quantity);
    let risk_service = RiskService::new(app_state.cassandra.clone());
    match risk_service
        .check_pre_trade(
            bot.org_id,
            user_id,
            Some(request.bot_id),
            bot.strategy_id,
            request.quantity,
            notional,
            bot.leverage,
            bot.margin_type.as_deref(),
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    {
        RiskDecision::Allow => {}
        RiskDecision::Deny { reason } => {
            return Ok(Json(LimitOrderResponse {
                success: false,
                message: format!("Risk check failed: {}", reason),
                order_id: None,
                status: Some("rejected".to_string()),
            }));
        }
    }

    sqlx::query(
        r#"
        INSERT INTO limit_orders (
            order_id, user_id, bot_id, broker, symbol, order_type, is_active,
            trigger_type, trigger_price, trigger_percentage, trigger_market_cap,
            side, quantity, max_slippage, status, created_at, updated_at, expires_at
        ) VALUES (
            $1, $2, $3, $4, $5, $6, TRUE,
            $7, $8, $9, $10,
            $11, $12, $13, 'pending', NOW(), NOW(), $14
        )
        "#,
    )
    .bind(order_id)
    .bind(user_id)
    .bind(request.bot_id)
    .bind(bot.broker)
    .bind(&request.symbol)
    .bind("limit")
    .bind(&request.trigger_type)
    .bind(request.trigger_price)
    .bind(request.trigger_percentage)
    .bind(request.trigger_market_cap)
    .bind(&request.side)
    .bind(request.quantity)
    .bind(request.max_slippage)
    .bind(request.expires_at)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "limit_order_created",
    )
    .await;

    Ok(Json(LimitOrderResponse {
        success: true,
        message: "Limit order created successfully".to_string(),
        order_id: Some(order_id),
        status: Some("pending".to_string()),
    }))
}

pub async fn list_limit_orders(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let rows = sqlx::query_as::<_, LimitOrderRow>(
        r#"
        SELECT order_id, bot_id, broker, symbol, side, trigger_type,
               trigger_price, trigger_percentage, trigger_market_cap,
               quantity, max_slippage, status, is_active, created_at, expires_at
        FROM limit_orders
        WHERE user_id = $1
        ORDER BY created_at DESC
        "#,
    )
    .bind(user_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let orders = rows
        .into_iter()
        .map(|row| {
            json!({
                "order_id": row.order_id,
                "bot_id": row.bot_id,
                "broker": row.broker,
                "symbol": row.symbol,
                "side": row.side,
                "trigger_type": row.trigger_type,
                "trigger_price": row.trigger_price,
                "trigger_percentage": row.trigger_percentage,
                "trigger_market_cap": row.trigger_market_cap,
                "quantity": row.quantity,
                "max_slippage": row.max_slippage,
                "status": row.status,
                "is_active": row.is_active,
                "created_at": row.created_at,
                "expires_at": row.expires_at,
            })
        })
        .collect();

    Ok(Json(orders))
}

pub async fn get_limit_order(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(order_id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let row = sqlx::query_as::<_, LimitOrderRow>(
        r#"
        SELECT order_id, bot_id, broker, symbol, side, trigger_type,
               trigger_price, trigger_percentage, trigger_market_cap,
               quantity, max_slippage, status, is_active, created_at, expires_at
        FROM limit_orders
        WHERE user_id = $1 AND order_id = $2
        "#,
    )
    .bind(user_id)
    .bind(order_id)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(json!({
        "order_id": row.order_id,
        "bot_id": row.bot_id,
        "broker": row.broker,
        "symbol": row.symbol,
        "side": row.side,
        "trigger_type": row.trigger_type,
        "trigger_price": row.trigger_price,
        "trigger_percentage": row.trigger_percentage,
        "trigger_market_cap": row.trigger_market_cap,
        "quantity": row.quantity,
        "max_slippage": row.max_slippage,
        "status": row.status,
        "is_active": row.is_active,
        "created_at": row.created_at,
        "expires_at": row.expires_at,
    })))
}

pub async fn update_limit_order(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(order_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateLimitOrder>,
) -> Result<Json<LimitOrderResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    if request.is_active.is_none()
        && request.trigger_price.is_none()
        && request.trigger_percentage.is_none()
        && request.trigger_market_cap.is_none()
        && request.quantity.is_none()
        && request.max_slippage.is_none()
        && request.expires_at.is_none()
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let updated = sqlx::query(
        r#"
        UPDATE limit_orders
        SET is_active = COALESCE($1, is_active),
            trigger_price = COALESCE($2, trigger_price),
            trigger_percentage = COALESCE($3, trigger_percentage),
            trigger_market_cap = COALESCE($4, trigger_market_cap),
            quantity = COALESCE($5, quantity),
            max_slippage = COALESCE($6, max_slippage),
            expires_at = COALESCE($7, expires_at),
            updated_at = NOW()
        WHERE user_id = $8 AND order_id = $9
        "#,
    )
    .bind(request.is_active)
    .bind(request.trigger_price)
    .bind(request.trigger_percentage)
    .bind(request.trigger_market_cap)
    .bind(request.quantity)
    .bind(request.max_slippage)
    .bind(request.expires_at)
    .bind(user_id)
    .bind(order_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if updated.rows_affected() == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(LimitOrderResponse {
        success: true,
        message: "Limit order updated successfully".to_string(),
        order_id: Some(order_id),
        status: Some("updated".to_string()),
    }))
}

pub async fn delete_limit_order(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(order_id): Path<Uuid>,
) -> Result<Json<LimitOrderResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let deleted = sqlx::query("DELETE FROM limit_orders WHERE user_id = $1 AND order_id = $2")
        .bind(user_id)
        .bind(order_id)
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if deleted.rows_affected() == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(LimitOrderResponse {
        success: true,
        message: "Limit order deleted successfully".to_string(),
        order_id: Some(order_id),
        status: Some("cancelled".to_string()),
    }))
}
