use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde_json::{json, Value};
use uuid::Uuid;
use chrono::Utc;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use scylla::value::CqlDecimal;

use crate::models::{CreateLimitOrder, UpdateLimitOrder, LimitOrderResponse};
use crate::security::auth::UserInfo;
use crate::api::{lead_scoring, AppState};
use crate::database::cassandra_helpers::{LimitOrderRow, to_cassandra_decimal, from_cassandra_decimal};
use crate::risk::{RiskDecision, RiskService};

#[derive(scylla::SerializeRow)]
struct InsertLimitOrderParams<'a> {
    user_id: Uuid,
    order_id: Uuid,
    bot_id: Uuid,
    broker: &'a str,
    symbol: &'a str,
    order_type: &'a str,
    is_active: bool,
    trigger_type: &'a str,
    trigger_price: Option<CqlDecimal>,
    trigger_percentage: Option<CqlDecimal>,
    trigger_market_cap: Option<CqlDecimal>,
    side: &'a str,
    quantity: CqlDecimal,
    max_slippage: CqlDecimal,
    status: &'a str,
    created_at: i64,
    expires_at: Option<i64>,
}

#[derive(DeserializeRow)]
struct BotOwnerRow {
    broker: String,
    strategy_id: Option<Uuid>,
    leverage: Option<i32>,
    margin_type: Option<String>,
    org_id: Option<Uuid>,
}

pub async fn create_limit_order(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateLimitOrder>,
) -> Result<Json<LimitOrderResponse>, StatusCode> {

    let user_id = Uuid::parse_str(&user.id)
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    // Verify bot belongs to user
    let check_q = "SELECT broker, strategy_id, leverage, margin_type, org_id FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let rows: Vec<BotOwnerRow> = app_state.cassandra
        .execute_typed(check_q, (user_id, request.bot_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    let bot = rows.into_iter().next()
        .ok_or(StatusCode::NOT_FOUND)?;

    // Extract broker
    let broker: String = bot.broker;

    // Generate IDs and timestamps
    let order_id = Uuid::new_v4();
    let now = Utc::now();
    let timestamp = now.timestamp() * 1000;

    // Convert decimals
    let quantity = to_cassandra_decimal(&request.quantity)
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let max_slippage = to_cassandra_decimal(&request.max_slippage)
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let trigger_price = request.trigger_price
        .map(|d| to_cassandra_decimal(&d))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let trigger_percentage = request.trigger_percentage
        .map(|d| to_cassandra_decimal(&d))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let trigger_market_cap = request.trigger_market_cap
        .map(|d| to_cassandra_decimal(&d))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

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

    // Build params struct
    let params = InsertLimitOrderParams {
        user_id,
        order_id,
        bot_id: request.bot_id,
        broker: broker.as_str(),
        symbol: request.symbol.as_str(),
        order_type: request.trigger_type.as_str(),
        is_active: true,
        trigger_type: request.trigger_type.as_str(),
        trigger_price,
        trigger_percentage,
        trigger_market_cap,
        side: request.side.as_str(),
        quantity,
        max_slippage,
        status: "pending",
        created_at: timestamp,
        expires_at: request.expires_at.map(|dt| dt.timestamp() * 1000),
    };

    // Insert query
    let insert_q = r#"
        INSERT INTO limit_orders (
            user_id, order_id, bot_id, broker, symbol, order_type, is_active,
            trigger_type, trigger_price, trigger_percentage, trigger_market_cap,
            side, quantity, max_slippage, status, created_at, expires_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    app_state.cassandra
        .execute_void(insert_q, params, Consistency::One)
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
    
    // Query only user's orders - user_id is partition key, no ALLOW FILTERING needed
    let query = "SELECT * FROM limit_orders WHERE user_id = ?";
    
    let rows: Vec<LimitOrderRow> = app_state.cassandra.execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    let orders: Vec<Value> = rows.into_iter()
        .map(|row| {
            let quantity = from_cassandra_decimal(row.quantity).ok();
            let max_slippage = from_cassandra_decimal(row.max_slippage).ok();
            let trigger_price = row.trigger_price
                .and_then(|d| from_cassandra_decimal(d).ok());
            
            json!({
                "order_id": row.order_id,
                "bot_id": row.bot_id,
                "broker": row.broker,
                "symbol": row.symbol,
                "side": row.side,
                "trigger_type": row.trigger_type,
                "trigger_price": trigger_price,
                "quantity": quantity,
                "max_slippage": max_slippage,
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
    
    // SECURITY: Query with both partition key (user_id) AND clustering key (order_id)
    let query = "SELECT * FROM limit_orders WHERE user_id = ? AND order_id = ?";
    
    let rows: Vec<LimitOrderRow> = app_state.cassandra.execute_typed(query, (user_id, order_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    let order_row = rows.into_iter().next()
        .ok_or(StatusCode::NOT_FOUND)?;
    
    let quantity = from_cassandra_decimal(order_row.quantity)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let max_slippage = from_cassandra_decimal(order_row.max_slippage)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    Ok(Json(json!({
        "order_id": order_row.order_id,
        "bot_id": order_row.bot_id,
        "broker": order_row.broker,
        "symbol": order_row.symbol,
        "side": order_row.side,
        "trigger_type": order_row.trigger_type,
        "quantity": quantity,
        "max_slippage": max_slippage,
        "status": order_row.status,
        "is_active": order_row.is_active,
        "created_at": order_row.created_at,
    })))
}

pub async fn update_limit_order(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(order_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateLimitOrder>,
) -> Result<Json<LimitOrderResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    
    // First verify order belongs to user
    let check_query = "SELECT order_id FROM limit_orders WHERE user_id = ? AND order_id = ?";
    let check_result = app_state.cassandra.execute_rows(check_query, (user_id, order_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    if check_result.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }
    
    // Build dynamic UPDATE query based on provided fields
    let mut updates = vec![];
    let mut values: Vec<String> = vec![];
    
    if let Some(is_active) = request.is_active {
        updates.push("is_active = ?");
        values.push(is_active.to_string());
    }
    
    if updates.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    
    let update_query = format!(
        "UPDATE limit_orders SET {}, updated_at = ? WHERE user_id = ? AND order_id = ?",
        updates.join(", ")
    );
    
    let now = Utc::now().timestamp() * 1000;
    
    // For now, simplified update - in production would handle all UpdateLimitOrder fields
    if let Some(is_active) = request.is_active {
        app_state.cassandra.execute_rows(&update_query, (is_active, now, user_id, order_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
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
    
    // SECURITY: Delete with both partition key (user_id) AND clustering key (order_id)
    let query = "DELETE FROM limit_orders WHERE user_id = ? AND order_id = ?";
    
    app_state.cassandra.execute_rows(query, (user_id, order_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    Ok(Json(LimitOrderResponse {
        success: true,
        message: "Limit order deleted successfully".to_string(),
        order_id: Some(order_id),
        status: Some("cancelled".to_string()),
    }))
}
