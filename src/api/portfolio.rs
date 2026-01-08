use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde_json::{json, Value};
use uuid::Uuid;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use scylla::statement::Consistency;

use std::collections::HashMap;

use crate::models::{AddPortfolioSource, PortfolioResponse, PortfolioSummary, PortfolioBySourceType, PortfolioHolding, SyncResponse};
use crate::security::auth::UserInfo;
use crate::api::AppState;
use crate::database::cassandra_helpers::{PortfolioHoldingRow, PortfolioSourceRow, from_cassandra_decimal};

pub async fn get_portfolio_summary(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<PortfolioSummary>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    
    let query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";
    
    let holdings: Vec<PortfolioHoldingRow> = app_state.cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let sources_query = "SELECT * FROM portfolio_sources WHERE user_id = ?";
    let sources: Vec<PortfolioSourceRow> = app_state.cassandra
        .execute_typed(sources_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    let mut total_value = Decimal::ZERO;
    let mut total_unrealized_pnl = Decimal::ZERO;
    let mut total_realized_pnl = Decimal::ZERO;
    let mut latest_synced_at = None;
    let mut by_source: HashMap<String, (Decimal, Decimal, i32)> = HashMap::new();
    let mut holding_models = Vec::with_capacity(holdings.len());
    let holdings_count = holdings.len() as i32;
    
    for row in holdings {
        let value = from_cassandra_decimal(row.total_value_usd)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let unrealized = from_cassandra_decimal(row.unrealized_pnl)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let realized = from_cassandra_decimal(row.realized_pnl)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        total_value += value;
        total_unrealized_pnl += unrealized;
        total_realized_pnl += realized;

        let entry = by_source.entry(row.source_type.clone()).or_insert((Decimal::ZERO, Decimal::ZERO, 0));
        entry.0 += value;
        entry.1 += unrealized + realized;
        entry.2 += 1;

        if latest_synced_at.map_or(true, |ts| row.last_synced_at > ts) {
            latest_synced_at = Some(row.last_synced_at);
        }

        let quantity = from_cassandra_decimal(row.quantity)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let avg_price = from_cassandra_decimal(row.average_buy_price)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let current_price = from_cassandra_decimal(row.current_price)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let pnl_pct = from_cassandra_decimal(row.unrealized_pnl_percentage)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        holding_models.push(PortfolioHolding {
            user_id: row.user_id,
            source_type: row.source_type,
            source_id: row.source_id,
            token_symbol: row.symbol,
            chain: row.chain,
            quantity,
            average_buy_price: avg_price,
            current_price,
            value_usd: value,
            unrealized_pnl: unrealized,
            unrealized_pnl_percentage: pnl_pct,
            realized_pnl: realized,
            wallet_address: row.wallet_address,
            exchange_name: row.exchange_name,
            protocol_name: row.protocol_name,
            last_synced_at: DateTime::<Utc>::from_timestamp_millis(row.last_synced_at).unwrap_or_else(Utc::now),
            updated_at: row.updated_at
                .and_then(DateTime::<Utc>::from_timestamp_millis)
                .unwrap_or_else(Utc::now),
        });
    }

    let mut by_source_type = Vec::with_capacity(by_source.len());
    for (source_type, (value, pnl, count)) in by_source {
        by_source_type.push(PortfolioBySourceType {
            source_type,
            total_value_usd: value,
            total_pnl: pnl,
            holdings_count: count,
        });
    }

    holding_models.sort_by(|a, b| b.value_usd.partial_cmp(&a.value_usd).unwrap_or(std::cmp::Ordering::Equal));
    let top_holdings: Vec<PortfolioHolding> = holding_models.into_iter().take(5).collect();

    let total_pnl = total_unrealized_pnl + total_realized_pnl;
    let total_pnl_percentage = if total_value > Decimal::ZERO {
        (total_pnl / total_value) * Decimal::new(100, 0)
    } else {
        Decimal::ZERO
    };

    let sources_count = sources.len() as i32;
    let last_synced_at = latest_synced_at
        .or_else(|| sources.iter().filter_map(|s| s.last_synced_at).max())
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .unwrap_or_else(Utc::now);

    Ok(Json(PortfolioSummary {
        user_id,
        total_value_usd: total_value,
        total_unrealized_pnl,
        total_realized_pnl,
        total_pnl_percentage,
        holdings_count,
        sources_count,
        by_source_type,
        top_holdings,
        last_synced_at,
    }))
}

pub async fn sync_portfolio(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<SyncResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();

    let sources_query = "SELECT * FROM portfolio_sources WHERE user_id = ?";
    let sources: Vec<PortfolioSourceRow> = app_state.cassandra
        .execute_typed(sources_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    for source in &sources {
        let update_q = "UPDATE portfolio_sources SET last_synced_at = ?, updated_at = ? WHERE user_id = ? AND source_id = ?";
        app_state.cassandra
            .execute_void(update_q, (now, now, user_id, source.source_id.as_str()), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    let holdings_query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";
    let holdings: Vec<PortfolioHoldingRow> = app_state.cassandra
        .execute_typed(holdings_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    Ok(Json(SyncResponse {
        success: true,
        message: format!("Portfolio sync initiated for user {}", user_id),
        synced_sources: sources.len() as i32,
        synced_holdings: holdings.len() as i32,
        errors: vec![],
    }))
}

pub async fn add_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<AddPortfolioSource>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();

    let insert_q = r#"
        INSERT INTO portfolio_sources (
            user_id, source_id, source_type, wallet_address, exchange_name, protocol_name,
            api_key, api_secret, last_synced_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    app_state.cassandra
        .execute_void(
            insert_q,
            (
                user_id,
                request.source_id.as_str(),
                request.source_type.as_str(),
                request.wallet_address.as_deref(),
                request.exchange_name.as_deref(),
                request.protocol_name.as_deref(),
                request.api_key.as_deref(),
                request.api_secret.as_deref(),
                None::<i64>,
                now,
                now,
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    Ok(Json(PortfolioResponse {
        success: true,
        message: format!("Portfolio source '{}' added for user {}", request.source_type, user_id),
        portfolio: None,
    }))
}

pub async fn list_holdings(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    
    let query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";
    
    let holdings: Vec<PortfolioHoldingRow> = app_state.cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    let result: Vec<Value> = holdings.into_iter().map(|row| {
        let quantity = from_cassandra_decimal(row.quantity).ok();
        let avg_price = from_cassandra_decimal(row.average_buy_price).ok();
        let current_price = from_cassandra_decimal(row.current_price).ok();
        let value = from_cassandra_decimal(row.total_value_usd).ok();
        let pnl = from_cassandra_decimal(row.unrealized_pnl).ok();
        let pnl_pct = from_cassandra_decimal(row.unrealized_pnl_percentage).ok();
        let realized_pnl = from_cassandra_decimal(row.realized_pnl).ok();
        
        json!({
            "holding_id": row.holding_id,
            "source_type": row.source_type,
            "source_id": row.source_id,
            "chain": row.chain,
            "symbol": row.symbol,
            "token_address": row.token_address,
            "quantity": quantity,
            "average_buy_price": avg_price,
            "current_price": current_price,
            "total_value_usd": value,
            "unrealized_pnl": pnl,
            "unrealized_pnl_percentage": pnl_pct,
            "realized_pnl": realized_pnl,
            "wallet_address": row.wallet_address,
            "exchange_name": row.exchange_name,
            "protocol_name": row.protocol_name,
            "last_synced_at": row.last_synced_at,
            "created_at": row.created_at,
            "updated_at": row.updated_at,
        })
    }).collect();
    
    Ok(Json(result))
}
