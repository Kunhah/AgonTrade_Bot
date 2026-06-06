use axum::{
    extract::{Extension, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
};
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use serde::Deserialize;
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{OrgRole, UserInfo, require_org_role};

#[derive(Debug, Deserialize)]
pub struct TradeReportQuery {
    pub bot_id: Uuid,
    pub limit: Option<i64>,
    pub org_id: Option<Uuid>,
}

#[derive(Debug, DeserializeRow)]
struct HistoryRow {
    bot_id: Uuid,
    timestamp: i64,
    trade_id: Uuid,
    order_type: String,
    quantity: String,
    price: String,
    total_amount: String,
    profit_loss: String,
    quoted_price: Option<String>,
    execution_fee_cost: Option<String>,
    network_cost: Option<String>,
    status: Option<String>,
    error_message: Option<String>,
}

pub async fn export_trades_json(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(params): Query<TradeReportQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    verify_bot_owner(&app_state, &user, params.bot_id, params.org_id).await?;

    let limit = params.limit.unwrap_or(1000).min(5000);
    let query = r#"
        SELECT bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost, status, error_message
        FROM trading_history WHERE bot_id = ? LIMIT ?
    "#;

    let rows: Vec<HistoryRow> = app_state
        .cassandra
        .execute_typed(query, (params.bot_id, limit), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let payload = rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "bot_id": row.bot_id,
                "trade_id": row.trade_id,
                "order_type": row.order_type,
                "quantity": row.quantity,
                "price": row.price,
                "total_amount": row.total_amount,
                "profit_loss": row.profit_loss,
                "quoted_price": row.quoted_price,
                "execution_fee_cost": row.execution_fee_cost,
                "network_cost": row.network_cost,
                "status": row.status.clone().unwrap_or_else(|| "FILLED".to_string()),
                "error_message": row.error_message,
                "timestamp": row.timestamp
            })
        })
        .collect();

    Ok(Json(payload))
}

pub async fn export_trades_csv(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(params): Query<TradeReportQuery>,
) -> Result<Response, StatusCode> {
    verify_bot_owner(&app_state, &user, params.bot_id, params.org_id).await?;

    let limit = params.limit.unwrap_or(1000).min(5000);
    let query = r#"
        SELECT bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost, status, error_message
        FROM trading_history WHERE bot_id = ? LIMIT ?
    "#;

    let rows: Vec<HistoryRow> = app_state
        .cassandra
        .execute_typed(query, (params.bot_id, limit), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut csv = String::from(
        "bot_id,trade_id,order_type,quantity,price,total_amount,profit_loss,quoted_price,execution_fee_cost,network_cost,status,error_message,timestamp\n",
    );
    for row in rows {
        // error_message is free text (broker rejection reason) and may contain
        // commas / quotes / newlines, so quote it per RFC 4180.
        let error_message = row.error_message.unwrap_or_default();
        let error_message_csv = format!("\"{}\"", error_message.replace('"', "\"\""));
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
            row.bot_id,
            row.trade_id,
            row.order_type,
            row.quantity,
            row.price,
            row.total_amount,
            row.profit_loss,
            row.quoted_price.unwrap_or_default(),
            row.execution_fee_cost.unwrap_or_default(),
            row.network_cost.unwrap_or_default(),
            row.status.unwrap_or_else(|| "FILLED".to_string()),
            error_message_csv,
            row.timestamp
        ));
    }

    let mut headers = HeaderMap::new();
    // `from_static` is infallible for these ASCII literals — no unwrap path left to panic.
    headers.insert(
        "content-type",
        axum::http::HeaderValue::from_static("text/csv"),
    );
    headers.insert(
        "content-disposition",
        axum::http::HeaderValue::from_static("attachment; filename=trades.csv"),
    );

    Ok((headers, csv).into_response())
}

async fn verify_bot_owner(
    app_state: &AppState,
    user: &UserInfo,
    bot_id: Uuid,
    org_id: Option<Uuid>,
) -> Result<(), StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let query = "SELECT user_id, org_id FROM trading_bots WHERE id = ?";
    let rows: Vec<(Uuid, Option<Uuid>)> = app_state
        .cassandra
        .execute_typed(query, (bot_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (owner, bot_org) = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner != user_id {
        return Err(StatusCode::FORBIDDEN);
    }
    if let Some(org_id) = org_id {
        if bot_org != Some(org_id) {
            return Err(StatusCode::FORBIDDEN);
        }
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }

    Ok(())
}
