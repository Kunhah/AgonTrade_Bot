use axum::{
    extract::{Extension, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
};
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use serde::Deserialize;
use uuid::Uuid;

use crate::api::AppState;
use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::security::auth::{require_org_role, OrgRole, UserInfo};

/// CQL `decimal` → its plain decimal string (empty on decode failure).
fn dec_str(d: &CqlDecimal) -> String {
    from_cassandra_decimal(d.clone())
        .map(|x| x.normalize().to_string())
        .unwrap_or_default()
}

/// Optional CQL `decimal` → `Option<String>`, preserving SQL NULL as `None`.
fn opt_dec_str(d: &Option<CqlDecimal>) -> Option<String> {
    d.as_ref().map(dec_str)
}

#[derive(Debug, Deserialize)]
pub struct TradeReportQuery {
    pub bot_id: Uuid,
    pub limit: Option<i32>,
    pub org_id: Option<Uuid>,
}

#[derive(Debug, DeserializeRow)]
struct HistoryRow {
    bot_id: Uuid,
    timestamp: CqlTimestamp,
    trade_id: Uuid,
    order_type: String,
    quantity: CqlDecimal,
    price: CqlDecimal,
    total_amount: CqlDecimal,
    profit_loss: CqlDecimal,
    quoted_price: Option<CqlDecimal>,
    execution_fee_cost: Option<CqlDecimal>,
    network_cost: Option<CqlDecimal>,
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
                "quantity": dec_str(&row.quantity),
                "price": dec_str(&row.price),
                "total_amount": dec_str(&row.total_amount),
                "profit_loss": dec_str(&row.profit_loss),
                "quoted_price": opt_dec_str(&row.quoted_price),
                "execution_fee_cost": opt_dec_str(&row.execution_fee_cost),
                "network_cost": opt_dec_str(&row.network_cost),
                "status": row.status.clone().unwrap_or_else(|| "FILLED".to_string()),
                "error_message": row.error_message,
                "timestamp": row.timestamp.0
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
            dec_str(&row.quantity),
            dec_str(&row.price),
            dec_str(&row.total_amount),
            dec_str(&row.profit_loss),
            opt_dec_str(&row.quoted_price).unwrap_or_default(),
            opt_dec_str(&row.execution_fee_cost).unwrap_or_default(),
            opt_dec_str(&row.network_cost).unwrap_or_default(),
            row.status.unwrap_or_else(|| "FILLED".to_string()),
            error_message_csv,
            row.timestamp.0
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
