//! Real copy-trading HTTP API: browse live exchange lead traders and manage
//! subscriptions that mirror them into the user's own account.
//!
//! Routes (all under `/api/copy-trading`, authenticated):
//!   GET    /leaders                          ranked lead traders (cached)
//!   GET    /leaders/{exchange}/{uid}         leader detail + live positions
//!   POST   /subscriptions                    create a mirror subscription
//!   GET    /subscriptions                    list the user's subscriptions
//!   GET    /subscriptions/{id}               one subscription
//!   PUT    /subscriptions/{id}               patch a subscription
//!   DELETE /subscriptions/{id}               remove a subscription
//!
//! See `crate::copytrade` for the source adapters + mirror engine, and
//! `crate::workers::copy_leaderboard_ingestor` for the worker that fills the
//! `lead_traders` cache and drives mirroring.

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use chrono::Utc;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use serde::Deserialize;
use uuid::Uuid;

use crate::api::AppState;
use crate::copytrade::{self, source::Exchange};
use crate::database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal};
use crate::models::copy_subscription::{
    CopySubscriptionResponse, CreateCopySubscription, LeadTraderDetailResponse,
    LeadTraderPositionResponse, LeadTraderResponse, UpdateCopySubscription,
};
use crate::security::auth::UserInfo;
use crate::security::vault::VaultService;

// ---------------------------------------------------------------------------
// Cassandra row + insert param structs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, DeserializeRow)]
struct LeadTraderRow {
    exchange: String,
    leader_uid: String,
    display_name: String,
    instrument_type: Option<String>,
    roi_pct: Option<f64>,
    pnl_usd: Option<f64>,
    win_rate_pct: Option<f64>,
    aum_usd: Option<f64>,
    followers: Option<i32>,
    trade_days: Option<i32>,
    max_drawdown_pct: Option<f64>,
    symbols: Option<String>,
    profile_url: Option<String>,
    snapshot_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
struct CopySubscriptionRow {
    sub_id: Uuid,
    exchange: String,
    leader_uid: String,
    leader_name: Option<String>,
    follower_credential_id: Option<Uuid>,
    follower_broker: Option<String>,
    copy_mode: Option<String>,
    allocation: Option<CqlDecimal>,
    max_notional_per_trade: Option<CqlDecimal>,
    max_open_positions: Option<i32>,
    leverage_cap: Option<i32>,
    include_symbols: Option<String>,
    exclude_symbols: Option<String>,
    simulation_mode: Option<bool>,
    is_active: Option<bool>,
    total_mirrored: Option<i32>,
    successful_mirrors: Option<i32>,
    failed_mirrors: Option<i32>,
    total_profit_loss: Option<CqlDecimal>,
    last_mirrored_at: Option<CqlTimestamp>,
    created_at: Option<CqlTimestamp>,
}

#[derive(scylla::SerializeRow)]
struct InsertSubscriptionParams<'a> {
    user_id: Uuid,
    sub_id: Uuid,
    exchange: &'a str,
    leader_uid: &'a str,
    leader_name: &'a str,
    follower_credential_id: Option<Uuid>,
    follower_broker: &'a str,
    copy_mode: &'a str,
    allocation: CqlDecimal,
    max_notional_per_trade: CqlDecimal,
    max_open_positions: i32,
    leverage_cap: Option<i32>,
    include_symbols: &'a str,
    exclude_symbols: &'a str,
    simulation_mode: bool,
    is_active: bool,
    total_mirrored: i32,
    successful_mirrors: i32,
    failed_mirrors: i32,
    total_profit_loss: CqlDecimal,
    last_mirrored_at: Option<CqlTimestamp>,
    last_leader_event_at: Option<CqlTimestamp>,
    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
}

const SUB_INSERT: &str = r#"
    INSERT INTO copy_subscriptions (
        user_id, sub_id, exchange, leader_uid, leader_name,
        follower_credential_id, follower_broker,
        copy_mode, allocation, max_notional_per_trade, max_open_positions, leverage_cap,
        include_symbols, exclude_symbols, simulation_mode, is_active,
        total_mirrored, successful_mirrors, failed_mirrors, total_profit_loss,
        last_mirrored_at, last_leader_event_at, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"#;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn ts_to_rfc3339(ts: Option<CqlTimestamp>) -> Option<String> {
    ts.and_then(|t| chrono::DateTime::from_timestamp_millis(t.0))
        .map(|dt| dt.to_rfc3339())
}

fn decode_symbols(raw: Option<String>) -> Vec<String> {
    raw.and_then(|s| serde_json::from_str::<Vec<String>>(&s).ok())
        .unwrap_or_default()
}

fn dec_or_zero(v: Option<CqlDecimal>) -> Decimal {
    v.and_then(|d| from_cassandra_decimal(d).ok())
        .unwrap_or(Decimal::ZERO)
}

fn row_to_leader(row: &LeadTraderRow) -> LeadTraderResponse {
    let roi = row.roi_pct.unwrap_or(0.0);
    let dd = row.max_drawdown_pct.unwrap_or(0.0);
    let win = row.win_rate_pct.unwrap_or(0.0);
    let days = row.trade_days.unwrap_or(0) as i64;
    let followers = row.followers.unwrap_or(0) as i64;
    LeadTraderResponse {
        exchange: row.exchange.clone(),
        uid: row.leader_uid.clone(),
        display_name: row.display_name.clone(),
        instrument_type: row.instrument_type.clone().unwrap_or_default(),
        roi_pct: roi,
        pnl_usd: row.pnl_usd.unwrap_or(0.0),
        win_rate_pct: win,
        aum_usd: row.aum_usd.unwrap_or(0.0),
        followers,
        trade_days: days,
        max_drawdown_pct: dd,
        symbols: decode_symbols(row.symbols.clone()),
        profile_url: row.profile_url.clone(),
        score: copytrade::leader_score(roi, dd, win, days, followers),
        snapshot_at: ts_to_rfc3339(row.snapshot_at),
    }
}

fn row_to_subscription(row: &CopySubscriptionRow) -> CopySubscriptionResponse {
    CopySubscriptionResponse {
        sub_id: row.sub_id,
        exchange: row.exchange.clone(),
        leader_uid: row.leader_uid.clone(),
        leader_name: row.leader_name.clone().unwrap_or_default(),
        follower_credential_id: row.follower_credential_id,
        follower_broker: row.follower_broker.clone().unwrap_or_default(),
        copy_mode: row
            .copy_mode
            .clone()
            .unwrap_or_else(|| "fixed_notional".into()),
        allocation: dec_or_zero(row.allocation.clone()),
        max_notional_per_trade: dec_or_zero(row.max_notional_per_trade.clone()),
        max_open_positions: row.max_open_positions.unwrap_or(0),
        leverage_cap: row.leverage_cap,
        include_symbols: decode_symbols(row.include_symbols.clone()),
        exclude_symbols: decode_symbols(row.exclude_symbols.clone()),
        simulation_mode: row.simulation_mode.unwrap_or(true),
        is_active: row.is_active.unwrap_or(false),
        total_mirrored: row.total_mirrored.unwrap_or(0),
        successful_mirrors: row.successful_mirrors.unwrap_or(0),
        failed_mirrors: row.failed_mirrors.unwrap_or(0),
        total_profit_loss: dec_or_zero(row.total_profit_loss.clone()),
        last_mirrored_at: ts_to_rfc3339(row.last_mirrored_at),
        created_at: ts_to_rfc3339(row.created_at),
    }
}

const LEADER_SELECT: &str = "SELECT exchange, leader_uid, display_name, instrument_type, \
    roi_pct, pnl_usd, win_rate_pct, aum_usd, followers, trade_days, max_drawdown_pct, \
    symbols, profile_url, snapshot_at FROM lead_traders WHERE exchange = ?";

const SUB_SELECT_COLS: &str = "sub_id, exchange, leader_uid, leader_name, \
    follower_credential_id, follower_broker, copy_mode, allocation, max_notional_per_trade, \
    max_open_positions, leverage_cap, include_symbols, exclude_symbols, simulation_mode, \
    is_active, total_mirrored, successful_mirrors, failed_mirrors, total_profit_loss, \
    last_mirrored_at, created_at";

// ---------------------------------------------------------------------------
// Handlers — leaders
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct LeadersQuery {
    /// Optional exchange filter ("okx" | "bitget"). Omit for all enabled.
    pub exchange: Option<String>,
}

pub async fn list_leaders(
    State(app): State<AppState>,
    Extension(_user): Extension<UserInfo>,
    Query(q): Query<LeadersQuery>,
) -> Result<Json<Vec<LeadTraderResponse>>, StatusCode> {
    let exchanges: Vec<Exchange> = match q.exchange.as_deref() {
        Some(e) => Exchange::parse(e).map(|x| vec![x]).unwrap_or_default(),
        None => copytrade::enabled_exchanges(),
    };

    let mut leaders = Vec::new();
    for ex in exchanges {
        let rows: Vec<LeadTraderRow> = app
            .cassandra
            .execute_typed(LEADER_SELECT, (ex.as_str(),), Consistency::One)
            .await
            .map_err(|e| {
                tracing::error!(error = ?e, exchange = ex.as_str(), "list_leaders cassandra read failed");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        leaders.extend(rows.iter().map(row_to_leader));
    }

    leaders.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Ok(Json(leaders))
}

pub async fn get_leader_detail(
    State(app): State<AppState>,
    Extension(_user): Extension<UserInfo>,
    Path((exchange, uid)): Path<(String, String)>,
) -> Result<Json<LeadTraderDetailResponse>, StatusCode> {
    let ex = Exchange::parse(&exchange).ok_or(StatusCode::BAD_REQUEST)?;

    let rows: Vec<LeadTraderRow> = app
        .cassandra
        .execute_typed(
            &format!("{LEADER_SELECT} AND leader_uid = ?"),
            (ex.as_str(), uid.as_str()),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let trader = rows
        .first()
        .map(row_to_leader)
        .ok_or(StatusCode::NOT_FOUND)?;

    // Best-effort live positions from the exchange read API.
    let positions = match copytrade::build_source(ex, copytrade::http_client()) {
        Some(src) => match src.get_leader_positions(&uid).await {
            Ok(ps) => ps
                .into_iter()
                .map(|p| LeadTraderPositionResponse {
                    symbol: p.symbol,
                    side: p.side.as_str().to_string(),
                    size: p.size,
                    entry_price: p.entry_price,
                    mark_price: p.mark_price,
                    leverage: p.leverage.map(|l| l as i32),
                })
                .collect(),
            Err(e) => {
                tracing::warn!(error = %e, uid = %uid, "get_leader_detail: live positions unavailable");
                Vec::new()
            }
        },
        None => Vec::new(),
    };

    Ok(Json(LeadTraderDetailResponse { trader, positions }))
}

// ---------------------------------------------------------------------------
// Handlers — subscriptions
// ---------------------------------------------------------------------------

pub async fn create_subscription(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Json(req): Json<CreateCopySubscription>,
) -> Result<Json<CopySubscriptionResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let exchange = Exchange::parse(&req.exchange).ok_or(StatusCode::BAD_REQUEST)?;

    if req.allocation <= Decimal::ZERO {
        return Err(StatusCode::BAD_REQUEST);
    }

    // Live mirroring requires a follower credential on the matching venue.
    let follower_broker = if req.simulation_mode {
        // Credential is ignored in simulation; record the venue we'd execute on.
        exchange.execution_broker_slug().to_string()
    } else {
        let cred_id = req.follower_credential_id.ok_or(StatusCode::BAD_REQUEST)?;
        let vault = VaultService::new();
        let broker = vault
            .credential_broker(user_id, None, cred_id)
            .await
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        // The credential must be on the same venue we execute the mirror on.
        if broker != exchange.execution_broker_slug() && broker != exchange.as_str() {
            tracing::warn!(
                broker = %broker, expected = exchange.execution_broker_slug(),
                "create_subscription: credential venue does not match leader exchange"
            );
            return Err(StatusCode::BAD_REQUEST);
        }
        broker
    };

    let sub_id = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let copy_mode = crate::copytrade::mirror::CopyMode::parse(&req.copy_mode);

    let allocation = to_cassandra_decimal(&req.allocation).map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_notional = to_cassandra_decimal(&req.max_notional_per_trade.unwrap_or(Decimal::ZERO))
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let zero =
        to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let include_json = serde_json::to_string(&req.include_symbols).unwrap_or_else(|_| "[]".into());
    let exclude_json = serde_json::to_string(&req.exclude_symbols).unwrap_or_else(|_| "[]".into());

    let params = InsertSubscriptionParams {
        user_id,
        sub_id,
        exchange: exchange.as_str(),
        leader_uid: &req.leader_uid,
        leader_name: req.leader_uid.as_str(), // refined by ingestor when known
        follower_credential_id: if req.simulation_mode {
            None
        } else {
            req.follower_credential_id
        },
        follower_broker: &follower_broker,
        copy_mode: copy_mode.as_str(),
        allocation,
        max_notional_per_trade: max_notional,
        max_open_positions: req.max_open_positions.unwrap_or(0),
        leverage_cap: req.leverage_cap,
        include_symbols: &include_json,
        exclude_symbols: &exclude_json,
        simulation_mode: req.simulation_mode,
        is_active: true,
        total_mirrored: 0,
        successful_mirrors: 0,
        failed_mirrors: 0,
        total_profit_loss: zero,
        last_mirrored_at: None,
        last_leader_event_at: None,
        created_at: CqlTimestamp(now),
        updated_at: CqlTimestamp(now),
    };

    app.cassandra
        .execute_void(SUB_INSERT, params, Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, "create_subscription insert failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let row = fetch_subscription(&app, user_id, sub_id)
        .await?
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(row_to_subscription(&row)))
}

pub async fn list_subscriptions(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<CopySubscriptionResponse>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows: Vec<CopySubscriptionRow> = app
        .cassandra
        .execute_typed(
            &format!("SELECT {SUB_SELECT_COLS} FROM copy_subscriptions WHERE user_id = ?"),
            (user_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(rows.iter().map(row_to_subscription).collect()))
}

pub async fn get_subscription(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(sub_id): Path<Uuid>,
) -> Result<Json<CopySubscriptionResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let row = fetch_subscription(&app, user_id, sub_id)
        .await?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(row_to_subscription(&row)))
}

pub async fn update_subscription(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(sub_id): Path<Uuid>,
    Json(patch): Json<UpdateCopySubscription>,
) -> Result<Json<CopySubscriptionResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let existing = fetch_subscription(&app, user_id, sub_id)
        .await?
        .ok_or(StatusCode::NOT_FOUND)?;

    // Read-modify-write the full row (avoids dynamic CQL).
    let merged = row_to_subscription(&existing);
    let now = Utc::now().timestamp_millis();

    let allocation = to_cassandra_decimal(&patch.allocation.unwrap_or(merged.allocation))
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_notional = to_cassandra_decimal(
        &patch
            .max_notional_per_trade
            .unwrap_or(merged.max_notional_per_trade),
    )
    .map_err(|_| StatusCode::BAD_REQUEST)?;
    let total_pl = to_cassandra_decimal(&merged.total_profit_loss)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let include_json =
        serde_json::to_string(&patch.include_symbols.unwrap_or(merged.include_symbols))
            .unwrap_or_else(|_| "[]".into());
    let exclude_json =
        serde_json::to_string(&patch.exclude_symbols.unwrap_or(merged.exclude_symbols))
            .unwrap_or_else(|_| "[]".into());
    let copy_mode_s = patch.copy_mode.unwrap_or(merged.copy_mode);
    let follower_broker = existing.follower_broker.clone().unwrap_or_default();

    let params = InsertSubscriptionParams {
        user_id,
        sub_id,
        exchange: &merged.exchange,
        leader_uid: &merged.leader_uid,
        leader_name: &merged.leader_name,
        follower_credential_id: patch
            .follower_credential_id
            .or(merged.follower_credential_id),
        follower_broker: &follower_broker,
        copy_mode: &copy_mode_s,
        allocation,
        max_notional_per_trade: max_notional,
        max_open_positions: patch
            .max_open_positions
            .unwrap_or(merged.max_open_positions),
        leverage_cap: patch.leverage_cap.or(merged.leverage_cap),
        include_symbols: &include_json,
        exclude_symbols: &exclude_json,
        simulation_mode: patch.simulation_mode.unwrap_or(merged.simulation_mode),
        is_active: patch.is_active.unwrap_or(merged.is_active),
        total_mirrored: merged.total_mirrored,
        successful_mirrors: merged.successful_mirrors,
        failed_mirrors: merged.failed_mirrors,
        total_profit_loss: total_pl,
        last_mirrored_at: existing.last_mirrored_at,
        last_leader_event_at: None,
        created_at: existing.created_at.unwrap_or(CqlTimestamp(now)),
        updated_at: CqlTimestamp(now),
    };

    app.cassandra
        .execute_void(SUB_INSERT, params, Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = fetch_subscription(&app, user_id, sub_id)
        .await?
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(row_to_subscription(&row)))
}

pub async fn delete_subscription(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(sub_id): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    app.cassandra
        .execute_void(
            "DELETE FROM copy_subscriptions WHERE user_id = ? AND sub_id = ?",
            (user_id, sub_id),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn fetch_subscription(
    app: &AppState,
    user_id: Uuid,
    sub_id: Uuid,
) -> Result<Option<CopySubscriptionRow>, StatusCode> {
    let rows: Vec<CopySubscriptionRow> = app
        .cassandra
        .execute_typed(
            &format!(
                "SELECT {SUB_SELECT_COLS} FROM copy_subscriptions WHERE user_id = ? AND sub_id = ?"
            ),
            (user_id, sub_id),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(rows.into_iter().next())
}
