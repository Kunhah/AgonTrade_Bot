use axum::{Extension, Json, extract::State, http::StatusCode};
use chrono::Utc;
use rust_decimal::Decimal;
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use uuid::Uuid;

use crate::api::{AppState, lead_scoring};
use crate::database::cassandra_helpers::{
    CopyTradingConfigRow, from_cassandra_decimal, to_cassandra_decimal,
};
use crate::models::copy_trading::{
    CopyTradingConfigResponse, CreateCopyTradingConfig, UpdateCopyTradingConfig,
};
use crate::security::auth::UserInfo;

#[derive(DeserializeRow)]
struct BotBrokerRow {
    broker: String,
}

#[derive(DeserializeRow)]
struct BotExistsRow {
    bot_id: Uuid,
}

#[derive(scylla::SerializeRow)]
struct InsertCopyTradingConfigParams<'a> {
    user_id: Uuid,
    config_id: Uuid,
    bot_id: Uuid,
    broker: &'a str,
    source_bot_id: Option<Uuid>,
    source_strategy_id: Option<Uuid>,
    wallet_address: &'a str,
    chain: &'a str,
    is_active: bool,
    copy_percentage: scylla::value::CqlDecimal,
    max_amount_per_trade: scylla::value::CqlDecimal,
    min_amount_per_trade: scylla::value::CqlDecimal,
    include_tokens: Option<&'a str>,
    exclude_tokens: Option<&'a str>,
    slippage_tolerance: scylla::value::CqlDecimal,
    total_trades_copied: i32,
    successful_copies: i32,
    failed_copies: i32,
    total_profit_loss: scylla::value::CqlDecimal,
    last_copied_at: Option<i64>,
    last_source_trade_at: Option<i64>,
    created_at: i64,
    updated_at: Option<i64>,
}

pub async fn create_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Json(request): Json<CreateCopyTradingConfig>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let wallet_address = request.wallet_address.clone().unwrap_or_default();
    let chain = request
        .chain
        .clone()
        .unwrap_or_else(|| "bot".to_string());
    let source_bot_id = request.source_bot_id;

    let bot_query = "SELECT broker FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let bot_rows: Vec<BotBrokerRow> = app_state
        .cassandra
        .execute_typed(bot_query, (user_id, request.bot_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let bot = bot_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let has_wallet_source = !wallet_address.trim().is_empty();
    let has_bot_source = source_bot_id.is_some();
    if !has_wallet_source && !has_bot_source {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(source_bot_id) = source_bot_id {
        if source_bot_id == request.bot_id {
            return Err(StatusCode::BAD_REQUEST);
        }
        let source_rows: Vec<BotExistsRow> = app_state
            .cassandra
            .execute_typed(
                "SELECT bot_id FROM trading_bots WHERE user_id = ? AND bot_id = ?",
                (user_id, source_bot_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if source_rows.is_empty() {
            return Err(StatusCode::NOT_FOUND);
        }
    }

    let config_id = Uuid::new_v4();
    let now = Utc::now().timestamp() * 1000;

    let copy_percentage =
        to_cassandra_decimal(&request.copy_percentage).map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_amount_per_trade =
        to_cassandra_decimal(&request.max_amount_per_trade).map_err(|_| StatusCode::BAD_REQUEST)?;
    let min_amount_per_trade =
        to_cassandra_decimal(&request.min_amount_per_trade).map_err(|_| StatusCode::BAD_REQUEST)?;
    let slippage_tolerance =
        to_cassandra_decimal(&request.slippage_tolerance).map_err(|_| StatusCode::BAD_REQUEST)?;

    let zero_decimal =
        to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let query = r#"
        INSERT INTO copy_trading_configs (
            user_id, config_id, bot_id, broker, source_bot_id, source_strategy_id,
            wallet_address, chain, is_active,
            copy_percentage, max_amount_per_trade, min_amount_per_trade,
            include_tokens, exclude_tokens, slippage_tolerance,
            total_trades_copied, successful_copies, failed_copies,
            total_profit_loss, last_copied_at, last_source_trade_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let params = InsertCopyTradingConfigParams {
        user_id,
        config_id,
        bot_id: request.bot_id,
        broker: bot.broker.as_str(),
        source_bot_id,
        source_strategy_id: request.source_strategy_id,
        wallet_address: &wallet_address,
        chain: &chain,
        is_active: true,
        copy_percentage,
        max_amount_per_trade,
        min_amount_per_trade,
        include_tokens: request.include_tokens.as_deref(),
        exclude_tokens: request.exclude_tokens.as_deref(),
        slippage_tolerance,
        total_trades_copied: 0,
        successful_copies: 0,
        failed_copies: 0,
        total_profit_loss: zero_decimal,
        last_copied_at: None,
        last_source_trade_at: None,
        created_at: now,
        updated_at: None,
    };

    app_state
        .cassandra
        .execute_void(query, params, Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "copy_trading_created",
    )
    .await;

    Ok(Json(CopyTradingConfigResponse {
        config_id,
        bot_id: request.bot_id,
        source_bot_id,
        source_strategy_id: request.source_strategy_id,
        wallet_address,
        chain,
        is_active: true,
        copy_percentage: request.copy_percentage,
        max_amount_per_trade: request.max_amount_per_trade,
        min_amount_per_trade: request.min_amount_per_trade,
        include_tokens: request.include_tokens,
        exclude_tokens: request.exclude_tokens,
        slippage_tolerance: request.slippage_tolerance,
        total_trades_copied: 0,
        successful_copies: 0,
        failed_copies: 0,
        total_profit_loss: Decimal::ZERO,
        last_copied_at: None,
        created_at: chrono::DateTime::from_timestamp(now / 1000, 0).unwrap(),
    }))
}

pub async fn list_copy_trading_configs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<CopyTradingConfigResponse>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM copy_trading_configs WHERE user_id = ?";

    let rows: Vec<CopyTradingConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut configs = Vec::new();
    for row in rows {
        configs.push(CopyTradingConfigResponse {
            config_id: row.config_id,
            bot_id: row.bot_id,
            source_bot_id: row.source_bot_id,
            source_strategy_id: row.source_strategy_id,
            wallet_address: row.wallet_address,
            chain: row.chain,
            is_active: row.is_active,
            copy_percentage: from_cassandra_decimal(row.copy_percentage)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            max_amount_per_trade: from_cassandra_decimal(row.max_amount_per_trade)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            min_amount_per_trade: from_cassandra_decimal(row.min_amount_per_trade)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            include_tokens: row.include_tokens,
            exclude_tokens: row.exclude_tokens,
            slippage_tolerance: from_cassandra_decimal(row.slippage_tolerance)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            total_trades_copied: row.total_trades_copied,
            successful_copies: row.successful_copies,
            failed_copies: row.failed_copies,
            total_profit_loss: from_cassandra_decimal(row.total_profit_loss)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            last_copied_at: row
                .last_copied_at
                .and_then(|ts| chrono::DateTime::from_timestamp(ts / 1000, 0)),
            created_at: chrono::DateTime::from_timestamp(row.created_at / 1000, 0).unwrap(),
        });
    }

    Ok(Json(configs))
}

pub async fn get_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(config_id): axum::extract::Path<Uuid>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";

    let rows: Vec<CopyTradingConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id, config_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(CopyTradingConfigResponse {
        config_id: row.config_id,
        bot_id: row.bot_id,
        source_bot_id: row.source_bot_id,
        source_strategy_id: row.source_strategy_id,
        wallet_address: row.wallet_address,
        chain: row.chain,
        is_active: row.is_active,
        copy_percentage: from_cassandra_decimal(row.copy_percentage)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        max_amount_per_trade: from_cassandra_decimal(row.max_amount_per_trade)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        min_amount_per_trade: from_cassandra_decimal(row.min_amount_per_trade)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        include_tokens: row.include_tokens,
        exclude_tokens: row.exclude_tokens,
        slippage_tolerance: from_cassandra_decimal(row.slippage_tolerance)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        total_trades_copied: row.total_trades_copied,
        successful_copies: row.successful_copies,
        failed_copies: row.failed_copies,
        total_profit_loss: from_cassandra_decimal(row.total_profit_loss)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        last_copied_at: row
            .last_copied_at
            .and_then(|ts| chrono::DateTime::from_timestamp(ts / 1000, 0)),
        created_at: chrono::DateTime::from_timestamp(row.created_at / 1000, 0).unwrap(),
    }))
}

pub async fn update_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(config_id): axum::extract::Path<Uuid>,
    Json(request): Json<UpdateCopyTradingConfig>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp() * 1000;

    if request.is_active.is_none()
        && request.copy_percentage.is_none()
        && request.max_amount_per_trade.is_none()
        && request.min_amount_per_trade.is_none()
        && request.include_tokens.is_none()
        && request.exclude_tokens.is_none()
        && request.slippage_tolerance.is_none()
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let is_active = request.is_active;
    let copy_percentage = request
        .copy_percentage
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_amount = request
        .max_amount_per_trade
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let min_amount = request
        .min_amount_per_trade
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let include_tokens = request.include_tokens.as_deref();
    let exclude_tokens = request.exclude_tokens.as_deref();
    let slippage_tolerance = request
        .slippage_tolerance
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "UPDATE copy_trading_configs SET is_active = ?, copy_percentage = ?, max_amount_per_trade = ?, min_amount_per_trade = ?, include_tokens = ?, exclude_tokens = ?, slippage_tolerance = ?, updated_at = ? WHERE user_id = ? AND config_id = ?";

    app_state
        .cassandra
        .execute_void(
            query,
            (
                is_active,
                copy_percentage,
                max_amount,
                min_amount,
                include_tokens,
                exclude_tokens,
                slippage_tolerance,
                now,
                user_id,
                config_id,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    get_copy_trading_config(
        State(app_state),
        Extension(user),
        axum::extract::Path(config_id),
    )
    .await
}

pub async fn delete_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(config_id): axum::extract::Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "DELETE FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";

    app_state
        .cassandra
        .execute_void(query, (user_id, config_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(StatusCode::NO_CONTENT)
}
