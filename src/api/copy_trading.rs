use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use chrono::Utc;
use rust_decimal::Decimal;
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;
use uuid::Uuid;

use crate::api::{AppState, lead_scoring};
use crate::database::cassandra_helpers::{
    CopyTradingConfigRow, from_cassandra_decimal, to_cassandra_decimal,
};
use crate::models::copy_trading::{
    CopyTradingConfigResponse, CreateCopyTradingConfig, FollowCopyTradingSourceResponse,
    PublicCopyTradingSourceResponse, UpdateCopyTradingConfig,
};
use crate::security::auth::UserInfo;

pub const PUBLIC_COPY_SOURCE_USER_ID: &str = "00000000-0000-0000-0000-00000000c0de";

struct PublicCopySourceSeed {
    name: &'static str,
    symbol: &'static str,
    broker: &'static str,
    description: &'static str,
    ema_short_period: i32,
    ema_long_period: i32,
    threshold_bp: i64,
    quantity_millis: i64,
}

const PUBLIC_COPY_SOURCE_SEEDS: [PublicCopySourceSeed; 7] = [
    PublicCopySourceSeed {
        name: "Momentum Relay",
        symbol: "BTCUSDT",
        broker: "binance_spot",
        description: "Trend-following BTC source bot with faster momentum confirmation.",
        ema_short_period: 21,
        ema_long_period: 89,
        threshold_bp: 92,
        quantity_millis: 2,
    },
    PublicCopySourceSeed {
        name: "Mean Reversion Desk",
        symbol: "ETHUSDT",
        broker: "binance_spot",
        description: "ETH pullback source bot optimized for quieter reversion windows.",
        ema_short_period: 34,
        ema_long_period: 144,
        threshold_bp: 96,
        quantity_millis: 2,
    },
    PublicCopySourceSeed {
        name: "Breakout Atlas",
        symbol: "SOLUSDT",
        broker: "binance_spot",
        description: "SOL breakout source bot tuned for directional expansion and volatility.",
        ema_short_period: 13,
        ema_long_period: 55,
        threshold_bp: 90,
        quantity_millis: 1,
    },
    PublicCopySourceSeed {
        name: "Slow Trend Navigator",
        symbol: "BTCUSDT",
        broker: "binance_spot",
        description: "Long-horizon BTC trend source with wide EMA spread for swing signals.",
        ema_short_period: 55,
        ema_long_period: 200,
        threshold_bp: 98,
        quantity_millis: 2,
    },
    PublicCopySourceSeed {
        name: "Rapid Scalp Engine",
        symbol: "BNBUSDT",
        broker: "binance_spot",
        description: "BNB high-cadence scalper tuned for tight thresholds and short EMAs.",
        ema_short_period: 9,
        ema_long_period: 34,
        threshold_bp: 85,
        quantity_millis: 3,
    },
    PublicCopySourceSeed {
        name: "Kraken Cross Signal",
        symbol: "XBTUSD",
        broker: "kraken",
        description: "Kraken BTC source offering broker diversification with moderate cadence.",
        ema_short_period: 21,
        ema_long_period: 100,
        threshold_bp: 94,
        quantity_millis: 1,
    },
    PublicCopySourceSeed {
        name: "Altcoin Momentum",
        symbol: "ADAUSDT",
        broker: "binance_spot",
        description: "ADA altcoin momentum source with balanced EMA crossover.",
        ema_short_period: 21,
        ema_long_period: 55,
        threshold_bp: 93,
        quantity_millis: 4,
    },
];

#[derive(DeserializeRow)]
struct BotBrokerRow {
    broker: String,
}

#[derive(DeserializeRow)]
struct BotExistsRow {
    bot_id: Uuid,
}

#[derive(Clone, DeserializeRow)]
struct BotSummaryRow {
    id: Uuid,
    bot_id: Uuid,
    name: String,
    broker: String,
    symbol: String,
    is_active: bool,
    simulation_mode: bool,
    profit: scylla::value::CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
}

#[derive(DeserializeRow)]
struct ExistingCopyConfigRow {
    config_id: Uuid,
    bot_id: Uuid,
    source_bot_id: Option<Uuid>,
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

#[derive(scylla::SerializeRow)]
struct InsertTradingBotParams<'a> {
    id: Uuid,
    user_id: Uuid,
    bot_id: Uuid,
    strategy_id: Option<Uuid>,
    org_id: Option<Uuid>,
    name: &'a str,
    broker: &'a str,
    symbol: &'a str,
    watchlist: Option<Vec<String>>,
    only_best_signal: bool,
    is_minimal: bool,
    simulation_mode: bool,
    sensitivity_buy: scylla::value::CqlDecimal,
    sensitivity_sell: scylla::value::CqlDecimal,
    threshold: scylla::value::CqlDecimal,
    quantity: scylla::value::CqlDecimal,
    position_sizing_mode: &'a str,
    balance_allocation_pct: Option<scylla::value::CqlDecimal>,
    risk_per_trade_pct: Option<scylla::value::CqlDecimal>,
    stop_loss_partial: scylla::value::CqlDecimal,
    stop_loss_lower_half_average: scylla::value::CqlDecimal,
    stop_loss_last: scylla::value::CqlDecimal,
    stop_loss_trailing_start: scylla::value::CqlDecimal,
    stop_loss_trailing_end: scylla::value::CqlDecimal,
    take_profit_partial: scylla::value::CqlDecimal,
    take_profit_lower_half_average: scylla::value::CqlDecimal,
    take_profit_last: scylla::value::CqlDecimal,
    take_profit_trailing_start: scylla::value::CqlDecimal,
    take_profit_trailing_end: scylla::value::CqlDecimal,
    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,
    chikou_span_period: i32,
    ema_exponent: scylla::value::CqlDecimal,
    bollinger_exponent: scylla::value::CqlDecimal,
    macd_exponent: scylla::value::CqlDecimal,
    rsi_exponent: scylla::value::CqlDecimal,
    vwap_exponent: scylla::value::CqlDecimal,
    ichimoku_exponent: scylla::value::CqlDecimal,
    selling_exponent: scylla::value::CqlDecimal,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    credential_id: Option<Uuid>,
    timeframe: &'a str,
    leverage: Option<i32>,
    margin_type: Option<&'a str>,
    position_side: Option<&'a str>,
    indicator_config: Option<&'a str>,
    profit: scylla::value::CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
    isvolumebased: bool,
}

pub async fn create_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Json(request): Json<CreateCopyTradingConfig>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let _ = ensure_public_copy_source_bots(&app_state).await?;
    let response = create_copy_trading_config_for_user(&app_state, user_id, request, &user).await?;
    Ok(Json(response))
}

pub async fn list_public_copy_trading_sources(
    State(app_state): State<AppState>,
    Extension(_user): Extension<UserInfo>,
) -> Result<Json<Vec<PublicCopyTradingSourceResponse>>, StatusCode> {
    Ok(Json(ensure_public_copy_source_bots(&app_state).await?))
}

pub async fn list_public_copy_trading_sources_public(
    State(app_state): State<AppState>,
) -> Result<Json<Vec<PublicCopyTradingSourceResponse>>, StatusCode> {
    Ok(Json(ensure_public_copy_source_bots(&app_state).await?))
}

pub async fn follow_public_copy_trading_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(source_bot_id): Path<Uuid>,
) -> Result<Json<FollowCopyTradingSourceResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let sources = ensure_public_copy_source_bots(&app_state).await?;
    if !sources.iter().any(|source| source.bot_id == source_bot_id) {
        return Err(StatusCode::NOT_FOUND);
    }

    let (target_bot_id, created_new_bot) = find_or_create_default_copy_bot(&app_state, user_id).await?;

    let existing_query =
        "SELECT config_id, bot_id, source_bot_id FROM copy_trading_configs WHERE user_id = ?";
    let existing_rows: Vec<ExistingCopyConfigRow> = app_state
        .cassandra
        .execute_typed(existing_query, (user_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let Some(existing) = existing_rows
        .into_iter()
        .find(|row| row.bot_id == target_bot_id && row.source_bot_id == Some(source_bot_id))
    {
        return Ok(Json(FollowCopyTradingSourceResponse {
            config_id: existing.config_id,
            bot_id: target_bot_id,
            source_bot_id,
            created_new_bot,
            message: "Already following this source with your default copy-trading bot.".to_string(),
        }));
    }

    let created = create_copy_trading_config_for_user(
        &app_state,
        user_id,
        CreateCopyTradingConfig {
            bot_id: target_bot_id,
            wallet_address: None,
            chain: Some("bot".to_string()),
            source_bot_id: Some(source_bot_id),
            source_strategy_id: None,
            copy_percentage: Decimal::ONE,
            max_amount_per_trade: Decimal::new(25, 2),
            min_amount_per_trade: Decimal::new(5, 2),
            include_tokens: None,
            exclude_tokens: None,
            slippage_tolerance: Decimal::new(75, 2),
        },
        &user,
    )
    .await?;

    Ok(Json(FollowCopyTradingSourceResponse {
        config_id: created.config_id,
        bot_id: created.bot_id,
        source_bot_id,
        created_new_bot,
        message: "Public source connected to your copy-trading bot.".to_string(),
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
        configs.push(copy_config_response_from_row(row)?);
    }

    Ok(Json(configs))
}

pub async fn get_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(config_id): Path<Uuid>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";

    let rows: Vec<CopyTradingConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id, config_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(copy_config_response_from_row(row)?))
}

pub async fn update_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(config_id): Path<Uuid>,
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

    get_copy_trading_config(State(app_state), Extension(user), Path(config_id)).await
}

pub async fn delete_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(config_id): Path<Uuid>,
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

async fn create_copy_trading_config_for_user(
    app_state: &AppState,
    user_id: Uuid,
    request: CreateCopyTradingConfig,
    user: &UserInfo,
) -> Result<CopyTradingConfigResponse, StatusCode> {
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
        let source_is_public = is_public_copy_source_bot(app_state, source_bot_id).await?;
        if source_rows.is_empty() && !source_is_public {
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
        app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "copy_trading_created",
    )
    .await;

    Ok(CopyTradingConfigResponse {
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
        // `now` is taken from the current clock; conversion can only fail for
        // astronomically-out-of-range timestamps. Fall back to `Utc::now()` rather than panic.
        created_at: chrono::DateTime::from_timestamp(now / 1000, 0).unwrap_or_else(chrono::Utc::now),
    })
}

fn copy_config_response_from_row(row: CopyTradingConfigRow) -> Result<CopyTradingConfigResponse, StatusCode> {
    Ok(CopyTradingConfigResponse {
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
        // A corrupt `row.created_at` would be a DB integrity issue; surface as 500 instead of panic.
        created_at: chrono::DateTime::from_timestamp(row.created_at / 1000, 0)
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
    })
}

pub async fn ensure_public_copy_source_bots(
    app_state: &AppState,
) -> Result<Vec<PublicCopyTradingSourceResponse>, StatusCode> {
    let system_user_id =
        Uuid::parse_str(PUBLIC_COPY_SOURCE_USER_ID).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let query = r#"
        SELECT id, bot_id, name, broker, symbol, is_active, simulation_mode, profit, total_trades, winning_trades
        FROM trading_bots
        WHERE user_id = ?
    "#;

    let mut rows: Vec<BotSummaryRow> = app_state
        .cassandra
        .execute_typed(query, (system_user_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    for seed in PUBLIC_COPY_SOURCE_SEEDS.iter() {
        match rows.iter().find(|row| row.name == seed.name).cloned() {
            Some(row) if row.is_active => {}
            Some(row) => {
                let _ = app_state
                    .cassandra
                    .execute_void(
                        "UPDATE trading_bots SET is_active = ?, updated_at = ? WHERE user_id = ? AND bot_id = ?",
                        (
                            true,
                            CqlTimestamp(Utc::now().timestamp_millis()),
                            system_user_id,
                            row.bot_id,
                        ),
                        Consistency::Quorum,
                    )
                    .await
                    .inspect_err(|err| {
                        tracing::error!(
                            "Failed to reactivate public copy source bot {} ({}): {:?}",
                            row.name,
                            row.bot_id,
                            err
                        );
                    });
            }
            None => {
                insert_seed_bot(
                    app_state,
                    system_user_id,
                    seed.name,
                    seed.symbol,
                    seed.broker,
                    seed.ema_short_period,
                    seed.ema_long_period,
                    seed.threshold_bp,
                    seed.quantity_millis,
                )
                .await?;
            }
        }
    }

    rows = app_state
        .cassandra
        .execute_typed(query, (system_user_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut out = Vec::new();
    for seed in PUBLIC_COPY_SOURCE_SEEDS.iter() {
        if let Some(row) = rows.iter().find(|row| row.name == seed.name) {
            let profit =
                from_cassandra_decimal(row.profit.clone()).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let total_trades = row.total_trades.max(0);
            let winning_trades = row.winning_trades.max(0);
            let win_rate = if total_trades > 0 {
                Decimal::from(winning_trades) / Decimal::from(total_trades) * Decimal::new(100, 0)
            } else {
                Decimal::ZERO
            };
            out.push(PublicCopyTradingSourceResponse {
                bot_id: row.bot_id,
                name: row.name.clone(),
                symbol: row.symbol.clone(),
                broker: row.broker.clone(),
                description: seed.description.to_string(),
                is_active: true,
                simulation_mode: row.simulation_mode,
                total_trades,
                winning_trades,
                win_rate,
                profit,
            });
        }
    }

    Ok(out)
}

async fn is_public_copy_source_bot(app_state: &AppState, source_bot_id: Uuid) -> Result<bool, StatusCode> {
    let sources = ensure_public_copy_source_bots(app_state).await?;
    Ok(sources.iter().any(|source| source.bot_id == source_bot_id))
}

async fn find_or_create_default_copy_bot(
    app_state: &AppState,
    user_id: Uuid,
) -> Result<(Uuid, bool), StatusCode> {
    let query = r#"
        SELECT id, bot_id, name, broker, symbol, is_active, simulation_mode, profit, total_trades, winning_trades
        FROM trading_bots
        WHERE user_id = ?
    "#;
    let rows: Vec<BotSummaryRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    if let Some(existing) = rows.iter().find(|row| row.is_active).or_else(|| rows.first()) {
        if !existing.is_active {
            let _ = app_state
                .cassandra
                .execute_void(
                        "UPDATE trading_bots SET is_active = ?, updated_at = ? WHERE user_id = ? AND bot_id = ?",
                        (
                            true,
                            CqlTimestamp(Utc::now().timestamp_millis()),
                            user_id,
                            existing.bot_id,
                        ),
                        Consistency::Quorum,
                    )
                .await
                .inspect_err(|err| {
                    tracing::error!(
                        "Failed to reactivate default copy-trading bot {}: {:?}",
                        existing.bot_id,
                        err
                    );
                });
        }
        return Ok((existing.bot_id, false));
    }

    let bot_id = insert_seed_bot(
        app_state,
        user_id,
        "Copy Trading Starter",
        "BTCUSDT",
        "binance_spot",
        55,
        200,
        95,
        1,
    )
    .await?;

    Ok((bot_id, true))
}

async fn insert_seed_bot(
    app_state: &AppState,
    user_id: Uuid,
    name: &str,
    symbol: &str,
    broker: &str,
    ema_short_period: i32,
    ema_long_period: i32,
    threshold_bp: i64,
    quantity_millis: i64,
) -> Result<Uuid, StatusCode> {
    let bot_id = Uuid::new_v4();
    let now = CqlTimestamp(Utc::now().timestamp_millis());
    let params = InsertTradingBotParams {
        id: bot_id,
        user_id,
        bot_id,
        strategy_id: None,
        org_id: None,
        name,
        broker,
        symbol,
        watchlist: Some(vec![symbol.to_string()]),
        only_best_signal: false,
        is_minimal: true,
        simulation_mode: true,
        sensitivity_buy: to_cassandra_decimal(&Decimal::ONE).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        sensitivity_sell: to_cassandra_decimal(&Decimal::ONE).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        threshold: to_cassandra_decimal(&Decimal::new(threshold_bp, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        quantity: to_cassandra_decimal(&Decimal::new(quantity_millis, 3)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        position_sizing_mode: "fixed_quantity",
        balance_allocation_pct: None,
        risk_per_trade_pct: None,
        stop_loss_partial: to_cassandra_decimal(&Decimal::new(5, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_lower_half_average: to_cassandra_decimal(&Decimal::new(5, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_last: to_cassandra_decimal(&Decimal::new(5, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_start: to_cassandra_decimal(&Decimal::new(2, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_end: to_cassandra_decimal(&Decimal::new(1, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_partial: to_cassandra_decimal(&Decimal::new(1, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_lower_half_average: to_cassandra_decimal(&Decimal::new(15, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_last: to_cassandra_decimal(&Decimal::new(2, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_start: to_cassandra_decimal(&Decimal::new(5, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_end: to_cassandra_decimal(&Decimal::new(3, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ema_short_period,
        ema_long_period,
        bollinger_period: 250,
        signal_period: 9,
        tenkan_period: 9,
        kijun_period: 26,
        senkou_span_b_period: 52,
        chikou_span_period: 26,
        ema_exponent: to_cassandra_decimal(&Decimal::ONE).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        bollinger_exponent: to_cassandra_decimal(&Decimal::new(115, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        macd_exponent: to_cassandra_decimal(&Decimal::new(125, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        rsi_exponent: to_cassandra_decimal(&Decimal::new(115, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        vwap_exponent: to_cassandra_decimal(&Decimal::new(3, 0)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ichimoku_exponent: to_cassandra_decimal(&Decimal::new(15, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        selling_exponent: to_cassandra_decimal(&Decimal::new(25, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        api_key_encrypted: None,
        secret_key_encrypted: None,
        passphrase_encrypted: None,
        credential_id: None,
        timeframe: "1m",
        leverage: None,
        margin_type: None,
        position_side: None,
        indicator_config: None,
        profit: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        total_trades: 0,
        winning_trades: 0,
        created_at: now,
        updated_at: now,
        isvolumebased: true,
    };

    let insert_q = r#"
        INSERT INTO trading_bots (
            id, user_id, bot_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_minimal, simulation_mode,
            sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
            stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
            stop_loss_trailing_start, stop_loss_trailing_end,
            take_profit_partial, take_profit_lower_half_average, take_profit_last,
            take_profit_trailing_start, take_profit_trailing_end,
            ema_short_period, ema_long_period, bollinger_period, signal_period,
            tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
            ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
            vwap_exponent, ichimoku_exponent, selling_exponent,
            api_key_encrypted, secret_key_encrypted, passphrase_encrypted, credential_id,
            timeframe, leverage, margin_type, position_side, indicator_config,
            profit, total_trades, winning_trades,
            created_at, updated_at, isvolumebased, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, true)
    "#;

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::Quorum)
        .await
        .inspect_err(|err| {
            tracing::error!(
                "Failed to insert seed copy-trading bot '{}' for user {}: {:?}",
                name,
                user_id,
                err
            );
        })
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(bot_id)
}
