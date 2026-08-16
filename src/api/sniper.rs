use axum::{Extension, Json, extract::State, http::StatusCode};
use chrono::{DateTime, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use uuid::Uuid;

use crate::api::{AppState, lead_scoring};
use crate::database::cassandra_helpers::{
    SniperConfigRow, from_cassandra_decimal, to_cassandra_decimal,
};
use crate::models::sniper::{CreateSniperConfig, SniperConfigResponse, UpdateSniperConfig};
use crate::security::auth::UserInfo;

#[derive(DeserializeRow)]
struct BrokerRow {
    broker: String,
}

/// Insert params struct for large number of bound parameters.
#[derive(scylla::SerializeRow)]
struct InsertSniperParams<'a> {
    user_id: Uuid,
    sniper_id: Uuid,
    bot_id: Uuid,
    broker: String,
    chain: &'a str,
    dex: &'a str,
    is_active: bool,
    buy_amount: CqlDecimal,
    max_buy_tax: CqlDecimal,
    max_sell_tax: CqlDecimal,
    min_liquidity: CqlDecimal,
    max_slippage: CqlDecimal,
    gas_limit: Option<i64>,
    gas_priority_fee: Option<CqlDecimal>,
    gas_max_fee: Option<CqlDecimal>,
    gas_price_multiplier: CqlDecimal,
    auto_sell: bool,
    take_profit_percentage: Option<CqlDecimal>,
    stop_loss_percentage: Option<CqlDecimal>,
    trailing_stop_percentage: Option<CqlDecimal>,
    max_retries: Option<i32>,
    retry_delay_ms: Option<i32>,
    snipe_delay_ms: Option<i32>,
    max_market_cap: Option<CqlDecimal>,
    total_snipes: i32,
    successful_snipes: i32,
    failed_snipes: i32,
    total_profit_loss: CqlDecimal,
    last_snipe_at: Option<CqlTimestamp>,
    created_at: CqlTimestamp,
    updated_at: Option<CqlTimestamp>,
}

pub async fn create_sniper_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Json(request): Json<CreateSniperConfig>,
) -> Result<Json<SniperConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    // Verify bot belongs to user (fetch broker)
    let bot_query = "SELECT broker FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let bot_rows: Vec<BrokerRow> = app_state
        .cassandra
        .execute_typed(bot_query, (user_id, request.bot_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if bot_rows.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }

    // get broker string from first row
    let broker: String = bot_rows
        .into_iter()
        .next()
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?
        .broker;

    let sniper_id = Uuid::new_v4();
    let now_dt = Utc::now();
    let now_ms = now_dt.timestamp_millis();

    // Convert decimals to Cassandra format (these functions are assumed to return CqlDecimal -> driver expected type)
    let buy_amount =
        to_cassandra_decimal(&request.buy_amount).map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_buy_tax =
        to_cassandra_decimal(&request.max_buy_tax).map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_sell_tax =
        to_cassandra_decimal(&request.max_sell_tax).map_err(|_| StatusCode::BAD_REQUEST)?;
    let min_liquidity =
        to_cassandra_decimal(&request.min_liquidity).map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_slippage =
        to_cassandra_decimal(&request.max_slippage).map_err(|_| StatusCode::BAD_REQUEST)?;
    let gas_price_multiplier =
        to_cassandra_decimal(&request.gas_price_multiplier).map_err(|_| StatusCode::BAD_REQUEST)?;
    let gas_priority_fee = match request.gas_priority_fee {
        Some(v) => Some(to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let gas_max_fee = match request.gas_max_fee {
        Some(v) => Some(to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?),
        None => None,
    };

    let take_profit = match request.take_profit_percentage {
        Some(v) => Some(to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let stop_loss = match request.stop_loss_percentage {
        Some(v) => Some(to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let trailing_stop = match request.trailing_stop_percentage {
        Some(v) => Some(to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let max_market_cap = match request.max_market_cap {
        Some(v) => Some(to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?),
        None => None,
    };

    let zero_decimal =
        to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Prepare params struct
    let params = InsertSniperParams {
        user_id,
        sniper_id,
        bot_id: request.bot_id,
        broker,
        chain: request.chain.as_str(),
        dex: request.dex.as_str(),
        is_active: true,
        buy_amount,
        max_buy_tax,
        max_sell_tax,
        min_liquidity,
        max_slippage,
        gas_limit: request.gas_limit,
        gas_priority_fee,
        gas_max_fee,
        gas_price_multiplier,
        auto_sell: request.auto_sell,
        take_profit_percentage: take_profit,
        stop_loss_percentage: stop_loss,
        trailing_stop_percentage: trailing_stop,
        max_retries: request.max_retries,
        retry_delay_ms: request.retry_delay_ms,
        snipe_delay_ms: request.snipe_delay_ms,
        max_market_cap,
        total_snipes: 0,
        successful_snipes: 0,
        failed_snipes: 0,
        total_profit_loss: zero_decimal,
        last_snipe_at: None,
        created_at: CqlTimestamp(now_ms),
        updated_at: None,
    };

    let insert_q = r#"
        INSERT INTO sniper_configs (
            user_id, sniper_id, bot_id, broker, chain, dex, is_active,
            buy_amount, max_buy_tax, max_sell_tax, min_liquidity, max_slippage,
            gas_limit, gas_priority_fee, gas_max_fee, gas_price_multiplier,
            auto_sell, take_profit_percentage, stop_loss_percentage, trailing_stop_percentage,
            max_retries, retry_delay_ms, snipe_delay_ms, max_market_cap,
            total_snipes, successful_snipes, failed_snipes, total_profit_loss,
            last_snipe_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_rows(insert_q, params, Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "sniper_created",
    )
    .await;

    // Response object (convert decimals back to user-visible Decimal types if needed; here we reuse request values)
    let created = SniperConfigResponse {
        sniper_id,
        bot_id: request.bot_id,
        chain: request.chain,
        dex: request.dex,
        is_active: true,
        buy_amount: request.buy_amount,
        max_buy_tax: request.max_buy_tax,
        max_sell_tax: request.max_sell_tax,
        min_liquidity: request.min_liquidity,
        max_slippage: request.max_slippage,
        gas_limit: request.gas_limit,
        gas_priority_fee: request.gas_priority_fee,
        gas_max_fee: request.gas_max_fee,
        gas_price_multiplier: request.gas_price_multiplier,
        auto_sell: request.auto_sell,
        take_profit_percentage: request.take_profit_percentage,
        stop_loss_percentage: request.stop_loss_percentage,
        trailing_stop_percentage: request.trailing_stop_percentage,
        max_retries: request.max_retries,
        retry_delay_ms: request.retry_delay_ms,
        snipe_delay_ms: request.snipe_delay_ms,
        max_market_cap: request.max_market_cap,
        total_snipes: 0,
        successful_snipes: 0,
        failed_snipes: 0,
        total_profit_loss: Decimal::ZERO,
        last_snipe_at: None,
        created_at: DateTime::<Utc>::from_utc(
            NaiveDateTime::from_timestamp_opt(now_ms / 1000, ((now_ms % 1000) * 1_000_000) as u32)
                .unwrap_or_default(),
            Utc,
        ),
    };

    Ok(Json(created))
}

pub async fn list_sniper_configs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<SniperConfigResponse>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM sniper_configs WHERE user_id = ?";

    let rows: Vec<SniperConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut configs = Vec::with_capacity(rows.len());

    for typed in rows {
        // Convert decimals and timestamps
        let buy_amount = from_cassandra_decimal(typed.buy_amount)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let max_buy_tax = from_cassandra_decimal(typed.max_buy_tax)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let max_sell_tax = from_cassandra_decimal(typed.max_sell_tax)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let min_liquidity = from_cassandra_decimal(typed.min_liquidity)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let max_slippage = from_cassandra_decimal(typed.max_slippage)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let gas_price_multiplier = from_cassandra_decimal(typed.gas_price_multiplier)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let gas_priority_fee = typed
            .gas_priority_fee
            .and_then(|v| from_cassandra_decimal(v).ok());
        let gas_max_fee = typed
            .gas_max_fee
            .and_then(|v| from_cassandra_decimal(v).ok());
        let trailing_stop_percentage = typed
            .trailing_stop_percentage
            .and_then(|v| from_cassandra_decimal(v).ok());
        let max_market_cap = typed
            .max_market_cap
            .and_then(|v| from_cassandra_decimal(v).ok());
        let total_profit_loss = from_cassandra_decimal(typed.total_profit_loss)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let last_snipe_at = typed.last_snipe_at.map(|t| {
            let ms = t.0;
            DateTime::<Utc>::from_utc(
                NaiveDateTime::from_timestamp_opt(ms / 1000, ((ms % 1000) * 1_000_000) as u32)
                    .unwrap_or_default(),
                Utc,
            )
        });

        let created_at = {
            let ms = typed.created_at.0;
            DateTime::<Utc>::from_utc(
                NaiveDateTime::from_timestamp_opt(ms / 1000, ((ms % 1000) * 1_000_000) as u32)
                    .unwrap_or_default(),
                Utc,
            )
        };

        configs.push(SniperConfigResponse {
            sniper_id: typed.sniper_id,
            bot_id: typed.bot_id,
            chain: typed.chain,
            dex: typed.dex,
            is_active: typed.is_active,
            buy_amount,
            max_buy_tax,
            max_sell_tax,
            min_liquidity,
            max_slippage,
            gas_limit: typed.gas_limit,
            gas_priority_fee,
            gas_max_fee,
            gas_price_multiplier,
            auto_sell: typed.auto_sell,
            take_profit_percentage: typed
                .take_profit_percentage
                .and_then(|v| from_cassandra_decimal(v).ok()),
            stop_loss_percentage: typed
                .stop_loss_percentage
                .and_then(|v| from_cassandra_decimal(v).ok()),
            trailing_stop_percentage,
            max_retries: typed.max_retries,
            retry_delay_ms: typed.retry_delay_ms,
            snipe_delay_ms: typed.snipe_delay_ms,
            max_market_cap,
            total_snipes: typed.total_snipes,
            successful_snipes: typed.successful_snipes,
            failed_snipes: typed.failed_snipes,
            total_profit_loss,
            last_snipe_at,
            created_at,
        });
    }

    Ok(Json(configs))
}

pub async fn get_sniper_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(sniper_id): axum::extract::Path<Uuid>,
) -> Result<Json<SniperConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM sniper_configs WHERE user_id = ? AND sniper_id = ?";

    let rows: Vec<SniperConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id, sniper_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let typed = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let buy_amount =
        from_cassandra_decimal(typed.buy_amount).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let max_buy_tax =
        from_cassandra_decimal(typed.max_buy_tax).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let max_sell_tax = from_cassandra_decimal(typed.max_sell_tax)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let min_liquidity = from_cassandra_decimal(typed.min_liquidity)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let max_slippage = from_cassandra_decimal(typed.max_slippage)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let gas_price_multiplier = from_cassandra_decimal(typed.gas_price_multiplier)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let gas_priority_fee = typed
        .gas_priority_fee
        .and_then(|v| from_cassandra_decimal(v).ok());
    let gas_max_fee = typed
        .gas_max_fee
        .and_then(|v| from_cassandra_decimal(v).ok());
    let trailing_stop_percentage = typed
        .trailing_stop_percentage
        .and_then(|v| from_cassandra_decimal(v).ok());
    let max_market_cap = typed
        .max_market_cap
        .and_then(|v| from_cassandra_decimal(v).ok());
    let total_profit_loss = from_cassandra_decimal(typed.total_profit_loss)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let last_snipe_at = typed.last_snipe_at.map(|t| {
        let ms = t.0;
        DateTime::<Utc>::from_utc(
            NaiveDateTime::from_timestamp_opt(ms / 1000, ((ms % 1000) * 1_000_000) as u32)
                .unwrap_or_default(),
            Utc,
        )
    });

    let created_at = {
        let ms = typed.created_at.0;
        DateTime::<Utc>::from_utc(
            NaiveDateTime::from_timestamp_opt(ms / 1000, ((ms % 1000) * 1_000_000) as u32)
                .unwrap_or_default(),
            Utc,
        )
    };

    Ok(Json(SniperConfigResponse {
        sniper_id: typed.sniper_id,
        bot_id: typed.bot_id,
        chain: typed.chain,
        dex: typed.dex,
        is_active: typed.is_active,
        buy_amount,
        max_buy_tax,
        max_sell_tax,
        min_liquidity,
        max_slippage,
        gas_limit: typed.gas_limit,
        gas_priority_fee,
        gas_max_fee,
        gas_price_multiplier,
        auto_sell: typed.auto_sell,
        take_profit_percentage: typed
            .take_profit_percentage
            .and_then(|v| from_cassandra_decimal(v).ok()),
        stop_loss_percentage: typed
            .stop_loss_percentage
            .and_then(|v| from_cassandra_decimal(v).ok()),
        trailing_stop_percentage,
        max_retries: typed.max_retries,
        retry_delay_ms: typed.retry_delay_ms,
        snipe_delay_ms: typed.snipe_delay_ms,
        max_market_cap,
        total_snipes: typed.total_snipes,
        successful_snipes: typed.successful_snipes,
        failed_snipes: typed.failed_snipes,
        total_profit_loss,
        last_snipe_at,
        created_at,
    }))
}

/// Option A chosen: static statements per field. Each provided optional field triggers its own UPDATE call.
/// This keeps SQL static and avoids dynamic string interpolation.
pub async fn update_sniper_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(sniper_id): axum::extract::Path<Uuid>,
    Json(request): Json<UpdateSniperConfig>,
) -> Result<Json<SniperConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now_ms = Utc::now().timestamp_millis();

    // Check existence
    let check_q = "SELECT sniper_id FROM sniper_configs WHERE user_id = ? AND sniper_id = ?";
    let check_rows = app_state
        .cassandra
        .execute_rows(check_q, (user_id, sniper_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if check_rows.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }

    // For each optional field, execute a dedicated UPDATE statement (static SQL)
    if let Some(is_active) = request.is_active {
        let q = "UPDATE sniper_configs SET is_active = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (is_active, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(auto_sell) = request.auto_sell {
        let q = "UPDATE sniper_configs SET auto_sell = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (auto_sell, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(buy_amount) = request.buy_amount {
        let dec = to_cassandra_decimal(&buy_amount).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET buy_amount = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(max_buy_tax) = request.max_buy_tax {
        let dec = to_cassandra_decimal(&max_buy_tax).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET max_buy_tax = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(max_sell_tax) = request.max_sell_tax {
        let dec = to_cassandra_decimal(&max_sell_tax).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET max_sell_tax = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(min_liquidity) = request.min_liquidity {
        let dec = to_cassandra_decimal(&min_liquidity).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET min_liquidity = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(max_slippage) = request.max_slippage {
        let dec = to_cassandra_decimal(&max_slippage).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET max_slippage = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(gas_limit) = request.gas_limit {
        let q = "UPDATE sniper_configs SET gas_limit = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (gas_limit, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(gas_priority_fee) = request.gas_priority_fee {
        let dec = to_cassandra_decimal(&gas_priority_fee).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET gas_priority_fee = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(gas_max_fee) = request.gas_max_fee {
        let dec = to_cassandra_decimal(&gas_max_fee).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET gas_max_fee = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(gas_price_multiplier) = request.gas_price_multiplier {
        let dec =
            to_cassandra_decimal(&gas_price_multiplier).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET gas_price_multiplier = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(take_profit_percentage) = request.take_profit_percentage {
        let dec =
            to_cassandra_decimal(&take_profit_percentage).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET take_profit_percentage = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(stop_loss_percentage) = request.stop_loss_percentage {
        let dec =
            to_cassandra_decimal(&stop_loss_percentage).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET stop_loss_percentage = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(trailing_stop_percentage) = request.trailing_stop_percentage {
        let dec =
            to_cassandra_decimal(&trailing_stop_percentage).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET trailing_stop_percentage = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(max_retries) = request.max_retries {
        let q = "UPDATE sniper_configs SET max_retries = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(
                q,
                (max_retries, now_ms, user_id, sniper_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(retry_delay_ms) = request.retry_delay_ms {
        let q = "UPDATE sniper_configs SET retry_delay_ms = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(
                q,
                (retry_delay_ms, now_ms, user_id, sniper_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(snipe_delay_ms) = request.snipe_delay_ms {
        let q = "UPDATE sniper_configs SET snipe_delay_ms = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(
                q,
                (snipe_delay_ms, now_ms, user_id, sniper_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(max_market_cap) = request.max_market_cap {
        let dec = to_cassandra_decimal(&max_market_cap).map_err(|_| StatusCode::BAD_REQUEST)?;
        let q = "UPDATE sniper_configs SET max_market_cap = ?, updated_at = ? WHERE user_id = ? AND sniper_id = ?";
        app_state
            .cassandra
            .execute_rows(q, (dec, now_ms, user_id, sniper_id), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    // After updates, return the fresh config
    get_sniper_config(
        State(app_state),
        Extension(user),
        axum::extract::Path(sniper_id),
    )
    .await
}

pub async fn delete_sniper_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(sniper_id): axum::extract::Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let query = "DELETE FROM sniper_configs WHERE user_id = ? AND sniper_id = ?";

    app_state
        .cassandra
        .execute_rows(query, (user_id, sniper_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(StatusCode::NO_CONTENT)
}
