use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::{prelude::FromPrimitive, prelude::ToPrimitive, Decimal};
use scylla::{statement::Consistency, value::CqlDecimal, DeserializeRow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    api::AppState,
    api::lead_scoring,
    brokers::{factory::BrokerConfig, BrokerFactory, BrokerType, Kline},
    database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal},
    security::auth::{is_admin_tier, UserInfo},
};

#[derive(Debug, Deserialize)]
pub struct CreateBacktestRequest {
    pub bot_id: Uuid,
    pub backtest_name: String,
    pub initial_balance: f64,
    pub start_date: String,
    pub end_date: String,
    pub parameters: Value,
}

#[derive(Debug, Serialize)]
pub struct BacktestResponse {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub backtest_name: String,
    pub start_date: String,
    pub end_date: String,
    pub initial_balance: f64,
    pub final_balance: f64,
    pub total_trades: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub win_rate: f64,
    pub profit_loss: f64,
    pub max_drawdown: f64,
    pub sharpe_ratio: Option<f64>,
    pub parameters: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, DeserializeRow)]
struct BacktestRow {
    backtest_id: Uuid,
    bot_id: Uuid,
    backtest_name: String,
    start_date: i64,
    end_date: i64,
    initial_balance: CqlDecimal,
    final_balance: CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
    losing_trades: i32,
    win_rate: CqlDecimal,
    profit_loss: CqlDecimal,
    max_drawdown: CqlDecimal,
    sharpe_ratio: Option<CqlDecimal>,
    parameters: Option<String>,
    created_at: i64,
}

#[derive(Debug, DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
}

#[derive(scylla::SerializeRow)]
struct InsertBacktestParams<'a> {
    user_id: Uuid,
    bot_id: Uuid,
    backtest_id: Uuid,
    backtest_name: &'a str,
    start_date: i64,
    end_date: i64,
    initial_balance: CqlDecimal,
    final_balance: CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
    losing_trades: i32,
    win_rate: CqlDecimal,
    profit_loss: CqlDecimal,
    max_drawdown: CqlDecimal,
    sharpe_ratio: Option<CqlDecimal>,
    parameters: &'a str,
    created_at: i64,
}

pub async fn create_backtest(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateBacktestRequest>,
) -> Result<Json<BacktestResponse>, StatusCode> {
    if request.initial_balance <= 0.0 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let owner_rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id FROM trading_bots WHERE id = ?",
            (request.bot_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let owner = owner_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner.user_id != user_id && !is_admin_tier(&user.tier) {
        return Err(StatusCode::FORBIDDEN);
    }

    let start_ts = parse_iso_date_to_ms(&request.start_date).ok_or(StatusCode::BAD_REQUEST)?;
    let end_ts = parse_iso_date_to_ms(&request.end_date).ok_or(StatusCode::BAD_REQUEST)?;
    if end_ts <= start_ts {
        return Err(StatusCode::BAD_REQUEST);
    }

    let broker_type = parse_broker_type(
        request
            .parameters
            .get("broker_type")
            .and_then(Value::as_str)
            .unwrap_or("binance_spot"),
    )
    .ok_or(StatusCode::BAD_REQUEST)?;

    let symbol = request
        .parameters
        .get("symbol")
        .and_then(Value::as_str)
        .unwrap_or("BTCUSDT");
    let interval = request
        .parameters
        .get("interval")
        .and_then(Value::as_str)
        .unwrap_or("1h");
    let limit = request
        .parameters
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v.min(1000) as u32)
        .unwrap_or(1000);

    let broker = BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key: "public_data".to_string(),
        secret_key: "public_data".to_string(),
        passphrase: Some("public_data".to_string()),
        is_testnet: false,
    })
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let klines = broker
        .get_klines(symbol, interval, Some(limit))
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;

    let filtered: Vec<Kline> = klines
        .into_iter()
        .filter(|k| k.open_time >= start_ts && k.open_time <= end_ts)
        .collect();

    if filtered.len() < 30 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let short_window = request
        .parameters
        .get("short_window")
        .and_then(Value::as_u64)
        .map(|v| v.max(2).min(200) as usize)
        .unwrap_or(10);
    let long_window = request
        .parameters
        .get("long_window")
        .and_then(Value::as_u64)
        .map(|v| v.max(3).min(400) as usize)
        .unwrap_or(30);
    if short_window >= long_window || filtered.len() < long_window + 1 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let fee_bps = request
        .parameters
        .get("fee_bps")
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
        .max(0.0);

    let (final_balance, total_trades, winning_trades, losing_trades, max_drawdown, sharpe_ratio) =
        run_ma_crossover_backtest(&filtered, request.initial_balance, short_window, long_window, fee_bps)
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    let profit_loss = final_balance - request.initial_balance;
    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64
    } else {
        0.0
    };

    let backtest_id = Uuid::new_v4();
    let created_at = Utc::now().timestamp_millis();
    let parameters_text = serde_json::to_string(&request.parameters).map_err(|_| StatusCode::BAD_REQUEST)?;

    let insert = InsertBacktestParams {
        user_id,
        bot_id: request.bot_id,
        backtest_id,
        backtest_name: request.backtest_name.as_str(),
        start_date: start_ts,
        end_date: end_ts,
        initial_balance: dec_to_cql(request.initial_balance)?,
        final_balance: dec_to_cql(final_balance)?,
        total_trades: total_trades as i32,
        winning_trades: winning_trades as i32,
        losing_trades: losing_trades as i32,
        win_rate: dec_to_cql(win_rate)?,
        profit_loss: dec_to_cql(profit_loss)?,
        max_drawdown: dec_to_cql(max_drawdown)?,
        sharpe_ratio: sharpe_ratio.map(dec_to_cql).transpose()?,
        parameters: parameters_text.as_str(),
        created_at,
    };

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO backtest_results (user_id, bot_id, backtest_id, backtest_name, start_date, end_date, initial_balance, final_balance, total_trades, winning_trades, losing_trades, win_rate, profit_loss, max_drawdown, sharpe_ratio, parameters, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            insert,
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "backtest_created",
    )
    .await;

    Ok(Json(BacktestResponse {
        id: backtest_id,
        bot_id: request.bot_id,
        backtest_name: request.backtest_name,
        start_date: request.start_date,
        end_date: request.end_date,
        initial_balance: request.initial_balance,
        final_balance,
        total_trades,
        winning_trades,
        losing_trades,
        win_rate,
        profit_loss,
        max_drawdown,
        sharpe_ratio,
        parameters: request.parameters,
        created_at: datetime_from_ms(created_at),
    }))
}

pub async fn get_backtest(
    State(app_state): State<AppState>,
    Path(id): Path<Uuid>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<BacktestResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let rows: Vec<BacktestRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT backtest_id, bot_id, backtest_name, start_date, end_date, initial_balance, final_balance, total_trades, winning_trades, losing_trades, win_rate, profit_loss, max_drawdown, sharpe_ratio, parameters, created_at FROM backtest_results WHERE user_id = ? ALLOW FILTERING",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().find(|r| r.backtest_id == id).ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(backtest_row_to_response(row)?))
}

pub async fn list_bot_backtests(
    State(app_state): State<AppState>,
    Path(bot_id): Path<Uuid>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<BacktestResponse>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let rows: Vec<BacktestRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT backtest_id, bot_id, backtest_name, start_date, end_date, initial_balance, final_balance, total_trades, winning_trades, losing_trades, win_rate, profit_loss, max_drawdown, sharpe_ratio, parameters, created_at FROM backtest_results WHERE user_id = ? AND bot_id = ?",
            (user_id, bot_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(backtest_row_to_response(row)?);
    }
    Ok(Json(out))
}

fn parse_broker_type(value: &str) -> Option<BrokerType> {
    match value.trim().to_lowercase().as_str() {
        "binance_spot" => Some(BrokerType::BinanceSpot),
        "binance_futures" => Some(BrokerType::BinanceFutures),
        "coinbase" => Some(BrokerType::Coinbase),
        "kraken" => Some(BrokerType::Kraken),
        "kucoin" => Some(BrokerType::KuCoin),
        "coinex" => Some(BrokerType::CoinEx),
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        _ => None,
    }
}

fn parse_iso_date_to_ms(value: &str) -> Option<i64> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(value) {
        return Some(dt.with_timezone(&Utc).timestamp_millis());
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return Utc
            .from_local_datetime(&date.and_hms_opt(0, 0, 0)?)
            .single()
            .map(|d| d.timestamp_millis());
    }
    None
}

fn datetime_from_ms(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
}

fn dec_to_cql(value: f64) -> Result<CqlDecimal, StatusCode> {
    let d = Decimal::from_f64(value).ok_or(StatusCode::BAD_REQUEST)?;
    to_cassandra_decimal(&d).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

fn cql_to_f64(value: CqlDecimal) -> Result<f64, StatusCode> {
    let d = from_cassandra_decimal(value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    d.to_f64().ok_or(StatusCode::INTERNAL_SERVER_ERROR)
}

fn backtest_row_to_response(row: BacktestRow) -> Result<BacktestResponse, StatusCode> {
    let parameters: Value = row
        .parameters
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .unwrap_or(Value::Null);

    Ok(BacktestResponse {
        id: row.backtest_id,
        bot_id: row.bot_id,
        backtest_name: row.backtest_name,
        start_date: datetime_from_ms(row.start_date).to_rfc3339(),
        end_date: datetime_from_ms(row.end_date).to_rfc3339(),
        initial_balance: cql_to_f64(row.initial_balance)?,
        final_balance: cql_to_f64(row.final_balance)?,
        total_trades: row.total_trades.max(0) as u32,
        winning_trades: row.winning_trades.max(0) as u32,
        losing_trades: row.losing_trades.max(0) as u32,
        win_rate: cql_to_f64(row.win_rate)?,
        profit_loss: cql_to_f64(row.profit_loss)?,
        max_drawdown: cql_to_f64(row.max_drawdown)?,
        sharpe_ratio: row.sharpe_ratio.map(cql_to_f64).transpose()?,
        parameters,
        created_at: datetime_from_ms(row.created_at),
    })
}

fn run_ma_crossover_backtest(
    klines: &[Kline],
    initial_balance: f64,
    short_window: usize,
    long_window: usize,
    fee_bps: f64,
) -> Option<(f64, u32, u32, u32, f64, Option<f64>)> {
    if klines.len() < long_window + 2 || initial_balance <= 0.0 {
        return None;
    }

    let closes: Vec<f64> = klines
        .iter()
        .map(|k| k.close.to_f64().unwrap_or(0.0))
        .collect();
    if closes.iter().any(|c| *c <= 0.0) {
        return None;
    }

    let fee_rate = (fee_bps / 10_000.0).max(0.0);

    let mut cash = initial_balance;
    let mut units = 0.0_f64;
    let mut in_position = false;

    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut losing_trades = 0_u32;
    let mut entry_value = 0.0_f64;

    let mut portfolio_values = Vec::with_capacity(closes.len());
    let mut peak = initial_balance;
    let mut max_drawdown = 0.0_f64;

    for i in long_window..closes.len() {
        let price = closes[i];

        let short_avg = closes[i - short_window..i].iter().sum::<f64>() / short_window as f64;
        let long_avg = closes[i - long_window..i].iter().sum::<f64>() / long_window as f64;

        if short_avg > long_avg && !in_position {
            units = (cash * (1.0 - fee_rate)) / price;
            entry_value = cash;
            cash = 0.0;
            in_position = true;
            total_trades = total_trades.saturating_add(1);
        } else if short_avg < long_avg && in_position {
            cash = units * price * (1.0 - fee_rate);
            units = 0.0;
            in_position = false;
            total_trades = total_trades.saturating_add(1);

            if cash >= entry_value {
                winning_trades = winning_trades.saturating_add(1);
            } else {
                losing_trades = losing_trades.saturating_add(1);
            }
        }

        let value = if in_position { units * price } else { cash };
        peak = peak.max(value);
        let drawdown = if peak > 0.0 { (peak - value) / peak } else { 0.0 };
        max_drawdown = max_drawdown.max(drawdown);
        portfolio_values.push(value);
    }

    let final_balance = if in_position {
        let last_price = *closes.last()?;
        units * last_price * (1.0 - fee_rate)
    } else {
        cash
    };

    let mut period_returns = Vec::new();
    for i in 1..portfolio_values.len() {
        let prev = portfolio_values[i - 1];
        let cur = portfolio_values[i];
        if prev > 0.0 {
            period_returns.push((cur / prev) - 1.0);
        }
    }

    let sharpe_ratio = if period_returns.len() >= 2 {
        let mean = period_returns.iter().sum::<f64>() / period_returns.len() as f64;
        let variance = period_returns
            .iter()
            .map(|r| {
                let d = r - mean;
                d * d
            })
            .sum::<f64>()
            / (period_returns.len() as f64 - 1.0);
        let std = variance.sqrt();
        if std > 0.0 {
            Some((mean / std) * (252.0_f64).sqrt())
        } else {
            None
        }
    } else {
        None
    };

    Some((
        final_balance,
        total_trades,
        winning_trades,
        losing_trades,
        max_drawdown,
        sharpe_ratio,
    ))
}
