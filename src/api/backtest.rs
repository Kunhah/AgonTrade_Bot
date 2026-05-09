use axum::{
    Json as JsonBody,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::{Decimal, prelude::FromPrimitive, prelude::ToPrimitive};
use scylla::{DeserializeRow, statement::Consistency, value::CqlDecimal};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    api::AppState,
    api::lead_scoring,
    brokers::{
        BrokerFactory, BrokerType, ExecutionCosts, Kline, baseline_schedule, factory::BrokerConfig,
        fee_schedules::{parse_contract_type, resolve_gas_cost_quote},
    },
    brokers::traits::ContractType,
    database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal},
    research::{
        HistoricalRunnerConfig, build_trading_bot, load_klines_from_runner_config,
        resolve_costs_from_config, run_strategy_backtest_on_klines,
    },
    security::auth::{InternalAdminAccess, UserInfo, UserTier},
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
    pub return_pct: f64,
    pub round_trips: u32,
    pub max_drawdown: f64,
    pub sharpe_ratio: Option<f64>,
    pub summary: String,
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

#[derive(Debug, Clone, Copy)]
struct BacktestResearchPolicy {
    max_runs: u32,
    max_parameter_search_depth: u32,
    allow_walk_forward: bool,
}

fn backtest_research_policy_for_tier(tier: &UserTier) -> BacktestResearchPolicy {
    match tier {
        UserTier::Free => BacktestResearchPolicy {
            max_runs: 1,
            max_parameter_search_depth: 8,
            allow_walk_forward: false,
        },
        UserTier::Basic => BacktestResearchPolicy {
            max_runs: 3,
            max_parameter_search_depth: 20,
            allow_walk_forward: false,
        },
        UserTier::Pro => BacktestResearchPolicy {
            max_runs: 10,
            max_parameter_search_depth: 80,
            allow_walk_forward: true,
        },
        UserTier::Advanced => BacktestResearchPolicy {
            max_runs: 25,
            max_parameter_search_depth: 200,
            allow_walk_forward: true,
        },
        UserTier::VIP => BacktestResearchPolicy {
            max_runs: 50,
            max_parameter_search_depth: 500,
            allow_walk_forward: true,
        },
        UserTier::Enterprise => BacktestResearchPolicy {
            max_runs: 500,
            max_parameter_search_depth: 5_000,
            allow_walk_forward: true,
        },
        UserTier::Fund => BacktestResearchPolicy {
            max_runs: 1000,
            max_parameter_search_depth: 10_000,
            allow_walk_forward: true,
        },
    }
}

pub async fn create_backtest(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    JsonBody(request): JsonBody<CreateBacktestRequest>,
) -> Result<Response, StatusCode> {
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
    if owner.user_id != user_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }
    let research_policy = backtest_research_policy_for_tier(&user.tier);
    let requested_runs = request
        .parameters
        .get("runs")
        .and_then(Value::as_u64)
        .unwrap_or(1) as u32;
    if requested_runs > research_policy.max_runs {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "research_policy_violation",
                "field": "runs",
                "tier": format!("{:?}", user.tier).to_lowercase(),
                "requested": requested_runs,
                "allowed": research_policy.max_runs,
                "message": "Requested backtest runs exceed your tier limit."
            })),
        )
            .into_response());
    }
    let requested_parameter_search_depth = request
        .parameters
        .get("parameter_search_depth")
        .and_then(Value::as_u64)
        .or_else(|| {
            request
                .parameters
                .get("optimization_trials")
                .and_then(Value::as_u64)
        })
        .unwrap_or(1) as u32;
    if requested_parameter_search_depth > research_policy.max_parameter_search_depth {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "research_policy_violation",
                "field": "parameter_search_depth",
                "tier": format!("{:?}", user.tier).to_lowercase(),
                "requested": requested_parameter_search_depth,
                "allowed": research_policy.max_parameter_search_depth,
                "message": "Requested parameter search depth exceeds your tier limit."
            })),
        )
            .into_response());
    }
    let walk_forward_requested = request
        .parameters
        .get("walk_forward")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if walk_forward_requested && !research_policy.allow_walk_forward {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "research_policy_violation",
                "field": "walk_forward",
                "tier": format!("{:?}", user.tier).to_lowercase(),
                "requested": true,
                "allowed": false,
                "message": "Walk-forward analysis is available starting from Pro tier."
            })),
        )
            .into_response());
    }

    let start_ts = parse_iso_date_to_ms(&request.start_date).ok_or(StatusCode::BAD_REQUEST)?;
    let end_ts = parse_iso_date_to_ms(&request.end_date).ok_or(StatusCode::BAD_REQUEST)?;
    if end_ts <= start_ts {
        return Err(StatusCode::BAD_REQUEST);
    }

    let symbol = request
        .parameters
        .get("symbol")
        .and_then(Value::as_str)
        .unwrap_or("BTCUSDT");
    let interval = request
        .parameters
        .get("interval")
        .and_then(Value::as_str)
        .or_else(|| request.parameters.get("timeframe").and_then(Value::as_str))
        .unwrap_or("1h");
    let full_runner_config = runner_config_from_parameters(&request.parameters, symbol, interval);

    let filtered: Vec<Kline> = if let Some(config) = full_runner_config.as_ref() {
        let mut klines = load_klines_from_runner_config(config).map_err(|_| StatusCode::BAD_REQUEST)?;
        if let Some(limit) = config.max_candles {
            if klines.len() > limit {
                let split_at = klines.len() - limit;
                klines = klines.split_off(split_at);
            }
        }
        klines
            .into_iter()
            .filter(|k| k.open_time >= start_ts && k.open_time <= end_ts)
            .collect()
    } else {
        let broker_type = parse_broker_type(
            request
                .parameters
                .get("broker_type")
                .and_then(Value::as_str)
                .or_else(|| {
                    request
                        .parameters
                        .get("bot")
                        .and_then(|bot| bot.get("broker"))
                        .and_then(Value::as_str)
                })
                .unwrap_or("binance_spot"),
        )
        .ok_or(StatusCode::BAD_REQUEST)?;
        let limit = request
            .parameters
            .get("limit")
            .and_then(Value::as_u64)
            .or_else(|| request.parameters.get("max_candles").and_then(Value::as_u64))
            .map(|v| v.min(1000) as u32)
            .unwrap_or(1000);

        let broker = BrokerFactory::create_broker(BrokerConfig {
            broker_type,
            api_key: "public_data".to_string(),
            secret_key: "public_data".to_string(),
            passphrase: Some("public_data".to_string()),
            is_testnet: false,
            gmx_chain_id: None,
            onchain: None,
        })
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let klines = broker
            .get_klines(symbol, interval, Some(limit))
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;

        klines
            .into_iter()
            .filter(|k| k.open_time >= start_ts && k.open_time <= end_ts)
            .collect()
    };

    if filtered.len() < 30 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let (effective_initial_balance, final_balance, total_trades, winning_trades, losing_trades, max_drawdown, sharpe_ratio) =
        if let Some(config) = full_runner_config {
            let bot = build_trading_bot(&config).map_err(|_| StatusCode::BAD_REQUEST)?;
            let costs = resolve_costs_from_config(&config);
            let report = run_strategy_backtest_on_klines(
                &config.symbol,
                &config.timeframe,
                &filtered,
                &bot,
                config.backtest.initial_balance,
                costs,
            )
            .map_err(|_| StatusCode::BAD_REQUEST)?;
            (
                report.initial_balance,
                report.final_balance,
                report.total_trades,
                report.winning_trades,
                report.losing_trades,
                report.max_drawdown,
                report.sharpe_ratio,
            )
        } else {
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

            // Resolve fees from the broker schedule; explicit overrides win.
            let broker_str = request
                .parameters
                .get("broker_type")
                .and_then(Value::as_str)
                .or_else(|| {
                    request
                        .parameters
                        .get("bot")
                        .and_then(|bot| bot.get("broker"))
                        .and_then(Value::as_str)
                })
                .unwrap_or("binance_spot");
            let broker_type_resolved =
                parse_broker_type(broker_str).unwrap_or(BrokerType::BinanceSpot);
            let contract_type = parse_contract_type(
                request
                    .parameters
                    .get("contract_type")
                    .and_then(Value::as_str),
            );
            let chain_hint = request
                .parameters
                .get("chain")
                .and_then(Value::as_str);
            let mut schedule = baseline_schedule(broker_type_resolved, contract_type);
            // Apply per-chain gas override for on-chain brokers.
            if matches!(
                broker_type_resolved,
                BrokerType::PancakeSwap
                    | BrokerType::SushiSwap
                    | BrokerType::OnChain
                    | BrokerType::GmxV2
            ) {
                schedule.gas_cost_quote = resolve_gas_cost_quote(broker_type_resolved, chain_hint);
            }

            let fee_override = request
                .parameters
                .get("broker_fee_bps")
                .and_then(Value::as_f64)
                .or_else(|| request.parameters.get("fee_bps").and_then(Value::as_f64));
            let slippage_override = request
                .parameters
                .get("slippage_bps")
                .and_then(Value::as_f64);
            let gas_override = request
                .parameters
                .get("gas_cost_quote")
                .and_then(Value::as_f64);
            let funding_override = request
                .parameters
                .get("funding_bps_per_day")
                .and_then(Value::as_f64);

            let costs = ExecutionCosts::resolve(
                schedule,
                fee_override,
                slippage_override,
                gas_override,
                funding_override,
            );

            let (final_balance, total_trades, winning_trades, losing_trades, max_drawdown, sharpe_ratio) =
                run_ma_crossover_backtest(
                    &filtered,
                    request.initial_balance,
                    short_window,
                    long_window,
                    costs,
                )
                .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
            (
                request.initial_balance,
                final_balance,
                total_trades,
                winning_trades,
                losing_trades,
                max_drawdown,
                sharpe_ratio,
            )
        };

    let profit_loss = final_balance - effective_initial_balance;
    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64
    } else {
        0.0
    };

    let backtest_id = Uuid::new_v4();
    let created_at = Utc::now().timestamp_millis();
    let parameters_text =
        serde_json::to_string(&request.parameters).map_err(|_| StatusCode::BAD_REQUEST)?;

    let insert = InsertBacktestParams {
        user_id,
        bot_id: request.bot_id,
        backtest_id,
        backtest_name: request.backtest_name.as_str(),
        start_date: start_ts,
        end_date: end_ts,
        initial_balance: dec_to_cql(effective_initial_balance)?,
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

    Ok(Json(build_backtest_response(
        backtest_id,
        request.bot_id,
        request.backtest_name,
        request.start_date,
        request.end_date,
        effective_initial_balance,
        final_balance,
        total_trades,
        winning_trades,
        losing_trades,
        win_rate,
        profit_loss,
        max_drawdown,
        sharpe_ratio,
        request.parameters,
        datetime_from_ms(created_at),
    ))
    .into_response())
}

fn runner_config_from_parameters(
    parameters: &Value,
    default_symbol: &str,
    default_timeframe: &str,
) -> Option<HistoricalRunnerConfig> {
    if parameters.get("bot").is_none() {
        return None;
    }

    let mut value = parameters.clone();
    let object = value.as_object_mut()?;
    object
        .entry("symbol".to_string())
        .or_insert_with(|| Value::String(default_symbol.to_string()));
    object
        .entry("timeframe".to_string())
        .or_insert_with(|| Value::String(default_timeframe.to_string()));

    serde_json::from_value(value).ok()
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

    let row = rows
        .into_iter()
        .find(|r| r.backtest_id == id)
        .ok_or(StatusCode::NOT_FOUND)?;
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
    crate::brokers::parse_broker_type(value)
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

    Ok(build_backtest_response(
        row.backtest_id,
        row.bot_id,
        row.backtest_name,
        datetime_from_ms(row.start_date).to_rfc3339(),
        datetime_from_ms(row.end_date).to_rfc3339(),
        cql_to_f64(row.initial_balance)?,
        cql_to_f64(row.final_balance)?,
        row.total_trades.max(0) as u32,
        row.winning_trades.max(0) as u32,
        row.losing_trades.max(0) as u32,
        cql_to_f64(row.win_rate)?,
        cql_to_f64(row.profit_loss)?,
        cql_to_f64(row.max_drawdown)?,
        row.sharpe_ratio.map(cql_to_f64).transpose()?,
        parameters,
        datetime_from_ms(row.created_at),
    ))
}

#[allow(clippy::too_many_arguments)]
fn build_backtest_response(
    id: Uuid,
    bot_id: Uuid,
    backtest_name: String,
    start_date: String,
    end_date: String,
    initial_balance: f64,
    final_balance: f64,
    total_trades: u32,
    winning_trades: u32,
    losing_trades: u32,
    win_rate: f64,
    profit_loss: f64,
    max_drawdown: f64,
    sharpe_ratio: Option<f64>,
    parameters: Value,
    created_at: DateTime<Utc>,
) -> BacktestResponse {
    let return_pct = if initial_balance > 0.0 {
        ((final_balance / initial_balance) - 1.0) * 100.0
    } else {
        0.0
    };
    let round_trips = total_trades / 2;

    BacktestResponse {
        id,
        bot_id,
        backtest_name,
        start_date,
        end_date,
        initial_balance,
        final_balance,
        total_trades,
        winning_trades,
        losing_trades,
        win_rate,
        profit_loss,
        return_pct,
        round_trips,
        max_drawdown,
        sharpe_ratio,
        summary: summarize_backtest(profit_loss, return_pct, win_rate, max_drawdown),
        parameters,
        created_at,
    }
}

fn summarize_backtest(profit_loss: f64, return_pct: f64, win_rate: f64, max_drawdown: f64) -> String {
    let profit_phrase = if profit_loss >= 0.0 {
        format!("The strategy finished up ${profit_loss:.2}")
    } else {
        format!("The strategy finished down ${:.2}", profit_loss.abs())
    };
    format!(
        "{profit_phrase} ({return_pct:.2}%). Win rate was {:.2}% and worst drawdown reached {:.2}%.",
        win_rate * 100.0,
        max_drawdown * 100.0
    )
}

fn run_ma_crossover_backtest(
    klines: &[Kline],
    initial_balance: f64,
    short_window: usize,
    long_window: usize,
    costs: ExecutionCosts,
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

    let funding_per_step = if costs.funding_bps_per_day > 0.0 {
        let daily = (costs.funding_bps_per_day / 10_000.0).clamp(0.0, 0.99);
        1.0 - daily
    } else {
        1.0
    };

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
            let net_cash = costs.apply_to_notional(cash);
            units = if price > 0.0 { net_cash / price } else { 0.0 };
            entry_value = cash;
            cash = 0.0;
            in_position = true;
            total_trades = total_trades.saturating_add(1);
        } else if short_avg < long_avg && in_position {
            cash = costs.apply_to_notional(units * price);
            units = 0.0;
            in_position = false;
            total_trades = total_trades.saturating_add(1);

            if cash >= entry_value {
                winning_trades = winning_trades.saturating_add(1);
            } else {
                losing_trades = losing_trades.saturating_add(1);
            }
        }

        if in_position && funding_per_step < 1.0 {
            units *= funding_per_step;
        }

        let value = if in_position { units * price } else { cash };
        peak = peak.max(value);
        let drawdown = if peak > 0.0 {
            (peak - value) / peak
        } else {
            0.0
        };
        max_drawdown = max_drawdown.max(drawdown);
        portfolio_values.push(value);
    }

    let final_balance = if in_position {
        let last_price = *closes.last()?;
        costs.apply_to_notional(units * last_price)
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

#[cfg(test)]
fn calculate_performance_fee_from_backtest_profit(profit_loss: f64, fee_bps: i32) -> f64 {
    if profit_loss > 0.0 && fee_bps > 0 {
        profit_loss * (fee_bps as f64 / 10_000.0)
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::prelude::FromPrimitive;

    fn make_historical_like_klines() -> Vec<Kline> {
        // Synthetic cyclical market: repeated pullback -> rally -> cool-off
        // to generate multiple MA entries/exits while remaining broadly bullish.
        let mut out = Vec::new();
        let mut open_time = 1_700_000_000_000_i64;
        for cycle in 0..6 {
            let anchor = 100.0 + (cycle as f64 * 12.0);

            // Pullback: ~16%
            for j in 0..20 {
                let price = anchor * (1.0 - 0.008 * j as f64);
                let close = Decimal::from_f64(price.max(1.0)).unwrap();
                out.push(Kline {
                    open_time,
                    open: close,
                    high: close,
                    low: close,
                    close,
                    volume: Decimal::ONE,
                    close_time: open_time + 60_000,
                });
                open_time += 60_000;
            }

            // Rally: from 84% of anchor to ~124% of anchor
            for j in 0..40 {
                let price = anchor * 0.84 * (1.0 + 0.012 * j as f64);
                let close = Decimal::from_f64(price.max(1.0)).unwrap();
                out.push(Kline {
                    open_time,
                    open: close,
                    high: close,
                    low: close,
                    close,
                    volume: Decimal::ONE,
                    close_time: open_time + 60_000,
                });
                open_time += 60_000;
            }

            // Cool-off: ~9.5%
            for j in 0..20 {
                let price = anchor * 1.2432 * (1.0 - 0.004 * j as f64);
                let close = Decimal::from_f64(price.max(1.0)).unwrap();
                out.push(Kline {
                    open_time,
                    open: close,
                    high: close,
                    low: close,
                    close,
                    volume: Decimal::ONE,
                    close_time: open_time + 60_000,
                });
                open_time += 60_000;
            }
        }
        out
    }

    #[test]
    fn performance_fee_from_backtest_profit_matches_tiered_schedule() {
        let klines = make_historical_like_klines();
        let initial_balance = 10_000.0;
        let broker_fee_bps = 6.0;
        let slippage_bps = 10.0;
        let (
            final_balance,
            total_trades,
            winning_trades,
            losing_trades,
            max_drawdown,
            sharpe_ratio,
        ) = run_ma_crossover_backtest(
            &klines,
            initial_balance,
            12,
            36,
            ExecutionCosts::from_bps(broker_fee_bps, slippage_bps),
        )
        .expect("backtest should produce a result");
        let profit_loss = final_balance - initial_balance;
        let profitability_pct = (profit_loss / initial_balance) * 100.0;
        assert!(profit_loss > 0.0, "fixture should produce positive profit");
        assert!(
            total_trades >= 6,
            "fixture should produce multiple trade events, got {}",
            total_trades
        );
        let round_trips = total_trades / 2;

        println!("========== Backtest Profitability Audit ==========");
        println!("initial_balance: {:.8}", initial_balance);
        println!("final_balance:   {:.8}", final_balance);
        println!(
            "profitability:   {:.6}% (broker_fee_bps={} slippage_bps={})",
            profitability_pct, broker_fee_bps, slippage_bps
        );
        println!(
            "profit_formula:  final_balance ({:.8}) - initial_balance ({:.8}) = {:.8}",
            final_balance, initial_balance, profit_loss
        );
        println!(
            "trade_stats: events={} (~{} round-trips), winning={}, losing={}, max_drawdown={:.6}, sharpe_ratio={:?}",
            total_trades, round_trips, winning_trades, losing_trades, max_drawdown, sharpe_ratio
        );
        println!("==========================================");

        // One case per tier on the inverted ladder (Starter -> Fund).
        let cases = [
            (1990, 0.199), // Starter
            (1690, 0.169), // Basic
            (1390, 0.139), // Pro
            (990, 0.099),  // Advanced
            (590, 0.059),  // VIP
            (290, 0.029),  // Fund
        ];

        for (bps, rate) in cases {
            let charged = calculate_performance_fee_from_backtest_profit(profit_loss, bps);
            let expected = profit_loss * rate;
            let net_after_fee = final_balance - charged;
            let charged_pct_of_profit = if profit_loss > 0.0 {
                (charged / profit_loss) * 100.0
            } else {
                0.0
            };
            println!(
                "tier_bps={} charged_pct={:.4}% expected_pct={:.4}% charged={:.8} net_after_fee={:.8}",
                bps,
                charged_pct_of_profit,
                rate * 100.0,
                charged,
                net_after_fee
            );
            assert!(
                (charged - expected).abs() < 1e-8,
                "bps={} charged={} expected={}",
                bps,
                charged,
                expected
            );
        }
    }

    #[test]
    fn performance_fee_from_backtest_profit_is_zero_for_losses() {
        assert_eq!(
            calculate_performance_fee_from_backtest_profit(-50.0, 1590),
            0.0
        );
        assert_eq!(calculate_performance_fee_from_backtest_profit(50.0, 0), 0.0);
    }
}
