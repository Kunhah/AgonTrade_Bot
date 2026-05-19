use axum::{
    Json as JsonBody,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::{Decimal, prelude::FromPrimitive, prelude::ToPrimitive};
use scylla::{DeserializeRow, statement::Consistency, value::{CqlDecimal, CqlTimestamp}};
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

/// Build an error response with a JSON body so the frontend / browser can show
/// the user *why* the request failed instead of a bare status code.
fn err_response(status: StatusCode, message: &str) -> Response {
    (
        status,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

fn truncate_for_user(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max).collect();
        out.push_str("…");
        out
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateBacktestRequest {
    /// When omitted, the backtest runs in PREVIEW mode: ownership check and
    /// database persistence are skipped, and the computed results are returned
    /// inline. Lets users try a strategy from the create-bot form before saving.
    #[serde(default)]
    pub bot_id: Option<Uuid>,
    pub backtest_name: String,
    pub initial_balance: f64,
    pub start_date: String,
    pub end_date: String,
    pub parameters: Value,
}

#[derive(Debug, Serialize)]
pub struct BacktestResponse {
    /// `None` for preview runs that were not persisted.
    pub id: Option<Uuid>,
    /// `None` when the backtest was run as a preview (no saved bot).
    pub bot_id: Option<Uuid>,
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
    // ── Realism additions: how much the costs added up to + which exits fired
    pub slippage_paid: Option<f64>,
    pub funding_paid: Option<f64>,
    pub stop_loss_hits: Option<u32>,
    pub take_profit_hits: Option<u32>,
    pub liquidations: Option<u32>,
    /// Bars-per-year used to annualize Sharpe (informational).
    pub bars_per_year: Option<f64>,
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

#[derive(Debug, DeserializeRow)]
struct SavedBotConfigRow {
    name: String,
    broker: String,
    symbol: String,
    watchlist: Option<Vec<String>>,
    only_best_signal: Option<bool>,
    is_minimal: bool,
    simulation_mode: bool,
    sensitivity_buy: CqlDecimal,
    sensitivity_sell: CqlDecimal,
    threshold: CqlDecimal,
    quantity: CqlDecimal,
    position_sizing_mode: Option<String>,
    balance_allocation_pct: Option<CqlDecimal>,
    risk_per_trade_pct: Option<CqlDecimal>,
    stop_loss_partial: CqlDecimal,
    stop_loss_lower_half_average: CqlDecimal,
    stop_loss_last: CqlDecimal,
    stop_loss_trailing_start: CqlDecimal,
    stop_loss_trailing_end: CqlDecimal,
    take_profit_partial: CqlDecimal,
    take_profit_lower_half_average: CqlDecimal,
    take_profit_last: CqlDecimal,
    take_profit_trailing_start: CqlDecimal,
    take_profit_trailing_end: CqlDecimal,
    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,
    chikou_span_period: i32,
    ema_exponent: CqlDecimal,
    bollinger_exponent: CqlDecimal,
    macd_exponent: CqlDecimal,
    rsi_exponent: CqlDecimal,
    vwap_exponent: CqlDecimal,
    ichimoku_exponent: CqlDecimal,
    selling_exponent: CqlDecimal,
    timeframe: String,
    leverage: Option<i32>,
    margin_type: Option<String>,
    position_side: Option<String>,
}

#[derive(scylla::SerializeRow)]
struct InsertBacktestParams<'a> {
    user_id: Uuid,
    bot_id: Uuid,
    backtest_id: Uuid,
    backtest_name: &'a str,
    start_date: CqlTimestamp,
    end_date: CqlTimestamp,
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
    created_at: CqlTimestamp,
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
) -> Result<Response, Response> {
    let preview_mode = request.bot_id.is_none();
    tracing::info!(
        sub = %user.id,
        tier = ?user.tier,
        bot_id = ?request.bot_id,
        preview = preview_mode,
        backtest_name = %request.backtest_name,
        start_date = ?request.start_date,
        end_date = ?request.end_date,
        initial_balance = request.initial_balance,
        "create_backtest: handler entered"
    );
    if request.initial_balance <= 0.0 {
        tracing::info!(initial_balance = request.initial_balance, "create_backtest: rejected, initial_balance <= 0");
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "Initial balance must be greater than 0.",
        ));
    }

    let user_id = Uuid::parse_str(&user.id).map_err(|e| {
        tracing::error!(sub = %user.id, error = ?e, "create_backtest: invalid user.id uuid");
        err_response(StatusCode::BAD_REQUEST, "Invalid authentication token.")
    })?;
    // Ownership check is only meaningful when the user is operating on a saved
    // bot. Preview runs (no bot_id) skip it so the create-bot form can dry-run
    // a strategy before the bot exists.
    if let Some(bot_id) = request.bot_id {
        let owner_rows: Vec<BotOwnerRow> = app_state
            .cassandra
            .execute_typed(
                "SELECT user_id FROM trading_bots WHERE id = ?",
                (bot_id,),
                Consistency::One,
            )
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot_id = %bot_id, error = ?e, "create_backtest: bot owner lookup failed");
                err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "Failed to look up the bot in the database: {}",
                        truncate_for_user(&format!("{e:#}"), 400)
                    ),
                )
            })?;
        let owner = owner_rows.into_iter().next().ok_or_else(|| {
            err_response(
                StatusCode::NOT_FOUND,
                "Bot not found. It may have been deleted.",
            )
        })?;
        if owner.user_id != user_id && !internal_admin.0 {
            return Err(err_response(
                StatusCode::FORBIDDEN,
                "You do not have access to this bot.",
            ));
        }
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

    let start_ts = parse_iso_date_to_ms(&request.start_date).ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            "start_date is not a valid ISO date (expected YYYY-MM-DD).",
        )
    })?;
    let end_ts = parse_iso_date_to_ms(&request.end_date).ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            "end_date is not a valid ISO date (expected YYYY-MM-DD).",
        )
    })?;
    if end_ts <= start_ts {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "end_date must be after start_date.",
        ));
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
    let mut full_runner_config = runner_config_from_parameters(
        &request.parameters,
        symbol,
        interval,
        request.initial_balance,
    );
    // If the request didn't ship a usable bot config inline but did supply a
    // bot_id, hydrate the runner config from the saved bot. This is what the
    // dashboard's per-bot Backtest / Monte Carlo buttons rely on.
    if full_runner_config.is_none() {
        if let Some(bot_id) = request.bot_id {
            full_runner_config = Some(
                runner_config_from_saved_bot(
                    &app_state.cassandra,
                    bot_id,
                    request.initial_balance,
                )
                .await?,
            );
        }
    }

    let filtered: Vec<Kline> = if let Some(config) = full_runner_config.as_ref() {
        // Try the local CSV cache first (fast, deterministic). If it isn't
        // populated — common in production where /app/past_data is empty —
        // fall back to fetching from the broker's public klines API using the
        // runner config's broker / symbol / timeframe. This keeps backtests
        // working out of the box without requiring a CSV pre-load step.
        let csv_attempt = load_klines_from_runner_config(config);
        let mut used_broker_fallback = false;
        let mut klines = match csv_attempt {
            Ok(klines) => klines,
            Err(csv_err) => {
                tracing::info!(
                    user = %user_id,
                    bot_id = ?request.bot_id,
                    symbol = %config.symbol,
                    timeframe = %config.timeframe,
                    csv_error = %csv_err,
                    "create_backtest: CSV cache miss, falling back to broker.get_klines"
                );
                used_broker_fallback = true;
                let broker_type = parse_broker_type(&config.bot.broker)
                    .unwrap_or(BrokerType::BinanceSpot);
                let broker = BrokerFactory::create_broker(BrokerConfig {
                    broker_type,
                    api_key: "public_data".to_string(),
                    secret_key: "public_data".to_string(),
                    passphrase: Some("public_data".to_string()),
                    is_testnet: false,
                    gmx_chain_id: None,
                    onchain: None,
                })
                .map_err(|e| {
                    tracing::error!(user = %user_id, broker_type = ?broker_type, error = ?e, "create_backtest: BrokerFactory::create_broker failed (CSV fallback path)");
                    err_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!(
                            "Failed to initialize broker for historical data: {}",
                            truncate_for_user(&format!("{e:#}"), 300)
                        ),
                    )
                })?;
                let limit = config.max_candles.map(|v| v.min(1000) as u32).unwrap_or(1000);
                broker
                    .get_klines(&config.symbol, &config.timeframe, Some(limit))
                    .await
                    .map_err(|e| {
                        tracing::error!(user = %user_id, symbol = %config.symbol, timeframe = %config.timeframe, error = ?e, "create_backtest: broker.get_klines fallback failed (502)");
                        err_response(
                            StatusCode::BAD_GATEWAY,
                            &format!(
                                "No CSV cache and broker fetch failed for {}/{}: {}",
                                config.symbol,
                                config.timeframe,
                                truncate_for_user(&format!("{e:#}"), 300)
                            ),
                        )
                    })?
            }
        };
        if let Some(limit) = config.max_candles {
            if klines.len() > limit {
                let split_at = klines.len() - limit;
                klines = klines.split_off(split_at);
            }
        }
        // Use whatever klines we got (CSV cache or broker fallback), without
        // re-filtering by the user's start/end dates. The previous behaviour
        // silently dropped every candle when the user-picked window didn't
        // overlap the available data — common for brokers that always return
        // "most recent N" and for stale CSV caches with old timestamps. The
        // request's start/end are still persisted on the result row for
        // bookkeeping; they just no longer gate the dataset.
        let _ = used_broker_fallback;
        tracing::info!(
            user = %user_id,
            bot_id = ?request.bot_id,
            klines = klines.len(),
            "create_backtest: using full available kline range (date filter disabled)"
        );
        klines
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
        .ok_or_else(|| {
            err_response(
                StatusCode::BAD_REQUEST,
                "Unsupported broker_type. Set parameters.broker_type or parameters.bot.broker to a supported broker.",
            )
        })?;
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
        .map_err(|e| {
            tracing::error!(user = %user_id, broker_type = ?broker_type, error = ?e, "create_backtest: BrokerFactory::create_broker failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!(
                    "Failed to initialize broker for historical data: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;

        let klines = broker
            .get_klines(symbol, interval, Some(limit))
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, symbol = %symbol, interval = %interval, limit = limit, error = ?e, "create_backtest: broker.get_klines failed (502)");
                err_response(
                    StatusCode::BAD_GATEWAY,
                    &format!(
                        "Failed to fetch historical klines from {}: {}",
                        symbol,
                        truncate_for_user(&format!("{e:#}"), 300)
                    ),
                )
            })?;

        // No runner config = no CSV cache to compare against; the klines we
        // just got are the broker's most-recent N. Skip the date filter for
        // the same reason as the runner-config path above.
        klines
    };

    if filtered.len() < 30 {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            &format!(
                "Not enough historical klines in the selected window ({} found, at least 30 required). Widen the date range or check the symbol/timeframe.",
                filtered.len()
            ),
        ));
    }

    let mut backtest_extras = BacktestExtras::default();
    let (effective_initial_balance, final_balance, total_trades, winning_trades, losing_trades, max_drawdown, sharpe_ratio) =
        if let Some(config) = full_runner_config {
            let bot = build_trading_bot(&config).map_err(|e| {
                tracing::warn!(user = %user_id, bot_id = ?request.bot_id, error = ?e, "create_backtest: build_trading_bot failed (400)");
                err_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Could not build trading bot from configuration: {}",
                        truncate_for_user(&format!("{e:#}"), 300)
                    ),
                )
            })?;
            let costs = resolve_costs_from_config(&config);
            let report = run_strategy_backtest_on_klines(
                &config.symbol,
                &config.timeframe,
                &filtered,
                &bot,
                config.backtest.initial_balance,
                costs,
            )
            .map_err(|e| {
                tracing::warn!(user = %user_id, bot_id = ?request.bot_id, symbol = %config.symbol, timeframe = %config.timeframe, klines = filtered.len(), error = ?e, "create_backtest: run_strategy_backtest_on_klines failed (400)");
                err_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Backtest run failed: {}",
                        truncate_for_user(&format!("{e:#}"), 300)
                    ),
                )
            })?;
            backtest_extras = BacktestExtras {
                slippage_paid: Some(report.slippage_paid),
                funding_paid: Some(report.funding_paid),
                stop_loss_hits: Some(report.stop_loss_hits),
                take_profit_hits: Some(report.take_profit_hits),
                liquidations: Some(report.liquidations),
                bars_per_year: Some(report.bars_per_year),
            };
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
            // Hard error rather than silently running a generic MA crossover.
            // The previous fallback was misleading: clients sending a payload
            // that wasn't a runner config got a backtest result that ignored
            // their strategy entirely. Better to fail loudly so they know.
            return Err(err_response(
                StatusCode::BAD_REQUEST,
                "Backtest requires a bot configuration. Send the request payload either as a runner-config envelope ({\"symbol\":\"…\",\"timeframe\":\"…\",\"bot\":{…}}) or as a flat bot-creation payload that includes at least `broker` and `symbol`. The dashboard / create-bot form do this automatically; direct API callers must include the bot fields.",
            ));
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
        serde_json::to_string(&request.parameters).map_err(|e| {
            tracing::error!(user = %user_id, bot_id = ?request.bot_id, error = ?e, "create_backtest: serialize parameters failed (400)");
            err_response(
                StatusCode::BAD_REQUEST,
                &format!(
                    "Could not serialize backtest parameters: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;

    if let Some(bot_id) = request.bot_id {
        let insert = InsertBacktestParams {
            user_id,
            bot_id,
            backtest_id,
            backtest_name: request.backtest_name.as_str(),
            start_date: CqlTimestamp(start_ts),
            end_date: CqlTimestamp(end_ts),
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
            created_at: CqlTimestamp(created_at),
        };

        app_state
            .cassandra
            .execute_void(
                "INSERT INTO backtest_results (user_id, bot_id, backtest_id, backtest_name, start_date, end_date, initial_balance, final_balance, total_trades, winning_trades, losing_trades, win_rate, profit_loss, max_drawdown, sharpe_ratio, parameters, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                insert,
                Consistency::One,
            )
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot_id = %bot_id, backtest_id = %backtest_id, error = ?e, "create_backtest: backtest_results INSERT failed");
                err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "Failed to save backtest results to the database: {}",
                        truncate_for_user(&format!("{e:#}"), 400)
                    ),
                )
            })?;
    }

    tracing::info!(
        user = %user_id,
        bot_id = ?request.bot_id,
        backtest_id = %backtest_id,
        preview = preview_mode,
        total_trades = total_trades,
        "create_backtest: success"
    );

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        if preview_mode { "backtest_previewed" } else { "backtest_created" },
    )
    .await;

    Ok(Json(build_backtest_response(
        if preview_mode { None } else { Some(backtest_id) },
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
        backtest_extras,
    ))
    .into_response())
}

fn runner_config_from_parameters(
    parameters: &Value,
    default_symbol: &str,
    default_timeframe: &str,
    request_initial_balance: f64,
) -> Option<HistoricalRunnerConfig> {
    let initial_for_form_path = parameters
        .get("backtest")
        .and_then(|b| b.get("initial_balance"))
        .and_then(|v| v.as_f64())
        .unwrap_or(request_initial_balance);

    // Priority 1 (most common, most permissive): the create-bot form's wrapped
    // envelope — `{ symbol, timeframe, bot: <flat bot-creation payload>, ... }`.
    // Build the runner config FIELD-BY-FIELD with safe extractors so we don't
    // depend on serde's strict matching. This avoids the long history of
    // "deserialize failed silently" bugs on this path.
    if let Some(bot_obj) = parameters
        .get("bot")
        .and_then(|v| v.as_object())
    {
        if bot_obj.contains_key("broker") {
            let symbol = parameters
                .get("symbol")
                .and_then(|v| v.as_str())
                .or_else(|| bot_obj.get("symbol").and_then(|v| v.as_str()))
                .unwrap_or(default_symbol)
                .to_string();
            let timeframe = parameters
                .get("timeframe")
                .and_then(|v| v.as_str())
                .or_else(|| bot_obj.get("timeframe").and_then(|v| v.as_str()))
                .unwrap_or(default_timeframe)
                .to_string();
            return Some(build_runner_config_from_bot_object(
                bot_obj,
                symbol,
                timeframe,
                initial_for_form_path,
            ));
        }
    }

    // Priority 2: top-level FLAT bot-creation payload (no wrapping). Used by
    // direct API callers that POST the same shape they'd POST to `/api/bots`.
    if let Some(top) = parameters.as_object() {
        if top.contains_key("broker") {
            let symbol = top
                .get("symbol")
                .and_then(|v| v.as_str())
                .unwrap_or(default_symbol)
                .to_string();
            let timeframe = top
                .get("timeframe")
                .and_then(|v| v.as_str())
                .unwrap_or(default_timeframe)
                .to_string();
            return Some(build_runner_config_from_bot_object(
                top,
                symbol,
                timeframe,
                request_initial_balance,
            ));
        }
    }

    // Priority 3: a hand-written runner-config envelope from the dashboard's
    // advanced JSON editor (e.g. with explicit `csv`, `data_dir`, `monte_carlo`
    // overrides). Try strict serde deserialization for that case.
    if parameters.get("bot").is_some() {
        let mut value = parameters.clone();
        let object = value.as_object_mut()?;
        object
            .entry("symbol".to_string())
            .or_insert_with(|| Value::String(default_symbol.to_string()));
        object
            .entry("timeframe".to_string())
            .or_insert_with(|| Value::String(default_timeframe.to_string()));
        if let Some(bot_obj) = object.get_mut("bot").and_then(|v| v.as_object_mut()) {
            bot_obj.retain(|_, v| !v.is_null());
        }
        match serde_json::from_value::<HistoricalRunnerConfig>(value.clone()) {
            Ok(cfg) => return Some(cfg),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "runner_config_from_parameters: strict envelope deserialize failed; gave up"
                );
            }
        }
    }

    None
}

/// Field-by-field builder. Tolerant of any input shape; missing or wrongly
/// typed fields get sensible defaults from `HistoricalBotConfig::default()`.
/// Used for both the create-bot form's wrapped payload and direct-API flat
/// payloads. Replaces the earlier serde round-trip that silently failed on
/// e.g. `indicator_config: null` or unknown enum variants.
pub fn build_runner_config_from_bot_object_pub(
    bot: &serde_json::Map<String, Value>,
    symbol: String,
    timeframe: String,
    initial_balance: f64,
) -> HistoricalRunnerConfig {
    build_runner_config_from_bot_object(bot, symbol, timeframe, initial_balance)
}

/// Hydrate a runner config from a saved trading bot. Used by `/api/backtests`
/// and `/api/monte-carlo` when the request supplies a `bot_id` but no inline
/// `parameters.bot` payload — the dashboard's per-bot Backtest / Monte Carlo
/// buttons rely on this so the user doesn't need to ferry the entire bot
/// config across the wire.
pub async fn runner_config_from_saved_bot(
    cassandra: &crate::database::cassandra::CassandraClient,
    bot_id: Uuid,
    initial_balance: f64,
) -> Result<HistoricalRunnerConfig, Response> {
    let query = "SELECT name, broker, symbol, watchlist, only_best_signal, is_minimal, simulation_mode, \
        sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, \
        balance_allocation_pct, risk_per_trade_pct, \
        stop_loss_partial, stop_loss_lower_half_average, stop_loss_last, \
        stop_loss_trailing_start, stop_loss_trailing_end, \
        take_profit_partial, take_profit_lower_half_average, take_profit_last, \
        take_profit_trailing_start, take_profit_trailing_end, \
        ema_short_period, ema_long_period, bollinger_period, signal_period, \
        tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period, \
        ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent, \
        vwap_exponent, ichimoku_exponent, selling_exponent, \
        timeframe, leverage, margin_type, position_side \
        FROM trading_bots WHERE id = ?";
    let rows: Vec<SavedBotConfigRow> = cassandra
        .execute_typed(query, (bot_id,), Consistency::One)
        .await
        .map_err(|e| {
            tracing::error!(bot_id = %bot_id, error = ?e, "runner_config_from_saved_bot: bot lookup failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!(
                    "Failed to look up bot {}: {}",
                    bot_id,
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;
    let row = rows.into_iter().next().ok_or_else(|| {
        err_response(
            StatusCode::NOT_FOUND,
            "Bot not found. It may have been deleted.",
        )
    })?;
    let dec_to_f = |d: CqlDecimal| -> f64 {
        from_cassandra_decimal(d)
            .ok()
            .and_then(|v| v.to_f64())
            .unwrap_or(0.0)
    };
    let opt_dec_to_f = |d: Option<CqlDecimal>| d.map(dec_to_f);
    let mut bot_obj = serde_json::Map::new();
    let symbol = row.symbol.clone();
    let timeframe = row.timeframe.clone();
    bot_obj.insert("name".to_string(), Value::String(row.name));
    bot_obj.insert("broker".to_string(), Value::String(row.broker));
    bot_obj.insert("symbol".to_string(), Value::String(symbol.clone()));
    bot_obj.insert("timeframe".to_string(), Value::String(timeframe.clone()));
    if let Some(watchlist) = row.watchlist {
        bot_obj.insert(
            "watchlist".to_string(),
            Value::Array(watchlist.into_iter().map(Value::String).collect()),
        );
    }
    bot_obj.insert(
        "only_best_signal".to_string(),
        Value::Bool(row.only_best_signal.unwrap_or(false)),
    );
    bot_obj.insert("is_minimal".to_string(), Value::Bool(row.is_minimal));
    bot_obj.insert(
        "simulation_mode".to_string(),
        Value::Bool(row.simulation_mode),
    );
    let put_f = |obj: &mut serde_json::Map<String, Value>, k: &str, v: f64| {
        if let Some(n) = serde_json::Number::from_f64(v) {
            obj.insert(k.to_string(), Value::Number(n));
        }
    };
    put_f(&mut bot_obj, "sensitivity_buy", dec_to_f(row.sensitivity_buy));
    put_f(&mut bot_obj, "sensitivity_sell", dec_to_f(row.sensitivity_sell));
    put_f(&mut bot_obj, "threshold", dec_to_f(row.threshold));
    put_f(&mut bot_obj, "quantity", dec_to_f(row.quantity));
    bot_obj.insert(
        "position_sizing_mode".to_string(),
        Value::String(
            row.position_sizing_mode
                .unwrap_or_else(|| "fixed_quantity".to_string()),
        ),
    );
    if let Some(v) = opt_dec_to_f(row.balance_allocation_pct) {
        put_f(&mut bot_obj, "balance_allocation_pct", v);
    }
    if let Some(v) = opt_dec_to_f(row.risk_per_trade_pct) {
        put_f(&mut bot_obj, "risk_per_trade_pct", v);
    }
    put_f(&mut bot_obj, "stop_loss_partial", dec_to_f(row.stop_loss_partial));
    put_f(&mut bot_obj, "stop_loss_lower_half_average", dec_to_f(row.stop_loss_lower_half_average));
    put_f(&mut bot_obj, "stop_loss_last", dec_to_f(row.stop_loss_last));
    put_f(&mut bot_obj, "stop_loss_trailing_start", dec_to_f(row.stop_loss_trailing_start));
    put_f(&mut bot_obj, "stop_loss_trailing_end", dec_to_f(row.stop_loss_trailing_end));
    put_f(&mut bot_obj, "take_profit_partial", dec_to_f(row.take_profit_partial));
    put_f(&mut bot_obj, "take_profit_lower_half_average", dec_to_f(row.take_profit_lower_half_average));
    put_f(&mut bot_obj, "take_profit_last", dec_to_f(row.take_profit_last));
    put_f(&mut bot_obj, "take_profit_trailing_start", dec_to_f(row.take_profit_trailing_start));
    put_f(&mut bot_obj, "take_profit_trailing_end", dec_to_f(row.take_profit_trailing_end));
    bot_obj.insert("ema_short_period".to_string(), Value::Number(row.ema_short_period.into()));
    bot_obj.insert("ema_long_period".to_string(), Value::Number(row.ema_long_period.into()));
    bot_obj.insert("bollinger_period".to_string(), Value::Number(row.bollinger_period.into()));
    bot_obj.insert("signal_period".to_string(), Value::Number(row.signal_period.into()));
    bot_obj.insert("tenkan_period".to_string(), Value::Number(row.tenkan_period.into()));
    bot_obj.insert("kijun_period".to_string(), Value::Number(row.kijun_period.into()));
    bot_obj.insert("senkou_span_b_period".to_string(), Value::Number(row.senkou_span_b_period.into()));
    bot_obj.insert("chikou_span_period".to_string(), Value::Number(row.chikou_span_period.into()));
    put_f(&mut bot_obj, "ema_exponent", dec_to_f(row.ema_exponent));
    put_f(&mut bot_obj, "bollinger_exponent", dec_to_f(row.bollinger_exponent));
    put_f(&mut bot_obj, "macd_exponent", dec_to_f(row.macd_exponent));
    put_f(&mut bot_obj, "rsi_exponent", dec_to_f(row.rsi_exponent));
    put_f(&mut bot_obj, "vwap_exponent", dec_to_f(row.vwap_exponent));
    put_f(&mut bot_obj, "ichimoku_exponent", dec_to_f(row.ichimoku_exponent));
    put_f(&mut bot_obj, "selling_exponent", dec_to_f(row.selling_exponent));
    if let Some(v) = row.leverage {
        bot_obj.insert("leverage".to_string(), Value::Number(v.into()));
    }
    if let Some(v) = row.margin_type {
        bot_obj.insert("margin_type".to_string(), Value::String(v));
    }
    if let Some(v) = row.position_side {
        bot_obj.insert("position_side".to_string(), Value::String(v));
    }
    Ok(build_runner_config_from_bot_object(
        &bot_obj,
        symbol,
        timeframe,
        initial_balance,
    ))
}

fn build_runner_config_from_bot_object(
    bot: &serde_json::Map<String, Value>,
    symbol: String,
    timeframe: String,
    initial_balance: f64,
) -> HistoricalRunnerConfig {
    let defaults = crate::research::HistoricalBotConfig::default();
    let mc_defaults = crate::research::MonteCarloRunSettings::default();
    let f64_or = |key: &str, default: f64| {
        bot.get(key).and_then(|v| v.as_f64()).unwrap_or(default)
    };
    let opt_f64 = |key: &str| bot.get(key).and_then(|v| v.as_f64());
    let i32_or = |key: &str, default: i32| {
        bot.get(key)
            .and_then(|v| v.as_i64())
            .map(|n| n as i32)
            .unwrap_or(default)
    };
    let opt_i32 = |key: &str| {
        bot.get(key)
            .and_then(|v| v.as_i64())
            .map(|n| n as i32)
    };
    let str_or = |key: &str, default: &str| {
        bot.get(key)
            .and_then(|v| v.as_str())
            .unwrap_or(default)
            .to_string()
    };
    let opt_str = |key: &str| {
        bot.get(key)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let bool_or = |key: &str, default: bool| {
        bot.get(key).and_then(|v| v.as_bool()).unwrap_or(default)
    };
    let watchlist = bot
        .get("watchlist")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| vec![symbol.clone()]);

    let bot_cfg = crate::research::HistoricalBotConfig {
        name: str_or("name", &defaults.name),
        broker: str_or("broker", &defaults.broker),
        watchlist,
        only_best_signal: bool_or("only_best_signal", defaults.only_best_signal),
        is_minimal: bool_or("is_minimal", defaults.is_minimal),
        simulation_mode: bool_or("simulation_mode", defaults.simulation_mode),
        sensitivity_buy: f64_or("sensitivity_buy", defaults.sensitivity_buy),
        sensitivity_sell: f64_or("sensitivity_sell", defaults.sensitivity_sell),
        threshold: f64_or("threshold", defaults.threshold),
        quantity: f64_or("quantity", defaults.quantity),
        position_sizing_mode: str_or("position_sizing_mode", &defaults.position_sizing_mode),
        balance_allocation_pct: opt_f64("balance_allocation_pct"),
        risk_per_trade_pct: opt_f64("risk_per_trade_pct"),
        stop_loss_partial: f64_or("stop_loss_partial", defaults.stop_loss_partial),
        stop_loss_lower_half_average: f64_or("stop_loss_lower_half_average", defaults.stop_loss_lower_half_average),
        stop_loss_last: f64_or("stop_loss_last", defaults.stop_loss_last),
        stop_loss_trailing_start: f64_or("stop_loss_trailing_start", defaults.stop_loss_trailing_start),
        stop_loss_trailing_end: f64_or("stop_loss_trailing_end", defaults.stop_loss_trailing_end),
        take_profit_partial: f64_or("take_profit_partial", defaults.take_profit_partial),
        take_profit_lower_half_average: f64_or("take_profit_lower_half_average", defaults.take_profit_lower_half_average),
        take_profit_last: f64_or("take_profit_last", defaults.take_profit_last),
        take_profit_trailing_start: f64_or("take_profit_trailing_start", defaults.take_profit_trailing_start),
        take_profit_trailing_end: f64_or("take_profit_trailing_end", defaults.take_profit_trailing_end),
        ema_short_period: i32_or("ema_short_period", defaults.ema_short_period),
        ema_long_period: i32_or("ema_long_period", defaults.ema_long_period),
        bollinger_period: i32_or("bollinger_period", defaults.bollinger_period),
        signal_period: i32_or("signal_period", defaults.signal_period),
        tenkan_period: i32_or("tenkan_period", defaults.tenkan_period),
        kijun_period: i32_or("kijun_period", defaults.kijun_period),
        senkou_span_b_period: i32_or("senkou_span_b_period", defaults.senkou_span_b_period),
        chikou_span_period: i32_or("chikou_span_period", defaults.chikou_span_period),
        ema_exponent: f64_or("ema_exponent", defaults.ema_exponent),
        bollinger_exponent: f64_or("bollinger_exponent", defaults.bollinger_exponent),
        macd_exponent: f64_or("macd_exponent", defaults.macd_exponent),
        rsi_exponent: f64_or("rsi_exponent", defaults.rsi_exponent),
        vwap_exponent: f64_or("vwap_exponent", defaults.vwap_exponent),
        ichimoku_exponent: f64_or("ichimoku_exponent", defaults.ichimoku_exponent),
        selling_exponent: f64_or("selling_exponent", defaults.selling_exponent),
        leverage: opt_i32("leverage"),
        margin_type: opt_str("margin_type"),
        position_side: opt_str("position_side"),
        // For now keep the indicator-engine defaults. The form's
        // `indicator_config` is an arbitrary JSON object that doesn't always
        // map cleanly to `HistoricalIndicatorConfig`; honoring it correctly
        // is a separate scoping decision.
        indicator_config: defaults.indicator_config,
    };

    HistoricalRunnerConfig {
        data_dir: HistoricalRunnerConfig::default().data_dir,
        data_path: None,
        data_timeframe: None,
        symbol,
        timeframe,
        max_candles: bot.get("max_candles").and_then(|v| v.as_u64()).map(|n| n as usize),
        csv: crate::research::HistoricalCsvConfig::default(),
        bot: bot_cfg,
        backtest: crate::research::BacktestRunSettings {
            initial_balance,
            ..crate::research::BacktestRunSettings::default()
        },
        monte_carlo: crate::research::MonteCarloRunSettings {
            initial_balance,
            ..mc_defaults
        },
    }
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

fn dec_to_cql(value: f64) -> Result<CqlDecimal, Response> {
    let d = Decimal::from_f64(value).ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            &format!("Numeric value {value} cannot be represented as a decimal."),
        )
    })?;
    to_cassandra_decimal(&d).map_err(|_| {
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("Numeric value {value} is out of range for the database."),
        )
    })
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
        Some(row.backtest_id),
        Some(row.bot_id),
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
        BacktestExtras::default(), // legacy persisted rows don't carry the realism extras
    ))
}

#[allow(clippy::too_many_arguments)]
/// Realism extras populated when we have a full BacktestReport (strategy
/// path). The DB-row → response converter and the MA-crossover fallback path
/// pass `None` so legacy behavior is preserved.
#[derive(Default, Clone, Copy)]
struct BacktestExtras {
    slippage_paid: Option<f64>,
    funding_paid: Option<f64>,
    stop_loss_hits: Option<u32>,
    take_profit_hits: Option<u32>,
    liquidations: Option<u32>,
    bars_per_year: Option<f64>,
}

#[allow(clippy::too_many_arguments)]
fn build_backtest_response(
    id: Option<Uuid>,
    bot_id: Option<Uuid>,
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
    extras: BacktestExtras,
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
        slippage_paid: extras.slippage_paid,
        funding_paid: extras.funding_paid,
        stop_loss_hits: extras.stop_loss_hits,
        take_profit_hits: extras.take_profit_hits,
        liquidations: extras.liquidations,
        bars_per_year: extras.bars_per_year,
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
