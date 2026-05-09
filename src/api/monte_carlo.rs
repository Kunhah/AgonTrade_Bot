use axum::{
    Json as JsonBody,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, Utc};
use rand::{Rng, RngExt};
use rust_decimal::{Decimal, prelude::FromPrimitive, prelude::ToPrimitive};
use scylla::{DeserializeRow, statement::Consistency, value::CqlDecimal};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    api::AppState,
    api::lead_scoring,
    brokers::{
        BrokerFactory, BrokerType, ExecutionCosts, baseline_schedule, factory::BrokerConfig,
        fee_schedules::{parse_contract_type, resolve_gas_cost_quote},
    },
    database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal},
    research::{HistoricalRunnerConfig, infer_days_per_step, load_klines_from_runner_config},
    security::auth::{InternalAdminAccess, UserInfo, UserTier},
};

#[derive(Debug, Deserialize)]
pub struct CreateSimulationRequest {
    pub bot_id: Uuid,
    pub simulation_name: String,
    pub iterations: u32,
    pub initial_balance: f64,
    pub parameters: Value,
}

#[derive(Debug, Serialize)]
pub struct SimulationResponse {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub simulation_name: String,
    pub iterations: u32,
    pub initial_balance: f64,
    pub final_balance_avg: f64,
    pub final_balance_std: f64,
    pub calibrated_mu: Option<f64>,
    pub calibrated_sigma: Option<f64>,
    pub final_balance_min: Option<f64>,
    pub final_balance_p05: Option<f64>,
    pub final_balance_p25: Option<f64>,
    pub final_balance_p50: Option<f64>,
    pub final_balance_p75: Option<f64>,
    pub final_balance_p95: Option<f64>,
    pub final_balance_max: Option<f64>,
    pub max_drawdown: f64,
    pub win_rate: f64,
    pub loss_rate: f64,
    pub sharpe_ratio: Option<f64>,
    pub outcome_histogram: Vec<HistogramBucket>,
    pub summary: String,
    pub parameters: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct HistogramBucket {
    pub start: f64,
    pub end: f64,
    pub count: u32,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
struct MonteCarloAnalysis {
    calibrated_mu: Option<f64>,
    calibrated_sigma: Option<f64>,
    final_balance_min: Option<f64>,
    final_balance_p05: Option<f64>,
    final_balance_p25: Option<f64>,
    final_balance_p50: Option<f64>,
    final_balance_p75: Option<f64>,
    final_balance_p95: Option<f64>,
    final_balance_max: Option<f64>,
    loss_rate: Option<f64>,
    #[serde(default)]
    outcome_histogram: Vec<HistogramBucket>,
    summary: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct MonteCarloRow {
    simulation_id: Uuid,
    bot_id: Uuid,
    simulation_name: String,
    iterations: i32,
    initial_balance: CqlDecimal,
    final_balance_avg: CqlDecimal,
    final_balance_std: CqlDecimal,
    max_drawdown: CqlDecimal,
    win_rate: CqlDecimal,
    sharpe_ratio: Option<CqlDecimal>,
    parameters: Option<String>,
    created_at: i64,
}

#[derive(Debug, DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
}

#[derive(Debug, Clone, Copy)]
struct MonteCarloResearchPolicy {
    max_iterations: u32,
    max_parameter_search_depth: u32,
    allow_walk_forward: bool,
}

fn monte_carlo_research_policy_for_tier(tier: &UserTier) -> MonteCarloResearchPolicy {
    match tier {
        UserTier::Free => MonteCarloResearchPolicy {
            max_iterations: 500,
            max_parameter_search_depth: 8,
            allow_walk_forward: false,
        },
        UserTier::Basic => MonteCarloResearchPolicy {
            max_iterations: 2_000,
            max_parameter_search_depth: 20,
            allow_walk_forward: false,
        },
        UserTier::Pro => MonteCarloResearchPolicy {
            max_iterations: 10_000,
            max_parameter_search_depth: 80,
            allow_walk_forward: true,
        },
        UserTier::Advanced => MonteCarloResearchPolicy {
            max_iterations: 40_000,
            max_parameter_search_depth: 200,
            allow_walk_forward: true,
        },
        UserTier::VIP => MonteCarloResearchPolicy {
            max_iterations: 100_000,
            max_parameter_search_depth: 500,
            allow_walk_forward: true,
        },
        UserTier::Enterprise => MonteCarloResearchPolicy {
            max_iterations: 1_000_000,
            max_parameter_search_depth: 5_000,
            allow_walk_forward: true,
        },
        UserTier::Fund => MonteCarloResearchPolicy {
            max_iterations: 2_000_000,
            max_parameter_search_depth: 10_000,
            allow_walk_forward: true,
        },
    }
}

pub async fn create_simulation(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    JsonBody(request): JsonBody<CreateSimulationRequest>,
) -> Result<Response, StatusCode> {
    if request.initial_balance <= 0.0 || request.iterations == 0 {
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
    let research_policy = monte_carlo_research_policy_for_tier(&user.tier);
    if request.iterations > research_policy.max_iterations {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "research_policy_violation",
                "field": "iterations",
                "tier": format!("{:?}", user.tier).to_lowercase(),
                "requested": request.iterations,
                "allowed": research_policy.max_iterations,
                "message": "Requested Monte Carlo iterations exceed your tier limit."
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

    let full_runner_config = runner_config_from_parameters(&request.parameters);
    let steps = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.horizon_steps.max(2).min(2000))
        .unwrap_or_else(|| {
            request
                .parameters
                .get("horizon_steps")
                .and_then(Value::as_u64)
                .map(|v| v.max(2).min(2000) as usize)
                .unwrap_or(252)
        });

    let mut mu = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.mu)
        .or_else(|| request.parameters.get("mu").and_then(Value::as_f64))
        .unwrap_or(0.0005);
    let mut sigma = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.sigma)
        .or_else(|| request.parameters.get("sigma").and_then(Value::as_f64))
        .unwrap_or(0.02)
        .abs();

    if request
        .parameters
        .get("use_historical_calibration")
        .and_then(Value::as_bool)
        .or_else(|| full_runner_config.as_ref().map(|_| true))
        .unwrap_or(false)
    {
        let symbol = request
            .parameters
            .get("symbol")
            .and_then(Value::as_str)
            .or_else(|| full_runner_config.as_ref().map(|config| config.symbol.as_str()))
            .unwrap_or("BTCUSDT");
        let interval = request
            .parameters
            .get("interval")
            .and_then(Value::as_str)
            .or_else(|| request.parameters.get("timeframe").and_then(Value::as_str))
            .or_else(|| full_runner_config.as_ref().map(|config| config.timeframe.as_str()))
            .unwrap_or("1h");
        let klines = if let Some(config) = full_runner_config.as_ref() {
            let mut klines = load_klines_from_runner_config(config).map_err(|_| StatusCode::BAD_REQUEST)?;
            if let Some(limit) = config.max_candles {
                if klines.len() > limit {
                    let split_at = klines.len() - limit;
                    klines = klines.split_off(split_at);
                }
            }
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
            .ok_or(StatusCode::BAD_REQUEST)?;
            let limit = request
                .parameters
                .get("limit")
                .and_then(Value::as_u64)
                .or_else(|| request.parameters.get("max_candles").and_then(Value::as_u64))
                .or_else(|| {
                    full_runner_config
                        .as_ref()
                        .and_then(|config| config.max_candles.map(|value| value as u64))
                })
                .map(|v| v.min(1000) as u32)
                .unwrap_or(500);

            let broker = BrokerFactory::create_broker(BrokerConfig {
                broker_type,
                api_key: "public_data".to_string(),
                secret_key: "public_data".to_string(),
                passphrase: Some("public_data".to_string()),
                is_testnet: false,
                onchain: None,
                gmx_chain_id: None,
            })
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

            broker
                .get_klines(symbol, interval, Some(limit))
                .await
                .map_err(|_| StatusCode::BAD_GATEWAY)?
        };

        let closes: Vec<f64> = klines
            .iter()
            .map(|k| k.close.to_f64().unwrap_or(0.0))
            .filter(|v| *v > 0.0)
            .collect();

        let returns = compute_returns(&closes);
        if returns.len() >= 10 {
            let (hist_mu, hist_sigma) = mean_std(&returns);
            mu = hist_mu;
            sigma = hist_sigma.abs();
        }
    }

    if sigma <= 0.0 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let effective_initial_balance = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.initial_balance)
        .unwrap_or(request.initial_balance);
    let effective_iterations = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.iterations as u32)
        .unwrap_or(request.iterations);
    let broker_str = full_runner_config
        .as_ref()
        .map(|config| config.bot.broker.as_str())
        .or_else(|| {
            request
                .parameters
                .get("broker_type")
                .and_then(Value::as_str)
        })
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
    if matches!(
        broker_type_resolved,
        BrokerType::PancakeSwap
            | BrokerType::SushiSwap
            | BrokerType::OnChain
            | BrokerType::GmxV2
    ) {
        schedule.gas_cost_quote = resolve_gas_cost_quote(broker_type_resolved, chain_hint);
    }

    let fee_override = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.broker_fee_bps)
        .or_else(|| {
            request
                .parameters
                .get("broker_fee_bps")
                .and_then(Value::as_f64)
                .or_else(|| request.parameters.get("fee_bps").and_then(Value::as_f64))
        });
    let slippage_override = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.slippage_bps)
        .or_else(|| request.parameters.get("slippage_bps").and_then(Value::as_f64));
    let gas_override = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.gas_cost_quote)
        .or_else(|| {
            request
                .parameters
                .get("gas_cost_quote")
                .and_then(Value::as_f64)
        });
    let funding_override = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.funding_bps_per_day)
        .or_else(|| {
            request
                .parameters
                .get("funding_bps_per_day")
                .and_then(Value::as_f64)
        });

    let costs = ExecutionCosts::resolve(
        schedule,
        fee_override,
        slippage_override,
        gas_override,
        funding_override,
    );

    let trades_per_step = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.trades_per_step)
        .or_else(|| request.parameters.get("trades_per_step").and_then(Value::as_f64))
        .unwrap_or(1.0)
        .clamp(0.0, 100.0);

    let timeframe_for_days = full_runner_config
        .as_ref()
        .map(|config| config.timeframe.as_str())
        .or_else(|| {
            request
                .parameters
                .get("interval")
                .and_then(Value::as_str)
                .or_else(|| request.parameters.get("timeframe").and_then(Value::as_str))
        })
        .unwrap_or("1d");
    let days_per_step = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.days_per_step)
        .or_else(|| {
            request
                .parameters
                .get("days_per_step")
                .and_then(Value::as_f64)
        })
        .unwrap_or_else(|| infer_days_per_step(timeframe_for_days));

    let (
        final_balance_avg,
        final_balance_std,
        max_drawdown,
        win_rate,
        sharpe_ratio,
        finals,
    ) =
        run_monte_carlo(
            effective_initial_balance,
            effective_iterations as usize,
            steps,
            mu,
            sigma,
            costs,
            trades_per_step,
            days_per_step,
        )
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
    let analysis = monte_carlo_analysis_from_finals(
        mu,
        sigma,
        effective_initial_balance,
        final_balance_avg,
        final_balance_std,
        max_drawdown,
        win_rate,
        sharpe_ratio,
        &finals,
    );

    let simulation_id = Uuid::new_v4();
    let created_at = Utc::now().timestamp_millis();
    let stored_parameters = monte_parameters_with_analysis(request.parameters.clone(), &analysis);
    let parameters_text =
        serde_json::to_string(&stored_parameters).map_err(|_| StatusCode::BAD_REQUEST)?;

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO monte_carlo_simulations (user_id, bot_id, simulation_id, simulation_name, iterations, initial_balance, final_balance_avg, final_balance_std, max_drawdown, win_rate, sharpe_ratio, parameters, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                user_id,
                request.bot_id,
                simulation_id,
                request.simulation_name.clone(),
                effective_iterations as i32,
                dec_to_cql(effective_initial_balance)?,
                dec_to_cql(final_balance_avg)?,
                dec_to_cql(final_balance_std)?,
                dec_to_cql(max_drawdown)?,
                dec_to_cql(win_rate)?,
                sharpe_ratio.map(dec_to_cql).transpose()?,
                parameters_text,
                created_at,
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "monte_carlo_created",
    )
    .await;

    Ok(Json(build_simulation_response(
        simulation_id,
        request.bot_id,
        request.simulation_name,
        effective_iterations,
        effective_initial_balance,
        final_balance_avg,
        final_balance_std,
        max_drawdown,
        win_rate,
        sharpe_ratio,
        request.parameters,
        analysis,
        datetime_from_ms(created_at),
    ))
    .into_response())
}

fn runner_config_from_parameters(parameters: &Value) -> Option<HistoricalRunnerConfig> {
    if parameters.get("bot").is_none() {
        return None;
    }
    serde_json::from_value(parameters.clone()).ok()
}

pub async fn get_simulation(
    State(app_state): State<AppState>,
    Path(id): Path<Uuid>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<SimulationResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let rows: Vec<MonteCarloRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT simulation_id, bot_id, simulation_name, iterations, initial_balance, final_balance_avg, final_balance_std, max_drawdown, win_rate, sharpe_ratio, parameters, created_at FROM monte_carlo_simulations WHERE user_id = ? ALLOW FILTERING",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows
        .into_iter()
        .find(|r| r.simulation_id == id)
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(monte_row_to_response(row)?))
}

pub async fn list_bot_simulations(
    State(app_state): State<AppState>,
    Path(bot_id): Path<Uuid>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<SimulationResponse>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let rows: Vec<MonteCarloRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT simulation_id, bot_id, simulation_name, iterations, initial_balance, final_balance_avg, final_balance_std, max_drawdown, win_rate, sharpe_ratio, parameters, created_at FROM monte_carlo_simulations WHERE user_id = ? AND bot_id = ?",
            (user_id, bot_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(monte_row_to_response(row)?);
    }
    Ok(Json(out))
}

fn parse_broker_type(value: &str) -> Option<BrokerType> {
    crate::brokers::parse_broker_type(value)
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

fn monte_row_to_response(row: MonteCarloRow) -> Result<SimulationResponse, StatusCode> {
    let parameters: Value = row
        .parameters
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .unwrap_or(Value::Null);
    let analysis = parameters
        .get("_analysis")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .unwrap_or_default();

    Ok(build_simulation_response(
        row.simulation_id,
        row.bot_id,
        row.simulation_name,
        row.iterations.max(0) as u32,
        cql_to_f64(row.initial_balance)?,
        cql_to_f64(row.final_balance_avg)?,
        cql_to_f64(row.final_balance_std)?,
        cql_to_f64(row.max_drawdown)?,
        cql_to_f64(row.win_rate)?,
        row.sharpe_ratio.map(cql_to_f64).transpose()?,
        sanitize_simulation_parameters(parameters),
        analysis,
        datetime_from_ms(row.created_at),
    ))
}

fn compute_returns(closes: &[f64]) -> Vec<f64> {
    let mut out = Vec::with_capacity(closes.len().saturating_sub(1));
    for i in 1..closes.len() {
        if closes[i - 1] > 0.0 {
            out.push((closes[i] / closes[i - 1]) - 1.0);
        }
    }
    out
}

fn mean_std(values: &[f64]) -> (f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0);
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    if values.len() < 2 {
        return (mean, 0.0);
    }
    let variance = values
        .iter()
        .map(|v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / (values.len() as f64 - 1.0);
    (mean, variance.sqrt())
}

fn standard_normal<R: Rng + ?Sized>(rng: &mut R) -> f64 {
    let u1 = rng.random::<f64>().clamp(1e-12_f64, 1.0_f64);
    let u2 = rng.random::<f64>();
    (-2.0_f64 * u1.ln()).sqrt() * (2.0_f64 * std::f64::consts::PI * u2).cos()
}

fn run_monte_carlo(
    initial_balance: f64,
    iterations: usize,
    steps: usize,
    mu: f64,
    sigma: f64,
    costs: ExecutionCosts,
    trades_per_step: f64,
    days_per_step: f64,
) -> Option<(f64, f64, f64, f64, Option<f64>, Vec<f64>)> {
    if iterations == 0 || steps < 2 || initial_balance <= 0.0 || sigma <= 0.0 {
        return None;
    }

    let trades_per_step = trades_per_step.max(0.0);
    let funding_per_step = if costs.funding_bps_per_day > 0.0 && days_per_step > 0.0 {
        let daily = (costs.funding_bps_per_day / 10_000.0).clamp(0.0, 0.99);
        (1.0 - daily).powf(days_per_step)
    } else {
        1.0
    };

    let mut rng = rand::rng();
    let mut finals = Vec::with_capacity(iterations);
    let mut max_drawdowns = Vec::with_capacity(iterations);

    for _ in 0..iterations {
        let mut balance = initial_balance;
        let mut peak = initial_balance;
        let mut worst_dd = 0.0_f64;

        for _ in 0..steps {
            let z = standard_normal(&mut rng);
            let r = mu + sigma * z;
            balance *= (1.0 + r).max(0.000001);
            balance = apply_trade_cost(balance, costs.rate, costs.gas_cost_quote, trades_per_step);
            if funding_per_step < 1.0 {
                balance *= funding_per_step;
            }

            peak = peak.max(balance);
            if peak > 0.0 {
                worst_dd = worst_dd.max((peak - balance) / peak);
            }
        }

        finals.push(balance);
        max_drawdowns.push(worst_dd);
    }

    let final_avg = finals.iter().sum::<f64>() / finals.len() as f64;
    let final_std = if finals.len() > 1 {
        let var = finals
            .iter()
            .map(|v| {
                let d = v - final_avg;
                d * d
            })
            .sum::<f64>()
            / (finals.len() as f64 - 1.0);
        var.sqrt()
    } else {
        0.0
    };

    let max_drawdown = max_drawdowns.into_iter().fold(0.0_f64, f64::max);

    let win_count = finals.iter().filter(|v| **v > initial_balance).count();
    let win_rate = win_count as f64 / finals.len() as f64;

    let returns: Vec<f64> = finals.iter().map(|v| (v / initial_balance) - 1.0).collect();
    let (ret_mean, ret_std) = mean_std(&returns);
    let sharpe_ratio = if ret_std > 0.0 {
        Some((ret_mean / ret_std) * (steps as f64).sqrt())
    } else {
        None
    };

    Some((final_avg, final_std, max_drawdown, win_rate, sharpe_ratio, finals))
}

#[allow(clippy::too_many_arguments)]
fn build_simulation_response(
    id: Uuid,
    bot_id: Uuid,
    simulation_name: String,
    iterations: u32,
    initial_balance: f64,
    final_balance_avg: f64,
    final_balance_std: f64,
    max_drawdown: f64,
    win_rate: f64,
    sharpe_ratio: Option<f64>,
    parameters: Value,
    analysis: MonteCarloAnalysis,
    created_at: DateTime<Utc>,
) -> SimulationResponse {
    let loss_rate = analysis.loss_rate.unwrap_or((1.0 - win_rate).clamp(0.0, 1.0));
    let summary = analysis.summary.unwrap_or_else(|| {
        summarize_monte_carlo(
            final_balance_avg,
            initial_balance,
            win_rate,
            loss_rate,
            max_drawdown,
        )
    });

    SimulationResponse {
        id,
        bot_id,
        simulation_name,
        iterations,
        initial_balance,
        final_balance_avg,
        final_balance_std,
        calibrated_mu: analysis.calibrated_mu,
        calibrated_sigma: analysis.calibrated_sigma,
        final_balance_min: analysis.final_balance_min,
        final_balance_p05: analysis.final_balance_p05,
        final_balance_p25: analysis.final_balance_p25,
        final_balance_p50: analysis.final_balance_p50,
        final_balance_p75: analysis.final_balance_p75,
        final_balance_p95: analysis.final_balance_p95,
        final_balance_max: analysis.final_balance_max,
        max_drawdown,
        win_rate,
        loss_rate,
        sharpe_ratio,
        outcome_histogram: analysis.outcome_histogram,
        summary,
        parameters,
        created_at,
    }
}

fn monte_parameters_with_analysis(mut parameters: Value, analysis: &MonteCarloAnalysis) -> Value {
    if !parameters.is_object() {
        parameters = json!({});
    }
    if let Some(object) = parameters.as_object_mut() {
        object.insert(
            "_analysis".to_string(),
            serde_json::to_value(analysis).unwrap_or(Value::Null),
        );
    }
    parameters
}

fn sanitize_simulation_parameters(mut parameters: Value) -> Value {
    if let Some(object) = parameters.as_object_mut() {
        object.remove("_analysis");
    }
    parameters
}

#[allow(clippy::too_many_arguments)]
fn monte_carlo_analysis_from_finals(
    calibrated_mu: f64,
    calibrated_sigma: f64,
    initial_balance: f64,
    final_balance_avg: f64,
    _final_balance_std: f64,
    max_drawdown: f64,
    win_rate: f64,
    _sharpe_ratio: Option<f64>,
    finals: &[f64],
) -> MonteCarloAnalysis {
    let sorted = sorted_values(finals);
    let loss_rate = (1.0 - win_rate).clamp(0.0, 1.0);
    MonteCarloAnalysis {
        calibrated_mu: Some(calibrated_mu),
        calibrated_sigma: Some(calibrated_sigma),
        final_balance_min: sorted.first().copied(),
        final_balance_p05: percentile_sorted(&sorted, 0.05),
        final_balance_p25: percentile_sorted(&sorted, 0.25),
        final_balance_p50: percentile_sorted(&sorted, 0.50),
        final_balance_p75: percentile_sorted(&sorted, 0.75),
        final_balance_p95: percentile_sorted(&sorted, 0.95),
        final_balance_max: sorted.last().copied(),
        loss_rate: Some(loss_rate),
        outcome_histogram: histogram(&sorted, 10),
        summary: Some(summarize_monte_carlo(
            final_balance_avg,
            initial_balance,
            win_rate,
            loss_rate,
            max_drawdown,
        )),
    }
}

fn summarize_monte_carlo(
    final_balance_avg: f64,
    initial_balance: f64,
    win_rate: f64,
    loss_rate: f64,
    max_drawdown: f64,
) -> String {
    let avg_delta = final_balance_avg - initial_balance;
    let balance_phrase = if avg_delta >= 0.0 {
        format!("Average simulation ended up ${avg_delta:.2}")
    } else {
        format!("Average simulation ended down ${:.2}", avg_delta.abs())
    };
    format!(
        "{balance_phrase}. Profit probability was {:.2}%, loss probability {:.2}%, and worst drawdown reached {:.2}%.",
        win_rate * 100.0,
        loss_rate * 100.0,
        max_drawdown * 100.0
    )
}

fn sorted_values(values: &[f64]) -> Vec<f64> {
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    sorted
}

fn percentile_sorted(sorted: &[f64], percentile: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len() - 1) as f64 * percentile.clamp(0.0, 1.0)).round() as usize;
    sorted.get(idx).copied()
}

fn histogram(sorted: &[f64], bucket_count: usize) -> Vec<HistogramBucket> {
    if sorted.is_empty() || bucket_count == 0 {
        return Vec::new();
    }

    let min = sorted[0];
    let max = *sorted.last().unwrap_or(&min);
    if (max - min).abs() < f64::EPSILON {
        return vec![HistogramBucket {
            start: min,
            end: max,
            count: sorted.len() as u32,
        }];
    }

    let width = (max - min) / bucket_count as f64;
    let mut buckets = vec![
        HistogramBucket {
            start: 0.0,
            end: 0.0,
            count: 0,
        };
        bucket_count
    ];

    for (idx, bucket) in buckets.iter_mut().enumerate() {
        bucket.start = min + width * idx as f64;
        bucket.end = if idx + 1 == bucket_count {
            max
        } else {
            min + width * (idx + 1) as f64
        };
    }

    for value in sorted {
        let mut idx = ((value - min) / width).floor() as usize;
        if idx >= bucket_count {
            idx = bucket_count - 1;
        }
        buckets[idx].count = buckets[idx].count.saturating_add(1);
    }

    buckets
}

fn per_trade_execution_cost_rate(broker_fee_bps: f64, slippage_bps: f64) -> f64 {
    crate::brokers::combined_rate(broker_fee_bps, slippage_bps)
}

fn apply_trade_cost(
    balance: f64,
    execution_cost_rate: f64,
    gas_cost_quote: f64,
    trades_per_step: f64,
) -> f64 {
    if trades_per_step <= 0.0 {
        return balance;
    }

    let mut out = balance;
    if execution_cost_rate > 0.0 {
        let retained_per_trade = (1.0 - execution_cost_rate).clamp(0.0, 1.0);
        out *= retained_per_trade.powf(trades_per_step);
    }
    if gas_cost_quote > 0.0 {
        out -= gas_cost_quote * trades_per_step;
    }
    out.max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_trade_cost_rate_combines_fee_and_slippage() {
        let rate = per_trade_execution_cost_rate(10.0, 15.0);
        assert!((rate - 0.0025).abs() < 1e-12, "expected 25 bps total cost");
    }

    #[test]
    fn apply_trade_cost_reduces_balance_with_rate() {
        let out = apply_trade_cost(10_000.0, 0.0025, 0.0, 1.0);
        assert!((out - 9975.0).abs() < 1e-8, "expected one-trade cost");
    }

    #[test]
    fn apply_trade_cost_subtracts_gas() {
        // Rate 25bps + $1 gas on 10k notional, single trade.
        let out = apply_trade_cost(10_000.0, 0.0025, 1.0, 1.0);
        assert!((out - 9974.0).abs() < 1e-8, "expected gas-deducted balance");
    }
}
