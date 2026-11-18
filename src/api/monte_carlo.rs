use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use rand::{Rng, RngExt};
use rayon::prelude::*;
use rust_decimal::{prelude::FromPrimitive, prelude::ToPrimitive, Decimal};
use scylla::{
    statement::Consistency,
    value::{CqlDecimal, CqlTimestamp},
    DeserializeRow,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    api::lead_scoring,
    api::AppState,
    brokers::{
        baseline_schedule,
        factory::BrokerConfig,
        fee_schedules::{parse_contract_type, resolve_gas_cost_quote},
        BrokerFactory, BrokerType, ExecutionCosts,
    },
    database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal},
    research::{build_trading_bot, infer_days_per_step, load_klines_from_runner_config},
    security::auth::{InternalAdminAccess, UserInfo, UserTier},
};

/// Build an error response with a JSON body so the frontend / browser can show
/// the user *why* the request failed instead of a bare status code.
fn err_response(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "success": false, "error": message }))).into_response()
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
pub struct CreateSimulationRequest {
    /// When omitted, the simulation runs in PREVIEW mode: ownership check and
    /// database persistence are skipped, and the computed results are returned
    /// inline. Lets users try a strategy from the create-bot form before saving.
    #[serde(default)]
    pub bot_id: Option<Uuid>,
    pub simulation_name: String,
    pub iterations: u32,
    pub initial_balance: f64,
    pub parameters: Value,
    /// `"stochastic"` (default) — fast, GBM-on-historical-volatility model that
    /// answers "what's the outcome envelope on this asset given these costs?".
    /// Does **not** exercise your strategy parameters.
    ///
    /// `"strategy_replay"` — runs the *real* `EnhancedTradingStrategy` against
    /// N synthetic OHLC paths generated from the historical mu/sigma of the
    /// underlying. Slower (each iteration is a full backtest) but actually
    /// tests whether your strategy is profitable across plausible market
    /// realizations. Requires a bot config in `parameters.bot` (or a flat
    /// bot-creation payload). Use this for "is my strategy good?" not "is the
    /// market tradeable?".
    #[serde(default)]
    pub mode: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SimulationResponse {
    /// `None` for preview runs that were not persisted.
    pub id: Option<Uuid>,
    /// `None` when the simulation was run as a preview (no saved bot).
    pub bot_id: Option<Uuid>,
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
    /// Simulated steps (bars) per path, and the real elapsed days that
    /// represents. The UI needs `horizon_days` (not the raw step count) to
    /// label the projection window and derive a correct per-month figure.
    pub horizon_steps: Option<u32>,
    pub horizon_days: Option<f64>,
    pub outcome_histogram: Vec<HistogramBucket>,
    pub summary: String,
    pub parameters: Value,
    pub created_at: DateTime<Utc>,
    // ── Tail-risk metrics (positive loss fractions, 0.20 = 20%) ──
    pub var_95: Option<f64>,
    pub var_99: Option<f64>,
    pub cvar_95: Option<f64>,
    pub cvar_99: Option<f64>,
    // ── Drawdown distribution across paths ──
    pub drawdown_p50: Option<f64>,
    pub drawdown_p95: Option<f64>,
    // ── Best/worst path final balances ──
    pub final_min: Option<f64>,
    pub final_max: Option<f64>,
    // ── Engine metadata ──
    pub fat_tails: Option<bool>,
    pub student_t_df: Option<f64>,
    /// "stochastic" or "strategy_replay" — which engine produced this result.
    pub engine_mode: Option<String>,
    /// How per-step shocks were generated: "block_bootstrap" (real historical
    /// returns resampled in contiguous blocks, preserving volatility
    /// clustering) or "parametric" (independent Student-t draws).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resampling: Option<String>,
    // ── Buy-and-hold comparison ──
    /// Per-path B&H distribution (strategy_replay mode). `None` in stochastic.
    pub bh_avg_ending: Option<f64>,
    pub bh_p05_ending: Option<f64>,
    pub bh_median_ending: Option<f64>,
    pub bh_p95_ending: Option<f64>,
    pub bh_profit_probability: Option<f64>,
    /// Share of paths (0..1) where the strategy ended above buy-and-hold.
    pub strategy_beats_hold_pct: Option<f64>,
    /// Historical B&H return % over the calibration window (both modes).
    pub bh_reference_return_pct: Option<f64>,
    /// Informational note shown to the user when the bot config has
    /// `regime_filter.enabled = true`. MC by design simulates the raw
    /// strategy on synthetic price paths and does NOT apply the regime
    /// filter — the filter is a deployment-time decision based on the
    /// actual market state, which MC has no opinion about. Live deployed
    /// returns will differ (typically: less variance, lower frequency,
    /// closer to break-even when the bot is in cash).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_filter_note: Option<String>,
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
    // ── Projection horizon (so the UI can label the period + derive a
    // per-month figure correctly on any timeframe) ──
    /// Number of simulated steps (bars) per path.
    horizon_steps: Option<u32>,
    /// Real elapsed days per path = `horizon_steps × days_per_step`. This is
    /// the honest length of the projection; the raw step count is timeframe
    /// dependent and must not be treated as days.
    horizon_days: Option<f64>,
    #[serde(default)]
    outcome_histogram: Vec<HistogramBucket>,
    summary: Option<String>,
    // ── Tail-risk (positive loss fractions; 0.20 = 20% loss) ──
    var_95: Option<f64>,
    var_99: Option<f64>,
    cvar_95: Option<f64>,
    cvar_99: Option<f64>,
    // ── Drawdown distribution across paths (positive fractions) ──
    drawdown_p50: Option<f64>,
    drawdown_p95: Option<f64>,
    // ── Best/worst path final balances ──
    final_min: Option<f64>,
    final_max: Option<f64>,
    // ── Engine metadata ──
    fat_tails: Option<bool>,
    student_t_df: Option<f64>,
    /// "stochastic" (parametric GBM) or "strategy_replay" (real strategy on
    /// synthetic OHLC). Surfaced in the UI so the user knows what was tested.
    engine_mode: Option<String>,
    /// "block_bootstrap" or "parametric" — see `SimulationResponse::resampling`.
    #[serde(default)]
    resampling: Option<String>,
    // ── Buy-and-hold baseline (strategy_replay: per-path distribution) ──
    bh_avg_ending: Option<f64>,
    bh_p05_ending: Option<f64>,
    bh_median_ending: Option<f64>,
    bh_p95_ending: Option<f64>,
    bh_profit_probability: Option<f64>,
    /// Share of paths (0..1) where the strategy beat simply holding.
    strategy_beats_hold_pct: Option<f64>,
    /// Historical buy-and-hold return % over the calibration window. Set in
    /// both modes so the card always has a hold reference even when there's no
    /// per-path B&H distribution (stochastic mode).
    bh_reference_return_pct: Option<f64>,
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
    created_at: CqlTimestamp,
}

#[derive(Debug, DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
}

#[derive(Debug, Clone, Copy)]
struct MonteCarloResearchPolicy {
    /// Cap on iterations for the *stochastic* (parametric GBM) mode — cheap.
    max_iterations: u32,
    /// Cap on iterations for the *strategy_replay* mode — each iteration runs
    /// a full backtest with the indicator engine, so this is much smaller.
    max_strategy_iterations: u32,
    max_parameter_search_depth: u32,
    allow_walk_forward: bool,
}

fn monte_carlo_research_policy_for_tier(tier: &UserTier) -> MonteCarloResearchPolicy {
    match tier {
        UserTier::Free => MonteCarloResearchPolicy {
            max_iterations: 500,
            max_strategy_iterations: 30,
            max_parameter_search_depth: 8,
            allow_walk_forward: false,
        },
        UserTier::Basic => MonteCarloResearchPolicy {
            max_iterations: 2_000,
            max_strategy_iterations: 120,
            max_parameter_search_depth: 20,
            allow_walk_forward: false,
        },
        UserTier::Pro => MonteCarloResearchPolicy {
            max_iterations: 10_000,
            max_strategy_iterations: 400,
            max_parameter_search_depth: 80,
            allow_walk_forward: true,
        },
        UserTier::Advanced => MonteCarloResearchPolicy {
            max_iterations: 40_000,
            max_strategy_iterations: 1_000,
            max_parameter_search_depth: 200,
            allow_walk_forward: true,
        },
        UserTier::VIP => MonteCarloResearchPolicy {
            max_iterations: 100_000,
            max_strategy_iterations: 2_500,
            max_parameter_search_depth: 500,
            allow_walk_forward: true,
        },
        UserTier::Fund => MonteCarloResearchPolicy {
            max_iterations: 1_000_000,
            max_strategy_iterations: 10_000,
            max_parameter_search_depth: 5_000,
            allow_walk_forward: true,
        },
        // Enterprise is the top tier — must rank at or above Fund on every axis.
        UserTier::Enterprise => MonteCarloResearchPolicy {
            max_iterations: 2_000_000,
            max_strategy_iterations: 20_000,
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
) -> Result<Response, Response> {
    let preview_mode = request.bot_id.is_none();
    tracing::info!(
        sub = %user.id,
        tier = ?user.tier,
        bot_id = ?request.bot_id,
        preview = preview_mode,
        iterations = request.iterations,
        initial_balance = request.initial_balance,
        simulation_name = %request.simulation_name,
        "create_simulation: handler entered"
    );

    // Priority research compute: bounded concurrency with a reserved
    // Fund/Enterprise lane (crate::research_compute). The slot is held for
    // the whole computation and freed when the handler returns.
    let _compute_slot = crate::research_compute::acquire(&user.tier)
        .await
        .map_err(|q| err_response(axum::http::StatusCode::SERVICE_UNAVAILABLE, q.message))?;
    if request.initial_balance <= 0.0 || request.iterations == 0 {
        tracing::info!(
            initial_balance = request.initial_balance,
            iterations = request.iterations,
            "create_simulation: rejected, initial_balance<=0 or iterations==0"
        );
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "Initial balance must be greater than 0 and iterations must be at least 1.",
        ));
    }

    let user_id = Uuid::parse_str(&user.id).map_err(|e| {
        tracing::error!(sub = %user.id, error = ?e, "create_simulation: invalid user.id uuid");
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
                tracing::error!(user = %user_id, bot_id = %bot_id, error = ?e, "create_simulation: bot owner lookup failed");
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
    let research_policy = monte_carlo_research_policy_for_tier(&user.tier);
    let mode_str = request
        .mode
        .as_deref()
        .unwrap_or("stochastic")
        .to_lowercase();
    let strategy_replay_mode = mode_str == "strategy_replay" || mode_str == "strategy";
    let iteration_cap = if strategy_replay_mode {
        research_policy.max_strategy_iterations
    } else {
        research_policy.max_iterations
    };
    if request.iterations > iteration_cap {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "research_policy_violation",
                "field": "iterations",
                "tier": format!("{:?}", user.tier).to_lowercase(),
                "requested": request.iterations,
                "allowed": iteration_cap,
                "mode": if strategy_replay_mode { "strategy_replay" } else { "stochastic" },
                "message": format!(
                    "Requested Monte Carlo iterations exceed your tier limit ({} for {} mode).",
                    iteration_cap,
                    if strategy_replay_mode { "strategy_replay" } else { "stochastic" },
                ),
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

    // Reuse the backtest endpoint's config builder so the Monte Carlo path
    // honours the SAME envelope blocks the backtest does — most importantly the
    // `monte_carlo: { horizon_steps, iterations, trades_per_step, mu, sigma,
    // days_per_step, fees }` block the catalog presets ship. The old
    // MC-local builder dropped that block on the floor: a preset asking for an
    // 8760-step (1-year) 1h projection was silently run as a 288-step (~12-day)
    // one with default costs, producing a near-flat result that was then
    // *labelled* as a multi-month horizon. See commit history / MEMORY.
    let mut full_runner_config = crate::api::backtest::runner_config_from_parameters(
        &request.parameters,
        "BTCUSDT",
        "1h",
        request.initial_balance,
    );
    // Hydrate from the saved bot when only bot_id was supplied (per-bot MC
    // button in the dashboard). Mirrors the same fallback in create_backtest.
    if full_runner_config.is_none() {
        if let Some(bot_id) = request.bot_id {
            full_runner_config = Some(
                crate::api::backtest::runner_config_from_saved_bot(
                    &app_state.cassandra,
                    bot_id,
                    request.initial_balance,
                )
                .await
                .map_err(|response| response)?,
            );
        }
    }

    // Tenancy: the strategy-replay path runs the engine on this config, so
    // client-supplied `feature_specs` reach the frame builder (which resolves
    // `Namespace::User` to `past_data/user_{id}/…`). Reject specs naming
    // another user and rewrite Custom specs onto the caller.
    if let Some(cfg) = full_runner_config.as_mut() {
        if let Some(specs) = cfg
            .bot
            .indicator_config
            .ml_config
            .feature_specs
            .as_deref_mut()
        {
            crate::api::research_data::resolve_spec_tenancy(specs, user_id)?;
        }
    }
    // MC horizon cap. Raised from 2000 → 17520 so a 1y-forward projection on
    // 1h candles (8760 steps) — what the catalog presets ship — can actually
    // run. 17520 is exactly 2y at 1h and bounds compute (~10s on 1000 paths).
    let steps = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.horizon_steps.max(2).min(17520))
        .unwrap_or_else(|| {
            request
                .parameters
                .get("horizon_steps")
                .and_then(Value::as_u64)
                .map(|v| v.max(2).min(17520) as usize)
                .unwrap_or(252)
        });

    // Track whether the caller supplied explicit mu/sigma (via the
    // envelope's `monte_carlo.mu/sigma` or the request's parameters). If
    // they did, the calibration blocks below MUST NOT overwrite them —
    // the user (or the catalog presets) already shipped a validated value
    // that's more reliable than re-deriving from short-window broker data.
    let user_mu = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.mu)
        .or_else(|| request.parameters.get("mu").and_then(Value::as_f64));
    let user_sigma = full_runner_config
        .as_ref()
        .and_then(|config| config.monte_carlo.sigma)
        .or_else(|| request.parameters.get("sigma").and_then(Value::as_f64))
        .map(|v| v.abs());
    let mut mu = user_mu.unwrap_or(0.0005);
    let mut sigma = user_sigma.unwrap_or(0.02);

    // Hoisted so that strategy_replay mode (below) can reuse the calibration
    // klines for the synthetic OHLC generator. Stays None for legacy
    // stochastic-only callers that don't go through the calibration block.
    let mut last_close_for_replay: Option<f64> = None;
    let mut mean_volume_for_replay: Option<rust_decimal::Decimal> = None;
    // Historical buy-and-hold return % over the calibration window. Attached to
    // the analysis as a hold reference for BOTH engine modes.
    let mut historical_bh_return_pct: Option<f64> = None;
    // Set when strategy-aware calibration kicks in; signals that mu already
    // reflects the strategy's fee-net returns, so the per-step trade-cost
    // drag below must NOT be applied (would double-charge fees).
    let mut strategy_aware_calibrated = false;
    // Historical log returns from the calibration window. Feeds the
    // block-bootstrap shock source; stays None when no history was loaded.
    let mut calibration_log_returns: Option<Vec<f64>> = None;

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
            .or_else(|| {
                full_runner_config
                    .as_ref()
                    .map(|config| config.symbol.as_str())
            })
            .unwrap_or("BTCUSDT");
        let interval = request
            .parameters
            .get("interval")
            .and_then(Value::as_str)
            .or_else(|| request.parameters.get("timeframe").and_then(Value::as_str))
            .or_else(|| {
                full_runner_config
                    .as_ref()
                    .map(|config| config.timeframe.as_str())
            })
            .unwrap_or("1h");
        let klines = if let Some(config) = full_runner_config.as_ref() {
            // Try the local CSV cache first; fall back to broker fetch when
            // the cache is empty (production /app/past_data is empty).
            let csv_attempt = load_klines_from_runner_config(config);
            let mut klines = match csv_attempt {
                Ok(klines) => klines,
                Err(csv_err) => {
                    tracing::info!(
                        user = %user_id,
                        bot_id = ?request.bot_id,
                        symbol = %config.symbol,
                        timeframe = %config.timeframe,
                        csv_error = %csv_err,
                        "create_simulation: CSV cache miss, falling back to broker.get_klines"
                    );
                    let broker_type =
                        parse_broker_type(&config.bot.broker).unwrap_or(BrokerType::BinanceSpot);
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
                        tracing::error!(user = %user_id, broker_type = ?broker_type, error = ?e, "create_simulation: BrokerFactory::create_broker failed (CSV fallback)");
                        err_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            &format!(
                                "Failed to initialize broker for historical data: {}",
                                truncate_for_user(&format!("{e:#}"), 300)
                            ),
                        )
                    })?;
                    let kline_limit = config
                        .max_candles
                        .map(|v| v.min(1000) as u32)
                        .unwrap_or(500);
                    broker
                        .get_klines(&config.symbol, &config.timeframe, Some(kline_limit))
                        .await
                        .map_err(|e| {
                            tracing::error!(user = %user_id, symbol = %config.symbol, timeframe = %config.timeframe, error = ?e, "create_simulation: broker.get_klines fallback failed (502)");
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
                .or_else(|| {
                    request
                        .parameters
                        .get("max_candles")
                        .and_then(Value::as_u64)
                })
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
            .map_err(|e| {
                tracing::error!(user = %user_id, broker_type = ?broker_type, error = ?e, "create_simulation: BrokerFactory::create_broker failed");
                err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "Failed to initialize broker for historical data: {}",
                        truncate_for_user(&format!("{e:#}"), 300)
                    ),
                )
            })?;

            broker
                .get_klines(symbol, interval, Some(limit))
                .await
                .map_err(|e| {
                    tracing::error!(user = %user_id, symbol = %symbol, interval = %interval, limit = limit, error = ?e, "create_simulation: broker.get_klines failed (502)");
                    err_response(
                        StatusCode::BAD_GATEWAY,
                        &format!(
                            "Failed to fetch historical klines from {}: {}",
                            symbol,
                            truncate_for_user(&format!("{e:#}"), 300)
                        ),
                    )
                })?
        };

        let closes: Vec<f64> = klines
            .iter()
            .map(|k| k.close.to_f64().unwrap_or(0.0))
            .filter(|v| *v > 0.0)
            .collect();

        // Historical buy-and-hold over the calibration window: first→last close.
        if closes.len() >= 2 && closes[0] > 0.0 {
            historical_bh_return_pct = Some((closes[closes.len() - 1] / closes[0] - 1.0) * 100.0);
        }

        // Asset-price calibration from log returns. Skipped when the caller
        // supplied explicit mu/sigma (the catalog presets bake validated 2y
        // values into the envelope's `monte_carlo.mu/sigma` — those are
        // strictly better than re-deriving from broker-fetched klines).
        let log_returns = crate::research::compute_log_returns(&closes);
        calibration_log_returns = Some(log_returns.clone());
        if user_mu.is_none() || user_sigma.is_none() {
            if log_returns.len() >= 10 {
                let (hist_mu, hist_sigma) = mean_std(&log_returns);
                if user_mu.is_none() {
                    mu = hist_mu;
                }
                if user_sigma.is_none() {
                    sigma = hist_sigma.abs();
                }
            }
        }

        // STRATEGY-AWARE OVERRIDE: when the caller supplied a full runner
        // config AND didn't already supply explicit mu/sigma, replace the
        // asset-price calibration with the strategy's realized log return
        // per bar from a live backtest. Without this, MC simulates "buy and
        // hold the underlying + pay fees" — which is near break-even on
        // most crypto pairs and completely ignores the strategy's edge.
        //
        // Two safety gates:
        //   - Skipped if the user supplied explicit mu/sigma (handled above).
        //   - Skipped if the backtest covers <2000 bars (~3 months at 1h),
        //     since a too-short window produces noisy mu_strat that can
        //     even go negative on naturally chop-y data. Better to fall
        //     through to the asset-price calibration than to amplify the
        //     short-window noise across an 8760-step horizon.
        let skip_strategy_override = user_mu.is_some() && user_sigma.is_some();
        if !skip_strategy_override {
            if let Some(cfg) = full_runner_config.as_ref() {
                // Cheap re-run of the backtest on the klines we already loaded.
                // Reuses build_trading_bot / run_strategy_backtest_on_klines so
                // we don't double-load data.
                if let Ok(bot) = crate::research::build_trading_bot(cfg) {
                    let costs = crate::research::resolve_costs_from_config(cfg);
                    if let Ok(bt) = crate::research::run_strategy_backtest_on_klines(
                        &cfg.symbol,
                        &cfg.timeframe,
                        &klines,
                        &bot,
                        cfg.backtest.initial_balance,
                        costs,
                    ) {
                        let bars = bt.candles.max(1) as f64;
                        // Skip override if window too small (noisy mu) or if the
                        // backtest itself lost money (a short-window loss is more
                        // about the data window than the strategy's edge). The
                        // asset-price calibration above is more honest in that
                        // case than amplifying a negative mu over 8760 steps.
                        let too_short = bars < 2000.0;
                        let strat_made_money = bt.final_balance > bt.initial_balance;
                        if !too_short
                            && bt.initial_balance > 0.0
                            && bt.final_balance > 0.0
                            && strat_made_money
                        {
                            let mu_strat = (bt.final_balance / bt.initial_balance).ln() / bars;
                            let bars_per_year = bt.bars_per_year.max(1.0);
                            // Prefer the strategy's REALIZED equity-curve vol. The
                            // Sharpe-inversion overstates σ for cash-heavy
                            // (regime/vol-gated) bots, which then over-applies the
                            // −σ²/2 drag over long horizons and makes good
                            // strategies look broken. Fall back to Sharpe only when
                            // the equity curve isn't usable.
                            let sigma_strat =
                                crate::research::equity_curve_sigma_per_bar(&bt.equity_curve)
                                    .unwrap_or_else(|| match bt.sharpe_ratio {
                                        Some(s) if s.abs() > 0.05 => {
                                            let mu_per_year = mu_strat * bars_per_year;
                                            (mu_per_year / (s * bars_per_year.sqrt())).abs()
                                        }
                                        _ => 0.01, // ~1% per bar fallback for crypto
                                    });
                            // Clamp to [0.002, 0.05] per bar so MC bands stay
                            // interpretable.
                            let sigma_clamped = sigma_strat.clamp(0.002, 0.05);
                            tracing::info!(
                                user = %user_id,
                                symbol = %cfg.symbol,
                                timeframe = %cfg.timeframe,
                                asset_mu = mu,
                                asset_sigma = sigma,
                                strat_mu = mu_strat,
                                strat_sigma = sigma_clamped,
                                backtest_return_pct = bt.return_pct,
                                "create_simulation: strategy-aware MC calibration overriding asset-price mu/sigma"
                            );
                            mu = mu_strat;
                            sigma = sigma_clamped;
                            strategy_aware_calibrated = true;
                        }
                    }
                }
            }
        } // end if !skip_strategy_override

        // Hoist data needed by strategy_replay mode (used below).
        last_close_for_replay = closes.last().copied();
        if !klines.is_empty() {
            let total: rust_decimal::Decimal = klines
                .iter()
                .map(|k| k.volume)
                .fold(rust_decimal::Decimal::ZERO, |acc, v| acc + v);
            let count = rust_decimal::Decimal::from(klines.len() as u32);
            if count > rust_decimal::Decimal::ZERO {
                mean_volume_for_replay = Some(total / count);
            }
        }
    }

    // Sigma fallback: rather than rejecting outright when there's not enough
    // data to calibrate (the old behavior), fall back to the request's stated
    // sigma if the user provided one, then to a sane default for crypto bars.
    // This makes preview runs from the bot form work even on thinly-traded
    // pairs where calibration would otherwise fail.
    let sigma_was_calibrated = sigma > 0.0;
    if sigma <= 0.0 {
        sigma = request
            .parameters
            .get("sigma")
            .and_then(Value::as_f64)
            .filter(|v| *v > 0.0)
            .unwrap_or(0.02); // ~2% per step — rough crypto baseline
        tracing::info!(
            user = %user_id,
            "create_simulation: sigma calibration insufficient → using fallback {sigma:.4}"
        );
    }
    let _ = sigma_was_calibrated; // reserved: future telemetry on calibration quality

    let effective_initial_balance = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.initial_balance)
        .unwrap_or(request.initial_balance);
    // The envelope's `monte_carlo.iterations` is now honoured (catalog presets
    // ship e.g. 1000). Clamp it to the tier's iteration cap so the config block
    // can't silently exceed the limit we validated `request.iterations` against
    // above — and so no path can request an unbounded amount of compute.
    let effective_iterations = full_runner_config
        .as_ref()
        .map(|config| config.monte_carlo.iterations as u32)
        .unwrap_or(request.iterations)
        .clamp(1, iteration_cap);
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
    let broker_type_resolved = parse_broker_type(broker_str).unwrap_or(BrokerType::BinanceSpot);
    let contract_type = parse_contract_type(
        request
            .parameters
            .get("contract_type")
            .and_then(Value::as_str),
    );
    let chain_hint = request.parameters.get("chain").and_then(Value::as_str);
    let mut schedule = baseline_schedule(broker_type_resolved, contract_type);
    if matches!(
        broker_type_resolved,
        BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain | BrokerType::GmxV2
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
        .or_else(|| {
            request
                .parameters
                .get("slippage_bps")
                .and_then(Value::as_f64)
        });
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

    let trades_per_step = if strategy_aware_calibrated {
        // mu_strat is already net of fees + slippage (the backtest used the
        // full ExecutionCosts). Charging the MC engine's per-step trade
        // cost would subtract them again. Zero it out so the only cost
        // drag is the one already in mu.
        0.0
    } else {
        full_runner_config
            .as_ref()
            .map(|config| config.monte_carlo.trades_per_step)
            .or_else(|| {
                request
                    .parameters
                    .get("trades_per_step")
                    .and_then(Value::as_f64)
            })
            .unwrap_or(1.0)
            .clamp(0.0, 100.0)
    };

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

    // Student-t degrees of freedom for fat-tailed shocks. Default 4 (typical
    // for crypto daily returns); user may override via parameters.student_t_df.
    let student_t_df = request
        .parameters
        .get("student_t_df")
        .and_then(Value::as_f64)
        .filter(|v| *v >= 3.0)
        .unwrap_or(4.0);
    let bars_per_year_for_mc = crate::research::bars_per_year_for_timeframe(
        full_runner_config
            .as_ref()
            .map(|c| c.timeframe.as_str())
            .or_else(|| request.parameters.get("timeframe").and_then(Value::as_str))
            .unwrap_or("1h"),
    );

    let mut shock_source = ShockSource::StudentT { df: student_t_df };
    let mc = if strategy_replay_mode {
        // Strategy-replay mode requires a real bot config so we can build a
        // TradingBot and run the indicator engine against synthetic OHLC.
        let runner = full_runner_config.as_ref().ok_or_else(|| {
            err_response(
                StatusCode::BAD_REQUEST,
                "strategy_replay Monte Carlo requires a bot configuration in `parameters` (either a runner-config envelope with a nested `bot` object, or a flat bot-creation payload that includes `broker`).",
            )
        })?;
        let bot = build_trading_bot(runner).map_err(|e| {
            tracing::warn!(user = %user_id, bot_id = ?request.bot_id, error = ?e, "create_simulation: build_trading_bot failed for strategy_replay (400)");
            err_response(
                StatusCode::BAD_REQUEST,
                &format!(
                    "Could not build trading bot from configuration: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;
        let start_price = last_close_for_replay.unwrap_or(100.0);
        let mean_volume = mean_volume_for_replay.unwrap_or(rust_decimal::Decimal::from(1));
        let bars_per_path = steps.max(60);
        let symbol = runner.symbol.as_str();
        let timeframe = runner.timeframe.as_str();

        // Strategy-replay synthesises ASSET PRICE paths and then runs the
        // bot against them. So `mu_log`/`sigma_log` here MUST describe the
        // asset's natural drift + volatility (~0.02-1% per bar for crypto),
        // not the strategy's equity-curve drift (which is much smaller).
        // The catalog presets ship strategy-level mu/sigma in the envelope
        // (those are the right inputs for stochastic mode), so for replay
        // mode we always re-derive from the calibration klines we already
        // loaded above. Without this override, baked strategy-mu produces
        // a near-flat synthetic price → indicators never trigger → bot
        // stays idle → "loss / tiny gain" no matter the bot config.
        let (replay_mu, replay_sigma) = {
            let symbol_arg = runner.symbol.clone();
            let timeframe_arg = runner.timeframe.clone();
            // Reload klines lazily: we already used them above in
            // `compute_log_returns`, but those local bindings are out of
            // scope here. Loading the CSV cache is cheap relative to
            // running 100 strategy backtests below.
            let mut asset_mu = 0.0002_f64; // crypto baseline ~0.02%/bar
            let mut asset_sigma = 0.015_f64; // ~1.5%/bar
            if let Ok(kl) = load_klines_from_runner_config(runner) {
                let closes: Vec<f64> = kl
                    .iter()
                    .map(|k| k.close.to_f64().unwrap_or(0.0))
                    .filter(|v| *v > 0.0)
                    .collect();
                let lr = crate::research::compute_log_returns(&closes);
                if lr.len() >= 10 {
                    let (m, s) = mean_std(&lr);
                    asset_mu = m;
                    asset_sigma = s.abs().max(0.0005);
                }
            }
            tracing::info!(
                user = %user_id,
                symbol = %symbol_arg,
                timeframe = %timeframe_arg,
                strategy_mu = mu,
                strategy_sigma = sigma,
                asset_mu = asset_mu,
                asset_sigma = asset_sigma,
                "strategy_replay: synthesising paths from ASSET (not strategy) mu/sigma"
            );
            (asset_mu, asset_sigma)
        };

        let paths = crate::research::run_strategy_replay_mc(
            symbol,
            timeframe,
            &bot,
            effective_initial_balance,
            effective_iterations as usize,
            bars_per_path,
            start_price,
            replay_mu,
            replay_sigma,
            student_t_df,
            mean_volume,
            costs,
        );
        if paths.is_empty() {
            return Err(err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Strategy-replay Monte Carlo produced no completed paths. Try fewer iterations, more historical klines, or stochastic mode.",
            ));
        }
        aggregate_strategy_replay(&paths, effective_initial_balance, student_t_df)
    } else {
        let requested_resampling = request
            .parameters
            .get("resampling")
            .and_then(Value::as_str)
            .unwrap_or("block_bootstrap")
            .to_lowercase();
        let requested_block_len = request
            .parameters
            .get("block_length")
            .and_then(Value::as_u64)
            .map(|v| v as usize);
        shock_source = if requested_resampling == "parametric" {
            ShockSource::StudentT { df: student_t_df }
        } else {
            calibration_log_returns
                .as_deref()
                .and_then(|r| ShockSource::block_bootstrap(r, requested_block_len))
                .unwrap_or(ShockSource::StudentT { df: student_t_df })
        };
        run_monte_carlo(
            effective_initial_balance,
            effective_iterations as usize,
            steps,
            mu,
            sigma,
            costs,
            trades_per_step,
            days_per_step,
            &shock_source,
            bars_per_year_for_mc,
        )
        .ok_or_else(|| {
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Monte Carlo simulation produced no result. Check that iterations and parameters are valid.",
            )
        })?
    };
    let final_balance_avg = mc.final_avg;
    let final_balance_std = mc.final_std;
    let max_drawdown = mc.max_drawdown;
    let win_rate = mc.win_rate;
    let sharpe_ratio = mc.sharpe_ratio;
    let finals = mc.finals.clone();
    let mut analysis = monte_carlo_analysis_from_finals(
        mu,
        sigma,
        effective_initial_balance,
        final_balance_avg,
        final_balance_std,
        max_drawdown,
        win_rate,
        sharpe_ratio,
        &finals,
        effective_iterations,
        steps as f64 * days_per_step,
    );
    analysis.horizon_steps = Some(steps as u32);
    analysis.horizon_days = Some(steps as f64 * days_per_step);
    analysis.var_95 = mc.var_95;
    analysis.var_99 = mc.var_99;
    analysis.cvar_95 = mc.cvar_95;
    analysis.cvar_99 = mc.cvar_99;
    analysis.drawdown_p50 = Some(mc.drawdown_p50);
    analysis.drawdown_p95 = Some(mc.drawdown_p95);
    analysis.final_min = Some(mc.final_min);
    analysis.final_max = Some(mc.final_max);
    analysis.fat_tails = Some(mc.fat_tails);
    analysis.student_t_df = Some(student_t_df);
    if !strategy_replay_mode {
        analysis.resampling = Some(shock_source.label().to_string());
    }
    analysis.engine_mode = Some(
        if strategy_replay_mode {
            "strategy_replay"
        } else {
            "stochastic"
        }
        .to_string(),
    );
    // Buy-and-hold comparison. strategy_replay carries a full per-path B&H
    // distribution; both modes carry the historical hold reference.
    analysis.bh_avg_ending = mc.bh_final_avg;
    analysis.bh_p05_ending = mc.bh_p05;
    analysis.bh_median_ending = mc.bh_p50;
    analysis.bh_p95_ending = mc.bh_p95;
    analysis.bh_profit_probability = mc.bh_profit_prob;
    analysis.strategy_beats_hold_pct = mc.strategy_beats_hold_pct;
    analysis.bh_reference_return_pct = historical_bh_return_pct;

    let simulation_id = Uuid::new_v4();
    let created_at = Utc::now().timestamp_millis();
    let stored_parameters = monte_parameters_with_analysis(request.parameters.clone(), &analysis);
    let parameters_text =
        serde_json::to_string(&stored_parameters).map_err(|e| {
            tracing::error!(user = %user_id, bot_id = ?request.bot_id, error = ?e, "create_simulation: serialize stored_parameters failed (400)");
            err_response(
                StatusCode::BAD_REQUEST,
                &format!(
                    "Could not serialize simulation parameters: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;

    if let Some(bot_id) = request.bot_id {
        app_state
            .cassandra
            .execute_void(
                "INSERT INTO monte_carlo_simulations (user_id, bot_id, simulation_id, simulation_name, iterations, initial_balance, final_balance_avg, final_balance_std, max_drawdown, win_rate, sharpe_ratio, parameters, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    user_id,
                    bot_id,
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
                    CqlTimestamp(created_at),
                ),
                Consistency::One,
            )
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot_id = %bot_id, simulation_id = %simulation_id, error = ?e, "create_simulation: monte_carlo_simulations INSERT failed");
                err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "Failed to save simulation results to the database: {}",
                        truncate_for_user(&format!("{e:#}"), 400)
                    ),
                )
            })?;
    }

    tracing::info!(
        user = %user_id,
        bot_id = ?request.bot_id,
        simulation_id = %simulation_id,
        preview = preview_mode,
        "create_simulation: success"
    );

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        if preview_mode {
            "monte_carlo_previewed"
        } else {
            "monte_carlo_created"
        },
    )
    .await;

    let regime_filter_enabled = full_runner_config
        .as_ref()
        .map(|c| c.bot.regime_filter.enabled)
        .unwrap_or(false);
    let mut response = build_simulation_response(
        if preview_mode {
            None
        } else {
            Some(simulation_id)
        },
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
    );
    // If the underlying bot config has regime_filter enabled, MC bypasses
    // it (by design — MC measures raw strategy edge, not what the deployed
    // bot will actually trade). Surface a one-line note so the user
    // understands the discrepancy between MC numbers and live behavior.
    if regime_filter_enabled {
        response.regime_filter_note = Some(
            "This bot has regime filtering enabled. Monte Carlo simulates the raw \
             strategy on synthetic price paths and does NOT apply the regime \
             filter — actual deployed returns will differ (typically fewer trades, \
             lower variance, and periods of holding cash). Use the Backtest result \
             and Robustness Test for filter-aware numbers."
                .to_string(),
        );
    }
    Ok(Json(response).into_response())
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
        Some(row.simulation_id),
        Some(row.bot_id),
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
        datetime_from_ms(row.created_at.0),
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

/// Convert strategy-replay path results into the same `McRun` aggregate shape
/// the parametric MC produces. Lets the rest of `create_simulation` (analysis,
/// response building, persistence) work the same way regardless of mode.
fn aggregate_strategy_replay(
    paths: &[crate::research::StrategyReplayPath],
    initial_balance: f64,
    student_t_df: f64,
) -> McRun {
    let finals: Vec<f64> = paths.iter().map(|p| p.final_balance).collect();
    let drawdowns: Vec<f64> = paths.iter().map(|p| p.max_drawdown).collect();

    let final_avg = if finals.is_empty() {
        initial_balance
    } else {
        finals.iter().sum::<f64>() / finals.len() as f64
    };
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

    let max_drawdown = drawdowns.iter().copied().fold(0.0_f64, f64::max);
    let mut sorted_dd = drawdowns.clone();
    sorted_dd.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let drawdown_p50 = crate::research::percentile_sorted_lerp(&sorted_dd, 0.5).unwrap_or(0.0);
    let drawdown_p95 = crate::research::percentile_sorted_lerp(&sorted_dd, 0.95).unwrap_or(0.0);

    // Profitability rate: share of paths whose strategy ended above initial.
    let win_rate = if finals.is_empty() {
        0.0
    } else {
        finals.iter().filter(|v| **v > initial_balance).count() as f64 / finals.len() as f64
    };

    // Per-path returns and (optionally) Sharpe across paths.
    let returns: Vec<f64> = finals.iter().map(|v| (v / initial_balance) - 1.0).collect();
    let (ret_mean, ret_std) = mean_std(&returns);
    let sharpe_ratio = if ret_std > 0.0 {
        Some(ret_mean / ret_std) // unitless; one number per path, no need for √steps
    } else {
        None
    };

    let (var_95, cvar_95) = crate::research::var_cvar_on_finals(&finals, initial_balance, 0.95);
    let (var_99, cvar_99) = crate::research::var_cvar_on_finals(&finals, initial_balance, 0.99);

    let final_min = finals.iter().copied().fold(f64::INFINITY, f64::min);
    let final_max = finals.iter().copied().fold(f64::NEG_INFINITY, f64::max);

    // Buy-and-hold-on-the-same-paths distribution. Each path carries the ending
    // balance from simply holding the asset over that exact synthetic series.
    let bh_finals: Vec<f64> = paths.iter().map(|p| p.buy_hold_final_balance).collect();
    let (bh_final_avg, bh_p05, bh_p50, bh_p95, bh_profit_prob, strategy_beats_hold_pct) =
        if bh_finals.is_empty() {
            (None, None, None, None, None, None)
        } else {
            let sorted_bh = sorted_values(&bh_finals);
            let avg = bh_finals.iter().sum::<f64>() / bh_finals.len() as f64;
            let profit = bh_finals.iter().filter(|v| **v > initial_balance).count() as f64
                / bh_finals.len() as f64;
            // Pairwise: in how many paths did the strategy beat just holding.
            let beats = paths
                .iter()
                .filter(|p| p.final_balance > p.buy_hold_final_balance)
                .count() as f64
                / paths.len() as f64;
            (
                Some(avg),
                percentile_sorted(&sorted_bh, 0.05),
                percentile_sorted(&sorted_bh, 0.50),
                percentile_sorted(&sorted_bh, 0.95),
                Some(profit),
                Some(beats),
            )
        };

    McRun {
        final_avg,
        final_std,
        max_drawdown,
        win_rate,
        sharpe_ratio,
        finals,
        var_95,
        var_99,
        cvar_95,
        cvar_99,
        drawdown_p50,
        drawdown_p95,
        final_min,
        final_max,
        // Strategy-replay also uses Student-t internally for synthetic OHLC,
        // so the fat-tails marker is true here too.
        fat_tails: true,
        bh_final_avg,
        bh_p05,
        bh_p50,
        bh_p95,
        bh_profit_prob,
        strategy_beats_hold_pct,
    }
    .tagged_strategy(student_t_df)
}

impl McRun {
    /// No-op tag method just to keep the strategy-replay aggregator readable.
    /// (Engine metadata flows through `analysis.fat_tails` / `student_t_df`
    /// downstream.)
    fn tagged_strategy(self, _df: f64) -> Self {
        self
    }
}

/// Bundle of Monte Carlo outputs. Replaces the prior 6-tuple so we can keep
/// extending the result without breaking call sites.
struct McRun {
    final_avg: f64,
    final_std: f64,
    max_drawdown: f64,
    win_rate: f64,
    sharpe_ratio: Option<f64>,
    finals: Vec<f64>,
    // Tail-risk metrics (positive loss fractions; e.g. 0.20 = 20%).
    var_95: Option<f64>,
    var_99: Option<f64>,
    cvar_95: Option<f64>,
    cvar_99: Option<f64>,
    // Drawdown distribution across the iterations.
    drawdown_p50: f64,
    drawdown_p95: f64,
    // Best- and worst-case final balances.
    final_min: f64,
    final_max: f64,
    // Whether we used a Student-t (true) or normal (false) shock distribution.
    fat_tails: bool,
    // ── Buy-and-hold-on-same-paths distribution (strategy_replay only) ──
    // For each synthetic path the strategy traded, we also hold the asset and
    // record the ending balance. These summarize that B&H distribution so the
    // UI can show strategy-vs-hold like-for-like. `None` in stochastic mode.
    bh_final_avg: Option<f64>,
    bh_p05: Option<f64>,
    bh_p50: Option<f64>,
    bh_p95: Option<f64>,
    bh_profit_prob: Option<f64>,
    /// Share of paths where the strategy ended above buy-and-hold (0..1).
    strategy_beats_hold_pct: Option<f64>,
}

/// Where per-step shocks come from. Every shock has mean 0 and variance 1;
/// the path then applies `mu + sigma * z`, so calibration stays identical
/// across sources and only the *shape and ordering* of shocks differ.
enum ShockSource {
    /// Independent Student-t draws: fat tails, but calm/stormy periods never
    /// cluster, so long bad runs are too rare.
    StudentT { df: f64 },
    /// Circular block bootstrap of real standardized log returns. Contiguous
    /// blocks keep volatility clustering and short-term autocorrelation.
    BlockBootstrap { pool: Vec<f64>, block_len: usize },
}

/// Per-path position inside the current bootstrap block.
#[derive(Default)]
struct BootstrapCursor {
    idx: usize,
    left: usize,
}

/// Minimum history needed before a bootstrap is more trustworthy than a
/// parametric model.
const MIN_BOOTSTRAP_POOL: usize = 100;

impl ShockSource {
    /// Standardize `log_returns` to mean 0 / std 1 and wrap them as a pool.
    /// Returns `None` when history is too short or degenerate, so the caller
    /// can fall back to the parametric source. `block_len` defaults to
    /// round(sqrt(n)) clamped to [5, 50], never more than n/2.
    fn block_bootstrap(log_returns: &[f64], block_len: Option<usize>) -> Option<Self> {
        let n = log_returns.len();
        if n < MIN_BOOTSTRAP_POOL {
            return None;
        }
        let (mean, std) = mean_std(log_returns);
        // Tolerance, not `<= 0.0`: a constant series has std ~1e-19 from float
        // rounding, and dividing by that would blow the pool up.
        if !std.is_finite() || std < 1e-12 {
            return None;
        }
        let pool: Vec<f64> = log_returns.iter().map(|r| (r - mean) / std).collect();
        let default_len = ((n as f64).sqrt().round() as usize).clamp(5, 50);
        let block_len = block_len.unwrap_or(default_len).clamp(1, n / 2);
        Some(Self::BlockBootstrap { pool, block_len })
    }

    fn label(&self) -> &'static str {
        match self {
            Self::StudentT { .. } => "parametric",
            Self::BlockBootstrap { .. } => "block_bootstrap",
        }
    }

    fn next_shock<R: Rng + ?Sized>(&self, rng: &mut R, cursor: &mut BootstrapCursor) -> f64 {
        match self {
            Self::StudentT { df } => crate::research::student_t_sample(rng, *df),
            Self::BlockBootstrap { pool, block_len } => {
                if cursor.left == 0 {
                    cursor.idx = rng.random_range(0..pool.len());
                    cursor.left = *block_len;
                }
                let z = pool[cursor.idx];
                cursor.idx = (cursor.idx + 1) % pool.len();
                cursor.left -= 1;
                z
            }
        }
    }
}

/// Monte Carlo path simulator.
///
/// Realism over the previous version:
///
/// 1. **GBM step** — `balance *= exp(mu + sigma·z)` with `mu, sigma` calibrated
///    from log-returns. Removes the upward arithmetic-mean bias that
///    `balance *= 1 + r` had on simple-return calibration.
/// 2. **Fat tails** — `z` is drawn from a Student-t(df=4) (configurable),
///    rescaled to unit variance. Crypto returns are markedly fat-tailed; using
///    a normal underestimates tail-loss probability dramatically.
/// 3. **Discrete per-trade costs** — instead of multiplying balance by
///    `(1-rate)^trades_per_step` every step (smooth cost drag), we draw a
///    Bernoulli `trades_per_step` per step and apply the full `costs.rate`
///    deduction + `gas_cost_quote` once per simulated trade event. Better
///    matches the lumpiness of real trading.
/// 4. **8h funding intervals** — funding is no longer charged every step;
///    instead we accumulate `days_per_step` until 8h has passed, then deduct.
fn run_monte_carlo(
    initial_balance: f64,
    iterations: usize,
    steps: usize,
    mu_log: f64,
    sigma_log: f64,
    costs: ExecutionCosts,
    trades_per_step: f64,
    days_per_step: f64,
    shocks: &ShockSource,
    bars_per_year: f64,
) -> Option<McRun> {
    if iterations == 0 || steps < 2 || initial_balance <= 0.0 || sigma_log <= 0.0 {
        return None;
    }

    let trades_per_step = trades_per_step.max(0.0);
    let funding_interval_days: f64 = 8.0 / 24.0; // 8h

    // Iterations are fully independent: each owns its balance trajectory,
    // its drawdown peak, and its RNG. Rayon's work-stealing pool collects
    // (final_balance, worst_dd) pairs and we unzip afterwards. `rand::rng()`
    // returns the per-thread RNG, so we instantiate one inside each task
    // rather than sharing a single rng across threads.
    let (finals, max_drawdowns): (Vec<f64>, Vec<f64>) = (0..iterations)
        .into_par_iter()
        .map(|_| {
            let mut rng = rand::rng();
            let mut balance = initial_balance;
            let mut peak = initial_balance;
            let mut worst_dd = 0.0_f64;
            let mut funding_accum_days = 0.0_f64;
            let mut cursor = BootstrapCursor::default();

            for _ in 0..steps {
                // Unit-variance shock `z`. Either an independent Student-t draw
                // (fat tails, no clustering) or the next value from a block of
                // real standardized historical returns (fat tails AND clustering).
                // Either way sigma keeps its meaning as the per-step log-return std.
                let z = shocks.next_shock(&mut rng, &mut cursor);
                balance *= (mu_log + sigma_log * z).exp();

                // Discrete per-trade cost events. trades_per_step can be < 1
                // (probability of trading this step) or > 1 (number of trades to
                // execute this step).
                let mut remaining = trades_per_step;
                while remaining >= 1.0 {
                    balance = apply_trade_cost(balance, costs.rate, costs.gas_cost_quote, 1.0);
                    remaining -= 1.0;
                }
                if remaining > 0.0 && rng.random::<f64>() < remaining {
                    balance = apply_trade_cost(balance, costs.rate, costs.gas_cost_quote, 1.0);
                }

                // Funding charged at 8h boundaries. Accumulate days until we cross
                // the next interval, then pay one interval's worth.
                if costs.funding_bps_per_day > 0.0 && days_per_step > 0.0 {
                    funding_accum_days += days_per_step;
                    while funding_accum_days >= funding_interval_days {
                        let daily = (costs.funding_bps_per_day / 10_000.0).clamp(0.0_f64, 0.99_f64);
                        let mult = (1.0 - daily).powf(funding_interval_days);
                        balance *= mult;
                        funding_accum_days -= funding_interval_days;
                    }
                }

                balance = balance.max(1e-9);
                peak = peak.max(balance);
                if peak > 0.0 {
                    worst_dd = worst_dd.max((peak - balance) / peak);
                }
            }

            (balance, worst_dd)
        })
        .unzip();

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

    let max_drawdown = max_drawdowns.iter().copied().fold(0.0_f64, f64::max);
    let mut sorted_dd = max_drawdowns.clone();
    sorted_dd.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let drawdown_p50 = crate::research::percentile_sorted_lerp(&sorted_dd, 0.5).unwrap_or(0.0);
    let drawdown_p95 = crate::research::percentile_sorted_lerp(&sorted_dd, 0.95).unwrap_or(0.0);

    let win_count = finals.iter().filter(|v| **v > initial_balance).count();
    let win_rate = win_count as f64 / finals.len() as f64;

    let returns: Vec<f64> = finals.iter().map(|v| (v / initial_balance) - 1.0).collect();
    let (ret_mean, ret_std) = mean_std(&returns);
    // Correct annualization: the path covers `steps * days_per_step` real days,
    // so the per-step Sharpe must be scaled by sqrt(steps_per_year). Using
    // the bars_per_year derived from the underlying timeframe is more honest
    // than the previous √steps which depended on the user-supplied horizon.
    let steps_per_year = if days_per_step > 0.0 {
        365.25_f64 / days_per_step
    } else {
        bars_per_year
    };
    let sharpe_ratio = if ret_std > 0.0 {
        Some((ret_mean / ret_std) * steps_per_year.max(1.0).sqrt())
    } else {
        None
    };

    let (var_95, cvar_95) = crate::research::var_cvar_on_finals(&finals, initial_balance, 0.95);
    let (var_99, cvar_99) = crate::research::var_cvar_on_finals(&finals, initial_balance, 0.99);

    let final_min = finals.iter().copied().fold(f64::INFINITY, f64::min);
    let final_max = finals.iter().copied().fold(f64::NEG_INFINITY, f64::max);

    Some(McRun {
        final_avg,
        final_std,
        max_drawdown,
        win_rate,
        sharpe_ratio,
        finals,
        var_95,
        var_99,
        cvar_95,
        cvar_99,
        drawdown_p50,
        drawdown_p95,
        final_min,
        final_max,
        fat_tails: true,
        // Stochastic GBM mode doesn't run a per-path strategy, so there's no
        // per-path B&H distribution. The caller attaches a historical B&H
        // reference (`bh_reference_return_pct`) to the analysis instead.
        bh_final_avg: None,
        bh_p05: None,
        bh_p50: None,
        bh_p95: None,
        bh_profit_prob: None,
        strategy_beats_hold_pct: None,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_simulation_response(
    id: Option<Uuid>,
    bot_id: Option<Uuid>,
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
    let loss_rate = analysis
        .loss_rate
        .unwrap_or((1.0 - win_rate).clamp(0.0, 1.0));
    // Fallback path doesn't know the MC horizon — assume ~720 days (~2y) so the
    // summary still reads coherently. Prefer the analysis' real `horizon_days`
    // when it's available.
    let summary = analysis.summary.clone().unwrap_or_else(|| {
        summarize_monte_carlo(
            final_balance_avg,
            initial_balance,
            win_rate,
            loss_rate,
            max_drawdown,
            iterations,
            analysis.horizon_days.unwrap_or(720.0),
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
        horizon_steps: analysis.horizon_steps,
        horizon_days: analysis.horizon_days,
        outcome_histogram: analysis.outcome_histogram,
        summary,
        parameters,
        created_at,
        var_95: analysis.var_95,
        var_99: analysis.var_99,
        cvar_95: analysis.cvar_95,
        cvar_99: analysis.cvar_99,
        drawdown_p50: analysis.drawdown_p50,
        drawdown_p95: analysis.drawdown_p95,
        final_min: analysis.final_min,
        final_max: analysis.final_max,
        fat_tails: analysis.fat_tails,
        student_t_df: analysis.student_t_df,
        engine_mode: analysis.engine_mode.clone(),
        resampling: analysis.resampling.clone(),
        bh_avg_ending: analysis.bh_avg_ending,
        bh_p05_ending: analysis.bh_p05_ending,
        bh_median_ending: analysis.bh_median_ending,
        bh_p95_ending: analysis.bh_p95_ending,
        bh_profit_probability: analysis.bh_profit_probability,
        strategy_beats_hold_pct: analysis.strategy_beats_hold_pct,
        bh_reference_return_pct: analysis.bh_reference_return_pct,
        // Caller decides whether to fill this — the response builder doesn't
        // know about the request's bot config. Endpoints that have the bot
        // config in hand set this when regime_filter.enabled is true.
        regime_filter_note: None,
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
    iterations: u32,
    horizon_days: f64,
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
        // Filled in by the create_simulation handler (which knows `steps` and
        // `days_per_step`); the fallback keeps `horizon_days` consistent with
        // the summary computed just below.
        horizon_steps: None,
        horizon_days: Some(horizon_days),
        outcome_histogram: histogram(&sorted, 10),
        // Tail-risk + drawdown percentiles + engine metadata are filled in by
        // the create_simulation handler from the run-time McRun result.
        var_95: None,
        var_99: None,
        cvar_95: None,
        cvar_99: None,
        drawdown_p50: None,
        drawdown_p95: None,
        final_min: None,
        final_max: None,
        fat_tails: None,
        student_t_df: None,
        engine_mode: None,
        resampling: None,
        // B&H comparison filled in by the create_simulation handler from McRun
        // (per-path distribution) and the historical calibration window.
        bh_avg_ending: None,
        bh_p05_ending: None,
        bh_median_ending: None,
        bh_p95_ending: None,
        bh_profit_probability: None,
        strategy_beats_hold_pct: None,
        bh_reference_return_pct: None,
        summary: Some(summarize_monte_carlo(
            final_balance_avg,
            initial_balance,
            win_rate,
            loss_rate,
            max_drawdown,
            iterations,
            horizon_days,
        )),
    }
}

/// MC summary phrased the same way as `summarize_backtest`: lead with the
/// monthly gain on a $10,000 reference investment, then quote the standard
/// MC profit-probability + drawdown stats. `iterations` and `horizon_days`
/// (the real wall-clock length of a path = steps × days_per_step) make the
/// period explicit. Passing *days* here — not raw step count — is what keeps
/// the "months" figure correct on sub-daily timeframes: an 8760-step 1h path
/// is 365 days (~12 months), not 8760 days.
fn summarize_monte_carlo(
    final_balance_avg: f64,
    initial_balance: f64,
    win_rate: f64,
    loss_rate: f64,
    max_drawdown: f64,
    iterations: u32,
    horizon_days: f64,
) -> String {
    let months = (horizon_days / 30.4).max(0.1);
    let monthly_pct = if initial_balance > 0.0 && final_balance_avg > 0.0 {
        ((final_balance_avg / initial_balance).powf(1.0 / months) - 1.0) * 100.0
    } else {
        0.0
    };
    let monthly_usd_on_10k = 10_000.0_f64 * (monthly_pct / 100.0);
    let phrase_dollar = if monthly_usd_on_10k >= 0.0 {
        format!("would gain about ${monthly_usd_on_10k:+.2}/month on average")
    } else {
        format!(
            "would lose about ${:.2}/month on average",
            monthly_usd_on_10k.abs()
        )
    };
    format!(
        "Across {iterations} forward simulations over a {months:.1}-month horizon, a $10,000 starting balance {phrase_dollar} ({monthly_pct:+.2}% monthly). \
         Share of simulated paths ending positive {:.1}%, ending negative {:.1}%, worst drawdown {:.1}%.",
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

    /// Regression: the MC endpoint must honour the envelope's `monte_carlo`
    /// block (the catalog presets ship horizon_steps=8760 / iterations=1000 /
    /// trades_per_step). The old MC-local config builder dropped it, so an
    /// intended 1-year 1h projection silently ran as a 288-step (~12-day) one.
    #[test]
    fn mc_config_builder_honours_monte_carlo_envelope() {
        let params = json!({
            "symbol": "SOLUSDT",
            "timeframe": "1h",
            "bot": { "broker": "binance_spot", "symbol": "SOLUSDT", "timeframe": "1h" },
            "monte_carlo": {
                "initial_balance": 10_000.0,
                "iterations": 1000,
                "horizon_steps": 8760,
                "trades_per_step": 0.05
            }
        });
        let cfg =
            crate::api::backtest::runner_config_from_parameters(&params, "BTCUSDT", "1h", 10_000.0)
                .expect("preset-shaped params should build a runner config");
        assert_eq!(
            cfg.monte_carlo.horizon_steps, 8760,
            "horizon_steps must be lifted from the envelope"
        );
        assert_eq!(
            cfg.monte_carlo.iterations, 1000,
            "iterations must be lifted from the envelope"
        );
        assert!(
            (cfg.monte_carlo.trades_per_step - 0.05).abs() < 1e-12,
            "trades_per_step must be lifted"
        );
    }

    /// The summary's period must be derived from REAL elapsed days, not the raw
    /// step count. An 8760-step 1h path is ~12 months — not 8760 days.
    #[test]
    fn summary_horizon_is_in_real_days_not_steps() {
        // 8760 hourly bars → 365 real days → ~12 months.
        let real_days = 8760.0 * (1.0 / 24.0);
        let s = summarize_monte_carlo(12_000.0, 10_000.0, 0.6, 0.4, 0.2, 1000, real_days);
        assert!(
            s.contains("12.0-month"),
            "expected ~12-month horizon, got: {s}"
        );
        // A naive "steps as days" reading would have said ~288 months.
        assert!(!s.contains("288"), "must not treat step count as days: {s}");
    }

    // ── Block-bootstrap shock source ──

    /// Alternating calm / stormy regimes, 50 bars each: strong vol clustering.
    fn clustered_returns(n: usize) -> Vec<f64> {
        use rand::{rngs::StdRng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(7);
        (0..n)
            .map(|i| {
                let sigma = if (i / 50) % 2 == 0 { 0.005 } else { 0.04 };
                sigma * standard_normal(&mut rng)
            })
            .collect()
    }

    /// Lag-1 autocorrelation of |z|: ~0 for independent shocks, clearly
    /// positive when volatility clusters.
    fn abs_lag1_autocorr(shocks: &[f64]) -> f64 {
        let a: Vec<f64> = shocks.iter().map(|z| z.abs()).collect();
        let mean = a.iter().sum::<f64>() / a.len() as f64;
        let var: f64 = a.iter().map(|x| (x - mean).powi(2)).sum();
        let cov: f64 = a.windows(2).map(|w| (w[0] - mean) * (w[1] - mean)).sum();
        cov / var
    }

    fn draw_shocks(src: &ShockSource, n: usize) -> Vec<f64> {
        use rand::{rngs::StdRng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(42);
        let mut cursor = BootstrapCursor::default();
        (0..n).map(|_| src.next_shock(&mut rng, &mut cursor)).collect()
    }

    #[test]
    fn bootstrap_pool_is_standardized() {
        let src = ShockSource::block_bootstrap(&clustered_returns(400), None).expect("pool");
        let ShockSource::BlockBootstrap { pool, .. } = src else {
            panic!("expected bootstrap source");
        };
        let (mean, std) = mean_std(&pool);
        assert!(mean.abs() < 1e-9, "pool mean should be 0, got {mean}");
        assert!((std - 1.0).abs() < 1e-9, "pool std should be 1, got {std}");
    }

    #[test]
    fn bootstrap_rejects_short_or_flat_history() {
        assert!(ShockSource::block_bootstrap(&clustered_returns(MIN_BOOTSTRAP_POOL - 1), None).is_none());
        assert!(ShockSource::block_bootstrap(&vec![0.001; 500], None).is_none());
    }

    #[test]
    fn bootstrap_block_length_is_clamped() {
        let ShockSource::BlockBootstrap { block_len, .. } =
            ShockSource::block_bootstrap(&clustered_returns(200), Some(10_000)).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(block_len, 100, "block length must not exceed n/2");
    }

    #[test]
    fn block_bootstrap_preserves_volatility_clustering() {
        let returns = clustered_returns(2_000);
        let blocks = ShockSource::block_bootstrap(&returns, Some(50)).unwrap();
        // block_len = 1 degenerates to an i.i.d. bootstrap: same marginal
        // distribution, no ordering.
        let iid = ShockSource::block_bootstrap(&returns, Some(1)).unwrap();
        let ac_blocks = abs_lag1_autocorr(&draw_shocks(&blocks, 20_000));
        let ac_iid = abs_lag1_autocorr(&draw_shocks(&iid, 20_000));
        assert!(ac_iid.abs() < 0.05, "iid shocks should not cluster, got {ac_iid}");
        assert!(
            ac_blocks > ac_iid + 0.3,
            "block bootstrap should cluster volatility: blocks={ac_blocks}, iid={ac_iid}"
        );
    }

    #[test]
    fn run_monte_carlo_accepts_both_shock_sources() {
        let costs = ExecutionCosts::from_bps(0.0, 0.0);
        let boot = ShockSource::block_bootstrap(&clustered_returns(400), None).unwrap();
        let param = ShockSource::StudentT { df: 4.0 };
        for src in [&boot, &param] {
            let run = run_monte_carlo(10_000.0, 200, 100, 0.0, 0.01, costs, 0.0, 1.0, src, 365.0)
                .expect("run");
            assert_eq!(run.finals.len(), 200);
            assert!(run.finals.iter().all(|f| f.is_finite() && *f > 0.0));
        }
    }
}
