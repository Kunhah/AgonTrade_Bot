use axum::{
    extract::{Extension, State},
    http::{HeaderMap, StatusCode},
    response::Json,
};
use chrono::Utc;
use redis::AsyncCommands;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::warn;
use uuid::Uuid;

use super::{lead_scoring, AppState};
use crate::api::auth::persist_refresh_token;
use crate::database::cassandra_helpers::to_cassandra_decimal;
use crate::security::auth::{generate_jwt_token, TierLimits, UserInfo, UserTier};
use crate::security::crypto::hash_password_secure;
use crate::utils::validation::{validate_email, validate_password, validate_username};

#[derive(Debug, scylla::DeserializeRow)]
struct CountRow {
    count: i64,
}

#[derive(Debug, Serialize)]
pub struct FreeTierLimits {
    pub tier_name: String,
    pub active_bots: u32,
    pub api_calls_per_day: u32,
    pub backtests_per_day: u32,
    pub copy_trading_wallets: u32,
    pub limit_orders: u32,
    pub dca_strategies: u32,
    pub sniper_configs: u32,
    pub performance_fee_bps: u16,
    pub monthly_volume_cap_usd: Option<f64>,
    pub billing_options: Vec<String>,
    pub billing_option_details: Value,
    pub features: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct FreeTierRegisterRequest {
    pub email: String,
    pub password: String,
    pub username: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct FreeTierRegisterResponse {
    pub user_id: String,
    pub username: String,
    pub email: String,
    pub tier: String,
    pub access_token: String,
    pub refresh_token: String,
}

pub async fn get_free_tier_info() -> Json<FreeTierLimits> {
    // Limits MUST match the pricing page (Frontend home.rs) and TierLimits::for_tier.
    Json(FreeTierLimits {
        tier_name: "Starter".to_string(),
        active_bots: 3,
        api_calls_per_day: 50,
        backtests_per_day: 10,
        copy_trading_wallets: 0,
        limit_orders: 1,
        dca_strategies: 1,
        sniper_configs: 0,
        performance_fee_bps: 0,
        monthly_volume_cap_usd: Some(10000.0),
        billing_options: vec!["none".to_string()],
        billing_option_details: json!({
            "none": {
                "label": "No billing by default",
                "description": "Starter accounts are not billed until they are upgraded."
            }
        }),
        features: vec![
            "3 active trading bots".to_string(),
            "Basic market data".to_string(),
            "Manual trading".to_string(),
            "Limited backtesting".to_string(),
            "1 active limit order".to_string(),
            "1 DCA strategy".to_string(),
            "Public swap endpoints".to_string(),
        ],
    })
}

pub async fn get_all_tiers_info() -> Json<Value> {
    Json(json!({
        "capabilities_matrix": tier_capabilities_matrix(),
        "tiers": [
            {
                "name": "Starter",
                "price_usd": "Volume percentage",
                "active_bots": 3,
                "api_calls_per_day": 50,
                "backtests_per_day": 10,
                "copy_trading_wallets": 0,
                "limit_orders": 1,
                "dca_strategies": 1,
                "sniper_configs": 0,
                "performance_fee_bps": 0,
                "monthly_volume_cap_usd": 10000.0,
                "billing_options": ["none"],
                "billing_option_details": {
                    "none": {
                        "label": "No billing by default",
                        "description": "Starter accounts are not billed until upgraded."
                    }
                }
            },
            {
                "name": "Basic",
                "price_usd": 14.70,
                "active_bots": 6,
                "api_calls_per_day": 800,
                "backtests_per_day": 25,
                "copy_trading_wallets": 1,
                "limit_orders": 4,
                "dca_strategies": 2,
                "sniper_configs": 1,
                "performance_fee_bps": 20,
                "monthly_volume_cap_usd": 25000.0,
                "billing_options": ["monthly", "performance_tiered"],
                "billing_option_details": {
                    "monthly": {
                        "label": "Monthly Subscription",
                        "description": "Fixed monthly price."
                    },
                    "performance_tiered": {
                        "label": "Volume Percentage",
                        "description": "Pay 0.20% of trade volume."
                    }
                }
            },
            {
                "name": "Pro",
                "price_usd": 34.70,
                "active_bots": 15,
                "api_calls_per_day": 8000,
                "backtests_per_day": 100,
                "copy_trading_wallets": 4,
                "limit_orders": 16,
                "dca_strategies": 8,
                "sniper_configs": 2,
                "performance_fee_bps": 15,
                "monthly_volume_cap_usd": 100000.0,
                "billing_options": ["monthly", "performance_tiered"],
                "billing_option_details": {
                    "monthly": {
                        "label": "Monthly Subscription",
                        "description": "Fixed monthly price."
                    },
                    "performance_tiered": {
                        "label": "Volume Percentage",
                        "description": "Pay 0.15% of trade volume."
                    }
                }
            },
            {
                "name": "Advanced",
                "price_usd": 69.70,
                "active_bots": 40,
                "api_calls_per_day": 40000,
                "backtests_per_day": 250,
                "copy_trading_wallets": 8,
                "limit_orders": 40,
                "dca_strategies": 20,
                "sniper_configs": 4,
                "performance_fee_bps": 10,
                "monthly_volume_cap_usd": 250000.0,
                "billing_options": ["monthly", "performance_tiered"],
                "billing_option_details": {
                    "monthly": {
                        "label": "Monthly Subscription",
                        "description": "Fixed monthly price."
                    },
                    "performance_tiered": {
                        "label": "Volume Percentage",
                        "description": "Pay 0.10% of trade volume."
                    }
                }
            },
            {
                "name": "VIP",
                "price_usd": 99.70,
                "active_bots": 75,
                "api_calls_per_day": 150000,
                "backtests_per_day": 1000,
                "copy_trading_wallets": 20,
                "limit_orders": 150,
                "dca_strategies": 80,
                "sniper_configs": 8,
                "performance_fee_bps": 6,
                "monthly_volume_cap_usd": 750000.0,
                "billing_options": ["monthly", "performance_tiered"],
                "billing_option_details": {
                    "monthly": {
                        "label": "Monthly Subscription",
                        "description": "Fixed monthly price."
                    },
                    "performance_tiered": {
                        "label": "Volume Percentage",
                        "description": "Pay 0.06% of trade volume."
                    }
                }
            },
            {
                "name": "Fund",
                "price_usd": 169.70,
                "active_bots": "Unlimited",
                "api_calls_per_day": 500000,
                "backtests_per_day": 5000,
                "copy_trading_wallets": 100,
                "limit_orders": 500,
                "dca_strategies": 200,
                "sniper_configs": 20,
                "performance_fee_bps": 3,
                "monthly_volume_cap_usd": 1000000.0,
                "billing_options": ["monthly", "performance_tiered"],
                "billing_option_details": {
                    "monthly": {
                        "label": "Monthly Subscription",
                        "description": "Fixed monthly price."
                    },
                    "performance_tiered": {
                        "label": "Volume Percentage",
                        "description": "Pay 0.03% of trade volume."
                    }
                }
            },
            {
                "name": "Enterprise",
                "price_usd": "Contact Sales",
                "active_bots": "Custom",
                "api_calls_per_day": "Custom",
                "backtests_per_day": "Custom",
                "copy_trading_wallets": "Custom",
                "limit_orders": "Custom",
                "dca_strategies": "Custom",
                "sniper_configs": "Custom",
                "billing_options": ["enterprise_custom", "performance_custom", "hybrid"],
                "billing_option_details": {
                    "enterprise_custom": {
                        "label": "Custom Billing Terms",
                        "description": "Negotiated monthly and/or volume-fee terms."
                    },
                    "performance_custom": {
                        "label": "Negotiated Volume",
                        "description": "Negotiated volume fee, typically in the 0.01% to 0.10% range."
                    },
                    "hybrid": {
                        "label": "Hybrid Billing",
                        "description": "Combination of monthly + negotiated volume percentage."
                    }
                },
                "negotiated_volume_fee_bps_range": { "min": 1, "max": 10 },
                "hybrid_billing_supported": true,
                "infrastructure_options": [
                    "Custom infrastructure",
                    "Private RPC (optional)",
                    "Dedicated execution"
                ],
                "features": [
                    "Custom infrastructure",
                    "Private RPC option",
                    "Dedicated execution stack",
                    "Negotiated 0.01% to 0.10% volume fee",
                    "Optional hybrid monthly + volume fee"
                ],
                "billing_note": "Enterprise pricing, limits, infra, and billing are negotiated per account and configured by admins."
            }
        ]
    }))
}

pub async fn get_tier_capabilities_matrix() -> Json<Value> {
    Json(tier_capabilities_matrix())
}

/// Per-user feature availability. The frontend reads this once and uses it to
/// show a feature as usable, or as locked-with-an-upgrade-badge — the single
/// source of truth so the UI never hardcodes a tier gate that could drift from
/// the backend.
///
/// Locked features are returned *visible* (not hidden): a user who can see what
/// they'd get by upgrading converts; a hidden feature just looks absent.
pub async fn get_my_features(Extension(user): Extension<UserInfo>) -> Json<Value> {
    use crate::security::feature_gate::{
        allows, arbitrage_strategy_cap, options_position_cap, Feature,
    };

    let tier = user.tier;
    let feature = |f: Feature| {
        json!({
            "available": allows(&tier, f),
            "required_tier": f.min_tier().display_name().to_lowercase(),
            "label": f.label(),
        })
    };
    // Capacity features: available to everyone, the number scales with tier.
    // `None` cap renders as `null` = unlimited.
    let capacity = |label: &str, cap: Option<u32>| {
        json!({
            "available": true,
            "required_tier": "starter",
            "label": label,
            "limit": cap,
        })
    };

    Json(json!({
        "tier": tier.display_name(),
        "features": {
            "inbound_webhooks": feature(Feature::InboundWebhooks),
            "market_triggers": feature(Feature::MarketTriggers),
            "trade_triggers": feature(Feature::TradeTriggers),
            // Options and arbitrage are available on every tier; capacity scales.
            "options_trading": capacity("Options trading", options_position_cap(&tier)),
            "arbitrage": capacity("Arbitrage strategies", arbitrage_strategy_cap(&tier)),
            // The scanner is available to everyone; what scales with tier is how
            // many markets one scan can cover.
            "market_scanner": {
                "available": true,
                "required_tier": "starter",
                "label": "Market scanner",
            },
            // A trial is available only to a brand-new free account. `/api/trial/status`
            // is the authority; this is just a hint for the nav.
            "free_trial": {
                "available": matches!(tier, UserTier::Free),
                "required_tier": "starter",
                "label": "Free Pro trial",
            },
            // Overage is relief, not a locked feature — available to anyone on a
            // volume-capped plan.
            "volume_overage": {
                "available": true,
                "required_tier": "basic",
                "label": "Volume overage",
            },
        },
    }))
}

fn tier_capabilities_matrix() -> Value {
    json!({
        "dimensions": [
            "strategy_access",
            "execution_priority",
            "risk_controls",
            "research_depth",
            "alpha_access"
        ],
        "tiers": [
            {
                "name": "Starter",
                "performance_fee_bps": 0,
                "strategy_access": {
                    "live": ["Core strategies (trend + mean reversion)", "Basic parameter controls"],
                    "roadmap": ["Strategy stacking", "Custom indicator builder"]
                },
                "execution_priority": {
                    "live": ["Standard execution lane", "Standard routing"],
                    "roadmap": ["Priority routing", "Private RPC"]
                },
                "risk_controls": {
                    "live": ["Basic stop-loss", "Basic DCA controls"],
                    "roadmap": ["Portfolio-level guardrails", "Equity curve protection"]
                },
                "research_depth": {
                    "live": ["Limited backtests and Monte Carlo", "Single-run backtest mode"],
                    "roadmap": ["Walk-forward analysis", "Advanced optimization"]
                },
                "alpha_access": {
                    "live": ["Public signal pool"],
                    "roadmap": ["Early alpha bucket", "Private signal feed"]
                }
            },
            {
                "name": "Basic",
                "performance_fee_bps": 20,
                "strategy_access": {
                    "live": ["All core strategies", "Limited strategy stacking"],
                    "roadmap": ["Cross-pair strategies", "Custom strategy uploads"]
                },
                "execution_priority": {
                    "live": ["Improved routing priority over Starter"],
                    "roadmap": ["Mempool-aware execution", "Dedicated lane"]
                },
                "risk_controls": {
                    "live": ["Portfolio stop", "Drawdown guard"],
                    "roadmap": ["Volatility-adjusted sizing", "Correlation hedging"]
                },
                "research_depth": {
                    "live": ["Higher simulation/backtest depth", "Limited parameter search"],
                    "roadmap": ["Walk-forward analysis", "Massive simulation batches"]
                },
                "alpha_access": {
                    "live": ["Standard alpha feed"],
                    "roadmap": ["Early signal bucket", "Pre-release strategies"]
                }
            },
            {
                "name": "Pro",
                "performance_fee_bps": 15,
                "strategy_access": {
                    "live": ["Advanced strategy set", "Expanded stacking and tuning"],
                    "roadmap": ["Custom strategy upload pipeline"]
                },
                "execution_priority": {
                    "live": ["High-priority routing"],
                    "roadmap": ["Dedicated execution lane"]
                },
                "risk_controls": {
                    "live": ["Dynamic sizing controls", "Equity protection primitives"],
                    "roadmap": ["Full VaR and allocator automation"]
                },
                "research_depth": {
                    "live": ["Walk-forward enabled", "Deeper parameter search and run limits"],
                    "roadmap": ["Regime modeling and strategy blending"]
                },
                "alpha_access": {
                    "live": ["Early signal bucket"],
                    "roadmap": ["Private alpha feed"]
                }
            },
            {
                "name": "Advanced",
                "performance_fee_bps": 10,
                "strategy_access": {
                    "live": ["All standard strategies", "Expanded multi-market controls"],
                    "roadmap": ["Arbitrage modules", "Restricted custom uploads"]
                },
                "execution_priority": {
                    "live": ["Very high routing priority", "MEV-aware execution", "Slippage minimization engine"],
                    "roadmap": ["Private RPC lane"]
                },
                "risk_controls": {
                    "live": ["Advanced portfolio protection controls"],
                    "roadmap": ["Correlation hedging automation", "Capital allocator"]
                },
                "research_depth": {
                    "live": ["Large simulation budget", "Advanced optimization depth"],
                    "roadmap": ["Automated strategy blending"]
                },
                "alpha_access": {
                    "live": ["Priority signal queue"],
                    "roadmap": ["Beta alpha pool"]
                }
            },
            {
                "name": "VIP",
                "performance_fee_bps": 6,
                "strategy_access": {
                    "live": ["Priority access to advanced and experimental strategy set"],
                    "roadmap": ["Marketplace and model fine-tuning workflows"]
                },
                "execution_priority": {
                    "live": ["Top routing priority", "Fastest signal dispatch", "MEV-aware execution", "Slippage minimization engine"],
                    "roadmap": ["Dedicated lane and custom execution tuning"]
                },
                "risk_controls": {
                    "live": ["Highest-tier risk controls and custom constraints"],
                    "roadmap": ["Full automated capital allocator"]
                },
                "research_depth": {
                    "live": ["Highest standard research depth for retail tiers"],
                    "roadmap": ["Direct model-training surface"]
                },
                "alpha_access": {
                    "live": ["First access to new alpha cohorts"],
                    "roadmap": ["Private alpha governance workflows"]
                }
            },
            {
                "name": "Enterprise",
                "performance_fee_bps": "Negotiated (typically 1-10 bps)",
                "strategy_access": {
                    "live": ["Custom strategy policy", "Custom limits and controls"],
                    "roadmap": []
                },
                "execution_priority": {
                    "live": ["Dedicated execution", "Optional private RPC", "Custom infra"],
                    "roadmap": []
                },
                "risk_controls": {
                    "live": ["Custom risk mandates and hard limits"],
                    "roadmap": []
                },
                "research_depth": {
                    "live": ["Custom research quotas and workflows"],
                    "roadmap": []
                },
                "alpha_access": {
                    "live": ["Negotiated alpha access model"],
                    "roadmap": []
                }
            }
        ]
    })
}

pub async fn register_free_tier(
    headers: HeaderMap,
    State(state): State<AppState>,
    Json(request): Json<FreeTierRegisterRequest>,
) -> Result<Json<FreeTierRegisterResponse>, StatusCode> {
    let email = request.email.trim().to_lowercase();
    if !validate_email(&email) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Err(_) = validate_password(&request.password) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let requested_username = request
        .username
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let username = resolve_registration_username(&state, requested_username, &email).await?;

    let email_exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE email = $1")
        .bind(&email)
        .fetch_optional(&state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if email_exists.is_some() {
        return Err(StatusCode::CONFLICT);
    }

    let password_hash =
        hash_password_secure(&request.password).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let user_id = Uuid::new_v4();

    sqlx::query(
        r#"
        INSERT INTO users (id, username, password_hash, email, tier, billing_model, payment_mode, default_payment_method, allowed_payment_methods, performance_fee_bps, enterprise_config, is_active, email_verified, created_at, updated_at)
        VALUES ($1, $2, $3, $4, 0, 'none', 'none', 'none', '[]'::jsonb, 0, NULL, TRUE, FALSE, NOW(), NOW())
        "#,
    )
    .bind(user_id)
    .bind(&username)
    .bind(password_hash)
    .bind(Some(email.clone()))
    .execute(&state.pg_pool)
    .await
    .map_err(|err| {
        if let Some(db_err) = err.as_database_error() {
            if let Some(code) = db_err.code() {
                if code == "23505" {
                    return StatusCode::CONFLICT;
                }
            }
        }
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    lead_scoring::track_user_event_best_effort(
        &state,
        user_id,
        Some(email.clone()),
        Some("starter".to_string()),
        "account_created",
    )
    .await;
    lead_scoring::track_user_event_best_effort(
        &state,
        user_id,
        Some(email.clone()),
        Some("starter".to_string()),
        "starter_tier_enrolled",
    )
    .await;

    if provision_starter_bot(&state, user_id).await.is_err() {
        cleanup_failed_registration(&state, user_id).await;
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    let tokens = match generate_jwt_token(user_id, &username, UserTier::Free) {
        Ok(tokens) => tokens,
        Err(_) => {
            cleanup_failed_registration(&state, user_id).await;
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    if persist_refresh_token(&state, user_id, &tokens.refresh_token, &headers)
        .await
        .is_err()
    {
        cleanup_failed_registration(&state, user_id).await;
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    // Attribute this signup to a QR campaign if the visitor arrived via a
    // tracked scan (qr_ref cookie). Best-effort; never fails registration.
    crate::api::qr_codes::record_conversion_from_cookie(&state, &headers, user_id).await;

    Ok(Json(FreeTierRegisterResponse {
        user_id: user_id.to_string(),
        username,
        email,
        tier: "Starter".to_string(),
        access_token: tokens.access_token,
        refresh_token: tokens.refresh_token,
    }))
}

async fn cleanup_failed_registration(state: &AppState, user_id: Uuid) {
    let _ = state
        .cassandra
        .execute_void(
            "DELETE FROM trading_bots WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await;
    if let Err(err) = sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&state.pg_pool)
        .await
    {
        warn!(
            user_id = %user_id,
            error = %err,
            "failed to remove user after registration error"
        );
    }
}

async fn resolve_registration_username(
    state: &AppState,
    requested_username: Option<String>,
    email: &str,
) -> Result<String, StatusCode> {
    if let Some(username) = requested_username {
        if !validate_username(&username) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE username = $1")
            .bind(&username)
            .fetch_optional(&state.pg_pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if exists.is_some() {
            return Err(StatusCode::CONFLICT);
        }
        return Ok(username);
    }

    let local_part = email.split('@').next().unwrap_or("starter");
    let mut base: String = local_part
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
        .collect();
    if base.len() < 3 {
        base.push_str("starter");
    }
    if base.len() > 24 {
        base.truncate(24);
    }
    if !validate_username(&base) {
        base = "starter_user".to_string();
    }

    for suffix in 0..1000 {
        let candidate = if suffix == 0 {
            base.clone()
        } else {
            let mut value = format!("{}_{}", base, suffix);
            if value.len() > 30 {
                value.truncate(30);
            }
            value
        };
        if !validate_username(&candidate) {
            continue;
        }
        let exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE username = $1")
            .bind(&candidate)
            .fetch_optional(&state.pg_pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if exists.is_none() {
            return Ok(candidate);
        }
    }

    Err(StatusCode::CONFLICT)
}

#[derive(scylla::SerializeRow)]
struct StarterBotInsertParams<'a> {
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
    created_at: scylla::value::CqlTimestamp,
    updated_at: scylla::value::CqlTimestamp,
    // Cassandra normalizes unquoted identifiers to lowercase, so `isVolumeBased`
    // in the schema becomes `isvolumebased` in the prepared-statement metadata.
    // Field name MUST match exactly for scylla's by-name SerializeRow.
    isvolumebased: bool,
    is_active: bool,
}

async fn provision_starter_bot(state: &AppState, user_id: Uuid) -> Result<(), StatusCode> {
    let bot_id = Uuid::new_v4();
    let now_ms = Utc::now().timestamp_millis();
    let symbol = "BTCUSDT";
    let params = StarterBotInsertParams {
        id: bot_id,
        user_id,
        bot_id,
        strategy_id: None,
        org_id: None,
        name: "Starter Copy Strategy",
        broker: "binance_spot",
        symbol,
        watchlist: Some(vec![symbol.to_string()]),
        only_best_signal: false,
        is_minimal: true,
        // Paper by default — a brand-new user should never be put live without
        // an explicit, acknowledged opt-in. In paper mode the starter bot runs
        // immediately with no broker keys (simulated fills), giving a working
        // first-run instead of FAILED "no credentials" rows. The user switches
        // to live from the bot details page, which enforces the risk gate.
        simulation_mode: true,
        sensitivity_buy: to_cassandra_decimal(&Decimal::ONE)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        sensitivity_sell: to_cassandra_decimal(&Decimal::ONE)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        threshold: to_cassandra_decimal(&Decimal::new(95, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        quantity: to_cassandra_decimal(&Decimal::new(1, 3))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        position_sizing_mode: "fixed_quantity",
        balance_allocation_pct: None,
        risk_per_trade_pct: None,
        stop_loss_partial: to_cassandra_decimal(&Decimal::new(5, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_lower_half_average: to_cassandra_decimal(&Decimal::new(5, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_last: to_cassandra_decimal(&Decimal::new(5, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_start: to_cassandra_decimal(&Decimal::new(2, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_end: to_cassandra_decimal(&Decimal::new(1, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_partial: to_cassandra_decimal(&Decimal::new(1, 1))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_lower_half_average: to_cassandra_decimal(&Decimal::new(15, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_last: to_cassandra_decimal(&Decimal::new(2, 1))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_start: to_cassandra_decimal(&Decimal::new(5, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_end: to_cassandra_decimal(&Decimal::new(3, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ema_short_period: 55,
        ema_long_period: 200,
        bollinger_period: 250,
        signal_period: 9,
        tenkan_period: 9,
        kijun_period: 26,
        senkou_span_b_period: 52,
        chikou_span_period: 26,
        ema_exponent: to_cassandra_decimal(&Decimal::ONE)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        bollinger_exponent: to_cassandra_decimal(&Decimal::new(115, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        macd_exponent: to_cassandra_decimal(&Decimal::new(125, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        rsi_exponent: to_cassandra_decimal(&Decimal::new(115, 2))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        vwap_exponent: to_cassandra_decimal(&Decimal::new(3, 0))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ichimoku_exponent: to_cassandra_decimal(&Decimal::new(15, 1))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        selling_exponent: to_cassandra_decimal(&Decimal::new(25, 1))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        api_key_encrypted: None,
        secret_key_encrypted: None,
        passphrase_encrypted: None,
        credential_id: None,
        timeframe: "1m",
        leverage: None,
        margin_type: None,
        position_side: None,
        indicator_config: None,
        profit: to_cassandra_decimal(&Decimal::ZERO)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        total_trades: 0,
        winning_trades: 0,
        created_at: scylla::value::CqlTimestamp(now_ms),
        updated_at: scylla::value::CqlTimestamp(now_ms),
        isvolumebased: false,
        is_active: true,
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
            created_at, updated_at, isVolumeBased, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    state
        .cassandra
        .execute_void(insert_q, params, Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        state,
        user_id,
        None,
        Some("starter".to_string()),
        "bot_created",
    )
    .await;

    Ok(())
}

pub async fn get_free_tier_usage(
    State(state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Json<Value> {
    let user_id = match Uuid::parse_str(&user.id) {
        Ok(id) => id,
        Err(_) => {
            return Json(json!({
                "error": "Invalid user id in token"
            }));
        }
    };

    let tier = user.tier;
    let limits = state
        .auth_service
        .get_effective_limits_for_user(user_id)
        .await
        .map(|(_, limits)| limits)
        .unwrap_or_else(|_| TierLimits::for_tier(&tier));
    let today_date = chrono::Utc::now().date_naive();
    let today = today_date.format("%Y-%m-%d").to_string();
    let cache_key = format!("usage:snapshot:{}:{}", user_id, today);

    if let Ok(mut conn) = state.auth_service.valkey.get_conn().await {
        if let Ok(Some(cached)) = conn.get::<_, Option<String>>(&cache_key).await {
            if let Ok(payload) = serde_json::from_str::<Value>(&cached) {
                return Json(payload);
            }
        }
    }

    let active_bot_rows: Vec<CountRow> = state
        .cassandra
        .execute_typed(
            "SELECT COUNT(*) as count FROM trading_bots WHERE user_id = ? AND is_active = true ALLOW FILTERING",
            (user_id,),
            Consistency::Quorum,
        )
        .await
        .unwrap_or_default();
    let active_bot_count = active_bot_rows.first().map(|row| row.count).unwrap_or(0) as i32;

    let mut usage_map: std::collections::HashMap<String, i32> = std::collections::HashMap::new();
    let tracked_actions = [
        "api_calls_per_day",
        "backtests",
        "copy_trading_wallets",
        "active_limit_orders",
        "active_dca_strategies",
        "active_sniper_configs",
        "buy_trade",
        "sell_trade",
        // Every remaining metered action, so the panel accounts for the whole tier rather
        // than a subset. All of these are already enforced by `check_rate_limit`; leaving
        // them off the snapshot meant a user could hit a wall the UI never warned about.
        "monte_carlo_simulations",
        "get_market_data",
        "websocket_connections",
        "portfolio_sources",
        "ml_train",
        "ml_predict",
    ];
    for action in tracked_actions {
        let count = state
            .auth_service
            .rate_limit_cache
            .get_current_count(&user_id, action, 86_400)
            .await
            .unwrap_or(0);
        usage_map.insert(action.to_string(), count as i32);
    }

    // Connected exchanges: a concurrent cap, not a daily counter — `in_use` is the number
    // of distinct brokers with an active credential right now.
    let exchange_status =
        crate::security::exchange_cap::status_for_user(&state.pg_pool, user_id, tier.clone())
            .await
            .ok();

    // Uploaded research datasets: also concurrent (count of rows the user holds).
    let (max_datasets, _) = crate::api::research_data::dataset_caps_for_tier(&tier);
    let dataset_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM user_datasets WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(&state.pg_pool)
            .await
            .unwrap_or(0);

    // Monthly traded notional. This is the headline number on the pricing page and the one
    // limit with its own (rolling 30-day) window, so it carries its own reset timestamp
    // rather than sharing the daily one. Cap resolution goes through the same helpers the
    // trade path enforces with, so the panel can never disagree with what actually blocks
    // an order (per-user `amount_tradeable` override, volume add-ons, enterprise = no cap).
    let volume = match crate::api::trading::load_user_billing_snapshot(&state.pg_pool, user_id)
        .await
    {
        Ok(snapshot) => {
            let enforced = crate::api::trading::should_enforce_monthly_trade_volume_cap(&snapshot);
            let cap = if enforced {
                crate::api::trading::monthly_volume_cap_for_snapshot(&snapshot)
            } else {
                None
            };
            Some((
                snapshot.amount_traded,
                cap,
                snapshot.reset_timestamp,
                enforced,
            ))
        }
        Err(_) => None,
    };

    lead_scoring::track_user_event_best_effort(
        &state,
        user_id,
        None,
        Some(tier_label(&tier).to_string()),
        "usage_snapshot",
    )
    .await;

    let tier_name = tier_label(&tier);
    let resets_at = chrono::Utc::now()
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .map(|dt| dt + chrono::Duration::days(1))
        .map(|dt| format!("{}Z", dt.format("%Y-%m-%dT%H:%M:%S")))
        .unwrap_or_else(|| "unknown".to_string());

    // Each entry carries a `window`, because the three kinds of limit reset differently and
    // a single page-level "resets at" line was wrong for two of them:
    //   * "daily"    — a rolling 24h counter, reset time is the top-level `resets_at`
    //   * "monthly"  — the traded-volume window, reset time is `volume_resets_at`
    //   * "concurrent" — a standing cap (bots, exchanges, datasets). Never resets; it frees
    //     up when the user deletes something. Clients must not print a reset date for these.
    let daily =
        |used: i32, limit: u32| json!({ "used": used, "limit": limit as i32, "window": "daily" });
    let concurrent =
        |used: i32, limit: i64| json!({ "used": used, "limit": limit, "window": "concurrent" });

    let mut usage = json!({
        "active_bots": concurrent(active_bot_count, limits.active_bots as i64),
        "api_calls_today": daily(usage_map.get("api_calls_per_day").copied().unwrap_or(0), limits.api_calls_per_day),
        "backtests_today": daily(usage_map.get("backtests").copied().unwrap_or(0), limits.backtests),
        "monte_carlo_today": daily(usage_map.get("monte_carlo_simulations").copied().unwrap_or(0), limits.monte_carlo_simulations),
        "market_data_today": daily(usage_map.get("get_market_data").copied().unwrap_or(0), limits.get_market_data),
        "websocket_connections": daily(usage_map.get("websocket_connections").copied().unwrap_or(0), limits.websocket_connections),
        "copy_trading_wallets": daily(usage_map.get("copy_trading_wallets").copied().unwrap_or(0), limits.copy_trading_wallets),
        "limit_orders": daily(usage_map.get("active_limit_orders").copied().unwrap_or(0), limits.active_limit_orders),
        "dca_strategies": daily(usage_map.get("active_dca_strategies").copied().unwrap_or(0), limits.active_dca_strategies),
        "sniper_configs": daily(usage_map.get("active_sniper_configs").copied().unwrap_or(0), limits.active_sniper_configs),
        "portfolio_sources": daily(usage_map.get("portfolio_sources").copied().unwrap_or(0), limits.portfolio_sources),
        "ml_train_today": daily(usage_map.get("ml_train").copied().unwrap_or(0), limits.ml_train),
        "ml_predict_today": daily(usage_map.get("ml_predict").copied().unwrap_or(0), limits.ml_predict),
        "trading_calls": daily(
            usage_map.get("buy_trade").copied().unwrap_or(0) + usage_map.get("sell_trade").copied().unwrap_or(0),
            limits.trading_calls_per_day,
        ),
        "datasets": concurrent(dataset_count as i32, max_datasets),
    });

    if let Some(status) = exchange_status.as_ref() {
        usage["exchanges"] = concurrent(status.in_use as i32, status.cap as i64);
    }

    // Volume is a money amount, not a count, so it ships as `used_usd`/`limit_usd` under its
    // own key rather than being squeezed into the integer `used`/`limit` shape. A `None` cap
    // means genuinely uncapped (enterprise billing or tier 6+) — reported as `null`, which
    // clients render as "unlimited", NOT as zero remaining.
    let mut volume_resets_at = Value::Null;
    if let Some((traded, cap, reset_at, enforced)) = volume {
        volume_resets_at = json!(reset_at.format("%Y-%m-%dT%H:%M:%SZ").to_string());
        // Warn before the wall, not just at it. `approaching_limit` flips at 80%
        // so the panel can prompt the user to enable overage or upgrade before a
        // bot is blocked mid-position rather than after.
        let pct_used = cap.and_then(|cap| {
            if cap > Decimal::ZERO {
                (traded / cap).to_string().parse::<f64>().ok()
            } else {
                None
            }
        });
        usage["monthly_volume_usd"] = json!({
            "used_usd": traded.to_string(),
            "limit_usd": cap.map(|c| c.to_string()),
            "enforced": enforced,
            "pct_used": pct_used,
            "approaching_limit": pct_used.map(|p| p >= 0.8).unwrap_or(false),
            "window": "monthly",
        });
    }

    let payload = json!({
        "tier": tier_name,
        "usage_date": today,
        "usage": usage,
        "resets_at": resets_at,
        "volume_resets_at": volume_resets_at,
    });

    if let Ok(mut conn) = state.auth_service.valkey.get_conn().await {
        let _: redis::RedisResult<()> = conn.set_ex(&cache_key, payload.to_string(), 15_u64).await;
    }

    Json(payload)
}

fn tier_label(tier: &UserTier) -> &'static str {
    match tier {
        UserTier::Free => "Starter",
        UserTier::Basic => "Basic",
        UserTier::Pro => "Pro",
        UserTier::Advanced => "Advanced",
        UserTier::VIP => "VIP",
        UserTier::Fund => "Fund",
        UserTier::Enterprise => "Enterprise",
    }
}
