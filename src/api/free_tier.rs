use axum::{
    extract::State,
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use super::AppState;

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
    pub swap_fee_bps: u16,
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
    pub email: String,
    pub tier: String,
    pub access_token: String,
    pub refresh_token: String,
}

pub async fn get_free_tier_info() -> Json<FreeTierLimits> {
    Json(FreeTierLimits {
        tier_name: "Free".to_string(),
        active_bots: 1,
        api_calls_per_day: 100,
        backtests_per_day: 5,
        copy_trading_wallets: 1,
        limit_orders: 3,
        dca_strategies: 1,
        sniper_configs: 0,
        swap_fee_bps: 97,
        features: vec![
            "1 active trading bot".to_string(),
            "Basic market data".to_string(),
            "Manual trading".to_string(),
            "Limited backtesting".to_string(),
            "1 copy trading wallet".to_string(),
            "3 active limit orders".to_string(),
            "1 DCA strategy".to_string(),
            "Public swap endpoints (0.97% fee)".to_string(),
        ],
    })
}

pub async fn get_all_tiers_info() -> Json<Value> {
    Json(json!({
        "tiers": [
            {
                "name": "Free",
                "price_usd": 0,
                "active_bots": 1,
                "api_calls_per_day": 100,
                "backtests_per_day": 5,
                "copy_trading_wallets": 1,
                "limit_orders": 3,
                "dca_strategies": 1,
                "sniper_configs": 0,
                "swap_fee_bps": 97
            },
            {
                "name": "Basic",
                "price_usd": 9.99,
                "active_bots": 3,
                "api_calls_per_day": 500,
                "backtests_per_day": 20,
                "copy_trading_wallets": 3,
                "limit_orders": 10,
                "dca_strategies": 3,
                "sniper_configs": 1,
                "swap_fee_bps": 50
            },
            {
                "name": "Pro",
                "price_usd": 29.99,
                "active_bots": 10,
                "api_calls_per_day": 2000,
                "backtests_per_day": 100,
                "copy_trading_wallets": 10,
                "limit_orders": 50,
                "dca_strategies": 10,
                "sniper_configs": 5,
                "swap_fee_bps": 25
            },
            {
                "name": "Advanced",
                "price_usd": 79.99,
                "active_bots": 25,
                "api_calls_per_day": 10000,
                "backtests_per_day": 500,
                "copy_trading_wallets": 25,
                "limit_orders": 200,
                "dca_strategies": 25,
                "sniper_configs": 15,
                "swap_fee_bps": 10
            },
            {
                "name": "VIP",
                "price_usd": 199.99,
                "active_bots": 100,
                "api_calls_per_day": 50000,
                "backtests_per_day": 2000,
                "copy_trading_wallets": 100,
                "limit_orders": 1000,
                "dca_strategies": 100,
                "sniper_configs": 50,
                "swap_fee_bps": 0
            },
            {
                "name": "Enterprise",
                "price_usd": "Contact Sales",
                "active_bots": "Unlimited",
                "api_calls_per_day": "Unlimited",
                "backtests_per_day": "Unlimited",
                "copy_trading_wallets": "Unlimited",
                "limit_orders": "Unlimited",
                "dca_strategies": "Unlimited",
                "sniper_configs": "Unlimited",
                "swap_fee_bps": 0
            }
        ]
    }))
}

pub async fn register_free_tier(
    State(state): State<AppState>,
    Json(request): Json<FreeTierRegisterRequest>,
) -> Result<Json<FreeTierRegisterResponse>, StatusCode> {
    let user_id = Uuid::new_v4();
    
    Ok(Json(FreeTierRegisterResponse {
        user_id: user_id.to_string(),
        email: request.email,
        tier: "Free".to_string(),
        access_token: "jwt_access_token".to_string(),
        refresh_token: "jwt_refresh_token".to_string(),
    }))
}

pub async fn get_free_tier_usage(
    State(state): State<AppState>,
) -> Json<Value> {
    Json(json!({
        "tier": "Free",
        "usage": {
            "active_bots": { "used": 0, "limit": 1 },
            "api_calls_today": { "used": 0, "limit": 100 },
            "backtests_today": { "used": 0, "limit": 5 },
            "copy_trading_wallets": { "used": 0, "limit": 1 },
            "limit_orders": { "used": 0, "limit": 3 },
            "dca_strategies": { "used": 0, "limit": 1 }
        },
        "resets_at": "2025-12-13T00:00:00Z"
    }))
}
