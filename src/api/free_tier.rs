use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::Json,
};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use super::{lead_scoring, AppState};
use crate::security::auth::{TierLimits, UserInfo, UserTier};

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
        api_calls_per_day: 50,
        backtests_per_day: 2,
        copy_trading_wallets: 0,
        limit_orders: 1,
        dca_strategies: 1,
        sniper_configs: 0,
        swap_fee_bps: 97,
        features: vec![
            "1 active trading bot".to_string(),
            "Basic market data".to_string(),
            "Manual trading".to_string(),
            "Limited backtesting".to_string(),
            "1 active limit order".to_string(),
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
                "api_calls_per_day": 50,
                "backtests_per_day": 2,
                "copy_trading_wallets": 0,
                "limit_orders": 1,
                "dca_strategies": 1,
                "sniper_configs": 0,
                "swap_fee_bps": 97
            },
            {
                "name": "Basic",
                "price_usd": 29.0,
                "active_bots": 3,
                "api_calls_per_day": 800,
                "backtests_per_day": 10,
                "copy_trading_wallets": 1,
                "limit_orders": 4,
                "dca_strategies": 2,
                "sniper_configs": 1,
                "swap_fee_bps": 50
            },
            {
                "name": "Pro",
                "price_usd": 79.0,
                "active_bots": 10,
                "api_calls_per_day": 8000,
                "backtests_per_day": 50,
                "copy_trading_wallets": 4,
                "limit_orders": 16,
                "dca_strategies": 8,
                "sniper_configs": 2,
                "swap_fee_bps": 25
            },
            {
                "name": "Advanced",
                "price_usd": 149.0,
                "active_bots": 25,
                "api_calls_per_day": 40000,
                "backtests_per_day": 200,
                "copy_trading_wallets": 8,
                "limit_orders": 40,
                "dca_strategies": 20,
                "sniper_configs": 4,
                "swap_fee_bps": 10
            },
            {
                "name": "VIP",
                "price_usd": 299.0,
                "active_bots": 50,
                "api_calls_per_day": 150000,
                "backtests_per_day": 1000,
                "copy_trading_wallets": 20,
                "limit_orders": 150,
                "dca_strategies": 80,
                "sniper_configs": 8,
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

    lead_scoring::track_email_event_best_effort(
        &state,
        request.email.clone(),
        "newsletter_subscribed",
    )
    .await;
    lead_scoring::track_email_event_best_effort(
        &state,
        request.email.clone(),
        "free_tier_enrolled",
    )
    .await;
    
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
    let limits = TierLimits::for_tier(&tier);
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

    let mut usage_map: std::collections::HashMap<String, i32> = std::collections::HashMap::new();
    let tracked_actions = [
        "active_bots",
        "api_calls_per_day",
        "backtests",
        "copy_trading_wallets",
        "active_limit_orders",
        "active_dca_strategies",
        "active_sniper_configs",
        "buy_trade",
        "sell_trade",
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

    let payload = json!({
        "tier": tier_name,
        "usage_date": today,
        "usage": {
            "active_bots": { "used": usage_map.get("active_bots").copied().unwrap_or(0), "limit": limits.active_bots as i32 },
            "api_calls_today": { "used": usage_map.get("api_calls_per_day").copied().unwrap_or(0), "limit": limits.api_calls_per_day as i32 },
            "backtests_today": { "used": usage_map.get("backtests").copied().unwrap_or(0), "limit": limits.backtests as i32 },
            "copy_trading_wallets": { "used": usage_map.get("copy_trading_wallets").copied().unwrap_or(0), "limit": limits.copy_trading_wallets as i32 },
            "limit_orders": { "used": usage_map.get("active_limit_orders").copied().unwrap_or(0), "limit": limits.active_limit_orders as i32 },
            "dca_strategies": { "used": usage_map.get("active_dca_strategies").copied().unwrap_or(0), "limit": limits.active_dca_strategies as i32 },
            "sniper_configs": { "used": usage_map.get("active_sniper_configs").copied().unwrap_or(0), "limit": limits.active_sniper_configs as i32 },
            "trading_calls": { "used": usage_map.get("buy_trade").copied().unwrap_or(0) + usage_map.get("sell_trade").copied().unwrap_or(0), "limit": limits.trading_calls_per_day as i32 }
        },
        "resets_at": resets_at
    });

    if let Ok(mut conn) = state.auth_service.valkey.get_conn().await {
        let _: redis::RedisResult<()> = conn
            .set_ex(&cache_key, payload.to_string(), 15_u64)
            .await;
    }

    Json(payload)
}

fn tier_label(tier: &UserTier) -> &'static str {
    match tier {
        UserTier::Free => "Free",
        UserTier::Basic => "Basic",
        UserTier::Pro => "Pro",
        UserTier::Advanced => "Advanced",
        UserTier::VIP => "VIP",
        UserTier::Enterprise => "Enterprise",
    }
}
