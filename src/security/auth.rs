use jsonwebtoken::{encode, decode, Header, Algorithm, Validation, EncodingKey, DecodingKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use chrono::{Utc, Duration, DateTime};
use uuid::Uuid;
use anyhow::{Result, anyhow};
use std::env;
use std::collections::HashMap;
use redis::AsyncCommands;
use axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::{Response, IntoResponse},
    Json,
};
use serde_json::json;
use scylla::statement::Consistency;
use sqlx::PgPool;
use sqlx::Row;

use crate::database::cassandra::CassandraClient;
use crate::database::{RateLimitCache, SessionCache, ValkeyClient};
use std::sync::Arc;

/// User subscription tiers with different limits
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum UserTier {
    Free,
    Basic,
    Pro,
    Advanced,
    VIP,
    Fund,
    Enterprise,  // White label business tier
}

impl UserTier {
    pub fn from_i32(tier: i32) -> Self {
        match tier {
            0 => UserTier::Free,
            1 => UserTier::Basic,
            2 => UserTier::Pro,
            3 => UserTier::Advanced,
            4 => UserTier::VIP,
            5 => UserTier::Fund,
            6 => UserTier::Enterprise,
            _ => UserTier::Free, // Default to Free for unknown values
        }
    }

    pub fn from_str(value: &str) -> Self {
        match value.trim().to_lowercase().as_str() {
            "starter" => UserTier::Free,
            "basic" => UserTier::Basic,
            "pro" => UserTier::Pro,
            "advanced" => UserTier::Advanced,
            "vip" => UserTier::VIP,
            "fund" => UserTier::Fund,
            "enterprise" => UserTier::Enterprise,
            _ => UserTier::Free,
        }
    }

    /// Numeric rank for "this tier or higher" comparisons. Matches the canonical
    /// tier-int scheme (`from_i32`) so the two never disagree. Use via
    /// `at_least` rather than comparing ranks by hand at call sites.
    pub fn rank(&self) -> u8 {
        match self {
            UserTier::Free => 0,
            UserTier::Basic => 1,
            UserTier::Pro => 2,
            UserTier::Advanced => 3,
            UserTier::VIP => 4,
            UserTier::Fund => 5,
            UserTier::Enterprise => 6,
        }
    }

    /// True when `self` is at least `minimum` in the tier ladder. The single
    /// place feature gates express "Pro and above", so a gate reads
    /// `tier.at_least(UserTier::Pro)` instead of an ad-hoc int comparison.
    pub fn at_least(&self, minimum: UserTier) -> bool {
        self.rank() >= minimum.rank()
    }

    /// Human-facing tier name, for upgrade prompts.
    pub fn display_name(&self) -> &'static str {
        match self {
            UserTier::Free => "Starter",
            UserTier::Basic => "Basic",
            UserTier::Pro => "Pro",
            UserTier::Advanced => "Advanced",
            UserTier::VIP => "VIP",
            UserTier::Fund => "Fund",
            UserTier::Enterprise => "Enterprise",
        }
    }
}

pub fn is_admin_tier(tier: &UserTier) -> bool {
    let _ = tier;
    false
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,      // Subject (user ID)
    pub username: String, // Username
    pub tier: UserTier,   // User tier
    pub token_use: TokenUse,
    pub iss: String,      // Issuer
    pub aud: String,      // Audience
    pub exp: i64,         // Expiry timestamp
    pub iat: i64,         // Issued at timestamp
    pub jti: String,      // JWT ID (for revocation)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TokenUse {
    Access,
    Refresh,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AuthToken {
    pub access_token: String,
    pub refresh_token: String,
    pub expires_in: i64,
    pub token_type: String,
}

/// User information with current usage tracking
#[derive(Debug, Clone)]
pub struct UserInfo {
    pub id: String,
    pub tier: UserTier,
    pub usage_today: HashMap<String, u32>, // Action -> Count
    pub last_reset: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct InternalAdminAccess(pub bool);

fn configured_internal_admin_secret() -> Option<String> {
    env::var("BOT_INTERNAL_ADMIN_SECRET")
        .ok()
        .or_else(|| env::var("INTERNAL_SYNC_SECRET").ok())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub fn internal_admin_access_from_headers(headers: &HeaderMap) -> InternalAdminAccess {
    let Some(configured_secret) = configured_internal_admin_secret() else {
        return InternalAdminAccess(false);
    };
    let provided_secret = headers
        .get("x-internal-admin-secret")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    InternalAdminAccess(provided_secret == Some(configured_secret.as_str()))
}

pub fn require_internal_admin(access: InternalAdminAccess) -> Result<()> {
    if access.0 {
        Ok(())
    } else {
        Err(anyhow!("Internal admin access required"))
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OrgRole {
    Admin,
    Trader,
    Viewer,
}

impl OrgRole {
    pub fn from_str(value: &str) -> Self {
        match value.trim().to_lowercase().as_str() {
            "admin" => OrgRole::Admin,
            "trader" => OrgRole::Trader,
            _ => OrgRole::Viewer,
        }
    }

    pub fn meets(&self, required: OrgRole) -> bool {
        use OrgRole::*;
        match (self, required) {
            (Admin, _) => true,
            (Trader, Trader | Viewer) => true,
            (Viewer, Viewer) => true,
            _ => false,
        }
    }
}

pub async fn get_org_role(
    pg_pool: &PgPool,
    org_id: Uuid,
    user_id: Uuid,
) -> Result<Option<OrgRole>> {
    let rows = sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT role, status FROM org_memberships WHERE org_id = $1 AND user_id = $2",
    )
        .bind(org_id)
        .bind(user_id)
        .fetch_all(pg_pool)
        .await?;
    if let Some((role, status)) = rows.into_iter().next() {
        if let Some(status) = status.as_ref() {
            if status.eq_ignore_ascii_case("suspended") {
                return Ok(None);
            }
        }
        return Ok(Some(OrgRole::from_str(&role)));
    }
    Ok(None)
}

pub async fn require_org_role(
    pg_pool: &PgPool,
    org_id: Uuid,
    user_id: Uuid,
    required: OrgRole,
) -> Result<()> {
    let role = get_org_role(pg_pool, org_id, user_id).await?;
    match role {
        Some(role) if role.meets(required) => Ok(()),
        _ => Err(anyhow!("Forbidden: org role insufficient")),
    }
}

/// The org's "effective tier": the highest subscription tier among its active
/// admin members. Org-scoped premium features (SAML SSO, white-label branding,
/// org-wide audit exports, dedicated infra) are contract items sold with the
/// Enterprise plan, so they gate on the org itself rather than on whichever
/// member happens to call the endpoint — a Free-tier viewer inside an
/// Enterprise org keeps access, and an Enterprise user can't grant the feature
/// to an org whose admins are all on lower tiers.
pub async fn org_effective_tier(pg_pool: &PgPool, org_id: Uuid) -> Result<UserTier> {
    let tier: Option<i32> = sqlx::query_scalar(
        r#"
        SELECT MAX(u.tier)
        FROM org_memberships m
        INNER JOIN users u ON u.id = m.user_id
        WHERE m.org_id = $1
          AND m.role = 'admin'
          AND COALESCE(m.status, 'active') <> 'suspended'
          AND u.is_active = TRUE
        "#,
    )
    .bind(org_id)
    .fetch_one(pg_pool)
    .await?;
    Ok(UserTier::from_i32(tier.unwrap_or(0)))
}

pub async fn require_org_enterprise_tier(pg_pool: &PgPool, org_id: Uuid) -> Result<()> {
    match org_effective_tier(pg_pool, org_id).await? {
        UserTier::Enterprise => Ok(()),
        _ => Err(anyhow!("Forbidden: Enterprise tier required")),
    }
}

/// Tier-based limits for different actions (easily configurable)
#[derive(Debug, Clone)]
pub struct TierLimits {
    pub create_bot: u32,
    pub active_bots: u32,
    pub api_calls_per_day: u32,
    pub trading_calls_per_day: u32,
    pub get_bots: u32,
    pub delete_bot: u32,
    pub buy_trade: u32,
    pub sell_trade: u32,
    pub get_market_data: u32,
    pub websocket_connections: u32,
    pub monte_carlo_simulations: u32,
    pub backtests: u32,
    
    pub copy_trading_wallets: u32,
    pub active_limit_orders: u32,
    pub active_dca_strategies: u32,
    pub active_sniper_configs: u32,
    pub portfolio_sources: u32,
    pub ml_access: u32,
    pub ml_train: u32,
    pub ml_predict: u32,

    /// Maximum number of distinct exchanges (`broker` values) the
    /// tenant can have active credentials for at any one time. For
    /// org-scoped credentials this is the *default* — an explicit
    /// `organizations.max_exchanges` value overrides it.
    pub max_exchanges: u32,

    /// Maximum number of concurrent active arbitrage strategies/profiles the
    /// tenant may run. NOTE: the arbitrage module is currently gated off for
    /// all clients via the `ARBITRAGE_MODULE_LOCKED` env (contractual reasons),
    /// and these per-tier limits are intentionally NOT surfaced in the pricing
    /// page / `/api/tiers` yet — they exist so enforcement is ready the moment
    /// the module is unlocked.
    pub arbitrage_strategies: u32,

    /// Chart-photo readings per day (`/api/chart-reader/analyze`).
    ///
    /// This is the free acquisition product, so the Free allowance is
    /// deliberately generous enough to be genuinely useful on its own — a
    /// reader that runs out after two photos is an advert, not a tool. It is
    /// still metered because each call decodes an image and runs the
    /// extraction pipeline, which is the most CPU-expensive request the API
    /// serves per byte.
    ///
    /// NOTE: a limit of 0 means *denied*, not unlimited — `check_rate_limit`
    /// returns false when `get_limit` yields 0, which is also what happens for
    /// an action missing from `get_limit`. Any new metered action must be added
    /// in both places or its endpoint is dead on arrival.
    pub chart_reader: u32,

    /// Market-analytics reads per day (`/api/market/*`).
    ///
    /// One meter for the whole surface, because the whole surface shares one
    /// cost driver: fan-out to public venue endpoints, which are IP
    /// rate-limited per deployment rather than per user. A heatmap over 200
    /// symbols is the expensive call and a funding lookup is nearly free, but
    /// metering them separately would let a user spend the cheap allowance on
    /// the expensive call.
    ///
    /// Same trap as `chart_reader`: a limit of 0 means *denied*, not
    /// unlimited, and an action missing from `get_limit` yields 0 too. Both
    /// places, or the whole surface returns "rate limit exceeded" to every
    /// tier from the first request.
    pub market_analytics: u32,
}

impl TierLimits {
    /// Get limits for a specific tier - EASILY CONFIGURABLE PER TIER
    pub fn for_tier(tier: &UserTier) -> Self {
        match tier {
            // NOTE: bots / backtests / monte_carlo here MUST stay >= the values
            // advertised on the pricing page (Frontend home.rs + i18n) to avoid
            // false advertising. Keep in sync with free_tier.rs (/api/tiers) and
            // default_monthly_trade_volume_cap_for_tier (api/trading.rs).
            UserTier::Free => TierLimits {
                create_bot: 3,
                active_bots: 3,
                api_calls_per_day: 50,
                trading_calls_per_day: 5,
                get_bots: 25,
                delete_bot: 3,
                buy_trade: 3,
                sell_trade: 3,
                get_market_data: 10,
                websocket_connections: 1,
                monte_carlo_simulations: 10,
                backtests: 10,
                
                copy_trading_wallets: 0,
                active_limit_orders: 1,
                active_dca_strategies: 1,
                active_sniper_configs: 0,
                portfolio_sources: 1,
                ml_access: 0,
                ml_train: 0,
                ml_predict: 0,

                max_exchanges: 1,
                arbitrage_strategies: 1,
                chart_reader: 20,
                market_analytics: 40,
            },
            UserTier::Basic => TierLimits {
                create_bot: 6,
                active_bots: 6,
                api_calls_per_day: 800,
                trading_calls_per_day: 80,
                get_bots: 400,
                delete_bot: 40,
                buy_trade: 40,
                sell_trade: 40,
                get_market_data: 160,
                websocket_connections: 3,
                monte_carlo_simulations: 25,
                backtests: 25,
                
                copy_trading_wallets: 1,
                active_limit_orders: 4,
                active_dca_strategies: 2,
                active_sniper_configs: 1,
                portfolio_sources: 4,
                ml_access: 0,
                ml_train: 0,
                ml_predict: 0,

                max_exchanges: 2,
                arbitrage_strategies: 2,
                chart_reader: 60,
                market_analytics: 200,
            },
            UserTier::Pro => TierLimits {
                create_bot: 15,
                active_bots: 15,
                api_calls_per_day: 8000,
                trading_calls_per_day: 800,
                get_bots: 1600,
                delete_bot: 160,
                buy_trade: 400,
                sell_trade: 400,
                get_market_data: 800,
                websocket_connections: 15,
                monte_carlo_simulations: 100,
                backtests: 100,
                
                copy_trading_wallets: 4,
                active_limit_orders: 16,
                active_dca_strategies: 8,
                active_sniper_configs: 2,
                portfolio_sources: 8,
                ml_access: 0,
                ml_train: 0,
                ml_predict: 0,

                max_exchanges: 3,
                // Arbitrage is packaged as an Advanced+ feature, so Pro carries
                // no arbitrage allowance. (The module is still globally gated by
                // `ARBITRAGE_MODULE_LOCKED`; this sets the tier boundary that
                // takes effect the moment it unlocks.)
                arbitrage_strategies: 5,
                chart_reader: 250,
                market_analytics: 1000,
            },
            UserTier::Advanced => TierLimits {
                create_bot: 40,
                active_bots: 40,
                api_calls_per_day: 40000,
                trading_calls_per_day: 4000,
                get_bots: 4000,
                delete_bot: 400,
                buy_trade: 1600,
                sell_trade: 1600,
                get_market_data: 4000,
                websocket_connections: 40,
                monte_carlo_simulations: 250,
                backtests: 250,
                
                copy_trading_wallets: 8,
                active_limit_orders: 40,
                active_dca_strategies: 20,
                active_sniper_configs: 4,
                portfolio_sources: 16,
                ml_access: 0,
                ml_train: 0,
                ml_predict: 0,

                max_exchanges: 5,
                arbitrage_strategies: 15,
                chart_reader: 1000,
                market_analytics: 5000,
            },
            UserTier::VIP => TierLimits {
                create_bot: 75,
                active_bots: 75,
                api_calls_per_day: 150000,
                trading_calls_per_day: 15000,
                get_bots: 8000,
                delete_bot: 800,
                buy_trade: 8000,
                sell_trade: 8000,
                get_market_data: 15000,
                websocket_connections: 75,
                monte_carlo_simulations: 1000,
                backtests: 1000,
                
                copy_trading_wallets: 20,
                active_limit_orders: 150,
                active_dca_strategies: 80,
                active_sniper_configs: 8,
                portfolio_sources: 40,
                ml_access: 150,
                ml_train: 15,
                ml_predict: 400,

                max_exchanges: 8,
                arbitrage_strategies: 40,
                chart_reader: 4000,
                market_analytics: 20000,
            },
            UserTier::Fund => TierLimits {
                // Pricing page advertises "Unlimited Bots" for Fund. Honor it so
                // enforcement matches the ad; revisit if abuse/cost warrants a cap.
                create_bot: 999_999,
                active_bots: 999_999,
                api_calls_per_day: 500_000,
                trading_calls_per_day: 50_000,
                get_bots: 20_000,
                delete_bot: 2000,
                buy_trade: 50_000,
                sell_trade: 50_000,
                get_market_data: 200_000,
                websocket_connections: 100,
                monte_carlo_simulations: 5000,
                backtests: 5000,
                
                copy_trading_wallets: 100,
                active_limit_orders: 500,
                active_dca_strategies: 200,
                active_sniper_configs: 20,
                portfolio_sources: 100,
                ml_access: 500,
                ml_train: 50,
                ml_predict: 2000,

                max_exchanges: 15,
                arbitrage_strategies: 100,
                chart_reader: 20000,
                market_analytics: 100000,
            },
            UserTier::Enterprise => TierLimits {
                create_bot: 999999,    // Unlimited for white label
                active_bots: 999999,
                api_calls_per_day: 999999,
                trading_calls_per_day: 999999,
                get_bots: 999999,
                delete_bot: 999999,
                buy_trade: 999999,
                sell_trade: 999999,
                get_market_data: 999999,
                websocket_connections: 999999,
                monte_carlo_simulations: 999999,
                backtests: 999999,
                
                copy_trading_wallets: 999999,
                active_limit_orders: 999999,
                active_dca_strategies: 999999,
                active_sniper_configs: 999999,
                portfolio_sources: 999999,
                ml_access: 999999,
                ml_train: 999999,
                ml_predict: 999999,

                max_exchanges: 999999,  // org-level override is the real cap
                arbitrage_strategies: 999999,
                chart_reader: 999999,
                market_analytics: 999999,
            },
        }
    }
    
    /// Get limit for a specific action - EASILY ADD NEW ACTIONS HERE
    pub fn get_limit(&self, action: &str) -> u32 {
        match action {
            "create_bot" => self.create_bot,
            "active_bots" => self.active_bots,
            "api_calls_per_day" => self.api_calls_per_day,
            "trading_calls_per_day" => self.trading_calls_per_day,
            "get_bots" => self.get_bots,
            "delete_bot" => self.delete_bot,
            "buy_trade" => self.buy_trade,
            "sell_trade" => self.sell_trade,
            "get_market_data" => self.get_market_data,
            "websocket_connections" => self.websocket_connections,
            "monte_carlo_simulations" => self.monte_carlo_simulations,
            "backtests" => self.backtests,
            "copy_trading_wallets" => self.copy_trading_wallets,
            "active_limit_orders" => self.active_limit_orders,
            "active_dca_strategies" => self.active_dca_strategies,
            "active_sniper_configs" => self.active_sniper_configs,
            "portfolio_sources" => self.portfolio_sources,
            "ml_access" => self.ml_access,
            "ml_train" => self.ml_train,
            "ml_predict" => self.ml_predict,
            "max_exchanges" => self.max_exchanges,
            "arbitrage_strategies" => self.arbitrage_strategies,
            "chart_reader" => self.chart_reader,
            "market_analytics" => self.market_analytics,
            _ => 0, // Unknown actions have no limit
        }
    }

    fn apply_enterprise_overrides(&mut self, config: &Value) {
        let get_value = |key: &str| {
            config
                .get("limits")
                .and_then(|limits| limits.get(key))
                .or_else(|| config.get(key))
        };
        let parse_limit = |value: Option<&Value>| -> Option<u32> {
            value
                .and_then(|v| v.as_i64())
                .and_then(|v| if v >= 0 { Some(v as u32) } else { None })
        };
        if let Some(v) = parse_limit(get_value("create_bot")) { self.create_bot = v; }
        if let Some(v) = parse_limit(get_value("active_bots")) { self.active_bots = v; }
        if let Some(v) = parse_limit(get_value("api_calls_per_day")) { self.api_calls_per_day = v; }
        if let Some(v) = parse_limit(get_value("trading_calls_per_day")) { self.trading_calls_per_day = v; }
        if let Some(v) = parse_limit(get_value("get_bots")) { self.get_bots = v; }
        if let Some(v) = parse_limit(get_value("delete_bot")) { self.delete_bot = v; }
        if let Some(v) = parse_limit(get_value("buy_trade")) { self.buy_trade = v; }
        if let Some(v) = parse_limit(get_value("sell_trade")) { self.sell_trade = v; }
        if let Some(v) = parse_limit(get_value("get_market_data")) { self.get_market_data = v; }
        if let Some(v) = parse_limit(get_value("websocket_connections")) { self.websocket_connections = v; }
        if let Some(v) = parse_limit(get_value("monte_carlo_simulations")) { self.monte_carlo_simulations = v; }
        if let Some(v) = parse_limit(get_value("backtests")) { self.backtests = v; }
        if let Some(v) = parse_limit(get_value("copy_trading_wallets")) { self.copy_trading_wallets = v; }
        if let Some(v) = parse_limit(get_value("active_limit_orders")) { self.active_limit_orders = v; }
        if let Some(v) = parse_limit(get_value("active_dca_strategies")) { self.active_dca_strategies = v; }
        if let Some(v) = parse_limit(get_value("active_sniper_configs")) { self.active_sniper_configs = v; }
        if let Some(v) = parse_limit(get_value("portfolio_sources")) { self.portfolio_sources = v; }
        if let Some(v) = parse_limit(get_value("ml_access")) { self.ml_access = v; }
        if let Some(v) = parse_limit(get_value("ml_train")) { self.ml_train = v; }
        if let Some(v) = parse_limit(get_value("ml_predict")) { self.ml_predict = v; }
        if let Some(v) = parse_limit(get_value("max_exchanges")) { self.max_exchanges = v; }
        if let Some(v) = parse_limit(get_value("arbitrage_strategies")) { self.arbitrage_strategies = v; }
        // Enterprise contracts negotiate these two the same way as the rest.
        // `chart_reader` was missing here, which meant an Enterprise tenant
        // whose contract raised every other limit silently kept the default.
        if let Some(v) = parse_limit(get_value("chart_reader")) { self.chart_reader = v; }
        if let Some(v) = parse_limit(get_value("market_analytics")) { self.market_analytics = v; }
    }
}

/// Authentication service for managing users and their limits
// #[derive(Clone)]
// pub struct AuthService {
//     pub jwt_secret: String,
//     pub session: Session,
// }


// impl AuthService {
//     pub fn new(jwt_secret: String, session: Session) -> Self {
//         Self { jwt_secret, session }
//     }


//     /// Get user tier from Cassandra
//     pub async fn get_user_tier(&self, user_id: &str) -> Result<UserTier> {
//         let user_uuid = Uuid::parse_str(user_id)
//         .map_err(|_| anyhow!("Invalid user ID format"))?;


//         let query = "SELECT tier FROM users WHERE id = ?";
//         let rows = self.session.execute(query, (user_uuid,)).await?;


//         let row = rows.rows.and_then(|mut r| r.pop()).ok_or_else(|| anyhow!("User not found"))?;
//         let tier: i32 = row.columns[0].as_ref().and_then(|v| v.as_int()).unwrap_or(0);


//         Ok(match tier {
//             0 => UserTier::Free,
//             1 => UserTier::Basic,
//             2 => UserTier::Pro,
//             3 => UserTier::Advanced,
//             4 => UserTier::VIP,
//             5 => UserTier::Enterprise,
//             _ => UserTier::Free,
//         })
//     }


//     /// Get user information with current usage from Cassandra
//     pub async fn get_user(&self, user_id: &str) -> Option<UserInfo> {
//         let tier = self.get_user_tier(user_id).await.ok()?;
//         let user_uuid = Uuid::parse_str(user_id).ok()?;


//         let query = "SELECT action, usage_count FROM user_usage WHERE user_id = ? AND usage_date = toDate(now()) ALLOW FILTERING";
//         let rows = self.session.execute(query, (user_uuid,)).await.ok()?.rows?;


//         let mut usage_today = HashMap::new();
//         for row in rows.into_typed::<(String, i32)>() {
//             if let Ok((action, usage_count)) = row {
//                 usage_today.insert(action, usage_count as u32);
//             }
//         }


//         Some(UserInfo {
//             id: user_id.to_string(),
//             tier,
//             usage_today,
//             last_reset: Utc::now(),
//         })
//     }


//     /// Check if user has exceeded their limit for a specific action
//     pub async fn check_rate_limit(&self, user_id: &str, action: &str) -> Result<bool> {
//         let tier = self.get_user_tier(user_id).await?;
//         let user_uuid = Uuid::parse_str(user_id)
//         .map_err(|_| anyhow!("Invalid user ID format"))?;


//         let limits = TierLimits::for_tier(&tier);
//         let limit = limits.get_limit(action) as i32;


//         // Ensure record exists
//         let insert_query = "INSERT INTO user_usage (user_id, action, usage_count, usage_date, updated_at) VALUES (?, ?, 0, toDate(now()), toTimestamp(now())) IF NOT EXISTS";
//         let _ = self.session.execute(insert_query, (user_uuid, action)).await?;


//         // Lightweight transaction for atomic increment
//         let update_query = "UPDATE user_usage SET usage_count = usage_count + 1, updated_at = toTimestamp(now()) WHERE user_id = ? AND action = ? AND usage_date = toDate(now()) IF usage_count < ?";
//         let result = self.session.execute(update_query, (user_uuid, action, limit)).await?;


//         // Check applied flag
//         let applied = result.was_applied();


//         Ok(applied)
//     }
// }

#[derive(Clone)]
pub struct AuthService {
    pub jwt_secret: String,
    pub cassandra: Arc<CassandraClient>,
    pub pg_pool: PgPool,
    pub pg_read_pool: PgPool,
    pub valkey: Arc<ValkeyClient>,
    pub session_cache: Arc<SessionCache>,
    pub rate_limit_cache: Arc<RateLimitCache>,
}

impl AuthService {
    pub fn new(
        jwt_secret: String,
        cassandra: Arc<CassandraClient>,
        pg_pool: PgPool,
        pg_read_pool: PgPool,
        valkey: Arc<ValkeyClient>,
    ) -> Self {
        let session_cache = Arc::new(SessionCache::new(valkey.clone()));
        let rate_limit_cache = Arc::new(RateLimitCache::new(valkey.clone()));
        Self {
            jwt_secret,
            cassandra,
            pg_pool,
            pg_read_pool,
            valkey,
            session_cache,
            rate_limit_cache,
        }
    }

    pub fn pg_writer(&self) -> &PgPool {
        &self.pg_pool
    }

    pub fn pg_reader(&self) -> &PgPool {
        &self.pg_read_pool
    }

    fn user_tier_cache_key(user_id: &str) -> String {
        format!("auth:user_tier:{}", user_id)
    }

    fn usage_snapshot_cache_key(user_id: &Uuid, date: chrono::NaiveDate) -> String {
        format!("usage:snapshot:{}:{}", user_id, date.format("%Y-%m-%d"))
    }

    pub async fn invalidate_usage_snapshot_cache(&self, user_id: Uuid) {
        let today = Utc::now().date_naive();
        if let Ok(mut conn) = self.valkey.get_conn().await {
            let _: redis::RedisResult<()> = conn
                .del(Self::usage_snapshot_cache_key(&user_id, today))
                .await;
        }
    }

    pub async fn get_effective_limits_for_user(
        &self,
        user_id: Uuid,
    ) -> Result<(UserTier, TierLimits)> {
        let row = sqlx::query("SELECT tier, enterprise_config FROM users WHERE id = $1 AND is_active = TRUE")
            .bind(user_id)
            .fetch_optional(&self.pg_pool)
            .await
            .map_err(|e| anyhow!("Database error: {}", e))?;

        let Some(row) = row else {
            return Err(anyhow!("User not found"));
        };

        let tier = UserTier::from_i32(row.try_get::<i32, _>("tier").unwrap_or(0));
        let mut limits = TierLimits::for_tier(&tier);

        if matches!(tier, UserTier::Enterprise) {
            if let Some(config) = row.try_get::<Option<Value>, _>("enterprise_config").unwrap_or(None) {
                limits.apply_enterprise_overrides(&config);
            }
        }

        Ok((tier, limits))
    }

    /// Get user tier from PostgreSQL
    pub async fn get_user_tier(&self, user_id: &str) -> Result<UserTier> {
        let user_uuid = Uuid::parse_str(user_id)
            .map_err(|_| anyhow!("Invalid user ID format"))?;

        if let Ok(mut conn) = self.valkey.get_conn().await {
            if let Ok(Some(cached_tier)) = conn.get::<_, Option<i32>>(Self::user_tier_cache_key(user_id)).await {
                return Ok(UserTier::from_i32(cached_tier));
            }
        }

        let row = sqlx::query("SELECT tier, is_active FROM users WHERE id = $1")
            .bind(user_uuid)
            .fetch_optional(&self.pg_pool)
            .await
            .map_err(|e| anyhow!("Database error: {}", e))?;

        let Some(row) = row else {
            return Err(anyhow!("User not found"));
        };
        let is_active: bool = row.try_get("is_active").unwrap_or(true);
        if !is_active {
            return Err(anyhow!("User inactive"));
        }
        let tier: i32 = row.try_get("tier").unwrap_or(0);
        if let Ok(mut conn) = self.valkey.get_conn().await {
            let _: redis::RedisResult<()> = conn
                .set_ex(Self::user_tier_cache_key(user_id), tier, 300)
                .await;
        }

        Ok(UserTier::from_i32(tier))
    }

    /// Get user info including usage today
    pub async fn get_user(&self, user_id: &str) -> Option<UserInfo> {
        let tier = self.get_user_tier(user_id).await.ok()?;

        Some(UserInfo {
            id: user_id.to_string(),
            tier,
            usage_today: HashMap::new(),
            last_reset: Utc::now(),
        })
    }

    /// Check rate limit for a given action
    pub async fn check_rate_limit(&self, user_id: &str, action: &str) -> Result<bool> {
        let tier = self.get_user_tier(user_id).await?;
        let user_uuid = Uuid::parse_str(user_id)
            .map_err(|_| anyhow!("Invalid user ID format"))?;

        let limits = if matches!(tier, UserTier::Enterprise) {
            self.get_effective_limits_for_user(user_uuid).await?.1
        } else {
            TierLimits::for_tier(&tier)
        };
        let limit = limits.get_limit(action);
        if limit == 0 {
            return Ok(false);
        }

        let (allowed, _remaining) = self
            .rate_limit_cache
            .check_and_increment(&user_uuid, action, limit as u64, 86_400)
            .await?;

        // Keep usage snapshot cache coherent with latest usage counter updates.
        self.invalidate_usage_snapshot_cache(user_uuid).await;

        Ok(allowed)
    }
}
/// Generate secure JWT tokens
pub fn generate_jwt_token(user_id: Uuid, username: &str, tier: UserTier) -> Result<AuthToken> {
    let signing_private_key = read_access_private_key()?;
    let jwt_issuer = read_jwt_issuer()?;
    let jwt_audience = read_jwt_audience()?;
    
    let now = Utc::now();
    let exp = now + Duration::hours(1); // 1 hour expiry
    let refresh_exp = now + Duration::days(30); // 30 day refresh
    
    // Access token claims
    let claims = Claims {
        sub: user_id.to_string(),
        username: username.to_string(),
        tier: tier.clone(),
        token_use: TokenUse::Access,
        iss: jwt_issuer.clone(),
        aud: jwt_audience.clone(),
        exp: exp.timestamp(),
        iat: now.timestamp(),
        jti: Uuid::new_v4().to_string(),
    };
    
    // Refresh token claims (longer expiry)
    let refresh_claims = Claims {
        sub: user_id.to_string(),
        username: username.to_string(),
        tier,
        token_use: TokenUse::Refresh,
        iss: jwt_issuer,
        aud: jwt_audience,
        exp: refresh_exp.timestamp(),
        iat: now.timestamp(),
        jti: Uuid::new_v4().to_string(),
    };
    
    let header = Header::new(Algorithm::EdDSA);
    let encoding_key = EncodingKey::from_ed_pem(signing_private_key.as_bytes())
        .map_err(|e| anyhow!("Invalid JWT_ACCESS_SECRET PEM: {}", e))?;
    
    let access_token = encode(&header, &claims, &encoding_key)
        .map_err(|e| anyhow!("Failed to encode access token: {}", e))?;
    
    let refresh_token = encode(&header, &refresh_claims, &encoding_key)
        .map_err(|e| anyhow!("Failed to encode refresh token: {}", e))?;
    
    Ok(AuthToken {
        access_token,
        refresh_token,
        expires_in: 3600, // 1 hour in seconds
        token_type: "Bearer".to_string(),
    })
}

/// Validate and decode JWT token
pub fn validate_jwt_token(token: &str) -> Result<Claims> {
    let public_key = read_public_key()?;
    let jwt_issuer = read_jwt_issuer()?;
    let jwt_audience = read_jwt_audience()?;
    
    let decoding_key = DecodingKey::from_ed_pem(public_key.as_bytes())
        .map_err(|e| anyhow!("Invalid JWT_PUBLIC_SECRET PEM: {}", e))?;
    let mut validation = Validation::new(Algorithm::EdDSA);
    validation.set_issuer(&[jwt_issuer]);
    validation.set_audience(&[jwt_audience]);
    
    let token_data = decode::<Claims>(token, &decoding_key, &validation)
        .map_err(|e| anyhow!("Invalid token: {}", e))?;
    
    // Check if token is expired
    let now = Utc::now().timestamp();
    if token_data.claims.exp < now {
        return Err(anyhow!("Token has expired"));
    }
    
    Ok(token_data.claims)
}

pub fn validate_access_token(token: &str) -> Result<Claims> {
    let claims = validate_jwt_token(token)?;
    if claims.token_use != TokenUse::Access {
        return Err(anyhow!("Access token required"));
    }
    Ok(claims)
}

pub fn validate_refresh_token(token: &str) -> Result<Claims> {
    let claims = validate_jwt_token(token)?;
    if claims.token_use != TokenUse::Refresh {
        return Err(anyhow!("Refresh token required"));
    }
    Ok(claims)
}

fn read_access_private_key() -> Result<String> {
    let value = read_pem_env("JWT_ACCESS_SECRET")
        .map_err(|_| anyhow!("JWT_ACCESS_SECRET environment variable not set"))?;
    if !value.contains("BEGIN PRIVATE KEY") {
        return Err(anyhow!("JWT_ACCESS_SECRET must contain a PEM private key"));
    }
    Ok(value)
}

fn read_public_key() -> Result<String> {
    let value = read_pem_env("JWT_PUBLIC_SECRET")
        .map_err(|_| anyhow!("JWT_PUBLIC_SECRET environment variable not set"))?;
    if !value.contains("BEGIN PUBLIC KEY") {
        return Err(anyhow!("JWT_PUBLIC_SECRET must contain a PEM public key"));
    }
    Ok(value)
}

fn read_pem_env(key: &str) -> Result<String> {
    let raw = env::var(key)?;
    Ok(raw.replace("\\n", "\n").trim().to_string())
}

fn read_jwt_issuer() -> Result<String> {
    let value = env::var("JWT_ISSUER")
        .map_err(|_| anyhow!("JWT_ISSUER environment variable not set"))?;
    if value.trim().is_empty() {
        return Err(anyhow!("JWT_ISSUER must not be empty"));
    }
    Ok(value)
}

fn read_jwt_audience() -> Result<String> {
    let value = env::var("JWT_AUDIENCE")
        .map_err(|_| anyhow!("JWT_AUDIENCE environment variable not set"))?;
    if value.trim().is_empty() {
        return Err(anyhow!("JWT_AUDIENCE must not be empty"));
    }
    Ok(value)
}

/// JWT Authentication middleware - validates JWT in header and checks user exists.
///
/// Also accepts long-lived API keys (`Authorization: Bearer eq_live_*`)
/// from the SDK clients — those are verified against `org_api_keys`
/// rather than parsed as JWTs. On success the request runs as the
/// key's issuer user, with the same RBAC + audit machinery the JWT
/// path uses.
pub async fn jwt_auth_middleware(
    State(auth_service): State<Arc<AuthService>>,
    headers: HeaderMap,
    mut request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let internal_admin = internal_admin_access_from_headers(&headers);
    let token = match bearer_or_cookie_access_token(&headers) {
        Ok(token) => token,
        Err(message) => {
            return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                "error": "Authentication required",
                "message": message
            }))).into_response());
        }
    };

    // API-key path — only when the bearer token has the eq_live_*
    // shape, so the cost is a tiny string check on every other
    // request.
    if crate::api_keys::service::looks_like_api_key(&token) {
        let svc = crate::api_keys::ApiKeyService::new(auth_service.pg_pool.clone());
        let verified = match svc.verify(&token).await {
            Ok(v) => v,
            Err(err) => {
                return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                    "error": "Invalid API key",
                    "message": err.to_string(),
                }))).into_response());
            }
        };
        let user = match auth_service.get_user(&verified.user_id.to_string()).await {
            Some(user) => user,
            None => {
                return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                    "error": "API key issuer not found",
                    "message": "The user who issued this key no longer exists"
                }))).into_response());
            }
        };
        // Synthesize a Claims value so downstream middleware
        // (admin_change_audit_middleware, rate limiters) sees an
        // actor identity matching the JWT shape. The `jti` carries
        // the API key_id so audit rows show which key was used.
        let now = Utc::now();
        let claims = Claims {
            sub: verified.user_id.to_string(),
            username: format!("api_key:{}", verified.key_id),
            tier: user.tier.clone(),
            token_use: TokenUse::Access,
            iss: "agontrade-api-key".to_string(),
            aud: "agontrade".to_string(),
            exp: (now + Duration::hours(1)).timestamp(),
            iat: now.timestamp(),
            jti: verified.key_id.to_string(),
        };
        // Best-effort usage tracking; doesn't fail the request.
        let ip = headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| raw.split(',').next())
            .map(|s| s.trim().to_string())
            .or_else(|| {
                headers
                    .get("x-real-ip")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string())
            });
        let ua = headers
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        tokio::spawn(async move {
            svc.record_usage(
                verified.key_id,
                verified.org_id,
                ip.as_deref(),
                ua.as_deref(),
                200,
            )
            .await;
        });
        // Org IP allowlisting applies to API-key traffic too — an exfiltrated
        // key must not bypass the org's network policy.
        if let Err(message) =
            crate::security::ip_allowlist::check_request(&auth_service.pg_pool, verified.user_id, &headers)
                .await
        {
            return Ok((
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "ip_not_allowed", "message": message })),
            )
                .into_response());
        }
        request.extensions_mut().insert(claims);
        request.extensions_mut().insert(user);
        request.extensions_mut().insert(internal_admin);
        return Ok(next.run(request).await);
    }

    // Validate JWT token
    let claims = match validate_access_token(&token) {
        Ok(claims) => claims,
        Err(e) => {
            return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                "error": "Invalid token",
                "message": e.to_string()
            }))).into_response());
        }
    };

    // Get user from database
    let user = match auth_service.get_user(&claims.sub).await {
        Some(user) => user,
        None => {
            return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                "error": "User not found",
                "message": "User account not found in database"
            }))).into_response());
        }
    };

    // Org IP allowlisting: members of an org whose policy restricts source
    // addresses may only call the API from those addresses. Cached lookup;
    // no-op for everyone else.
    if let Ok(user_uuid) = Uuid::parse_str(&claims.sub) {
        if let Err(message) =
            crate::security::ip_allowlist::check_request(&auth_service.pg_pool, user_uuid, &headers)
                .await
        {
            return Ok((
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "ip_not_allowed", "message": message })),
            )
                .into_response());
        }
    }

    // Add claims and user info to request extensions for use in handlers
    request.extensions_mut().insert(claims);
    request.extensions_mut().insert(user);
    request.extensions_mut().insert(internal_admin);

    Ok(next.run(request).await)
}

fn bearer_or_cookie_access_token(headers: &HeaderMap) -> Result<String, &'static str> {
    if let Some(header) = headers.get("authorization") {
        let auth_header = header
            .to_str()
            .map_err(|_| "Invalid Authorization header format")?;
        return extract_bearer_token(auth_header)
            .map(|token| token.to_string())
            .map_err(|_| "Authorization header must start with 'Bearer '");
    }

    let cookies = parse_cookie_header(headers);
    cookies
        .get("access_token")
        .or_else(|| cookies.get("access_token_public"))
        .cloned()
        .ok_or("Authorization header or access token cookie required")
}

fn parse_cookie_header(headers: &HeaderMap) -> HashMap<String, String> {
    let mut cookies = HashMap::new();
    let Some(raw_cookie) = headers.get(axum::http::header::COOKIE) else {
        return cookies;
    };
    let Ok(raw_cookie) = raw_cookie.to_str() else {
        return cookies;
    };

    for part in raw_cookie.split(';') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((name, value)) = trimmed.split_once('=') {
            cookies.insert(name.trim().to_string(), value.trim().to_string());
        }
    }

    cookies
}

/// Rate limiting middleware for specific actions - checks tier limits
pub fn create_rate_limit_middleware(action: &'static str) -> impl Clone + Fn(State<Arc<AuthService>>, Request, Next) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response, StatusCode>> + Send>> {
    move |State(auth_service): State<Arc<AuthService>>, request: Request, next: Next| {
        Box::pin(async move {
            // Get user claims from request extensions (set by jwt_auth_middleware)
            let claims = match request.extensions().get::<Claims>() {
                Some(claims) => claims.clone(),
                None => {
                    return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                        "error": "Authentication required",
                        "message": "JWT authentication middleware must run first"
                    }))).into_response());
                }
            };
            
            // Check tier-based rate limit for this action
            let can_proceed = match auth_service.check_rate_limit(&claims.sub, action).await {
                Ok(allowed) => allowed,
                Err(e) => {
                    return Ok((StatusCode::SERVICE_UNAVAILABLE, Json(json!({
                        "error": "Rate limit check failed",
                        "message": e.to_string()
                    }))).into_response());
                }
            };
            
            if !can_proceed {
                let (tier_name, limit, current_usage) = if let Ok(user_id) = Uuid::parse_str(&claims.sub) {
                    let resolved = auth_service.get_effective_limits_for_user(user_id).await;
                    let (resolved_tier, resolved_limits) = match resolved {
                        Ok((tier, limits)) => (tier, limits),
                        Err(_) => (claims.tier, TierLimits::for_tier(&claims.tier)),
                    };
                    let current_usage = auth_service
                        .rate_limit_cache
                        .get_current_count(&user_id, action, 86_400)
                        .await
                        .unwrap_or(0);
                    (
                        format!("{:?}", resolved_tier).to_lowercase(),
                        resolved_limits.get_limit(action),
                        current_usage,
                    )
                } else {
                    let fallback_limits = TierLimits::for_tier(&claims.tier);
                    (
                        format!("{:?}", claims.tier).to_lowercase(),
                        fallback_limits.get_limit(action),
                        0,
                    )
                };
                
                return Ok((StatusCode::TOO_MANY_REQUESTS, Json(json!({
                    "error": "Rate limit exceeded",
                    "message": format!("You have exceeded your daily limit of {} {} actions for {} tier", 
                                     limit, action, tier_name),
                    "action": action,
                    "limit": limit,
                    "tier": claims.tier,
                    "current_usage": current_usage
                }))).into_response());
            }
            
            Ok(next.run(request).await)
        })
    }
}

/// Extract token from Authorization header
pub fn extract_bearer_token(auth_header: &str) -> Result<&str> {
    if !auth_header.starts_with("Bearer ") {
        return Err(anyhow!("Invalid authorization header format"));
    }
    
    Ok(&auth_header[7..])
}

/// Generate secure session ID
pub fn generate_session_id() -> String {
    Uuid::new_v4().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn test_jwt_generation_and_validation() {
        unsafe {
            env::set_var("JWT_ACCESS_SECRET", "-----BEGIN PRIVATE KEY-----\\nMC4CAQAwBQYDK2VwBCIEIEdv4at39c08CgtprJ85cu9YxS0l8FTFs5KUdN8+ZG/0\\n-----END PRIVATE KEY-----");
            env::set_var("JWT_PUBLIC_SECRET", "-----BEGIN PUBLIC KEY-----\\nMCowBQYDK2VwAyEAzQA3RQNbgxSAMu+qtDdi3r9GkaIT9wtmON1RiAca+Ww=\\n-----END PUBLIC KEY-----");
            env::set_var("JWT_ISSUER", "agontrade-tests");
            env::set_var("JWT_AUDIENCE", "agontrade-tests");
        }
        
        let user_id = Uuid::new_v4();
        let username = "testuser";
        let tier = UserTier::Basic;
        
        let auth_token = generate_jwt_token(user_id, username, tier.clone()).unwrap();
        let claims = validate_jwt_token(&auth_token.access_token).unwrap();
        
        assert_eq!(claims.sub, user_id.to_string());
        assert_eq!(claims.username, username);
        assert_eq!(claims.tier, tier);
    }

    #[test]
    fn test_bearer_token_extraction() {
        let header = "Bearer eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9...";
        let token = extract_bearer_token(header).unwrap();
        assert_eq!(token, "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9...");
        
        let invalid_header = "InvalidFormat token";
        assert!(extract_bearer_token(invalid_header).is_err());
    }
}
