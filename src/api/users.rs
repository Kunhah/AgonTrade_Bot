use axum::{
    extract::{Extension, Path, Query},
    http::{HeaderMap, StatusCode},
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::FromRow;
use tracing::warn;
use uuid::Uuid;

use crate::api::billing_tiers::volume_fee_bps_for_tier;
use crate::api::{lead_scoring, AppState};
use crate::models::CreateUser;
use crate::security::auth::{require_internal_admin, Claims, InternalAdminAccess};
use crate::security::crypto::hash_password_secure;
use crate::utils::validation::*;

#[derive(Debug, Deserialize)]
pub struct AdminListUsersQuery {
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct AdminUserAuditQuery {
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct AdminUpdateUserRequest {
    pub username: Option<String>,
    pub email: Option<String>,
    pub tier: Option<String>,
    pub billing_model: Option<String>,
    pub payment_mode: Option<String>,
    pub default_payment_method: Option<String>,
    pub allowed_payment_methods: Option<Value>,
    pub performance_fee_bps: Option<i32>,
    pub enterprise_config: Option<Value>,
    /// Subscription term end for negotiated/enterprise contracts. Accepts an
    /// RFC3339 timestamp or a `YYYY-MM-DD` date; an empty string clears it
    /// (permanent / no auto-downgrade). Absent = leave unchanged. The
    /// subscription-expiry worker downgrades the user to Free once this passes.
    pub tier_expires_at: Option<String>,
    pub is_active: Option<bool>,
    pub email_verified: Option<bool>,
    pub two_factor_enabled: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct PurchaseVolumeAddonRequest {
    pub pack_code: String,
    pub payment_method: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AdminUpsertVolumeAddonRequest {
    pub added_volume: Decimal,
    pub price_usd: Decimal,
    pub is_active: Option<bool>,
    pub sort_order: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct InternalSubscriptionTierSyncRequest {
    pub email: String,
    pub tier: i32,
    /// When this tier should lapse (the operator/billing side passes the crypto
    /// period end). `None` → no expiry (Stripe-managed autopay or free tier); the
    /// subscription-expiry worker only downgrades users with a non-NULL value in
    /// the past. Forced to NULL for tier 0.
    #[serde(default)]
    pub tier_expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct InternalMirrorUserUpsertRequest {
    pub username: String,
    pub email: String,
    pub tier: Option<i32>,
    pub roles: Option<Vec<String>>,
    pub is_active: Option<bool>,
    pub email_verified: Option<bool>,
    pub two_factor_enabled: Option<bool>,
    pub last_login_at: Option<DateTime<Utc>>,
    pub last_login_ip: Option<String>,
    pub last_machine_fingerprint: Option<String>,
    pub terms_accepted: Option<bool>,
    pub privacy_accepted: Option<bool>,
    pub risk_acknowledged: Option<bool>,
    pub terms_version: Option<String>,
    pub privacy_version: Option<String>,
    pub consent_language: Option<String>,
    pub consented_at: Option<DateTime<Utc>>,
    pub consent_ip: Option<String>,
    pub consent_user_agent: Option<String>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct AdminUserSummary {
    pub user_id: Uuid,
    pub username: String,
    pub email: Option<String>,
    pub tier: i32,
    pub roles: Vec<String>,
    pub billing_model: String,
    pub payment_mode: String,
    pub default_payment_method: String,
    pub allowed_payment_methods: Value,
    pub performance_fee_bps: i32,
    pub performance_fees_accrued: rust_decimal::Decimal,
    pub performance_net_realized_pnl: rust_decimal::Decimal,
    pub performance_fee_high_water_mark: rust_decimal::Decimal,
    pub enterprise_config: Option<Value>,
    pub tier_expires_at: Option<DateTime<Utc>>,
    pub is_active: bool,
    pub email_verified: bool,
    pub two_factor_enabled: bool,
    pub last_login_at: Option<DateTime<Utc>>,
    pub last_login_ip: Option<String>,
    pub last_machine_fingerprint: Option<String>,
    pub terms_accepted: bool,
    pub privacy_accepted: bool,
    pub risk_acknowledged: bool,
    pub terms_version: Option<String>,
    pub privacy_version: Option<String>,
    pub consent_language: Option<String>,
    pub consented_at: Option<DateTime<Utc>>,
    pub consent_ip: Option<String>,
    pub consent_user_agent: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Serialize, FromRow)]
pub struct AdminAuditEventRow {
    pub event_id: Uuid,
    pub actor_id: Option<Uuid>,
    pub action: String,
    pub resource: String,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct VolumeAddonCatalogRow {
    pub code: String,
    pub added_volume: Decimal,
    pub price_usd: Decimal,
    pub is_active: bool,
    pub sort_order: i32,
    pub updated_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

fn parse_tier(raw: &str) -> Option<i32> {
    match raw.trim().to_lowercase().as_str() {
        "free" | "starter" => Some(0),
        "basic" => Some(1),
        "pro" => Some(2),
        "advanced" => Some(3),
        "vip" => Some(4),
        "fund" => Some(5),
        "enterprise" => Some(6),
        _ => None,
    }
}

fn parse_billing_model(raw: &str) -> Option<&'static str> {
    match raw.trim().to_lowercase().as_str() {
        "none" | "free" | "gifted" | "complimentary" => Some("none"),
        "monthly" => Some("monthly"),
        "enterprise_custom" | "custom" => Some("enterprise_custom"),
        "hybrid" | "hybrid_custom" | "hybrid_monthly_performance" => Some("enterprise_custom"),
        "performance_custom" | "custom_performance" => Some("performance_custom"),
        "performance"
        | "performance_tiered"
        | "performance_user"
        | "performance_user_27_9"
        | "profit_share_user_27_9" => Some("performance_tiered"),
        // Legacy aliases preserved for compatibility.
        "performance_19_7" | "profit_share_19_7" => Some("performance_tiered"),
        "performance_business" | "profit_share_business" => Some("performance_custom"),
        _ => None,
    }
}

fn default_billing_model_for_tier(tier: i32) -> &'static str {
    match tier {
        0 => "none",
        1..=5 => "monthly",
        _ => "enterprise_custom",
    }
}

fn default_payment_mode_for_billing_model(billing_model: &str) -> &'static str {
    match billing_model {
        "none" => "none",
        "performance_tiered" | "performance_custom" => "autopay",
        _ => "manual",
    }
}

fn default_payment_method_for_billing_model(billing_model: &str) -> &'static str {
    match billing_model {
        "none" => "none",
        "performance_tiered" | "performance_custom" => "card",
        _ => "card",
    }
}

fn default_allowed_payment_methods_for_billing_model(billing_model: &str) -> Value {
    match billing_model {
        "none" => json!([]),
        "performance_tiered" | "performance_custom" => json!(["card"]),
        _ => json!(["card", "pix", "crypto", "bank_transfer"]),
    }
}

fn parse_payment_mode(raw: &str) -> Option<&'static str> {
    match raw.trim().to_lowercase().as_str() {
        "none" | "disabled" | "off" => Some("none"),
        "autopay" | "automatic" => Some("autopay"),
        "manual" | "invoice" => Some("manual"),
        _ => None,
    }
}

fn parse_payment_method(raw: &str) -> Option<&'static str> {
    match raw.trim().to_lowercase().as_str() {
        "none" | "disabled" | "off" => Some("none"),
        "card" | "credit_card" => Some("card"),
        "pix" => Some("pix"),
        "crypto" => Some("crypto"),
        "bank_transfer" | "bank" | "wire" => Some("bank_transfer"),
        "boleto" => Some("boleto"),
        _ => None,
    }
}

fn normalize_allowed_payment_methods(value: &Value) -> Option<Value> {
    let arr = value.as_array()?;
    let mut out: Vec<String> = Vec::new();
    for item in arr {
        let raw = item.as_str()?;
        let method = parse_payment_method(raw)?.to_string();
        if !out.contains(&method) {
            out.push(method);
        }
    }
    Some(json!(out))
}

fn ensure_payment_model_constraints(
    billing_model: &str,
    payment_mode: &str,
    default_payment_method: &str,
    allowed_payment_methods: &Value,
) -> bool {
    let methods = allowed_payment_methods
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| v.as_str().map(|s| s.to_string()))
        .collect::<Vec<String>>();

    match billing_model {
        "none" => payment_mode == "none" && default_payment_method == "none" && methods.is_empty(),
        "performance_tiered" | "performance_custom" => {
            if methods.is_empty() || !methods.iter().any(|m| m == default_payment_method) {
                return false;
            }
            payment_mode == "autopay"
                && default_payment_method == "card"
                && methods.len() == 1
                && methods[0] == "card"
        }
        "monthly" | "enterprise_custom" => {
            !methods.is_empty() && methods.iter().any(|m| m == default_payment_method)
        }
        _ => false,
    }
}

fn validate_enterprise_config(config: &Value) -> bool {
    let obj = match config.as_object() {
        Some(v) => v,
        None => return false,
    };

    if let Some(v) = obj.get("performance_fee_bps") {
        let bps = match v.as_i64() {
            Some(n) => n,
            None => return false,
        };
        if !(500..=1500).contains(&bps) {
            return false;
        }
    }

    if let Some(v) = obj.get("monthly_fee_usd") {
        let fee = match v.as_f64() {
            Some(n) => n,
            None => return false,
        };
        if fee < 0.0 {
            return false;
        }
    }

    for key in [
        "custom_infra",
        "private_rpc",
        "dedicated_execution",
        "hybrid_billing",
    ] {
        if let Some(v) = obj.get(key) {
            if !v.is_boolean() {
                return false;
            }
        }
    }

    true
}

fn default_monthly_trade_volume_cap_for_tier(tier: i32) -> Option<Decimal> {
    match tier {
        0 => Some(Decimal::from(1000)),
        1 => Some(Decimal::from(5000)),
        2 => Some(Decimal::from(8000)),
        3 => Some(Decimal::from(60000)),
        4 => Some(Decimal::from(250000)),
        5 => Some(Decimal::from(1_000_000)),
        6 => Some(Decimal::from(5_000_000)),
        _ => None,
    }
}

fn default_enterprise_config_for_tier(tier: i32) -> Option<Value> {
    if tier >= 6 {
        Some(json!({
            "custom_infra": true,
            "private_rpc": true,
            "dedicated_execution": true,
            "hybrid_billing": true,
            "performance_fee_bps_min": 500,
            "performance_fee_bps_max": 1500
        }))
    } else {
        None
    }
}

pub(crate) fn billing_profile_for_tier(
    tier: i32,
) -> (
    &'static str,
    &'static str,
    &'static str,
    Value,
    i32,
    Option<Value>,
) {
    let billing_model = default_billing_model_for_tier(tier);
    let payment_mode = default_payment_mode_for_billing_model(billing_model);
    let default_payment_method = default_payment_method_for_billing_model(billing_model);
    let allowed_payment_methods = default_allowed_payment_methods_for_billing_model(billing_model);
    let performance_fee_bps = volume_fee_bps_for_tier(tier);
    let enterprise_config = default_enterprise_config_for_tier(tier);
    (
        billing_model,
        payment_mode,
        default_payment_method,
        allowed_payment_methods,
        performance_fee_bps,
        enterprise_config,
    )
}

fn serialize_volume_addon_pack(pack: &VolumeAddonCatalogRow) -> Value {
    json!({
        "code": pack.code,
        "added_volume": pack.added_volume,
        "price_usd": pack.price_usd,
        "is_active": pack.is_active,
        "sort_order": pack.sort_order,
        "updated_by": pack.updated_by,
        "created_at": pack.created_at.timestamp_millis(),
        "updated_at": pack.updated_at.timestamp_millis()
    })
}

async fn load_volume_addon_catalog(
    pg_pool: &sqlx::PgPool,
    active_only: bool,
) -> Result<Vec<VolumeAddonCatalogRow>, StatusCode> {
    let query = if active_only {
        r#"
        SELECT code, added_volume, price_usd, is_active, sort_order, updated_by, created_at, updated_at
        FROM volume_addon_catalog
        WHERE is_active = TRUE
        ORDER BY sort_order ASC, code ASC
        "#
    } else {
        r#"
        SELECT code, added_volume, price_usd, is_active, sort_order, updated_by, created_at, updated_at
        FROM volume_addon_catalog
        ORDER BY is_active DESC, sort_order ASC, code ASC
        "#
    };

    sqlx::query_as::<_, VolumeAddonCatalogRow>(query)
        .fetch_all(pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

fn billing_model_allowed_for_tier(tier: i32, billing_model: &str) -> bool {
    match tier {
        0 => billing_model == "none",
        1..=4 => matches!(billing_model, "none" | "monthly" | "performance_tiered"),
        _ => matches!(
            billing_model,
            "none" | "monthly" | "performance_custom" | "enterprise_custom"
        ),
    }
}

pub async fn create_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    JsonBody(request): JsonBody<CreateUser>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let _ = claims;
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    if !validate_username(&request.username) {
        return Ok(Json(json!({
            "success": false,
            "error": "Invalid username. Must be 3-30 characters, alphanumeric and underscores only"
        })));
    }

    if let Some(ref email) = request.email {
        if !validate_email(email) {
            return Ok(Json(json!({
                "success": false,
                "error": "Invalid email format"
            })));
        }
    }

    if let Err(err) = validate_password(&request.password) {
        return Ok(Json(json!({
            "success": false,
            "error": err
        })));
    }

    let username_exists: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM users WHERE username = $1")
            .bind(&request.username)
            .fetch_optional(&app_state.pg_pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if username_exists.is_some() {
        return Ok(Json(json!({
            "success": false,
            "error": "Username already exists"
        })));
    }

    if let Some(email) = request.email.as_ref() {
        let email_exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE email = $1")
            .bind(email)
            .fetch_optional(&app_state.pg_pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if email_exists.is_some() {
            return Ok(Json(json!({
                "success": false,
                "error": "Email already exists"
            })));
        }
    }

    let password_hash =
        hash_password_secure(&request.password).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let user_id = Uuid::new_v4();
    let tier = request.tier.unwrap_or(0).clamp(0, 5);
    let (
        billing_model,
        payment_mode,
        default_payment_method,
        allowed_payment_methods,
        performance_fee_bps,
        enterprise_config,
    ) = billing_profile_for_tier(tier);

    sqlx::query(
        r#"
        INSERT INTO users (id, username, password_hash, email, tier, billing_model, payment_mode, default_payment_method, allowed_payment_methods, performance_fee_bps, enterprise_config, is_active, email_verified, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, TRUE, FALSE, NOW(), NOW())
        "#,
    )
    .bind(user_id)
    .bind(&request.username)
    .bind(password_hash)
    .bind(request.email.clone())
    .bind(tier)
    .bind(billing_model)
    .bind(payment_mode)
    .bind(default_payment_method)
    .bind(allowed_payment_methods)
    .bind(performance_fee_bps)
    .bind(enterprise_config)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        request.email.clone(),
        Some(tier_to_label(tier).to_string()),
        "account_created",
    )
    .await;
    if tier == 0 {
        lead_scoring::track_user_event_best_effort(
            &app_state,
            user_id,
            request.email.clone(),
            Some("starter".to_string()),
            "starter_tier_enrolled",
        )
        .await;
    }

    Ok(Json(json!({
        "success": true,
        "user_id": user_id,
        "username": request.username,
        "tier": tier
    })))
}

pub async fn get_current_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let billing_row: Option<(String, String, String, Value, i32, rust_decimal::Decimal, rust_decimal::Decimal, rust_decimal::Decimal, Option<Value>, Decimal, Decimal, Decimal, i32)> = sqlx::query_as(
        "SELECT billing_model, payment_mode, default_payment_method, allowed_payment_methods, performance_fee_bps, performance_fees_accrued, performance_net_realized_pnl, performance_fee_high_water_mark, enterprise_config, amount_tradeable, amount_traded, monthly_volume_addon, tier FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (
        billing_model,
        payment_mode,
        default_payment_method,
        allowed_payment_methods,
        performance_fee_bps,
        performance_fees_accrued,
        performance_net_realized_pnl,
        performance_fee_high_water_mark,
        enterprise_config,
        amount_tradeable,
        amount_traded,
        monthly_volume_addon,
        tier_i32,
    ) = billing_row.unwrap_or_else(|| {
        (
            "none".to_string(),
            "none".to_string(),
            "none".to_string(),
            json!([]),
            0,
            rust_decimal::Decimal::ZERO,
            rust_decimal::Decimal::ZERO,
            rust_decimal::Decimal::ZERO,
            None,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ZERO,
            0,
        )
    });
    let base_monthly_volume_cap = if amount_tradeable > Decimal::ZERO {
        amount_tradeable
    } else {
        default_monthly_trade_volume_cap_for_tier(tier_i32).unwrap_or(Decimal::ZERO)
    };
    let effective_monthly_volume_cap =
        base_monthly_volume_cap + monthly_volume_addon.max(Decimal::ZERO);

    Ok(Json(json!({
        "success": true,
        "user_id": user_id,
        "username": claims.username,
        "tier": tier_to_label(match claims.tier {
            crate::security::auth::UserTier::Free => 0,
            crate::security::auth::UserTier::Basic => 1,
            crate::security::auth::UserTier::Pro => 2,
            crate::security::auth::UserTier::Advanced => 3,
            crate::security::auth::UserTier::VIP => 4,
            crate::security::auth::UserTier::Fund => 5,
            crate::security::auth::UserTier::Enterprise => 6,
        }),
        "billing_model": billing_model,
        "payment_mode": payment_mode,
        "default_payment_method": default_payment_method,
        "allowed_payment_methods": allowed_payment_methods,
        "performance_fee_bps": performance_fee_bps,
        "performance_fees_accrued": performance_fees_accrued,
        "performance_net_realized_pnl": performance_net_realized_pnl,
        "performance_fee_high_water_mark": performance_fee_high_water_mark,
        "enterprise_config": enterprise_config,
        "trade_volume": {
            "base_monthly_cap": base_monthly_volume_cap,
            "monthly_volume_addon": monthly_volume_addon,
            "effective_monthly_cap": effective_monthly_volume_cap,
            "used_this_month": amount_traded,
            "remaining_this_month": (effective_monthly_volume_cap - amount_traded).max(Decimal::ZERO),
        }
    })))
}

pub async fn get_volume_addon_options(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let row: Option<(i32, String, String, Value, Decimal, Decimal, Decimal)> = sqlx::query_as(
        "SELECT tier, billing_model, default_payment_method, allowed_payment_methods, amount_tradeable, amount_traded, monthly_volume_addon FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (
        tier,
        billing_model,
        default_payment_method,
        allowed_payment_methods,
        amount_tradeable,
        amount_traded,
        monthly_volume_addon,
    ) = row.ok_or(StatusCode::NOT_FOUND)?;

    let base_monthly_cap = if amount_tradeable > Decimal::ZERO {
        amount_tradeable
    } else {
        default_monthly_trade_volume_cap_for_tier(tier).unwrap_or(Decimal::ZERO)
    };
    let effective_monthly_cap = base_monthly_cap + monthly_volume_addon.max(Decimal::ZERO);
    let pack_rows = load_volume_addon_catalog(app_state.pg_reader(), true).await?;
    let packs: Vec<Value> = pack_rows.iter().map(serialize_volume_addon_pack).collect();

    Ok(Json(json!({
        "success": true,
        "eligible": false,
        "checkout_enabled": false,
        "billing_model": billing_model,
        "default_payment_method": default_payment_method,
        "allowed_payment_methods": allowed_payment_methods,
        "message": "Volume add-on checkout is temporarily unavailable until payment verification is integrated.",
        "current_usage": {
            "base_monthly_cap": base_monthly_cap,
            "monthly_volume_addon": monthly_volume_addon,
            "effective_monthly_cap": effective_monthly_cap,
            "used_this_month": amount_traded,
            "remaining_this_month": (effective_monthly_cap - amount_traded).max(Decimal::ZERO),
        },
        "packs": packs,
    })))
}

pub async fn purchase_volume_addon(
    Extension(_app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(payload): JsonBody<PurchaseVolumeAddonRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let _ = claims;
    let _ = payload;
    Ok(Json(json!({
        "success": false,
        "error": "Volume add-on checkout requires a verified payment session and is temporarily unavailable."
    })))
}

#[derive(Debug, Deserialize)]
pub struct UpdateVolumeOverageRequest {
    /// Turn opt-in overage on or off.
    pub enabled: bool,
    /// Ceiling on extra notional past the monthly cap. Required (and must be
    /// > 0) when enabling — overage without a bound is exactly the surprise we
    /// refuse to create.
    pub overage_limit_usd: Option<Decimal>,
}

/// Configure opt-in monthly-volume overage.
///
/// This is what turns the hard volume wall into a soft, user-bounded ceiling:
/// with overage on, a trade that would cross the cap is allowed up to
/// `overage_limit_usd` of extra notional instead of being rejected mid-position.
/// Both fields default to off/zero, so an account is only ever affected after an
/// explicit, bounded opt-in.
pub async fn update_volume_overage(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(payload): JsonBody<UpdateVolumeOverageRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let limit = if payload.enabled {
        // Enabling demands a positive ceiling — refuse an unbounded overage.
        match payload.overage_limit_usd {
            Some(limit) if limit > Decimal::ZERO => limit,
            _ => return Err(StatusCode::BAD_REQUEST),
        }
    } else {
        // Disabling clears the ceiling so a later re-enable can't silently
        // resurrect a stale, forgotten limit.
        Decimal::ZERO
    };

    sqlx::query(
        "UPDATE users SET volume_auto_overage_enabled = $2, volume_overage_limit_usd = $3, updated_at = NOW() WHERE id = $1",
    )
    .bind(user_id)
    .bind(payload.enabled)
    .bind(limit)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({
        "success": true,
        "volume_auto_overage_enabled": payload.enabled,
        "volume_overage_limit_usd": limit,
        "message": if payload.enabled {
            format!("Volume overage enabled with a ceiling of {limit} extra notional past your monthly cap.")
        } else {
            "Volume overage disabled — trades that would exceed the monthly cap are blocked.".to_string()
        },
    })))
}

#[derive(Debug, Deserialize)]
pub struct UpdateCurrentUserRequest {
    pub billing_model: Option<String>,
    pub payment_mode: Option<String>,
    pub default_payment_method: Option<String>,
    pub allowed_payment_methods: Option<Value>,
}

pub async fn update_current_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(update_data): JsonBody<UpdateCurrentUserRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let (current_tier, current_billing_model, current_payment_mode, current_default_payment_method, current_allowed_payment_methods): (i32, String, String, String, Value) = sqlx::query_as(
        "SELECT tier, billing_model, payment_mode, default_payment_method, allowed_payment_methods FROM users WHERE id = $1",
    )
        .bind(user_id)
        .fetch_optional(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;

    let requested_billing_model = match update_data.billing_model.as_deref() {
        Some(raw) => Some(parse_billing_model(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let billing_model = requested_billing_model.unwrap_or(current_billing_model.as_str());
    let requested_payment_mode = match update_data.payment_mode.as_deref() {
        Some(raw) => Some(parse_payment_mode(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let requested_default_payment_method = match update_data.default_payment_method.as_deref() {
        Some(raw) => Some(parse_payment_method(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let requested_allowed_payment_methods = match update_data.allowed_payment_methods.as_ref() {
        Some(v) => normalize_allowed_payment_methods(v).ok_or(StatusCode::BAD_REQUEST)?,
        None => current_allowed_payment_methods.clone(),
    };
    let payment_mode = requested_payment_mode.unwrap_or_else(|| {
        if requested_billing_model.is_some() {
            default_payment_mode_for_billing_model(billing_model)
        } else {
            current_payment_mode.as_str()
        }
    });
    let default_payment_method = requested_default_payment_method.unwrap_or_else(|| {
        if requested_billing_model.is_some() {
            default_payment_method_for_billing_model(billing_model)
        } else {
            current_default_payment_method.as_str()
        }
    });
    let allowed_payment_methods = if update_data.allowed_payment_methods.is_some() {
        requested_allowed_payment_methods
    } else if requested_billing_model.is_some() {
        default_allowed_payment_methods_for_billing_model(billing_model)
    } else {
        current_allowed_payment_methods.clone()
    };

    let allowed_for_tier = billing_model_allowed_for_tier(current_tier, billing_model);
    if !allowed_for_tier {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !ensure_payment_model_constraints(
        billing_model,
        payment_mode,
        default_payment_method,
        &allowed_payment_methods,
    ) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let affected = sqlx::query(
        r#"
        UPDATE users
        SET billing_model = $1,
            payment_mode = $2,
            default_payment_method = $3,
            allowed_payment_methods = $4,
            updated_at = NOW()
        WHERE id = $5
        "#,
    )
    .bind(billing_model)
    .bind(payment_mode)
    .bind(default_payment_method)
    .bind(&allowed_payment_methods)
    .bind(user_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .rows_affected();

    if affected == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(json!({
        "success": true,
        "billing_model": billing_model,
        "payment_mode": payment_mode,
        "default_payment_method": default_payment_method,
        "allowed_payment_methods": allowed_payment_methods,
        "message": "Billing preference updated"
    })))
}

/// Returns true if the user has durably acknowledged the live-trading risk
/// disclosure. Used to gate any bot from running live. Read failures default to
/// `false` (fail closed — never let a bot go live on a DB error).
pub async fn user_has_acknowledged_risk(pool: &sqlx::PgPool, user_id: Uuid) -> bool {
    sqlx::query_scalar::<_, bool>("SELECT risk_acknowledged FROM users WHERE id = $1")
        .bind(user_id)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// Authenticated, durable risk acknowledgement. The frontend calls this when the
/// user accepts the live-trading risk disclosure, so the acknowledgement survives
/// across devices and is the server-side source of truth for the live-trading
/// gate (browser localStorage alone is not trustworthy or auditable).
pub async fn acknowledge_risk(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let affected = sqlx::query(
        r#"
        UPDATE users
        SET risk_acknowledged = TRUE,
            risk_acknowledged_at = COALESCE(risk_acknowledged_at, NOW()),
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(user_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .rows_affected();

    if affected == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(json!({
        "success": true,
        "risk_acknowledged": true,
        "message": "Live-trading risk acknowledged"
    })))
}

pub async fn delete_current_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    cleanup_user_cassandra_data(&app_state, user_id).await;

    let deleted = sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if deleted.rows_affected() == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(json!({
        "success": true,
        "message": "Account deleted successfully"
    })))
}

pub async fn admin_list_users(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Query(query): Query<AdminListUsersQuery>,
) -> Result<Json<Vec<AdminUserSummary>>, StatusCode> {
    let _ = claims;
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    let limit = query.limit.unwrap_or(100).clamp(1, 500) as i64;
    let users = sqlx::query_as::<_, AdminUserSummary>(
        r#"
        SELECT
            id AS user_id,
            username,
            email,
            tier,
            roles,
            billing_model,
            payment_mode,
            default_payment_method,
            allowed_payment_methods,
            performance_fee_bps,
            performance_fees_accrued,
            performance_net_realized_pnl,
            performance_fee_high_water_mark,
            enterprise_config,
            tier_expires_at,
            is_active,
            email_verified,
            two_factor_enabled,
            last_login_at,
            last_login_ip,
            last_machine_fingerprint,
            terms_accepted,
            privacy_accepted,
            risk_acknowledged,
            terms_version,
            privacy_version,
            consent_language,
            consented_at,
            consent_ip,
            consent_user_agent,
            (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at,
            (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT AS updated_at
        FROM users
        ORDER BY created_at DESC
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(users))
}

pub async fn admin_get_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(user_id): Path<Uuid>,
) -> Result<Json<AdminUserSummary>, StatusCode> {
    let _ = claims;
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    let user = sqlx::query_as::<_, AdminUserSummary>(
        r#"
        SELECT
            id AS user_id,
            username,
            email,
            tier,
            roles,
            billing_model,
            payment_mode,
            default_payment_method,
            allowed_payment_methods,
            performance_fee_bps,
            performance_fees_accrued,
            performance_net_realized_pnl,
            performance_fee_high_water_mark,
            enterprise_config,
            tier_expires_at,
            is_active,
            email_verified,
            two_factor_enabled,
            last_login_at,
            last_login_ip,
            last_machine_fingerprint,
            terms_accepted,
            privacy_accepted,
            risk_acknowledged,
            terms_version,
            privacy_version,
            consent_language,
            consented_at,
            consent_ip,
            consent_user_agent,
            (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at,
            (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT AS updated_at
        FROM users
        WHERE id = $1
        "#,
    )
    .bind(user_id)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(user))
}

pub async fn admin_list_user_audit_events(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(user_id): Path<Uuid>,
    Query(query): Query<AdminUserAuditQuery>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let _ = claims;
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    let limit = query.limit.unwrap_or(150).clamp(1, 500);
    let rows = sqlx::query_as::<_, AdminAuditEventRow>(
        r#"
        SELECT event_id, actor_id, action, resource, metadata, created_at
        FROM audit_events
        WHERE user_id = $1
        ORDER BY created_at DESC
        LIMIT $2
        "#,
    )
    .bind(user_id)
    .bind(limit)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let payload = rows
        .into_iter()
        .map(|row| {
            json!({
                "event_id": row.event_id,
                "actor_id": row.actor_id,
                "action": row.action,
                "resource": row.resource,
                "metadata": row.metadata,
                "created_at": row.created_at,
            })
        })
        .collect();

    Ok(Json(payload))
}

pub async fn admin_list_volume_addons(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let _ = claims;
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    let packs = load_volume_addon_catalog(app_state.pg_reader(), false).await?;
    let serialized: Vec<Value> = packs.iter().map(serialize_volume_addon_pack).collect();
    Ok(Json(json!({
        "success": true,
        "packs": serialized,
    })))
}

pub async fn admin_upsert_volume_addon(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(code): Path<String>,
    JsonBody(payload): JsonBody<AdminUpsertVolumeAddonRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }
    if payload.added_volume <= Decimal::ZERO || payload.price_usd < Decimal::ZERO {
        return Err(StatusCode::BAD_REQUEST);
    }
    let normalized_code = code.trim().to_lowercase();
    if normalized_code.is_empty() || normalized_code.len() > 32 {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !normalized_code
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let updater_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let is_active = payload.is_active.unwrap_or(true);
    let sort_order = payload.sort_order.unwrap_or(0);

    sqlx::query(
        r#"
        INSERT INTO volume_addon_catalog (code, added_volume, price_usd, is_active, sort_order, updated_by, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())
        ON CONFLICT (code)
        DO UPDATE SET
            added_volume = EXCLUDED.added_volume,
            price_usd = EXCLUDED.price_usd,
            is_active = EXCLUDED.is_active,
            sort_order = EXCLUDED.sort_order,
            updated_by = EXCLUDED.updated_by,
            updated_at = NOW()
        "#,
    )
    .bind(&normalized_code)
    .bind(payload.added_volume)
    .bind(payload.price_usd)
    .bind(is_active)
    .bind(sort_order)
    .bind(updater_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let updated: VolumeAddonCatalogRow = sqlx::query_as(
        r#"
        SELECT code, added_volume, price_usd, is_active, sort_order, updated_by, created_at, updated_at
        FROM volume_addon_catalog
        WHERE code = $1
        "#,
    )
    .bind(&normalized_code)
    .fetch_one(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({
        "success": true,
        "pack": serialize_volume_addon_pack(&updated),
        "message": "Volume add-on pack saved."
    })))
}

pub async fn admin_update_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(user_id): Path<Uuid>,
    JsonBody(payload): JsonBody<AdminUpdateUserRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let _ = claims;
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }
    let (
        current_tier,
        current_billing_model,
        current_payment_mode,
        current_default_payment_method,
        current_allowed_payment_methods,
    ): (i32, String, String, String, Value) = sqlx::query_as(
        "SELECT tier, billing_model, payment_mode, default_payment_method, allowed_payment_methods FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::NOT_FOUND)?;
    let tier_update = match payload.tier.as_deref() {
        Some(raw) => Some(parse_tier(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let username_update = payload
        .username
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    if let Some(username) = username_update.as_ref() {
        if !validate_username(username) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let existing: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM users WHERE username = $1 AND id <> $2")
                .bind(username)
                .bind(user_id)
                .fetch_optional(&app_state.pg_pool)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if existing.is_some() {
            return Err(StatusCode::CONFLICT);
        }
    }
    let email_update = payload
        .email
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| value.to_lowercase());
    if let Some(email) = email_update.as_ref() {
        if !validate_email(email) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let existing: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM users WHERE email = $1 AND id <> $2")
                .bind(email)
                .bind(user_id)
                .fetch_optional(&app_state.pg_pool)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if existing.is_some() {
            return Err(StatusCode::CONFLICT);
        }
    }
    let target_tier = tier_update.unwrap_or(current_tier);
    let billing_model_update = match payload.billing_model.as_deref() {
        Some(raw) => Some(parse_billing_model(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    if let Some(model) = billing_model_update {
        if !billing_model_allowed_for_tier(target_tier, model) {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let billing_model_update = if billing_model_update.is_none() && tier_update.is_some() {
        Some(default_billing_model_for_tier(target_tier))
    } else {
        billing_model_update
    };
    let payment_mode_update = match payload.payment_mode.as_deref() {
        Some(raw) => Some(parse_payment_mode(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let default_payment_method_update = match payload.default_payment_method.as_deref() {
        Some(raw) => Some(parse_payment_method(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let allowed_payment_methods_update = match payload.allowed_payment_methods.as_ref() {
        Some(v) => Some(normalize_allowed_payment_methods(v).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let performance_fee_bps_update = match payload.performance_fee_bps {
        Some(v) if (0..=10_000).contains(&v) => Some(v),
        Some(_) => return Err(StatusCode::BAD_REQUEST),
        None => None,
    };
    let performance_fee_bps_update =
        if performance_fee_bps_update.is_none() && tier_update.is_some() {
            Some(volume_fee_bps_for_tier(target_tier))
        } else {
            performance_fee_bps_update
        };
    let enterprise_config_update = match payload.enterprise_config.as_ref() {
        Some(v) if validate_enterprise_config(v) => Some(v.clone()),
        Some(_) => return Err(StatusCode::BAD_REQUEST),
        None => None,
    };

    let target_billing_model = billing_model_update.unwrap_or(current_billing_model.as_str());
    let target_payment_mode = payment_mode_update.unwrap_or_else(|| {
        if billing_model_update.is_some() {
            default_payment_mode_for_billing_model(target_billing_model)
        } else {
            current_payment_mode.as_str()
        }
    });
    let target_default_payment_method = default_payment_method_update.unwrap_or_else(|| {
        if billing_model_update.is_some() {
            default_payment_method_for_billing_model(target_billing_model)
        } else {
            current_default_payment_method.as_str()
        }
    });
    let target_allowed_payment_methods =
        allowed_payment_methods_update.clone().unwrap_or_else(|| {
            if billing_model_update.is_some() {
                default_allowed_payment_methods_for_billing_model(target_billing_model)
            } else {
                current_allowed_payment_methods.clone()
            }
        });
    if !ensure_payment_model_constraints(
        target_billing_model,
        target_payment_mode,
        target_default_payment_method,
        &target_allowed_payment_methods,
    ) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let persisted_payment_mode_update =
        if payment_mode_update.is_some() || billing_model_update.is_some() {
            Some(target_payment_mode)
        } else {
            None
        };
    let persisted_default_payment_method_update =
        if default_payment_method_update.is_some() || billing_model_update.is_some() {
            Some(target_default_payment_method)
        } else {
            None
        };
    let persisted_allowed_payment_methods_update =
        if allowed_payment_methods_update.is_some() || billing_model_update.is_some() {
            Some(target_allowed_payment_methods.clone())
        } else {
            None
        };

    // Subscription term (enterprise/negotiated annual contracts). Three-state:
    // absent → leave the column untouched; empty string → clear (permanent);
    // a date/timestamp → set the expiry the subscription-expiry worker enforces.
    let (tier_expires_should_update, tier_expires_value): (bool, Option<DateTime<Utc>>) =
        match payload.tier_expires_at.as_deref() {
            None => (false, None),
            Some(s) if s.trim().is_empty() => (true, None),
            Some(s) => {
                let s = s.trim();
                let parsed = DateTime::parse_from_rfc3339(s)
                    .map(|dt| dt.with_timezone(&Utc))
                    .ok()
                    .or_else(|| {
                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                            .ok()
                            .and_then(|d| d.and_hms_opt(0, 0, 0))
                            .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                    });
                match parsed {
                    Some(dt) => (true, Some(dt)),
                    None => return Err(StatusCode::BAD_REQUEST),
                }
            }
        };

    let affected = sqlx::query(
        r#"
        UPDATE users
        SET username = COALESCE($1, username),
            email = COALESCE($2, email),
            tier = COALESCE($3, tier),
            billing_model = COALESCE($4, billing_model),
            is_active = COALESCE($5, is_active),
            email_verified = COALESCE($6, email_verified),
            two_factor_enabled = COALESCE($7, two_factor_enabled),
            performance_fee_bps = COALESCE($8, performance_fee_bps),
            enterprise_config = COALESCE($9, enterprise_config),
            payment_mode = COALESCE($10, payment_mode),
            default_payment_method = COALESCE($11, default_payment_method),
            allowed_payment_methods = COALESCE($12, allowed_payment_methods),
            tier_expires_at = CASE WHEN $13 THEN $14 ELSE tier_expires_at END,
            updated_at = NOW()
        WHERE id = $15
        "#,
    )
    .bind(username_update)
    .bind(email_update)
    .bind(tier_update)
    .bind(billing_model_update)
    .bind(payload.is_active)
    .bind(payload.email_verified)
    .bind(payload.two_factor_enabled)
    .bind(performance_fee_bps_update)
    .bind(enterprise_config_update)
    .bind(persisted_payment_mode_update)
    .bind(persisted_default_payment_method_update)
    .bind(persisted_allowed_payment_methods_update)
    .bind(tier_expires_should_update)
    .bind(tier_expires_value)
    .bind(user_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .rows_affected();

    if affected == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    if let Ok(mut conn) = app_state.auth_service.valkey.get_conn().await {
        let key = format!("auth:user_tier:{}", user_id);
        let _: redis::RedisResult<()> = conn.del(key).await;
    }

    Ok(Json(json!({
        "success": true,
        "message": "User updated successfully"
    })))
}

pub async fn admin_delete_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(user_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    if requester_id == user_id {
        return Err(StatusCode::BAD_REQUEST);
    }

    let exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE id = $1")
        .bind(user_id)
        .fetch_optional(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if exists.is_none() {
        return Err(StatusCode::NOT_FOUND);
    }
    cleanup_user_cassandra_data(&app_state, user_id).await;

    let deleted = sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if deleted.rows_affected() == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(json!({
        "success": true,
        "message": "User deleted successfully"
    })))
}

pub async fn internal_sync_subscription_tier(
    headers: HeaderMap,
    Extension(app_state): Extension<AppState>,
    JsonBody(payload): JsonBody<InternalSubscriptionTierSyncRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let configured_secret = std::env::var("INTERNAL_SYNC_SECRET")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let provided_secret = headers
        .get("x-internal-sync-secret")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if !crate::security::constant_time_eq(provided_secret.as_bytes(), configured_secret.as_bytes()) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let normalized_email = payload.email.trim().to_lowercase();
    if normalized_email.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    // Clamp at 6 (Enterprise). The internal-sync endpoint is guarded
    // by INTERNAL_SYNC_SECRET, so the only callers are operator-side
    // automation (billing/CRM). Self-serve signup stays capped at 5 in
    // the register handler — Enterprise is sales-assisted only.
    let target_tier = payload.tier.clamp(0, 6);
    let (
        billing_model,
        payment_mode,
        default_payment_method,
        allowed_payment_methods,
        performance_fee_bps,
        enterprise_config,
    ) = billing_profile_for_tier(target_tier);

    // Tier 0 never carries an expiry; otherwise honor the operator-supplied end.
    let tier_expires_at = if target_tier == 0 {
        None
    } else {
        payload.tier_expires_at
    };

    let updated_user_ids: Vec<(Uuid,)> = sqlx::query_as(
        r#"
        UPDATE users
        SET tier = $1,
            billing_model = $2,
            payment_mode = $3,
            default_payment_method = $4,
            allowed_payment_methods = $5,
            performance_fee_bps = $6,
            enterprise_config = $7,
            tier_expires_at = $9,
            updated_at = NOW()
        WHERE LOWER(email) = $8
        RETURNING id
        "#,
    )
    .bind(target_tier)
    .bind(billing_model)
    .bind(payment_mode)
    .bind(default_payment_method)
    .bind(allowed_payment_methods)
    .bind(performance_fee_bps)
    .bind(enterprise_config)
    .bind(&normalized_email)
    .bind(tier_expires_at)
    .fetch_all(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let Ok(mut conn) = app_state.auth_service.valkey.get_conn().await {
        for (user_id,) in &updated_user_ids {
            let key = format!("auth:user_tier:{}", user_id);
            let _: redis::RedisResult<()> = conn.del(key).await;
        }
    }

    // Auditable subscription history (best-effort; never fail the sync on it).
    for (user_id,) in &updated_user_ids {
        record_subscription_event(
            &app_state.pg_pool,
            *user_id,
            None,
            target_tier,
            "tier_synced",
            tier_expires_at,
        )
        .await;
    }

    Ok(Json(json!({
        "success": true,
        "updated": !updated_user_ids.is_empty()
    })))
}

/// Append a tier-change record to `subscription_events`. Best-effort: logs and
/// swallows errors so a logging failure never blocks the tier change itself.
/// Every tier-change path (sync, expiry worker, future renewal) should call this.
pub async fn record_subscription_event(
    pool: &sqlx::PgPool,
    user_id: Uuid,
    from_tier: Option<i32>,
    to_tier: i32,
    reason: &str,
    expires_at: Option<DateTime<Utc>>,
) {
    let res = sqlx::query(
        r#"
        INSERT INTO bot_subscription_events (user_id, from_tier, to_tier, reason, expires_at)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(user_id)
    .bind(from_tier)
    .bind(to_tier)
    .bind(reason)
    .bind(expires_at)
    .execute(pool)
    .await;
    if let Err(e) = res {
        tracing::warn!(user = %user_id, reason = %reason, error = ?e, "record_subscription_event: insert failed");
    }
}

pub async fn internal_upsert_mirror_user(
    headers: HeaderMap,
    Extension(app_state): Extension<AppState>,
    JsonBody(payload): JsonBody<InternalMirrorUserUpsertRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let configured_secret = std::env::var("INTERNAL_SYNC_SECRET")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let provided_secret = headers
        .get("x-internal-sync-secret")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if !crate::security::constant_time_eq(provided_secret.as_bytes(), configured_secret.as_bytes()) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let username = payload.username.trim().to_string();
    let email = payload.email.trim().to_lowercase();
    if username.is_empty() || email.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    let target_tier = payload.tier.unwrap_or(0).clamp(0, 5);
    let (
        billing_model,
        payment_mode,
        default_payment_method,
        allowed_payment_methods,
        performance_fee_bps,
        enterprise_config,
    ) = billing_profile_for_tier(target_tier);
    let roles = payload
        .roles
        .clone()
        .filter(|values| !values.is_empty())
        .unwrap_or_else(|| vec!["10001".to_string()]);
    let is_active = payload.is_active.unwrap_or(true);
    let email_verified = payload.email_verified.unwrap_or(false);
    let two_factor_enabled = payload.two_factor_enabled.unwrap_or(false);
    let terms_accepted = payload.terms_accepted.unwrap_or(false);
    let privacy_accepted = payload.privacy_accepted.unwrap_or(false);
    let risk_acknowledged = payload.risk_acknowledged.unwrap_or(false);

    let existing_user_id = sqlx::query_scalar::<_, Uuid>(
        r#"
        SELECT id
        FROM users
        WHERE LOWER(email) = $1 OR username = $2
        ORDER BY created_at ASC
        LIMIT 1
        "#,
    )
    .bind(&email)
    .bind(&username)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut created = false;
    let user_id = if let Some(user_id) = existing_user_id {
        sqlx::query(
            r#"
            UPDATE users
            SET username = $1,
                email = $2,
                tier = $3,
                roles = $4,
                billing_model = $5,
                payment_mode = $6,
                default_payment_method = $7,
                allowed_payment_methods = $8,
                performance_fee_bps = $9,
                enterprise_config = $10,
                is_active = $11,
                email_verified = $12,
                two_factor_enabled = $13,
                last_login_at = $14,
                last_login_ip = $15,
                last_machine_fingerprint = $16,
                terms_accepted = $17,
                privacy_accepted = $18,
                risk_acknowledged = $19,
                terms_version = $20,
                privacy_version = $21,
                consent_language = $22,
                consented_at = $23,
                consent_ip = $24,
                consent_user_agent = $25,
                updated_at = NOW()
            WHERE id = $26
            "#,
        )
        .bind(&username)
        .bind(&email)
        .bind(target_tier)
        .bind(&roles)
        .bind(billing_model)
        .bind(payment_mode)
        .bind(default_payment_method)
        .bind(allowed_payment_methods)
        .bind(performance_fee_bps)
        .bind(enterprise_config)
        .bind(is_active)
        .bind(email_verified)
        .bind(two_factor_enabled)
        .bind(payload.last_login_at)
        .bind(payload.last_login_ip.as_deref())
        .bind(payload.last_machine_fingerprint.as_deref())
        .bind(terms_accepted)
        .bind(privacy_accepted)
        .bind(risk_acknowledged)
        .bind(payload.terms_version.as_deref())
        .bind(payload.privacy_version.as_deref())
        .bind(payload.consent_language.as_deref())
        .bind(payload.consented_at)
        .bind(payload.consent_ip.as_deref())
        .bind(payload.consent_user_agent.as_deref())
        .bind(user_id)
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        user_id
    } else {
        created = true;
        sqlx::query_scalar::<_, Uuid>(
            r#"
            INSERT INTO users (
                username,
                password_hash,
                email,
                tier,
                roles,
                billing_model,
                payment_mode,
                default_payment_method,
                allowed_payment_methods,
                performance_fee_bps,
                enterprise_config,
                is_active,
                email_verified,
                two_factor_enabled,
                last_login_at,
                last_login_ip,
                last_machine_fingerprint,
                terms_accepted,
                privacy_accepted,
                risk_acknowledged,
                terms_version,
                privacy_version,
                consent_language,
                consented_at,
                consent_ip,
                consent_user_agent
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)
            RETURNING id
            "#,
        )
        .bind(&username)
        .bind("auth-managed-user")
        .bind(&email)
        .bind(target_tier)
        .bind(&roles)
        .bind(billing_model)
        .bind(payment_mode)
        .bind(default_payment_method)
        .bind(allowed_payment_methods)
        .bind(performance_fee_bps)
        .bind(enterprise_config)
        .bind(is_active)
        .bind(email_verified)
        .bind(two_factor_enabled)
        .bind(payload.last_login_at)
        .bind(payload.last_login_ip.as_deref())
        .bind(payload.last_machine_fingerprint.as_deref())
        .bind(terms_accepted)
        .bind(privacy_accepted)
        .bind(risk_acknowledged)
        .bind(payload.terms_version.as_deref())
        .bind(payload.privacy_version.as_deref())
        .bind(payload.consent_language.as_deref())
        .bind(payload.consented_at)
        .bind(payload.consent_ip.as_deref())
        .bind(payload.consent_user_agent.as_deref())
        .fetch_one(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    Ok(Json(json!({
        "success": true,
        "created": created,
        "user_id": user_id
    })))
}

async fn cleanup_user_cassandra_data(app_state: &AppState, user_id: Uuid) {
    let bot_ids: Vec<(Uuid,)> = match app_state
        .cassandra
        .execute_typed(
            "SELECT bot_id FROM trading_bots WHERE user_id = ?",
            (user_id,),
            Consistency::Quorum,
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            warn!(
                "failed to load Cassandra bot rows for user {}: {:?}",
                user_id, err
            );
            Vec::new()
        }
    };

    for (bot_id,) in &bot_ids {
        let _ = app_state.bot_cache.delete_bot(bot_id, &user_id).await;
        let _ = app_state
            .bot_cache
            .valkey()
            .publish_bot_changed(bot_id)
            .await;
        if let Err(err) = app_state
            .cassandra
            .execute_write(
                "DELETE FROM trading_history WHERE bot_id = ?",
                (*bot_id,),
                Consistency::Quorum,
            )
            .await
        {
            warn!(
                "failed to delete Cassandra trading history for bot {} user {}: {:?}",
                bot_id, user_id, err
            );
        }
    }

    let lead_rows: Vec<(Option<String>, Option<i32>)> = match app_state
        .cassandra
        .execute_typed(
            "SELECT lead_bucket, lead_score FROM lead_user_metrics WHERE user_id = ?",
            (user_id,),
            Consistency::Quorum,
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            warn!(
                "failed to load Cassandra lead metrics for user {}: {:?}",
                user_id, err
            );
            Vec::new()
        }
    };

    for query in [
        "DELETE FROM trading_bots WHERE user_id = ?",
        "DELETE FROM copy_trading_configs WHERE user_id = ?",
        "DELETE FROM dca_strategies WHERE user_id = ?",
        "DELETE FROM sniper_configs WHERE user_id = ?",
        "DELETE FROM portfolio_holdings WHERE user_id = ?",
        "DELETE FROM portfolio_sources WHERE user_id = ?",
        "DELETE FROM portfolio_onchain_investments WHERE user_id = ?",
        "DELETE FROM lead_events_by_user WHERE user_id = ?",
        "DELETE FROM lead_user_metrics WHERE user_id = ?",
    ] {
        if let Err(err) = app_state
            .cassandra
            .execute_write(query, (user_id,), Consistency::Quorum)
            .await
        {
            warn!(
                "failed to delete Cassandra user-scoped row for user {} using query `{}`: {:?}",
                user_id, query, err
            );
        }
    }

    for (lead_bucket, lead_score) in lead_rows {
        if let (Some(bucket), Some(score)) = (lead_bucket, lead_score) {
            if let Err(err) = app_state
                .cassandra
                .execute_write(
                    "DELETE FROM lead_user_scores_by_bucket WHERE lead_bucket = ? AND lead_score = ? AND user_id = ?",
                    (bucket, score, user_id),
                    Consistency::Quorum,
                )
                .await
            {
                warn!(
                    "failed to delete Cassandra bucketed lead score for user {}: {:?}",
                    user_id, err
                );
            }
        }
    }
}

fn tier_to_label(tier: i32) -> &'static str {
    match tier {
        0 => "starter",
        1 => "basic",
        2 => "pro",
        3 => "advanced",
        4 => "vip",
        5 => "fund",
        6 => "enterprise",
        _ => "starter",
    }
}
