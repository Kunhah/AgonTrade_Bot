use axum::{
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Json, Response},
    Extension, Json as JsonBody,
};
use chrono::Utc;
use rand::RngExt;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use std::{future::Future, pin::Pin, sync::Arc};
use uuid::Uuid;

use crate::{
    api::lead_scoring,
    api::AppState,
    security::auth::{
        extract_bearer_token, validate_access_token, AuthService, Claims, InternalAdminAccess,
        UserTier,
    },
};

pub const PRODUCT_DEX_AGGREGATOR: &str = "dex_aggregator";
pub const PRODUCT_PORTFOLIO: &str = "portfolio_management";
pub const PRODUCT_RESEARCH: &str = "backtest_monte_carlo";
// The platform does not bill API usage by credit: an API key gets the same
// access as its owner's session, bounded by the owner's tier limits. The
// wallet machinery stays in place so metering can return by raising this.
pub const DEFAULT_CREDITS_PER_CALL: i32 = 0;
pub const USD_PER_CREDIT: f64 = 0.05;
/// Active keys a single account may hold. Keys cost nothing to mint, so
/// without a ceiling one account could fill the table.
const MAX_ACTIVE_KEYS_PER_USER: i64 = 20;
const PAID_PLAN_REQUIRED: &str =
    "API keys are part of the paid plans. Upgrade to create a key or to use an existing one.";

/// API-key access is a paid-plan feature. It is checked at key creation and
/// again on every call, so a key minted on a paid plan stops working after a
/// downgrade (and resumes on re-upgrade) without having to be revoked.
fn tier_allows_api_keys(tier: UserTier) -> bool {
    tier != UserTier::Free
}

#[derive(Debug, Deserialize)]
pub struct CreateApiProductKeyRequest {
    pub key_name: String,
    pub permissions: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub struct PurchaseCreditsRequest {
    pub credits: i32,
}

#[derive(Debug, FromRow)]
struct ProductKeyRow {
    user_id: Uuid,
    key_id: Uuid,
    permissions: Vec<String>,
    is_active: bool,
}

#[derive(Debug, FromRow)]
struct ProductKeyListRow {
    key_id: Uuid,
    key_name: String,
    permissions: Vec<String>,
    created_at: chrono::DateTime<Utc>,
    last_used_at: Option<chrono::DateTime<Utc>>,
}

#[derive(Debug, FromRow)]
struct CreditWalletRow {
    available_credits: i32,
    used_credits: i32,
}

pub async fn list_products() -> Json<Value> {
    Json(json!({
        "currency": "USD",
        "pricing_model": {
            "type": "included_with_paid_plan",
            "note": "API-key access is included with every paid plan at no extra cost; the account's tier limits apply to API-key calls exactly as they do in the app"
        },
        "products": [
            {
                "id": PRODUCT_DEX_AGGREGATOR,
                "name": "DEX Aggregator API",
                "credits_per_call": DEFAULT_CREDITS_PER_CALL,
                "routes": [
                    "/api/products/dex/evm/quote",
                    "/api/products/dex/solana/quote"
                ]
            },
            {
                "id": PRODUCT_PORTFOLIO,
                "name": "Portfolio Management API",
                "credits_per_call": DEFAULT_CREDITS_PER_CALL,
                "routes": [
                    "/api/products/portfolio/summary",
                    "/api/products/portfolio/sync"
                ]
            },
            {
                "id": PRODUCT_RESEARCH,
                "name": "Backtest & Monte Carlo API",
                "credits_per_call": DEFAULT_CREDITS_PER_CALL,
                "routes": [
                    "/api/products/research/backtests",
                    "/api/products/research/backtests/{id}",
                    "/api/products/research/backtests/bot/{bot_id}",
                    "/api/products/research/monte-carlo",
                    "/api/products/research/monte-carlo/{id}",
                    "/api/products/research/monte-carlo/bot/{bot_id}"
                ]
            }
        ]
    }))
}

pub async fn get_credit_wallet(
    State(app_state): State<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::BAD_REQUEST)?;
    let (available, used) = fetch_wallet(&app_state.auth_service, user_id).await?;

    Ok(Json(json!({
        "user_id": claims.sub,
        "available_credits": available,
        "used_credits": used,
        "usd_per_credit": USD_PER_CREDIT
    })))
}

pub async fn purchase_credits(
    State(app_state): State<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(request): JsonBody<PurchaseCreditsRequest>,
) -> Result<Json<Value>, StatusCode> {
    let _ = (app_state, claims);
    if request.credits <= 0 {
        return Ok(Json(json!({
            "success": false,
            "error": "credits must be > 0"
        })));
    }

    Ok(Json(json!({
        "success": false,
        "error": "Direct credit top-up is disabled",
        "message": "Credits can only be added by verified billing webhook processing."
    })))
}

pub async fn create_api_key(
    State(app_state): State<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(request): JsonBody<CreateApiProductKeyRequest>,
) -> Result<Json<Value>, StatusCode> {
    let name = request.key_name.trim();
    if name.is_empty() || name.len() > 64 {
        return Ok(Json(json!({
            "success": false,
            "error": "Invalid key_name (1..64 chars required)"
        })));
    }

    if !tier_allows_api_keys(claims.tier) {
        return Ok(Json(json!({
            "success": false,
            "error": PAID_PLAN_REQUIRED,
            "code": "paid_plan_required"
        })));
    }

    let permissions = normalize_permissions(request.permissions)?;
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::BAD_REQUEST)?;

    let (active_keys,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM user_api_keys WHERE user_id = $1 AND is_active",
    )
    .bind(user_id)
    .fetch_one(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if active_keys >= MAX_ACTIVE_KEYS_PER_USER {
        return Ok(Json(json!({
            "success": false,
            "error": format!("You already have {} active API keys. Revoke one before creating another.", MAX_ACTIVE_KEYS_PER_USER)
        })));
    }
    let key_id = Uuid::new_v4();
    let raw_key = generate_raw_api_key();
    let key_hash = hash_key(&raw_key);
    sqlx::query(
        r#"
        INSERT INTO user_api_keys (user_id, key_id, key_hash, key_name, permissions, is_active, last_used_at, created_at, expires_at)
        VALUES ($1, $2, $3, $4, $5, TRUE, NULL, NOW(), NULL)
        "#,
    )
        .bind(user_id)
        .bind(key_id)
        .bind(key_hash)
        .bind(name)
        .bind(permissions.clone())
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    ensure_wallet_exists(&app_state.auth_service, user_id).await?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", claims.tier).to_lowercase()),
        "custom_engagement",
    )
    .await;

    Ok(Json(json!({
        "success": true,
        "key_id": key_id,
        "key_name": name,
        "api_key": raw_key,
        "permissions": permissions,
        "warning": "Store this API key now. It is shown only once."
    })))
}

/// Active product keys for the signed-in user. The raw key is never stored,
/// so the listing identifies keys by name and dates only.
pub async fn list_api_keys(
    State(app_state): State<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows = sqlx::query_as::<_, ProductKeyListRow>(
        r#"
        SELECT key_id, key_name, permissions, created_at, last_used_at
        FROM user_api_keys
        WHERE user_id = $1 AND is_active
        ORDER BY created_at DESC
        "#,
    )
    .bind(user_id)
    .fetch_all(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let keys: Vec<Value> = rows
        .into_iter()
        .map(|row| {
            json!({
                "key_id": row.key_id,
                "key_name": row.key_name,
                "permissions": row.permissions,
                "created_at": row.created_at,
                "last_used_at": row.last_used_at,
            })
        })
        .collect();
    Ok(Json(json!({ "keys": keys })))
}

/// Revokes one of the signed-in user's product keys. Revocation is a soft
/// delete (`is_active = FALSE`) so usage rows keep a valid key reference.
pub async fn revoke_api_key(
    State(app_state): State<AppState>,
    Extension(claims): Extension<Claims>,
    Path(key_id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::BAD_REQUEST)?;
    let result = sqlx::query(
        "UPDATE user_api_keys SET is_active = FALSE WHERE key_id = $1 AND user_id = $2 AND is_active",
    )
    .bind(key_id)
    .bind(user_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if result.rows_affected() == 0 {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Json(json!({ "success": true, "key_id": key_id })))
}

pub fn create_product_access_middleware(
    product_id: &'static str,
    credits_per_call: i32,
) -> impl Clone
       + Fn(
    State<Arc<AuthService>>,
    Request,
    Next,
) -> Pin<Box<dyn Future<Output = Result<Response, StatusCode>> + Send>> {
    move |State(auth_service): State<Arc<AuthService>>, mut request: Request, next: Next| {
        Box::pin(async move {
            // Research handlers (backtests, Monte Carlo) extract this
            // extension, which only `jwt_auth_middleware` normally inserts;
            // without it they fail with a missing-extension 500. Product
            // routes are the external surface, so the admin override is
            // never granted here.
            request
                .extensions_mut()
                .insert(InternalAdminAccess(false));

            if let Some(auth_header) = request
                .headers()
                .get("authorization")
                .and_then(|h| h.to_str().ok())
                .map(|s| s.to_string())
            {
                if let Ok(token) = extract_bearer_token(auth_header.as_str()) {
                    if let Ok(claims) = validate_access_token(token) {
                        if let Some(user) = auth_service.get_user(&claims.sub).await {
                            request.extensions_mut().insert(claims);
                            request.extensions_mut().insert(user);
                            return Ok(next.run(request).await);
                        }
                    }
                }
            }

            let api_key = extract_api_key(&request);
            let api_key = match api_key {
                Some(k) => k,
                None => {
                    return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                        "error": "Authentication required",
                        "message": "Send an API key as x-api-key: <key> or Authorization: ApiKey <key>, or a session token as Authorization: Bearer <token>"
                    })))
                    .into_response());
                }
            };

            let key_hash = hash_key(&api_key);
            let key = match resolve_product_key(&auth_service, &key_hash).await {
                Ok(Some(row)) => row,
                Ok(None) => {
                    return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                        "error": "Invalid API key",
                        "message": "Unknown API key"
                    })))
                    .into_response());
                }
                Err(_) => {
                    return Ok((StatusCode::SERVICE_UNAVAILABLE, Json(json!({
                        "error": "Auth backend error",
                        "message": "Could not validate API key"
                    })))
                    .into_response());
                }
            };

            if !key.is_active {
                return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                    "error": "API key inactive",
                    "message": "This API key has been disabled"
                })))
                .into_response());
            }

            if !permission_allows(&key.permissions, product_id) {
                return Ok((StatusCode::FORBIDDEN, Json(json!({
                    "error": "Permission denied",
                    "message": format!("API key is not allowed to access product '{}'", product_id),
                    "product_id": product_id
                })))
                .into_response());
            }

            // Best effort: the settings page shows this so a person can spot
            // a key that is in use when it should not be.
            let _ = sqlx::query("UPDATE user_api_keys SET last_used_at = NOW() WHERE key_id = $1")
                .bind(key.key_id)
                .execute(&auth_service.pg_pool)
                .await;

            let Some(user) = auth_service.get_user(&key.user_id.to_string()).await else {
                return Ok((StatusCode::UNAUTHORIZED, Json(json!({
                    "error": "User not found",
                    "message": "Owner of this API key no longer exists"
                })))
                .into_response());
            };

            if !tier_allows_api_keys(user.tier) {
                return Ok((StatusCode::FORBIDDEN, Json(json!({
                    "error": "paid_plan_required",
                    "message": PAID_PLAN_REQUIRED
                })))
                .into_response());
            }

            let charge_result = charge_credits(
                &auth_service,
                key.user_id,
                product_id,
                request.uri().path(),
                credits_per_call,
                Some(key.key_id),
            )
            .await;

            match charge_result {
                Ok(true) => {
                    request.extensions_mut().insert(user);
                    Ok(next.run(request).await)
                }
                Ok(false) => {
                    let (available, _) = fetch_wallet(&auth_service, key.user_id)
                        .await
                        .unwrap_or((0, 0));
                    Ok((StatusCode::PAYMENT_REQUIRED, Json(json!({
                        "error": "Insufficient credits",
                        "message": "Not enough shared credits for this API call",
                        "required_credits": credits_per_call,
                        "available_credits": available,
                        "product_id": product_id
                    })))
                    .into_response())
                }
                Err(_) => Ok((StatusCode::SERVICE_UNAVAILABLE, Json(json!({
                    "error": "Billing backend error",
                    "message": "Could not charge credits for request"
                })))
                .into_response()),
            }
        })
    }
}

fn extract_api_key(request: &Request) -> Option<String> {
    if let Some(key) = request
        .headers()
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
    {
        let key = key.trim();
        if !key.is_empty() {
            return Some(key.to_string());
        }
    }

    let auth = request
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())?;
    let prefix = "ApiKey ";
    if let Some(rest) = auth.strip_prefix(prefix) {
        let key = rest.trim();
        if !key.is_empty() {
            return Some(key.to_string());
        }
    }
    None
}

async fn resolve_product_key(
    auth_service: &AuthService,
    key_hash: &str,
) -> Result<Option<ProductKeyRow>, StatusCode> {
    let row = sqlx::query_as::<_, ProductKeyRow>(
        r#"
        SELECT user_id, key_id, permissions,
               is_active AND (expires_at IS NULL OR expires_at > NOW()) AS is_active
        FROM user_api_keys
        WHERE key_hash = $1
        "#,
    )
    .bind(key_hash)
    .fetch_optional(&auth_service.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(row)
}

fn permission_allows(permissions: &[String], product_id: &str) -> bool {
    let perms = permissions;
    perms.iter().any(|p| p == "*" || p == product_id)
}

fn normalize_permissions(permissions: Option<Vec<String>>) -> Result<Vec<String>, StatusCode> {
    let allowed = [
        PRODUCT_DEX_AGGREGATOR,
        PRODUCT_PORTFOLIO,
        PRODUCT_RESEARCH,
        "*",
    ];
    let mut perms = permissions.unwrap_or_else(|| {
        vec![
            PRODUCT_DEX_AGGREGATOR.to_string(),
            PRODUCT_PORTFOLIO.to_string(),
            PRODUCT_RESEARCH.to_string(),
        ]
    });

    perms.retain(|p| !p.trim().is_empty());
    perms.sort();
    perms.dedup();

    if perms.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    for perm in &perms {
        if !allowed.contains(&perm.as_str()) {
            return Err(StatusCode::BAD_REQUEST);
        }
    }

    Ok(perms)
}

fn generate_raw_api_key() -> String {
    let mut bytes = [0_u8; 24];
    let mut rng = rand::rng();
    rng.fill(&mut bytes);
    format!("eqapi_live_{}", hex::encode(bytes))
}

fn hash_key(raw_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_key.as_bytes());
    hex::encode(hasher.finalize())
}

async fn ensure_wallet_exists(auth_service: &AuthService, user_id: Uuid) -> Result<(), StatusCode> {
    sqlx::query(
        r#"
        INSERT INTO user_api_credit_wallet (user_id, available_credits, used_credits, updated_at)
        VALUES ($1, 0, 0, NOW())
        ON CONFLICT (user_id) DO NOTHING
        "#,
    )
    .bind(user_id)
    .execute(&auth_service.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(())
}

async fn fetch_wallet(auth_service: &AuthService, user_id: Uuid) -> Result<(i32, i32), StatusCode> {
    let row = sqlx::query_as::<_, CreditWalletRow>(
        "SELECT available_credits, used_credits FROM user_api_credit_wallet WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(&auth_service.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let Some(row) = row {
        Ok((row.available_credits, row.used_credits))
    } else {
        Ok((0, 0))
    }
}

async fn charge_credits(
    auth_service: &AuthService,
    user_id: Uuid,
    product_id: &str,
    route: &str,
    credits: i32,
    api_key_id: Option<Uuid>,
) -> Result<bool, StatusCode> {
    if credits <= 0 {
        record_usage(&auth_service.pg_pool, user_id, product_id, route, 0, api_key_id).await?;
        return Ok(true);
    }

    ensure_wallet_exists(auth_service, user_id).await?;
    let mut tx = auth_service
        .pg_pool
        .begin()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let wallet = sqlx::query_as::<_, CreditWalletRow>(
        "SELECT available_credits, used_credits FROM user_api_credit_wallet WHERE user_id = $1 FOR UPDATE",
    )
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let Some(wallet) = wallet else {
        return Ok(false);
    };

    if wallet.available_credits < credits {
        return Ok(false);
    }

    let new_available = wallet.available_credits - credits;
    let new_used = wallet.used_credits.saturating_add(credits);
    sqlx::query(
        "UPDATE user_api_credit_wallet SET available_credits = $1, used_credits = $2, updated_at = NOW() WHERE user_id = $3",
    )
        .bind(new_available)
        .bind(new_used)
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    record_usage(&mut *tx, user_id, product_id, route, credits, api_key_id).await?;

    tx.commit()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(true)
}

async fn record_usage<'e, E>(
    executor: E,
    user_id: Uuid,
    product_id: &str,
    route: &str,
    credits: i32,
    api_key_id: Option<Uuid>,
) -> Result<(), StatusCode>
where
    E: sqlx::PgExecutor<'e>,
{
    sqlx::query(
        r#"
        INSERT INTO api_product_usage (usage_id, user_id, usage_date, product_id, route, credits_spent, auth_mode, api_key_id, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(user_id)
    .bind(Utc::now().date_naive())
    .bind(product_id)
    .bind(route)
    .bind(credits)
    .bind("api_key")
    .bind(api_key_id)
    .execute(executor)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(())
}

#[cfg(test)]
mod tier_gate_tests {
    use super::*;

    #[test]
    fn only_free_tier_is_refused() {
        assert!(!tier_allows_api_keys(UserTier::Free));
        for tier in [
            UserTier::Basic,
            UserTier::Pro,
            UserTier::Advanced,
            UserTier::VIP,
            UserTier::Fund,
            UserTier::Enterprise,
        ] {
            assert!(tier_allows_api_keys(tier), "{tier:?}");
        }
    }
}
