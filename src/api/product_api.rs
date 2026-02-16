use axum::{
    extract::{Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Json, Response},
    Extension,
    Json as JsonBody,
};
use chrono::Utc;
use rand::RngCore;
use scylla::{DeserializeRow, statement::Consistency};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{future::Future, pin::Pin, sync::Arc};
use uuid::Uuid;

use crate::{
    api::AppState,
    api::lead_scoring,
    security::auth::{extract_bearer_token, validate_jwt_token, AuthService, Claims},
};

pub const PRODUCT_DEX_AGGREGATOR: &str = "dex_aggregator";
pub const PRODUCT_PORTFOLIO: &str = "portfolio_management";
pub const PRODUCT_RESEARCH: &str = "backtest_monte_carlo";
pub const DEFAULT_CREDITS_PER_CALL: i32 = 1;
pub const USD_PER_CREDIT: f64 = 0.05;

#[derive(Debug, Deserialize)]
pub struct CreateApiProductKeyRequest {
    pub key_name: String,
    pub permissions: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub struct PurchaseCreditsRequest {
    pub credits: i32,
}

#[derive(Debug, DeserializeRow)]
struct ProductKeyRow {
    user_id: Uuid,
    key_id: Uuid,
    permissions: Option<Vec<String>>,
    is_active: Option<bool>,
}

#[derive(Debug, DeserializeRow)]
struct CreditWalletRow {
    available_credits: Option<i32>,
    used_credits: Option<i32>,
}

#[derive(Debug, DeserializeRow)]
struct AppliedRow {
    #[scylla(rename = "[applied]")]
    applied: bool,
}

pub async fn list_products() -> Json<Value> {
    Json(json!({
        "currency": "USD",
        "pricing_model": {
            "type": "credit_wallet",
            "usd_per_credit": USD_PER_CREDIT,
            "shared_wallet": true,
            "note": "Credits purchased for one product can be used across all product APIs"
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
    if request.credits <= 0 {
        return Ok(Json(json!({
            "success": false,
            "error": "credits must be > 0"
        })));
    }

    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::BAD_REQUEST)?;
    ensure_wallet_exists(&app_state.auth_service, user_id).await?;

    let (available, used) = fetch_wallet(&app_state.auth_service, user_id).await?;
    let updated = available.saturating_add(request.credits);
    let now = Utc::now().timestamp_millis();

    let q = "UPDATE user_api_credit_wallet SET available_credits = ?, used_credits = ?, updated_at = ? WHERE user_id = ?";
    app_state
        .cassandra
        .execute_void(q, (updated, used, now, user_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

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
        "purchased_credits": request.credits,
        "available_credits": updated,
        "used_credits": used,
        "usd_per_credit": USD_PER_CREDIT,
        "estimated_cost_usd": (request.credits as f64) * USD_PER_CREDIT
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

    let permissions = normalize_permissions(request.permissions)?;
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::BAD_REQUEST)?;
    let key_id = Uuid::new_v4();
    let raw_key = generate_raw_api_key();
    let key_hash = hash_key(&raw_key);
    let now = Utc::now().timestamp_millis();

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO user_api_keys (user_id, key_id, key_hash, key_name, permissions, is_active, last_used_at, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                user_id,
                key_id,
                key_hash.clone(),
                name.to_string(),
                permissions.clone(),
                true,
                Option::<i64>::None,
                now,
                Option::<i64>::None,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO api_product_keys_by_hash (key_hash, user_id, key_id, key_name, permissions, is_active, created_at, last_used_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                key_hash,
                user_id,
                key_id,
                name.to_string(),
                permissions.clone(),
                true,
                now,
                Option::<i64>::None,
            ),
            Consistency::Quorum,
        )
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

pub fn create_product_access_middleware(
    product_id: &'static str,
    credits_per_call: i32,
) -> impl Clone
       + Fn(
            State<Arc<AuthService>>,
            Request,
            Next,
        )
            -> Pin<Box<dyn Future<Output = Result<Response, StatusCode>> + Send>> {
    move |State(auth_service): State<Arc<AuthService>>, mut request: Request, next: Next| {
        Box::pin(async move {
            if let Some(auth_header) = request
                .headers()
                .get("authorization")
                .and_then(|h| h.to_str().ok())
                .map(|s| s.to_string())
            {
                if let Ok(token) = extract_bearer_token(auth_header.as_str()) {
                    if let Ok(claims) = validate_jwt_token(token) {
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
                    return Ok(Json(json!({
                        "error": "Authentication required",
                        "message": "Use Authorization: Bearer <token> for full product access or x-api-key for product credits"
                    }))
                    .into_response());
                }
            };

            let key_hash = hash_key(&api_key);
            let key = match resolve_product_key(&auth_service, &key_hash).await {
                Ok(Some(row)) => row,
                Ok(None) => {
                    return Ok(Json(json!({
                        "error": "Invalid API key",
                        "message": "Unknown API key"
                    }))
                    .into_response());
                }
                Err(_) => {
                    return Ok(Json(json!({
                        "error": "Auth backend error",
                        "message": "Could not validate API key"
                    }))
                    .into_response());
                }
            };

            if !key.is_active.unwrap_or(true) {
                return Ok(Json(json!({
                    "error": "API key inactive",
                    "message": "This API key has been disabled"
                }))
                .into_response());
            }

            if !permission_allows(key.permissions.as_ref(), product_id) {
                return Ok(Json(json!({
                    "error": "Permission denied",
                    "message": format!("API key is not allowed to access product '{}'", product_id),
                    "product_id": product_id
                }))
                .into_response());
            }

            let Some(user) = auth_service.get_user(&key.user_id.to_string()).await else {
                return Ok(Json(json!({
                    "error": "User not found",
                    "message": "Owner of this API key no longer exists"
                }))
                .into_response());
            };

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
                    let (available, _) = fetch_wallet(&auth_service, key.user_id).await.unwrap_or((0, 0));
                    Ok(Json(json!({
                        "error": "Insufficient credits",
                        "message": "Not enough shared credits for this API call",
                        "required_credits": credits_per_call,
                        "available_credits": available,
                        "product_id": product_id
                    }))
                    .into_response())
                }
                Err(_) => Ok(Json(json!({
                    "error": "Billing backend error",
                    "message": "Could not charge credits for request"
                }))
                .into_response()),
            }
        })
    }
}

fn extract_api_key(request: &Request) -> Option<String> {
    if let Some(key) = request.headers().get("x-api-key").and_then(|v| v.to_str().ok()) {
        let key = key.trim();
        if !key.is_empty() {
            return Some(key.to_string());
        }
    }

    let auth = request.headers().get("authorization").and_then(|v| v.to_str().ok())?;
    let prefix = "ApiKey ";
    if let Some(rest) = auth.strip_prefix(prefix) {
        let key = rest.trim();
        if !key.is_empty() {
            return Some(key.to_string());
        }
    }
    None
}

async fn resolve_product_key(auth_service: &AuthService, key_hash: &str) -> Result<Option<ProductKeyRow>, StatusCode> {
    let rows: Vec<ProductKeyRow> = auth_service
        .cassandra
        .execute_typed(
            "SELECT user_id, key_id, permissions, is_active FROM api_product_keys_by_hash WHERE key_hash = ?",
            (key_hash.to_string(),),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(rows.into_iter().next())
}

fn permission_allows(permissions: Option<&Vec<String>>, product_id: &str) -> bool {
    let Some(perms) = permissions else {
        return false;
    };
    perms.iter().any(|p| p == "*" || p == product_id)
}

fn normalize_permissions(permissions: Option<Vec<String>>) -> Result<Vec<String>, StatusCode> {
    let allowed = [PRODUCT_DEX_AGGREGATOR, PRODUCT_PORTFOLIO, PRODUCT_RESEARCH, "*"];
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
    rng.fill_bytes(&mut bytes);
    format!("eqapi_live_{}", hex::encode(bytes))
}

fn hash_key(raw_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_key.as_bytes());
    hex::encode(hasher.finalize())
}

async fn ensure_wallet_exists(auth_service: &AuthService, user_id: Uuid) -> Result<(), StatusCode> {
    let q = "INSERT INTO user_api_credit_wallet (user_id, available_credits, used_credits, updated_at) VALUES (?, ?, ?, ?) IF NOT EXISTS";
    let now = Utc::now().timestamp_millis();
    auth_service
        .cassandra
        .execute_void(q, (user_id, 0_i32, 0_i32, now), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(())
}

async fn fetch_wallet(auth_service: &AuthService, user_id: Uuid) -> Result<(i32, i32), StatusCode> {
    let rows: Vec<CreditWalletRow> = auth_service
        .cassandra
        .execute_typed(
            "SELECT available_credits, used_credits FROM user_api_credit_wallet WHERE user_id = ?",
            (user_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let Some(row) = rows.into_iter().next() {
        Ok((
            row.available_credits.unwrap_or(0),
            row.used_credits.unwrap_or(0),
        ))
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
        return Ok(true);
    }

    ensure_wallet_exists(auth_service, user_id).await?;

    for _ in 0..3 {
        let (available, used) = fetch_wallet(auth_service, user_id).await?;
        if available < credits {
            return Ok(false);
        }

        let new_available = available - credits;
        let new_used = used.saturating_add(credits);
        let now = Utc::now().timestamp_millis();

        let result: Vec<AppliedRow> = auth_service
            .cassandra
            .execute_typed(
                "UPDATE user_api_credit_wallet SET available_credits = ?, used_credits = ?, updated_at = ? WHERE user_id = ? IF available_credits = ? AND used_credits = ?",
                (new_available, new_used, now, user_id, available, used),
                Consistency::Quorum,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let applied = result.into_iter().next().map(|r| r.applied).unwrap_or(false);
        if applied {
            let usage_date = Utc::now().date_naive().format("%Y-%m-%d").to_string();
            let _ = auth_service
                .cassandra
                .execute_void(
                    "INSERT INTO api_product_usage (user_id, usage_date, usage_id, product_id, route, credits_spent, auth_mode, api_key_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        user_id,
                        usage_date,
                        Uuid::new_v4(),
                        product_id.to_string(),
                        route.to_string(),
                        credits,
                        "api_key".to_string(),
                        api_key_id,
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::One,
                )
                .await;
            return Ok(true);
        }
    }

    Ok(false)
}
