use axum::{
    body::{to_bytes, Body},
    extract::{Extension, Request, State},
    http::{HeaderMap, Request as HttpRequest, StatusCode},
    middleware::Next,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::Utc;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;
use uuid::Uuid;

use crate::api::{lead_scoring, AppState};
use crate::models::{LoginRequest, User};
use crate::security::auth::AuthService;
use crate::security::auth::{
    extract_bearer_token, generate_jwt_token, validate_access_token, validate_refresh_token,
};
use crate::security::crypto::verify_password_secure;

const LOGIN_ATTEMPT_WINDOW_SECONDS: u64 = 300;
const LOGIN_ATTEMPT_MAX_BODY_BYTES: usize = 16 * 1024;

#[derive(Debug, FromRow)]
struct AuthUserRow {
    id: Uuid,
    username: String,
    password_hash: String,
    tier: i32,
    is_active: bool,
}

#[derive(Debug, Serialize)]
pub struct LoginResponse {
    pub success: bool,
    pub user_id: Uuid,
    pub username: String,
    pub tier: i32,
    pub token: String,
}

pub async fn login_rate_limit_middleware(
    State(auth_service): State<Arc<AuthService>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    let body_bytes = to_bytes(body, LOGIN_ATTEMPT_MAX_BODY_BYTES)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let login_request = serde_json::from_slice::<LoginRequest>(&body_bytes).ok();
    let fingerprint = login_attempt_fingerprint(&parts.headers, login_request.as_ref());
    let limit = login_attempt_limit();

    let (allowed, _) = auth_service
        .rate_limit_cache
        .check_and_increment(
            &fingerprint,
            "login_attempt",
            limit,
            LOGIN_ATTEMPT_WINDOW_SECONDS,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !allowed {
        return Ok((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({
                "error": "Rate limit exceeded",
                "message": "Too many login attempts. Please wait before trying again."
            })),
        )
            .into_response());
    }

    let request = HttpRequest::from_parts(parts, Body::from(body_bytes));
    Ok(next.run(request).await)
}

pub async fn login(
    headers: HeaderMap,
    Extension(app_state): Extension<AppState>,
    JsonBody(request): JsonBody<LoginRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user = sqlx::query_as::<_, AuthUserRow>(
        "SELECT id, username, password_hash, tier, is_active FROM users WHERE username = $1",
    )
    .bind(&request.username)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::UNAUTHORIZED)?;

    if !user.is_active {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let password_valid = verify_password_secure(&request.password, &user.password_hash)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if !password_valid {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let tier = crate::security::auth::UserTier::from_i32(user.tier);
    let auth_token = generate_jwt_token(user.id, &user.username, tier)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    persist_refresh_token(&app_state, user.id, &auth_token.refresh_token, &headers).await?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user.id,
        None,
        Some(tier_to_label(user.tier).to_string()),
        "login",
    )
    .await;

    Ok(Json(json!({
        "success": true,
        "user_id": user.id,
        "username": user.username,
        "tier": user.tier,
        "access_token": auth_token.access_token,
        "refresh_token": auth_token.refresh_token,
        "expires_in": auth_token.expires_in,
        "token_type": auth_token.token_type
    })))
}

pub(crate) async fn persist_refresh_token(
    app_state: &AppState,
    user_id: Uuid,
    refresh_token: &str,
    headers: &HeaderMap,
) -> Result<(), StatusCode> {
    let claims =
        validate_refresh_token(refresh_token).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let claim_user_id =
        Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if claim_user_id != user_id {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    let token_id = Uuid::parse_str(&claims.jti).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let expires_at =
        chrono::DateTime::from_timestamp(claims.exp, 0).ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    let device_info = headers
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let ip_address = headers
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
    let token_hash = hash_token(refresh_token);

    sqlx::query(
        r#"
        INSERT INTO auth_tokens (
            token_id, user_id, token_hash, device_info, ip_address, is_revoked, created_at, expires_at, last_used_at
        ) VALUES ($1, $2, $3, $4, $5, FALSE, NOW(), $6, NOW())
        ON CONFLICT (token_id) DO UPDATE
        SET token_hash = EXCLUDED.token_hash,
            device_info = EXCLUDED.device_info,
            ip_address = EXCLUDED.ip_address,
            is_revoked = FALSE,
            expires_at = EXCLUDED.expires_at,
            last_used_at = NOW()
        "#,
    )
    .bind(token_id)
    .bind(user_id)
    .bind(&token_hash)
    .bind(device_info)
    .bind(ip_address)
    .bind(expires_at)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let ttl_seconds = if claims.exp as u64 > now_secs {
        claims.exp as u64 - now_secs
    } else {
        60
    };

    if let Err(err) = app_state
        .auth_service
        .session_cache
        .create_session(&user_id, &token_id.to_string(), &token_hash, ttl_seconds)
        .await
    {
        warn!("Failed to cache refresh token session in Valkey: {}", err);
    }

    Ok(())
}

fn hash_token(raw: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    hex::encode(hasher.finalize())
}

fn login_attempt_fingerprint(headers: &HeaderMap, request: Option<&LoginRequest>) -> Uuid {
    let username = request
        .map(|payload| payload.username.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    let ip = login_request_ip(headers).unwrap_or_else(|| "unknown".to_string());
    let mut hasher = Sha256::new();
    hasher.update(format!("login:{username}:{ip}").as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

fn login_request_ip(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.split(',').next())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| {
            headers
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        })
}

fn login_attempt_limit() -> u64 {
    std::env::var("LOGIN_ATTEMPT_LIMIT")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(10)
}

pub async fn auth_middleware(
    headers: HeaderMap,
    Extension(app_state): Extension<AppState>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    let path = request.uri().path();
    if path == "/health" || path == "/api/auth/login" || path == "/api/users" {
        return Ok(next.run(request).await);
    }

    let auth_header = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let token = extract_bearer_token(auth_header).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let claims = validate_access_token(token).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let user = sqlx::query_as::<_, AuthUserRow>(
        "SELECT id, username, password_hash, tier, is_active FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::UNAUTHORIZED)?;

    if !user.is_active {
        return Err(StatusCode::UNAUTHORIZED);
    }

    request.extensions_mut().insert(AuthenticatedUser {
        user_id: user.id,
        username: user.username,
        tier: user.tier,
        is_admin: false,
    });

    Ok(next.run(request).await)
}

#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: Uuid,
    pub username: String,
    pub tier: i32,
    pub is_admin: bool,
}

pub async fn extract_user_from_token(
    token: &str,
    app_state: &AppState,
) -> Result<User, StatusCode> {
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() != 2 {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let user_id = Uuid::parse_str(parts[0]).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let row = sqlx::query_as::<_, AuthUserRow>(
        "SELECT id, username, password_hash, tier, is_active FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::UNAUTHORIZED)?;

    Ok(User {
        id: row.id,
        username: row.username,
        password_hash: row.password_hash,
        email: None,
        tier: row.tier,
        is_active: row.is_active,
        max_active_bots: 0,
        max_active_bots_full: 0,
        amount_tradeable: Decimal::ZERO,
        amount_traded: Decimal::ZERO,
        max_online_backtests: 0,
        amount_online_backtests: 0,
        reset_timestamp: Utc::now() + chrono::Duration::days(30),
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    })
}

fn tier_to_label(tier: i32) -> &'static str {
    // Canonical tier-int scheme (see security::auth::UserTier::from_i32):
    // Fund=5, Enterprise=6. Enterprise is the top tier.
    match tier {
        1 => "basic",
        2 => "pro",
        3 => "advanced",
        4 => "vip",
        5 => "fund",
        6 => "enterprise",
        _ => "free",
    }
}
