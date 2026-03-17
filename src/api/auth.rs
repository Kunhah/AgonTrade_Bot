use axum::{
    Json as JsonBody,
    extract::Extension,
    http::{HeaderMap, Request, StatusCode},
    middleware::Next,
    response::Json,
};
use chrono::Utc;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;
use uuid::Uuid;

use crate::api::{AppState, lead_scoring};
use crate::models::{LoginRequest, User};
use crate::security::auth::{
    extract_bearer_token, generate_jwt_token, validate_access_token, validate_refresh_token,
};
use crate::security::crypto::verify_password_secure;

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
    match tier {
        1 => "basic",
        2 => "pro",
        3 => "advanced",
        4 => "vip",
        5 => "enterprise",
        _ => "free",
    }
}
