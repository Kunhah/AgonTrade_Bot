use axum::{
    extract::Extension,
    http::{Request, StatusCode, HeaderMap},
    middleware::Next,
    response::Json,
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;
use chrono::Utc;
use rust_decimal::Decimal;

use scylla::statement::Consistency;
use scylla::DeserializeRow;

use crate::models::{User, LoginRequest};
use crate::security::auth::{generate_jwt_token, validate_jwt_token, extract_bearer_token};
use crate::security::crypto::verify_password_secure;
use crate::security::validation::validate_password_strength;
use crate::api::{lead_scoring, AppState};

#[derive(Debug, DeserializeRow)]
struct AuthUserRow {
    user_id: Uuid,
    username: String,
    password_hash: String,
    tier: Option<String>,
    is_active: Option<bool>,
}

/// Response shape (kept local for convenience)
#[derive(Debug, Serialize)]
pub struct LoginResponse {
    pub success: bool,
    pub user_id: Uuid,
    pub username: String,
    pub tier: i32,
    pub token: String,
}

/// Login - switched to Cassandra
pub async fn login(
    Extension(app_state): Extension<AppState>,
    JsonBody(request): JsonBody<LoginRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // Resolve username -> user_id
    let lookup_q = "SELECT user_id FROM users_by_username WHERE username = ?";
    let ids: Vec<(Uuid,)> = app_state.cassandra
        .execute_typed(lookup_q, (request.username.clone(),), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (user_id,) = ids.into_iter().next().ok_or(StatusCode::UNAUTHORIZED)?;

    // Query Cassandra for user by user_id
    let q = "SELECT user_id, username, password_hash, tier, is_active FROM users WHERE user_id = ?";
    let users: Vec<AuthUserRow> = app_state.cassandra
        .execute_typed(q, (user_id,), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let user = users.into_iter().next().ok_or(StatusCode::UNAUTHORIZED)?;

    // Verify password using your secure function
    let password_valid = verify_password_secure(&request.password, &user.password_hash)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !password_valid {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Generate JWT / tokens
    let tier = crate::security::auth::UserTier::from_str(user.tier.as_deref().unwrap_or("free"));
    let auth_token = generate_jwt_token(user.user_id, &user.username, tier)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user.user_id,
        None,
        user.tier.clone(),
        "login",
    )
    .await;

    Ok(Json(json!({
        "success": true,
        "user_id": user.user_id,
        "username": user.username,
        "tier": tier_to_i32(&tier),
        "access_token": auth_token.access_token,
        "refresh_token": auth_token.refresh_token,
        "expires_in": auth_token.expires_in,
        "token_type": auth_token.token_type
    })))
}

/// Auth middleware (uses Cassandra to validate user still exists and is active)
pub async fn auth_middleware(
    headers: HeaderMap,
    Extension(app_state): Extension<AppState>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    // Skip auth for health and login and user creation endpoints
    let path = request.uri().path();
    if path == "/health" || path == "/api/auth/login" || path == "/api/users" {
        return Ok(next.run(request).await);
    }

    let auth_header = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let token = extract_bearer_token(auth_header).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let claims = validate_jwt_token(token).map_err(|_| StatusCode::UNAUTHORIZED)?;

    // claims.sub assumed to be user_id string
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    // Verify user exists and active
    let q = "SELECT user_id, username, password_hash, tier, is_active FROM users WHERE user_id = ?";
    let users: Vec<AuthUserRow> = app_state.cassandra
        .execute_typed(q, (user_id,), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let user = users.into_iter().next()
        .ok_or(StatusCode::UNAUTHORIZED)?;

    if !user.is_active.unwrap_or(true) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Insert AuthenticatedUser into request extensions
    request.extensions_mut().insert(AuthenticatedUser {
        user_id: user.user_id,
        username: user.username.clone(),
        tier: tier_to_i32(&crate::security::auth::UserTier::from_str(user.tier.as_deref().unwrap_or("free"))),
        is_admin: tier_to_i32(&crate::security::auth::UserTier::from_str(user.tier.as_deref().unwrap_or("free"))) >= 3,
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

/// Extract user by a simple token format "user_id:hash"
pub async fn extract_user_from_token(token: &str, app_state: &AppState) -> Result<User, StatusCode> {
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() != 2 {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let user_id = Uuid::parse_str(parts[0]).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let q = "SELECT user_id, username, password_hash, tier, is_active FROM users WHERE user_id = ?";
    let rows: Vec<AuthUserRow> = app_state.cassandra
        .execute_typed(q, (user_id,), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next()
        .ok_or(StatusCode::UNAUTHORIZED)?;

    // Convert to User model
    Ok(User {
        id: row.user_id,
        username: row.username,
        password_hash: row.password_hash,
        email: None,
        tier: tier_to_i32(&crate::security::auth::UserTier::from_str(row.tier.as_deref().unwrap_or("free"))),
        is_active: row.is_active.unwrap_or(true),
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

fn tier_to_i32(tier: &crate::security::auth::UserTier) -> i32 {
    match tier {
        crate::security::auth::UserTier::Free => 0,
        crate::security::auth::UserTier::Basic => 1,
        crate::security::auth::UserTier::Pro => 2,
        crate::security::auth::UserTier::Advanced => 3,
        crate::security::auth::UserTier::VIP => 4,
        crate::security::auth::UserTier::Enterprise => 5,
    }
}
