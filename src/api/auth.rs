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
use crate::api::AppState;

#[derive(Debug, DeserializeRow)]
struct AuthUserRow {
    id: Uuid,
    username: String,
    password_hash: String,
    tier: i32,
    is_active: bool,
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
    // Query Cassandra for user by username
    let q = "SELECT id, username, password_hash, tier, is_active FROM users WHERE username = ?";
    let users: Vec<AuthUserRow> = app_state.cassandra
        .execute_typed(q, (request.username.clone(),), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // no user found
    let user = users.into_iter().next()
        .ok_or(StatusCode::UNAUTHORIZED)?;

    // Verify password using your secure function
    let password_valid = verify_password_secure(&request.password, &user.password_hash)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !password_valid {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Generate JWT / tokens
    let tier = crate::security::auth::UserTier::from_i32(user.tier);
    let auth_token = generate_jwt_token(user.id, &user.username, tier)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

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
    let q = "SELECT id, username, password_hash, tier, is_active FROM users WHERE id = ?";
    let users: Vec<AuthUserRow> = app_state.cassandra
        .execute_typed(q, (user_id,), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let user = users.into_iter().next()
        .ok_or(StatusCode::UNAUTHORIZED)?;

    if !user.is_active {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Insert AuthenticatedUser into request extensions
    request.extensions_mut().insert(AuthenticatedUser {
        user_id: user.id,
        username: user.username.clone(),
        tier: user.tier,
        is_admin: user.tier >= 3,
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

    let q = "SELECT id, username, password_hash, tier, is_active FROM users WHERE id = ?";
    let rows: Vec<AuthUserRow> = app_state.cassandra
        .execute_typed(q, (user_id,), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next()
        .ok_or(StatusCode::UNAUTHORIZED)?;

    // Convert to User model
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
