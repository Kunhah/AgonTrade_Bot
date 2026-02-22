use axum::{
    extract::{Extension, Path, Query},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::FromRow;
use uuid::Uuid;
use redis::AsyncCommands;

use crate::api::{lead_scoring, AppState};
use crate::models::CreateUser;
use crate::security::auth::{is_admin_tier, Claims};
use crate::security::crypto::hash_password_secure;
use crate::utils::validation::*;

#[derive(Debug, Deserialize)]
pub struct AdminListUsersQuery {
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct AdminUpdateUserRequest {
    pub tier: Option<String>,
    pub is_active: Option<bool>,
    pub email_verified: Option<bool>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct AdminUserSummary {
    pub user_id: Uuid,
    pub username: String,
    pub email: Option<String>,
    pub tier: i32,
    pub is_active: bool,
    pub email_verified: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

fn parse_tier(raw: &str) -> Option<i32> {
    match raw.trim().to_lowercase().as_str() {
        "free" => Some(0),
        "basic" => Some(1),
        "pro" => Some(2),
        "advanced" => Some(3),
        "vip" => Some(4),
        "enterprise" => Some(5),
        _ => None,
    }
}

pub async fn create_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(request): JsonBody<CreateUser>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !is_admin_tier(&claims.tier) {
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

    let username_exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE username = $1")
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

    let password_hash = hash_password_secure(&request.password)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let user_id = Uuid::new_v4();
    let tier = request.tier.unwrap_or(0).clamp(0, 5);

    sqlx::query(
        r#"
        INSERT INTO users (id, username, password_hash, email, tier, is_active, email_verified, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, TRUE, FALSE, NOW(), NOW())
        "#,
    )
    .bind(user_id)
    .bind(&request.username)
    .bind(password_hash)
    .bind(request.email.clone())
    .bind(tier)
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
            Some("free".to_string()),
            "free_tier_enrolled",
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
    Extension(_app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    Ok(Json(json!({
        "success": true,
        "user_id": user_id,
        "username": claims.username,
        "tier": format!("{:?}", claims.tier).to_lowercase(),
    })))
}

pub async fn update_current_user(
    Extension(_app_state): Extension<AppState>,
    JsonBody(_update_data): JsonBody<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(json!({
        "success": false,
        "error": "Direct user profile updates are disabled on this endpoint",
        "message": "Tier changes are only allowed via checkout confirmation or admin action"
    })))
}

pub async fn admin_list_users(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Query(query): Query<AdminListUsersQuery>,
) -> Result<Json<Vec<AdminUserSummary>>, StatusCode> {
    if !is_admin_tier(&claims.tier) {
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
            is_active,
            email_verified,
            (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at,
            (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT AS updated_at
        FROM users
        ORDER BY created_at DESC
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(users))
}

pub async fn admin_get_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<Uuid>,
) -> Result<Json<AdminUserSummary>, StatusCode> {
    if !is_admin_tier(&claims.tier) {
        return Err(StatusCode::FORBIDDEN);
    }

    let user = sqlx::query_as::<_, AdminUserSummary>(
        r#"
        SELECT
            id AS user_id,
            username,
            email,
            tier,
            is_active,
            email_verified,
            (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at,
            (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT AS updated_at
        FROM users
        WHERE id = $1
        "#,
    )
    .bind(user_id)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(user))
}

pub async fn admin_update_user(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<Uuid>,
    JsonBody(payload): JsonBody<AdminUpdateUserRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !is_admin_tier(&claims.tier) {
        return Err(StatusCode::FORBIDDEN);
    }

    let tier_update = match payload.tier.as_deref() {
        Some(raw) => Some(parse_tier(raw).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };

    let affected = sqlx::query(
        r#"
        UPDATE users
        SET tier = COALESCE($1, tier),
            is_active = COALESCE($2, is_active),
            email_verified = COALESCE($3, email_verified),
            updated_at = NOW()
        WHERE id = $4
        "#,
    )
    .bind(tier_update)
    .bind(payload.is_active)
    .bind(payload.email_verified)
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
