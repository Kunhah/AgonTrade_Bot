use axum::{
    extract::{Extension, Path, Query},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;
use chrono::Utc;

use scylla::statement::Consistency;
use scylla::DeserializeRow;

use crate::models::{User, CreateUser};
use crate::security::crypto::hash_password_secure;
use crate::utils::validation::*;
use crate::api::{lead_scoring, AppState};
use crate::security::auth::{Claims, is_admin_tier};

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

#[derive(Debug, DeserializeRow, Serialize)]
pub struct AdminUserSummary {
    pub user_id: Uuid,
    pub username: Option<String>,
    pub email: Option<String>,
    pub tier: Option<String>,
    pub is_active: Option<bool>,
    pub email_verified: Option<bool>,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
}

fn normalize_tier_label(raw: &str) -> Option<&'static str> {
    match raw.trim().to_lowercase().as_str() {
        "free" => Some("Free"),
        "basic" => Some("Basic"),
        "pro" => Some("Pro"),
        "advanced" => Some("Advanced"),
        "vip" => Some("VIP"),
        "enterprise" => Some("Enterprise"),
        _ => None,
    }
}

/// Create user (migrated from Postgres/SQLx to Cassandra)
pub async fn create_user(
    Extension(app_state): Extension<AppState>,
    JsonBody(request): JsonBody<CreateUser>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // Validate input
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

    // Check if username already exists
    let check_q = "SELECT user_id FROM users_by_username WHERE username = ?";
    let rows = app_state.cassandra
        .execute_rows(check_q, (request.username.clone(),), Consistency::All)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !rows.is_empty() {
        return Ok(Json(json!({
            "success": false,
            "error": "Username already exists"
        })));
    }

    // Hash password securely (Argon2id)
    let password_hash = hash_password_secure(&request.password)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Create user
    let user_id = Uuid::new_v4();
    let tier = request.tier.unwrap_or(0);
    let tier_label = tier_to_label(tier);
    let now = Utc::now().timestamp_millis();

    let insert_q = r#"
        INSERT INTO users (user_id, username, password_hash, email, tier, is_active, email_verified, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    app_state.cassandra
        .execute_rows(
        insert_q,
        (
            user_id,
            request.username.clone(),
            password_hash,
            request.email.clone(),
            tier_label.clone(),
            true,
            false,
            now,
            now,
        ),
        Consistency::All,
    )
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let _ = app_state.cassandra
        .execute_rows(
            "INSERT INTO users_by_username (username, user_id) VALUES (?, ?) IF NOT EXISTS",
            (request.username.clone(), user_id),
            Consistency::All,
        )
        .await;
    if let Some(email) = request.email.clone() {
        let _ = app_state.cassandra
            .execute_rows(
                "INSERT INTO users_by_email (email, user_id) VALUES (?, ?) IF NOT EXISTS",
                (email, user_id),
                Consistency::All,
            )
            .await;
    }

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        request.email.clone(),
        Some(tier_label.clone()),
        "account_created",
    )
    .await;
    if tier == 0 {
        lead_scoring::track_user_event_best_effort(
            &app_state,
            user_id,
            request.email.clone(),
            Some(tier_label),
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

/// Placeholder: get current user (should be wired to AuthenticatedUser from middleware)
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

/// Placeholder: update current user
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

    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let statement = format!(
        "SELECT user_id, username, email, tier, is_active, email_verified, created_at, updated_at FROM users LIMIT {}",
        limit
    );
    let users: Vec<AdminUserSummary> = app_state
        .cassandra
        .execute_typed(&statement, (), Consistency::Quorum)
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

    let users: Vec<AdminUserSummary> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id, username, email, tier, is_active, email_verified, created_at, updated_at FROM users WHERE user_id = ?",
            (user_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let user = users.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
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

    let now = Utc::now().timestamp_millis();

    if let Some(tier_raw) = payload.tier.as_deref() {
        let tier = normalize_tier_label(tier_raw).ok_or(StatusCode::BAD_REQUEST)?;
        app_state
            .cassandra
            .execute_rows(
                "UPDATE users SET tier = ?, updated_at = ? WHERE user_id = ?",
                (tier.to_string(), now, user_id),
                Consistency::Quorum,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(is_active) = payload.is_active {
        app_state
            .cassandra
            .execute_rows(
                "UPDATE users SET is_active = ?, updated_at = ? WHERE user_id = ?",
                (is_active, now, user_id),
                Consistency::Quorum,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    if let Some(email_verified) = payload.email_verified {
        app_state
            .cassandra
            .execute_rows(
                "UPDATE users SET email_verified = ?, updated_at = ? WHERE user_id = ?",
                (email_verified, now, user_id),
                Consistency::Quorum,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    Ok(Json(json!({
        "success": true,
        "message": "User updated successfully"
    })))
}

fn tier_to_label(tier: i32) -> String {
    match tier {
        1 => "Basic",
        2 => "Pro",
        3 => "Advanced",
        4 => "VIP",
        5 => "Enterprise",
        _ => "Free",
    }
    .to_string()
}
