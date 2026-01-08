use axum::{
    extract::{Extension, Path},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde_json::json;
use uuid::Uuid;
use chrono::Utc;

use scylla::statement::Consistency;

use crate::models::{User, CreateUser};
use crate::security::crypto::hash_password_secure;
use crate::utils::validation::*;
use crate::api::AppState;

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
            tier_to_label(tier),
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
) -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(json!({
        "success": true,
        "message": "User endpoint - implement token-based authentication"
    })))
}

/// Placeholder: update current user
pub async fn update_current_user(
    Extension(_app_state): Extension<AppState>,
    JsonBody(_update_data): JsonBody<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(json!({
        "success": true,
        "message": "User update endpoint - to be implemented"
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
