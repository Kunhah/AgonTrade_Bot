use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::Json,
};
use chrono::{DateTime, Utc};
use scylla::statement::Consistency;
use serde::Deserialize;
use sqlx::FromRow;
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{OrgRole, UserInfo, require_org_role};

#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    pub limit: Option<i64>,
    pub org_id: Option<Uuid>,
}

#[derive(Debug, FromRow)]
struct AuditRow {
    event_id: Uuid,
    actor_id: Option<Uuid>,
    action: String,
    resource: String,
    metadata: serde_json::Value,
    created_at: DateTime<Utc>,
}

#[derive(Debug, FromRow)]
struct OrderEventRow {
    event_id: Uuid,
    status: String,
    reason: Option<String>,
    metadata: serde_json::Value,
    created_at: DateTime<Utc>,
}

pub async fn list_audit_events(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(params): Query<AuditQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let limit = params.limit.unwrap_or(200).min(2000);
    let rows: Vec<AuditRow> = if let Some(org_id) = params.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        sqlx::query_as::<_, AuditRow>(
            r#"
            SELECT event_id, actor_id, action, resource, metadata, created_at
            FROM org_audit_events
            WHERE org_id = $1
            ORDER BY created_at DESC
            LIMIT $2
            "#,
        )
        .bind(org_id)
        .bind(limit)
        .fetch_all(app_state.pg_reader())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    } else {
        sqlx::query_as::<_, AuditRow>(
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
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    let payload = rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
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

pub async fn get_order_lifecycle(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(order_id): Path<String>,
    Query(params): Query<AuditQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows: Vec<OrderEventRow> = if let Some(org_id) = params.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        sqlx::query_as::<_, OrderEventRow>(
            r#"
            SELECT event_id, status, reason, metadata, created_at
            FROM org_order_lifecycle_events
            WHERE org_id = $1 AND order_id = $2
            ORDER BY created_at DESC
            "#,
        )
        .bind(org_id)
        .bind(order_id.as_str())
        .fetch_all(app_state.pg_reader())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    } else {
        sqlx::query_as::<_, OrderEventRow>(
            r#"
            SELECT event_id, status, reason, metadata, created_at
            FROM order_lifecycle_events
            WHERE user_id = $1 AND order_id = $2
            ORDER BY created_at DESC
            "#,
        )
        .bind(user_id)
        .bind(order_id.as_str())
        .fetch_all(app_state.pg_reader())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    let payload = rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "event_id": row.event_id,
                "status": row.status,
                "reason": row.reason,
                "metadata": row.metadata,
                "created_at": row.created_at,
            })
        })
        .collect();

    Ok(Json(payload))
}

#[derive(Debug, FromRow)]
struct BotOrderRow {
    event_id: Uuid,
    order_id: String,
    status: String,
    reason: Option<String>,
    metadata: serde_json::Value,
    created_at: DateTime<Utc>,
}

/// Trade history for a single bot — every lifecycle event whose metadata
/// references this bot, newest first. Includes successful fills AND failures
/// (the failure rows carry the venue's actual rejection reason in `reason`,
/// e.g. PRICE_FILTER, LOT_SIZE, insufficient balance), so the dashboard can
/// show *why* something didn't fill instead of a bare "canceled".
pub async fn list_bot_orders(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(bot_id): Path<Uuid>,
    Query(params): Query<AuditQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let limit = params.limit.unwrap_or(500).min(5000);

    // Bot ownership / org-membership check before we read anything.
    let owner_q = "SELECT user_id, org_id FROM trading_bots WHERE id = ?";
    let owner_rows: Vec<(Uuid, Option<Uuid>)> = app_state
        .cassandra
        .execute_typed(owner_q, (bot_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let (owner, bot_org) = owner_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let rows: Vec<BotOrderRow> = if let Some(org_id) = params.org_id {
        if bot_org != Some(org_id) {
            return Err(StatusCode::FORBIDDEN);
        }
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        sqlx::query_as::<_, BotOrderRow>(
            r#"
            SELECT event_id, order_id, status, reason, metadata, created_at
            FROM org_order_lifecycle_events
            WHERE org_id = $1 AND metadata->>'bot_id' = $2
            ORDER BY created_at DESC
            LIMIT $3
            "#,
        )
        .bind(org_id)
        .bind(bot_id.to_string())
        .bind(limit)
        .fetch_all(app_state.pg_reader())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    } else {
        if owner != user_id {
            return Err(StatusCode::FORBIDDEN);
        }
        sqlx::query_as::<_, BotOrderRow>(
            r#"
            SELECT event_id, order_id, status, reason, metadata, created_at
            FROM order_lifecycle_events
            WHERE user_id = $1 AND metadata->>'bot_id' = $2
            ORDER BY created_at DESC
            LIMIT $3
            "#,
        )
        .bind(user_id)
        .bind(bot_id.to_string())
        .bind(limit)
        .fetch_all(app_state.pg_reader())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    let payload = rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "event_id": row.event_id,
                "order_id": row.order_id,
                "status": row.status,
                "reason": row.reason,
                "metadata": row.metadata,
                "created_at": row.created_at,
            })
        })
        .collect();

    Ok(Json(payload))
}
