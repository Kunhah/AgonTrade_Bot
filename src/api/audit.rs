use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::Json,
};
use serde::Deserialize;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{UserInfo, OrgRole, require_org_role};

#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    pub limit: Option<i64>,
    pub org_id: Option<Uuid>,
}

#[derive(Debug, DeserializeRow)]
struct AuditRow {
    event_id: Uuid,
    actor_id: Option<Uuid>,
    action: String,
    resource: String,
    metadata: String,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, DeserializeRow)]
struct OrderEventRow {
    event_id: Uuid,
    status: String,
    reason: Option<String>,
    metadata: String,
    created_at: chrono::DateTime<chrono::Utc>,
}

pub async fn list_audit_events(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(params): Query<AuditQuery>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let limit = params.limit.unwrap_or(200).min(2000);
    let rows: Vec<AuditRow> = if let Some(org_id) = params.org_id {
        require_org_role(&app_state.cassandra, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        let query = r#"
            SELECT event_id, actor_id, action, resource, metadata, created_at
            FROM org_audit_events WHERE org_id = ? LIMIT ?
        "#;
        app_state
            .cassandra
            .execute_typed(query, (org_id, limit), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    } else {
        let query = r#"
            SELECT event_id, actor_id, action, resource, metadata, created_at
            FROM audit_events WHERE user_id = ? LIMIT ?
        "#;
        app_state
            .cassandra
            .execute_typed(query, (user_id, limit), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    let payload = rows
        .into_iter()
        .map(|row| {
            let metadata = serde_json::from_str(&row.metadata).unwrap_or_else(|_| serde_json::json!({}));
            serde_json::json!({
                "event_id": row.event_id,
                "actor_id": row.actor_id,
                "action": row.action,
                "resource": row.resource,
                "metadata": metadata,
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
        require_org_role(&app_state.cassandra, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        let query = r#"
            SELECT event_id, status, reason, metadata, created_at
            FROM org_order_lifecycle_events WHERE org_id = ? AND order_id = ?
        "#;
        app_state
            .cassandra
            .execute_typed(query, (org_id, order_id.as_str()), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    } else {
        let query = r#"
            SELECT event_id, status, reason, metadata, created_at
            FROM order_lifecycle_events WHERE user_id = ? AND order_id = ?
        "#;
        app_state
            .cassandra
            .execute_typed(query, (user_id, order_id.as_str()), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    };

    let payload = rows
        .into_iter()
        .map(|row| {
            let metadata = serde_json::from_str(&row.metadata).unwrap_or_else(|_| serde_json::json!({}));
            serde_json::json!({
                "event_id": row.event_id,
                "status": row.status,
                "reason": row.reason,
                "metadata": metadata,
                "created_at": row.created_at,
            })
        })
        .collect();

    Ok(Json(payload))
}
