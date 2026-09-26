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
use crate::security::auth::{require_org_enterprise_tier, require_org_role, OrgRole, UserInfo};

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
        // The org-wide compliance audit view is an Enterprise plan feature.
        // The personal branch below (a user's own audit_events) stays open on
        // every tier — users can always see actions taken on their account.
        require_org_enterprise_tier(&app_state.pg_pool, org_id)
            .await
            .map_err(|_| StatusCode::PAYMENT_REQUIRED)?;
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

#[derive(Debug, Deserialize)]
pub struct ExportQuery {
    /// "csv" (default) | "json"
    #[serde(default)]
    pub format: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, FromRow)]
struct ExportRow {
    chain_seq: i64,
    event_id: Uuid,
    actor_id: Option<Uuid>,
    action: String,
    resource: String,
    metadata: serde_json::Value,
    created_at: DateTime<Utc>,
    prev_hash: Option<String>,
    row_hash: Option<String>,
}

fn csv_escape(field: &str) -> String {
    // Spreadsheet formula-injection defence: a cell beginning with = + - @ (or a
    // leading tab/CR that some parsers strip) is interpreted as a formula by
    // Excel/Sheets when the exported CSV is opened. Prefix a single quote so the
    // cell is treated as text. Applied before quoting so the guard survives.
    let needs_formula_guard = field
        .chars()
        .next()
        .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@' | '\t' | '\r'));
    let guarded;
    let field = if needs_formula_guard {
        guarded = format!("'{field}");
        guarded.as_str()
    } else {
        field
    };
    if field.contains(',') || field.contains('"') || field.contains('\n') {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

#[cfg(test)]
mod csv_escape_tests {
    use super::csv_escape;

    #[test]
    fn neutralizes_formula_prefixes() {
        // Formula-trigger leading chars get a leading-quote guard.
        assert_eq!(csv_escape("=cmd()"), "'=cmd()");
        assert_eq!(csv_escape("@SUM(A1)"), "'@SUM(A1)");
        assert_eq!(csv_escape("+1"), "'+1");
        // A guarded value that also needs quoting keeps the guard inside quotes.
        assert_eq!(csv_escape("=1,2"), "\"'=1,2\"");
        // Ordinary values are untouched.
        assert_eq!(csv_escape("login"), "login");
        assert_eq!(csv_escape("resource:strategy"), "resource:strategy");
    }
}

/// GET /api/orgs/{org_id}/audit/export?format=csv|json&limit= — the org's
/// audit trail as a downloadable artifact for SIEM ingestion / retention.
/// Includes the hash-chain columns so an exported snapshot stays verifiable
/// offline. Enterprise feature, same gate as the org audit view.
pub async fn export_org_audit(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(params): Query<ExportQuery>,
) -> Result<axum::response::Response, StatusCode> {
    use axum::response::IntoResponse;
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    require_org_enterprise_tier(&app_state.pg_pool, org_id)
        .await
        .map_err(|_| StatusCode::PAYMENT_REQUIRED)?;

    let limit = params.limit.unwrap_or(10_000).clamp(1, 50_000);
    let rows: Vec<ExportRow> = sqlx::query_as(
        r#"
        SELECT chain_seq, event_id, actor_id, action, resource, metadata, created_at, prev_hash, row_hash
        FROM org_audit_events
        WHERE org_id = $1
        ORDER BY chain_seq DESC
        LIMIT $2
        "#,
    )
    .bind(org_id)
    .bind(limit)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let format = params
        .format
        .as_deref()
        .unwrap_or("csv")
        .to_ascii_lowercase();
    if format == "json" {
        let payload: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "chain_seq": r.chain_seq,
                    "event_id": r.event_id,
                    "actor_id": r.actor_id,
                    "action": r.action,
                    "resource": r.resource,
                    "metadata": r.metadata,
                    "created_at": r.created_at,
                    "prev_hash": r.prev_hash,
                    "row_hash": r.row_hash,
                })
            })
            .collect();
        return Ok((
            [
                (
                    axum::http::header::CONTENT_TYPE,
                    "application/json".to_string(),
                ),
                (
                    axum::http::header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"audit-{org_id}.json\""),
                ),
            ],
            Json(payload),
        )
            .into_response());
    }

    let mut csv = String::from(
        "chain_seq,event_id,created_at,actor_id,action,resource,metadata,prev_hash,row_hash\n",
    );
    for r in &rows {
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{},{}\n",
            r.chain_seq,
            r.event_id,
            r.created_at.to_rfc3339(),
            r.actor_id.map(|a| a.to_string()).unwrap_or_default(),
            csv_escape(&r.action),
            csv_escape(&r.resource),
            csv_escape(&r.metadata.to_string()),
            r.prev_hash.as_deref().unwrap_or(""),
            r.row_hash.as_deref().unwrap_or(""),
        ));
    }
    Ok((
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/csv; charset=utf-8".to_string(),
            ),
            (
                axum::http::header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"audit-{org_id}.csv\""),
            ),
        ],
        csv,
    )
        .into_response())
}

/// GET /api/orgs/{org_id}/audit/verify-chain — recompute the org's whole
/// tamper-evidence chain and report the first break. Provable, not claimed.
pub async fn verify_org_audit_chain(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<crate::observability::org_audit::ChainVerification>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    require_org_enterprise_tier(&app_state.pg_pool, org_id)
        .await
        .map_err(|_| StatusCode::PAYMENT_REQUIRED)?;
    let verification = crate::observability::org_audit::verify_chain(&app_state.pg_pool, org_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(verification))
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
