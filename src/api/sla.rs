// Live SLA / uptime endpoint.
//
// Returns the engine's uptime computed from minute-bucketed heartbeats
// over the standard windows (1h, 24h, 7d, 30d, 90d), plus a coarse
// `current_status` derived from the freshness of the most recent
// heartbeat.
//
// Required auth: any authenticated user. We don't gate by org because
// the data is system-wide and every customer can verify the platform
// SLA they're paying against. Lighter than gating per org also keeps
// the endpoint suitable for embedding in customer status pages via a
// service token.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use tracing::warn;
use uuid::Uuid;

use crate::api::AppState;
use crate::observability::sla::{report, SlaReport, DEFAULT_UPTIME_TARGET};
use crate::security::auth::{OrgRole, UserInfo, require_org_role};

fn configured_target() -> f64 {
    std::env::var("SLA_UPTIME_TARGET")
        .ok()
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|v| (0.0..=1.0).contains(v))
        .unwrap_or(DEFAULT_UPTIME_TARGET)
}

pub async fn get_sla(
    State(app_state): State<AppState>,
) -> Result<Json<SlaReport>, StatusCode> {
    let target = configured_target();
    let report = report(&app_state.pg_pool, target).await.map_err(|err| {
        warn!(error = ?err, "get_sla: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(report))
}

// ─────────────────────────── per-org SLA report ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct OrgSlaQuery {
    /// Report window in days (default 30, max 90).
    pub days: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct OrgOrderStats {
    pub total_orders: i64,
    pub total_events: i64,
    /// Order-event status → count over the window (e.g. submitted, filled,
    /// failed, canceled — whatever the engine actually recorded).
    pub status_counts: Vec<(String, i64)>,
    /// Seconds from an order's first recorded event to its last — how long
    /// the engine took to bring the order to rest. Only orders with ≥2
    /// events count.
    pub median_resolution_secs: Option<f64>,
    pub p95_resolution_secs: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct OrgDailyActivity {
    pub day: String,
    pub orders: i64,
}

#[derive(Debug, Serialize)]
pub struct OrgSlaReport {
    pub org_id: Uuid,
    pub window_days: i64,
    /// Shared engine uptime — the platform SLA every tenant runs on.
    pub engine: SlaReport,
    /// This org's own order activity and latency over the window.
    pub orders: OrgOrderStats,
    pub daily: Vec<OrgDailyActivity>,
    pub generated_at: DateTime<Utc>,
}

#[derive(Debug, FromRow)]
struct OrderSpanRow {
    first_at: DateTime<Utc>,
    last_at: DateTime<Utc>,
    events: i64,
}

/// GET /api/orgs/{org_id}/sla?days=30 — the org-scoped SLA report: shared
/// engine uptime plus THIS org's order counts, per-status breakdown and
/// order-resolution latency percentiles, computed from the org's own order
/// lifecycle events. This is the monthly report an Enterprise contract
/// references; the system-wide `/api/sla` stays for status pages.
pub async fn get_org_sla(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(params): Query<OrgSlaQuery>,
) -> Result<Json<OrgSlaReport>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let days = params.days.unwrap_or(30).clamp(1, 90);
    let engine = report(&app_state.pg_pool, configured_target())
        .await
        .map_err(|err| {
            warn!(error = ?err, "get_org_sla: engine report failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let status_counts: Vec<(String, i64)> = sqlx::query_as(
        r#"
        SELECT status, COUNT(*) FROM org_order_lifecycle_events
        WHERE org_id = $1 AND created_at > NOW() - ($2 || ' days')::interval
        GROUP BY status ORDER BY COUNT(*) DESC
        "#,
    )
    .bind(org_id)
    .bind(days.to_string())
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let total_events: i64 = status_counts.iter().map(|(_, c)| c).sum();

    // One row per order: first/last event time. Bounded — an org doing more
    // than 20k orders in the window still gets exact counts (below) but the
    // latency percentiles come from the most recent 20k orders.
    let spans: Vec<OrderSpanRow> = sqlx::query_as(
        r#"
        SELECT MIN(created_at) AS first_at, MAX(created_at) AS last_at, COUNT(*) AS events
        FROM org_order_lifecycle_events
        WHERE org_id = $1 AND created_at > NOW() - ($2 || ' days')::interval
        GROUP BY order_id
        ORDER BY MAX(created_at) DESC
        LIMIT 20000
        "#,
    )
    .bind(org_id)
    .bind(days.to_string())
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let total_orders: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(DISTINCT order_id) FROM org_order_lifecycle_events
        WHERE org_id = $1 AND created_at > NOW() - ($2 || ' days')::interval
        "#,
    )
    .bind(org_id)
    .bind(days.to_string())
    .fetch_one(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut resolutions: Vec<f64> = spans
        .iter()
        .filter(|s| s.events >= 2)
        .map(|s| (s.last_at - s.first_at).num_milliseconds() as f64 / 1000.0)
        .collect();
    resolutions.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let percentile = |sorted: &[f64], p: f64| -> Option<f64> {
        if sorted.is_empty() {
            return None;
        }
        let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
        sorted.get(idx).copied()
    };
    let median_resolution_secs = percentile(&resolutions, 0.5);
    let p95_resolution_secs = percentile(&resolutions, 0.95);

    let daily: Vec<OrgDailyActivity> = sqlx::query_as::<_, (DateTime<Utc>, i64)>(
        r#"
        SELECT date_trunc('day', created_at) AS day, COUNT(DISTINCT order_id)
        FROM org_order_lifecycle_events
        WHERE org_id = $1 AND created_at > NOW() - ($2 || ' days')::interval
        GROUP BY 1 ORDER BY 1 DESC
        "#,
    )
    .bind(org_id)
    .bind(days.to_string())
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .into_iter()
    .map(|(day, orders)| OrgDailyActivity {
        day: day.format("%Y-%m-%d").to_string(),
        orders,
    })
    .collect();

    Ok(Json(OrgSlaReport {
        org_id,
        window_days: days,
        engine,
        orders: OrgOrderStats {
            total_orders,
            total_events,
            status_counts,
            median_resolution_secs,
            p95_resolution_secs,
        },
        daily,
        generated_at: Utc::now(),
    }))
}
