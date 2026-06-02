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

use axum::{extract::State, http::StatusCode, response::Json};
use tracing::warn;

use crate::api::AppState;
use crate::observability::sla::{report, SlaReport, DEFAULT_UPTIME_TARGET};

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
