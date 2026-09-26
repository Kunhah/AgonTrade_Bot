//! Org research workspace — the team view over the per-user research spine.
//!
//! Strategies, validation runs and datasets are stored per user (Cassandra
//! partitions / Postgres rows keyed by `user_id`). This module makes them a
//! TEAM product: any active org member can read the whole org's research —
//! every strategy, every validation run, every dataset — with per-member
//! attribution on each row. Access control is org membership (Viewer role);
//! orgs themselves are already tier-gated at creation, so this inherits the
//! Fund/Enterprise gate.
//!
//! Reads only. Writing stays per-user: a member runs their own research; the
//! org sees it. Fan-out is capped and caps are reported — truncation is never
//! silent.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::FromRow;
use uuid::Uuid;

use crate::api::backtest::err_response;
use crate::api::strategies::{list_validation_runs, strategies_for_user};
use crate::api::AppState;
use crate::security::auth::{require_org_role, OrgRole, UserInfo};

/// Bounded fan-out: members × strategies per member is the worst case for
/// one request. Truncation is reported in the response.
const MEMBER_CAP: usize = 25;
const ENTRY_CAP: usize = 500;

#[derive(Debug, Clone, FromRow)]
struct MemberIdentity {
    user_id: Uuid,
    email: Option<String>,
}

/// Active members of the org, with emails for attribution. Also serves as the
/// "is this owner a member" lookup for the per-strategy endpoints.
async fn active_members(
    app_state: &AppState,
    org_id: Uuid,
) -> Result<Vec<MemberIdentity>, Response> {
    sqlx::query_as::<_, MemberIdentity>(
        r#"
        SELECT m.user_id, u.email
        FROM org_memberships m
        LEFT JOIN users u ON u.id = m.user_id
        WHERE m.org_id = $1
          AND COALESCE(m.status, 'active') <> 'suspended'
        ORDER BY m.created_at ASC
        "#,
    )
    .bind(org_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|e| {
        tracing::error!(org = %org_id, error = ?e, "org_research: member lookup failed");
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to load the organization's member list.",
        )
    })
}

async fn require_viewer(
    app_state: &AppState,
    org_id: Uuid,
    user: &UserInfo,
) -> Result<Uuid, Response> {
    let user_id = Uuid::parse_str(&user.id)
        .map_err(|_| err_response(StatusCode::BAD_REQUEST, "Invalid authentication token."))?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    Ok(user_id)
}

// ─────────────────────────── org strategies ───────────────────────────

#[derive(Debug, Serialize)]
pub struct OrgStrategyEntry {
    pub owner_user_id: Uuid,
    pub owner_email: Option<String>,
    pub strategy: crate::api::strategies::StrategyDto,
}

/// GET /api/orgs/{org_id}/strategies — every member's strategies with owner
/// attribution, newest first.
pub async fn list_org_strategies(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Response, Response> {
    require_viewer(&app_state, org_id, &user).await?;

    let members = active_members(&app_state, org_id).await?;
    let truncated_members = members.len() > MEMBER_CAP;
    let mut entries: Vec<OrgStrategyEntry> = Vec::new();
    for member in members.iter().take(MEMBER_CAP) {
        let strategies = strategies_for_user(&app_state, member.user_id)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(org = %org_id, member = %member.user_id, error = ?e, "org strategies: member lookup failed");
                Vec::new()
            });
        for strategy in strategies {
            entries.push(OrgStrategyEntry {
                owner_user_id: member.user_id,
                owner_email: member.email.clone(),
                strategy,
            });
        }
    }
    entries.sort_by(|a, b| b.strategy.created_at.cmp(&a.strategy.created_at));
    let truncated_entries = entries.len() > ENTRY_CAP;
    entries.truncate(ENTRY_CAP);

    Ok(Json(json!({
        "entries": entries,
        "truncated": truncated_members || truncated_entries,
    }))
    .into_response())
}

// ─────────────────────────── org research log ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct OrgResearchLogQuery {
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub verdict: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OrgResearchLogEntry {
    pub owner_user_id: Uuid,
    pub owner_email: Option<String>,
    pub run_id: Uuid,
    pub strategy_id: Uuid,
    pub strategy_name: String,
    pub strategy_status: String,
    pub kind: String,
    pub verdict: String,
    pub symbol: String,
    pub timeframe: String,
    pub config_hash: String,
    pub engine_version: String,
    pub created_at: DateTime<Utc>,
}

/// GET /api/orgs/{org_id}/research-log — the org's institutional memory:
/// every validation run across every member's strategies, attributable and
/// searchable. The full report JSON stays behind the per-strategy runs
/// endpoint; this is the lean index.
pub async fn org_research_log(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(params): Query<OrgResearchLogQuery>,
) -> Result<Response, Response> {
    require_viewer(&app_state, org_id, &user).await?;

    let members = active_members(&app_state, org_id).await?;
    let truncated_members = members.len() > MEMBER_CAP;
    let mut entries: Vec<OrgResearchLogEntry> = Vec::new();
    for member in members.iter().take(MEMBER_CAP) {
        let strategies = strategies_for_user(&app_state, member.user_id)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(org = %org_id, member = %member.user_id, error = ?e, "org research log: strategies lookup failed");
                Vec::new()
            });
        for strategy in strategies {
            let runs = list_validation_runs(
                &app_state.cassandra,
                member.user_id,
                "strategy",
                strategy.id,
            )
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(org = %org_id, member = %member.user_id, strategy = %strategy.id, error = ?e, "org research log: runs lookup failed");
                Vec::new()
            });
            for run in runs {
                entries.push(OrgResearchLogEntry {
                    owner_user_id: member.user_id,
                    owner_email: member.email.clone(),
                    run_id: run.run_id,
                    strategy_id: strategy.id,
                    strategy_name: strategy.name.clone(),
                    strategy_status: strategy.status.clone(),
                    kind: run.kind,
                    verdict: run.verdict,
                    symbol: run.symbol,
                    timeframe: run.timeframe,
                    config_hash: run.config_hash,
                    engine_version: run.engine_version,
                    created_at: run.created_at,
                });
            }
        }
    }

    if let Some(kind) = params
        .kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        entries.retain(|e| e.kind.eq_ignore_ascii_case(kind));
    }
    if let Some(verdict) = params
        .verdict
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        entries.retain(|e| e.verdict.eq_ignore_ascii_case(verdict));
    }
    if let Some(q) = params.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let q = q.to_lowercase();
        entries.retain(|e| {
            e.strategy_name.to_lowercase().contains(&q)
                || e.kind.to_lowercase().contains(&q)
                || e.verdict.to_lowercase().contains(&q)
                || e.symbol.to_lowercase().contains(&q)
                || e.owner_email
                    .as_deref()
                    .map(|m| m.to_lowercase().contains(&q))
                    .unwrap_or(false)
        });
    }
    entries.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    let truncated_entries = entries.len() > ENTRY_CAP;
    entries.truncate(ENTRY_CAP);

    Ok(Json(json!({
        "entries": entries,
        "truncated": truncated_members || truncated_entries,
    }))
    .into_response())
}

// ───────────────────── member strategy runs (full reports) ─────────────────────

/// GET /api/orgs/{org_id}/members/{owner_id}/strategies/{strategy_id}/runs —
/// the full stored reports for a teammate's strategy (org Viewer). This is
/// what makes review — and the four-eyes sign-off — an informed act.
pub async fn org_member_strategy_runs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, owner_id, strategy_id)): Path<(Uuid, Uuid, Uuid)>,
) -> Result<Response, Response> {
    require_viewer(&app_state, org_id, &user).await?;

    let members = active_members(&app_state, org_id).await?;
    if !members.iter().any(|m| m.user_id == owner_id) {
        return Err(err_response(
            StatusCode::NOT_FOUND,
            "That user is not an active member of this organization.",
        ));
    }

    let runs = list_validation_runs(&app_state.cassandra, owner_id, "strategy", strategy_id)
        .await
        .map_err(|e| {
            tracing::error!(org = %org_id, owner = %owner_id, strategy = %strategy_id, error = ?e, "org member runs lookup failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to list the strategy's validation runs.",
            )
        })?;
    Ok(Json(runs).into_response())
}

// ─────────────────────────── org datasets ───────────────────────────

#[derive(Debug, Serialize, FromRow)]
pub struct OrgDatasetEntry {
    pub owner_user_id: Uuid,
    pub owner_email: Option<String>,
    pub id: Uuid,
    pub name: String,
    pub slug: String,
    pub row_count: i64,
    pub size_bytes: i64,
    pub created_at: DateTime<Utc>,
}

/// GET /api/orgs/{org_id}/datasets — every member's uploaded datasets
/// (metadata only), so the team can see what data exists and who owns it.
pub async fn list_org_datasets(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Response, Response> {
    require_viewer(&app_state, org_id, &user).await?;

    let rows: Vec<OrgDatasetEntry> = sqlx::query_as(
        r#"
        SELECT d.user_id AS owner_user_id, u.email AS owner_email,
               d.id, d.name, d.slug, d.row_count, d.size_bytes, d.created_at
        FROM user_datasets d
        INNER JOIN org_memberships m
            ON m.user_id = d.user_id
           AND m.org_id = $1
           AND COALESCE(m.status, 'active') <> 'suspended'
        LEFT JOIN users u ON u.id = d.user_id
        ORDER BY d.created_at DESC
        LIMIT 500
        "#,
    )
    .bind(org_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|e| {
        tracing::error!(org = %org_id, error = ?e, "org datasets lookup failed");
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to list the organization's datasets.",
        )
    })?;
    Ok(Json(json!({ "datasets": rows })).into_response())
}
