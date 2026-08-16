//! Org governance — "compliance as code".
//!
//! Deployment-time policy that complements the order-time `org_risk_limits`
//! machinery:
//!
//!   * **Four-eyes go-live**: with `require_live_approval` on, a strategy's
//!     Paper→Live transition needs a sign-off from a *different* org admin,
//!     bound to the strategy's exact config hash (the same anti-drift rule
//!     walk-forward evidence follows) and consumed by the transition that
//!     uses it.
//!   * **Minimum paper duration**: a strategy must have paper-traded for at
//!     least `min_paper_days` before it may go live.
//!   * **Live-bot creation gates**: `allowed_live_exchanges` and
//!     `max_live_leverage` are checked whenever a bot is created (or flipped)
//!     to trade real funds.
//!
//! A user may belong to several orgs; every active membership's policy
//! applies (the strictest wins). Policy WRITES are an Enterprise feature —
//! same effective-tier rule as SAML/branding; reads are open to members so
//! everyone can see the rules they are subject to.

use axum::{
    Json as JsonBody,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::api::AppState;
use crate::api::backtest::err_response;
use crate::api::strategies::load_strategy_for_run;
use crate::security::auth::{
    OrgRole, UserInfo, require_org_enterprise_tier, require_org_role,
};

// ─────────────────────────── policy model ───────────────────────────

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct OrgPolicy {
    pub org_id: Uuid,
    pub require_live_approval: bool,
    pub min_paper_days: Option<i32>,
    /// Broker slugs live bots may be created on. NULL/absent = all allowed.
    pub allowed_live_exchanges: Option<Vec<String>>,
    pub max_live_leverage: Option<i32>,
    /// CIDRs members may call the API from. NULL/empty = anywhere. Enforced
    /// in the auth middleware (security::ip_allowlist).
    pub allowed_ip_cidrs: Option<Vec<String>>,
    pub updated_by: Option<Uuid>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// All policies that apply to a user: one per org they are an active member
/// of. Every returned policy must be satisfied (strictest-wins semantics are
/// applied by each enforcement site).
pub async fn policies_for_user(pg: &PgPool, user_id: Uuid) -> sqlx::Result<Vec<OrgPolicy>> {
    sqlx::query_as::<_, OrgPolicy>(
        r#"
        SELECT p.org_id, p.require_live_approval, p.min_paper_days,
               p.allowed_live_exchanges, p.max_live_leverage, p.allowed_ip_cidrs,
               p.updated_by, p.updated_at
        FROM org_policies p
        INNER JOIN org_memberships m ON m.org_id = p.org_id
        WHERE m.user_id = $1
          AND COALESCE(m.status, 'active') <> 'suspended'
        "#,
    )
    .bind(user_id)
    .fetch_all(pg)
    .await
}

/// A policy breach a call site should surface to the user. Kept as data (not
/// a `Response`) because the two enforcement sites use different response
/// shapes (403 JSON vs `{"success": false}` envelopes).
#[derive(Debug, Serialize)]
pub struct PolicyViolation {
    pub code: &'static str,
    pub org_id: Uuid,
    pub message: String,
}

/// Gate applied when a bot is created (or updated) to trade real funds.
/// Paper bots are never restricted — governance controls live money only.
/// Returns the first violation found, or `None` when every applicable org
/// policy is satisfied. Fails CLOSED on lookup errors: a live-money gate that
/// can't read its policy must refuse, not wave through.
pub async fn live_bot_policy_violation(
    pg: &PgPool,
    user_id: Uuid,
    broker: &str,
    leverage: Option<i32>,
) -> Result<Option<PolicyViolation>, sqlx::Error> {
    let policies = policies_for_user(pg, user_id).await?;
    for policy in &policies {
        if let Some(allowed) = policy
            .allowed_live_exchanges
            .as_ref()
            .filter(|list| !list.is_empty())
        {
            if !allowed.iter().any(|a| a.eq_ignore_ascii_case(broker)) {
                return Ok(Some(PolicyViolation {
                    code: "org_policy_exchange_not_allowed",
                    org_id: policy.org_id,
                    message: format!(
                        "Your organization's trading policy does not allow live bots on '{}'. Allowed exchanges: {}.",
                        broker,
                        allowed.join(", ")
                    ),
                }));
            }
        }
        if let (Some(max), Some(requested)) = (policy.max_live_leverage, leverage) {
            if requested > max {
                return Ok(Some(PolicyViolation {
                    code: "org_policy_leverage_exceeded",
                    org_id: policy.org_id,
                    message: format!(
                        "Your organization's trading policy caps live leverage at {}x; this bot requests {}x.",
                        max, requested
                    ),
                }));
            }
        }
    }
    Ok(None)
}

// ─────────────────────────── audit attribution ───────────────────────────

/// Write an audit event to every org the actor is an active member of, so
/// team research/deployment activity is attributable per member in the org's
/// compliance log. Best-effort: research must never fail on audit plumbing.
pub async fn record_org_events_best_effort(
    pg: &PgPool,
    actor_id: Uuid,
    action: &str,
    resource: &str,
    metadata: serde_json::Value,
) {
    let org_ids: Vec<Uuid> = match sqlx::query_scalar(
        "SELECT org_id FROM org_memberships WHERE user_id = $1 AND COALESCE(status, 'active') <> 'suspended'",
    )
    .bind(actor_id)
    .fetch_all(pg)
    .await
    {
        Ok(ids) => ids,
        Err(e) => {
            tracing::warn!(actor = %actor_id, error = ?e, "record_org_events: membership lookup failed");
            return;
        }
    };
    for org_id in org_ids {
        if let Err(e) = crate::observability::org_audit::record(
            pg,
            org_id,
            Some(actor_id),
            action,
            resource,
            metadata.clone(),
        )
        .await
        {
            tracing::warn!(org = %org_id, actor = %actor_id, action, error = ?e, "record_org_events: insert failed");
        }
    }
}

// ─────────────────────────── policy endpoints ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct PutOrgPolicyRequest {
    #[serde(default)]
    pub require_live_approval: bool,
    #[serde(default)]
    pub min_paper_days: Option<i32>,
    #[serde(default)]
    pub allowed_live_exchanges: Option<Vec<String>>,
    #[serde(default)]
    pub max_live_leverage: Option<i32>,
    #[serde(default)]
    pub allowed_ip_cidrs: Option<Vec<String>>,
}

/// GET /api/orgs/{org_id}/policy — any member can read the rules that bind
/// them. 404 when no policy row exists (no restrictions).
pub async fn get_org_policy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<OrgPolicy>, Response> {
    let user_id = parse_uuid(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let policy = sqlx::query_as::<_, OrgPolicy>(
        "SELECT org_id, require_live_approval, min_paper_days, allowed_live_exchanges, max_live_leverage, allowed_ip_cidrs, updated_by, updated_at FROM org_policies WHERE org_id = $1",
    )
    .bind(org_id)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?
    .ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
    Ok(Json(policy))
}

/// PUT /api/orgs/{org_id}/policy — org Admin + Enterprise effective tier.
pub async fn put_org_policy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<PutOrgPolicyRequest>,
) -> Result<Json<OrgPolicy>, Response> {
    let user_id = parse_uuid(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    // Governance policy is an Enterprise contract feature, same effective-tier
    // rule as SAML/branding writes.
    require_org_enterprise_tier(&app_state.pg_pool, org_id)
        .await
        .map_err(|_| StatusCode::PAYMENT_REQUIRED.into_response())?;

    if let Some(days) = request.min_paper_days {
        if !(0..=365).contains(&days) {
            return Err(err_response(
                StatusCode::BAD_REQUEST,
                "min_paper_days must be between 0 and 365.",
            ));
        }
    }
    if let Some(lev) = request.max_live_leverage {
        if !(1..=125).contains(&lev) {
            return Err(err_response(
                StatusCode::BAD_REQUEST,
                "max_live_leverage must be between 1 and 125.",
            ));
        }
    }
    let exchanges: Option<Vec<String>> = request.allowed_live_exchanges.map(|list| {
        list.into_iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect()
    });
    let ip_cidrs: Option<Vec<String>> = match request.allowed_ip_cidrs {
        Some(list) => {
            let cleaned: Vec<String> = list
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if let Some(bad) = cleaned
                .iter()
                .find(|c| !crate::security::ip_allowlist::valid_cidr(c))
            {
                return Err(err_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "'{}' is not a valid IP address or CIDR (e.g. 203.0.113.7 or 10.0.0.0/8).",
                        bad
                    ),
                ));
            }
            Some(cleaned)
        }
        None => None,
    };

    let policy = sqlx::query_as::<_, OrgPolicy>(
        r#"
        INSERT INTO org_policies (org_id, require_live_approval, min_paper_days, allowed_live_exchanges, max_live_leverage, allowed_ip_cidrs, updated_by, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
        ON CONFLICT (org_id) DO UPDATE SET
            require_live_approval = EXCLUDED.require_live_approval,
            min_paper_days = EXCLUDED.min_paper_days,
            allowed_live_exchanges = EXCLUDED.allowed_live_exchanges,
            max_live_leverage = EXCLUDED.max_live_leverage,
            allowed_ip_cidrs = EXCLUDED.allowed_ip_cidrs,
            updated_by = EXCLUDED.updated_by,
            updated_at = NOW()
        RETURNING org_id, require_live_approval, min_paper_days, allowed_live_exchanges, max_live_leverage, allowed_ip_cidrs, updated_by, updated_at
        "#,
    )
    .bind(org_id)
    .bind(request.require_live_approval)
    .bind(request.min_paper_days)
    .bind(exchanges.as_deref())
    .bind(request.max_live_leverage)
    .bind(ip_cidrs.as_deref())
    .bind(user_id)
    .fetch_one(&app_state.pg_pool)
    .await
    .map_err(|e| {
        tracing::error!(org = %org_id, error = ?e, "put_org_policy: upsert failed");
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    })?;

    record_org_events_best_effort(
        &app_state.pg_pool,
        user_id,
        "org_policy.updated",
        "org_policy",
        json!({
            "org_id": org_id,
            "require_live_approval": policy.require_live_approval,
            "min_paper_days": policy.min_paper_days,
            "allowed_live_exchanges": policy.allowed_live_exchanges,
            "max_live_leverage": policy.max_live_leverage,
            "allowed_ip_cidrs": policy.allowed_ip_cidrs,
        }),
    )
    .await;

    Ok(Json(policy))
}

// ─────────────────────────── four-eyes approvals ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct CreateApprovalRequest {
    pub strategy_id: Uuid,
    /// The strategy owner (approvals are for a *teammate's* strategy; the
    /// four-eyes check rejects self-approval at transition time too).
    pub owner_user_id: Uuid,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct ApprovalRow {
    pub approval_id: Uuid,
    pub org_id: Uuid,
    pub strategy_owner_id: Uuid,
    pub strategy_id: Uuid,
    pub config_hash: String,
    pub approved_by: Uuid,
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
    pub consumed_at: Option<DateTime<Utc>>,
}

/// POST /api/orgs/{org_id}/strategy-approvals — an org Admin signs off a
/// member's paper strategy for go-live. The approval captures the strategy's
/// CURRENT config hash server-side: if the owner edits the config afterwards,
/// the approval no longer matches and a fresh review is required.
pub async fn create_strategy_approval(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<CreateApprovalRequest>,
) -> Result<Response, Response> {
    let approver_id = parse_uuid(&user)?;
    require_org_role(&app_state.pg_pool, org_id, approver_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;

    // The owner must be an active member of the same org — approvals can't
    // reach across org boundaries.
    let owner_is_member: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM org_memberships WHERE org_id = $1 AND user_id = $2 AND COALESCE(status, 'active') <> 'suspended')",
    )
    .bind(org_id)
    .bind(request.owner_user_id)
    .fetch_one(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    if !owner_is_member {
        return Err(err_response(
            StatusCode::NOT_FOUND,
            "That user is not an active member of this organization.",
        ));
    }

    let strategy =
        load_strategy_for_run(&app_state, request.owner_user_id, request.strategy_id).await?;
    if strategy.status != "paper" {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": "strategy_not_in_paper",
                "status": strategy.status,
                "message": format!(
                    "Go-live approvals are given while a strategy is in paper trading; this one is '{}'.",
                    strategy.status
                ),
            })),
        )
            .into_response());
    }

    let note = request
        .note
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(|n| n.chars().take(500).collect::<String>());

    let approval = sqlx::query_as::<_, ApprovalRow>(
        r#"
        INSERT INTO strategy_live_approvals (org_id, strategy_owner_id, strategy_id, config_hash, approved_by, note)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (org_id, strategy_id, config_hash, approved_by) DO UPDATE SET
            note = EXCLUDED.note,
            created_at = NOW(),
            consumed_at = NULL
        RETURNING approval_id, org_id, strategy_owner_id, strategy_id, config_hash, approved_by, note, created_at, consumed_at
        "#,
    )
    .bind(org_id)
    .bind(request.owner_user_id)
    .bind(request.strategy_id)
    .bind(&strategy.config_hash)
    .bind(approver_id)
    .bind(&note)
    .fetch_one(&app_state.pg_pool)
    .await
    .map_err(|e| {
        tracing::error!(org = %org_id, strategy = %request.strategy_id, error = ?e, "create_strategy_approval: insert failed");
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    })?;

    record_org_events_best_effort(
        &app_state.pg_pool,
        approver_id,
        "strategy.live_approval_granted",
        "strategy",
        json!({
            "org_id": org_id,
            "strategy_id": request.strategy_id,
            "strategy_owner_id": request.owner_user_id,
            "config_hash": strategy.config_hash,
            "note": note,
        }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(approval)).into_response())
}

#[derive(Debug, Deserialize)]
pub struct ListApprovalsQuery {
    #[serde(default)]
    pub strategy_id: Option<Uuid>,
}

/// GET /api/orgs/{org_id}/strategy-approvals[?strategy_id=] — org Viewer.
pub async fn list_strategy_approvals(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(params): Query<ListApprovalsQuery>,
) -> Result<Json<Vec<ApprovalRow>>, Response> {
    let user_id = parse_uuid(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let rows = if let Some(strategy_id) = params.strategy_id {
        sqlx::query_as::<_, ApprovalRow>(
            "SELECT approval_id, org_id, strategy_owner_id, strategy_id, config_hash, approved_by, note, created_at, consumed_at FROM strategy_live_approvals WHERE org_id = $1 AND strategy_id = $2 ORDER BY created_at DESC LIMIT 200",
        )
        .bind(org_id)
        .bind(strategy_id)
        .fetch_all(app_state.pg_reader())
        .await
    } else {
        sqlx::query_as::<_, ApprovalRow>(
            "SELECT approval_id, org_id, strategy_owner_id, strategy_id, config_hash, approved_by, note, created_at, consumed_at FROM strategy_live_approvals WHERE org_id = $1 ORDER BY created_at DESC LIMIT 200",
        )
        .bind(org_id)
        .fetch_all(app_state.pg_reader())
        .await
    }
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    Ok(Json(rows))
}

// ─────────────────────── transition-time enforcement ───────────────────────

/// Everything the Paper→Live transition must verify beyond the state machine
/// and walk-forward evidence. Returns the approval ids to consume on success.
pub async fn check_go_live_policy(
    pg: &PgPool,
    owner_id: Uuid,
    strategy_id: Uuid,
    config_hash: &str,
    entered_paper_at: Option<DateTime<Utc>>,
) -> Result<Vec<Uuid>, Response> {
    let policies = policies_for_user(pg, owner_id).await.map_err(|e| {
        tracing::error!(user = %owner_id, error = ?e, "check_go_live_policy: policy lookup failed");
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to check your organization's go-live policy. Please retry.",
        )
    })?;
    if policies.is_empty() {
        return Ok(Vec::new());
    }

    // Minimum paper duration — strictest requirement across orgs.
    if let Some(required_days) = policies.iter().filter_map(|p| p.min_paper_days).max() {
        if required_days > 0 {
            let entered = entered_paper_at.ok_or_else(|| {
                (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "org_policy_paper_duration_unverifiable",
                        "required_paper_days": required_days,
                        "message": format!(
                            "Your organization requires at least {} day(s) of paper trading before go-live, and this strategy has no recorded entry into paper — its paper time cannot be verified.",
                            required_days
                        ),
                    })),
                )
                    .into_response()
            })?;
            let elapsed_days = (Utc::now() - entered).num_days();
            if elapsed_days < i64::from(required_days) {
                return Err((
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "org_policy_paper_duration_not_met",
                        "required_paper_days": required_days,
                        "elapsed_paper_days": elapsed_days,
                        "entered_paper_at": entered,
                        "message": format!(
                            "Your organization requires at least {} day(s) of paper trading before go-live; this strategy has {} so far.",
                            required_days, elapsed_days
                        ),
                    })),
                )
                    .into_response());
            }
        }
    }

    // Four-eyes: every org that demands sign-off must have an unconsumed
    // approval for THIS config hash from someone other than the owner.
    let mut approval_ids = Vec::new();
    for policy in policies.iter().filter(|p| p.require_live_approval) {
        let approval: Option<(Uuid, Uuid)> = sqlx::query_as(
            r#"
            SELECT approval_id, approved_by FROM strategy_live_approvals
            WHERE org_id = $1 AND strategy_id = $2 AND config_hash = $3
              AND approved_by <> $4 AND consumed_at IS NULL
            ORDER BY created_at DESC
            LIMIT 1
            "#,
        )
        .bind(policy.org_id)
        .bind(strategy_id)
        .bind(config_hash)
        .bind(owner_id)
        .fetch_optional(pg)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
        match approval {
            Some((approval_id, _)) => approval_ids.push(approval_id),
            None => {
                return Err((
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "org_policy_live_approval_required",
                        "org_id": policy.org_id,
                        "config_hash": config_hash,
                        "message": "Your organization requires a second admin's sign-off before a strategy goes live. Ask an org admin (other than yourself) to approve this strategy's current configuration via POST /api/orgs/{org_id}/strategy-approvals; approvals are invalidated whenever the config changes.",
                    })),
                )
                    .into_response());
            }
        }
    }
    Ok(approval_ids)
}

/// Atomically claim (consume) the sign-offs a go-live relies on, to be called
/// BEFORE the strategy status flip. Each claim is a conditional
/// `UPDATE … WHERE consumed_at IS NULL RETURNING` run inside one transaction:
/// if any approval was already consumed — a concurrent go-live, or a replay
/// after a Live→Paper→Live round-trip — the whole claim rolls back and the
/// caller must refuse go-live.
///
/// This replaces the earlier best-effort *post*-flip consume, which left two
/// holes: (1) a consume that failed or crashed after the status flip left the
/// approval reusable, and (2) two concurrent transitions could both read the
/// approval as unconsumed and both deploy. Consuming up-front makes the
/// Postgres row the serialization point, so "one sign-off authorizes exactly
/// one deployment" holds under concurrency and partial failure. The residual
/// failure mode (claim succeeds, then the status flip fails) is fail-closed:
/// the operator simply needs a fresh approval to retry.
pub async fn claim_approvals(pg: &PgPool, approval_ids: &[Uuid]) -> Result<(), Response> {
    if approval_ids.is_empty() {
        return Ok(());
    }
    let internal_err = || {
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to record approval consumption; go-live was not applied.",
        )
    };
    let mut tx = pg.begin().await.map_err(|e| {
        tracing::error!(error = ?e, "claim_approvals: begin tx failed");
        internal_err()
    })?;
    for approval_id in approval_ids {
        let claimed: Option<(Uuid,)> = sqlx::query_as(
            "UPDATE strategy_live_approvals SET consumed_at = NOW() \
             WHERE approval_id = $1 AND consumed_at IS NULL RETURNING approval_id",
        )
        .bind(approval_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| {
            tracing::error!(approval = %approval_id, error = ?e, "claim_approvals: update failed");
            internal_err()
        })?;
        if claimed.is_none() {
            // Already consumed — a concurrent deployment or a prior go-live of
            // this same config. Roll back and refuse: no double deployment on
            // one sign-off.
            let _ = tx.rollback().await;
            return Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "org_policy_live_approval_already_consumed",
                    "message": "The sign-off authorizing this go-live has already been used (a concurrent deployment, or a prior go-live of this same configuration). Ask an org admin to approve the current configuration again.",
                })),
            )
                .into_response());
        }
    }
    tx.commit().await.map_err(|e| {
        tracing::error!(error = ?e, "claim_approvals: commit failed");
        internal_err()
    })?;
    Ok(())
}

fn parse_uuid(user: &UserInfo) -> Result<Uuid, Response> {
    Uuid::parse_str(&user.id)
        .map_err(|_| err_response(StatusCode::BAD_REQUEST, "Invalid authentication token."))
}
