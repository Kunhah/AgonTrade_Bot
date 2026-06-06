//! Fund (asset-manager) API — Phase 2.
//!
//! Endpoints for a Fund-tier manager to create a fund, invite client accounts,
//! and for clients to grant/revoke scoped consent. The security-critical action
//! is `grant_consent`: before a client's credential is bound to a managed
//! account, we RE-VERIFY (via the existing key_scope module, hitting the
//! exchange) that the key cannot withdraw — the API-layer half of the safety
//! gate (the service + DB enforce "no trading without consent"; this enforces
//! "the bound key is trade-only").
//!
//! Tier gate: fund creation requires UserTier::Fund or Enterprise.

use axum::{
    Json as JsonBody,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::funds::{
    ConsentGrant, Fund, FundDeployment, FundError, FundService, ManagedAccount, NewDeployment,
    NewFund, NewManagedAccount,
};
use crate::security::auth::{UserInfo, UserTier};
use crate::security::key_scope::{self, WithdrawalScope};
use crate::security::vault::VaultService;

fn user_id(user: &UserInfo) -> Result<Uuid, StatusCode> {
    Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)
}

/// Only Fund / Enterprise tiers may operate funds.
fn require_fund_tier(user: &UserInfo) -> Result<(), Response> {
    if matches!(user.tier, UserTier::Fund | UserTier::Enterprise) {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "tier_required",
                "message": "Creating and operating a fund requires the Fund (asset-manager) tier.",
            })),
        )
            .into_response())
    }
}

fn map_fund_err(err: FundError) -> Response {
    let (code, key) = match &err {
        FundError::FundNotFound => (StatusCode::NOT_FOUND, "fund_not_found"),
        FundError::AccountNotFound => (StatusCode::NOT_FOUND, "managed_account_not_found"),
        FundError::NotAuthorized => (StatusCode::FORBIDDEN, "not_authorized"),
        FundError::ConsentMissing => (StatusCode::CONFLICT, "consent_missing"),
        FundError::ConsentAllowsWithdrawal => (StatusCode::BAD_REQUEST, "consent_allows_withdrawal"),
        FundError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid"),
    };
    (code, Json(json!({ "error": key, "message": err.to_string() }))).into_response()
}

// ── Fund CRUD ─────────────────────────────────────────────────────────────
pub async fn create_fund(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(req): JsonBody<NewFund>,
) -> Result<Json<Fund>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    match svc.create_fund(uid, req).await {
        Ok(f) => {
            info!(manager = %uid, fund = %f.fund_id, "create_fund: created");
            Ok(Json(f))
        }
        Err(e) => Err(map_fund_err(e)),
    }
}

pub async fn list_funds(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Fund>>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.list_funds(uid).await.map(Json).map_err(map_fund_err)
}

pub async fn get_fund(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
) -> Result<Json<Fund>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.get_fund_owned(uid, fund_id).await.map(Json).map_err(map_fund_err)
}

// ── Managed accounts ────────────────────────────────────────────────────────
pub async fn add_managed_account(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
    JsonBody(req): JsonBody<NewManagedAccount>,
) -> Result<Json<ManagedAccount>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.add_managed_account(uid, fund_id, req)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

pub async fn list_managed_accounts(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
) -> Result<Json<Vec<ManagedAccount>>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.list_managed_accounts(uid, fund_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

/// CLIENT endpoint: grant scoped consent on one's own managed account.
/// SECURITY GATE: re-verifies the bound credential is trade-only (cannot
/// withdraw) by hitting the exchange via key_scope, before recording consent.
/// This is NOT tier-gated — the client granting consent may be any user.
pub async fn grant_consent(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(managed_account_id): Path<Uuid>,
    JsonBody(grant): JsonBody<ConsentGrant>,
) -> Result<Json<ManagedAccount>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;

    // ── Withdrawal-scope re-verification on the actual credential ──────────
    // The credential passed the no-withdrawal check at creation, but we
    // re-check here because this binds the key to delegated trading by a third
    // party (the manager). Load the real keys from the vault and ask the
    // exchange. An Enabled key is rejected outright. Unknown is allowed unless
    // WITHDRAWAL_SCOPE_STRICT=true (mirrors credential creation policy).
    let vault = VaultService::new();
    let broker = match vault
        .credential_broker(uid, None, grant.client_credential_id)
        .await
    {
        Ok(b) => b,
        Err(e) => {
            error!(client = %uid, error = ?e, "grant_consent: credential broker lookup failed");
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "credential_invalid",
                    "message": "The provided credential was not found or is not yours."
                })),
            )
                .into_response());
        }
    };
    match vault
        .load_credentials(uid, None, grant.client_credential_id, Some(uid))
        .await
    {
        Ok(creds) => {
            let scope = key_scope::withdrawal_scope(
                &broker,
                &creds.api_key,
                &creds.secret_key,
                creds.passphrase.as_deref(),
            )
            .await;
            match scope {
                WithdrawalScope::Enabled => {
                    warn!(client = %uid, "grant_consent: credential can withdraw -> rejected");
                    return Err((
                        StatusCode::BAD_REQUEST,
                        Json(json!({
                            "error": "withdrawal_permission_enabled",
                            "message": "This API key can withdraw funds. For managed accounts you must \
                                        use a trade-only key with withdrawals disabled."
                        })),
                    )
                        .into_response());
                }
                WithdrawalScope::Unknown => {
                    let strict = std::env::var("WITHDRAWAL_SCOPE_STRICT")
                        .map(|v| {
                            let v = v.trim();
                            v.eq_ignore_ascii_case("true") || v == "1"
                        })
                        .unwrap_or(false);
                    if strict {
                        return Err((
                            StatusCode::BAD_REQUEST,
                            Json(json!({
                                "error": "withdrawal_scope_unverifiable",
                                "message": "Could not verify this key is withdrawal-disabled, and strict \
                                            mode is on. Use a Binance trade-only key, or contact support."
                            })),
                        )
                            .into_response());
                    }
                    warn!(client = %uid, "grant_consent: withdrawal scope UNKNOWN, proceeding (non-strict)");
                }
                WithdrawalScope::Disabled => {}
            }
        }
        Err(e) => {
            // Credential not found / not owned by this client / inactive.
            error!(client = %uid, error = ?e, "grant_consent: credential load failed");
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "credential_invalid",
                    "message": "The provided credential was not found, is inactive, or is not yours."
                })),
            )
                .into_response());
        }
    }

    let svc = FundService::new(app.pg_pool.clone());
    match svc.grant_consent(uid, managed_account_id, grant).await {
        Ok(a) => {
            info!(client = %uid, account = %managed_account_id, "grant_consent: consent recorded");
            Ok(Json(a))
        }
        Err(e) => Err(map_fund_err(e)),
    }
}

/// Manager activates a consented managed account → tradeable.
pub async fn activate_managed_account(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, managed_account_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<ManagedAccount>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.activate(uid, fund_id, managed_account_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

/// Manager deploys a validated strategy across N consented accounts.
/// Returns the deployment record and how many per-account bot specs were
/// resolved. (Actual live-bot instantiation reuses the canonical bot-creation
/// path — tracked as the next build step; the deployment + validated config +
/// per-account sizing are persisted here.)
pub async fn create_deployment(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
    JsonBody(req): JsonBody<NewDeployment>,
) -> Result<Json<serde_json::Value>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    // Capture market params before `req` is moved into the service.
    let (symbol, broker, timeframe, sim) = (
        req.symbol.clone(),
        req.broker.clone(),
        req.timeframe.clone(),
        req.simulation_mode,
    );
    let svc = FundService::new(app.pg_pool.clone());
    let (dep, specs) = match svc.create_deployment(uid, fund_id, req, Some(uid)).await {
        Ok(v) => v,
        Err(e) => return Err(map_fund_err(e)),
    };

    // Instantiate one live bot per resolved account via the CANONICAL bot
    // path (trading_bots::deploy_fund_bot — same INSERT/cache/publish as
    // create_bot, so no schema drift). Per-account failures are collected,
    // not fatal: a partial deployment is reported honestly.
    let mut created = Vec::new();
    let mut failed = Vec::new();
    for spec in &specs {
        match crate::api::trading_bots::deploy_fund_bot(
            &app,
            spec,
            fund_id,
            dep.deployment_id,
            &symbol,
            &broker,
            &timeframe,
            None,
            sim,
        )
        .await
        {
            Ok(bot_id) => created.push(json!({
                "managed_account_id": spec.managed_account_id,
                "bot_id": bot_id,
            })),
            Err(e) => {
                warn!(account = %spec.managed_account_id, error = %e, "deploy_fund_bot failed");
                failed.push(json!({
                    "managed_account_id": spec.managed_account_id,
                    "error": e,
                }));
            }
        }
    }
    info!(manager = %uid, fund = %fund_id, deployment = %dep.deployment_id,
          created = created.len(), failed = failed.len(), simulation = sim,
          "create_deployment: bots instantiated");
    Ok(Json(json!({
        "deployment": dep,
        "bots_created": created,
        "bots_failed": failed,
        "simulation_mode": sim,
    })))
}

pub async fn list_deployments(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
) -> Result<Json<Vec<FundDeployment>>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.list_deployments(uid, fund_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

/// Aggregate fund performance for the manager dashboard.
pub async fn fund_performance(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
) -> Result<Json<crate::funds::FundPerformance>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.fund_performance(uid, fund_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

#[derive(serde::Deserialize)]
pub struct RecordPeriodRequest {
    pub managed_account_id: Uuid,
    pub period_start: chrono::DateTime<chrono::Utc>,
    pub period_end: chrono::DateTime<chrono::Utc>,
    pub start_equity_usd: rust_decimal::Decimal,
    pub end_equity_usd: rust_decimal::Decimal,
    #[serde(default)]
    pub cash_in_usd: rust_decimal::Decimal,
    #[serde(default)]
    pub cash_out_usd: rust_decimal::Decimal,
}

/// Record one accounting period (TWR + HWM fees) for a managed account.
pub async fn record_period(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
    JsonBody(req): JsonBody<RecordPeriodRequest>,
) -> Result<Json<crate::funds::FundAccountingEntry>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.record_period(
        uid,
        fund_id,
        req.managed_account_id,
        req.period_start,
        req.period_end,
        req.start_equity_usd,
        req.end_equity_usd,
        req.cash_in_usd,
        req.cash_out_usd,
    )
    .await
    .map(Json)
    .map_err(map_fund_err)
}

/// Revoke a managed account. Either the client or the fund's manager may call.
pub async fn revoke_managed_account(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(managed_account_id): Path<Uuid>,
) -> Result<Json<ManagedAccount>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.revoke(uid, managed_account_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}
