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
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::funds::{
    ConsentGrant, FeeInvoice, Fund, FundAccountingEntry, FundDeployment, FundError, FundService,
    InvoiceDetail, ManagedAccount, NewDeployment, NewFund, NewManagedAccount, NewPayment,
    PAYMENT_METHODS,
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
                "message": "Creating and operating a fund requires the Fund tier.",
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
        FundError::ConsentAllowsWithdrawal => {
            (StatusCode::BAD_REQUEST, "consent_allows_withdrawal")
        }
        FundError::DuplicatePeriod => (StatusCode::CONFLICT, "duplicate_period"),
        FundError::InvoiceNotFound => (StatusCode::NOT_FOUND, "invoice_not_found"),
        FundError::InvoiceNotOpen => (StatusCode::CONFLICT, "invoice_not_open"),
        FundError::NothingToInvoice => (StatusCode::CONFLICT, "nothing_to_invoice"),
        FundError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid"),
    };
    (
        code,
        Json(json!({ "error": key, "message": err.to_string() })),
    )
        .into_response()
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
    svc.get_fund_owned(uid, fund_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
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
                            "message": "This API key can withdraw funds. For linked client accounts you must \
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

// ── Fee settlement: accrue → invoice → settle ────────────────────────────
//
// The platform is the SYSTEM OF RECORD, not the payment rail. A client's
// credential is withdrawal-disabled by hard gate (see `grant_consent`), and the
// platform deliberately never custodies or remits client money — recording a
// payment states that a settlement happened between client and manager, off
// this platform. These endpoints therefore never touch a payment provider.

/// GET /api/funds/{fund_id}/accounts/{managed_account_id}/ledger — the raw fee
/// accrual ledger for one client, oldest first.
pub async fn account_ledger(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, managed_account_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Vec<FundAccountingEntry>>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.account_ledger(uid, fund_id, managed_account_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

#[derive(serde::Deserialize)]
pub struct IssueInvoiceRequest {
    #[serde(default)]
    pub notes: Option<String>,
}

/// POST /api/funds/{fund_id}/accounts/{managed_account_id}/invoices — bill every
/// accrued fee not already on an invoice. Returns 409 `nothing_to_invoice` when
/// there is nothing billable, so calling it twice cannot double-bill.
pub async fn issue_invoice(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, managed_account_id)): Path<(Uuid, Uuid)>,
    JsonBody(req): JsonBody<IssueInvoiceRequest>,
) -> Result<Json<InvoiceDetail>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    match svc
        .issue_invoice(uid, fund_id, managed_account_id, req.notes)
        .await
    {
        Ok(detail) => {
            info!(
                manager = %uid,
                fund = %fund_id,
                account = %managed_account_id,
                invoice = %detail.invoice.invoice_id,
                total_usd = %detail.invoice.total_fee_usd,
                periods = detail.lines.len(),
                "issue_invoice: raised fee invoice",
            );
            Ok(Json(detail))
        }
        Err(e) => Err(map_fund_err(e)),
    }
}

#[derive(serde::Deserialize)]
pub struct InvoiceListQuery {
    #[serde(default)]
    pub managed_account_id: Option<Uuid>,
}

/// GET /api/funds/{fund_id}/invoices — every invoice in the fund, newest first.
/// Optionally filtered to one client via `?managed_account_id=`.
pub async fn list_invoices(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
    axum::extract::Query(params): axum::extract::Query<InvoiceListQuery>,
) -> Result<Json<Vec<FeeInvoice>>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.list_invoices(uid, fund_id, params.managed_account_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

/// GET /api/funds/{fund_id}/invoices/{invoice_id} — one invoice with the
/// accrual periods it bills, its recorded payments, and the balance.
pub async fn invoice_detail(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, invoice_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<InvoiceDetail>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.invoice_detail(uid, fund_id, invoice_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

/// POST /api/funds/{fund_id}/invoices/{invoice_id}/payments — record that the
/// client settled (part of) this invoice with the manager off-platform.
///
/// This does NOT move money. It is a bookkeeping entry the manager makes after
/// a settlement they arranged themselves, with `external_ref` carrying the
/// bank/exchange reference that makes it auditable outside the platform.
pub async fn record_payment(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, invoice_id)): Path<(Uuid, Uuid)>,
    JsonBody(req): JsonBody<NewPayment>,
) -> Result<Json<InvoiceDetail>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    match svc.record_payment(uid, fund_id, invoice_id, req).await {
        Ok(detail) => {
            info!(
                manager = %uid,
                fund = %fund_id,
                invoice = %invoice_id,
                status = %detail.invoice.status,
                outstanding_usd = %detail.outstanding_usd,
                "record_payment: recorded off-platform settlement",
            );
            Ok(Json(detail))
        }
        Err(e) => Err(map_fund_err(e)),
    }
}

#[derive(serde::Deserialize)]
pub struct VoidInvoiceRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

/// POST /api/funds/{fund_id}/invoices/{invoice_id}/void — void an invoice
/// raised in error. The accruals it covered stay billed (voiding does not
/// release them for rebilling) and any recorded payments are kept, so the
/// mistake and its correction both stay visible.
pub async fn void_invoice(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, invoice_id)): Path<(Uuid, Uuid)>,
    JsonBody(req): JsonBody<VoidInvoiceRequest>,
) -> Result<Json<FeeInvoice>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    match svc.void_invoice(uid, fund_id, invoice_id, req.reason).await {
        Ok(invoice) => {
            warn!(
                manager = %uid,
                fund = %fund_id,
                invoice = %invoice_id,
                "void_invoice: invoice voided",
            );
            Ok(Json(invoice))
        }
        Err(e) => Err(map_fund_err(e)),
    }
}

/// GET /api/funds/payment-methods — the settlement methods a manager may
/// record, so the UI never has to hardcode the DB's CHECK constraint.
pub async fn payment_methods() -> Json<serde_json::Value> {
    Json(json!({
        "methods": PAYMENT_METHODS,
        "note": "EpochalQuant records fee settlements; it does not process them. \
                 Client funds stay in the client's own exchange account and the \
                 platform never custodies or remits them.",
    }))
}

// ── Investor accounting (statements + attribution) ───────────────────────

/// GET /api/funds/{fund_id}/investors — per-investor P&L attribution: one row
/// per managed account with equity, contributions, ledgered P&L, accrued fees
/// (HWM performance + pro-rated management) and cumulative TWR.
pub async fn fund_investors(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(fund_id): Path<Uuid>,
) -> Result<Json<Vec<crate::funds::InvestorSummary>>, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    svc.investor_summaries(uid, fund_id)
        .await
        .map(Json)
        .map_err(map_fund_err)
}

#[derive(serde::Deserialize)]
pub struct StatementQuery {
    /// "json" (default) | "csv" | "html"
    #[serde(default)]
    pub format: Option<String>,
}

/// GET /api/funds/{fund_id}/accounts/{managed_account_id}/statement — one
/// investor's exportable statement: every ledgered period plus the summary,
/// and a preview of the PLATFORM performance fee the manager's tier ladder
/// would charge on the account's cumulative profit (clearly marked as
/// disabled while the master switch is off).
pub async fn account_statement(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((fund_id, managed_account_id)): Path<(Uuid, Uuid)>,
    axum::extract::Query(params): axum::extract::Query<StatementQuery>,
) -> Result<Response, Response> {
    require_fund_tier(&user)?;
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    let svc = FundService::new(app.pg_pool.clone());
    let statement = svc
        .account_statement(uid, fund_id, managed_account_id)
        .await
        .map_err(map_fund_err)?;

    // Platform-fee rate from the billing ladder: the platform's volume fee
    // at the manager's tier, charged on traded notional. Unlike a performance
    // fee it can't be derived from this equity statement (no volume figure
    // here), so we surface the rate only. Informational until the master
    // switch (billing_tiers::VOLUME_FEES_ENABLED) turns on.
    // `rank()` is the canonical tier→int mapping. Casting the enum with `as`
    // would silently depend on declaration order instead.
    let tier_number = user.tier.rank() as i32;
    let platform_bps = crate::api::billing_tiers::volume_fee_bps_for_tier(tier_number);

    let format = params
        .format
        .as_deref()
        .unwrap_or("json")
        .to_ascii_lowercase();
    match format.as_str() {
        "csv" => {
            let mut csv = String::from(
                "period_start,period_end,start_equity_usd,end_equity_usd,cash_in_usd,cash_out_usd,pnl_usd,mgmt_fee_usd,perf_fee_usd,hwm_usd\n",
            );
            for e in &statement.entries {
                csv.push_str(&format!(
                    "{},{},{},{},{},{},{},{},{},{}\n",
                    e.period_start.to_rfc3339(),
                    e.period_end.to_rfc3339(),
                    e.start_equity_usd,
                    e.end_equity_usd,
                    e.cash_in_usd,
                    e.cash_out_usd,
                    e.pnl_usd,
                    e.mgmt_fee_usd,
                    e.perf_fee_usd,
                    e.hwm_usd,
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
                        format!(
                            "attachment; filename=\"statement-{managed_account_id}.csv\""
                        ),
                    ),
                ],
                csv,
            )
                .into_response())
        }
        "html" => Ok((
            [(
                axum::http::header::CONTENT_TYPE,
                "text/html; charset=utf-8".to_string(),
            )],
            render_statement_html(&statement, platform_bps),
        )
            .into_response()),
        _ => Ok(Json(json!({
            "fund": statement.fund,
            "account": statement.account,
            "summary": statement.summary,
            "entries": statement.entries,
            "platform_volume_fee": {
                "enabled": crate::api::billing_tiers::VOLUME_FEES_ENABLED,
                "manager_tier_bps": platform_bps,
                "note": "Platform volume fee at the manager's tier, charged on traded notional at execution time; not derivable from this equity statement and not charged while platform volume billing is disabled.",
            },
        }))
        .into_response()),
    }
}

fn statement_esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Printable investor statement. Same self-contained-HTML approach as the
/// research report artifact; fee terms and the honesty rules (HWM-only
/// performance fee, TWR excludes flows) are stated on the document.
fn render_statement_html(statement: &crate::funds::AccountStatement, platform_bps: i32) -> String {
    let fund_name = statement_esc(&statement.fund.name);
    let account_label = statement
        .account
        .alias
        .as_deref()
        .map(statement_esc)
        .unwrap_or_else(|| statement.account.managed_account_id.to_string());
    let s = &statement.summary;
    let mut rows = String::new();
    for e in &statement.entries {
        rows.push_str(&format!(
            "<tr><td>{} → {}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            e.period_start.format("%Y-%m-%d"),
            e.period_end.format("%Y-%m-%d"),
            e.start_equity_usd.round_dp(2),
            e.end_equity_usd.round_dp(2),
            (e.cash_in_usd - e.cash_out_usd).round_dp(2),
            e.pnl_usd.round_dp(2),
            e.mgmt_fee_usd.round_dp(2),
            e.perf_fee_usd.round_dp(2),
        ));
    }
    format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8" />
<title>{fund_name} — Investor Statement</title>
<style>
 body {{ font-family: 'Segoe UI', system-ui, sans-serif; margin: 0; color: #1b2430; background: #f5f6f8; }}
 .page {{ max-width: 860px; margin: 0 auto; background: #fff; padding: 2rem 2.5rem; }}
 h1 {{ margin: 0 0 0.25rem; font-size: 1.4rem; }}
 .sub {{ color: #5a6675; margin-bottom: 1.5rem; }}
 h2 {{ font-size: 1rem; text-transform: uppercase; letter-spacing: 0.06em; border-bottom: 2px solid #00b685; padding-bottom: 0.3rem; margin: 1.75rem 0 0.6rem; }}
 table {{ width: 100%; border-collapse: collapse; font-size: 0.9rem; }}
 td, th {{ padding: 0.4rem 0.5rem; border-bottom: 1px solid #e7eaef; text-align: right; }}
 td:first-child, th:first-child {{ text-align: left; }}
 .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 0.75rem; }}
 .grid div {{ background: #f5f6f8; border-radius: 8px; padding: 0.6rem 0.8rem; }}
 .label {{ color: #5a6675; font-size: 0.7rem; text-transform: uppercase; letter-spacing: 0.06em; }}
 footer {{ color: #6a7686; font-size: 0.78rem; margin-top: 2rem; }}
 @media print {{ body {{ background: #fff; }} }}
</style></head><body><div class="page">
<h1>Investor Statement</h1>
<div class="sub">{fund_name} · account {account_label} · generated {generated}</div>
<div class="grid">
 <div><div class="label">Latest equity</div>${latest}</div>
 <div><div class="label">Net contributions</div>${contrib}</div>
 <div><div class="label">Cumulative TWR</div>{twr:.2}%</div>
 <div><div class="label">Total P&amp;L</div>${pnl}</div>
 <div><div class="label">Management fees accrued</div>${mgmt}</div>
 <div><div class="label">Performance fees accrued</div>${perf}</div>
 <div><div class="label">High-water mark</div>${hwm}</div>
 <div><div class="label">Periods recorded</div>{periods}</div>
</div>
<h2>Fee billing</h2>
<div class="grid">
 <div><div class="label">Total fees accrued</div>${fees_accrued}</div>
 <div><div class="label">Invoiced</div>${fees_invoiced}</div>
 <div><div class="label">Paid</div>${fees_paid}</div>
 <div><div class="label">Outstanding</div>${fees_outstanding}</div>
 <div><div class="label">Accrued, not yet invoiced</div>${fees_uninvoiced}</div>
 <div><div class="label">Open invoices</div>{open_invoices}</div>
</div>
<h2>Accounting periods</h2>
<table>
<thead><tr><th>Period</th><th>Start equity</th><th>End equity</th><th>Net flow</th><th>P&amp;L</th><th>Mgmt fee</th><th>Perf fee</th></tr></thead>
<tbody>{rows}</tbody>
</table>
<h2>Fee terms</h2>
<p>Management fee {base_bps} bps per annum, pro-rated per period on average capital. Performance fee {perf_bps} bps, charged only on profit above the account's prior high-water mark — never twice on the same gains. Returns are time-weighted: deposits and withdrawals never count as performance. Platform volume fee at the manager's tier: {platform_bps} bps of traded notional, charged per trade at execution — not derivable from this equity statement and informational while platform volume billing is disabled.</p>
<h2>Settlement</h2>
<p>Fees are settled directly between you and your fund manager. EpochalQuant records what was accrued, invoiced and paid — it does not process these payments, never holds your funds, and cannot move them: your assets remain in your own exchange account under a trade-only credential that cannot withdraw, and your authorization is revocable by you at any time.</p>
<footer>Generated by EpochalQuant fund accounting. This statement reflects ledgered accounting periods as recorded by the fund manager; it is not investment advice, and past performance does not guarantee future results.</footer>
</div></body></html>
"#,
        generated = chrono::Utc::now().format("%Y-%m-%d %H:%M UTC"),
        latest = s.latest_equity_usd.round_dp(2),
        contrib = s.net_contributions_usd.round_dp(2),
        twr = s.cumulative_twr_pct,
        pnl = s.total_pnl_usd.round_dp(2),
        mgmt = s.total_mgmt_fee_usd.round_dp(2),
        perf = s.total_perf_fee_usd.round_dp(2),
        hwm = s.high_water_mark_usd.round_dp(2),
        periods = s.periods,
        fees_accrued = s.fees.accrued_usd.round_dp(2),
        fees_invoiced = s.fees.invoiced_usd.round_dp(2),
        fees_paid = s.fees.paid_usd.round_dp(2),
        fees_outstanding = s.fees.outstanding_usd.round_dp(2),
        fees_uninvoiced = s.fees.uninvoiced_usd.round_dp(2),
        open_invoices = s.fees.open_invoices,
        base_bps = statement.fund.base_fee_bps,
        perf_bps = statement.fund.perf_fee_bps,
    )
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
