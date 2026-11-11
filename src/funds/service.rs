//! Repository + service for the Fund (asset-manager) product — Phase 1.
//!
//! Security-critical invariants enforced here AND in the DB schema:
//!   * A `managed_account` is tradeable only when status='active' AND consent
//!     has been granted. `activate()` refuses without recorded consent.
//!   * Consent scope must declare `allow_withdrawal=false`; we reject any scope
//!     that does not. (The credential's actual exchange scopes are verified at
//!     the API layer on connect — see design §2 — this is the policy gate.)
//!   * Only the fund's manager may mutate the fund / its managed accounts;
//!     only the client may grant/revoke their own consent. Ownership checks live
//!     here so callers can't bypass them.

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum FundError {
    #[error("fund not found")]
    FundNotFound,
    #[error("managed account not found")]
    AccountNotFound,
    #[error("not authorized: caller does not own this fund/account")]
    NotAuthorized,
    #[error("cannot activate: client consent has not been granted")]
    ConsentMissing,
    #[error("consent scope must explicitly disable withdrawals (allow_withdrawal=false)")]
    ConsentAllowsWithdrawal,
    /// This client-period is already in the ledger. Recording it again would
    /// charge a second performance fee on the same gains.
    #[error("an accounting entry already exists for this account and period")]
    DuplicatePeriod,
    #[error("fee invoice not found")]
    InvoiceNotFound,
    /// Payments and voids only apply to an invoice that is still open.
    #[error("fee invoice is not open (already settled or voided)")]
    InvoiceNotOpen,
    /// Every accrued fee in range is already billed, or the periods accrued no
    /// fee at all. Either way there is nothing to raise an invoice for.
    #[error("no uninvoiced fees to bill for this account")]
    NothingToInvoice,
    #[error("invalid input: {0}")]
    Invalid(String),
}

/// Map a DB error, promoting the constraint violations we rely on into typed
/// errors. Without this, a duplicate-period insert surfaces as a raw Postgres
/// string in a 400 instead of a 409.
fn map_db_err(e: sqlx::Error) -> FundError {
    if let sqlx::Error::Database(db) = &e {
        match db.constraint() {
            Some("uq_acct_account_period") => return FundError::DuplicatePeriod,
            // An accrual can only ever appear on one invoice.
            Some("fund_fee_invoice_lines_entry_id_key") => {
                return FundError::Invalid(
                    "one or more of these accrual entries is already invoiced".into(),
                )
            }
            _ => {}
        }
    }
    FundError::Invalid(e.to_string())
}

/// The platform's slice of a manager's fee, in bps, snapshotted onto each
/// invoice at issue time.
///
/// Defaults to ZERO and stays there unless `FUND_PLATFORM_FEE_BPS` is set
/// deliberately. Taking a cut of a manager's fee is a pricing decision with
/// contractual consequences for existing Fund subscribers, so it is opt-in
/// rather than something that switches on the moment invoicing ships. The
/// snapshot means changing it later never rewrites invoices already issued.
///
/// Note this is charged to the MANAGER (it comes out of their fee), never to
/// the client — the client's relationship is with the manager.
fn platform_fee_bps_for_manager(_fund: &Fund) -> i32 {
    std::env::var("FUND_PLATFORM_FEE_BPS")
        .ok()
        .and_then(|v| v.trim().parse::<i32>().ok())
        .filter(|bps| *bps > 0)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct Fund {
    pub fund_id: Uuid,
    pub manager_user_id: Uuid,
    pub org_id: Option<Uuid>,
    pub name: String,
    pub description: Option<String>,
    pub status: String,
    pub adviser_attestation: bool,
    pub base_fee_bps: i32,
    pub perf_fee_bps: i32,
    pub hwm_mode: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewFund {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub org_id: Option<Uuid>,
    /// Manager must attest they hold any required adviser/asset-manager license.
    /// A fund cannot be created without it — the platform is tooling, the
    /// manager is the registered principal.
    #[serde(default)]
    pub adviser_attestation: bool,
    #[serde(default)]
    pub base_fee_bps: i32,
    #[serde(default)]
    pub perf_fee_bps: i32,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct ManagedAccount {
    pub managed_account_id: Uuid,
    pub fund_id: Uuid,
    pub client_user_id: Uuid,
    pub client_credential_id: Option<Uuid>,
    pub alias: Option<String>,
    pub allocation_target_usd: rust_decimal::Decimal,
    pub status: String,
    pub consent_granted_at: Option<DateTime<Utc>>,
    pub consent_scope: Option<Value>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewManagedAccount {
    pub client_user_id: Uuid,
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub allocation_target_usd: Option<rust_decimal::Decimal>,
}

/// Client-supplied consent. `scope` must contain `"allow_withdrawal": false`.
#[derive(Debug, Clone, Deserialize)]
pub struct ConsentGrant {
    pub client_credential_id: Uuid,
    pub scope: Value,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct FundDeployment {
    pub deployment_id: Uuid,
    pub fund_id: Uuid,
    pub strategy_kind: String,
    pub shared_params: Value,
    pub target_account_ids: Vec<Uuid>,
    pub per_account_sizing: String,
    pub status: String,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewDeployment {
    pub strategy_kind: String,
    #[serde(default)]
    pub shared_params: Value,
    /// Which managed accounts to deploy onto. Each must be active + consented.
    pub target_account_ids: Vec<Uuid>,
    #[serde(default = "default_sizing")]
    pub per_account_sizing: String,
    /// The market this deployment trades on each account.
    pub symbol: String,
    #[serde(default = "default_broker")]
    pub broker: String,
    #[serde(default = "default_timeframe")]
    pub timeframe: String,
    /// Dry-run (paper) by default — manager flips to live explicitly.
    #[serde(default = "default_true")]
    pub simulation_mode: bool,
}

fn default_sizing() -> String {
    "by_aum".to_string()
}
fn default_broker() -> String {
    "binance_spot".to_string()
}
fn default_timeframe() -> String {
    "1h".to_string()
}
fn default_true() -> bool {
    true
}

/// One concrete per-account deployment target: which client, which credential,
/// the validated indicator config, and the sizing. The caller turns each of
/// these into a live bot via the canonical bot-creation path.
#[derive(Debug, Clone, Serialize)]
pub struct AccountBotSpec {
    pub managed_account_id: Uuid,
    pub client_user_id: Uuid,
    pub client_credential_id: Uuid,
    pub allocation_target_usd: rust_decimal::Decimal,
    pub indicator_config: crate::models::trading_bot::IndicatorConfig,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct FundAccountingEntry {
    pub entry_id: Uuid,
    pub fund_id: Uuid,
    pub managed_account_id: Uuid,
    pub period_start: DateTime<Utc>,
    pub period_end: DateTime<Utc>,
    pub start_equity_usd: rust_decimal::Decimal,
    pub end_equity_usd: rust_decimal::Decimal,
    pub pnl_usd: rust_decimal::Decimal,
    pub hwm_usd: rust_decimal::Decimal,
    pub cash_in_usd: rust_decimal::Decimal,
    pub cash_out_usd: rust_decimal::Decimal,
    pub mgmt_fee_usd: rust_decimal::Decimal,
    pub perf_fee_usd: rust_decimal::Decimal,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct FeeInvoice {
    pub invoice_id: Uuid,
    pub fund_id: Uuid,
    pub managed_account_id: Uuid,
    pub period_start: DateTime<Utc>,
    pub period_end: DateTime<Utc>,
    pub mgmt_fee_usd: rust_decimal::Decimal,
    pub perf_fee_usd: rust_decimal::Decimal,
    /// What the client owes the manager.
    pub total_fee_usd: rust_decimal::Decimal,
    /// Snapshot of the platform's rate when the invoice was issued.
    pub platform_fee_bps: i32,
    /// The platform's slice of the manager's fee — NOT added to the client's
    /// bill. See funds/settlement.rs.
    pub platform_fee_usd: rust_decimal::Decimal,
    pub status: String,
    pub notes: Option<String>,
    pub issued_at: DateTime<Utc>,
    pub voided_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct FeeInvoiceLine {
    pub line_id: Uuid,
    pub invoice_id: Uuid,
    pub entry_id: Uuid,
    pub period_start: DateTime<Utc>,
    pub period_end: DateTime<Utc>,
    pub mgmt_fee_usd: rust_decimal::Decimal,
    pub perf_fee_usd: rust_decimal::Decimal,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct FeePayment {
    pub payment_id: Uuid,
    pub invoice_id: Uuid,
    pub fund_id: Uuid,
    pub managed_account_id: Uuid,
    pub amount_usd: rust_decimal::Decimal,
    pub method: String,
    pub external_ref: Option<String>,
    pub notes: Option<String>,
    pub recorded_by: Option<Uuid>,
    pub settled_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
}

/// Settlement methods a manager may record. There is no `card` or `stripe`
/// here on purpose: the platform does not process these payments, it records
/// that they happened between client and manager.
pub const PAYMENT_METHODS: [&str; 5] = [
    "bank_transfer",
    "crypto_transfer",
    "exchange_transfer",
    "offset",
    "adjustment",
];

/// A client's recorded settlement request.
#[derive(Debug, Clone, Deserialize)]
pub struct NewPayment {
    pub amount_usd: rust_decimal::Decimal,
    pub method: String,
    #[serde(default)]
    pub external_ref: Option<String>,
    #[serde(default)]
    pub notes: Option<String>,
    /// Defaults to now when the manager is recording a settlement as it happens.
    #[serde(default)]
    pub settled_at: Option<DateTime<Utc>>,
}

/// An invoice plus its lines, payments, and derived balance.
#[derive(Debug, Clone, Serialize)]
pub struct InvoiceDetail {
    pub invoice: FeeInvoice,
    pub lines: Vec<FeeInvoiceLine>,
    pub payments: Vec<FeePayment>,
    pub paid_usd: rust_decimal::Decimal,
    pub outstanding_usd: rust_decimal::Decimal,
    pub overpaid_usd: rust_decimal::Decimal,
}

/// Where one client stands on fees: accrued → billed → paid.
#[derive(Debug, Clone, Serialize, Default)]
pub struct FeePosition {
    /// Lifetime accrued fees (mgmt + perf) from the ledger.
    pub accrued_usd: rust_decimal::Decimal,
    /// Accrued but not yet on any invoice.
    pub uninvoiced_usd: rust_decimal::Decimal,
    /// Billed on non-void invoices.
    pub invoiced_usd: rust_decimal::Decimal,
    pub paid_usd: rust_decimal::Decimal,
    /// Billed and not yet paid. Never negative — an overpayment on one invoice
    /// must not silently cancel arrears on another.
    pub outstanding_usd: rust_decimal::Decimal,
    pub open_invoices: i64,
}

/// Per-investor attribution row (see `investor_summaries`).
#[derive(Debug, Clone, Serialize)]
pub struct InvestorSummary {
    pub managed_account_id: Uuid,
    pub client_user_id: Uuid,
    pub alias: Option<String>,
    pub status: String,
    pub periods: usize,
    pub first_period_start: Option<DateTime<Utc>>,
    pub last_period_end: Option<DateTime<Utc>>,
    pub latest_equity_usd: rust_decimal::Decimal,
    /// Deposits minus withdrawals over all recorded periods.
    pub net_contributions_usd: rust_decimal::Decimal,
    pub total_pnl_usd: rust_decimal::Decimal,
    pub total_mgmt_fee_usd: rust_decimal::Decimal,
    pub total_perf_fee_usd: rust_decimal::Decimal,
    pub high_water_mark_usd: rust_decimal::Decimal,
    /// Compounded time-weighted return over all periods, in percent.
    pub cumulative_twr_pct: f64,
    /// Billing position: what of the accrued fee has been invoiced and paid.
    /// Accrual alone says what the manager earned, not what they collected.
    pub fees: FeePosition,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountStatement {
    pub fund: Fund,
    pub account: ManagedAccount,
    pub entries: Vec<FundAccountingEntry>,
    pub summary: InvestorSummary,
}

/// Fold an account's ledger into its attribution summary. Pure — unit-tested
/// without a database. `fees` is the account's billing position, which the
/// caller loads separately (the ledger records what was earned; the invoice and
/// payment tables record what was billed and collected).
pub fn summarize_account(
    account: &ManagedAccount,
    entries: &[FundAccountingEntry],
    fees: FeePosition,
) -> InvestorSummary {
    use rust_decimal::prelude::ToPrimitive;
    let z = rust_decimal::Decimal::ZERO;
    let mut cumulative = 1.0f64;
    for e in entries {
        let twr = crate::funds::accounting::time_weighted_return(
            e.start_equity_usd,
            e.end_equity_usd,
            e.cash_in_usd,
            e.cash_out_usd,
        );
        cumulative *= 1.0 + twr.to_f64().unwrap_or(0.0);
    }
    InvestorSummary {
        managed_account_id: account.managed_account_id,
        client_user_id: account.client_user_id,
        alias: account.alias.clone(),
        status: account.status.clone(),
        periods: entries.len(),
        first_period_start: entries.first().map(|e| e.period_start),
        last_period_end: entries.last().map(|e| e.period_end),
        latest_equity_usd: entries.last().map(|e| e.end_equity_usd).unwrap_or(z),
        net_contributions_usd: entries
            .iter()
            .map(|e| e.cash_in_usd - e.cash_out_usd)
            .sum(),
        total_pnl_usd: entries.iter().map(|e| e.pnl_usd).sum(),
        total_mgmt_fee_usd: entries.iter().map(|e| e.mgmt_fee_usd).sum(),
        total_perf_fee_usd: entries.iter().map(|e| e.perf_fee_usd).sum(),
        high_water_mark_usd: entries
            .iter()
            .map(|e| e.hwm_usd)
            .max()
            .unwrap_or(z),
        cumulative_twr_pct: (cumulative - 1.0) * 100.0,
        fees,
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FundPerformance {
    pub fund_id: Uuid,
    pub aum_usd: rust_decimal::Decimal,
    pub total_pnl_usd: rust_decimal::Decimal,
    pub total_mgmt_fee_usd: rust_decimal::Decimal,
    pub total_perf_fee_usd: rust_decimal::Decimal,
    pub active_clients: i64,
}

#[derive(Clone)]
pub struct FundService {
    pool: PgPool,
}

impl FundService {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    // ── Fund CRUD (manager-owned) ─────────────────────────────────────────
    pub async fn create_fund(&self, manager_user_id: Uuid, req: NewFund) -> Result<Fund, FundError> {
        if req.name.trim().is_empty() {
            return Err(FundError::Invalid("fund name is required".into()));
        }
        if !req.adviser_attestation {
            return Err(FundError::Invalid(
                "adviser_attestation is required to create a fund (the manager is the legal principal)".into(),
            ));
        }
        if req.base_fee_bps < 0 || req.perf_fee_bps < 0 || req.perf_fee_bps > 5000 {
            return Err(FundError::Invalid("fee bps out of range".into()));
        }
        let row = sqlx::query_as::<_, Fund>(
            r#"
            INSERT INTO funds (manager_user_id, org_id, name, description,
                               adviser_attestation, base_fee_bps, perf_fee_bps)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING *
            "#,
        )
        .bind(manager_user_id)
        .bind(req.org_id)
        .bind(req.name.trim())
        .bind(req.description.as_deref().map(str::trim))
        .bind(req.adviser_attestation)
        .bind(req.base_fee_bps)
        .bind(req.perf_fee_bps)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        Ok(row)
    }

    pub async fn list_funds(&self, manager_user_id: Uuid) -> Result<Vec<Fund>, FundError> {
        sqlx::query_as::<_, Fund>(
            "SELECT * FROM funds WHERE manager_user_id = $1 AND status <> 'closed' ORDER BY created_at DESC",
        )
        .bind(manager_user_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))
    }

    /// Fetch a fund, enforcing that `manager_user_id` owns it.
    pub async fn get_fund_owned(&self, manager_user_id: Uuid, fund_id: Uuid) -> Result<Fund, FundError> {
        let row = sqlx::query_as::<_, Fund>("SELECT * FROM funds WHERE fund_id = $1")
            .bind(fund_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| FundError::Invalid(e.to_string()))?
            .ok_or(FundError::FundNotFound)?;
        if row.manager_user_id != manager_user_id {
            return Err(FundError::NotAuthorized);
        }
        Ok(row)
    }

    // ── Managed accounts ──────────────────────────────────────────────────
    /// Manager invites a client. Created in `pending_consent` — NOT tradeable
    /// until the client grants consent via `grant_consent` + the manager
    /// `activate`s it.
    pub async fn add_managed_account(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        req: NewManagedAccount,
    ) -> Result<ManagedAccount, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?; // ownership gate
        let row = sqlx::query_as::<_, ManagedAccount>(
            r#"
            INSERT INTO managed_accounts (fund_id, client_user_id, alias, allocation_target_usd)
            VALUES ($1, $2, $3, COALESCE($4, 0))
            RETURNING *
            "#,
        )
        .bind(fund_id)
        .bind(req.client_user_id)
        .bind(req.alias.as_deref().map(str::trim))
        .bind(req.allocation_target_usd)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        Ok(row)
    }

    pub async fn list_managed_accounts(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
    ) -> Result<Vec<ManagedAccount>, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        sqlx::query_as::<_, ManagedAccount>(
            "SELECT * FROM managed_accounts WHERE fund_id = $1 ORDER BY created_at DESC",
        )
        .bind(fund_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))
    }

    /// CLIENT grants scoped, revocable consent on their own managed account.
    /// Rejects any scope that does not explicitly disable withdrawals.
    pub async fn grant_consent(
        &self,
        client_user_id: Uuid,
        managed_account_id: Uuid,
        grant: ConsentGrant,
    ) -> Result<ManagedAccount, FundError> {
        // withdrawal must be explicitly disabled in the consent scope.
        let allows_withdrawal = grant
            .scope
            .get("allow_withdrawal")
            .and_then(Value::as_bool)
            .unwrap_or(true); // absent/ambiguous = treat as unsafe → reject
        if allows_withdrawal {
            return Err(FundError::ConsentAllowsWithdrawal);
        }
        let acct = self.get_account(managed_account_id).await?;
        if acct.client_user_id != client_user_id {
            return Err(FundError::NotAuthorized); // only the client consents
        }
        let row = sqlx::query_as::<_, ManagedAccount>(
            r#"
            UPDATE managed_accounts
            SET client_credential_id = $2,
                consent_scope = $3,
                consent_granted_at = NOW(),
                revoked_at = NULL,
                updated_at = NOW()
            WHERE managed_account_id = $1
            RETURNING *
            "#,
        )
        .bind(managed_account_id)
        .bind(grant.client_credential_id)
        .bind(grant.scope)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        Ok(row)
    }

    /// Manager activates a consented account → it becomes tradeable. The DB
    /// CHECK (managed_active_requires_consent) is the backstop; we check here too.
    pub async fn activate(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        managed_account_id: Uuid,
    ) -> Result<ManagedAccount, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        let acct = self.get_account(managed_account_id).await?;
        if acct.fund_id != fund_id {
            return Err(FundError::AccountNotFound);
        }
        if acct.consent_granted_at.is_none() {
            return Err(FundError::ConsentMissing);
        }
        let row = sqlx::query_as::<_, ManagedAccount>(
            "UPDATE managed_accounts SET status='active', updated_at=NOW() \
             WHERE managed_account_id=$1 RETURNING *",
        )
        .bind(managed_account_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        Ok(row)
    }

    /// Revoke: either the client (their account) or the manager (their fund)
    /// may revoke. Instantly marks the account non-tradeable.
    pub async fn revoke(
        &self,
        caller_user_id: Uuid,
        managed_account_id: Uuid,
    ) -> Result<ManagedAccount, FundError> {
        let acct = self.get_account(managed_account_id).await?;
        let is_client = acct.client_user_id == caller_user_id;
        let is_manager = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM funds WHERE fund_id=$1 AND manager_user_id=$2)",
        )
        .bind(acct.fund_id)
        .bind(caller_user_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        if !is_client && !is_manager {
            return Err(FundError::NotAuthorized);
        }
        let row = sqlx::query_as::<_, ManagedAccount>(
            "UPDATE managed_accounts SET status='revoked', revoked_at=NOW(), updated_at=NOW() \
             WHERE managed_account_id=$1 RETURNING *",
        )
        .bind(managed_account_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        Ok(row)
    }

    // ── Strategy deployment ───────────────────────────────────────────────
    /// Create a deployment of a VALIDATED strategy across the given managed
    /// accounts. Validates: caller owns the fund; strategy is in the deployable
    /// allow-list; every target account belongs to the fund AND is active +
    /// consented (we refuse to deploy onto a non-tradeable account). Returns the
    /// persisted deployment plus the resolved per-account bot specs the caller
    /// instantiates via the canonical bot-creation path.
    pub async fn create_deployment(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        req: NewDeployment,
        created_by: Option<Uuid>,
    ) -> Result<(FundDeployment, Vec<AccountBotSpec>), FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;

        if !crate::funds::strategies::is_deployable(&req.strategy_kind) {
            return Err(FundError::Invalid(format!(
                "strategy '{}' is not in the validated deployable set",
                req.strategy_kind
            )));
        }
        if req.timeframe != "1h" || req.broker != "binance_spot" {
            return Err(FundError::Invalid(
                "validated fund presets require 1h Binance spot execution".into(),
            ));
        }
        if req.target_account_ids.is_empty() {
            return Err(FundError::Invalid("no target accounts".into()));
        }
        match req.per_account_sizing.as_str() {
            "equal" | "by_aum" | "by_risk" => {}
            other => return Err(FundError::Invalid(format!("bad sizing '{other}'"))),
        }

        let indicator_config =
            crate::funds::strategies::build_indicator_config(&req.strategy_kind, &req.shared_params)
                .map_err(FundError::Invalid)?;

        // Resolve + validate every target account; build its bot spec.
        let mut specs = Vec::with_capacity(req.target_account_ids.len());
        for acct_id in &req.target_account_ids {
            let acct = self.get_account(*acct_id).await?;
            if acct.fund_id != fund_id {
                return Err(FundError::Invalid(format!(
                    "account {acct_id} is not in this fund"
                )));
            }
            if acct.status != "active" || acct.consent_granted_at.is_none() {
                return Err(FundError::Invalid(format!(
                    "account {acct_id} is not active+consented (status={})",
                    acct.status
                )));
            }
            let cred = acct.client_credential_id.ok_or_else(|| {
                FundError::Invalid(format!("account {acct_id} has no bound credential"))
            })?;
            // by_aum sizing caps each bot to the account's allocation; refuse to
            // deploy if an account has no allocation set (it would silently fall
            // back to sizing against the client's whole wallet).
            if req.per_account_sizing == "by_aum"
                && acct.allocation_target_usd <= rust_decimal::Decimal::ZERO
            {
                return Err(FundError::Invalid(format!(
                    "account {acct_id} has no allocation_target_usd; required for by_aum sizing"
                )));
            }
            specs.push(AccountBotSpec {
                managed_account_id: acct.managed_account_id,
                client_user_id: acct.client_user_id,
                client_credential_id: cred,
                allocation_target_usd: acct.allocation_target_usd,
                indicator_config: indicator_config.clone(),
            });
        }

        let row = sqlx::query_as::<_, FundDeployment>(
            r#"
            INSERT INTO fund_strategy_deployments
                (fund_id, strategy_kind, shared_params, target_account_ids, per_account_sizing, created_by)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING *
            "#,
        )
        .bind(fund_id)
        .bind(&req.strategy_kind)
        .bind(&req.shared_params)
        .bind(&req.target_account_ids)
        .bind(&req.per_account_sizing)
        .bind(created_by)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;

        Ok((row, specs))
    }

    // ── Fee accounting ────────────────────────────────────────────────────
    /// Record one accounting period for a managed account: compute TWR + fees
    /// (per-client high-water mark), append an immutable ledger row. The manager
    /// supplies the period's equity + client cash flows (sourced from the bot's
    /// equity curve / deposit records). Returns the persisted entry.
    pub async fn record_period(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        managed_account_id: Uuid,
        period_start: DateTime<Utc>,
        period_end: DateTime<Utc>,
        start_equity: rust_decimal::Decimal,
        end_equity: rust_decimal::Decimal,
        cash_in: rust_decimal::Decimal,
        cash_out: rust_decimal::Decimal,
    ) -> Result<FundAccountingEntry, FundError> {
        let fund = self.get_fund_owned(manager_user_id, fund_id).await?;
        let acct = self.get_account(managed_account_id).await?;
        if acct.fund_id != fund_id {
            return Err(FundError::AccountNotFound);
        }
        if period_end < period_start {
            return Err(FundError::Invalid("period_end before period_start".into()));
        }

        // Read-then-write on the high-water mark, so it must be serialized per
        // account. Two concurrent calls would otherwise both read the same
        // prior HWM and both charge a performance fee on the same profit.
        // Transaction-scoped, so the lock releases on commit or rollback.
        let mut tx = self.pool.begin().await.map_err(map_db_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(managed_account_id)
            .execute(&mut *tx)
            .await
            .map_err(map_db_err)?;

        // Recording the same client-period twice double-charges. The unique
        // index is the real guard (it holds even against a caller that bypasses
        // this service); this check just turns the violation into a clean 409
        // instead of a constraint error, and is cheap under the lock we hold.
        let already: Option<Uuid> = sqlx::query_scalar(
            "SELECT entry_id FROM fund_accounting \
             WHERE managed_account_id = $1 AND period_start = $2 AND period_end = $3",
        )
        .bind(managed_account_id)
        .bind(period_start)
        .bind(period_end)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db_err)?;
        if already.is_some() {
            return Err(FundError::DuplicatePeriod);
        }

        // Prior HWM = the max hwm_usd recorded for this account so far (0 if none).
        let prior_hwm: rust_decimal::Decimal = sqlx::query_scalar::<_, Option<rust_decimal::Decimal>>(
            "SELECT MAX(hwm_usd) FROM fund_accounting WHERE managed_account_id = $1",
        )
        .bind(managed_account_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db_err)?
        .unwrap_or(rust_decimal::Decimal::ZERO);

        let period_days = (period_end - period_start).num_seconds() as f64 / 86_400.0;
        let result = crate::funds::accounting::compute_period(&crate::funds::accounting::PeriodInput {
            start_equity,
            end_equity,
            cash_in,
            cash_out,
            prior_hwm,
            base_fee_bps: fund.base_fee_bps as i64,
            perf_fee_bps: fund.perf_fee_bps as i64,
            period_days,
        });

        let row = sqlx::query_as::<_, FundAccountingEntry>(
            r#"
            INSERT INTO fund_accounting
                (fund_id, managed_account_id, period_start, period_end,
                 start_equity_usd, end_equity_usd, pnl_usd, hwm_usd,
                 cash_in_usd, cash_out_usd, mgmt_fee_usd, perf_fee_usd)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            RETURNING *
            "#,
        )
        .bind(fund_id)
        .bind(managed_account_id)
        .bind(period_start)
        .bind(period_end)
        .bind(start_equity)
        .bind(end_equity)
        .bind(result.gross_pnl)
        .bind(result.new_hwm)
        .bind(cash_in)
        .bind(cash_out)
        .bind(result.mgmt_fee)
        .bind(result.perf_fee)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db_err)?;

        tx.commit().await.map_err(map_db_err)?;
        Ok(row)
    }

    // ── Fee settlement: accrue → invoice → settle ─────────────────────────
    //
    // The platform is the system of record, NOT the payment rail. Client
    // credentials are withdrawal-disabled by hard gate and the platform never
    // custodies or remits client money — recording a payment states that a
    // settlement happened between client and manager, off this platform.

    /// The raw fee ledger for one account, oldest first.
    pub async fn account_ledger(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        managed_account_id: Uuid,
    ) -> Result<Vec<FundAccountingEntry>, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        let account = self.get_account(managed_account_id).await?;
        if account.fund_id != fund_id {
            return Err(FundError::AccountNotFound);
        }
        sqlx::query_as::<_, FundAccountingEntry>(
            "SELECT * FROM fund_accounting WHERE managed_account_id = $1 ORDER BY period_start ASC",
        )
        .bind(managed_account_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_db_err)
    }

    /// Accrued fees not yet on any invoice — including ones on a VOID invoice,
    /// which stay billed. Voiding does not release an accrual for rebilling;
    /// correcting a bad invoice is a deliberate adjustment, not a silent
    /// re-invoice of the same periods.
    async fn uninvoiced_entries(
        &self,
        managed_account_id: Uuid,
        executor: &mut sqlx::PgConnection,
    ) -> Result<Vec<FundAccountingEntry>, FundError> {
        sqlx::query_as::<_, FundAccountingEntry>(
            r#"
            SELECT a.* FROM fund_accounting a
            LEFT JOIN fund_fee_invoice_lines l ON l.entry_id = a.entry_id
            WHERE a.managed_account_id = $1 AND l.line_id IS NULL
            ORDER BY a.period_start ASC
            "#,
        )
        .bind(managed_account_id)
        .fetch_all(executor)
        .await
        .map_err(map_db_err)
    }

    /// Raise an invoice for everything accrued and not yet billed on one
    /// account. Idempotent in the sense that matters: each accrual can only be
    /// billed once (`UNIQUE(fund_fee_invoice_lines.entry_id)`), so calling this
    /// twice in a row raises one invoice and then fails with `NothingToInvoice`.
    pub async fn issue_invoice(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        managed_account_id: Uuid,
        notes: Option<String>,
    ) -> Result<InvoiceDetail, FundError> {
        let fund = self.get_fund_owned(manager_user_id, fund_id).await?;
        let account = self.get_account(managed_account_id).await?;
        if account.fund_id != fund_id {
            return Err(FundError::AccountNotFound);
        }

        let mut tx = self.pool.begin().await.map_err(map_db_err)?;
        // Serialize with any concurrent invoice for this account, so two calls
        // cannot both read the same uninvoiced set.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(managed_account_id)
            .execute(&mut *tx)
            .await
            .map_err(map_db_err)?;

        let entries = self.uninvoiced_entries(managed_account_id, &mut tx).await?;
        let draft = crate::funds::settlement::build_invoice_draft(
            &entries,
            platform_fee_bps_for_manager(&fund),
        )
        .ok_or(FundError::NothingToInvoice)?;

        let invoice = sqlx::query_as::<_, FeeInvoice>(
            r#"
            INSERT INTO fund_fee_invoices
                (fund_id, managed_account_id, period_start, period_end,
                 mgmt_fee_usd, perf_fee_usd, total_fee_usd,
                 platform_fee_bps, platform_fee_usd, notes)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            RETURNING *
            "#,
        )
        .bind(fund_id)
        .bind(managed_account_id)
        .bind(draft.period_start)
        .bind(draft.period_end)
        .bind(draft.mgmt_fee_usd)
        .bind(draft.perf_fee_usd)
        .bind(draft.total_fee_usd)
        .bind(draft.platform_fee_bps)
        .bind(draft.platform_fee_usd)
        .bind(notes.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db_err)?;

        for entry in &entries {
            sqlx::query(
                r#"
                INSERT INTO fund_fee_invoice_lines
                    (invoice_id, entry_id, period_start, period_end, mgmt_fee_usd, perf_fee_usd)
                VALUES ($1,$2,$3,$4,$5,$6)
                "#,
            )
            .bind(invoice.invoice_id)
            .bind(entry.entry_id)
            .bind(entry.period_start)
            .bind(entry.period_end)
            .bind(entry.mgmt_fee_usd)
            .bind(entry.perf_fee_usd)
            .execute(&mut *tx)
            .await
            .map_err(map_db_err)?;
        }

        let lines = sqlx::query_as::<_, FeeInvoiceLine>(
            "SELECT * FROM fund_fee_invoice_lines WHERE invoice_id = $1 ORDER BY period_start ASC",
        )
        .bind(invoice.invoice_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_db_err)?;

        tx.commit().await.map_err(map_db_err)?;

        let state = crate::funds::settlement::settlement_state(invoice.total_fee_usd, &[]);
        Ok(InvoiceDetail {
            invoice,
            lines,
            payments: Vec::new(),
            paid_usd: state.paid_usd,
            outstanding_usd: state.outstanding_usd,
            overpaid_usd: state.overpaid_usd,
        })
    }

    pub async fn list_invoices(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        managed_account_id: Option<Uuid>,
    ) -> Result<Vec<FeeInvoice>, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        match managed_account_id {
            Some(account_id) => sqlx::query_as::<_, FeeInvoice>(
                "SELECT * FROM fund_fee_invoices \
                 WHERE fund_id = $1 AND managed_account_id = $2 ORDER BY issued_at DESC",
            )
            .bind(fund_id)
            .bind(account_id)
            .fetch_all(&self.pool)
            .await
            .map_err(map_db_err),
            None => sqlx::query_as::<_, FeeInvoice>(
                "SELECT * FROM fund_fee_invoices WHERE fund_id = $1 ORDER BY issued_at DESC",
            )
            .bind(fund_id)
            .fetch_all(&self.pool)
            .await
            .map_err(map_db_err),
        }
    }

    pub async fn invoice_detail(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        invoice_id: Uuid,
    ) -> Result<InvoiceDetail, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        let invoice = self.get_invoice_in_fund(fund_id, invoice_id).await?;
        let lines = sqlx::query_as::<_, FeeInvoiceLine>(
            "SELECT * FROM fund_fee_invoice_lines WHERE invoice_id = $1 ORDER BY period_start ASC",
        )
        .bind(invoice_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_db_err)?;
        let payments = sqlx::query_as::<_, FeePayment>(
            "SELECT * FROM fund_fee_payments WHERE invoice_id = $1 ORDER BY settled_at ASC",
        )
        .bind(invoice_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_db_err)?;

        let amounts: Vec<rust_decimal::Decimal> = payments.iter().map(|p| p.amount_usd).collect();
        let state = crate::funds::settlement::settlement_state(invoice.total_fee_usd, &amounts);
        Ok(InvoiceDetail {
            invoice,
            lines,
            payments,
            paid_usd: state.paid_usd,
            outstanding_usd: state.outstanding_usd,
            overpaid_usd: state.overpaid_usd,
        })
    }

    /// Record that the client settled (part of) an invoice with the manager,
    /// off this platform. Appends a payment and flips the invoice to 'settled'
    /// once the recorded payments cover it.
    pub async fn record_payment(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        invoice_id: Uuid,
        req: NewPayment,
    ) -> Result<InvoiceDetail, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;

        let method = req.method.trim().to_ascii_lowercase();
        if !PAYMENT_METHODS.contains(&method.as_str()) {
            return Err(FundError::Invalid(format!(
                "unknown payment method '{method}' (expected one of {PAYMENT_METHODS:?})"
            )));
        }
        if req.amount_usd.is_zero() {
            return Err(FundError::Invalid("payment amount must be non-zero".into()));
        }
        // Only an explicit adjustment may reduce a balance. A plain payment
        // going negative is far more likely a sign error than an intent.
        if req.amount_usd < rust_decimal::Decimal::ZERO && method != "adjustment" {
            return Err(FundError::Invalid(
                "a negative amount must use method 'adjustment'".into(),
            ));
        }

        let mut tx = self.pool.begin().await.map_err(map_db_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(invoice_id)
            .execute(&mut *tx)
            .await
            .map_err(map_db_err)?;

        let invoice = sqlx::query_as::<_, FeeInvoice>(
            "SELECT * FROM fund_fee_invoices WHERE invoice_id = $1 AND fund_id = $2",
        )
        .bind(invoice_id)
        .bind(fund_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db_err)?
        .ok_or(FundError::InvoiceNotFound)?;

        // A voided invoice is not a bill. An already-settled one may still take
        // an 'adjustment' (a correction that reopens it), but not a new payment.
        if invoice.status == "void" || (invoice.status == "settled" && method != "adjustment") {
            return Err(FundError::InvoiceNotOpen);
        }

        sqlx::query(
            r#"
            INSERT INTO fund_fee_payments
                (invoice_id, fund_id, managed_account_id, amount_usd, method,
                 external_ref, notes, recorded_by, settled_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8, COALESCE($9, NOW()))
            "#,
        )
        .bind(invoice_id)
        .bind(fund_id)
        .bind(invoice.managed_account_id)
        .bind(req.amount_usd)
        .bind(&method)
        .bind(req.external_ref.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .bind(req.notes.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .bind(manager_user_id)
        .bind(req.settled_at)
        .execute(&mut *tx)
        .await
        .map_err(map_db_err)?;

        let amounts: Vec<rust_decimal::Decimal> = sqlx::query_scalar(
            "SELECT amount_usd FROM fund_fee_payments WHERE invoice_id = $1",
        )
        .bind(invoice_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_db_err)?;

        // An adjustment can push a settled invoice back under its total, so the
        // status is recomputed from the payments rather than latched forward.
        let state = crate::funds::settlement::settlement_state(invoice.total_fee_usd, &amounts);
        let next_status = if state.is_fully_paid { "settled" } else { "issued" };
        sqlx::query(
            "UPDATE fund_fee_invoices SET status = $2, updated_at = NOW() WHERE invoice_id = $1",
        )
        .bind(invoice_id)
        .bind(next_status)
        .execute(&mut *tx)
        .await
        .map_err(map_db_err)?;

        tx.commit().await.map_err(map_db_err)?;
        self.invoice_detail(manager_user_id, fund_id, invoice_id).await
    }

    /// Void an invoice raised in error. The covered accruals stay billed — see
    /// `uninvoiced_entries`. Payments already recorded against it are kept, so
    /// the mistake and its correction both remain visible.
    pub async fn void_invoice(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        invoice_id: Uuid,
        reason: Option<String>,
    ) -> Result<FeeInvoice, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        let invoice = self.get_invoice_in_fund(fund_id, invoice_id).await?;
        if invoice.status == "void" {
            return Err(FundError::InvoiceNotOpen);
        }
        sqlx::query_as::<_, FeeInvoice>(
            r#"
            UPDATE fund_fee_invoices
            SET status = 'void',
                voided_at = NOW(),
                updated_at = NOW(),
                notes = COALESCE($2, notes)
            WHERE invoice_id = $1
            RETURNING *
            "#,
        )
        .bind(invoice_id)
        .bind(reason.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .fetch_one(&self.pool)
        .await
        .map_err(map_db_err)
    }

    /// Accrued → uninvoiced / invoiced → paid / outstanding, for one account.
    async fn fee_position(&self, managed_account_id: Uuid) -> Result<FeePosition, FundError> {
        let z = rust_decimal::Decimal::ZERO;

        let accrued: Option<rust_decimal::Decimal> = sqlx::query_scalar(
            "SELECT SUM(mgmt_fee_usd + perf_fee_usd) FROM fund_accounting \
             WHERE managed_account_id = $1",
        )
        .bind(managed_account_id)
        .fetch_one(&self.pool)
        .await
        .map_err(map_db_err)?;

        let uninvoiced: Option<rust_decimal::Decimal> = sqlx::query_scalar(
            r#"
            SELECT SUM(a.mgmt_fee_usd + a.perf_fee_usd) FROM fund_accounting a
            LEFT JOIN fund_fee_invoice_lines l ON l.entry_id = a.entry_id
            WHERE a.managed_account_id = $1 AND l.line_id IS NULL
            "#,
        )
        .bind(managed_account_id)
        .fetch_one(&self.pool)
        .await
        .map_err(map_db_err)?;

        // Per-invoice so an overpayment on one cannot mask arrears on another.
        let rows: Vec<(rust_decimal::Decimal, Option<rust_decimal::Decimal>, String)> =
            sqlx::query_as(
                r#"
                SELECT i.total_fee_usd,
                       (SELECT SUM(p.amount_usd) FROM fund_fee_payments p
                         WHERE p.invoice_id = i.invoice_id),
                       i.status
                FROM fund_fee_invoices i
                WHERE i.managed_account_id = $1 AND i.status <> 'void'
                "#,
            )
            .bind(managed_account_id)
            .fetch_all(&self.pool)
            .await
            .map_err(map_db_err)?;

        let mut position = FeePosition {
            accrued_usd: accrued.unwrap_or(z),
            uninvoiced_usd: uninvoiced.unwrap_or(z),
            ..Default::default()
        };
        for (total, paid, status) in rows {
            let state = crate::funds::settlement::settlement_state(
                total,
                &[paid.unwrap_or(z)],
            );
            position.invoiced_usd += state.invoiced_usd;
            position.paid_usd += state.paid_usd;
            position.outstanding_usd += state.outstanding_usd;
            if status == "issued" {
                position.open_invoices += 1;
            }
        }
        Ok(position)
    }

    async fn get_invoice_in_fund(
        &self,
        fund_id: Uuid,
        invoice_id: Uuid,
    ) -> Result<FeeInvoice, FundError> {
        sqlx::query_as::<_, FeeInvoice>(
            "SELECT * FROM fund_fee_invoices WHERE invoice_id = $1 AND fund_id = $2",
        )
        .bind(invoice_id)
        .bind(fund_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_db_err)?
        .ok_or(FundError::InvoiceNotFound)
    }

    /// Aggregate fund performance for the manager dashboard: total AUM (latest
    /// end-equity per account), total P&L, total fees, client count.
    pub async fn fund_performance(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
    ) -> Result<FundPerformance, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        // Total fees + realized pnl from the ledger.
        let (pnl, mgmt, perf): (
            Option<rust_decimal::Decimal>,
            Option<rust_decimal::Decimal>,
            Option<rust_decimal::Decimal>,
        ) = sqlx::query_as(
            "SELECT SUM(pnl_usd), SUM(mgmt_fee_usd), SUM(perf_fee_usd) \
             FROM fund_accounting WHERE fund_id = $1",
        )
        .bind(fund_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        // AUM = sum over accounts of the most-recent end-equity.
        let aum: Option<rust_decimal::Decimal> = sqlx::query_scalar(
            r#"
            SELECT SUM(latest.end_equity_usd) FROM (
                SELECT DISTINCT ON (managed_account_id) end_equity_usd
                FROM fund_accounting
                WHERE fund_id = $1
                ORDER BY managed_account_id, period_end DESC
            ) latest
            "#,
        )
        .bind(fund_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        let clients: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM managed_accounts WHERE fund_id = $1 AND status = 'active'",
        )
        .bind(fund_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        let z = rust_decimal::Decimal::ZERO;
        Ok(FundPerformance {
            fund_id,
            aum_usd: aum.unwrap_or(z),
            total_pnl_usd: pnl.unwrap_or(z),
            total_mgmt_fee_usd: mgmt.unwrap_or(z),
            total_perf_fee_usd: perf.unwrap_or(z),
            active_clients: clients,
        })
    }

    /// Per-investor P&L attribution for the whole fund: one row per managed
    /// account with latest equity, contributions, ledgered P&L, accrued fees
    /// and cumulative time-weighted return (compounded over the account's
    /// recorded periods — flows never count as performance).
    pub async fn investor_summaries(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
    ) -> Result<Vec<InvestorSummary>, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        let accounts: Vec<ManagedAccount> = sqlx::query_as(
            "SELECT * FROM managed_accounts WHERE fund_id = $1 ORDER BY created_at ASC",
        )
        .bind(fund_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;

        let mut summaries = Vec::with_capacity(accounts.len());
        for account in accounts {
            let entries: Vec<FundAccountingEntry> = sqlx::query_as(
                "SELECT * FROM fund_accounting WHERE managed_account_id = $1 ORDER BY period_start ASC",
            )
            .bind(account.managed_account_id)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| FundError::Invalid(e.to_string()))?;
            let fees = self.fee_position(account.managed_account_id).await?;
            summaries.push(summarize_account(&account, &entries, fees));
        }
        Ok(summaries)
    }

    /// One investor's full statement: every ledgered period plus the summary.
    pub async fn account_statement(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
        managed_account_id: Uuid,
    ) -> Result<AccountStatement, FundError> {
        let fund = self.get_fund_owned(manager_user_id, fund_id).await?;
        let account = self.get_account(managed_account_id).await?;
        if account.fund_id != fund_id {
            return Err(FundError::AccountNotFound);
        }
        let entries: Vec<FundAccountingEntry> = sqlx::query_as(
            "SELECT * FROM fund_accounting WHERE managed_account_id = $1 ORDER BY period_start ASC",
        )
        .bind(managed_account_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?;
        let fees = self.fee_position(managed_account_id).await?;
        let summary = summarize_account(&account, &entries, fees);
        Ok(AccountStatement {
            fund,
            account,
            entries,
            summary,
        })
    }

    pub async fn list_deployments(
        &self,
        manager_user_id: Uuid,
        fund_id: Uuid,
    ) -> Result<Vec<FundDeployment>, FundError> {
        self.get_fund_owned(manager_user_id, fund_id).await?;
        sqlx::query_as::<_, FundDeployment>(
            "SELECT * FROM fund_strategy_deployments WHERE fund_id = $1 ORDER BY created_at DESC",
        )
        .bind(fund_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))
    }

    async fn get_account(&self, managed_account_id: Uuid) -> Result<ManagedAccount, FundError> {
        sqlx::query_as::<_, ManagedAccount>(
            "SELECT * FROM managed_accounts WHERE managed_account_id = $1",
        )
        .bind(managed_account_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| FundError::Invalid(e.to_string()))?
        .ok_or(FundError::AccountNotFound)
    }
}
