-- Fund tier → asset-manager product (Phase 1: data model).
--
-- One manager operates validated strategies across multiple CLIENT accounts.
-- Design: docs/FUND_TIER_ASSET_MANAGER_DESIGN.md
--
-- Load-bearing safety properties encoded here:
--   * The MANAGER (manager_user_id) is the legal principal. The platform never
--     takes custody — client funds stay in the client's own exchange account,
--     reached via the client's own (trade-only, non-withdrawal) credential.
--   * Delegation is explicit + scoped + revocable: a managed_account is not
--     tradeable until status='active' AND consent_granted_at IS NOT NULL.
--   * Fee accounting is an append-only ledger (no UPDATE/DELETE of history).
--
-- Postgres-resident. References users(id) and organizations(org_id). Does NOT
-- FK to trading_bots (Cassandra) — same convention as bot_desk_assignments.

-- ── Fund: a manager's book ────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS funds (
    fund_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    manager_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    org_id UUID REFERENCES organizations(org_id) ON DELETE SET NULL,
    name TEXT NOT NULL,
    description TEXT,
    status TEXT NOT NULL DEFAULT 'active',          -- active | paused | closed
    -- Manager attests they hold any required investment-adviser / asset-manager
    -- license. The platform is tooling; the manager is the registered principal.
    adviser_attestation BOOLEAN NOT NULL DEFAULT FALSE,
    base_fee_bps INTEGER NOT NULL DEFAULT 0,         -- annual mgmt fee on AUM (100 = 1%/yr)
    perf_fee_bps INTEGER NOT NULL DEFAULT 0,         -- performance fee on profit (2000 = 20%)
    hwm_mode TEXT NOT NULL DEFAULT 'per_client',     -- per_client | none
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT funds_name_not_blank CHECK (length(trim(name)) > 0),
    CONSTRAINT funds_status_valid CHECK (status IN ('active','paused','closed')),
    CONSTRAINT funds_hwm_valid CHECK (hwm_mode IN ('per_client','none')),
    CONSTRAINT funds_fees_nonneg CHECK (base_fee_bps >= 0 AND perf_fee_bps >= 0),
    -- perf fee above 50% is almost certainly a mistake / abusive; cap it.
    CONSTRAINT funds_perf_fee_sane CHECK (perf_fee_bps <= 5000)
);

CREATE INDEX IF NOT EXISTS idx_funds_manager_active
    ON funds(manager_user_id) WHERE status = 'active';

-- ── Managed account: a client account under a fund ────────────────────────
CREATE TABLE IF NOT EXISTS managed_accounts (
    managed_account_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
    client_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    -- The client's OWN exchange credential (trade-enabled, withdrawal-DISABLED).
    -- No FK: credentials live in Cassandra. The API layer MUST verify the key
    -- has no withdrawal scope before activating (see design §2).
    client_credential_id UUID,
    alias TEXT,                                      -- manager-facing label
    allocation_target_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending_consent',  -- pending_consent | active | paused | revoked
    -- Client's explicit, revocable opt-in. Tradeable ONLY when active + consented.
    consent_granted_at TIMESTAMPTZ,
    consent_scope JSONB,                             -- {symbols, max_position_usd, max_leverage, allow_withdrawal:false}
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT managed_status_valid
        CHECK (status IN ('pending_consent','active','paused','revoked')),
    CONSTRAINT managed_alloc_nonneg CHECK (allocation_target_usd >= 0),
    -- Cannot be 'active' without recorded client consent. Enforces the
    -- "no trading without explicit opt-in" invariant at the DB level.
    CONSTRAINT managed_active_requires_consent
        CHECK (status <> 'active' OR consent_granted_at IS NOT NULL),
    -- A client appears at most once per fund.
    CONSTRAINT uq_managed_fund_client UNIQUE (fund_id, client_user_id)
);

CREATE INDEX IF NOT EXISTS idx_managed_fund_status
    ON managed_accounts(fund_id, status);
CREATE INDEX IF NOT EXISTS idx_managed_client
    ON managed_accounts(client_user_id);

-- ── Strategy deployment: one validated strategy across N managed accounts ──
CREATE TABLE IF NOT EXISTS fund_strategy_deployments (
    deployment_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
    -- One of the VALIDATED defensive strategies (see saved_results/STRATEGY_REGISTRY.md).
    strategy_kind TEXT NOT NULL,
    shared_params JSONB NOT NULL DEFAULT '{}'::jsonb, -- the validated config
    target_account_ids UUID[] NOT NULL DEFAULT '{}',
    per_account_sizing TEXT NOT NULL DEFAULT 'by_aum', -- equal | by_aum | by_risk
    status TEXT NOT NULL DEFAULT 'active',            -- active | paused | stopped
    created_by UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT deploy_sizing_valid
        CHECK (per_account_sizing IN ('equal','by_aum','by_risk')),
    CONSTRAINT deploy_status_valid
        CHECK (status IN ('active','paused','stopped')),
    CONSTRAINT deploy_kind_not_blank CHECK (length(trim(strategy_kind)) > 0)
);

CREATE INDEX IF NOT EXISTS idx_deploy_fund_status
    ON fund_strategy_deployments(fund_id, status);

-- ── Fund accounting: append-only fee/P&L ledger, per client per period ─────
CREATE TABLE IF NOT EXISTS fund_accounting (
    entry_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
    managed_account_id UUID NOT NULL REFERENCES managed_accounts(managed_account_id) ON DELETE CASCADE,
    period_start TIMESTAMPTZ NOT NULL,
    period_end TIMESTAMPTZ NOT NULL,
    start_equity_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    end_equity_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    pnl_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    hwm_usd NUMERIC(20,2) NOT NULL DEFAULT 0,         -- high-water mark at period end
    -- Client cash flows in the period — required for correct time-weighted return.
    cash_in_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    cash_out_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    mgmt_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    perf_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT acct_period_ordered CHECK (period_end >= period_start)
);

CREATE INDEX IF NOT EXISTS idx_acct_fund_period
    ON fund_accounting(fund_id, period_end);
CREATE INDEX IF NOT EXISTS idx_acct_account_period
    ON fund_accounting(managed_account_id, period_end);
