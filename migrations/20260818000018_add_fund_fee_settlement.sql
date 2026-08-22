-- Fund fee settlement — turning accrued fees into billed, settled fees.
--
-- Mirror of the CREATEs in src/database/mod.rs::initialize_postgres_schema
-- (the schema init is canonical; migrations are mirrors).
--
-- Context: `fund_accounting` (migration 20260604000014) accrues management and
-- performance fees per client-period, but nothing ever billed or collected
-- them. This adds the missing half of the lifecycle:
--
--     accrue (fund_accounting)
--       → invoice (fund_fee_invoices + fund_fee_invoice_lines)
--         → settle (fund_fee_payments)
--
-- Load-bearing constraints encoded here:
--
--   * THE PLATFORM IS A SYSTEM OF RECORD, NOT A PAYMENT RAIL. The client's
--     exchange credential is withdrawal-disabled by hard gate (see
--     api/funds.rs::grant_consent), so the platform CANNOT move client money,
--     and deliberately does not custody or remit it — doing so would make the
--     platform a money transmitter. A `fund_fee_payments` row records that a
--     settlement happened out-of-band; it never causes one.
--
--   * AN ACCRUAL IS BILLABLE AT MOST ONCE. `fund_fee_invoice_lines.entry_id` is
--     UNIQUE, so a `fund_accounting` row cannot appear on two invoices. This is
--     what makes "uninvoiced accruals" a well-defined set rather than a race.
--
--   * ACCRUAL ITSELF IS IDEMPOTENT. `uq_acct_account_period` stops the same
--     client-period being recorded twice, which would otherwise double-charge a
--     performance fee (each insert reads MAX(hwm_usd) independently).
--
--   * HISTORY IS APPEND-ONLY. Invoices carry a status that moves forward
--     (issued → settled | void); payments are never updated or deleted. A
--     mistaken invoice is voided and re-issued, leaving both rows visible.

-- ── Idempotent accrual ────────────────────────────────────────────────────
-- If this fails, the ledger already contains duplicate client-periods. Resolve
-- them before billing anything: each duplicate has already double-counted a
-- performance fee against the client's high-water mark.
CREATE UNIQUE INDEX IF NOT EXISTS uq_acct_account_period
    ON fund_accounting(managed_account_id, period_start, period_end);

-- ── Invoices ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS fund_fee_invoices (
    invoice_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
    managed_account_id UUID NOT NULL REFERENCES managed_accounts(managed_account_id) ON DELETE CASCADE,
    -- Covered range, derived from the accrual entries on the invoice. Stored
    -- for display/statement grouping; the authoritative set is the lines.
    period_start TIMESTAMPTZ NOT NULL,
    period_end TIMESTAMPTZ NOT NULL,
    mgmt_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    perf_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    -- mgmt + perf. The amount the CLIENT owes the MANAGER.
    total_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    -- The platform's slice OF THE MANAGER'S FEE, snapshotted at issue time so
    -- a later rate change never rewrites history. The client never pays this —
    -- their relationship is with the manager. Zero while volume fees are off.
    platform_fee_bps INTEGER NOT NULL DEFAULT 0,
    platform_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'issued',
    notes TEXT,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    voided_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT invoice_period_ordered CHECK (period_end >= period_start),
    CONSTRAINT invoice_status_valid CHECK (status IN ('issued', 'settled', 'void')),
    CONSTRAINT invoice_amounts_nonneg CHECK (
        mgmt_fee_usd >= 0 AND perf_fee_usd >= 0 AND total_fee_usd >= 0
        AND platform_fee_usd >= 0 AND platform_fee_bps >= 0
    ),
    -- A voided invoice must say when; a live one must not.
    CONSTRAINT invoice_void_has_timestamp CHECK (
        (status = 'void') = (voided_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_fee_invoice_fund ON fund_fee_invoices(fund_id, issued_at DESC);
CREATE INDEX IF NOT EXISTS idx_fee_invoice_account ON fund_fee_invoices(managed_account_id, issued_at DESC);
CREATE INDEX IF NOT EXISTS idx_fee_invoice_open ON fund_fee_invoices(managed_account_id) WHERE status = 'issued';

-- ── Invoice lines: which accruals this invoice bills ──────────────────────
-- UNIQUE(entry_id) is the double-billing guard. Note it is unconditional: a
-- voided invoice still holds its lines, so voiding does NOT release the
-- accruals for rebilling. Re-billing a voided period is a deliberate act —
-- record a credit/adjustment period instead of silently re-invoicing.
CREATE TABLE IF NOT EXISTS fund_fee_invoice_lines (
    line_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_id UUID NOT NULL REFERENCES fund_fee_invoices(invoice_id) ON DELETE CASCADE,
    entry_id UUID NOT NULL UNIQUE REFERENCES fund_accounting(entry_id) ON DELETE RESTRICT,
    period_start TIMESTAMPTZ NOT NULL,
    period_end TIMESTAMPTZ NOT NULL,
    mgmt_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    perf_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT line_amounts_nonneg CHECK (mgmt_fee_usd >= 0 AND perf_fee_usd >= 0)
);

CREATE INDEX IF NOT EXISTS idx_fee_line_invoice ON fund_fee_invoice_lines(invoice_id);

-- ── Payments: append-only record of an out-of-band settlement ─────────────
CREATE TABLE IF NOT EXISTS fund_fee_payments (
    payment_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_id UUID NOT NULL REFERENCES fund_fee_invoices(invoice_id) ON DELETE CASCADE,
    fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
    managed_account_id UUID NOT NULL REFERENCES managed_accounts(managed_account_id) ON DELETE CASCADE,
    amount_usd NUMERIC(20,2) NOT NULL,
    -- How the client settled with the manager, OFF this platform. 'adjustment'
    -- is a manager-recorded correction (may be negative) and is the only way to
    -- reduce a recorded balance, since payments are never deleted.
    method TEXT NOT NULL,
    -- Bank reference, exchange transfer id, invoice number in the manager's own
    -- accounting system — whatever makes this auditable outside the platform.
    external_ref TEXT,
    notes TEXT,
    -- Who keyed it in (the manager). Not an FK to keep the ledger immutable
    -- even if the user row is later removed.
    recorded_by UUID,
    settled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT payment_method_valid CHECK (
        method IN ('bank_transfer', 'crypto_transfer', 'exchange_transfer', 'offset', 'adjustment')
    ),
    -- Only an explicit adjustment may be negative; a payment must be positive.
    CONSTRAINT payment_amount_signed CHECK (
        (method = 'adjustment') OR (amount_usd > 0)
    ),
    CONSTRAINT payment_amount_nonzero CHECK (amount_usd <> 0)
);

CREATE INDEX IF NOT EXISTS idx_fee_payment_invoice ON fund_fee_payments(invoice_id, settled_at);
CREATE INDEX IF NOT EXISTS idx_fee_payment_account ON fund_fee_payments(managed_account_id, settled_at DESC);
