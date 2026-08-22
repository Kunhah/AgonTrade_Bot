# Fund Tier → Asset-Manager Product — Technical Design

_Status: DESIGN (pre-build). 2026-06-04. Repositions the existing `Fund`
UserTier into a 3Commas-style asset-manager product: one manager operates
strategies across multiple client accounts, with aggregated reporting and fee
accounting. Scope decision (user, 2026-06-04): FULL asset-manager, including
deploying our own validated strategies to client accounts._

---

## 0. Two load-bearing constraints (read first)

These shape the whole design; violating either turns the product into a liability.

1. **Strategies offered = the VALIDATED DEFENSIVE ones only.**
   The only strategies with real, validated behavior are the drawdown-managed
   ones (vol-gated mean-reversion, hybrid, holder overlay — see
   saved_results/STRATEGY_REGISTRY.md). They protect capital and beat
   buy-and-hold in DOWN markets; they LAG in bull markets. Directional
   "beat-the-market" bots were disproven (0/400 gated configs). The Fund product
   must present strategies with their HONEST profile (risk-managed, not
   alpha-generating). Performance reporting shows real numbers incl. losing periods.

2. **The MANAGER is the legal principal, not us.**
   Managing third-party funds triggers custody + fiduciary + (in most
   jurisdictions) investment-adviser/asset-manager LICENSING. The platform is
   the manager's TOOLING. Data model + ToS must make the manager the registered
   adviser who holds the client relationship, the license, and the fiduciary
   duty. We never take custody (clients' assets stay in the clients' own
   exchange accounts, accessed via the client's own API keys with explicit,
   revocable trade permission). This is the same model 3Commas uses.

---

## 1. Core concepts & data model

### New entities (PostgreSQL)
```
fund(
  fund_id PK, manager_user_id FK->users, name, description,
  status (active|paused|closed),
  adviser_attestation bool,        -- manager attests they hold required license
  base_fee_bps int,                -- annual mgmt fee on AUM (e.g. 100 = 1%/yr)
  perf_fee_bps int,                -- performance fee on profits (e.g. 2000 = 20%)
  hwm_mode (per_client|none),      -- high-water mark policy
  created_at, updated_at
)

managed_account(
  managed_account_id PK, fund_id FK->fund,
  client_user_id FK->users,        -- the client (owns the exchange account)
  client_credential_id FK,         -- client's OWN exchange API key (trade-enabled, revocable)
  alias,                           -- manager-facing display name
  allocation_target_usd numeric,   -- intended capital under management
  status (pending_consent|active|paused|revoked),
  consent_granted_at,              -- client's explicit opt-in timestamp (audit)
  consent_scope jsonb,             -- exactly what the manager may do (symbols, max leverage, no-withdraw)
  created_at, updated_at
)

fund_strategy_deployment(
  deployment_id PK, fund_id FK,
  strategy_kind text,              -- one of the VALIDATED defensive strategies
  shared_params jsonb,             -- the validated config (e.g. vol-gated MR vw/k)
  target_account_ids uuid[],       -- which managed_accounts this runs on
  per_account_sizing (equal|by_aum|by_risk),
  status, created_at
)

fund_accounting(                   -- append-only ledger, per client per period
  entry_id PK, fund_id FK, managed_account_id FK,
  period_start, period_end,
  start_equity_usd, end_equity_usd, pnl_usd,
  hwm_usd,                         -- high-water mark at period end
  mgmt_fee_usd, perf_fee_usd,      -- fees accrued THIS period
  cash_in_usd, cash_out_usd,       -- client deposits/withdrawals (for TWR)
  created_at
)
```

### Reused existing entities
- `users`, `credentials` (client's own exchange keys) — already exist.
- `trading_bots` — each managed_account×deployment instantiates a bot bound to
  the CLIENT's credential. Reuse the live engine as-is.
- `org`/`desk`/`org_risk_limits` — reuse for the manager's internal risk scoping.
- `subscription_events` — extend to log fund/consent lifecycle for the audit trail.

---

## 2. Permissions & delegation (the security-critical part)

- New role on the manager side: `FundManager` (distinct from OrgAdmin).
- **Delegated execution is opt-in, scoped, revocable, and trade-only:**
  - Client connects their OWN exchange API key with **trade permission but
    NEVER withdrawal permission** (enforce-check the key's scopes on connect;
    reject withdrawal-capable keys for managed accounts).
  - Client explicitly grants consent (`managed_account.consent_*`) defining the
    scope: allowed symbols, max position size, max leverage (default none),
    and an explicit "no fund transfers" guarantee.
  - Manager actions on a managed account are authorized only within that scope;
    every action is written to the audit log with both manager_id and client_id.
  - Client can `revoke` instantly → all bots on that account stop + key access ceases.
- **We (platform) never hold custody.** Funds never leave the client's account.

---

## 3. API surface (Fund-tier gated)
```
POST   /api/funds                              create fund (requires adviser_attestation)
GET    /api/funds/{id}                          fund summary
POST   /api/funds/{id}/managed-accounts         invite/register a client (-> pending_consent)
POST   /api/managed-accounts/{id}/consent       CLIENT endpoint: grant scoped consent
DELETE /api/managed-accounts/{id}               CLIENT or manager: revoke
GET    /api/funds/{id}/managed-accounts         list clients + live AUM + status
POST   /api/funds/{id}/deployments              deploy a VALIDATED strategy to N accounts
GET    /api/funds/{id}/deployments              list deployments
POST   /api/funds/{id}/deployments/{d}/rebalance cross-account reallocation (within consent scope)
GET    /api/funds/{id}/performance              aggregate: AUM, TWR, per-client P&L, drawdown
POST   /api/funds/{id}/accounting               record one accounting period (accrue fees)
GET    /api/funds/{id}/accounts/{a}/ledger      fee accrual ledger for one client
GET    /api/funds/{id}/accounts/{a}/statement   exportable investor statement (json|csv|html)
POST   /api/funds/{id}/accounts/{a}/invoices    bill everything accrued and not yet invoiced
GET    /api/funds/{id}/invoices                 invoices in the fund (?managed_account_id= filter)
GET    /api/funds/{id}/invoices/{inv}           invoice + billed periods + payments + balance
POST   /api/funds/{id}/invoices/{inv}/payments  record an off-platform settlement
POST   /api/funds/{id}/invoices/{inv}/void      void an invoice raised in error
GET    /api/funds/payment-methods               settlement methods the UI may offer
```

---

## 4. Fee accounting (honest + correct)
- **Time-weighted return (TWR)**, not naive % — must neutralize client
  deposits/withdrawals (`cash_in/out`), or the numbers lie.
- **High-water mark per client** (perf fee only on NEW profit above the client's
  prior peak — standard, fair, prevents double-charging after a drawdown).
- Fee split: platform takes its cut of the *manager's* fee (the existing
  billing_tiers Fund = 2.9% can become the platform's slice of mgmt+perf fees),
  manager keeps the rest. Never charge the CLIENT a platform fee directly —
  the client's relationship is with the manager.
- All fees are accrued in the append-only `fund_accounting` ledger, auditable.

### Settlement (implemented 2026-08-18)
Accrual alone says what the manager *earned*, not what they *collected*. The
lifecycle is now `accrue → invoice → settle`:

- `fund_fee_invoices` + `fund_fee_invoice_lines` — a manager bills accrued fees.
  `UNIQUE(fund_fee_invoice_lines.entry_id)` means an accrual can appear on at
  most one invoice, which is what makes "uninvoiced" a well-defined set rather
  than a race. Voiding an invoice does NOT release its accruals for rebilling.
- `fund_fee_payments` — append-only record of an out-of-band settlement.
- **The platform is a SYSTEM OF RECORD, not a payment rail.** The client's
  credential is withdrawal-disabled by hard gate, so the platform *cannot* move
  client money — and deliberately does not custody or remit it, which would make
  it a money transmitter. Recording a payment states that a settlement happened
  between client and manager; it never causes one. This is why there is no
  Stripe/PayPal path here, unlike the marketplace's creator payouts.
- The platform's slice is snapshotted per invoice (`platform_fee_bps`,
  `platform_fee_usd`) so a later rate change never rewrites issued invoices. It
  defaults to **zero** and only activates via `FUND_PLATFORM_FEE_BPS` — taking a
  cut of a manager's fee is a pricing decision with contractual consequences for
  existing Fund subscribers, not something that switches on when invoicing ships.
- Accrual is now idempotent: `uq_acct_account_period` plus a per-account advisory
  lock in `record_period`. Previously two concurrent calls could both read the
  same prior HWM and both charge a performance fee on the same profit.

---

## 5. Strategy deployment (using our validated strategies)
- Manager picks a strategy from the **validated registry** (defensive set), with
  its honest backtest + walk-forward card shown (real drawdowns, "lags in bull").
- `per_account_sizing`: equal / by_aum / by_risk decomposes the deployment into
  one live bot per managed account, bound to that client's credential, sized
  accordingly.
- **AUM cap (implemented).** A client's wallet may hold far more than the manager
  allocated, so the deployer stamps `indicator_config.sizing_equity_cap_usd =
  allocation_target_usd` onto each bot. Every dynamic sizing mode in
  `trading/execution.rs` (`vol_targeted`, `percent_of_equity`, `risk_per_trade`)
  then sizes against `min(actual_wallet_collateral, cap)` via `cap_collateral()` —
  so a bot never deploys more than its allocated AUM, but if the wallet holds less
  than the allocation it falls back to the real balance (can't trade money that
  isn't there). The cap rides on the existing `indicator_config` JSON column (no
  Cassandra migration), mirroring how `regime_filter` / vol-target params ship.
  `create_deployment` refuses a `by_aum` deployment onto any account whose
  `allocation_target_usd` is unset, so AUM sizing can't silently fall back to the
  whole wallet. Sells are never capped (reducing exposure is always allowed).
  Tested: `sizing_cap_tests` (no-cap passthrough, cap-below-wallet, cap-above-wallet).
- Each bot runs the SAME validated config; auto-re-tune (from the re-tune test
  finding) on a monthly schedule keeps it from going stale.

---

## 6. Frontend (Dioxus/wasm)
- Fund manager dashboard: client list (alias, AUM, P&L, status, consent state).
- Deploy flow: pick validated strategy → see honest perf card → select clients →
  sizing mode → confirm (with the honest-risk disclosure shown).
- Performance: aggregate AUM + TWR, per-client table incl. losing clients shown.
- Fee ledger viewer (per client, HWM, accrued, payout).
- Client-side consent screen: exactly what they're authorizing, revoke button.

---

## 7. Build phases
1. **Data model + migrations** (fund, managed_account, deployment, accounting).
2. **Consent + delegation auth** (the security core; withdrawal-key rejection).
3. **Fund API endpoints** (CRUD + deploy + performance + accounting).
4. **Fee accounting engine** (TWR + per-client HWM, ledger).
5. **Frontend** (manager dashboard + deploy + client consent).
6. **Tier/billing wiring** (gate on Fund; platform fee slice).

MVP = phases 1-3 + a minimal version of 4 (~4-6 weeks).

**Status 2026-08-18:** phases 1-4 done, including settlement (§4). Phase 5 is
done for the manager dashboard, deploy flow and consent screen; the fee-ledger
and invoicing views are API-complete but not yet surfaced in the Dioxus page.
Phase 6: the Fund tier gate is enforced (`require_fund_tier`); the platform fee
slice is wired but deliberately off by default (`FUND_PLATFORM_FEE_BPS`).

---

## 8. Risks / open questions for the user
- **Regulatory**: confirm the manager-is-principal model + adviser attestation is
  sufficient in your target jurisdictions, or whether the platform itself needs
  registration. (Legal review, not an engineering decision.)
- **Withdrawal-key enforcement** depends on each exchange exposing key scopes via
  API — verify per supported exchange (Binance/OKX/etc.) before relying on it.
- **Honest marketing**: the Fund product must NOT be sold as "our bots make your
  clients money." It's "tooling + validated risk-managed strategies + reporting
  for licensed managers." Same honesty bar as the rest of the platform.
