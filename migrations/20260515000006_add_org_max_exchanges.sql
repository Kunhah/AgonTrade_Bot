-- Per-organization exchange-count cap override.
--
-- Background: TierLimits in src/security/auth.rs defines per-tier caps
-- for things like active bots. We now add an analogous cap for the
-- number of distinct exchanges (`broker` values in
-- credential_vault / org_credential_vault) that a tenant can have
-- active at once.
--
-- For org-scoped credentials we additionally allow contracts to set a
-- hard cap that overrides the tier default. NULL → fall back to the
-- tier limit (which for Enterprise is effectively unlimited).
--
-- Caps are enforced at credential creation time only. Lowering the cap
-- below current usage does not retroactively revoke credentials; new
-- creates are simply blocked until the count drops below the cap.

ALTER TABLE organizations
    ADD COLUMN IF NOT EXISTS max_exchanges INTEGER;

ALTER TABLE organizations
    ADD CONSTRAINT organizations_max_exchanges_positive
    CHECK (max_exchanges IS NULL OR max_exchanges >= 0);
