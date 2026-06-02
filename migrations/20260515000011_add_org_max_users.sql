-- Per-organization end-user / sub-account count cap.
--
-- An "end-user" here is an active row in org_memberships. The cap
-- counts members across all roles (Admin / Trader / Viewer) since
-- they're all seats the org pays for. NULL means "no policy
-- configured" — no enforcement. The internal-admin endpoint sets it
-- during onboarding from the Order Form.

ALTER TABLE organizations
    ADD COLUMN IF NOT EXISTS max_users INTEGER;

ALTER TABLE organizations
    ADD CONSTRAINT organizations_max_users_non_negative
    CHECK (max_users IS NULL OR max_users >= 0);
