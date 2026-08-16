-- Per-organization audit-retention policy.
--
-- `audit_retention_days` governs how long org-scoped audit data is kept
-- in Postgres before the retention worker prunes it. NULL means "no
-- retention policy" — records stay forever, which is the default for
-- new orgs.
--
-- Affected tables (all org-scoped, all carry `org_id` + `created_at`):
--   org_audit_events
--   org_order_lifecycle_events
--   webhook_deliveries
--
-- Minimum window is 7 days. Setting a lower value would risk wiping
-- in-flight audit context (recent orders, recent webhook attempts) and
-- is almost always a misconfiguration. Internal admins can disable the
-- policy entirely by setting NULL if needed.

ALTER TABLE organizations
    ADD COLUMN IF NOT EXISTS audit_retention_days INTEGER;

ALTER TABLE organizations
    ADD CONSTRAINT organizations_audit_retention_min_7
    CHECK (audit_retention_days IS NULL OR audit_retention_days >= 7);
