-- Per-org trading desks (sub-account groupings inside an organization).
--
-- A desk is a named bucket within an org. Bots can be assigned to one
-- desk; risk limits can be set per desk via the existing
-- (org_risk_limits, scope_type='desk', scope_id=desk_id) row pattern.
--
-- bot_desk_assignments lives in Postgres but references trading_bots
-- which lives in Cassandra — so no FK on bot_id. The risk service
-- treats a missing assignment as "no desk policy applies", which is
-- the safe default.

CREATE TABLE IF NOT EXISTS desks (
    desk_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_by UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT desks_name_not_blank CHECK (length(trim(name)) > 0)
);

-- Case-insensitive uniqueness per org for *active* desks. Soft-deleting
-- (is_active=false) frees the name for re-use without losing history.
CREATE UNIQUE INDEX IF NOT EXISTS uq_desks_org_active_name
    ON desks(org_id, lower(name))
    WHERE is_active;

CREATE INDEX IF NOT EXISTS idx_desks_org_active
    ON desks(org_id) WHERE is_active;

CREATE TABLE IF NOT EXISTS bot_desk_assignments (
    bot_id UUID PRIMARY KEY,
    desk_id UUID NOT NULL REFERENCES desks(desk_id) ON DELETE CASCADE,
    org_id UUID NOT NULL,
    assigned_by UUID,
    assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bot_desk_org_desk
    ON bot_desk_assignments(org_id, desk_id);
