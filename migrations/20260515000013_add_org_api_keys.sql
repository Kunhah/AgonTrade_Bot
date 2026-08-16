-- Long-lived API keys for server-to-server SDK integrations.
--
-- Keys are issued under an org by an org Admin. The plaintext is
-- shown exactly once at creation; we store only the per-key bcrypt-
-- style hash. To make lookups O(1) we also store an unhashed *prefix*
-- (12 chars) drawn from the same key material — long enough to be
-- effectively unique, short enough that prefix-leak doesn't enable
-- preimage attacks against the rest of the key.
--
-- Auth middleware accepts `Authorization: Bearer eq_live_<prefix><tail>`,
-- parses the prefix, looks up the row, and verifies the hash against
-- the full token.
--
-- Keys are pinned to a `user_id` (the issuer) so the existing
-- `org_memberships` role-check machinery keeps working — every key
-- inherits the issuer's role at the moment of authentication.
-- Revoking the issuer's org membership immediately disables every key
-- they issued.

CREATE TABLE IF NOT EXISTS org_api_keys (
    key_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
    user_id UUID NOT NULL,  -- issuer; auth derives org role from this
    prefix TEXT NOT NULL UNIQUE,  -- 12 chars, e.g. 'a3f2b1c9d4e6'
    secret_hash TEXT NOT NULL,    -- Argon2id over the full key material
    label TEXT,                   -- optional human-readable name
    scopes TEXT[] NOT NULL DEFAULT '{}',  -- reserved for future scoping
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,

    CONSTRAINT org_api_keys_prefix_len CHECK (length(prefix) = 12),
    CONSTRAINT org_api_keys_expiry_after_creation CHECK (
        expires_at IS NULL OR expires_at > created_at
    )
);

CREATE INDEX IF NOT EXISTS idx_org_api_keys_org_active
    ON org_api_keys(org_id) WHERE revoked_at IS NULL;

-- Per-key audit of recent use. The auth middleware writes one row on
-- every accepted request — small enough that the table stays bounded
-- under the existing audit-retention policy (event_audit_log entry).
-- Keeping it in its own table rather than reusing org_audit_events
-- lets us index on (key_id, used_at) for the "show me recent usage"
-- admin view without touching the general audit feed.
CREATE TABLE IF NOT EXISTS org_api_key_usage (
    usage_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    key_id UUID NOT NULL REFERENCES org_api_keys(key_id) ON DELETE CASCADE,
    org_id UUID NOT NULL,
    used_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ip TEXT,
    user_agent TEXT,
    status INT
);

CREATE INDEX IF NOT EXISTS idx_org_api_key_usage_key_recent
    ON org_api_key_usage(key_id, used_at DESC);
