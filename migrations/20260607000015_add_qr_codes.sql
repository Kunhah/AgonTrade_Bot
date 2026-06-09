-- Trackable QR codes for admin marketing campaigns.
--
-- Each `qr_codes` row is a campaign QR: scanning it hits the public
-- `GET /r/{code}` redirect, which records a scan and 302s the visitor to
-- `target_path`. A `qr_ref` cookie set on the redirect then attributes the
-- visitor's registration as a conversion. Counters are denormalized onto the
-- row for fast admin listing; `qr_code_events` keeps the per-event audit log.

CREATE TABLE IF NOT EXISTS qr_codes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    target_path TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    scan_count BIGINT NOT NULL DEFAULT 0,
    conversion_count BIGINT NOT NULL DEFAULT 0,
    created_by UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT qr_codes_code_format CHECK (code ~ '^[A-Za-z0-9_-]{3,40}$')
);

CREATE INDEX IF NOT EXISTS idx_qr_codes_active_created
    ON qr_codes(is_active, created_at DESC);

CREATE TABLE IF NOT EXISTS qr_code_events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    qr_id UUID NOT NULL REFERENCES qr_codes(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    user_id UUID,
    referrer TEXT,
    user_agent TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT qr_code_events_type_valid CHECK (event_type IN ('scan','conversion'))
);

CREATE INDEX IF NOT EXISTS idx_qr_code_events_qr_created
    ON qr_code_events(qr_id, created_at DESC);

-- Registration-conversion attribution is idempotent: a user converts a code once.
CREATE UNIQUE INDEX IF NOT EXISTS uq_qr_conversion_user
    ON qr_code_events(qr_id, user_id)
    WHERE event_type = 'conversion' AND user_id IS NOT NULL;
