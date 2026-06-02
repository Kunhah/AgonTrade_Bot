-- Webhook delivery for Business customers.
--
-- Two tables:
--   org_webhooks       — subscription config (one row per webhook destination)
--   webhook_deliveries — per-attempt queue + audit log
--
-- The dispatcher worker scans webhook_deliveries for rows where
-- next_attempt_at <= now() AND status IN ('queued', 'failed') and tries
-- to POST them. On success → 'succeeded'. On failure: status flips back
-- to 'failed' with next_attempt_at = now() + backoff(attempt_count).
-- After max_attempts the row is parked in 'dead'.

CREATE TABLE IF NOT EXISTS org_webhooks (
    webhook_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    signing_secret_encrypted TEXT NOT NULL,
    event_types TEXT[] NOT NULL DEFAULT '{}',  -- empty = subscribe to all
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    max_attempts INT NOT NULL DEFAULT 7 CHECK (max_attempts BETWEEN 1 AND 12),
    created_by UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_success_at TIMESTAMPTZ,
    last_failure_at TIMESTAMPTZ,
    consecutive_failures INT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_org_webhooks_org_active
    ON org_webhooks(org_id, is_active);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
    delivery_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    webhook_id UUID NOT NULL REFERENCES org_webhooks(webhook_id) ON DELETE CASCADE,
    org_id UUID NOT NULL,
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',  -- queued | in_flight | succeeded | failed | dead
    attempt_count INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_http_status INT,
    last_response_body TEXT,
    last_error TEXT,
    duration_ms INT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

-- Dispatcher index: find due-and-not-terminal rows fast.
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_due
    ON webhook_deliveries(next_attempt_at)
    WHERE status IN ('queued', 'failed');

-- Tail recent deliveries per webhook (admin UI).
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_webhook_recent
    ON webhook_deliveries(webhook_id, created_at DESC);

-- Org-wide audit query.
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_org_created
    ON webhook_deliveries(org_id, created_at DESC);

-- Idempotency: don't double-enqueue the same (webhook, event_id) pair.
CREATE UNIQUE INDEX IF NOT EXISTS uq_webhook_deliveries_webhook_event
    ON webhook_deliveries(webhook_id, event_id);
