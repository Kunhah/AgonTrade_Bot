-- Event-bus audit archive.
--
-- Every envelope published to `eq:events:bot` is persisted here by the
-- audit_archiver worker. The Valkey stream is a delivery transport with
-- bounded retention; this table is the queryable, long-lived store.
--
-- Idempotency: event_id is the primary key, and the archiver inserts
-- with ON CONFLICT DO NOTHING. Bus re-delivery (consumer crash before
-- XACK) can never produce duplicates here.
--
-- Per-org retention is honored by the existing audit_retention_cleanup
-- worker — this table is added to security::audit_retention::RETENTION_TABLES.
-- Rows with NULL org_id are not pruned by that worker; if global
-- retention is desired, add a separate cron-driven DELETE.

CREATE TABLE IF NOT EXISTS event_audit_log (
    event_id        UUID PRIMARY KEY,
    event_type      TEXT NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL,
    producer        TEXT NOT NULL,
    user_id         UUID,
    org_id          UUID,
    correlation_id  UUID,
    idempotency_key TEXT NOT NULL,
    payload         JSONB NOT NULL,
    stream_id       TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Time-range scans (the dominant query for ops debugging).
CREATE INDEX IF NOT EXISTS idx_event_audit_log_occurred_at
    ON event_audit_log (occurred_at DESC);

-- "Show me every order.executed in the last hour."
CREATE INDEX IF NOT EXISTS idx_event_audit_log_type_occurred
    ON event_audit_log (event_type, occurred_at DESC);

-- Per-user / per-org timelines (customer support).
CREATE INDEX IF NOT EXISTS idx_event_audit_log_user_occurred
    ON event_audit_log (user_id, occurred_at DESC)
    WHERE user_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_event_audit_log_org_occurred
    ON event_audit_log (org_id, occurred_at DESC)
    WHERE org_id IS NOT NULL;

-- Trace one correlation across services.
CREATE INDEX IF NOT EXISTS idx_event_audit_log_correlation
    ON event_audit_log (correlation_id)
    WHERE correlation_id IS NOT NULL;

-- Payload search is intentionally NOT indexed by default — a GIN index
-- on JSONB doubles write cost. Add a partial GIN later if a specific
-- key (e.g. payload->>'symbol') becomes a hot query.

-- NOTE for production scale: when this table crosses ~50M rows or
-- writes saturate the heap, convert to declarative monthly partitioning
-- on occurred_at. The unique constraint on event_id stays as the
-- per-partition primary key; old partitions can be detached and
-- archived to S3/parquet in one shot.
