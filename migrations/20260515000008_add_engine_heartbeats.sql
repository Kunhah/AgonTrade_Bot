-- Engine heartbeats power /api/sla.
--
-- One row per UTC minute that any engine process was able to complete
-- its background loop and write to Postgres. Uptime over a window of
-- N minutes is `COUNT(*) / N`. Heartbeat writes are INSERT ... ON
-- CONFLICT DO NOTHING on the minute bucket, so multiple workers /
-- replicas can heartbeat simultaneously without growing the table.
--
-- The table is system-wide (not org-scoped). The heartbeat worker
-- prunes rows older than ~100 days during its cycle, so the table
-- stays bounded at roughly 144,000 rows.

CREATE TABLE IF NOT EXISTS engine_heartbeats (
    minute_bucket TIMESTAMPTZ PRIMARY KEY,
    source TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_engine_heartbeats_recorded
    ON engine_heartbeats(recorded_at DESC);
