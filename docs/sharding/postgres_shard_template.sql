-- Template only. Do NOT run directly in production without review.
-- Goal: make an existing tenant table shard-ready.
--
-- Replace:
--   <table_name>
--   <pk_or_unique_col>
--   <hot_index_cols...>

BEGIN;

ALTER TABLE <table_name>
    ADD COLUMN IF NOT EXISTS shard_id SMALLINT,
    ADD COLUMN IF NOT EXISTS routing_version SMALLINT NOT NULL DEFAULT 1;

-- Backfill shard_id from application-side deterministic hash if available.
-- This SQL fallback uses hashtext for temporary bootstrap only.
UPDATE <table_name>
SET shard_id = (abs(hashtext(user_id::text)) % 32)::smallint
WHERE shard_id IS NULL;

ALTER TABLE <table_name>
    ALTER COLUMN shard_id SET NOT NULL;

-- Keep user-scoped uniqueness, but make shard-local access fast.
CREATE INDEX IF NOT EXISTS idx_<table_name>_shard_user
    ON <table_name> (shard_id, user_id);

-- Example hot path index (adjust to real query shape).
CREATE INDEX IF NOT EXISTS idx_<table_name>_shard_hot
    ON <table_name> (shard_id, user_id, <hot_index_cols...>);

COMMIT;
