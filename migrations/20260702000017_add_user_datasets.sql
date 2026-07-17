-- User-uploaded research datasets (unified data layer, Namespace::User).
-- Metadata only — the normalized CSV lives at past_data/user_{user_id}/{slug}.csv.
-- Mirror of the CREATE in src/database/mod.rs::initialize_postgres_schema
-- (the schema init is canonical; migrations are mirrors).

CREATE TABLE IF NOT EXISTS user_datasets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    slug TEXT NOT NULL,
    columns TEXT[] NOT NULL,
    row_count BIGINT NOT NULL,
    size_bytes BIGINT NOT NULL,
    first_time_ms BIGINT NOT NULL,
    last_time_ms BIGINT NOT NULL,
    mapping JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT user_datasets_slug_format CHECK (slug ~ '^[a-z0-9_]{1,64}$'),
    CONSTRAINT user_datasets_unique_slug UNIQUE (user_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_user_datasets_user_created
    ON user_datasets(user_id, created_at DESC);
