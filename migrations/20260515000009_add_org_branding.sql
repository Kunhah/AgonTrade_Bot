-- Per-organization branding for white-label deployments.
--
-- All columns are optional — NULL means "no override, use the
-- platform default". A tenant that has paid for white-label rights
-- in their Order Form gets these populated by the onboarding admin.
--
-- Frontend rendering applies these as CSS-variable overrides at root
-- so the rest of the dashboard stays themable without per-component
-- changes. Color values are validated as #rrggbb in the backend
-- service layer before they reach this table; the DB check below is
-- the defence-in-depth guard against bypasses.
--
-- theme_mode is a free-form hint ('dark' / 'light' / 'auto'); we
-- only support dark today, but storing the value lets future
-- light-mode work land without another migration.

ALTER TABLE organizations
    ADD COLUMN IF NOT EXISTS brand_name TEXT,
    ADD COLUMN IF NOT EXISTS accent_color TEXT,
    ADD COLUMN IF NOT EXISTS secondary_color TEXT,
    ADD COLUMN IF NOT EXISTS logo_url TEXT,
    ADD COLUMN IF NOT EXISTS favicon_url TEXT,
    ADD COLUMN IF NOT EXISTS theme_mode TEXT;

ALTER TABLE organizations
    ADD CONSTRAINT organizations_accent_hex
    CHECK (accent_color IS NULL OR accent_color ~ '^#[0-9a-fA-F]{6}$');

ALTER TABLE organizations
    ADD CONSTRAINT organizations_secondary_hex
    CHECK (secondary_color IS NULL OR secondary_color ~ '^#[0-9a-fA-F]{6}$');

ALTER TABLE organizations
    ADD CONSTRAINT organizations_theme_mode_enum
    CHECK (theme_mode IS NULL OR theme_mode IN ('dark', 'light', 'auto'));
