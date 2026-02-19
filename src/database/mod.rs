pub mod cassandra;
pub mod cassandra_helpers;
pub mod valkey;

pub use cassandra::CassandraClient;
pub use valkey::{ValkeyClient, BotCacheValkey, SessionCache, RateLimitCache, BotState};

use anyhow::Result;
use sqlx::{postgres::{PgConnectOptions, PgPoolOptions}, PgPool};
use std::{str::FromStr, time::Duration};

pub async fn create_pool(database_url: &str) -> Result<PgPool> {
    let connect_options = PgConnectOptions::from_str(database_url)?
        .application_name("epochalquant")
        .statement_cache_capacity(1000);

    let pool = PgPoolOptions::new()
        .min_connections(5)
        .max_connections(50)
        .idle_timeout(Duration::from_secs(600))
        .max_lifetime(Duration::from_secs(1800))
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(connect_options)
        .await?;

    Ok(pool)
}

/// Return a lazily-connected pool when Postgres is disabled.
/// This avoids attempting a real network connection at startup.
pub fn create_pool_disabled(database_url: &str) -> Result<PgPool> {
    let connect_options = PgConnectOptions::from_str(database_url)?
        .application_name("epochalquant")
        .statement_cache_capacity(1000);

    Ok(PgPoolOptions::new()
        .min_connections(0)
        .max_connections(1)
        .connect_lazy_with(connect_options))
}

pub async fn test_connection(pool: &PgPool) -> Result<()> {
    sqlx::query("SELECT 1").fetch_one(pool).await?;
    Ok(())
}

pub async fn initialize_postgres_schema(pool: &PgPool) -> Result<()> {
    // Required for UUID defaults (gen_random_uuid()).
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pgcrypto")
        .execute(pool)
        .await?;
    // Best effort: extension may be unavailable in some environments.
    let _ = sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        .execute(pool)
        .await;

    // Legacy cleanup: trading_history is now canonical in Cassandra.
    sqlx::query("DROP TABLE IF EXISTS trading_history CASCADE")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS users (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            username VARCHAR(255) UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            email VARCHAR(255),
            tier INTEGER NOT NULL DEFAULT 0,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            email_verified BOOLEAN NOT NULL DEFAULT FALSE,
            max_active_bots INTEGER NOT NULL DEFAULT 1,
            max_active_bots_full INTEGER NOT NULL DEFAULT 0,
            amount_tradeable DECIMAL(15,2) NOT NULL DEFAULT 1000.00,
            amount_traded DECIMAL(15,2) NOT NULL DEFAULT 0.00,
            max_online_backtests INTEGER NOT NULL DEFAULT 0,
            amount_online_backtests INTEGER NOT NULL DEFAULT 0,
            reset_timestamp TIMESTAMPTZ DEFAULT NOW() + INTERVAL '30 days',
            created_at TIMESTAMPTZ DEFAULT NOW(),
            updated_at TIMESTAMPTZ DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query("CREATE INDEX IF NOT EXISTS idx_users_username ON users(username)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email_unique ON users(email) WHERE email IS NOT NULL")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS user_usage (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            action VARCHAR(50) NOT NULL,
            usage_count INTEGER NOT NULL DEFAULT 0,
            usage_date DATE NOT NULL DEFAULT CURRENT_DATE,
            created_at TIMESTAMPTZ DEFAULT NOW(),
            updated_at TIMESTAMPTZ DEFAULT NOW(),
            UNIQUE(user_id, action, usage_date)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_user_usage_user_action_date ON user_usage(user_id, action, usage_date)",
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS user_api_credit_wallet (
            user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            available_credits INTEGER NOT NULL DEFAULT 0,
            used_credits INTEGER NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS user_api_keys (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            key_id UUID PRIMARY KEY,
            key_hash TEXT NOT NULL UNIQUE,
            key_name VARCHAR(64) NOT NULL,
            permissions TEXT[] NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            last_used_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_user_api_keys_user_id ON user_api_keys(user_id)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE UNIQUE INDEX IF NOT EXISTS idx_user_api_keys_key_hash_unique ON user_api_keys(key_hash)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS auth_tokens (
            token_id UUID PRIMARY KEY,
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            token_hash TEXT NOT NULL UNIQUE,
            device_info TEXT,
            ip_address TEXT,
            is_revoked BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at TIMESTAMPTZ NOT NULL,
            last_used_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_auth_tokens_user ON auth_tokens(user_id)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_auth_tokens_user_revoked_expires ON auth_tokens(user_id, is_revoked, expires_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS api_product_usage (
            usage_id UUID PRIMARY KEY,
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            usage_date DATE NOT NULL DEFAULT CURRENT_DATE,
            product_id TEXT NOT NULL,
            route TEXT NOT NULL,
            credits_spent INTEGER NOT NULL,
            auth_mode TEXT NOT NULL,
            api_key_id UUID,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_api_product_usage_user_date ON api_product_usage(user_id, usage_date)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS limit_orders (
            order_id UUID PRIMARY KEY,
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            bot_id UUID NOT NULL,
            broker TEXT NOT NULL,
            symbol TEXT NOT NULL,
            order_type TEXT NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            trigger_type TEXT NOT NULL,
            trigger_price NUMERIC,
            trigger_percentage NUMERIC,
            trigger_market_cap NUMERIC,
            side TEXT NOT NULL,
            quantity NUMERIC NOT NULL,
            max_slippage NUMERIC NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            triggered_at TIMESTAMPTZ,
            executed_at TIMESTAMPTZ,
            execution_price NUMERIC,
            execution_quantity NUMERIC,
            error_message TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_limit_orders_user_created ON limit_orders(user_id, created_at DESC)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_limit_orders_user_order ON limit_orders(user_id, order_id)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_limit_orders_user_bot_active ON limit_orders(user_id, bot_id, is_active)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_limit_orders_active ON limit_orders(is_active, created_at DESC)")
        .execute(pool)
        .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_limit_orders_active_user_bot_partial ON limit_orders(user_id, bot_id) WHERE is_active = TRUE",
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS organizations (
            org_id UUID PRIMARY KEY,
            name TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS business_requests (
            request_id UUID PRIMARY KEY,
            org_name TEXT NOT NULL,
            contact_name TEXT,
            contact_email TEXT NOT NULL,
            contact_role TEXT,
            deployment TEXT,
            volume_estimate TEXT,
            notes TEXT,
            status TEXT NOT NULL DEFAULT 'new',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_business_requests_email_created ON business_requests(contact_email, created_at DESC)")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_business_requests_status_created ON business_requests(status, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_memberships (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            role TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (org_id, user_id)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_org_memberships_user ON org_memberships(user_id)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS audit_events (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            event_id UUID PRIMARY KEY,
            actor_id UUID,
            action TEXT NOT NULL,
            resource TEXT NOT NULL,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_audit_events_user_created ON audit_events(user_id, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_audit_events (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            event_id UUID PRIMARY KEY,
            actor_id UUID,
            action TEXT NOT NULL,
            resource TEXT NOT NULL,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_org_audit_events_org_created ON org_audit_events(org_id, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS order_lifecycle_events (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            order_id TEXT NOT NULL,
            event_id UUID PRIMARY KEY,
            status TEXT NOT NULL,
            reason TEXT,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_order_lifecycle_user_order_created ON order_lifecycle_events(user_id, order_id, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_order_lifecycle_events (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            order_id TEXT NOT NULL,
            event_id UUID PRIMARY KEY,
            status TEXT NOT NULL,
            reason TEXT,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_org_order_lifecycle_org_order_created ON org_order_lifecycle_events(org_id, order_id, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS credential_vault (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            credential_id UUID PRIMARY KEY,
            broker TEXT NOT NULL,
            label TEXT NOT NULL,
            api_key_encrypted TEXT NOT NULL,
            secret_key_encrypted TEXT NOT NULL,
            passphrase_encrypted TEXT,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            rotated_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_credential_vault_user ON credential_vault(user_id)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_credential_vault (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            credential_id UUID PRIMARY KEY,
            broker TEXT NOT NULL,
            label TEXT NOT NULL,
            api_key_encrypted TEXT NOT NULL,
            secret_key_encrypted TEXT NOT NULL,
            passphrase_encrypted TEXT,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            rotated_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_org_credential_vault_org ON org_credential_vault(org_id)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS credential_access_log (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            credential_id UUID NOT NULL,
            access_id UUID PRIMARY KEY,
            actor_id UUID,
            action TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_credential_access_user_cred_created ON credential_access_log(user_id, credential_id, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_credential_access_log (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            credential_id UUID NOT NULL,
            access_id UUID PRIMARY KEY,
            actor_id UUID,
            action TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_org_credential_access_org_cred_created ON org_credential_access_log(org_id, credential_id, created_at DESC)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS risk_limits (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            scope_type TEXT NOT NULL,
            scope_id UUID NOT NULL,
            max_position_size NUMERIC,
            max_daily_loss NUMERIC,
            max_notional_per_order NUMERIC,
            max_daily_notional NUMERIC,
            max_open_orders INTEGER,
            max_leverage INTEGER,
            allowed_margin_types TEXT[],
            kill_switch BOOLEAN,
            is_paused BOOLEAN,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (user_id, scope_type, scope_id)
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_risk_limits (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            scope_type TEXT NOT NULL,
            scope_id UUID NOT NULL,
            max_position_size NUMERIC,
            max_daily_loss NUMERIC,
            max_notional_per_order NUMERIC,
            max_daily_notional NUMERIC,
            max_open_orders INTEGER,
            max_leverage INTEGER,
            allowed_margin_types TEXT[],
            kill_switch BOOLEAN,
            is_paused BOOLEAN,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (org_id, scope_type, scope_id)
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS risk_daily_metrics (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            date DATE NOT NULL,
            scope_type TEXT NOT NULL,
            scope_id UUID NOT NULL,
            realized_pnl NUMERIC NOT NULL DEFAULT 0,
            notional_traded NUMERIC NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (user_id, date, scope_type, scope_id)
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_risk_daily_metrics (
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            date DATE NOT NULL,
            scope_type TEXT NOT NULL,
            scope_id UUID NOT NULL,
            realized_pnl NUMERIC NOT NULL DEFAULT 0,
            notional_traded NUMERIC NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (org_id, date, scope_type, scope_id)
        )
        "#,
    )
    .execute(pool)
    .await?;

    Ok(())
}
