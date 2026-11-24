pub mod cassandra;
pub mod cassandra_helpers;
pub mod valkey;

pub use cassandra::CassandraClient;
pub use valkey::{BotCacheValkey, BotState, RateLimitCache, SessionCache, ValkeyClient};

use anyhow::{Result, anyhow};
use sqlx::{
    Row,
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{str::FromStr, time::Duration};
use tracing::{info, warn};

/// Apply the TLS policy for Postgres connections from the environment.
///
/// `DATABASE_SSLMODE` (disable|allow|prefer|require|verify-ca|verify-full)
/// overrides whatever the connection string specifies. For `verify-ca` /
/// `verify-full`, set `DATABASE_SSL_ROOT_CERT` to the CA bundle path.
///
/// Production should set `DATABASE_SSLMODE=verify-full` so the encrypted
/// credential blobs (and everything else) can't traverse the network in
/// plaintext or be MITM'd. When it's unset we warn rather than silently allow
/// sqlx's default `prefer` (which downgrades to plaintext if the server doesn't
/// offer TLS) — but we don't force it, so non-TLS local/dev Postgres keeps working.
fn apply_ssl(options: PgConnectOptions) -> PgConnectOptions {
    use sqlx::postgres::PgSslMode;
    let mut options = options;
    match std::env::var("DATABASE_SSLMODE") {
        Ok(raw) => {
            let mode = raw.trim().to_ascii_lowercase();
            let ssl = match mode.as_str() {
                "disable" => Some(PgSslMode::Disable),
                "allow" => Some(PgSslMode::Allow),
                "prefer" => Some(PgSslMode::Prefer),
                "require" => Some(PgSslMode::Require),
                "verify-ca" | "verify_ca" => Some(PgSslMode::VerifyCa),
                "verify-full" | "verify_full" => Some(PgSslMode::VerifyFull),
                other => {
                    warn!(mode = %other, "DATABASE_SSLMODE unrecognized; keeping sslmode from connection string");
                    None
                }
            };
            if let Some(ssl) = ssl {
                options = options.ssl_mode(ssl);
            }
        }
        Err(_) => {
            warn!(
                "DATABASE_SSLMODE not set; Postgres TLS is not enforced. \
                 Set DATABASE_SSLMODE=verify-full (+ DATABASE_SSL_ROOT_CERT) in production."
            );
        }
    }
    if let Ok(cert) = std::env::var("DATABASE_SSL_ROOT_CERT") {
        if !cert.trim().is_empty() {
            options = options.ssl_root_cert(cert);
        }
    }
    options
}

pub async fn create_pool(database_url: &str) -> Result<PgPool> {
    let connect_options = apply_ssl(
        PgConnectOptions::from_str(database_url)?
            .application_name("agontrade")
            .statement_cache_capacity(1000),
    );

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
    let connect_options = apply_ssl(
        PgConnectOptions::from_str(database_url)?
            .application_name("agontrade")
            .statement_cache_capacity(1000),
    );

    Ok(PgPoolOptions::new()
        .min_connections(0)
        .max_connections(1)
        .connect_lazy_with(connect_options))
}

/// Process-global, memoized lazy pools keyed by database URL. `PgPool` is an
/// `Arc` internally, so handing out clones shares one connection pool across
/// every caller.
static SHARED_POOLS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, PgPool>>,
> = std::sync::OnceLock::new();

/// A shared, lazily-connected pool for the given URL — built once per URL and
/// reused thereafter. Short-lived per-request services (`RiskService`,
/// `OrderLifecycleService`) are constructed on nearly every order; each one
/// previously spun up its own fresh single-connection pool (connection churn)
/// and `expect()`ed on construction (a panic vector on the money path). Sharing
/// one pool per URL removes both: the pool is created a single time, gets a
/// real connection budget, and construction can't panic per order.
pub fn shared_pool(database_url: &str) -> Result<PgPool> {
    let map = SHARED_POOLS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    // A poisoned lock only means some other thread panicked *while holding it*;
    // the map itself is still valid, so recover the guard rather than propagate.
    let mut guard = map.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(pool) = guard.get(database_url) {
        return Ok(pool.clone());
    }
    let connect_options = apply_ssl(
        PgConnectOptions::from_str(database_url)?
            .application_name("agontrade")
            .statement_cache_capacity(1000),
    );
    // `min_connections(0)` is deliberate. Every background worker in this
    // process used to build its own pool with `min_connections(5)`, so a
    // deployment that was doing nothing still held roughly forty-five idle
    // Postgres backends — forty-five server-side processes for a database
    // capped at a third of a core, each one re-establishing its TLS session
    // every `max_lifetime`. A lazy shared pool holds nothing while idle and
    // opens connections only when a worker actually has a query to run.
    //
    // The ceiling is a whole-process budget, so it is sized from
    // `POSTGRES_SHARED_POOL_MAX` rather than hardcoded: one pool now serves
    // every worker, and the right number depends on how many are enabled.
    let max_connections = std::env::var("POSTGRES_SHARED_POOL_MAX")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(20);
    let pool = PgPoolOptions::new()
        .min_connections(0)
        .max_connections(max_connections)
        .idle_timeout(Duration::from_secs(600))
        .connect_lazy_with(connect_options);
    guard.insert(database_url.to_string(), pool.clone());
    Ok(pool)
}

pub async fn test_connection(pool: &PgPool) -> Result<()> {
    sqlx::query("SELECT 1").fetch_one(pool).await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct PostgresPrimaryReplicationConfig {
    pub in_recovery: bool,
    pub wal_level: String,
    pub max_wal_senders: i32,
    pub max_replication_slots: i32,
    pub synchronous_commit: String,
    pub synchronous_standby_names: String,
}

#[derive(Debug, Clone)]
pub struct PostgresReplicaStatus {
    pub in_recovery: bool,
    pub replay_lag_seconds: Option<f64>,
}

pub async fn inspect_primary_replication_config(
    pool: &PgPool,
) -> Result<PostgresPrimaryReplicationConfig> {
    let row = sqlx::query(
        r#"
        SELECT
            pg_is_in_recovery() AS in_recovery,
            current_setting('wal_level') AS wal_level,
            current_setting('max_wal_senders')::int AS max_wal_senders,
            current_setting('max_replication_slots')::int AS max_replication_slots,
            current_setting('synchronous_commit') AS synchronous_commit,
            current_setting('synchronous_standby_names') AS synchronous_standby_names
        "#,
    )
    .fetch_one(pool)
    .await?;

    Ok(PostgresPrimaryReplicationConfig {
        in_recovery: row.try_get("in_recovery")?,
        wal_level: row.try_get("wal_level")?,
        max_wal_senders: row.try_get("max_wal_senders")?,
        max_replication_slots: row.try_get("max_replication_slots")?,
        synchronous_commit: row.try_get("synchronous_commit")?,
        synchronous_standby_names: row.try_get("synchronous_standby_names")?,
    })
}

pub async fn inspect_replica_status(pool: &PgPool) -> Result<PostgresReplicaStatus> {
    let row = sqlx::query(
        r#"
        SELECT
            pg_is_in_recovery() AS in_recovery,
            EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) AS replay_lag_seconds
        "#,
    )
    .fetch_one(pool)
    .await?;

    Ok(PostgresReplicaStatus {
        in_recovery: row.try_get("in_recovery")?,
        replay_lag_seconds: row.try_get("replay_lag_seconds").ok(),
    })
}

pub async fn validate_replication_topology(
    primary: &PgPool,
    replica: &PgPool,
    strict_sync: bool,
) -> Result<()> {
    let primary_cfg = inspect_primary_replication_config(primary).await?;
    if primary_cfg.in_recovery {
        return Err(anyhow!("Primary Postgres pool points to a standby server"));
    }
    if primary_cfg.wal_level != "replica" && primary_cfg.wal_level != "logical" {
        return Err(anyhow!(
            "Primary wal_level={} is not valid for streaming replication",
            primary_cfg.wal_level
        ));
    }
    if primary_cfg.max_wal_senders <= 0 {
        return Err(anyhow!("Primary max_wal_senders must be > 0 for replication"));
    }
    if primary_cfg.max_replication_slots <= 0 {
        warn!("Primary max_replication_slots is 0; replication without slots is fragile");
    }

    let replica_status = inspect_replica_status(replica).await?;
    if !replica_status.in_recovery {
        return Err(anyhow!("Replica pool does not point to a standby server"));
    }

    info!(
        "Postgres replica status: replay_lag_seconds={:?}",
        replica_status.replay_lag_seconds
    );

    if strict_sync {
        let sync_commit = primary_cfg.synchronous_commit.to_ascii_lowercase();
        if sync_commit == "off" || sync_commit == "local" {
            return Err(anyhow!(
                "Strict replica consistency requires synchronous_commit not to be {}",
                primary_cfg.synchronous_commit
            ));
        }
        if primary_cfg.synchronous_standby_names.trim().is_empty() {
            return Err(anyhow!(
                "Strict replica consistency requires synchronous_standby_names to be configured"
            ));
        }
    } else if primary_cfg.synchronous_standby_names.trim().is_empty() {
        warn!("synchronous_standby_names is empty; replica reads are eventually consistent");
    }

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
            tier_expires_at TIMESTAMPTZ,
            roles TEXT[] NOT NULL DEFAULT ARRAY['10001']::TEXT[],
            billing_model VARCHAR(32) NOT NULL DEFAULT 'none',
            payment_mode VARCHAR(16) NOT NULL DEFAULT 'none',
            default_payment_method VARCHAR(32) NOT NULL DEFAULT 'none',
            allowed_payment_methods JSONB NOT NULL DEFAULT '[]'::jsonb,
            performance_fee_bps INTEGER NOT NULL DEFAULT 0,
            performance_fees_accrued DECIMAL(15,2) NOT NULL DEFAULT 0.00,
            performance_net_realized_pnl DECIMAL(15,2) NOT NULL DEFAULT 0.00,
            performance_fee_high_water_mark DECIMAL(15,2) NOT NULL DEFAULT 0.00,
            enterprise_config JSONB,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            email_verified BOOLEAN NOT NULL DEFAULT FALSE,
            confirmation_token TEXT,
            two_factor_enabled BOOLEAN NOT NULL DEFAULT FALSE,
            two_factor_secret TEXT,
            last_login_at TIMESTAMPTZ,
            last_login_ip TEXT,
            last_machine_fingerprint TEXT,
            terms_accepted BOOLEAN NOT NULL DEFAULT FALSE,
            privacy_accepted BOOLEAN NOT NULL DEFAULT FALSE,
            risk_acknowledged BOOLEAN NOT NULL DEFAULT FALSE,
            risk_acknowledged_at TIMESTAMPTZ,
            terms_version TEXT,
            privacy_version TEXT,
            consent_language TEXT,
            consented_at TIMESTAMPTZ,
            consent_ip TEXT,
            consent_user_agent TEXT,
            max_active_bots INTEGER NOT NULL DEFAULT 1,
            max_active_bots_full INTEGER NOT NULL DEFAULT 0,
            amount_tradeable DECIMAL(15,2) NOT NULL DEFAULT 1000.00,
            amount_traded DECIMAL(15,2) NOT NULL DEFAULT 0.00,
            monthly_volume_addon DECIMAL(15,2) NOT NULL DEFAULT 0.00,
            monthly_volume_addon_spent_usd DECIMAL(15,2) NOT NULL DEFAULT 0.00,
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
    // Case-insensitive email uniqueness — backs SAML JIT provisioning,
    // which keys accounts by LOWER(email). Mirrors migration
    // 20260626000016_add_users_email_unique.sql.
    sqlx::query("CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email_lower ON users (LOWER(email)) WHERE email IS NOT NULL")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ALTER COLUMN password_hash TYPE TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS roles TEXT[] NOT NULL DEFAULT ARRAY['10001']::TEXT[]")
        .execute(pool)
        .await?;
    // Backward-compatible upgrades for existing deployments.
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS billing_model VARCHAR(32) NOT NULL DEFAULT 'none'")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS payment_mode VARCHAR(16) NOT NULL DEFAULT 'none'")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS default_payment_method VARCHAR(32) NOT NULL DEFAULT 'none'")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS allowed_payment_methods JSONB NOT NULL DEFAULT '[]'::jsonb")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS performance_fee_bps INTEGER NOT NULL DEFAULT 0")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ALTER COLUMN billing_model SET DEFAULT 'none'")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ALTER COLUMN payment_mode SET DEFAULT 'none'")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ALTER COLUMN default_payment_method SET DEFAULT 'none'")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ALTER COLUMN allowed_payment_methods SET DEFAULT '[]'::jsonb")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ALTER COLUMN performance_fee_bps SET DEFAULT 0")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS performance_fees_accrued DECIMAL(15,2) NOT NULL DEFAULT 0.00")
        .execute(pool)
        .await?;
    // Self-serve trial: one per account, ever. `trial_used_at` is the durable
    // dedupe key — set the first time a user starts a trial and never cleared,
    // so a downgrade back to free at trial end cannot be exploited to loop
    // another trial. The trial itself rides the existing `tier_expires_at`
    // machinery, so the subscription-expiry worker downgrades it with no
    // trial-specific code path.
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS trial_used_at TIMESTAMPTZ")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS trial_tier INTEGER")
        .execute(pool)
        .await?;
    // Volume overage: opt-in, user-bounded relief from the hard monthly-volume
    // wall. When `volume_auto_overage_enabled` is true, trades are allowed to
    // run past the tier cap up to `volume_overage_limit_usd` of extra notional
    // rather than being blocked mid-position. Both default to OFF/0 so the
    // existing hard-wall behaviour is unchanged until a user explicitly opts in
    // AND sets a ceiling — there is never a surprise, unbounded overage.
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS volume_auto_overage_enabled BOOLEAN NOT NULL DEFAULT FALSE")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS volume_overage_limit_usd NUMERIC NOT NULL DEFAULT 0")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS performance_net_realized_pnl DECIMAL(15,2) NOT NULL DEFAULT 0.00")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS performance_fee_high_water_mark DECIMAL(15,2) NOT NULL DEFAULT 0.00")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS monthly_volume_addon DECIMAL(15,2) NOT NULL DEFAULT 0.00")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS monthly_volume_addon_spent_usd DECIMAL(15,2) NOT NULL DEFAULT 0.00")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS enterprise_config JSONB")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS confirmation_token TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS two_factor_enabled BOOLEAN NOT NULL DEFAULT FALSE")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS two_factor_secret TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_ip TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_machine_fingerprint TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS terms_accepted BOOLEAN NOT NULL DEFAULT FALSE")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS privacy_accepted BOOLEAN NOT NULL DEFAULT FALSE")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS risk_acknowledged BOOLEAN NOT NULL DEFAULT FALSE")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS risk_acknowledged_at TIMESTAMPTZ")
        .execute(pool)
        .await?;
    // Subscription expiry for crypto/operator-confirmed tiers. NULL = no expiry
    // (free tier or Stripe-managed autopay). The subscription-expiry worker
    // downgrades users past this timestamp.
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS tier_expires_at TIMESTAMPTZ")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS terms_version TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS privacy_version TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS consent_language TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS consented_at TIMESTAMPTZ")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS consent_ip TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE users ADD COLUMN IF NOT EXISTS consent_user_agent TEXT")
        .execute(pool)
        .await?;
    sqlx::query("CREATE UNIQUE INDEX IF NOT EXISTS idx_users_confirmation_token_unique ON users(confirmation_token) WHERE confirmation_token IS NOT NULL")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_users_roles_gin ON users USING GIN (roles)")
        .execute(pool)
        .await?;
    sqlx::query(
        "UPDATE users SET billing_model = 'performance_custom' WHERE billing_model LIKE 'performance_business%' OR billing_model LIKE 'profit_share_business%'",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET billing_model = 'performance_tiered' WHERE billing_model IN ('performance_user_27_9', 'profit_share_user_27_9')",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1190 WHERE billing_model = 'performance_tiered' AND tier = 0 AND performance_fee_bps IN (0, 1290)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1390 WHERE billing_model = 'performance_tiered' AND tier = 1 AND performance_fee_bps = 1490",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1590 WHERE billing_model = 'performance_tiered' AND tier = 2 AND performance_fee_bps = 1690",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1790 WHERE billing_model = 'performance_tiered' AND tier = 3 AND performance_fee_bps = 1890",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1990 WHERE billing_model = 'performance_tiered' AND tier = 4 AND performance_fee_bps = 2090",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET billing_model = 'enterprise_custom', performance_fee_bps = 0 WHERE tier = 5 AND billing_model = 'performance_custom'",
    )
    .execute(pool)
    .await?;
    // Migrate users from the old (rising) performance-fee ladder to the new
    // inverted ladder (higher tier -> lower fee). Only rewrites rows still
    // pinned to the old per-tier defaults so admin overrides are preserved.
    // Old -> new:
    //   tier 0: 1190 -> 1990   (Starter)
    //   tier 1: 1390 -> 1690   (Basic)
    //   tier 2: 1590 -> 1390   (Pro)
    //   tier 3: 1790 ->  990   (Advanced)
    //   tier 4: 1990 ->  590   (VIP)
    //   tier 5: 2190 ->  290   (Fund)
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1990 WHERE billing_model = 'performance_tiered' AND tier = 0 AND performance_fee_bps = 1190",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1690 WHERE billing_model = 'performance_tiered' AND tier = 1 AND performance_fee_bps = 1390",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 1390 WHERE billing_model = 'performance_tiered' AND tier = 2 AND performance_fee_bps = 1590",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 990 WHERE billing_model = 'performance_tiered' AND tier = 3 AND performance_fee_bps = 1790",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 590 WHERE billing_model = 'performance_tiered' AND tier = 4 AND performance_fee_bps = 1990",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET performance_fee_bps = 290 WHERE billing_model = 'performance_tiered' AND tier = 5 AND performance_fee_bps = 2190",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET payment_mode = 'autopay', default_payment_method = 'card', allowed_payment_methods = '[\"card\"]'::jsonb WHERE billing_model IN ('performance_tiered', 'performance_custom')",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE users SET allowed_payment_methods = '[\"card\",\"pix\",\"crypto\",\"bank_transfer\"]'::jsonb WHERE billing_model = 'monthly' AND (allowed_payment_methods IS NULL OR jsonb_array_length(allowed_payment_methods) = 0)",
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS volume_addon_purchases (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            pack_code VARCHAR(32) NOT NULL,
            added_volume DECIMAL(15,2) NOT NULL,
            price_usd DECIMAL(15,2) NOT NULL,
            payment_method VARCHAR(32) NOT NULL,
            billing_window_reset_at TIMESTAMPTZ,
            purchased_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_volume_addon_purchases_user_time ON volume_addon_purchases(user_id, purchased_at DESC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS volume_addon_catalog (
            code VARCHAR(32) PRIMARY KEY,
            added_volume DECIMAL(15,2) NOT NULL,
            price_usd DECIMAL(15,2) NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            sort_order INTEGER NOT NULL DEFAULT 0,
            updated_by UUID REFERENCES users(id),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_volume_addon_catalog_active_sort ON volume_addon_catalog(is_active, sort_order ASC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        INSERT INTO volume_addon_catalog (code, added_volume, price_usd, is_active, sort_order)
        VALUES
            ('volume_10k', 10000.00, 19.00, TRUE, 10),
            ('volume_50k', 50000.00, 69.00, TRUE, 20),
            ('volume_250k', 250000.00, 249.00, TRUE, 30)
        ON CONFLICT (code) DO NOTHING
        "#,
    )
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
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_limit_orders_user_order ON limit_orders(user_id, order_id)",
    )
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

    // Inbound trade webhooks (TradingView / Pine Script alert receiver).
    //
    // `token_hash` is a SHA-256 of the plaintext URL token and is the ONLY
    // representation stored — the plaintext is shown once at creation and is
    // unrecoverable afterwards, so a dump of this table yields no working
    // trigger URLs. `allowed_actions` and `max_quantity` bound the blast radius
    // of a leaked token; see `api::inbound_webhooks` for the full threat model.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS bot_webhook_tokens (
            token_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            bot_id UUID NOT NULL,
            name TEXT NOT NULL DEFAULT 'TradingView alert',
            token_hash TEXT NOT NULL UNIQUE,
            token_prefix TEXT NOT NULL,
            signing_secret_encrypted TEXT,
            shared_secret_encrypted TEXT,
            require_signature BOOLEAN NOT NULL DEFAULT FALSE,
            allowed_actions TEXT[] NOT NULL DEFAULT ARRAY['buy','sell','close']::TEXT[],
            max_quantity NUMERIC,
            default_quantity NUMERIC,
            rate_limit_per_minute INTEGER NOT NULL DEFAULT 12,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            fire_count BIGINT NOT NULL DEFAULT 0,
            last_fired_at TIMESTAMPTZ,
            last_error TEXT,
            revoked_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    // The receiver looks a token up by hash on every fire and it is an
    // unauthenticated path, so this lookup must never degrade to a scan.
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_bot_webhook_tokens_hash_active ON bot_webhook_tokens(token_hash) WHERE is_active = TRUE AND revoked_at IS NULL",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_bot_webhook_tokens_user ON bot_webhook_tokens(user_id, created_at DESC)",
    )
    .execute(pool)
    .await?;

    // Event-based triggers: "when <indicator condition> on <symbol/timeframe>,
    // do <action>". The condition is a scanner `ScanFilter` and the action is a
    // `trading::triggers::TriggerAction`, both stored as JSONB so the vocabulary
    // can grow without a migration.
    //
    // `state` is the edge-trigger machine (armed/fired) and is PERSISTED on
    // purpose: if it lived only in memory, every worker restart would re-arm
    // every trigger and re-fire on the next matching bar. See
    // `trading::triggers` for why edge-triggering is the whole point.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS market_triggers (
            trigger_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            name TEXT NOT NULL DEFAULT 'Trigger',
            symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL DEFAULT '1h',
            condition JSONB NOT NULL,
            action JSONB NOT NULL,
            state TEXT NOT NULL DEFAULT 'armed',
            cooldown_seconds INTEGER NOT NULL DEFAULT 3600,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            fire_count BIGINT NOT NULL DEFAULT 0,
            last_fired_at TIMESTAMPTZ,
            last_evaluated_at TIMESTAMPTZ,
            last_error TEXT,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    // The worker selects active triggers by (symbol, timeframe) on every kline
    // event, so that lookup must be indexed.
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_market_triggers_symbol_tf_active ON market_triggers(symbol, timeframe) WHERE is_active = TRUE",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_market_triggers_user ON market_triggers(user_id, created_at DESC)",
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

    // Append-only log of bot-side tier changes (operator syncs + auto-expiries).
    // Named distinctly from the Frontend backend's richer `subscription_events`
    // (event_type/source/billing_period) so the two never collide if they share a
    // Postgres database. Written via `record_subscription_event`.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS bot_subscription_events (
            event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            from_tier INTEGER,
            to_tier INTEGER NOT NULL,
            reason TEXT NOT NULL,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_bot_subscription_events_user_created ON bot_subscription_events(user_id, created_at DESC)")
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

    // In-flight order ledger: a row is written the instant a live order is
    // accepted by the venue (status='pending') and resolved once the fill is
    // confirmed and recorded. Any row left 'pending' past its grace window is a
    // crash/restart casualty — the reconciliation worker re-queries the venue
    // to determine the true outcome so a real fill is never silently lost.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS pending_orders (
            id UUID PRIMARY KEY,
            user_id UUID NOT NULL,
            org_id UUID,
            bot_id UUID NOT NULL,
            broker_type TEXT NOT NULL,
            venue_symbol TEXT NOT NULL,
            venue_order_id TEXT NOT NULL,
            side TEXT NOT NULL,
            quantity NUMERIC NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INT NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_checked_at TIMESTAMPTZ,
            resolved_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    // Client order id (Binance newClientOrderId): lets the reconciliation
    // worker find an order on the venue even when the submit ACK was lost
    // (timeout / 5xx), so an ambiguous-but-executed order is recoverable. Also
    // relax venue_order_id to NULL — the row is now written BEFORE submit, when
    // the venue id isn't known yet. ADD COLUMN / DROP NOT NULL are idempotent.
    sqlx::query("ALTER TABLE pending_orders ADD COLUMN IF NOT EXISTS client_order_id TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE pending_orders ALTER COLUMN venue_order_id DROP NOT NULL")
        .execute(pool)
        .await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS idx_pending_orders_open ON pending_orders(created_at) WHERE status = 'pending'")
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
            is_testnet BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            rotated_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    // Backfill column for vaults created before testnet support.
    sqlx::query(
        "ALTER TABLE credential_vault ADD COLUMN IF NOT EXISTS is_testnet BOOLEAN NOT NULL DEFAULT FALSE",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_credential_vault_user ON credential_vault(user_id)",
    )
    .execute(pool)
    .await?;

    // Per-tenant Data Encryption Keys (software KMS). One active DEK per scope
    // (user/org), stored WRAPPED under the master keyring (KEK). Customer secrets
    // are encrypted under the tenant DEK; this isolates blast radius and makes
    // KEK rotation a cheap re-wrap. See src/security/tenant_keys.rs.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS tenant_data_keys (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            scope_type TEXT NOT NULL,
            scope_id UUID NOT NULL,
            dek_wrapped TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (scope_type, scope_id)
        )
        "#,
    )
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
            is_testnet BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            rotated_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;
    // Backfill column for vaults created before testnet support.
    sqlx::query(
        "ALTER TABLE org_credential_vault ADD COLUMN IF NOT EXISTS is_testnet BOOLEAN NOT NULL DEFAULT FALSE",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_org_credential_vault_org ON org_credential_vault(org_id)",
    )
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

    // Cross-bot aggregate exposure caps. Live-checked at order time by
    // `RiskService::check_aggregate_exposure`; NULL means no cap (legacy
    // behavior). ADD COLUMN IF NOT EXISTS keeps existing deployments happy.
    sqlx::query("ALTER TABLE risk_limits ADD COLUMN IF NOT EXISTS max_aggregate_notional NUMERIC")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE risk_limits ADD COLUMN IF NOT EXISTS max_symbol_notional NUMERIC")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE org_risk_limits ADD COLUMN IF NOT EXISTS max_aggregate_notional NUMERIC")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE org_risk_limits ADD COLUMN IF NOT EXISTS max_symbol_notional NUMERIC")
        .execute(pool)
        .await?;

    // Max tolerated slippage (bps) — market orders become LIMIT-IOC at
    // quote±bps. NULL = unbounded (plain MARKET), preserving legacy behavior.
    sqlx::query("ALTER TABLE risk_limits ADD COLUMN IF NOT EXISTS max_slippage_bps NUMERIC")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE org_risk_limits ADD COLUMN IF NOT EXISTS max_slippage_bps NUMERIC")
        .execute(pool)
        .await?;

    // Per-org tamper-evidence hash chain over org_audit_events (opt-in via
    // ORG_AUDIT_HASH_CHAIN). chain_seq gives each org's chain a stable total
    // order; row_hash = sha256(prev_hash || canonical(row)) so any edit,
    // delete or reorder is detectable via the verify endpoint.
    sqlx::query("ALTER TABLE org_audit_events ADD COLUMN IF NOT EXISTS chain_seq BIGSERIAL")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE org_audit_events ADD COLUMN IF NOT EXISTS prev_hash TEXT")
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE org_audit_events ADD COLUMN IF NOT EXISTS row_hash TEXT")
        .execute(pool)
        .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_org_audit_events_org_seq ON org_audit_events (org_id, chain_seq)",
    )
    .execute(pool)
    .await?;

    // Org governance policy — "compliance as code". Deployment-time rules
    // that complement the order-time org_risk_limits: whether Paper→Live
    // strategy promotion needs a second admin's sign-off (four-eyes), how
    // long a strategy must paper-trade before going live, and which
    // exchanges / what leverage live bots may be created with. One row per
    // org; absence of a row (or NULL fields) means no restriction.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_policies (
            org_id UUID PRIMARY KEY REFERENCES organizations(org_id) ON DELETE CASCADE,
            require_live_approval BOOLEAN NOT NULL DEFAULT FALSE,
            min_paper_days INTEGER,
            allowed_live_exchanges TEXT[],
            max_live_leverage INTEGER,
            updated_by UUID,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;

    // Four-eyes sign-offs for Paper→Live strategy promotion. An approval is
    // bound to the strategy's exact config hash (the same anti-drift rule
    // walk-forward evidence follows) and is consumed by the transition that
    // uses it, so one sign-off authorizes exactly one go-live of exactly the
    // reviewed configuration.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS strategy_live_approvals (
            approval_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            strategy_owner_id UUID NOT NULL,
            strategy_id UUID NOT NULL,
            config_hash TEXT NOT NULL,
            approved_by UUID NOT NULL,
            note TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            consumed_at TIMESTAMPTZ,
            UNIQUE (org_id, strategy_id, config_hash, approved_by)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_strategy_live_approvals_strategy ON strategy_live_approvals (strategy_id, config_hash)",
    )
    .execute(pool)
    .await?;

    // IP allowlist (CIDR strings) — when non-empty, members of this org may
    // only call the API from matching addresses. Enforced in the auth
    // middleware; standard enterprise security-questionnaire item.
    sqlx::query("ALTER TABLE org_policies ADD COLUMN IF NOT EXISTS allowed_ip_cidrs TEXT[]")
        .execute(pool)
        .await?;

    // Auto circuit-breaker limits (consecutive losing closes; intraday
    // give-back fraction from peak realized PnL) + the correlation-adjusted
    // exposure cap. NULL = disabled.
    for tbl in ["risk_limits", "org_risk_limits"] {
        sqlx::query(&format!("ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS max_consecutive_losses INTEGER"))
            .execute(pool)
            .await?;
        sqlx::query(&format!("ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS max_daily_drawdown_pct NUMERIC"))
            .execute(pool)
            .await?;
        sqlx::query(&format!("ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS max_correlation_adjusted_notional NUMERIC"))
            .execute(pool)
            .await?;
    }

    // "Risk Management Layer" (Phase 5) config: percentage-of-equity portfolio
    // caps, position-level rules, and tiered equity-drawdown circuit breakers.
    // All NULL = disabled, so existing deployments are unaffected until set.
    for tbl in ["risk_limits", "org_risk_limits"] {
        for col in [
            "max_total_exposure_pct NUMERIC",
            "max_single_position_pct NUMERIC",
            "max_concurrent_positions INTEGER",
            "max_daily_trades INTEGER",
            "max_portfolio_leverage NUMERIC",
            "require_stop_loss BOOLEAN",
            "min_position_usd NUMERIC",
            "gap_risk_multiplier NUMERIC",
            "daily_dd_reduce_pct NUMERIC",
            "daily_dd_halt_pct NUMERIC",
            "weekly_dd_reduce_pct NUMERIC",
            "weekly_dd_halt_pct NUMERIC",
            "peak_dd_halt_pct NUMERIC",
            "dd_reduce_size_mult NUMERIC",
            "breaker_action TEXT",
            "hard_halted BOOLEAN",
        ] {
            sqlx::query(&format!("ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS {col}"))
                .execute(pool)
                .await?;
        }
    }

    // Per-scope mark-to-market equity state driving the tiered drawdown
    // breakers. `peak_equity` is the all-time high-water mark; the day/week
    // anchors reset the daily/weekly drawdown references. `reduce_until` /
    // `halt_until` are the active breaker windows (rest-of-day or rest-of-week)
    // written by the evaluator and read live by the pre-trade gate. The scope
    // key mirrors `risk_limits` so a bot, user or org can each carry its own
    // equity curve.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS risk_equity_state (
            owner_id UUID NOT NULL,
            owner_kind TEXT NOT NULL,
            scope_type TEXT NOT NULL,
            scope_id UUID NOT NULL,
            current_equity NUMERIC,
            peak_equity NUMERIC,
            day_date DATE,
            day_start_equity NUMERIC,
            week_start DATE,
            week_start_equity NUMERIC,
            reduce_until TIMESTAMPTZ,
            halt_until TIMESTAMPTZ,
            last_reason TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (owner_id, owner_kind, scope_type, scope_id)
        )
        "#,
    )
    .execute(pool)
    .await?;

    // Breaker-attribution columns:
    //   * `capital_base`  — a BOT scope's equity curve is capital_base + the
    //     bot's own mark-to-market PnL (not the shared account's equity). The
    //     base is frozen at the first observation.
    //   * `account_scope_id` — on a BOT row: the exchange-account scope the bot
    //     trades on, so the pre-trade gate can honour that account's breaker.
    //   * `flows_applied_through` — on an ACCOUNT row: external cash flows
    //     recorded after this instant have not yet shifted the anchors.
    for ddl in [
        "ALTER TABLE risk_equity_state ADD COLUMN IF NOT EXISTS capital_base NUMERIC",
        "ALTER TABLE risk_equity_state ADD COLUMN IF NOT EXISTS account_scope_id UUID",
        "ALTER TABLE risk_equity_state ADD COLUMN IF NOT EXISTS flows_applied_through TIMESTAMPTZ",
    ] {
        sqlx::query(ddl).execute(pool).await?;
    }

    // External cash flows (deposits +, withdrawals −) per exchange account, so
    // the drawdown breakers don't read moving money as a gain or a loss.
    // `external_id` de-duplicates imports; manual entries get a random one.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS risk_cash_flows (
            flow_id UUID PRIMARY KEY,
            user_id UUID NOT NULL,
            account_scope_id UUID NOT NULL,
            amount NUMERIC NOT NULL,
            occurred_at TIMESTAMPTZ NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            source TEXT NOT NULL,
            external_id TEXT NOT NULL,
            note TEXT,
            UNIQUE (user_id, account_scope_id, source, external_id)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_risk_cash_flows_account_recorded \
         ON risk_cash_flows (user_id, account_scope_id, recorded_at)",
    )
    .execute(pool)
    .await?;

    // Live protective-exit runtime state (stop-loss / take-profit / trailing /
    // partial / break-even / time). One row per open position; seeded when a
    // position opens, updated each evaluation (peak/latches/fired rungs), and
    // deleted when the position closes. Read by both the on-tick hook and the
    // stop-loss monitor worker. See `trading::protective_exit`.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS position_exit_state (
            user_id UUID NOT NULL,
            bot_id UUID NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            entry_price DOUBLE PRECISION NOT NULL,
            entry_time_ms BIGINT NOT NULL,
            best_price DOUBLE PRECISION NOT NULL,
            break_even_armed BOOLEAN NOT NULL DEFAULT FALSE,
            trailing_armed BOOLEAN NOT NULL DEFAULT FALSE,
            stop_partial_done BOOLEAN NOT NULL DEFAULT FALSE,
            rungs_done INTEGER NOT NULL DEFAULT 0,
            bars_held INTEGER NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (user_id, bot_id, symbol)
        )
        "#,
    )
    .execute(pool)
    .await?;

    // Cross-symbol return correlations, refreshed periodically by a worker and
    // read live by the correlation-adjusted exposure check. `symbol_a < symbol_b`
    // (uppercased) is enforced by the writer so each pair is stored once.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS symbol_correlations (
            symbol_a TEXT NOT NULL,
            symbol_b TEXT NOT NULL,
            correlation DOUBLE PRECISION NOT NULL,
            sample_size INTEGER NOT NULL DEFAULT 0,
            window_label TEXT NOT NULL DEFAULT '',
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (symbol_a, symbol_b)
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

    // Intraday high-water mark of realized PnL, for the give-back breaker, and
    // the trade-count cap (FILLED entries per scope per day). Both run after
    // the CREATE TABLEs above: altering first broke every fresh database.
    for tbl in ["risk_daily_metrics", "org_risk_daily_metrics"] {
        sqlx::query(&format!("ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS peak_realized_pnl NUMERIC NOT NULL DEFAULT 0"))
            .execute(pool)
            .await?;
        sqlx::query(&format!("ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS trades_count INTEGER NOT NULL DEFAULT 0"))
            .execute(pool)
            .await?;
    }

    // Org-scoped webhook subscriptions + the per-attempt delivery queue
    // the dispatcher worker scans every ~2s. Without these the worker
    // floods the log with `relation "webhook_deliveries" does not exist`.
    // Mirror of migrations/20260515000005_add_org_webhooks.sql.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_webhooks (
            webhook_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            url TEXT NOT NULL,
            signing_secret_encrypted TEXT NOT NULL,
            event_types TEXT[] NOT NULL DEFAULT '{}',
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            max_attempts INT NOT NULL DEFAULT 7 CHECK (max_attempts BETWEEN 1 AND 12),
            created_by UUID,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_success_at TIMESTAMPTZ,
            last_failure_at TIMESTAMPTZ,
            consecutive_failures INT NOT NULL DEFAULT 0
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query("CREATE INDEX IF NOT EXISTS idx_org_webhooks_org_active ON org_webhooks(org_id, is_active)")
        .execute(pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS webhook_deliveries (
            delivery_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            webhook_id UUID NOT NULL REFERENCES org_webhooks(webhook_id) ON DELETE CASCADE,
            org_id UUID NOT NULL,
            event_id UUID NOT NULL,
            event_type TEXT NOT NULL,
            payload JSONB NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            attempt_count INT NOT NULL DEFAULT 0,
            next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_http_status INT,
            last_response_body TEXT,
            last_error TEXT,
            duration_ms INT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_due \
         ON webhook_deliveries(next_attempt_at) WHERE status IN ('queued', 'failed')",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_webhook_recent \
         ON webhook_deliveries(webhook_id, created_at DESC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_org_created \
         ON webhook_deliveries(org_id, created_at DESC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_webhook_deliveries_webhook_event \
         ON webhook_deliveries(webhook_id, event_id)",
    )
    .execute(pool)
    .await?;

    // engine_heartbeats — system-wide per-minute liveness bucket powering
    // /api/sla. Mirror of migrations/20260515000008_add_engine_heartbeats.sql.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS engine_heartbeats (
            minute_bucket TIMESTAMPTZ PRIMARY KEY,
            source TEXT NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_engine_heartbeats_recorded \
         ON engine_heartbeats(recorded_at DESC)",
    )
    .execute(pool)
    .await?;

    // Organization extensions added by migrations 20260515000006 (max_exchanges),
    // 20260515000007 (audit_retention), 20260515000009 (branding),
    // 20260515000011 (max_users). Columns use ADD COLUMN IF NOT EXISTS
    // (idempotent). Constraints are wrapped in a DO/EXCEPTION block so
    // re-running the schema init on a DB that already has them is a no-op.
    sqlx::query(
        r#"
        ALTER TABLE organizations
            ADD COLUMN IF NOT EXISTS max_exchanges INTEGER,
            ADD COLUMN IF NOT EXISTS audit_retention_days INTEGER,
            ADD COLUMN IF NOT EXISTS max_users INTEGER,
            ADD COLUMN IF NOT EXISTS brand_name TEXT,
            ADD COLUMN IF NOT EXISTS accent_color TEXT,
            ADD COLUMN IF NOT EXISTS secondary_color TEXT,
            ADD COLUMN IF NOT EXISTS logo_url TEXT,
            ADD COLUMN IF NOT EXISTS favicon_url TEXT,
            ADD COLUMN IF NOT EXISTS theme_mode TEXT
        "#,
    )
    .execute(pool)
    .await?;

    // Named CHECK constraints — wrap each in a DO/EXCEPTION block so a
    // second run on a DB that already has the constraint doesn't fail.
    for stmt in [
        "ALTER TABLE organizations ADD CONSTRAINT organizations_max_exchanges_positive \
         CHECK (max_exchanges IS NULL OR max_exchanges >= 0)",
        "ALTER TABLE organizations ADD CONSTRAINT organizations_audit_retention_min_7 \
         CHECK (audit_retention_days IS NULL OR audit_retention_days >= 7)",
        "ALTER TABLE organizations ADD CONSTRAINT organizations_max_users_non_negative \
         CHECK (max_users IS NULL OR max_users >= 0)",
        "ALTER TABLE organizations ADD CONSTRAINT organizations_accent_hex \
         CHECK (accent_color IS NULL OR accent_color ~ '^#[0-9a-fA-F]{6}$')",
        "ALTER TABLE organizations ADD CONSTRAINT organizations_secondary_hex \
         CHECK (secondary_color IS NULL OR secondary_color ~ '^#[0-9a-fA-F]{6}$')",
        "ALTER TABLE organizations ADD CONSTRAINT organizations_theme_mode_enum \
         CHECK (theme_mode IS NULL OR theme_mode IN ('dark', 'light', 'auto'))",
    ] {
        let wrapped = format!(
            "DO $$ BEGIN {}; EXCEPTION WHEN duplicate_object THEN NULL; END $$;",
            stmt
        );
        sqlx::query(&wrapped).execute(pool).await?;
    }

    // Desks + bot/desk assignments (migration 20260515000010).
    sqlx::query(
        r#"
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
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_desks_org_active_name \
         ON desks(org_id, lower(name)) WHERE is_active",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_desks_org_active \
         ON desks(org_id) WHERE is_active",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS bot_desk_assignments (
            bot_id UUID PRIMARY KEY,
            desk_id UUID NOT NULL REFERENCES desks(desk_id) ON DELETE CASCADE,
            org_id UUID NOT NULL,
            assigned_by UUID,
            assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_bot_desk_org_desk \
         ON bot_desk_assignments(org_id, desk_id)",
    )
    .execute(pool)
    .await?;

    // Fund tier → asset-manager product (migration 20260604000014).
    // Mirror of migrations/20260604000014_add_fund_asset_manager.sql.
    // The manager is the legal principal; platform never takes custody.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS funds (
            fund_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            manager_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            org_id UUID REFERENCES organizations(org_id) ON DELETE SET NULL,
            name TEXT NOT NULL,
            description TEXT,
            status TEXT NOT NULL DEFAULT 'active',
            adviser_attestation BOOLEAN NOT NULL DEFAULT FALSE,
            base_fee_bps INTEGER NOT NULL DEFAULT 0,
            perf_fee_bps INTEGER NOT NULL DEFAULT 0,
            hwm_mode TEXT NOT NULL DEFAULT 'per_client',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT funds_name_not_blank CHECK (length(trim(name)) > 0),
            CONSTRAINT funds_status_valid CHECK (status IN ('active','paused','closed')),
            CONSTRAINT funds_hwm_valid CHECK (hwm_mode IN ('per_client','none')),
            CONSTRAINT funds_fees_nonneg CHECK (base_fee_bps >= 0 AND perf_fee_bps >= 0),
            CONSTRAINT funds_perf_fee_sane CHECK (perf_fee_bps <= 5000)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_funds_manager_active \
         ON funds(manager_user_id) WHERE status = 'active'",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS managed_accounts (
            managed_account_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
            client_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            client_credential_id UUID,
            alias TEXT,
            allocation_target_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'pending_consent',
            consent_granted_at TIMESTAMPTZ,
            consent_scope JSONB,
            revoked_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT managed_status_valid
                CHECK (status IN ('pending_consent','active','paused','revoked')),
            CONSTRAINT managed_alloc_nonneg CHECK (allocation_target_usd >= 0),
            CONSTRAINT managed_active_requires_consent
                CHECK (status <> 'active' OR consent_granted_at IS NOT NULL),
            CONSTRAINT uq_managed_fund_client UNIQUE (fund_id, client_user_id)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_managed_fund_status \
         ON managed_accounts(fund_id, status)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_managed_client \
         ON managed_accounts(client_user_id)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS fund_strategy_deployments (
            deployment_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
            strategy_kind TEXT NOT NULL,
            shared_params JSONB NOT NULL DEFAULT '{}'::jsonb,
            target_account_ids UUID[] NOT NULL DEFAULT '{}',
            per_account_sizing TEXT NOT NULL DEFAULT 'by_aum',
            status TEXT NOT NULL DEFAULT 'active',
            created_by UUID,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT deploy_sizing_valid
                CHECK (per_account_sizing IN ('equal','by_aum','by_risk')),
            CONSTRAINT deploy_status_valid
                CHECK (status IN ('active','paused','stopped')),
            CONSTRAINT deploy_kind_not_blank CHECK (length(trim(strategy_kind)) > 0)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_deploy_fund_status \
         ON fund_strategy_deployments(fund_id, status)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS fund_accounting (
            entry_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
            managed_account_id UUID NOT NULL REFERENCES managed_accounts(managed_account_id) ON DELETE CASCADE,
            period_start TIMESTAMPTZ NOT NULL,
            period_end TIMESTAMPTZ NOT NULL,
            start_equity_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            end_equity_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            pnl_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            hwm_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            cash_in_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            cash_out_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            mgmt_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            perf_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT acct_period_ordered CHECK (period_end >= period_start)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_acct_fund_period \
         ON fund_accounting(fund_id, period_end)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_acct_account_period \
         ON fund_accounting(managed_account_id, period_end)",
    )
    .execute(pool)
    .await?;

    // Fund fee settlement: accrue → invoice → settle (migration 20260818000018).
    //
    // The platform is a SYSTEM OF RECORD here, not a payment rail. Client
    // credentials are withdrawal-disabled by hard gate, and the platform
    // deliberately never custodies or remits client money — a payment row
    // records that a settlement happened out-of-band, it never causes one.

    // Makes accrual idempotent. Non-fatal: a legacy ledger may already hold
    // duplicate client-periods, and that must not take the whole backend down
    // at boot. It IS a billing correctness problem though — each duplicate has
    // double-counted a performance fee — so it is logged loudly for an operator
    // to reconcile, and invoicing stays available for every other account.
    if let Err(e) = sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_acct_account_period \
         ON fund_accounting(managed_account_id, period_start, period_end)",
    )
    .execute(pool)
    .await
    {
        warn!(
            error = %e,
            "Could not create uq_acct_account_period — fund_accounting likely holds \
             duplicate (managed_account_id, period_start, period_end) rows. Fee accrual \
             is NOT idempotent until these are reconciled; duplicates double-charge \
             performance fees."
        );
    }

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS fund_fee_invoices (
            invoice_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
            managed_account_id UUID NOT NULL REFERENCES managed_accounts(managed_account_id) ON DELETE CASCADE,
            period_start TIMESTAMPTZ NOT NULL,
            period_end TIMESTAMPTZ NOT NULL,
            mgmt_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            perf_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            total_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            platform_fee_bps INTEGER NOT NULL DEFAULT 0,
            platform_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'issued',
            notes TEXT,
            issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            voided_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT invoice_period_ordered CHECK (period_end >= period_start),
            CONSTRAINT invoice_status_valid CHECK (status IN ('issued', 'settled', 'void')),
            CONSTRAINT invoice_amounts_nonneg CHECK (
                mgmt_fee_usd >= 0 AND perf_fee_usd >= 0 AND total_fee_usd >= 0
                AND platform_fee_usd >= 0 AND platform_fee_bps >= 0
            ),
            CONSTRAINT invoice_void_has_timestamp CHECK (
                (status = 'void') = (voided_at IS NOT NULL)
            )
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fee_invoice_fund \
         ON fund_fee_invoices(fund_id, issued_at DESC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fee_invoice_account \
         ON fund_fee_invoices(managed_account_id, issued_at DESC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fee_invoice_open \
         ON fund_fee_invoices(managed_account_id) WHERE status = 'issued'",
    )
    .execute(pool)
    .await?;

    // UNIQUE(entry_id) is the double-billing guard: an accrual can appear on at
    // most one invoice, which is what makes "uninvoiced accruals" well-defined.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS fund_fee_invoice_lines (
            line_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            invoice_id UUID NOT NULL REFERENCES fund_fee_invoices(invoice_id) ON DELETE CASCADE,
            entry_id UUID NOT NULL UNIQUE REFERENCES fund_accounting(entry_id) ON DELETE RESTRICT,
            period_start TIMESTAMPTZ NOT NULL,
            period_end TIMESTAMPTZ NOT NULL,
            mgmt_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            perf_fee_usd NUMERIC(20,2) NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT line_amounts_nonneg CHECK (mgmt_fee_usd >= 0 AND perf_fee_usd >= 0)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fee_line_invoice ON fund_fee_invoice_lines(invoice_id)",
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS fund_fee_payments (
            payment_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            invoice_id UUID NOT NULL REFERENCES fund_fee_invoices(invoice_id) ON DELETE CASCADE,
            fund_id UUID NOT NULL REFERENCES funds(fund_id) ON DELETE CASCADE,
            managed_account_id UUID NOT NULL REFERENCES managed_accounts(managed_account_id) ON DELETE CASCADE,
            amount_usd NUMERIC(20,2) NOT NULL,
            method TEXT NOT NULL,
            external_ref TEXT,
            notes TEXT,
            recorded_by UUID,
            settled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT payment_method_valid CHECK (
                method IN ('bank_transfer', 'crypto_transfer', 'exchange_transfer', 'offset', 'adjustment')
            ),
            CONSTRAINT payment_amount_signed CHECK (
                (method = 'adjustment') OR (amount_usd > 0)
            ),
            CONSTRAINT payment_amount_nonzero CHECK (amount_usd <> 0)
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fee_payment_invoice \
         ON fund_fee_payments(invoice_id, settled_at)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fee_payment_account \
         ON fund_fee_payments(managed_account_id, settled_at DESC)",
    )
    .execute(pool)
    .await?;

    // SAML IdP configs (migration 20260515000012).
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_saml_idp_configs (
            org_id UUID PRIMARY KEY REFERENCES organizations(org_id) ON DELETE CASCADE,
            is_enabled BOOLEAN NOT NULL DEFAULT FALSE,
            idp_entity_id TEXT NOT NULL,
            idp_sso_url TEXT NOT NULL,
            idp_slo_url TEXT,
            idp_x509_certificate TEXT NOT NULL,
            name_id_format TEXT NOT NULL DEFAULT
                'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
            attribute_mapping JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_by UUID,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT org_saml_idp_entity_not_blank
                CHECK (length(trim(idp_entity_id)) > 0),
            CONSTRAINT org_saml_idp_sso_url_not_blank
                CHECK (length(trim(idp_sso_url)) > 0),
            CONSTRAINT org_saml_idp_cert_not_blank
                CHECK (length(trim(idp_x509_certificate)) > 0)
        )
        "#,
    )
    .execute(pool)
    .await?;

    // Org API keys + per-key usage (migration 20260515000013).
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_api_keys (
            key_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id UUID NOT NULL REFERENCES organizations(org_id) ON DELETE CASCADE,
            user_id UUID NOT NULL,
            prefix TEXT NOT NULL UNIQUE,
            secret_hash TEXT NOT NULL,
            label TEXT,
            scopes TEXT[] NOT NULL DEFAULT '{}',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_used_at TIMESTAMPTZ,
            expires_at TIMESTAMPTZ,
            revoked_at TIMESTAMPTZ,
            CONSTRAINT org_api_keys_prefix_len CHECK (length(prefix) = 12),
            CONSTRAINT org_api_keys_expiry_after_creation CHECK (
                expires_at IS NULL OR expires_at > created_at
            )
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_org_api_keys_org_active \
         ON org_api_keys(org_id) WHERE revoked_at IS NULL",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS org_api_key_usage (
            usage_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            key_id UUID NOT NULL REFERENCES org_api_keys(key_id) ON DELETE CASCADE,
            org_id UUID NOT NULL,
            used_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            ip TEXT,
            user_agent TEXT,
            status INT
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_org_api_key_usage_key_recent \
         ON org_api_key_usage(key_id, used_at DESC)",
    )
    .execute(pool)
    .await?;

    // Event-bus audit archive (migration 20260516000013).
    sqlx::query(
        r#"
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
        )
        "#,
    )
    .execute(pool)
    .await?;
    for stmt in [
        "CREATE INDEX IF NOT EXISTS idx_event_audit_log_occurred_at \
         ON event_audit_log (occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_event_audit_log_type_occurred \
         ON event_audit_log (event_type, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_event_audit_log_user_occurred \
         ON event_audit_log (user_id, occurred_at DESC) WHERE user_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_event_audit_log_org_occurred \
         ON event_audit_log (org_id, occurred_at DESC) WHERE org_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_event_audit_log_correlation \
         ON event_audit_log (correlation_id) WHERE correlation_id IS NOT NULL",
    ] {
        sqlx::query(stmt).execute(pool).await?;
    }

    // users.password_hash widened to TEXT (migration 20260310000004).
    // Idempotent: a TEXT column re-typed to TEXT is a no-op.
    sqlx::query("ALTER TABLE users ALTER COLUMN password_hash TYPE TEXT")
        .execute(pool)
        .await?;

    // Trackable QR codes for admin marketing campaigns: each row is a campaign
    // QR that redirects scanners to `target_path` while counting scans and
    // (registration) conversions. Mirror of migrations/20260607000015_add_qr_codes.sql.
    sqlx::query(
        r#"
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
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_qr_codes_active_created \
         ON qr_codes(is_active, created_at DESC)",
    )
    .execute(pool)
    .await?;

    // Per-event log (scan / conversion) behind the denormalized counters above.
    // The partial unique index makes registration-conversion attribution
    // idempotent: a given user converts a given code at most once.
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS qr_code_events (
            event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            qr_id UUID NOT NULL REFERENCES qr_codes(id) ON DELETE CASCADE,
            event_type TEXT NOT NULL,
            user_id UUID,
            referrer TEXT,
            user_agent TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT qr_code_events_type_valid CHECK (event_type IN ('scan','conversion'))
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_qr_code_events_qr_created \
         ON qr_code_events(qr_id, created_at DESC)",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_qr_conversion_user \
         ON qr_code_events(qr_id, user_id) \
         WHERE event_type = 'conversion' AND user_id IS NOT NULL",
    )
    .execute(pool)
    .await?;

    // User-uploaded research datasets (unified data layer, Namespace::User).
    // Metadata only — the normalized CSV lives at
    // past_data/user_{user_id}/{slug}.csv. The slug CHECK matches the
    // registry's path-safety regex; UNIQUE(user_id, slug) makes re-upload an
    // explicit replace. Mirror of migrations/20260702000017_add_user_datasets.sql.
    sqlx::query(
        r#"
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
        )
        "#,
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_user_datasets_user_created \
         ON user_datasets(user_id, created_at DESC)",
    )
    .execute(pool)
    .await?;

    // Agon risk desk: events, evidence, proposals, settlements, preferences.
    crate::agon::store::ensure_schema(pool).await?;

    Ok(())
}
