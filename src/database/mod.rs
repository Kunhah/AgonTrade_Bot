pub mod cassandra;
pub mod cassandra_helpers;
pub mod valkey;

pub use cassandra::CassandraClient;
pub use valkey::{ValkeyClient, BotCacheValkey, SessionCache, RateLimitCache, BotState};

use anyhow::Result;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::Duration;

pub async fn create_pool(database_url: &str) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(50)
        .acquire_timeout(Duration::from_secs(30))
        .connect(database_url)
        .await?;
    
    // Run migrations
    sqlx::migrate!("./migrations").run(&pool).await?;
    
    Ok(pool)
}

/// Return a lazily-connected pool when Postgres is disabled.
/// This avoids attempting a real network connection at startup.
pub fn create_pool_disabled(database_url: &str) -> Result<PgPool> {
    PgPoolOptions::new().connect_lazy(database_url).map_err(Into::into)
}

pub async fn test_connection(pool: &PgPool) -> Result<()> {
    sqlx::query("SELECT 1").fetch_one(pool).await?;
    Ok(())
}
