use anyhow::{Context, Result, ensure};
use bb8_redis::{RedisConnectionManager, bb8, redis};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::{env, sync::Arc, time::Duration};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::models::TradingBot;

pub type ValkeyPool = bb8::Pool<RedisConnectionManager>;

const DEFAULT_POOL_MAX_SIZE: u32 = 20;
const DEFAULT_POOL_MIN_IDLE: u32 = 5;
const DEFAULT_POOL_CONN_TIMEOUT_SECS: u64 = 5;
const DEFAULT_BOT_ACTIVE_TTL_SECS: u64 = 1_800;
const DEFAULT_BOT_INACTIVE_TTL_SECS: u64 = 21_600;
const DEFAULT_SIGNAL_TTL_SECS: u64 = 180;
const DEFAULT_INSTANCE_BOTS_TTL_SECS: u64 = 1_800;

const RELEASE_LOCK_LUA: &str = r#"
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
"#;

const EXTEND_LOCK_LUA: &str = r#"
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("EXPIRE", KEYS[1], ARGV[2])
else
    return 0
end
"#;

const SLIDING_WINDOW_CHECK_AND_INCREMENT_LUA: &str = r#"
local now = tonumber(ARGV[1])
local window_seconds = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local bucket_seconds = tonumber(ARGV[4])

local bucket_start = now - (now % bucket_seconds)
local window_start = now - window_seconds + 1
local expire_after = window_seconds + bucket_seconds

local buckets = redis.call("HGETALL", KEYS[1])
local current_total = 0
local stale_fields = {}

for i = 1, #buckets, 2 do
    local field = buckets[i]
    local bucket_time = tonumber(field)
    local count = tonumber(buckets[i + 1]) or 0

    if bucket_time ~= nil and bucket_time >= window_start then
        current_total = current_total + count
    else
        table.insert(stale_fields, field)
    end
end

if #stale_fields > 0 then
    redis.call("HDEL", KEYS[1], unpack(stale_fields))
end

if current_total >= limit then
    redis.call("EXPIRE", KEYS[1], expire_after)
    return {0, 0, current_total}
end

local updated_bucket_count = redis.call("HINCRBY", KEYS[1], tostring(bucket_start), 1)
local updated_total = current_total + 1
redis.call("EXPIRE", KEYS[1], expire_after)

return {1, limit - updated_total, updated_total}
"#;

const SLIDING_WINDOW_COUNT_LUA: &str = r#"
local now = tonumber(ARGV[1])
local window_seconds = tonumber(ARGV[2])
local bucket_seconds = tonumber(ARGV[3])

local window_start = now - window_seconds + 1
local expire_after = window_seconds + bucket_seconds

local buckets = redis.call("HGETALL", KEYS[1])
local current_total = 0
local stale_fields = {}

for i = 1, #buckets, 2 do
    local field = buckets[i]
    local bucket_time = tonumber(field)
    local count = tonumber(buckets[i + 1]) or 0

    if bucket_time ~= nil and bucket_time >= window_start then
        current_total = current_total + count
    else
        table.insert(stale_fields, field)
    end
end

if #stale_fields > 0 then
    redis.call("HDEL", KEYS[1], unpack(stale_fields))
end

if current_total > 0 then
    redis.call("EXPIRE", KEYS[1], expire_after)
end

return current_total
"#;

fn env_u32(key: &str, default: u32) -> u32 {
    match env::var(key) {
        Ok(raw) => match raw.parse::<u32>() {
            Ok(v) if v > 0 => v,
            _ => {
                warn!("Invalid {}, using default {}", key, default);
                default
            }
        },
        Err(_) => default,
    }
}

fn env_u64(key: &str, default: u64) -> u64 {
    match env::var(key) {
        Ok(raw) => match raw.parse::<u64>() {
            Ok(v) if v > 0 => v,
            _ => {
                warn!("Invalid {}, using default {}", key, default);
                default
            }
        },
        Err(_) => default,
    }
}

#[derive(Clone)]
pub struct ValkeyClient {
    pool: ValkeyPool,
}

impl ValkeyClient {
    pub async fn new(valkey_url: &str) -> Result<Self> {
        let pool_max_size = env_u32("VALKEY_POOL_MAX_SIZE", DEFAULT_POOL_MAX_SIZE);
        let pool_min_idle = env_u32("VALKEY_POOL_MIN_IDLE", DEFAULT_POOL_MIN_IDLE);
        let pool_conn_timeout_secs = env_u64(
            "VALKEY_POOL_CONN_TIMEOUT_SECS",
            DEFAULT_POOL_CONN_TIMEOUT_SECS,
        );

        info!(
            "Connecting to Valkey (pool_max_size={}, min_idle={}, conn_timeout_secs={})",
            pool_max_size, pool_min_idle, pool_conn_timeout_secs
        );

        let manager = RedisConnectionManager::new(valkey_url)
            .context("Failed to create Valkey connection manager")?;

        let pool = bb8::Pool::builder()
            .max_size(pool_max_size)
            .min_idle(Some(pool_min_idle))
            .connection_timeout(Duration::from_secs(pool_conn_timeout_secs))
            .build(manager)
            .await
            .context("Failed to create Valkey connection pool")?;

        info!("Connected to Valkey");
        Ok(Self { pool })
    }

    pub async fn from_env() -> Result<Self> {
        let valkey_url =
            env::var("VALKEY_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        Self::new(&valkey_url).await
    }

    pub fn pool(&self) -> &ValkeyPool {
        &self.pool
    }

    pub async fn get_conn(&self) -> Result<bb8::PooledConnection<'_, RedisConnectionManager>> {
        self.pool
            .get()
            .await
            .context("Failed to get Valkey connection from pool")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotState {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub created_at: Option<i64>,
    pub is_active: bool,
    pub instance_id: Option<String>,
    pub heartbeat_at: Option<i64>,
    pub lease_expires_at: Option<i64>,
    pub last_signal_at: Option<i64>,
}

impl BotState {
    pub fn from_trading_bot(bot: &TradingBot, instance_id: Option<String>) -> Self {
        Self {
            bot_id: bot.id,
            user_id: bot.user_id,
            name: bot.name.clone(),
            broker: bot.broker.clone(),
            symbol: bot.symbol.clone(),
            created_at: Some(bot.created_at.timestamp_millis()),
            is_active: bot.is_active,
            instance_id,
            heartbeat_at: bot.heartbeat_at.map(|ts| ts.timestamp_millis()),
            lease_expires_at: bot.lease_expires_at.map(|ts| ts.timestamp_millis()),
            last_signal_at: bot.last_signal_at.map(|ts| ts.timestamp_millis()),
        }
    }
}

#[derive(Clone)]
pub struct BotCacheValkey {
    valkey: Arc<ValkeyClient>,
    bot_active_ttl_seconds: u64,
    bot_inactive_ttl_seconds: u64,
    signal_ttl_seconds: u64,
    instance_bots_ttl_seconds: u64,
}

impl BotCacheValkey {
    pub fn new(valkey: Arc<ValkeyClient>) -> Self {
        Self {
            valkey,
            bot_active_ttl_seconds: env_u64(
                "VALKEY_BOT_ACTIVE_TTL_SECS",
                DEFAULT_BOT_ACTIVE_TTL_SECS,
            ),
            bot_inactive_ttl_seconds: env_u64(
                "VALKEY_BOT_INACTIVE_TTL_SECS",
                DEFAULT_BOT_INACTIVE_TTL_SECS,
            ),
            signal_ttl_seconds: env_u64("VALKEY_SIGNAL_TTL_SECS", DEFAULT_SIGNAL_TTL_SECS),
            instance_bots_ttl_seconds: env_u64(
                "VALKEY_INSTANCE_BOTS_TTL_SECS",
                DEFAULT_INSTANCE_BOTS_TTL_SECS,
            ),
        }
    }

    fn bot_key(bot_id: &Uuid) -> String {
        format!("bot:{}", bot_id)
    }

    fn user_bots_key(user_id: &Uuid) -> String {
        format!("user:{}:bots", user_id)
    }

    fn active_bots_key() -> String {
        "bots:active".to_string()
    }

    fn instance_bots_key(instance_id: &str) -> String {
        format!("instance:{}:bots", instance_id)
    }

    fn bot_lock_key(bot_id: &Uuid) -> String {
        format!("lock:bot:{}", bot_id)
    }

    async fn get_indexed_bots(&self, index_key: &str, only_active: bool) -> Result<Vec<BotState>> {
        let mut conn = self.valkey.get_conn().await?;
        let bot_ids: Vec<String> = conn.smembers(index_key).await?;
        if bot_ids.is_empty() {
            return Ok(Vec::new());
        }

        let keys: Vec<String> = bot_ids.iter().map(|id| format!("bot:{}", id)).collect();
        let values: Vec<Option<String>> = conn.mget(keys).await?;

        let mut bots = Vec::with_capacity(values.len());
        let mut stale_ids: Vec<String> = Vec::new();

        for (bot_id, value) in bot_ids.iter().zip(values.into_iter()) {
            match value {
                Some(payload) => match serde_json::from_str::<BotState>(&payload) {
                    Ok(bot) if !only_active || bot.is_active => bots.push(bot),
                    Ok(_) => stale_ids.push(bot_id.clone()),
                    Err(err) => {
                        debug!("Invalid bot payload for {}: {}", bot_id, err);
                        stale_ids.push(bot_id.clone());
                    }
                },
                None => stale_ids.push(bot_id.clone()),
            }
        }

        if !stale_ids.is_empty() {
            let _: i32 = redis::cmd("SREM")
                .arg(index_key)
                .arg(&stale_ids)
                .query_async(&mut *conn)
                .await?;
            debug!(
                "Cleaned {} stale bot references from index {}",
                stale_ids.len(),
                index_key
            );
        }

        Ok(bots)
    }

    pub async fn set_bot(&self, bot: &BotState) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(&bot.bot_id);
        let value = serde_json::to_string(bot)?;
        let bot_id = bot.bot_id.to_string();

        let mut pipe = redis::pipe();
        pipe.atomic();

        if bot.is_active {
            pipe.cmd("SETEX")
                .arg(&key)
                .arg(self.bot_active_ttl_seconds)
                .arg(&value);
        } else {
            pipe.cmd("SETEX")
                .arg(&key)
                .arg(self.bot_inactive_ttl_seconds)
                .arg(&value);
        }

        pipe.cmd("SADD")
            .arg(Self::user_bots_key(&bot.user_id))
            .arg(&bot_id);

        if bot.is_active {
            pipe.cmd("SADD").arg(Self::active_bots_key()).arg(&bot_id);
        } else {
            pipe.cmd("SREM").arg(Self::active_bots_key()).arg(&bot_id);
        }

        let _: () = pipe.query_async(&mut *conn).await?;
        debug!(
            "Cached bot {} in Valkey (active={})",
            bot.bot_id, bot.is_active
        );
        Ok(())
    }

    pub async fn get_bot(&self, bot_id: &Uuid) -> Result<Option<BotState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(bot_id);
        let value: Option<String> = conn.get(&key).await?;

        match value {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    pub async fn delete_bot(&self, bot_id: &Uuid, user_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let bot_key = Self::bot_key(bot_id);
        let bot_id = bot_id.to_string();

        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("DEL")
            .arg(&bot_key)
            .cmd("SREM")
            .arg(Self::user_bots_key(user_id))
            .arg(&bot_id)
            .cmd("SREM")
            .arg(Self::active_bots_key())
            .arg(&bot_id);
        let _: () = pipe.query_async(&mut *conn).await?;

        debug!("Deleted bot {} from Valkey cache", bot_id);
        Ok(())
    }

    pub async fn get_user_bots(&self, user_id: &Uuid) -> Result<Vec<BotState>> {
        let key = Self::user_bots_key(user_id);
        self.get_indexed_bots(&key, false).await
    }

    pub async fn get_active_bots(&self) -> Result<Vec<BotState>> {
        let key = Self::active_bots_key();
        self.get_indexed_bots(&key, true).await
    }

    pub async fn acquire_bot_lock(
        &self,
        bot_id: &Uuid,
        instance_id: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_lock_key(bot_id);

        let result: Option<String> = redis::cmd("SET")
            .arg(&key)
            .arg(instance_id)
            .arg("NX")
            .arg("EX")
            .arg(ttl_seconds)
            .query_async(&mut *conn)
            .await?;

        let acquired = result.is_some();
        if acquired {
            debug!(
                "Acquired lock for bot {} by instance {}",
                bot_id, instance_id
            );
        }

        Ok(acquired)
    }

    pub async fn release_bot_lock(&self, bot_id: &Uuid, instance_id: &str) -> Result<bool> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_lock_key(bot_id);

        let result: i32 = redis::Script::new(RELEASE_LOCK_LUA)
            .key(&key)
            .arg(instance_id)
            .invoke_async(&mut *conn)
            .await?;

        let released = result == 1;
        if released {
            debug!(
                "Released lock for bot {} by instance {}",
                bot_id, instance_id
            );
        }

        Ok(released)
    }

    pub async fn extend_bot_lock(
        &self,
        bot_id: &Uuid,
        instance_id: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_lock_key(bot_id);

        let result: i32 = redis::Script::new(EXTEND_LOCK_LUA)
            .key(&key)
            .arg(instance_id)
            .arg(ttl_seconds)
            .invoke_async(&mut *conn)
            .await?;

        Ok(result == 1)
    }

    pub async fn update_bot_heartbeat(&self, bot_id: &Uuid) -> Result<()> {
        self.update_bot_lease(bot_id, None, chrono::Utc::now().timestamp_millis(), None)
            .await
    }

    pub async fn update_bot_lease(
        &self,
        bot_id: &Uuid,
        instance_id: Option<String>,
        heartbeat_at_ms: i64,
        lease_expires_at_ms: Option<i64>,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(bot_id);

        if let Some(value) = conn.get::<_, Option<String>>(&key).await? {
            if let Ok(mut bot) = serde_json::from_str::<BotState>(&value) {
                if let Some(instance_id) = instance_id {
                    bot.instance_id = Some(instance_id);
                }
                bot.heartbeat_at = Some(heartbeat_at_ms);
                if let Some(lease_expires_at_ms) = lease_expires_at_ms {
                    bot.lease_expires_at = Some(lease_expires_at_ms);
                }
                let new_value = serde_json::to_string(&bot)?;
                if bot.is_active {
                    let _: () = conn
                        .set_ex(&key, &new_value, self.bot_active_ttl_seconds)
                        .await?;
                } else {
                    let _: () = redis::cmd("SET")
                        .arg(&key)
                        .arg(&new_value)
                        .arg("KEEPTTL")
                        .query_async(&mut *conn)
                        .await?;
                }
            }
        }
        Ok(())
    }

    pub async fn clear_bot_lease(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(bot_id);

        if let Some(value) = conn.get::<_, Option<String>>(&key).await? {
            if let Ok(mut bot) = serde_json::from_str::<BotState>(&value) {
                bot.instance_id = None;
                bot.heartbeat_at = None;
                bot.lease_expires_at = None;
                let new_value = serde_json::to_string(&bot)?;
                if bot.is_active {
                    let _: () = conn
                        .set_ex(&key, &new_value, self.bot_active_ttl_seconds)
                        .await?;
                } else {
                    let _: () = redis::cmd("SET")
                        .arg(&key)
                        .arg(&new_value)
                        .arg("KEEPTTL")
                        .query_async(&mut *conn)
                        .await?;
                }
            }
        }

        Ok(())
    }

    pub async fn set_bot_signal(&self, bot_id: &Uuid, signal_type: &str) -> Result<()> {
        if let Some(mut bot) = self.get_bot(bot_id).await? {
            bot.last_signal_at = Some(chrono::Utc::now().timestamp_millis());
            self.set_bot(&bot).await?;
        }

        let mut conn = self.valkey.get_conn().await?;
        let signal_key = format!("bot:{}:last_signal", bot_id);
        let _: () = conn
            .set_ex(&signal_key, signal_type, self.signal_ttl_seconds)
            .await?;

        Ok(())
    }

    pub async fn add_instance_bot(&self, instance_id: &str, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::instance_bots_key(instance_id);
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("SADD")
            .arg(&key)
            .arg(bot_id.to_string())
            .cmd("EXPIRE")
            .arg(&key)
            .arg(self.instance_bots_ttl_seconds);
        let _: () = pipe.query_async(&mut *conn).await?;
        Ok(())
    }

    pub async fn remove_instance_bot(&self, instance_id: &str, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let _: () = conn
            .srem(Self::instance_bots_key(instance_id), bot_id.to_string())
            .await?;
        Ok(())
    }

    pub async fn get_instance_bots(&self, instance_id: &str) -> Result<Vec<Uuid>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::instance_bots_key(instance_id);
        let ids: Vec<String> = conn.smembers(&key).await?;
        let mut parsed = Vec::new();
        let mut invalid = Vec::new();
        for id_str in ids {
            if let Ok(id) = Uuid::parse_str(&id_str) {
                parsed.push(id);
            } else {
                invalid.push(id_str);
            }
        }
        if !invalid.is_empty() {
            let _: i32 = redis::cmd("SREM")
                .arg(&key)
                .arg(&invalid)
                .query_async(&mut *conn)
                .await?;
        }
        Ok(parsed)
    }
}

pub struct SessionCache {
    valkey: Arc<ValkeyClient>,
}

impl SessionCache {
    pub fn new(valkey: Arc<ValkeyClient>) -> Self {
        Self { valkey }
    }

    fn session_key(session_id: &str) -> String {
        format!("session:{}", session_id)
    }

    fn user_sessions_key(user_id: &Uuid) -> String {
        format!("user:{}:sessions", user_id)
    }

    pub async fn create_session(
        &self,
        user_id: &Uuid,
        session_id: &str,
        data: &str,
        ttl_seconds: u64,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let session_key = Self::session_key(session_id);
        let user_sessions_key = Self::user_sessions_key(user_id);

        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("SETEX")
            .arg(&session_key)
            .arg(ttl_seconds)
            .arg(data)
            .cmd("SADD")
            .arg(&user_sessions_key)
            .arg(session_id)
            .cmd("EXPIRE")
            .arg(&user_sessions_key)
            .arg(ttl_seconds);
        let _: () = pipe.query_async(&mut *conn).await?;

        Ok(())
    }

    pub async fn get_session(&self, session_id: &str) -> Result<Option<String>> {
        let mut conn = self.valkey.get_conn().await?;
        let value: Option<String> = conn.get(Self::session_key(session_id)).await?;
        Ok(value)
    }

    pub async fn delete_session(&self, session_id: &str) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let _: () = conn.del(Self::session_key(session_id)).await?;
        Ok(())
    }

    pub async fn delete_user_sessions(&self, user_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::user_sessions_key(user_id);
        let session_ids: Vec<String> = conn.smembers(&key).await?;

        let mut pipe = redis::pipe();
        pipe.atomic();
        for session_id in &session_ids {
            pipe.cmd("DEL").arg(Self::session_key(session_id));
        }
        pipe.cmd("DEL").arg(&key);
        let _: () = pipe.query_async(&mut *conn).await?;

        Ok(())
    }
}

pub struct RateLimitCache {
    valkey: Arc<ValkeyClient>,
}

impl RateLimitCache {
    pub fn new(valkey: Arc<ValkeyClient>) -> Self {
        Self { valkey }
    }

    fn rate_limit_key(user_id: &Uuid, action: &str) -> String {
        format!("ratelimit:{}:{}", user_id, action)
    }

    fn bucket_size_seconds(window_seconds: u64) -> u64 {
        const TARGET_BUCKETS: u64 = 24;
        const MAX_BUCKET_SECONDS: u64 = 3_600;

        let bucket_seconds = (window_seconds.saturating_add(TARGET_BUCKETS - 1)) / TARGET_BUCKETS;
        bucket_seconds.clamp(1, MAX_BUCKET_SECONDS)
    }

    pub async fn check_and_increment(
        &self,
        user_id: &Uuid,
        action: &str,
        limit: u64,
        window_seconds: u64,
    ) -> Result<(bool, u64)> {
        ensure!(window_seconds > 0, "window_seconds must be > 0");

        let mut conn = self.valkey.get_conn().await?;
        let now = chrono::Utc::now().timestamp();
        let bucket_seconds = Self::bucket_size_seconds(window_seconds);
        let key = Self::rate_limit_key(user_id, action);

        let (allowed, remaining, _current): (u8, u64, u64) =
            redis::Script::new(SLIDING_WINDOW_CHECK_AND_INCREMENT_LUA)
            .key(&key)
            .arg(now)
            .arg(window_seconds)
            .arg(limit)
            .arg(bucket_seconds)
            .invoke_async(&mut *conn)
            .await?;

        Ok((allowed == 1, remaining))
    }

    pub async fn get_current_count(
        &self,
        user_id: &Uuid,
        action: &str,
        window_seconds: u64,
    ) -> Result<u64> {
        ensure!(window_seconds > 0, "window_seconds must be > 0");

        let mut conn = self.valkey.get_conn().await?;
        let now = chrono::Utc::now().timestamp();
        let bucket_seconds = Self::bucket_size_seconds(window_seconds);
        let key = Self::rate_limit_key(user_id, action);

        let count: u64 = redis::Script::new(SLIDING_WINDOW_COUNT_LUA)
            .key(&key)
            .arg(now)
            .arg(window_seconds)
            .arg(bucket_seconds)
            .invoke_async(&mut *conn)
            .await?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_size_scales_with_window_and_stays_bounded() {
        assert_eq!(RateLimitCache::bucket_size_seconds(1), 1);
        assert_eq!(RateLimitCache::bucket_size_seconds(60), 3);
        assert_eq!(RateLimitCache::bucket_size_seconds(300), 13);
        assert_eq!(RateLimitCache::bucket_size_seconds(86_400), 3_600);
    }

    #[tokio::test]
    #[ignore]
    async fn test_valkey_connection() {
        let client = ValkeyClient::from_env().await;
        assert!(client.is_ok());
    }
}
