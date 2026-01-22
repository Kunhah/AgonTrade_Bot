use anyhow::{Context, Result};
use bb8_redis::{bb8, RedisConnectionManager, redis};
use redis::AsyncCommands;
use std::sync::Arc;
use uuid::Uuid;
use serde::{Serialize, Deserialize};
use tracing::{info, error, debug};
use crate::models::TradingBot;

pub type ValkeyPool = bb8::Pool<RedisConnectionManager>;

#[derive(Clone)]
pub struct ValkeyClient {
    pool: ValkeyPool,
}

impl ValkeyClient {
    pub async fn new(valkey_url: &str) -> Result<Self> {
        info!("🔌 Connecting to Valkey: {}", valkey_url);
        
        let manager = RedisConnectionManager::new(valkey_url)
            .context("Failed to create Valkey connection manager")?;
        
        let pool = bb8::Pool::builder()
            .max_size(20)
            .min_idle(Some(5))
            .connection_timeout(std::time::Duration::from_secs(5))
            .build(manager)
            .await
            .context("Failed to create Valkey connection pool")?;
        
        info!("✅ Connected to Valkey with connection pool");
        
        Ok(Self { pool })
    }
    
    pub async fn from_env() -> Result<Self> {
        let valkey_url = std::env::var("VALKEY_URL")
            .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        
        Self::new(&valkey_url).await
    }
    
    pub fn pool(&self) -> &ValkeyPool {
        &self.pool
    }
    
    pub async fn get_conn(&self) -> Result<bb8::PooledConnection<'_, RedisConnectionManager>> {
        self.pool.get().await.context("Failed to get Valkey connection from pool")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotState {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub is_active: bool,
    pub instance_id: Option<String>,
    pub heartbeat_at: Option<i64>,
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
            is_active: bot.is_active,
            instance_id,
            heartbeat_at: bot.heartbeat_at.map(|ts| ts.timestamp()),
            last_signal_at: bot.last_signal_at.map(|ts| ts.timestamp()),
        }
    }
}

#[derive(Clone)]
pub struct BotCacheValkey {
    valkey: Arc<ValkeyClient>,
}

impl BotCacheValkey {
    pub fn new(valkey: Arc<ValkeyClient>) -> Self {
        Self { valkey }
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
    
    pub async fn set_bot(&self, bot: &BotState) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(&bot.bot_id);
        let value = serde_json::to_string(bot)?;
        
        // Active bots: No TTL (persisted until explicitly deleted or deactivated)
        // Inactive bots: 24-hour TTL for cleanup
        if bot.is_active {
            let _: () = conn.set(&key, &value).await?;
        } else {
            let _: () = conn.set_ex(&key, &value, 86400).await?; // 24h TTL for inactive
        }
        
        let _: () = conn.sadd(Self::user_bots_key(&bot.user_id), bot.bot_id.to_string()).await?;
        
        if bot.is_active {
            let _: () = conn.sadd(Self::active_bots_key(), bot.bot_id.to_string()).await?;
        } else {
            let _: () = conn.srem(Self::active_bots_key(), bot.bot_id.to_string()).await?;
        }
        
        debug!("Cached bot {} in Valkey (active={})", bot.bot_id, bot.is_active);
        Ok(())
    }
    
    pub async fn get_bot(&self, bot_id: &Uuid) -> Result<Option<BotState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(bot_id);
        
        let value: Option<String> = conn.get(&key).await?;
        
        match value {
            Some(json) => {
                let bot: BotState = serde_json::from_str(&json)?;
                Ok(Some(bot))
            }
            None => Ok(None)
        }
    }
    
    pub async fn delete_bot(&self, bot_id: &Uuid, user_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        
        let _: () = conn.del(Self::bot_key(bot_id)).await?;
        let _: () = conn.srem(Self::user_bots_key(user_id), bot_id.to_string()).await?;
        let _: () = conn.srem(Self::active_bots_key(), bot_id.to_string()).await?;
        
        debug!("Deleted bot {} from Valkey cache", bot_id);
        Ok(())
    }
    
    pub async fn get_user_bots(&self, user_id: &Uuid) -> Result<Vec<BotState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::user_bots_key(user_id);
        
        let bot_ids: Vec<String> = conn.smembers(&key).await?;
        let mut bots = Vec::new();
        
        for bot_id_str in bot_ids {
            if let Ok(bot_id) = Uuid::parse_str(&bot_id_str) {
                if let Some(bot) = self.get_bot(&bot_id).await? {
                    bots.push(bot);
                }
            }
        }
        
        Ok(bots)
    }
    
    pub async fn get_active_bots(&self) -> Result<Vec<BotState>> {
        let mut conn = self.valkey.get_conn().await?;
        
        let bot_ids: Vec<String> = conn.smembers(Self::active_bots_key()).await?;
        let mut bots = Vec::new();
        
        for bot_id_str in bot_ids {
            if let Ok(bot_id) = Uuid::parse_str(&bot_id_str) {
                if let Some(bot) = self.get_bot(&bot_id).await? {
                    if bot.is_active {
                        bots.push(bot);
                    }
                }
            }
        }
        
        Ok(bots)
    }
    
    pub async fn acquire_bot_lock(&self, bot_id: &Uuid, instance_id: &str, ttl_seconds: u64) -> Result<bool> {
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
            debug!("Acquired lock for bot {} by instance {}", bot_id, instance_id);
        }
        
        Ok(acquired)
    }
    
    pub async fn release_bot_lock(&self, bot_id: &Uuid, instance_id: &str) -> Result<bool> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_lock_key(bot_id);
        
        // Lua script for atomic check-and-delete (prevents race conditions)
        let lua_script = r#"
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("DEL", KEYS[1])
            else
                return 0
            end
        "#;
        
        let result: i32 = redis::cmd("EVAL")
            .arg(lua_script)
            .arg(1)
            .arg(&key)
            .arg(instance_id)
            .query_async(&mut *conn)
            .await
            .unwrap_or(0);
        
        let released = result == 1;
        if released {
            debug!("Released lock for bot {} by instance {}", bot_id, instance_id);
        }
        
        Ok(released)
    }
    
    pub async fn extend_bot_lock(&self, bot_id: &Uuid, instance_id: &str, ttl_seconds: u64) -> Result<bool> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_lock_key(bot_id);
        
        let current_holder: Option<String> = conn.get(&key).await?;
        
        if current_holder.as_deref() == Some(instance_id) {
            let _: () = conn.expire(&key, ttl_seconds as i64).await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    
    pub async fn update_bot_heartbeat(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::bot_key(bot_id);
        
        // Fetch current bot, update heartbeat field, save back
        // This preserves the existing TTL (or lack thereof for active bots)
        if let Some(value) = conn.get::<_, Option<String>>(&key).await? {
            if let Ok(mut bot) = serde_json::from_str::<BotState>(&value) {
                bot.heartbeat_at = Some(chrono::Utc::now().timestamp());
                let new_value = serde_json::to_string(&bot)?;
                
                // Get remaining TTL to preserve it
                let ttl: i64 = conn.ttl(&key).await.unwrap_or(-1);
                
                if ttl > 0 {
                    let _: () = conn.set_ex(&key, &new_value, ttl as u64).await?;
                } else {
                    // No TTL (active bot) - keep it that way
                    let _: () = conn.set(&key, &new_value).await?;
                }
            }
        }
        Ok(())
    }
    
    pub async fn set_bot_signal(&self, bot_id: &Uuid, signal_type: &str) -> Result<()> {
        if let Some(mut bot) = self.get_bot(bot_id).await? {
            bot.last_signal_at = Some(chrono::Utc::now().timestamp());
            self.set_bot(&bot).await?;
        }
        
        let mut conn = self.valkey.get_conn().await?;
        let signal_key = format!("bot:{}:last_signal", bot_id);
        let _: () = conn.set_ex(&signal_key, signal_type, 300).await?;
        
        Ok(())
    }

    pub async fn add_instance_bot(&self, instance_id: &str, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let _: () = conn.sadd(Self::instance_bots_key(instance_id), bot_id.to_string()).await?;
        Ok(())
    }

    pub async fn remove_instance_bot(&self, instance_id: &str, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let _: () = conn.srem(Self::instance_bots_key(instance_id), bot_id.to_string()).await?;
        Ok(())
    }

    pub async fn get_instance_bots(&self, instance_id: &str) -> Result<Vec<Uuid>> {
        let mut conn = self.valkey.get_conn().await?;
        let ids: Vec<String> = conn.smembers(Self::instance_bots_key(instance_id)).await.unwrap_or_default();
        let mut parsed = Vec::new();
        for id_str in ids {
            if let Ok(id) = Uuid::parse_str(&id_str) {
                parsed.push(id);
            }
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
    
    pub async fn create_session(&self, user_id: &Uuid, session_id: &str, data: &str, ttl_seconds: u64) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        
        let _: () = conn.set_ex(Self::session_key(session_id), data, ttl_seconds).await?;
        let _: () = conn.sadd(Self::user_sessions_key(user_id), session_id).await?;
        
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
        
        for session_id in session_ids {
            let _: () = conn.del(Self::session_key(&session_id)).await?;
        }
        
        let _: () = conn.del(&key).await?;
        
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
    
    fn rate_limit_key(user_id: &Uuid, action: &str, window: i64) -> String {
        format!("ratelimit:{}:{}:{}", user_id, action, window)
    }
    
    pub async fn check_and_increment(&self, user_id: &Uuid, action: &str, limit: u64, window_seconds: u64) -> Result<(bool, u64)> {
        let mut conn = self.valkey.get_conn().await?;
        let now = chrono::Utc::now().timestamp();
        let window = now / (window_seconds as i64);
        let key = Self::rate_limit_key(user_id, action, window);
        
        let current: u64 = conn.incr(&key, 1).await?;
        
        if current == 1 {
            let _: () = conn.expire(&key, window_seconds as i64).await?;
        }
        
        let allowed = current <= limit;
        let remaining = if allowed { limit - current } else { 0 };
        
        Ok((allowed, remaining))
    }
    
    pub async fn get_current_count(&self, user_id: &Uuid, action: &str, window_seconds: u64) -> Result<u64> {
        let mut conn = self.valkey.get_conn().await?;
        let now = chrono::Utc::now().timestamp();
        let window = now / (window_seconds as i64);
        let key = Self::rate_limit_key(user_id, action, window);
        
        let count: u64 = conn.get(&key).await.unwrap_or(0);
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[tokio::test]
    #[ignore]
    async fn test_valkey_connection() {
        let client = ValkeyClient::from_env().await;
        assert!(client.is_ok());
    }
}
