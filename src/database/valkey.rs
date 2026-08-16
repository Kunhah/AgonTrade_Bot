use anyhow::{Context, Result, ensure};
use bb8_redis::{RedisConnectionManager, bb8, redis};
use futures_util::StreamExt;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::{env, sync::Arc, time::Duration};
use tokio::task::JoinHandle;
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

pub const BOT_CHANGES_CHANNEL: &str = "epoch:bot:changed";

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
    url: Arc<String>,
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
        Ok(Self {
            pool,
            url: Arc::new(valkey_url.to_string()),
        })
    }

    pub async fn from_env() -> Result<Self> {
        let valkey_url =
            env::var("VALKEY_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        Self::new(&valkey_url).await
    }

    pub fn pool(&self) -> &ValkeyPool {
        &self.pool
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub async fn get_conn(&self) -> Result<bb8::PooledConnection<'_, RedisConnectionManager>> {
        self.pool
            .get()
            .await
            .context("Failed to get Valkey connection from pool")
    }

    /// Publish a bot-changed notification. Receivers re-fetch the bot from
    /// Cassandra and recompute ownership; the payload only carries the bot id.
    pub async fn publish_bot_changed(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.get_conn().await?;
        let subscribers: i64 = redis::cmd("PUBLISH")
            .arg(BOT_CHANGES_CHANNEL)
            .arg(bot_id.to_string())
            .query_async(&mut *conn)
            .await
            .context("Failed publishing bot change event")?;
        // Subscriber count = 0 means no trading-engine instance was listening.
        // The bot will only be picked up on the next periodic reconcile.
        info!(
            bot_id = %bot_id,
            channel = BOT_CHANGES_CHANNEL,
            subscribers,
            "published bot_changed notification"
        );
        Ok(())
    }

    /// Spawn a long-lived task that subscribes to bot-changed notifications
    /// and forwards parsed UUIDs onto `tx`. Reconnects on failure.
    pub fn spawn_bot_changes_subscriber(
        &self,
        tx: tokio::sync::mpsc::Sender<Uuid>,
    ) -> JoinHandle<()> {
        let url = self.url.clone();
        tokio::spawn(async move {
            loop {
                match run_bot_changes_subscriber(&url, &tx).await {
                    Ok(()) => {
                        debug!("bot_changes subscriber exited cleanly; reconnecting");
                    }
                    Err(err) => {
                        warn!("bot_changes subscriber error: {err:?}; reconnecting in 1s");
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    }
}

async fn run_bot_changes_subscriber(
    url: &str,
    tx: &tokio::sync::mpsc::Sender<Uuid>,
) -> Result<()> {
    let client = redis::Client::open(url).context("Failed creating pub/sub Valkey client")?;
    let mut pubsub = client
        .get_async_pubsub()
        .await
        .context("Failed opening Valkey pub/sub connection")?;
    pubsub
        .subscribe(BOT_CHANGES_CHANNEL)
        .await
        .context("Failed subscribing to bot_changes")?;
    info!(channel = BOT_CHANGES_CHANNEL, "bot_changes subscriber ready");
    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let payload: String = match msg.get_payload() {
            Ok(p) => p,
            Err(err) => {
                warn!("invalid bot_changes payload: {err:?}");
                continue;
            }
        };
        match Uuid::parse_str(payload.trim()) {
            Ok(bot_id) => {
                info!(bot_id = %bot_id, "bot_changes notification received");
                if tx.send(bot_id).await.is_err() {
                    return Ok(());
                }
            }
            Err(err) => warn!("non-uuid bot_changes payload {payload:?}: {err:?}"),
        }
    }
    Ok(())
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
    /// Vault credential UUID this bot is bound to. `#[serde(default)]` so
    /// older cache entries (written before this field existed) still
    /// deserialize as `None` instead of erroring out and bricking the
    /// active-bot fast path.
    #[serde(default)]
    pub credential_id: Option<Uuid>,
    /// Paper (`true`) vs live (`false`). `#[serde(default)]` so cache entries
    /// written before this field existed still deserialize — they default to
    /// `false`, and the next REST `list_bots` refresh repopulates the true
    /// value from the `trading_bots` row.
    #[serde(default)]
    pub simulation_mode: bool,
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
            simulation_mode: bot.simulation_mode,
            instance_id,
            heartbeat_at: bot.heartbeat_at.map(|ts| ts.timestamp_millis()),
            lease_expires_at: bot.lease_expires_at.map(|ts| ts.timestamp_millis()),
            last_signal_at: bot.last_signal_at.map(|ts| ts.timestamp_millis()),
            // TradingBot model doesn't currently surface credential_id (only
            // CreateTradingBot does), so cache entries written from a
            // freshly-updated TradingBot won't carry the label. The next REST
            // list_bots refresh repopulates it via bot_state_from_summary_row
            // → label gap is at most one refresh cycle wide.
            credential_id: None,
        }
    }
}

#[derive(Clone)]
pub struct BotCacheValkey {
    valkey: Arc<ValkeyClient>,
    bot_active_ttl_seconds: u64,
    bot_inactive_ttl_seconds: u64,
    signal_ttl_seconds: u64,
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
        }
    }

    pub fn valkey(&self) -> &Arc<ValkeyClient> {
        &self.valkey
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

    fn grid_state_key(bot_id: &Uuid) -> String {
        format!("grid:state:{}", bot_id)
    }

    pub async fn set_grid_state(
        &self,
        bot_id: &Uuid,
        state: &crate::trading::grid::GridState,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::grid_state_key(bot_id);
        let value = serde_json::to_string(state)?;
        // Persist without TTL — grid state is long-lived and must survive bot inactivity.
        let _: () = conn.set(&key, value).await?;
        Ok(())
    }

    pub async fn get_grid_state(
        &self,
        bot_id: &Uuid,
    ) -> Result<Option<crate::trading::grid::GridState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::grid_state_key(bot_id);
        let value: Option<String> = conn.get(&key).await?;
        match value {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    pub async fn delete_grid_state(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::grid_state_key(bot_id);
        let _: i64 = conn.del(&key).await?;
        Ok(())
    }

    fn mm_state_key(bot_id: &Uuid) -> String {
        format!("mm:state:{}", bot_id)
    }

    pub async fn set_mm_state(
        &self,
        bot_id: &Uuid,
        state: &crate::trading::market_making::MarketMakingState,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::mm_state_key(bot_id);
        let value = serde_json::to_string(state)?;
        // No TTL — quoting state (inventory, resting orders, realized PnL) must
        // survive bot inactivity, same as grid state.
        let _: () = conn.set(&key, value).await?;
        Ok(())
    }

    pub async fn get_mm_state(
        &self,
        bot_id: &Uuid,
    ) -> Result<Option<crate::trading::market_making::MarketMakingState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::mm_state_key(bot_id);
        let value: Option<String> = conn.get(&key).await?;
        match value {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    pub async fn delete_mm_state(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::mm_state_key(bot_id);
        let _: i64 = conn.del(&key).await?;
        Ok(())
    }

    fn donchian_state_key(bot_id: &Uuid) -> String {
        format!("donchian:state:{}", bot_id)
    }

    pub async fn set_donchian_state(
        &self,
        bot_id: &Uuid,
        state: &crate::trading::donchian::DonchianState,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::donchian_state_key(bot_id);
        let value = serde_json::to_string(state)?;
        // No TTL — position, trade-dependency reference and realized PnL must
        // survive bot inactivity, same as grid/mm/fade state.
        let _: () = conn.set(&key, value).await?;
        Ok(())
    }

    pub async fn get_donchian_state(
        &self,
        bot_id: &Uuid,
    ) -> Result<Option<crate::trading::donchian::DonchianState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::donchian_state_key(bot_id);
        let value: Option<String> = conn.get(&key).await?;
        match value {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    pub async fn delete_donchian_state(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::donchian_state_key(bot_id);
        let _: i64 = conn.del(&key).await?;
        Ok(())
    }

    fn carry_state_key(bot_id: &Uuid) -> String {
        format!("carry:state:{}", bot_id)
    }

    pub async fn set_carry_state(
        &self,
        bot_id: &Uuid,
        state: &crate::trading::funding_yield::CarryState,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::carry_state_key(bot_id);
        let value = serde_json::to_string(state)?;
        // No TTL — carry state (accrued yield, legs) must survive bot inactivity.
        let _: () = conn.set(&key, value).await?;
        Ok(())
    }

    pub async fn get_carry_state(
        &self,
        bot_id: &Uuid,
    ) -> Result<Option<crate::trading::funding_yield::CarryState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::carry_state_key(bot_id);
        let value: Option<String> = conn.get(&key).await?;
        match value {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    pub async fn delete_carry_state(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::carry_state_key(bot_id);
        let _: i64 = conn.del(&key).await?;
        Ok(())
    }

    fn fade_state_key(bot_id: &Uuid) -> String {
        format!("fade:state:{}", bot_id)
    }

    pub async fn set_fade_state(
        &self,
        bot_id: &Uuid,
        state: &crate::trading::funding_fade::FundingFadeState,
    ) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::fade_state_key(bot_id);
        let value = serde_json::to_string(state)?;
        // No TTL — paper ledger (positions, realized P&L) must survive inactivity.
        let _: () = conn.set(&key, value).await?;
        Ok(())
    }

    pub async fn get_fade_state(
        &self,
        bot_id: &Uuid,
    ) -> Result<Option<crate::trading::funding_fade::FundingFadeState>> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::fade_state_key(bot_id);
        let value: Option<String> = conn.get(&key).await?;
        match value {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    pub async fn delete_fade_state(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let key = Self::fade_state_key(bot_id);
        let _: i64 = conn.del(&key).await?;
        Ok(())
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
