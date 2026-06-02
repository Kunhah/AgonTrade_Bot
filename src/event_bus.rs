use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use redis::AsyncConnectionConfig;
use redis::Value as RedisValue;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub const DEFAULT_BOT_EVENTS_STREAM: &str = "eq:events:bot";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub event_id: Uuid,
    pub event_type: String,
    pub occurred_at: DateTime<Utc>,
    pub producer: String,
    pub user_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    pub correlation_id: Option<Uuid>,
    pub idempotency_key: String,
    pub payload: Value,
}

#[derive(Clone)]
pub struct EventBus {
    client: redis::Client,
    stream: String,
    producer: String,
}

#[derive(Debug, Clone)]
pub struct StreamEvent {
    pub stream_id: String,
    pub envelope: EventEnvelope,
}

impl EventBus {
    pub fn from_env(producer: impl Into<String>) -> Result<Self> {
        let valkey_url =
            std::env::var("VALKEY_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        let stream = std::env::var("EVENT_BUS_BOT_STREAM")
            .unwrap_or_else(|_| DEFAULT_BOT_EVENTS_STREAM.to_string());
        let client = redis::Client::open(valkey_url).context("failed to create Valkey client")?;
        Ok(Self {
            client,
            stream,
            producer: producer.into(),
        })
    }

    pub async fn publish(
        &self,
        event_type: impl Into<String>,
        event_id: Uuid,
        user_id: Option<Uuid>,
        org_id: Option<Uuid>,
        correlation_id: Option<Uuid>,
        payload: Value,
    ) -> Result<String> {
        let event_type = event_type.into();
        let envelope = EventEnvelope {
            event_id,
            event_type: event_type.clone(),
            occurred_at: Utc::now(),
            producer: self.producer.clone(),
            user_id,
            org_id,
            correlation_id,
            idempotency_key: format!("{event_type}:{event_id}"),
            payload,
        };
        let encoded = serde_json::to_string(&envelope).context("failed to serialize event")?;
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .context("failed to connect to Valkey")?;
        let stream_id: String = conn
            .xadd(&self.stream, "*", &[("event", encoded)])
            .await
            .context("failed to append event to Valkey stream")?;
        Ok(stream_id)
    }

    pub async fn ensure_group(&self, group: &str) -> Result<()> {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .context("failed to connect to Valkey")?;
        let result = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(&self.stream)
            .arg(group)
            .arg("0")
            .arg("MKSTREAM")
            .query_async::<()>(&mut conn)
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(err) if err.to_string().contains("BUSYGROUP") => Ok(()),
            Err(err) => Err(err).context("failed to create Valkey stream consumer group"),
        }
    }

    pub async fn read_group(
        &self,
        group: &str,
        consumer: &str,
        count: usize,
        block_ms: usize,
    ) -> Result<Vec<StreamEvent>> {
        // redis-rs sets a default 500 ms response timeout, but XREADGROUP BLOCK
        // can legitimately wait up to `block_ms` on the server. Disable the
        // client-side timeout on this connection so the server's BLOCK governs.
        let config = AsyncConnectionConfig::new().set_response_timeout(None);
        let mut conn = self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .context("failed to connect to Valkey")?;
        let value = match self
            .xreadgroup(&mut conn, group, consumer, count, block_ms)
            .await
        {
            Ok(value) => value,
            // NOGROUP: stream or group was wiped (Valkey restart, eviction, or
            // ensure_group failed at startup). Recreate the group and retry once
            // instead of letting the worker spin forever logging warnings.
            Err(err) if err.to_string().contains("NOGROUP") => {
                self.ensure_group(group).await?;
                self.xreadgroup(&mut conn, group, consumer, count, block_ms)
                    .await
                    .context("failed to read Valkey stream")?
            }
            Err(err) => return Err(err).context("failed to read Valkey stream"),
        };
        parse_stream_events(value)
    }

    async fn xreadgroup(
        &self,
        conn: &mut redis::aio::MultiplexedConnection,
        group: &str,
        consumer: &str,
        count: usize,
        block_ms: usize,
    ) -> redis::RedisResult<RedisValue> {
        redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(group)
            .arg(consumer)
            .arg("COUNT")
            .arg(count)
            .arg("BLOCK")
            .arg(block_ms)
            .arg("STREAMS")
            .arg(&self.stream)
            .arg(">")
            .query_async::<RedisValue>(conn)
            .await
    }

    pub async fn ack(&self, group: &str, stream_id: &str) -> Result<()> {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .context("failed to connect to Valkey")?;
        redis::cmd("XACK")
            .arg(&self.stream)
            .arg(group)
            .arg(stream_id)
            .query_async::<i64>(&mut conn)
            .await
            .context("failed to ack Valkey stream event")?;
        Ok(())
    }

    pub async fn claim_idempotency_key(&self, key: &str, ttl_seconds: usize) -> Result<bool> {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .context("failed to connect to Valkey")?;
        let value = redis::cmd("SET")
            .arg(format!("eq:event:idempotency:{key}"))
            .arg("1")
            .arg("NX")
            .arg("EX")
            .arg(ttl_seconds)
            .query_async::<RedisValue>(&mut conn)
            .await
            .context("failed to claim idempotency key")?;
        Ok(matches!(value, RedisValue::Okay | RedisValue::SimpleString(_)))
    }
}

fn parse_stream_events(value: RedisValue) -> Result<Vec<StreamEvent>> {
    let RedisValue::Array(streams) = value else {
        return Ok(Vec::new());
    };
    let mut events = Vec::new();
    for stream in streams {
        let RedisValue::Array(mut stream_parts) = stream else {
            continue;
        };
        if stream_parts.len() != 2 {
            continue;
        }
        let entries = stream_parts.pop().unwrap_or(RedisValue::Nil);
        let RedisValue::Array(entries) = entries else {
            continue;
        };
        for entry in entries {
            let RedisValue::Array(mut entry_parts) = entry else {
                continue;
            };
            if entry_parts.len() != 2 {
                continue;
            }
            let fields = entry_parts.pop().unwrap_or(RedisValue::Nil);
            let stream_id = value_to_string(&entry_parts[0]).context("missing stream id")?;
            let event_json = event_field_value(fields).context("missing event field")?;
            let envelope =
                serde_json::from_str::<EventEnvelope>(&event_json).context("invalid event payload")?;
            events.push(StreamEvent {
                stream_id,
                envelope,
            });
        }
    }
    Ok(events)
}

fn event_field_value(value: RedisValue) -> Option<String> {
    let RedisValue::Array(fields) = value else {
        return None;
    };
    let mut iter = fields.iter();
    while let (Some(key), Some(value)) = (iter.next(), iter.next()) {
        if value_to_string(key).as_deref() == Some("event") {
            return value_to_string(value);
        }
    }
    None
}

fn value_to_string(value: &RedisValue) -> Option<String> {
    match value {
        RedisValue::BulkString(bytes) => String::from_utf8(bytes.clone()).ok(),
        RedisValue::SimpleString(value) => Some(value.clone()),
        _ => None,
    }
}
