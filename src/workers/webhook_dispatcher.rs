// Webhook dispatcher.
//
// One worker, two concurrent loops:
//
//   fan-out  — consumes `eq:events:bot` under its own XREADGROUP consumer
//              group. For each event with an `org_id`, looks up active
//              `org_webhooks` and inserts a row into `webhook_deliveries`
//              per match (idempotent on `(webhook_id, event_id)`).
//
//   delivery — polls `webhook_deliveries` for due rows, claims them with
//              `SELECT ... FOR UPDATE SKIP LOCKED` (so multiple
//              dispatcher replicas don't fight), HTTP-POSTs to the
//              destination URL with an HMAC-SHA256 signature, then
//              records success/failure and reschedules retries.
//
// Both loops are independent: an outage of the Postgres queue doesn't
// block fan-out and an outage of Valkey doesn't block delivery of
// already-enqueued rows. The worker degrades gracefully if either is
// missing on startup — it logs and parks until restart.

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use serde_json::Value;
use sqlx::PgPool;
use tokio::time::sleep;
use uuid::Uuid;

use crate::event_bus::{EventBus, EventEnvelope};
use crate::webhooks::{Webhook, WebhookService};
use crate::webhooks::signing::signature_header;

const WEBHOOK_DISPATCHER_GROUP: &str = "epochalquant-webhook-dispatcher";
const WEBHOOK_DISPATCHER_CONSUMER_ENV: &str = "WEBHOOK_DISPATCHER_CONSUMER";

const FAN_OUT_BATCH: usize = 50;
const FAN_OUT_BLOCK_MS: usize = 5_000;
const DELIVERY_BATCH: i64 = 20;
const DELIVERY_POLL_MS: u64 = 1_000;
const DELIVERY_TIMEOUT_SECS: u64 = 10;
const RESPONSE_BODY_CAPTURE_BYTES: usize = 4_096;

pub async fn run_webhook_dispatcher() {
    tracing::info!("Webhook dispatcher worker started");

    let pool = match create_pool().await {
        Some(pool) => pool,
        None => {
            tracing::warn!(
                "webhook dispatcher disabled: POSTGRES_DATABASE_URL / DATABASE_URL not set"
            );
            return;
        }
    };

    let service = match WebhookService::new(pool.clone()) {
        Ok(svc) => Arc::new(svc),
        Err(err) => {
            tracing::warn!("webhook dispatcher disabled: {err:?}");
            return;
        }
    };

    let event_bus = match EventBus::from_env("epochalquant-bot.webhook-dispatcher") {
        Ok(bus) => Some(bus),
        Err(err) => {
            tracing::warn!("webhook dispatcher fan-out disabled: {err:?}");
            None
        }
    };

    let http_client = Client::builder()
        .timeout(Duration::from_secs(DELIVERY_TIMEOUT_SECS))
        .user_agent("EpochalQuant-Webhooks/1")
        .build()
        .expect("reqwest client should build");

    let delivery_service = service.clone();
    let delivery_handle = tokio::spawn(async move {
        run_delivery_loop(delivery_service, http_client).await;
    });

    if let Some(bus) = event_bus {
        if let Err(err) = bus.ensure_group(WEBHOOK_DISPATCHER_GROUP).await {
            tracing::warn!("webhook dispatcher consumer group setup failed: {err:?}");
        }
        run_fan_out_loop(service, bus).await;
    } else {
        // Fan-out disabled but delivery loop still drains the queue.
        delivery_handle.await.ok();
    }
}

/// The process-wide shared pool, not a private one.
///
/// Each worker used to build its own `create_pool`, which carries
/// `min_connections(5)` — so N workers in one process pinned 5N idle Postgres
/// backends open forever, for a database that is CPU-capped. They all talk to
/// the same database with the same credentials, so one lazily-connected pool
/// serves all of them and holds nothing while they are idle.
async fn create_pool() -> Option<PgPool> {
    let url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .ok()?;
    match crate::database::shared_pool(&url) {
        Ok(pool) => Some(pool),
        Err(err) => {
            tracing::warn!("webhook dispatcher Postgres pool unavailable: {err:?}");
            None
        }
    }
}

fn dispatcher_consumer_name() -> String {
    std::env::var(WEBHOOK_DISPATCHER_CONSUMER_ENV).unwrap_or_else(|_| {
        format!(
            "webhook-dispatcher-{}",
            std::env::var("HOSTNAME").unwrap_or_else(|_| std::process::id().to_string())
        )
    })
}

async fn run_fan_out_loop(service: Arc<WebhookService>, event_bus: EventBus) {
    let consumer = dispatcher_consumer_name();
    loop {
        match event_bus
            .read_group(
                WEBHOOK_DISPATCHER_GROUP,
                &consumer,
                FAN_OUT_BATCH,
                FAN_OUT_BLOCK_MS,
            )
            .await
        {
            Ok(events) => {
                for entry in events {
                    let stream_id = entry.stream_id.clone();
                    if let Err(err) = fan_out_event(&service, &entry.envelope).await {
                        tracing::warn!(
                            "webhook fan-out failed for stream entry {stream_id}: {err:?}"
                        );
                    }
                    if let Err(err) =
                        event_bus.ack(WEBHOOK_DISPATCHER_GROUP, &stream_id).await
                    {
                        tracing::warn!(
                            "failed to ack webhook dispatcher stream entry {stream_id}: {err:?}"
                        );
                    }
                }
            }
            Err(err) => {
                tracing::warn!("webhook dispatcher stream read failed: {err:?}");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

async fn fan_out_event(service: &WebhookService, envelope: &EventEnvelope) -> anyhow::Result<()> {
    // Webhooks are org-scoped. Events without an org_id (e.g. retail
    // user actions) are simply ignored here — the trade executor still
    // logs them on its own audit trail.
    let Some(org_id) = envelope.org_id else {
        return Ok(());
    };
    let matches = service
        .matching_webhooks(org_id, &envelope.event_type)
        .await?;
    if matches.is_empty() {
        return Ok(());
    }
    let outbound = build_outbound_payload(envelope);
    for hook in matches {
        match service
            .enqueue_delivery(
                hook.webhook_id,
                org_id,
                envelope.event_id,
                &envelope.event_type,
                &outbound,
            )
            .await
        {
            Ok(Some(id)) => {
                tracing::debug!(
                    "enqueued webhook delivery {id} for event {} → {}",
                    envelope.event_id,
                    hook.url
                );
            }
            Ok(None) => {
                // Already enqueued (idempotent on webhook_id+event_id).
            }
            Err(err) => {
                tracing::warn!(
                    "failed to enqueue webhook delivery for {} → {}: {err:?}",
                    envelope.event_id,
                    hook.url
                );
            }
        }
    }
    Ok(())
}

/// Outbound JSON. Stable schema for subscribers — keep field names
/// frozen here even if `EventEnvelope` evolves internally.
fn build_outbound_payload(envelope: &EventEnvelope) -> Value {
    serde_json::json!({
        "event_id": envelope.event_id,
        "event_type": envelope.event_type,
        "occurred_at": envelope.occurred_at,
        "org_id": envelope.org_id,
        "user_id": envelope.user_id,
        "correlation_id": envelope.correlation_id,
        "data": envelope.payload,
    })
}

async fn run_delivery_loop(service: Arc<WebhookService>, http_client: Client) {
    loop {
        let claimed = match service.claim_due(DELIVERY_BATCH).await {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!("webhook delivery claim failed: {err:?}");
                sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        if claimed.is_empty() {
            sleep(Duration::from_millis(DELIVERY_POLL_MS)).await;
            continue;
        }
        for delivery in claimed {
            let svc = service.clone();
            let client = http_client.clone();
            tokio::spawn(async move {
                deliver_one(svc, client, delivery).await;
            });
        }
    }
}

async fn deliver_one(
    service: Arc<WebhookService>,
    client: Client,
    delivery: crate::webhooks::WebhookDelivery,
) {
    let hook = match service.get(delivery.org_id, delivery.webhook_id).await {
        Ok(Some(h)) => h,
        Ok(None) => {
            // Webhook was deleted between fan-out and delivery; just
            // park the row as dead so we don't keep retrying.
            let _ = service
                .mark_failure(&delivery, 1, None, None, "webhook deleted", 0)
                .await;
            return;
        }
        Err(err) => {
            tracing::warn!(
                "webhook delivery {} could not load hook: {err:?}",
                delivery.delivery_id
            );
            let _ = service
                .mark_failure(
                    &delivery,
                    delivery.attempt_count + 2,
                    None,
                    None,
                    &format!("hook lookup failed: {err}"),
                    0,
                )
                .await;
            return;
        }
    };

    let secret = match service.decrypt_secret(&hook.signing_secret_encrypted) {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(
                "webhook delivery {} could not decrypt secret: {err:?}",
                delivery.delivery_id
            );
            let _ = service
                .mark_failure(
                    &delivery,
                    hook.max_attempts,
                    None,
                    None,
                    "secret decryption failed",
                    0,
                )
                .await;
            return;
        }
    };

    perform_post(&service, &client, &hook, &delivery, &secret).await;
}

async fn perform_post(
    service: &WebhookService,
    client: &Client,
    hook: &Webhook,
    delivery: &crate::webhooks::WebhookDelivery,
    secret: &str,
) {
    let body = match serde_json::to_vec(&delivery.payload.0) {
        Ok(bytes) => bytes,
        Err(err) => {
            let _ = service
                .mark_failure(
                    delivery,
                    hook.max_attempts,
                    None,
                    None,
                    &format!("payload serialization failed: {err}"),
                    0,
                )
                .await;
            return;
        }
    };

    let timestamp = chrono::Utc::now().timestamp();
    let signature = signature_header(secret, timestamp, &body);
    let started = Instant::now();

    let response = client
        .post(&hook.url)
        .header("Content-Type", "application/json")
        .header("User-Agent", "EpochalQuant-Webhooks/1")
        .header("X-EQ-Event", &delivery.event_type)
        .header("X-EQ-Event-Id", delivery.event_id.to_string())
        .header("X-EQ-Delivery-Id", delivery.delivery_id.to_string())
        .header("X-EQ-Timestamp", timestamp.to_string())
        .header("X-EQ-Signature", signature)
        .body(body)
        .send()
        .await;

    let duration_ms = started.elapsed().as_millis().min(i32::MAX as u128) as i32;

    match response {
        Ok(resp) => {
            let status = resp.status();
            let body_text = read_capped_body(resp).await;
            if status.is_success() {
                if let Err(err) = service
                    .mark_success(
                        delivery.delivery_id,
                        status.as_u16() as i32,
                        Some(body_text.as_str()),
                        duration_ms,
                    )
                    .await
                {
                    tracing::warn!(
                        "webhook delivery {} succeeded but mark_success failed: {err:?}",
                        delivery.delivery_id
                    );
                }
            } else {
                let _ = service
                    .mark_failure(
                        delivery,
                        hook.max_attempts,
                        Some(status.as_u16() as i32),
                        Some(&body_text),
                        &format!("HTTP {status}"),
                        duration_ms,
                    )
                    .await;
            }
        }
        Err(err) => {
            let _ = service
                .mark_failure(
                    delivery,
                    hook.max_attempts,
                    None,
                    None,
                    &err.to_string(),
                    duration_ms,
                )
                .await;
        }
    }
}

async fn read_capped_body(resp: reqwest::Response) -> String {
    match resp.bytes().await {
        Ok(bytes) => {
            let slice = if bytes.len() > RESPONSE_BODY_CAPTURE_BYTES {
                &bytes[..RESPONSE_BODY_CAPTURE_BYTES]
            } else {
                &bytes[..]
            };
            String::from_utf8_lossy(slice).to_string()
        }
        Err(_) => String::new(),
    }
}

/// Public helper so the admin "test ping" endpoint can synthesize an
/// event and let the dispatcher deliver it on its normal path. Returns
/// the delivery_id if a row was enqueued, None if one already existed.
pub async fn enqueue_test_ping(
    service: &WebhookService,
    hook: &Webhook,
) -> anyhow::Result<Option<Uuid>> {
    let payload = serde_json::json!({
        "event_id": Uuid::new_v4(),
        "event_type": "webhook.test",
        "occurred_at": chrono::Utc::now(),
        "org_id": hook.org_id,
        "user_id": null,
        "correlation_id": null,
        "data": {
            "message": "EpochalQuant webhook test ping",
            "webhook_id": hook.webhook_id,
        }
    });
    service
        .enqueue_delivery(
            hook.webhook_id,
            hook.org_id,
            Uuid::new_v4(),
            "webhook.test",
            &payload,
        )
        .await
}
