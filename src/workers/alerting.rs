// Alerting worker.
//
// Turns the data we already persist into proactive operational alerts so we
// learn about incidents before customers do. Each rule has its own cooldown so
// a sustained problem pages once, not every tick. Alerts POST a simple
// `{ "text": "..." }` JSON body to ALERT_WEBHOOK_URL (Slack / Discord / generic
// incoming-webhook compatible). If ALERT_WEBHOOK_URL is unset the worker still
// runs and logs at error level, so nothing is silently dropped.
//
// Rules:
//   * Engine down — no engine heartbeat within ALERT_DOWNTIME_SECS.
//   * Fill failures — too many rejected/unknown order outcomes in the last
//     ALERT_FAILURE_WINDOW_MINS (threshold ALERT_FAILURE_THRESHOLD).
//   * Abandoned orders — any reconciliation row we gave up verifying (these
//     need a human to check the venue).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{PgPool, Row};
use tokio::time::sleep;

use crate::workers::WorkerContext;

const TICK_SECS: u64 = 60;
const COOLDOWN_SECS: u64 = 1_800; // 30 min between repeats of the same alert

fn env_i64(key: &str, default: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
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
            tracing::warn!("alerting Postgres pool unavailable: {err:?}");
            None
        }
    }
}

/// Send an alert, honoring a per-key cooldown so we don't spam. Always logs.
async fn fire_alert(
    client: &reqwest::Client,
    webhook_url: &Option<String>,
    last_fired: &mut HashMap<&'static str, Instant>,
    key: &'static str,
    message: String,
) {
    if let Some(prev) = last_fired.get(key) {
        if prev.elapsed() < Duration::from_secs(COOLDOWN_SECS) {
            return;
        }
    }
    last_fired.insert(key, Instant::now());
    tracing::error!(alert = key, "ALERT: {message}");
    if let Some(url) = webhook_url {
        let body = serde_json::json!({ "text": format!("🚨 EpochalQuant: {message}") });
        match client.post(url).json(&body).send().await {
            Ok(resp) if resp.status().is_success() => {}
            Ok(resp) => tracing::warn!("alerting: webhook returned {}", resp.status()),
            Err(err) => tracing::warn!("alerting: webhook post failed: {err:?}"),
        }
    }
}

pub async fn run_alerting(_context: Arc<WorkerContext>) {
    tracing::info!("Alerting worker started");
    let Some(pool) = create_pool().await else {
        tracing::warn!("alerting: disabled (no Postgres URL)");
        return;
    };
    let webhook_url = std::env::var("ALERT_WEBHOOK_URL")
        .ok()
        .filter(|v| !v.trim().is_empty());
    if webhook_url.is_none() {
        tracing::warn!("alerting: ALERT_WEBHOOK_URL unset — alerts will be logged only");
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default();

    let downtime_secs = env_i64("ALERT_DOWNTIME_SECS", 300);
    let failure_window_mins = env_i64("ALERT_FAILURE_WINDOW_MINS", 15);
    let failure_threshold = env_i64("ALERT_FAILURE_THRESHOLD", 5);

    let mut last_fired: HashMap<&'static str, Instant> = HashMap::new();

    loop {
        sleep(Duration::from_secs(TICK_SECS)).await;

        // Rule 1 — engine down (no heartbeat within the window).
        match sqlx::query(
            "SELECT EXTRACT(EPOCH FROM (NOW() - MAX(minute_bucket)))::BIGINT AS age FROM engine_heartbeats",
        )
        .fetch_optional(&pool)
        .await
        {
            Ok(Some(row)) => {
                let age: Option<i64> = row.try_get("age").ok();
                match age {
                    Some(age) if age > downtime_secs => {
                        fire_alert(
                            &client,
                            &webhook_url,
                            &mut last_fired,
                            "engine_down",
                            format!("engine heartbeat is {age}s stale (threshold {downtime_secs}s) — trading engine may be down"),
                        )
                        .await;
                    }
                    None => {
                        // No heartbeats at all yet — only meaningful after boot.
                    }
                    _ => {}
                }
            }
            Ok(None) => {}
            Err(err) => tracing::warn!("alerting: heartbeat query failed: {err:?}"),
        }

        // Rule 2 — too many failed/unknown order outcomes recently.
        let failures: i64 = sqlx::query(
            "SELECT COUNT(*) AS c FROM order_lifecycle_events \
             WHERE status IN ('rejected','unknown') \
               AND created_at > NOW() - ($1 * INTERVAL '1 minute')",
        )
        .bind(failure_window_mins as f64)
        .fetch_one(&pool)
        .await
        .and_then(|r| r.try_get::<i64, _>("c"))
        .unwrap_or(0);
        if failures >= failure_threshold {
            fire_alert(
                &client,
                &webhook_url,
                &mut last_fired,
                "fill_failures",
                format!("{failures} failed/unknown order outcomes in the last {failure_window_mins}m (threshold {failure_threshold}) — check exchange connectivity / balances"),
            )
            .await;
        }

        // Rule 3 — reconciliation gave up on an order (needs manual venue check).
        let abandoned: i64 = sqlx::query(
            "SELECT COUNT(*) AS c FROM pending_orders WHERE status = 'abandoned' \
             AND resolved_at > NOW() - make_interval(mins => 60)",
        )
        .fetch_one(&pool)
        .await
        .and_then(|r| r.try_get::<i64, _>("c"))
        .unwrap_or(0);
        if abandoned > 0 {
            fire_alert(
                &client,
                &webhook_url,
                &mut last_fired,
                "abandoned_orders",
                format!("{abandoned} order(s) could not be reconciled against the venue in the last hour — MANUAL venue check required"),
            )
            .await;
        }
    }
}
