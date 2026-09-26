//! Event-based trigger evaluator worker.
//!
//! Consumes `market.kline_closed` events — the same stream the limit-order
//! evaluator reads — and for every active trigger on the event's
//! (symbol, timeframe), evaluates its indicator condition against fresh klines
//! and applies the edge-trigger state machine in `trading::triggers`.
//!
//! A `Fire` decision either records a notification or publishes exactly the
//! same `trade.execution_requested` event that limit orders, DCA and inbound
//! webhooks publish, so a trigger-driven trade flows through the normal
//! execution path with all its rails intact. There is no execution shortcut,
//! matching the inbound-webhook design.

use std::sync::Arc;

use sqlx::{FromRow, PgPool};
use tokio::time::{Duration, sleep};
use uuid::Uuid;

use crate::brokers::{BrokerFactory, factory::BrokerConfig};
use crate::event_bus::{EventBus, EventEnvelope};
use crate::trading::scanner::ScanFilter;
use crate::trading::triggers::{
    TriggerAction, TriggerDecision, TriggerState, condition_holds, decide,
};
use crate::workers::WorkerContext;

const TRIGGER_GROUP: &str = "epochalquant-market-triggers";
const TRIGGER_CONSUMER_ENV: &str = "MARKET_TRIGGER_CONSUMER";
/// Bars fetched to evaluate a trigger's condition. Matches the scanner so any
/// scanner metric is computable here.
const KLINE_FETCH_LIMIT: u32 = 300;

#[derive(Debug, FromRow)]
struct ActiveTriggerRow {
    trigger_id: Uuid,
    user_id: Uuid,
    symbol: String,
    timeframe: String,
    condition: serde_json::Value,
    action: serde_json::Value,
    state: String,
    cooldown_seconds: i32,
    // How long since the last fire, in seconds; NULL when never fired. Computed
    // in SQL so the cooldown gate needs no clock arithmetic in Rust.
    seconds_since_fire: Option<f64>,
}

pub async fn run_trigger_evaluator(context: Arc<WorkerContext>) {
    tracing::info!("Market trigger evaluator worker started");

    // Opt-in, like the other action-taking workers (risk_monitor,
    // stop_loss_monitor). A trigger that can place live orders should not start
    // firing the moment the binary ships without an operator turning it on.
    let enabled = std::env::var("MARKET_TRIGGERS_ENABLED")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if !enabled {
        tracing::info!("market triggers disabled (MARKET_TRIGGERS_ENABLED unset) — worker idle");
        return;
    }

    let database_url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
    // Shared, lazily-connected pool rather than a private one — see
    // `database::shared_pool`.
    let pg_pool = match crate::database::shared_pool(&database_url) {
        Ok(pool) => pool,
        Err(err) => {
            tracing::error!("trigger evaluator: Postgres pool unavailable: {err:?}");
            return;
        }
    };

    let event_bus = match EventBus::from_env("epochalquant-bot.trigger-evaluator") {
        Ok(bus) => bus,
        Err(err) => {
            tracing::error!("trigger evaluator: event bus unavailable: {err:?}");
            return;
        }
    };
    if let Err(err) = event_bus.ensure_group(TRIGGER_GROUP).await {
        tracing::warn!("trigger stream group setup failed: {err:?}");
    }

    let consumer = std::env::var(TRIGGER_CONSUMER_ENV).unwrap_or_else(|_| {
        format!(
            "market-triggers-{}",
            std::env::var("HOSTNAME").unwrap_or_else(|_| std::process::id().to_string())
        )
    });

    loop {
        match event_bus.read_group(TRIGGER_GROUP, &consumer, 50, 5_000).await {
            Ok(events) => {
                for event in events {
                    let stream_id = event.stream_id.clone();
                    if let Err(err) =
                        process_kline_event(&context, &pg_pool, &event_bus, event.envelope).await
                    {
                        tracing::warn!("trigger stream entry {stream_id} failed: {err:?}");
                    }
                    // Ack regardless: a transient per-trigger failure is
                    // recorded on the row (`last_error`) and retried on the next
                    // bar. Redelivering the whole market event would re-evaluate
                    // every other trigger for the symbol too.
                    if let Err(err) = event_bus.ack(TRIGGER_GROUP, &stream_id).await {
                        tracing::warn!("failed to ack trigger stream entry {stream_id}: {err:?}");
                    }
                }
            }
            Err(err) => {
                tracing::warn!("trigger stream read failed: {err:?}");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

async fn process_kline_event(
    context: &Arc<WorkerContext>,
    pg_pool: &PgPool,
    event_bus: &EventBus,
    envelope: EventEnvelope,
) -> anyhow::Result<()> {
    if envelope.event_type != "market.kline_closed" {
        return Ok(());
    }
    let symbol = envelope
        .payload
        .get("symbol")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("kline event missing symbol"))?
        .to_uppercase();
    let timeframe = envelope
        .payload
        .get("timeframe")
        .and_then(|v| v.as_str())
        .unwrap_or("1h")
        .to_string();

    // Expire time-bounded triggers first, so an expired trigger never fires.
    let _ = sqlx::query(
        "UPDATE market_triggers SET is_active = FALSE, updated_at = NOW() \
         WHERE is_active = TRUE AND expires_at IS NOT NULL AND expires_at <= NOW() \
           AND symbol = $1 AND timeframe = $2",
    )
    .bind(&symbol)
    .bind(&timeframe)
    .execute(pg_pool)
    .await;

    let triggers: Vec<ActiveTriggerRow> = sqlx::query_as(
        r#"
        SELECT trigger_id, user_id, symbol, timeframe, condition, action, state,
               cooldown_seconds,
               EXTRACT(EPOCH FROM (NOW() - last_fired_at))::DOUBLE PRECISION AS seconds_since_fire
        FROM market_triggers
        WHERE is_active = TRUE AND symbol = $1 AND timeframe = $2
        "#,
    )
    .bind(&symbol)
    .bind(&timeframe)
    .fetch_all(pg_pool)
    .await?;

    if triggers.is_empty() {
        return Ok(());
    }

    // One kline fetch serves every trigger on this (symbol, timeframe).
    let klines = match fetch_klines(&symbol, &timeframe).await {
        Some(klines) => klines,
        None => {
            tracing::warn!(%symbol, %timeframe, "trigger evaluator could not fetch klines");
            return Ok(());
        }
    };

    for trigger in triggers {
        if let Err(err) =
            evaluate_one(context, pg_pool, event_bus, &trigger, &klines).await
        {
            tracing::warn!(trigger_id = %trigger.trigger_id, error = %err, "trigger evaluation failed");
            let _ = sqlx::query(
                "UPDATE market_triggers SET last_error = $2, last_evaluated_at = NOW(), updated_at = NOW() WHERE trigger_id = $1",
            )
            .bind(trigger.trigger_id)
            .bind(err.to_string())
            .execute(pg_pool)
            .await;
        }
    }

    Ok(())
}

async fn evaluate_one(
    context: &Arc<WorkerContext>,
    pg_pool: &PgPool,
    event_bus: &EventBus,
    trigger: &ActiveTriggerRow,
    klines: &[crate::brokers::traits::Kline],
) -> anyhow::Result<()> {
    let filter: ScanFilter = serde_json::from_value(trigger.condition.clone())
        .map_err(|e| anyhow::anyhow!("bad condition json: {e}"))?;

    let holds = match condition_holds(&filter, klines) {
        // Uncomputable (too little history) is NOT the same as false: it must
        // neither fire nor re-arm. Record that we looked and move on.
        None => {
            let _ = sqlx::query(
                "UPDATE market_triggers SET last_evaluated_at = NOW(), updated_at = NOW() WHERE trigger_id = $1",
            )
            .bind(trigger.trigger_id)
            .execute(pg_pool)
            .await;
            return Ok(());
        }
        Some(holds) => holds,
    };

    let state = match trigger.state.as_str() {
        "fired" => TriggerState::Fired,
        _ => TriggerState::Armed,
    };

    match decide(state, holds) {
        TriggerDecision::Fire => {
            // Cooldown is the secondary guard on top of edge-triggering: even a
            // legitimate rising edge is suppressed if the last fire is too
            // recent, so a fast oscillation across the threshold can't thrash.
            if let Some(since) = trigger.seconds_since_fire {
                if since < trigger.cooldown_seconds as f64 {
                    tracing::debug!(trigger_id = %trigger.trigger_id, since, "trigger in cooldown, suppressed");
                    // Still transition to fired so we don't fire again next bar;
                    // the condition going false will re-arm it as usual.
                    mark_fired(pg_pool, trigger.trigger_id, false).await;
                    return Ok(());
                }
            }

            let action: TriggerAction = serde_json::from_value(trigger.action.clone())
                .map_err(|e| anyhow::anyhow!("bad action json: {e}"))?;
            dispatch_action(context, event_bus, trigger, &action).await?;
            mark_fired(pg_pool, trigger.trigger_id, true).await;
        }
        TriggerDecision::Rearm => {
            sqlx::query(
                "UPDATE market_triggers SET state = 'armed', last_evaluated_at = NOW(), updated_at = NOW() WHERE trigger_id = $1",
            )
            .bind(trigger.trigger_id)
            .execute(pg_pool)
            .await?;
        }
        TriggerDecision::Hold => {
            let _ = sqlx::query(
                "UPDATE market_triggers SET last_evaluated_at = NOW() WHERE trigger_id = $1",
            )
            .bind(trigger.trigger_id)
            .execute(pg_pool)
            .await;
        }
    }
    Ok(())
}

/// Transition a trigger to `fired`. `count` is false for a cooldown-suppressed
/// fire so a suppressed edge isn't counted or timestamped as a real fire.
async fn mark_fired(pg_pool: &PgPool, trigger_id: Uuid, count: bool) {
    let query = if count {
        "UPDATE market_triggers SET state = 'fired', fire_count = fire_count + 1, \
         last_fired_at = NOW(), last_evaluated_at = NOW(), last_error = NULL, updated_at = NOW() \
         WHERE trigger_id = $1"
    } else {
        "UPDATE market_triggers SET state = 'fired', last_evaluated_at = NOW(), updated_at = NOW() \
         WHERE trigger_id = $1"
    };
    let _ = sqlx::query(query).bind(trigger_id).execute(pg_pool).await;
}

async fn dispatch_action(
    context: &Arc<WorkerContext>,
    event_bus: &EventBus,
    trigger: &ActiveTriggerRow,
    action: &TriggerAction,
) -> anyhow::Result<()> {
    match action {
        TriggerAction::Notify { message } => {
            let text = message.clone().unwrap_or_else(|| {
                format!("Trigger fired on {} ({})", trigger.symbol, trigger.timeframe)
            });
            tracing::info!(trigger_id = %trigger.trigger_id, user_id = %trigger.user_id, "trigger notify: {text}");
            // Emit an event so any notification consumer (bell, chat bots) can
            // surface it; there is no order side-effect.
            let _ = event_bus
                .publish(
                    "trigger.fired",
                    Uuid::new_v4(),
                    Some(trigger.user_id),
                    None,
                    None,
                    serde_json::json!({
                        "trigger_id": trigger.trigger_id,
                        "symbol": trigger.symbol,
                        "timeframe": trigger.timeframe,
                        "message": text,
                    }),
                )
                .await;
            Ok(())
        }
        TriggerAction::Trade {
            bot_id,
            side,
            quantity,
        } => {
            // Per-bot lease so multiple replicas don't each fire this trigger's
            // order. Mirrors the limit-order evaluator.
            if !context.should_execute(*bot_id).await {
                tracing::debug!(trigger_id = %trigger.trigger_id, %bot_id, "another replica holds the lease; skipping");
                return Ok(());
            }

            let (resolved_side, resolved_qty) = if side.eq_ignore_ascii_case("close") {
                // "close" means flat: size to the real held position, like the
                // inbound webhook's close.
                let held = crate::trading::trade_recording::net_open_position_quantity(
                    &context.cassandra,
                    *bot_id,
                )
                .await
                .unwrap_or_default();
                if held <= rust_decimal::Decimal::ZERO {
                    tracing::info!(trigger_id = %trigger.trigger_id, %bot_id, "close trigger fired with no open position; nothing to do");
                    return Ok(());
                }
                ("sell".to_string(), Some(held.to_string()))
            } else {
                (side.to_lowercase(), quantity.clone())
            };

            // The trade executor's request schema requires a concrete quantity
            // string (it does not have a "size it yourself" path for this
            // source). `close` always resolves one from the held position;
            // opens must carry one. Validation rejects a quantity-less open at
            // creation, so this is a defensive backstop, not the primary check.
            let Some(qty) = resolved_qty else {
                return Err(anyhow::anyhow!(
                    "trade trigger without an explicit quantity is not supported for opens"
                ));
            };
            let payload = serde_json::json!({
                "user_id": trigger.user_id,
                "bot_id": bot_id,
                "source_type": "trigger",
                "source_id": trigger.trigger_id,
                "symbol": trigger.symbol,
                "side": resolved_side,
                "quantity": qty,
            });

            event_bus
                .publish(
                    "trade.execution_requested",
                    Uuid::new_v4(),
                    Some(trigger.user_id),
                    None,
                    None,
                    payload,
                )
                .await
                .map_err(|e| anyhow::anyhow!("failed to queue trigger trade: {e}"))?;
            tracing::info!(trigger_id = %trigger.trigger_id, %bot_id, side = %resolved_side, "trigger queued a trade");
            Ok(())
        }
    }
}

async fn fetch_klines(
    symbol: &str,
    timeframe: &str,
) -> Option<Vec<crate::brokers::traits::Kline>> {
    let broker = BrokerFactory::create_broker(BrokerConfig {
        broker_type: crate::brokers::parse_broker_type("binance_spot")?,
        api_key: "public_data".to_string(),
        secret_key: "public_data".to_string(),
        passphrase: Some("public_data".to_string()),
        is_testnet: false,
        gmx_chain_id: None,
        onchain: None,
    })
    .ok()?;
    broker
        .get_klines(symbol, timeframe, Some(KLINE_FETCH_LIMIT))
        .await
        .ok()
}
