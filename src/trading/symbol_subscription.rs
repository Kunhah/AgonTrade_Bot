//! Per-`(broker, symbol)` WebSocket subscription manager that opens
//! ONE upstream stream at the finest active timeframe and synthesizes
//! all higher timeframes locally via `TimeframeAggregator`.
//!
//! Enabled by the `TIMEFRAME_AGGREGATION_ENABLED=true` env var. When
//! disabled, the engine uses its legacy per-`(broker, symbol, timeframe)`
//! WS path — this module is dormant.
//!
//! Architecture:
//!
//! ```text
//!   add_bot_internal(bot)
//!     │
//!     └─► SymbolSubscriptionManager.add_bot(broker_type, symbol, tf, bot_id)
//!           │
//!           ├─ If new (broker, symbol):
//!           │   spawn SymbolSubscription { aggregator, refcounts }
//!           │   open WS at finest_tf via Broker::start_kline_websocket
//!           │
//!           ├─ If finest_tf changes (e.g. a 1m bot is added to a previously
//!           │   5m-only symbol): abort old WS task, reset aggregator,
//!           │   reopen WS at the new finer base.
//!           │
//!           └─ WS task pushes base klines → intermediate channel →
//!              forwarder task → aggregator.on_base_kline → fans out
//!              base + derived signals to engine.websocket_tx.
//! ```
//!
//! Design doc: `docs/TIMEFRAME_AGGREGATION.md`

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use tokio::sync::{broadcast, Mutex};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::brokers::traits::{Broker, BrokerType, WebSocketSignal};
use crate::trading::timeframe_aggregator::TimeframeAggregator;

/// Parse Binance/KuCoin-style timeframe strings ("1m", "5m", "1h", "4h", "1d") into seconds.
/// Returns None for anything unrecognised — the caller should fall back to the
/// legacy per-tf path rather than synthesizing.
pub fn timeframe_to_seconds(tf: &str) -> Option<u64> {
    if tf.is_empty() {
        return None;
    }
    let (num_part, unit) = tf.split_at(tf.len() - 1);
    let n: u64 = num_part.parse().ok()?;
    let unit_seconds: u64 = match unit {
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        "w" => 604_800,
        "M" => 2_592_000, // Binance convention: 30d
        _ => return None,
    };
    Some(n.checked_mul(unit_seconds)?)
}

/// Reverse of `timeframe_to_seconds` for the common cases. Falls back
/// to the seconds-prefixed form for anything unusual.
pub fn seconds_to_timeframe(secs: u64) -> String {
    match secs {
        60 => "1m".to_string(),
        180 => "3m".to_string(),
        300 => "5m".to_string(),
        900 => "15m".to_string(),
        1_800 => "30m".to_string(),
        3_600 => "1h".to_string(),
        7_200 => "2h".to_string(),
        14_400 => "4h".to_string(),
        21_600 => "6h".to_string(),
        28_800 => "8h".to_string(),
        43_200 => "12h".to_string(),
        86_400 => "1d".to_string(),
        259_200 => "3d".to_string(),
        604_800 => "1w".to_string(),
        2_592_000 => "1M".to_string(),
        other => format!("{}s", other),
    }
}

/// Whether the aggregator path is enabled. Read at engine startup so
/// the choice is consistent across the engine's lifetime — we don't
/// want a single bot to flip from one path to the other mid-flight.
pub fn aggregation_enabled() -> bool {
    matches!(
        std::env::var("TIMEFRAME_AGGREGATION_ENABLED")
            .ok()
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("1") | Some("true") | Some("yes") | Some("on")
    )
}

/// State for one `(broker, symbol)` pair.
struct SymbolSubscription {
    broker_type: BrokerType,
    symbol: String,
    /// Refcount per timeframe (seconds → number of bots needing it).
    /// When this drops to zero for a timeframe, we unregister it from
    /// the aggregator. When the map empties entirely, the whole
    /// subscription is torn down.
    refcounts: HashMap<u64, usize>,
    /// Current base (finest) timeframe. None means no WS is open.
    current_base_seconds: Option<u64>,
    /// Aggregator for synthesized higher-tf klines.
    aggregator: TimeframeAggregator,
    /// WS task handle. Aborted on resubscribe.
    ws_task: Option<JoinHandle<()>>,
    /// Forwarder task handle. Reads from `intermediate_tx`, runs the
    /// aggregator, and pushes base + derived signals to the engine's
    /// broadcast channel. Aborted on resubscribe.
    forwarder_task: Option<JoinHandle<()>>,
    /// Intermediate channel for the current subscription. New
    /// channel per resubscribe to avoid spurious messages from old
    /// WS task.
    intermediate_tx: Option<broadcast::Sender<WebSocketSignal>>,
}

impl SymbolSubscription {
    fn new(broker_type: BrokerType, symbol: String) -> Self {
        Self {
            broker_type,
            symbol,
            refcounts: HashMap::new(),
            current_base_seconds: None,
            // base_seconds = 0 is a sentinel; real value set on first add_bot.
            aggregator: TimeframeAggregator::new(0),
            ws_task: None,
            forwarder_task: None,
            intermediate_tx: None,
        }
    }

    fn finest_tf_seconds(&self) -> Option<u64> {
        self.refcounts.keys().copied().min()
    }

    /// Tear down the current WS + forwarder tasks. Used on resubscribe
    /// (base tf changed) and on full shutdown.
    fn abort_current_tasks(&mut self) {
        if let Some(handle) = self.ws_task.take() {
            handle.abort();
        }
        if let Some(handle) = self.forwarder_task.take() {
            handle.abort();
        }
        self.intermediate_tx = None;
    }
}

/// Public manager held by `TradingEngine`. Thread-safe via an inner Mutex.
pub struct SymbolSubscriptionManager {
    inner: Mutex<ManagerInner>,
    /// The engine's broadcast channel — where we emit base + derived
    /// klines so `websocket_signal_loop` picks them up unchanged.
    engine_signal_tx: broadcast::Sender<WebSocketSignal>,
}

struct ManagerInner {
    subscriptions: HashMap<(BrokerType, String), SymbolSubscription>,
}

impl SymbolSubscriptionManager {
    pub fn new(engine_signal_tx: broadcast::Sender<WebSocketSignal>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(ManagerInner {
                subscriptions: HashMap::new(),
            }),
            engine_signal_tx,
        })
    }

    /// Register a bot's interest in `(broker, symbol, timeframe)`. If
    /// this introduces a finer base timeframe than what's currently
    /// subscribed, the WS is restarted at the new finer base.
    ///
    /// `broker` is borrowed only for the duration of the WS startup;
    /// after that the WS task owns its own state. So the caller can
    /// pass a `Box<dyn Broker>` from `create_broker_for_bot` without
    /// keeping a long-lived reference.
    pub async fn add_bot(
        &self,
        broker_type: BrokerType,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        broker: &(dyn Broker + Send + Sync),
    ) -> Result<()> {
        let Some(tf_secs) = timeframe_to_seconds(timeframe) else {
            return Err(anyhow!(
                "timeframe '{}' not recognised by aggregator path — fall back to legacy",
                timeframe
            ));
        };

        let key = (broker_type.clone(), symbol.to_string());
        let mut inner = self.inner.lock().await;
        let sub = inner
            .subscriptions
            .entry(key.clone())
            .or_insert_with(|| SymbolSubscription::new(broker_type.clone(), symbol.to_string()));

        // Refcount
        *sub.refcounts.entry(tf_secs).or_insert(0) += 1;
        let new_base = sub.finest_tf_seconds().expect("just inserted ≥1 entry");

        let needs_resubscribe = sub.current_base_seconds != Some(new_base);
        if needs_resubscribe {
            // Tear down the old WS/forwarder if any, rebuild the
            // aggregator at the new base, and start a fresh WS.
            sub.abort_current_tasks();
            sub.aggregator = TimeframeAggregator::new(new_base);
            // Register all OTHER (higher) tfs as derived.
            for &tf in sub.refcounts.keys() {
                if tf != new_base {
                    // Only multiples of base can be derived. Other tfs
                    // are silently skipped — they'll fall back to legacy
                    // path or be unsupported.
                    let _ = sub.aggregator.register_derived(tf);
                }
            }
            sub.current_base_seconds = Some(new_base);

            // Spawn fresh WS + forwarder.
            let base_tf_str = seconds_to_timeframe(new_base);
            let (intermediate_tx, intermediate_rx) = broadcast::channel::<WebSocketSignal>(1000);
            sub.intermediate_tx = Some(intermediate_tx.clone());

            // Forwarder runs the aggregator; one per subscription instance.
            sub.forwarder_task = Some(self.spawn_forwarder(
                broker_type.clone(),
                symbol.to_string(),
                new_base,
                sub.aggregator.clone(),
                intermediate_rx,
            ));

            // WS task lives in the broker. We pass `bot_id` for logging
            // only — the dispatch in `websocket_signal_loop` is keyed
            // by `(broker, symbol, tf)`, not bot_id.
            let venue_symbol = crate::brokers::canonical_broker_symbol(broker_type.clone(), symbol);
            broker
                .start_kline_websocket(&venue_symbol, &base_tf_str, bot_id, intermediate_tx)
                .await
                .map_err(|e| anyhow!("start_kline_websocket failed: {}", e))?;

            // Note: `start_kline_websocket` spawns its task internally
            // and returns immediately. We don't get a JoinHandle back,
            // so we can't abort it via ws_task here. The intermediate
            // channel close (on next resubscribe) will cause the WS
            // task's signal_sender.send() to fail and the task to
            // exit naturally — see binance_spot.rs:674.
            sub.ws_task = None;

            tracing::info!(
                ?broker_type,
                symbol = %symbol,
                base_tf_secs = new_base,
                base_tf = %base_tf_str,
                derived_tfs = ?sub.aggregator.registered_derived(),
                "symbol_subscription: (re)started WS at new base"
            );
        } else {
            // Same base — just register the new derived tf if needed.
            if tf_secs != new_base {
                if let Err(e) = sub.aggregator.register_derived(tf_secs) {
                    tracing::warn!(
                        ?broker_type,
                        symbol = %symbol,
                        tf = tf_secs,
                        error = ?e,
                        "symbol_subscription: failed to register derived timeframe — skipping"
                    );
                }
            }
        }

        Ok(())
    }

    /// Decrement refcount; if a timeframe's refcount drops to zero,
    /// stop derived emission for it. If the whole subscription empties,
    /// tear it down.
    pub async fn remove_bot(
        &self,
        broker_type: BrokerType,
        symbol: &str,
        timeframe: &str,
    ) -> Result<()> {
        let Some(tf_secs) = timeframe_to_seconds(timeframe) else {
            return Ok(()); // unrecognised tf — caller used legacy path
        };

        let key = (broker_type.clone(), symbol.to_string());
        let mut inner = self.inner.lock().await;
        let Some(sub) = inner.subscriptions.get_mut(&key) else {
            return Ok(());
        };

        let count = sub.refcounts.entry(tf_secs).or_insert(0);
        if *count > 0 {
            *count -= 1;
        }
        if *count == 0 {
            sub.refcounts.remove(&tf_secs);
            // Only unregister if it isn't the current base — base
            // changes handled below.
            if sub.current_base_seconds != Some(tf_secs) {
                sub.aggregator.unregister_derived(tf_secs);
            }
        }

        if sub.refcounts.is_empty() {
            // No bots left; close the subscription entirely.
            sub.abort_current_tasks();
            inner.subscriptions.remove(&key);
            tracing::info!(
                ?broker_type,
                symbol = %symbol,
                "symbol_subscription: torn down (no bots remaining)"
            );
        } else {
            // The base may have just become coarser (if the only 1m bot
            // was removed and 5m bots remain). Resubscribe accordingly.
            // For v1 we do NOT resubscribe coarser-only — keeping the
            // finer WS open is wasteful but safe (we'll catch up when
            // a new bot adds). Tracked as a TODO.
            let new_base = sub.finest_tf_seconds().expect("non-empty");
            if Some(new_base) != sub.current_base_seconds {
                tracing::info!(
                    ?broker_type,
                    symbol = %symbol,
                    old_base = ?sub.current_base_seconds,
                    new_base,
                    "symbol_subscription: finest tf coarsened — leaving WS at old finer base for now (safe but slightly wasteful)"
                );
            }
        }

        Ok(())
    }

    /// Spawn the per-subscription forwarder task. Reads base klines
    /// from the intermediate channel, dispatches the base signal as-is,
    /// feeds the aggregator, and emits each completed derived window
    /// as a fresh `WebSocketSignal` on the engine's broadcast channel.
    fn spawn_forwarder(
        &self,
        broker_type: BrokerType,
        symbol: String,
        base_secs: u64,
        mut aggregator: TimeframeAggregator,
        mut intermediate_rx: broadcast::Receiver<WebSocketSignal>,
    ) -> JoinHandle<()> {
        let engine_tx = self.engine_signal_tx.clone();
        let base_tf_str = seconds_to_timeframe(base_secs);

        tokio::spawn(async move {
            loop {
                match intermediate_rx.recv().await {
                    Ok(signal) => {
                        // Reset the aggregator if we detect a gap: the
                        // WS layer reconnects internally on errors, but
                        // it doesn't notify us about gaps. The
                        // aggregator's own gap detection handles
                        // missing base bars on its own. So just feed it.

                        // Dispatch the base kline first (downstream
                        // expects a signal at the bot's tf — the base
                        // signal already has timeframe = base_tf_str).
                        // Make a defensive copy: the incoming signal's
                        // `timeframe` might or might not match the
                        // string we'd render; force it to the canonical
                        // form so dispatch lookups work.
                        let base_signal = WebSocketSignal {
                            bot_id: signal.bot_id,
                            symbol: signal.symbol.clone(),
                            timeframe: base_tf_str.clone(),
                            kline: signal.kline.clone(),
                            broker_type: signal.broker_type.clone(),
                        };
                        if engine_tx.send(base_signal).is_err() {
                            tracing::error!(
                                ?broker_type,
                                symbol = %symbol,
                                "symbol_subscription: engine channel closed; exiting forwarder"
                            );
                            return;
                        }

                        // Feed aggregator and emit synthesized derived klines.
                        for (derived_secs, synth_kline) in aggregator.on_base_kline(&signal.kline) {
                            let synth_signal = WebSocketSignal {
                                bot_id: signal.bot_id,
                                symbol: symbol.clone(),
                                timeframe: seconds_to_timeframe(derived_secs),
                                kline: synth_kline,
                                broker_type: broker_type.clone(),
                            };
                            if engine_tx.send(synth_signal).is_err() {
                                tracing::error!(
                                    ?broker_type,
                                    symbol = %symbol,
                                    "symbol_subscription: engine channel closed mid-derived; exiting"
                                );
                                return;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        // Forwarder fell behind the WS task. Safest
                        // action is to reset the aggregator — we may
                        // have skipped a base kline mid-window.
                        tracing::warn!(
                            ?broker_type,
                            symbol = %symbol,
                            skipped,
                            "symbol_subscription: forwarder lagged — resetting aggregator"
                        );
                        aggregator.reset();
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        // The intermediate channel was dropped — usually
                        // because the subscription is being rebuilt at
                        // a new base. Normal shutdown path.
                        tracing::debug!(
                            ?broker_type,
                            symbol = %symbol,
                            "symbol_subscription: intermediate channel closed; forwarder exiting"
                        );
                        return;
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeframe_to_seconds_known_values() {
        assert_eq!(timeframe_to_seconds("1m"), Some(60));
        assert_eq!(timeframe_to_seconds("5m"), Some(300));
        assert_eq!(timeframe_to_seconds("1h"), Some(3_600));
        assert_eq!(timeframe_to_seconds("4h"), Some(14_400));
        assert_eq!(timeframe_to_seconds("1d"), Some(86_400));
        assert_eq!(timeframe_to_seconds("1w"), Some(604_800));
    }

    #[test]
    fn timeframe_to_seconds_rejects_garbage() {
        assert_eq!(timeframe_to_seconds(""), None);
        assert_eq!(timeframe_to_seconds("abc"), None);
        assert_eq!(timeframe_to_seconds("5"), None); // missing unit
        assert_eq!(timeframe_to_seconds("xs"), None);
    }

    #[test]
    fn round_trip_seconds_timeframe() {
        for tf in &["1m", "5m", "15m", "1h", "4h", "1d"] {
            let secs = timeframe_to_seconds(tf).unwrap();
            assert_eq!(seconds_to_timeframe(secs), *tf);
        }
    }

    #[tokio::test]
    async fn removing_the_final_reference_drops_the_subscription() {
        let (engine_tx, _) = broadcast::channel(8);
        let manager = SymbolSubscriptionManager::new(engine_tx);
        let broker_type = BrokerType::BinanceFutures;
        let symbol = "BTCUSDT";
        let key = (broker_type.clone(), symbol.to_string());

        {
            let mut inner = manager.inner.lock().await;
            let mut subscription =
                SymbolSubscription::new(broker_type.clone(), symbol.to_string());
            subscription.refcounts.insert(60, 1);
            subscription.current_base_seconds = Some(60);
            inner.subscriptions.insert(key.clone(), subscription);
        }

        manager.remove_bot(broker_type, symbol, "1m").await.unwrap();

        assert!(!manager.inner.lock().await.subscriptions.contains_key(&key));
    }

    // Note: `aggregation_enabled()` reads an env var. We deliberately
    // don't unit-test it here because mutating process-wide env from
    // unit tests races with parallel test execution. The parse logic
    // (`matches!` on a small set of strings) is trivially correct by
    // inspection; the integration-test flag in CI/deploys catches
    // any regression in practice.
}
