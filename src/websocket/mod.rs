use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Extension, Path, Query,
    },
    response::Response,
};
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use serde_json::json;
use tokio::sync::broadcast;
use uuid::Uuid;
use std::sync::Arc;

use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::models::{MarketData, TechnicalIndicatorsWebSocket};
use crate::database::CassandraClient;
use crate::api::copy_trading::PUBLIC_COPY_SOURCE_USER_ID;
use crate::security::auth::{Claims, InternalAdminAccess};
use crate::brokers::factory::{BrokerConfig, BrokerFactory};
use crate::brokers::traits::BrokerType;
use serde::Deserialize;
use std::time::Duration;

#[derive(serde::Deserialize)]
pub struct WsConnectParams {
    external: Option<bool>,
}

#[derive(Deserialize)]
pub struct MarketDataWsParams {
    broker: String,
    symbol: String,
    interval_secs: Option<u64>,
}

#[derive(DeserializeRow)]
struct BotRow {
    id: Uuid,
    name: String,
    symbol: String,
    is_active: bool,
}

#[derive(DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
}

#[derive(DeserializeRow)]
struct TechnicalIndicatorSnapshotRow {
    timestamp: i64,
    price: scylla::value::CqlDecimal,
    volume: scylla::value::CqlDecimal,
    short_ema: Option<scylla::value::CqlDecimal>,
    upper_band: Option<scylla::value::CqlDecimal>,
    lower_band: Option<scylla::value::CqlDecimal>,
    macd: Option<scylla::value::CqlDecimal>,
    signal: Option<scylla::value::CqlDecimal>,
    rsi: Option<scylla::value::CqlDecimal>,
    vwap: Option<scylla::value::CqlDecimal>,
    tenkan_sen: Option<scylla::value::CqlDecimal>,
    kijun_sen: Option<scylla::value::CqlDecimal>,
    senkou_span_a: Option<scylla::value::CqlDecimal>,
    senkou_span_b: Option<scylla::value::CqlDecimal>,
}

pub type BroadcastTx = broadcast::Sender<String>;

pub async fn websocket_handler(
    ws: WebSocketUpgrade,
    Extension(cassandra): Extension<Arc<CassandraClient>>,
    Extension(tx): Extension<BroadcastTx>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
    Query(params): Query<WsConnectParams>,
) -> Response {
    let requester_id = match Uuid::parse_str(&claims.sub) {
        Ok(v) => v,
        Err(_) => {
            return Response::builder()
                .status(axum::http::StatusCode::UNAUTHORIZED)
                .body(axum::body::Body::from("invalid token subject"))
                .unwrap();
        }
    };
    let owner_rows: Vec<BotOwnerRow> = match cassandra
        .execute_typed("SELECT user_id FROM trading_bots WHERE id = ?", (bot_id,), Consistency::Quorum)
        .await
    {
        Ok(rows) => rows,
        Err(_) => {
            return Response::builder()
                .status(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
                .body(axum::body::Body::from("failed to load bot"))
                .unwrap();
        }
    };
    let owner = match owner_rows.into_iter().next() {
        Some(row) => row,
        None => {
            return Response::builder()
                .status(axum::http::StatusCode::NOT_FOUND)
                .body(axum::body::Body::from("bot not found"))
                .unwrap();
        }
    };
    let public_copy_source_owner =
        Uuid::parse_str(PUBLIC_COPY_SOURCE_USER_ID).ok() == Some(owner.user_id);
    if owner.user_id != requester_id && !internal_admin.0 && !public_copy_source_owner {
        return Response::builder()
            .status(axum::http::StatusCode::FORBIDDEN)
            .body(axum::body::Body::from("forbidden"))
            .unwrap();
    }

    ws.on_upgrade(move |socket| websocket_connection(socket, cassandra, tx, bot_id))
}

pub async fn market_data_ws_handler(
    ws: WebSocketUpgrade,
    Query(params): Query<MarketDataWsParams>,
) -> Response {
    if params.broker.trim().is_empty() || params.symbol.trim().is_empty() {
        return Response::builder()
            .status(axum::http::StatusCode::BAD_REQUEST)
            .body(axum::body::Body::from("broker and symbol are required"))
            .unwrap();
    }

    ws.on_upgrade(move |socket| market_data_ws_connection(socket, params))
}

pub async fn public_copy_source_ws_handler(
    ws: WebSocketUpgrade,
    Extension(cassandra): Extension<Arc<CassandraClient>>,
    Extension(tx): Extension<BroadcastTx>,
    Path(bot_id): Path<Uuid>,
) -> Response {
    let owner_rows: Vec<BotOwnerRow> = match cassandra
        .execute_typed("SELECT user_id FROM trading_bots WHERE id = ?", (bot_id,), Consistency::Quorum)
        .await
    {
        Ok(rows) => rows,
        Err(_) => {
            return Response::builder()
                .status(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
                .body(axum::body::Body::from("failed to load bot"))
                .unwrap();
        }
    };
    let Some(owner) = owner_rows.into_iter().next() else {
        return Response::builder()
            .status(axum::http::StatusCode::NOT_FOUND)
            .body(axum::body::Body::from("bot not found"))
            .unwrap();
    };
    let public_copy_source_owner =
        Uuid::parse_str(PUBLIC_COPY_SOURCE_USER_ID).ok() == Some(owner.user_id);
    if !public_copy_source_owner {
        return Response::builder()
            .status(axum::http::StatusCode::FORBIDDEN)
            .body(axum::body::Body::from("public copy source required"))
            .unwrap();
    }

    ws.on_upgrade(move |socket| websocket_connection(socket, cassandra, tx, bot_id))
}

async fn websocket_connection(
    mut socket: WebSocket,
    cassandra: Arc<CassandraClient>,
    tx: BroadcastTx,
    bot_id: Uuid,
) {
    // Verify bot exists
    let query = "SELECT id, name, symbol, is_active FROM trading_bots WHERE id = ?";
    let bot = match cassandra
        .execute_typed::<BotRow>(query, (bot_id,), Consistency::Quorum)
        .await
    {
        Ok(mut rows) => match rows.pop() {
            Some(bot) => bot,
            None => {
                let _ = socket
                    .send(Message::Text(
                        json!({
                            "error": "Bot not found",
                            "bot_id": bot_id
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
                return;
            }
        },
        Err(_) => {
            let _ = socket
                .send(Message::Text(
                    json!({
                        "error": "Failed to load bot",
                        "bot_id": bot_id
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            return;
        }
    };

    // Send initial bot info
    let welcome_msg = json!({
        "type": "welcome",
        "bot_id": bot.id,
        "bot_name": bot.name,
        "symbol": bot.symbol,
        "is_active": bot.is_active,
        "timestamp": chrono::Utc::now()
    });

    if socket
        .send(Message::Text(welcome_msg.to_string().into()))
        .await
        .is_err()
    {
        return;
    }

    if send_historical_candles(&mut socket, &cassandra, &bot).await.is_err() {
        return;
    }

    if send_latest_indicator_snapshot(&mut socket, &cassandra, &bot).await.is_err() {
        return;
    }

    // Subscribe to broadcasts for this bot
    let mut rx = tx.subscribe();

    // Handle incoming messages and broadcast updates
    loop {
        tokio::select! {
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if text == "ping" {
                            let pong = json!({
                                "type": "pong",
                                "timestamp": chrono::Utc::now()
                            });
                            if socket.send(Message::Text(pong.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) => {
                        break;
                    }
                    Some(Err(_)) => break,
                    None => break,
                    _ => {}
                }
            }

            // Handle broadcast messages
            broadcast_msg = rx.recv() => {
                match broadcast_msg {
                    Ok(msg) => {
                        if let Ok(data) = serde_json::from_str::<serde_json::Value>(&msg) {
                            if let Some(msg_bot_id) = data.get("bot_id").and_then(|v| v.as_str()) {
                                if msg_bot_id == bot_id.to_string() {
                                    if socket.send(Message::Text(msg.clone().into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
        }
    }

    // Connection closed
    println!("WebSocket connection closed for bot: {}", bot_id);
}

#[derive(DeserializeRow)]
struct HistoricalTickRow {
    timestamp: i64,
    price: scylla::value::CqlDecimal,
    volume: scylla::value::CqlDecimal,
}

async fn send_historical_candles(
    socket: &mut WebSocket,
    cassandra: &Arc<CassandraClient>,
    bot: &BotRow,
) -> Result<(), ()> {
    const BUCKET_SECS: i64 = 60;
    const MAX_CANDLES: usize = 72;
    const MAX_TICKS: usize = 2000;

    let history_q = r#"
        SELECT timestamp, price, volume
        FROM technical_indicators
        WHERE bot_id = ?
        LIMIT 2000
    "#;
    let rows: Vec<HistoricalTickRow> = match cassandra
        .execute_typed(history_q, (bot.id,), Consistency::One)
        .await
    {
        Ok(rows) => rows,
        Err(_) => return Ok(()),
    };
    if rows.is_empty() {
        return Ok(());
    }

    // Aggregate tick rows into minute-bucketed OHLC candles.
    // Cassandra returns DESC by clustering order; process from oldest to newest.
    let mut ticks: Vec<(i64, f64, f64)> = rows
        .into_iter()
        .take(MAX_TICKS)
        .filter_map(|row| {
            use rust_decimal::prelude::ToPrimitive;
            let price = from_cassandra_decimal(row.price).ok()?.to_f64()?;
            let volume = from_cassandra_decimal(row.volume)
                .ok()
                .and_then(|d| d.to_f64())
                .unwrap_or(0.0);
            Some((row.timestamp, price, volume))
        })
        .collect();
    ticks.sort_by_key(|(ts, _, _)| *ts);

    let mut buckets: Vec<(i64, f64, f64, f64, f64, f64)> = Vec::new();
    for (ts_ms, price, volume) in ticks {
        let bucket_ms = (ts_ms / (BUCKET_SECS * 1000)) * (BUCKET_SECS * 1000);
        if let Some(last) = buckets.last_mut() {
            if last.0 == bucket_ms {
                if price > last.2 { last.2 = price; }
                if price < last.3 { last.3 = price; }
                last.4 = price;
                last.5 += volume;
                continue;
            }
        }
        buckets.push((bucket_ms, price, price, price, price, volume));
    }

    if buckets.len() > MAX_CANDLES {
        let skip = buckets.len() - MAX_CANDLES;
        buckets.drain(0..skip);
    }

    let candles: Vec<serde_json::Value> = buckets
        .into_iter()
        .map(|(bucket_ms, open, high, low, close, volume)| {
            let secs = bucket_ms / 1000;
            let mins = (secs / 60) % 60;
            let hours = (secs / 3600) % 24;
            let label = format!("{:02}:{:02}", hours, mins);
            json!({
                "time": label,
                "open": open,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
            })
        })
        .collect();

    if candles.is_empty() {
        return Ok(());
    }

    let message = json!({
        "type": "historical_candles",
        "bot_id": bot.id.to_string(),
        "bot_name": bot.name,
        "symbol": bot.symbol,
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "candles": candles,
    });

    socket
        .send(Message::Text(message.to_string().into()))
        .await
        .map_err(|_| ())
}

async fn send_latest_indicator_snapshot(
    socket: &mut WebSocket,
    cassandra: &Arc<CassandraClient>,
    bot: &BotRow,
) -> Result<(), ()> {
    let latest_q = r#"
        SELECT timestamp, price, volume, short_ema, upper_band, lower_band,
               macd, signal, rsi, vwap, tenkan_sen, kijun_sen, senkou_span_a, senkou_span_b
        FROM technical_indicators
        WHERE bot_id = ?
        LIMIT 1
    "#;
    let rows: Vec<TechnicalIndicatorSnapshotRow> = match cassandra
        .execute_typed(latest_q, (bot.id,), Consistency::One)
        .await
    {
        Ok(rows) => rows,
        Err(_) => return Ok(()),
    };
    let Some(row) = rows.into_iter().next() else {
        return Ok(());
    };

    let message = json!({
        "type": "technical_indicators",
        "bot_id": bot.id.to_string(),
        "bot_name": bot.name,
        "symbol": bot.symbol,
        "timestamp": chrono::DateTime::from_timestamp(row.timestamp / 1000, 0)
            .map(|ts| ts.to_rfc3339())
            .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
        "data": {
            "price": from_cassandra_decimal(row.price).ok(),
            "volume": from_cassandra_decimal(row.volume).ok(),
            "rsi": row.rsi.and_then(|v| from_cassandra_decimal(v).ok()),
            "vwap": row.vwap.and_then(|v| from_cassandra_decimal(v).ok()),
            "macd": row.macd.and_then(|v| from_cassandra_decimal(v).ok()),
            "signal": row.signal.and_then(|v| from_cassandra_decimal(v).ok()),
            "ema_short": row.short_ema.and_then(|v| from_cassandra_decimal(v).ok()),
            "bollinger_upper": row.upper_band.and_then(|v| from_cassandra_decimal(v).ok()),
            "bollinger_lower": row.lower_band.and_then(|v| from_cassandra_decimal(v).ok()),
            "ichimoku": {
                "tenkan_sen": row.tenkan_sen.and_then(|v| from_cassandra_decimal(v).ok()),
                "kijun_sen": row.kijun_sen.and_then(|v| from_cassandra_decimal(v).ok()),
                "senkou_span_a": row.senkou_span_a.and_then(|v| from_cassandra_decimal(v).ok()),
                "senkou_span_b": row.senkou_span_b.and_then(|v| from_cassandra_decimal(v).ok())
            },
            "signals": {
                "buy_strength": serde_json::Value::Null,
                "sell_strength": serde_json::Value::Null,
                "recommendation": serde_json::Value::Null
            }
        }
    });

    socket
        .send(Message::Text(message.to_string().into()))
        .await
        .map_err(|_| ())
}

fn broker_type_from_str(broker: &str) -> Option<BrokerType> {
    match broker.trim().to_lowercase().as_str() {
        "binance_spot" => Some(BrokerType::BinanceSpot),
        "binance_futures" => Some(BrokerType::BinanceFutures),
        "coinbase" => Some(BrokerType::Coinbase),
        "kraken" => Some(BrokerType::Kraken),
        "kraken_futures" => Some(BrokerType::KrakenFutures),
        "kucoin" => Some(BrokerType::KuCoin),
        "coinex" => Some(BrokerType::CoinEx),
        "coinw" => Some(BrokerType::CoinW),
        "mexc" => Some(BrokerType::MEXC),
        "okx" => Some(BrokerType::OKX),
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        _ => None,
    }
}

/// One shared upstream poll per `(broker, symbol)`, fanned out to every socket
/// watching it.
///
/// Each browser tab on the markets page opens one of these sockets. The old
/// shape gave every connection its own broker (and so its own HTTP client) and
/// its own REST poll loop, so twenty tabs on BTCUSDT meant twenty clients,
/// twenty TLS handshake sets and ten requests per second to the venue for one
/// number that is identical in all twenty answers. Cost scaled with viewers
/// instead of with data.
///
/// Now the first subscriber for a key starts the poller and the rest attach to
/// its broadcast. The payload is serialized once per tick rather than once per
/// viewer. The poller shuts down and deregisters when its last subscriber
/// leaves, so an idle deployment polls nothing.
mod market_feed {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use tokio::sync::broadcast;

    /// What the poller publishes. An upstream failure is broadcast rather than
    /// swallowed so each socket can close on its own, exactly as it did when it
    /// owned the poll.
    #[derive(Clone)]
    pub enum Update {
        /// Pre-serialized JSON — identical for every subscriber to this key.
        Data(Arc<str>),
        Failed,
    }

    struct Feed {
        tx: broadcast::Sender<Update>,
        /// Requested cadence per live subscriber. The poller ticks at the
        /// minimum, so one fast viewer speeds the feed up and its departure
        /// lets the feed slow back down.
        wanted_secs: Mutex<Vec<u64>>,
    }

    type Key = (BrokerType, String);

    fn registry() -> &'static Mutex<HashMap<Key, Arc<Feed>>> {
        static REGISTRY: std::sync::OnceLock<Mutex<HashMap<Key, Arc<Feed>>>> =
            std::sync::OnceLock::new();
        REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Held for the lifetime of one socket. Dropping it withdraws that socket's
    /// cadence vote, which is what lets the feed slow down again.
    pub struct Subscription {
        feed: Arc<Feed>,
        wanted_secs: u64,
        pub rx: broadcast::Receiver<Update>,
    }

    impl Drop for Subscription {
        fn drop(&mut self) {
            if let Ok(mut wanted) = self.feed.wanted_secs.lock() {
                if let Some(pos) = wanted.iter().position(|v| *v == self.wanted_secs) {
                    wanted.swap_remove(pos);
                }
            }
            // The registry entry is retired by the poller when it next sees no
            // receivers, not here: removing it on drop would race a subscriber
            // arriving in the same instant and leave it attached to a feed
            // nothing is polling.
        }
    }

    /// Subscribe to `(broker_type, symbol)`, starting the poller if this is the
    /// first subscriber. `Err` means the broker could not be constructed.
    pub fn subscribe(
        broker_type: BrokerType,
        symbol: String,
        wanted_secs: u64,
    ) -> Result<Subscription, ()> {
        let key = (broker_type, symbol.clone());
        let mut registry = registry().lock().map_err(|_| ())?;

        if let Some(feed) = registry.get(&key) {
            let rx = feed.tx.subscribe();
            if let Ok(mut wanted) = feed.wanted_secs.lock() {
                wanted.push(wanted_secs);
            }
            return Ok(Subscription {
                feed: feed.clone(),
                wanted_secs,
                rx,
            });
        }

        let broker = BrokerFactory::create_broker(BrokerConfig {
            broker_type,
            api_key: String::new(),
            secret_key: String::new(),
            passphrase: None,
            is_testnet: false,
            onchain: None,
            gmx_chain_id: None,
        })
        .map_err(|_| ())?;

        // Capacity 8: a subscriber that has not drained in eight ticks is
        // hopelessly behind, and market data has no value in replay — lagging
        // it is better than stalling the poller for everyone else.
        let (tx, rx) = broadcast::channel(8);
        let feed = Arc::new(Feed {
            tx,
            wanted_secs: Mutex::new(vec![wanted_secs]),
        });
        registry.insert(key.clone(), feed.clone());
        drop(registry);

        let broker_label = format!("{:?}", broker_type).to_lowercase();
        tokio::spawn(run_poller(key.clone(), feed.clone(), broker, broker_label));

        Ok(Subscription {
            feed,
            wanted_secs,
            rx,
        })
    }

    async fn run_poller(
        key: Key,
        feed: Arc<Feed>,
        broker: Arc<dyn crate::brokers::traits::Broker>,
        broker_label: String,
    ) {
        let symbol = key.1.clone();
        loop {
            let wait = feed
                .wanted_secs
                .lock()
                .ok()
                .and_then(|w| w.iter().copied().min())
                .unwrap_or(2);
            tokio::time::sleep(Duration::from_secs(wait)).await;

            // Last subscriber gone: retire the feed. Re-checked under the
            // registry lock so a subscriber arriving in this instant is not
            // handed a feed whose poller is about to exit.
            if feed.tx.receiver_count() == 0 {
                if let Ok(mut registry) = registry().lock() {
                    let still_idle = registry
                        .get(&key)
                        .map(|current| {
                            Arc::ptr_eq(current, &feed) && current.tx.receiver_count() == 0
                        })
                        .unwrap_or(false);
                    if still_idle {
                        registry.remove(&key);
                        return;
                    }
                }
            }

            let update = match broker.get_market_data(&symbol).await {
                Ok(data) => {
                    let payload = json!({
                        "type": "market_data",
                        "broker": broker_label,
                        "symbol": data.symbol,
                        "price": data.price,
                        "bid_price": data.bid_price,
                        "ask_price": data.ask_price,
                        "volume": data.volume,
                        "timestamp": data.timestamp,
                    });
                    Update::Data(Arc::from(payload.to_string().as_str()))
                }
                Err(_) => Update::Failed,
            };
            // Only error is "no receivers", which the check above handles.
            let _ = feed.tx.send(update);
        }
    }
}

async fn market_data_ws_connection(mut socket: WebSocket, params: MarketDataWsParams) {
    let broker_type = match broker_type_from_str(&params.broker) {
        Some(broker_type) => broker_type,
        None => {
            let _ = socket
                .send(Message::Text("unsupported broker".into()))
                .await;
            return;
        }
    };

    if matches!(broker_type, BrokerType::Coinbase) {
        let _ = socket
            .send(Message::Text("coinbase requires authenticated API keys".into()))
            .await;
        return;
    }

    let interval_secs = params.interval_secs.unwrap_or(2).clamp(1, 60);
    let mut subscription =
        match market_feed::subscribe(broker_type, params.symbol.clone(), interval_secs) {
            Ok(subscription) => subscription,
            Err(()) => {
                let _ = socket
                    .send(Message::Text("failed to initialize broker".into()))
                    .await;
                return;
            }
        };

    loop {
        tokio::select! {
            update = subscription.rx.recv() => {
                match update {
                    Ok(market_feed::Update::Data(payload)) => {
                        if socket.send(Message::Text(payload.as_ref().into())).await.is_err() {
                            break;
                        }
                    }
                    Ok(market_feed::Update::Failed) => {
                        let _ = socket
                            .send(Message::Text("failed to fetch market data".into()))
                            .await;
                        break;
                    }
                    // Lagged: this socket fell behind the feed. Skipping to the
                    // newest tick is the right recovery for a price ticker.
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Text(text))) if text == "ping" => {
                        let _ = socket.send(Message::Text("pong".into())).await;
                    }
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

// Function to broadcast technical indicators to WebSocket clients
pub async fn broadcast_technical_indicators(
    tx: &BroadcastTx,
    indicators: &TechnicalIndicatorsWebSocket,
) {
    let message = json!({
        "type": "technical_indicators",
        "bot_id": indicators.bot_id,
        "symbol": indicators.symbol,
        "timestamp": indicators.timestamp,
        "data": {
            "price": indicators.price,
            "volume": indicators.volume,
            "rsi": indicators.rsi,
            "vwap": indicators.vwap,
            "macd": indicators.macd,
            "signal": indicators.signal,
            "ema_short": indicators.short_ema,
            "ema_long": indicators.long_ema,
            "bollinger_upper": indicators.upper_band,
            "bollinger_lower": indicators.lower_band,
            "ichimoku": {
                "tenkan_sen": indicators.tenkan_sen,
                "kijun_sen": indicators.kijun_sen,
                "senkou_span_a": indicators.senkou_span_a,
                "senkou_span_b": indicators.senkou_span_b
            },
            "signals": {
                "buy_strength": indicators.buy_signals,
                "sell_strength": indicators.sell_signals,
                "recommendation": indicators.recommendation
            }
        }
    });

    let _ = tx.send(message.to_string());
}

// Function to broadcast market data updates
pub async fn broadcast_market_data(
    tx: &BroadcastTx,
    market_data: &MarketData,
    bot_id: Option<Uuid>,
) {
    let message = json!({
        "type": "market_data",
        "bot_id": bot_id,
        "symbol": market_data.symbol,
        "timestamp": market_data.timestamp,
        "data": {
            "price": market_data.price,
            "volume": market_data.volume,
            "change_24h": market_data.change_24h,
            "change_percent_24h": market_data.change_percent_24h
        }
    });

    let _ = tx.send(message.to_string());
}

// Function to broadcast trade execution updates
pub async fn broadcast_trade_execution(
    tx: &BroadcastTx,
    bot_id: Uuid,
    trade_type: &str,
    quantity: rust_decimal::Decimal,
    price: rust_decimal::Decimal,
    profit_loss: Option<rust_decimal::Decimal>,
) {
    let message = json!({
        "type": "trade_execution",
        "bot_id": bot_id,
        "timestamp": chrono::Utc::now(),
        "data": {
            "trade_type": trade_type,
            "quantity": quantity,
            "price": price,
            "profit_loss": profit_loss,
            "total_amount": quantity * price
        }
    });

    let _ = tx.send(message.to_string());
}
