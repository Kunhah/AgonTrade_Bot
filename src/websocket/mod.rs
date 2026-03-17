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

use crate::models::{MarketData, TechnicalIndicatorsWebSocket};
use crate::database::CassandraClient;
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
    if params.external != Some(true) {
        return Response::builder()
            .status(axum::http::StatusCode::FORBIDDEN)
            .body(axum::body::Body::from("websocket not enabled"))
            .unwrap();
    }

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
    if owner.user_id != requester_id && !internal_admin.0 {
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

fn broker_type_from_str(broker: &str) -> Option<BrokerType> {
    match broker.trim().to_lowercase().as_str() {
        "binance_spot" => Some(BrokerType::BinanceSpot),
        "binance_futures" => Some(BrokerType::BinanceFutures),
        "coinbase" => Some(BrokerType::Coinbase),
        "kraken" => Some(BrokerType::Kraken),
        "kraken_futures" => Some(BrokerType::KrakenFutures),
        "kucoin" => Some(BrokerType::KuCoin),
        "coinex" => Some(BrokerType::CoinEx),
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        _ => None,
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

    let broker_label = format!("{:?}", broker_type).to_lowercase();
    let broker = match BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key: String::new(),
        secret_key: String::new(),
        passphrase: None,
        is_testnet: false,
    }) {
        Ok(broker) => broker,
        Err(_) => {
            let _ = socket
                .send(Message::Text("failed to initialize broker".into()))
                .await;
            return;
        }
    };

    let interval_secs = params.interval_secs.unwrap_or(2).clamp(1, 60);
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    let symbol = params.symbol;

    loop {
        tokio::select! {
            _ = interval.tick() => {
                match broker.get_market_data(&symbol).await {
                    Ok(data) => {
                        let msg = json!({
                            "type": "market_data",
                            "broker": broker_label,
                            "symbol": data.symbol,
                            "price": data.price,
                            "bid_price": data.bid_price,
                            "ask_price": data.ask_price,
                            "volume": data.volume,
                            "timestamp": data.timestamp,
                        });
                        if socket.send(Message::Text(msg.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => {
                        let _ = socket
                            .send(Message::Text("failed to fetch market data".into()))
                            .await;
                        break;
                    }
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
