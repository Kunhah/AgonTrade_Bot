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
use crate::security::auth::{is_admin_tier, Claims};

#[derive(serde::Deserialize)]
pub struct WsConnectParams {
    external: Option<bool>,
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
    if owner.user_id != requester_id && !is_admin_tier(&claims.tier) {
        return Response::builder()
            .status(axum::http::StatusCode::FORBIDDEN)
            .body(axum::body::Body::from("forbidden"))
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
