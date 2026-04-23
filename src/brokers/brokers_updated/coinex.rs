use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::{
    AccountBalance, Broker, BrokerResult, BrokerType, Kline, MarketData, OrderRequest,
    OrderResponse, OrderSide, OrderStatus, OrderType, Position, QuoteSignal, TimeInForce,
    WebSocketSignal,
};
use crate::brokers::websocket_manager::connect_with_retry;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

pub struct CoinExBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl CoinExBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.coinex.com".to_string(),
        }
    }

    fn map_interval(interval: &str) -> &str {
        match interval {
            "1m" => "1min",
            "3m" => "3min",
            "5m" => "5min",
            "15m" => "15min",
            "30m" => "30min",
            "1h" => "1hour",
            "4h" => "4hour",
            "1d" => "1day",
            _ => "1min",
        }
    }

    fn interval_millis(interval: &str) -> i64 {
        match interval {
            "1m" => 60_000,
            "3m" => 180_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "4h" => 14_400_000,
            "1d" => 86_400_000,
            _ => 60_000,
        }
    }
}

#[async_trait]
impl Broker for CoinExBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::CoinEx
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/v1/market/list", self.base_url);
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let symbols = resp["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|s| s.as_str().map(String::from))
            .collect();
        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/v1/market/ticker?market={}", self.base_url, symbol);
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let ticker = resp
            .get("data")
            .and_then(|d| d.get("ticker"))
            .ok_or("Missing ticker")?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["last"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["buy"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["sell"].as_str().unwrap_or("0").parse()?,
            volume: ticker["vol"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, _order: OrderRequest) -> BrokerResult<OrderResponse> {
        Err("CoinEx trading not implemented yet".into())
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<()> {
        Err("CoinEx cancel order not implemented yet".into())
    }

    async fn get_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<OrderResponse> {
        Err("CoinEx get order not implemented yet".into())
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        Err("CoinEx balances not implemented yet".into())
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Err("CoinEx positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("CoinEx leverage not implemented".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let url = format!(
            "{}/v1/market/kline?market={}&type={}&limit={}",
            self.base_url,
            symbol,
            mapped,
            limit.unwrap_or(200)
        );
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let data = resp["data"].as_array().ok_or("Missing kline data")?;

        let klines = data
            .iter()
            .filter_map(|arr| arr.as_array())
            .filter_map(|vals| {
                let ts = vals.get(0)?.as_i64()?;
                let open = vals.get(1)?.as_str()?.parse().ok()?;
                let close = vals.get(2)?.as_str()?.parse().ok()?;
                let high = vals.get(3)?.as_str()?.parse().ok()?;
                let low = vals.get(4)?.as_str()?.parse().ok()?;
                let volume = vals.get(5)?.as_str()?.parse().ok()?;
                Some(Kline {
                    open_time: ts * 1000,
                    close_time: ts * 1000 + Self::interval_millis(interval),
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect();

        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let ws_url = "wss://socket.coinex.com/v2/market";
        let interval = Self::map_interval(timeframe).to_string();
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to CoinEx WebSocket");
                        let (mut write, mut read) = ws_stream.split();
                        let mut msg_id: u64 = 1;

                        let sub_msg = json!({
                            "method": "kline.subscribe",
                            "params": [symbol.clone(), interval.clone()],
                            "id": msg_id
                        });
                        msg_id += 1;

                        if let Err(e) = write.send(Message::Text(sub_msg.to_string().into())).await
                        {
                            println!("⚠️ CoinEx subscribe failed: {}", e);
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"method": "server.ping", "id": msg_id});
                                    msg_id += 1;
                                    if let Err(e) = write.send(Message::Text(ping.to_string().into())).await {
                                        println!("⚠️ CoinEx ping failed: {}", e);
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                if json_msg.get("method").and_then(|m| m.as_str()) == Some("kline.update") {
                                                    if let Some(params) = json_msg.get("params").and_then(|p| p.as_array()) {
                                                        if params.len() >= 3 {
                                                            let market = params.get(0).and_then(|v| v.as_str()).unwrap_or_default();
                                                            if market != symbol {
                                                                continue;
                                                            }
                                                            if let Some(kline_vals) = params.get(2).and_then(|v| v.as_array()) {
                                                                if kline_vals.len() >= 6 {
                                                                    if let (Some(ts), Some(open), Some(close), Some(high), Some(low), Some(volume)) = (
                                                                        kline_vals.get(0).and_then(|v| v.as_i64()),
                                                                        kline_vals.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        kline_vals.get(2).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        kline_vals.get(3).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        kline_vals.get(4).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        kline_vals.get(5).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                    ) {
                                                                        let kline = Kline {
                                                                            open_time: ts * 1000,
                                                                            close_time: ts * 1000 + Self::interval_millis(&timeframe),
                                                                            open,
                                                                            high,
                                                                            low,
                                                                            close,
                                                                            volume,
                                                                        };

                                                                        let signal = WebSocketSignal {
                                                                            bot_id,
                                                                            symbol: symbol.clone(),
                                                                            timeframe: timeframe.clone(),
                                                                            kline,
                                                                            broker_type: BrokerType::CoinEx,
                                                                        };

                                                                        if signal_sender.send(signal).is_err() {
                                                                            println!("❌ CoinEx signal channel closed");
                                                                            return;
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                } else if json_msg.get("method").and_then(|m| m.as_str()) == Some("server.ping") {
                                                    let pong = json!({"method": "server.pong", "id": json_msg.get("id").and_then(|v| v.as_u64()).unwrap_or(msg_id)});
                                                    let _ = write.send(Message::Text(pong.to_string().into())).await;
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                                println!("⚠️ CoinEx pong failed: {}", e);
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => break,
                                        Some(Err(e)) => {
                                            println!("⚠️ CoinEx WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }

                        println!("🔄 Reconnecting CoinEx WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ CoinEx WebSocket connection failed: {}", e);
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
            }
        });

        Ok(())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> BrokerResult<()> {
        let ws_url = "wss://socket.coinex.com/v2/market";
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let mut msg_id: u64 = 1;

                        let sub_msg = json!({
                            "method": "state.subscribe",
                            "params": [symbol.clone()],
                            "id": msg_id
                        });
                        msg_id += 1;

                        if write
                            .send(Message::Text(sub_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"method": "server.ping", "id": msg_id});
                                    msg_id += 1;
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                if json_msg.get("method").and_then(|value| value.as_str()) == Some("state.update") {
                                                    let Some(params) = json_msg.get("params").and_then(|value| value.as_array()) else {
                                                        continue;
                                                    };
                                                    if params.len() < 2 {
                                                        continue;
                                                    }

                                                    let market = params[0].as_str().unwrap_or_default();
                                                    if market != symbol {
                                                        continue;
                                                    }

                                                    let Some(state) = params[1].as_object() else {
                                                        continue;
                                                    };

                                                    let bid_price = state.get("buy").and_then(|value| value.as_str()).and_then(|value| value.parse().ok());
                                                    let ask_price = state.get("sell").and_then(|value| value.as_str()).and_then(|value| value.parse().ok());
                                                    let bid_size = state.get("buy_amount").and_then(|value| value.as_str()).and_then(|value| value.parse().ok()).unwrap_or(Decimal::ONE);
                                                    let ask_size = state.get("sell_amount").and_then(|value| value.as_str()).and_then(|value| value.parse().ok()).unwrap_or(Decimal::ONE);

                                                    if let (Some(bid_price), Some(ask_price)) = (bid_price, ask_price) {
                                                        let signal = QuoteSignal {
                                                            symbol: symbol.clone(),
                                                            bid_price,
                                                            ask_price,
                                                            bid_size,
                                                            ask_size,
                                                            timestamp: chrono::Utc::now(),
                                                            broker_type: BrokerType::CoinEx,
                                                        };

                                                        if signal_sender.send(signal).is_err() {
                                                            return;
                                                        }
                                                    }
                                                } else if json_msg.get("method").and_then(|value| value.as_str()) == Some("server.ping") {
                                                    let pong = json!({"method": "server.pong", "id": json_msg.get("id").and_then(|value| value.as_u64()).unwrap_or(msg_id)});
                                                    let _ = write.send(Message::Text(pong.to_string().into())).await;
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            if write.send(Message::Pong(payload)).await.is_err() {
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
                }
            }
        });

        Ok(())
    }

    async fn stop_kline_websocket(&self, bot_id: Uuid) -> BrokerResult<()> {
        println!("Stopping CoinEx WebSocket for bot {}", bot_id);
        Ok(())
    }
}
