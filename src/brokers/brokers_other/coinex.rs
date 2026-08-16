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
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

fn coinex_check_code(response: &Value) -> BrokerResult<()> {
    if let Some(code) = response.get("code").and_then(Value::as_i64) {
        if code != 0 {
            let msg = response.get("message").and_then(Value::as_str).unwrap_or("");
            return Err(format!("CoinEx error {code}: {msg}").into());
        }
    }
    Ok(())
}

fn coinex_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn coinex_order_status(text: &str) -> OrderStatus {
    match text {
        "open" | "active" | "new" => OrderStatus::New,
        "part_filled" | "partial_filled" | "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" | "done" => OrderStatus::Filled,
        "cancel" | "cancelled" | "canceled" | "part_canceled" | "part_cancelled" => {
            OrderStatus::Canceled
        }
        _ => OrderStatus::Filled,
    }
}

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

    fn sign(&self, payload: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// CoinEx V2 signs `METHOD + request_path + body + timestamp` with HMAC-SHA256;
    /// signature is hex lowercase. `body` is the literal JSON for POST or empty for GET.
    async fn signed_request(
        &self,
        method: reqwest::Method,
        request_path: &str,
        body: Option<&Value>,
    ) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let body_str = body.map(|v| v.to_string()).unwrap_or_default();
        let payload = format!(
            "{}{}{}{}",
            method.as_str(),
            request_path,
            body_str,
            timestamp
        );
        let signature = self.sign(&payload);
        let url = format!("{}{}", self.base_url, request_path);

        let mut request = self
            .client
            .request(method.clone(), url)
            .header("X-COINEX-KEY", &self.api_key)
            .header("X-COINEX-SIGN", signature)
            .header("X-COINEX-TIMESTAMP", timestamp)
            .header("Content-Type", "application/json");

        if !body_str.is_empty() {
            request = request.body(body_str);
        }

        let response: Value = request.send().await?.json().await?;
        coinex_check_code(&response)?;
        Ok(response)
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

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let order_type = match (order.order_type.clone(), order.time_in_force.clone()) {
            (OrderType::Market, _) => "market",
            (_, Some(TimeInForce::IOC)) => "ioc",
            (_, Some(TimeInForce::FOK)) => "fok",
            _ => "limit",
        };
        let mut body = json!({
            "market": order.symbol,
            "market_type": "SPOT",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "type": order_type,
            "amount": order.quantity.to_string(),
        });
        if let Some(price) = order.price {
            body["price"] = json!(price.to_string());
        }
        let response = self
            .signed_request(reqwest::Method::POST, "/v2/spot/order", Some(&body))
            .await?;
        let data = response.get("data").ok_or("CoinEx place_order: missing data")?;
        let order_id = data
            .get("order_id")
            .map(|v| {
                v.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| v.as_str().map(str::to_string))
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err("CoinEx place_order: missing order_id".into());
        }
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: coinex_decimal(data, "filled_amount"),
            price: coinex_decimal(data, "price").max(order.price.unwrap_or(Decimal::ZERO)),
            status: coinex_order_status(data["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        // CoinEx accepts order_id as integer; fall back to passing the raw string
        // when it doesn't parse so any future ID format still flows through.
        let order_id_value = order_id
            .parse::<i64>()
            .map(|n| Value::from(n))
            .unwrap_or_else(|_| Value::from(order_id));
        let body = json!({
            "market": symbol,
            "market_type": "SPOT",
            "order_id": order_id_value,
        });
        self.signed_request(reqwest::Method::POST, "/v2/spot/cancel-order", Some(&body))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let path = format!("/v2/spot/order-status?market={symbol}&order_id={order_id}");
        let response = self
            .signed_request(reqwest::Method::GET, &path, None)
            .await?;
        let data = response.get("data").ok_or("CoinEx get_order: missing data")?;
        Ok(OrderResponse {
            id: data
                .get("order_id")
                .and_then(|v| v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(str::to_string)))
                .unwrap_or_else(|| order_id.to_string()),
            symbol: symbol.to_string(),
            side: match data["side"].as_str() {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: coinex_decimal(data, "amount"),
            filled_quantity: coinex_decimal(data, "filled_amount"),
            price: coinex_decimal(data, "price"),
            status: coinex_order_status(data["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let response = self
            .signed_request(reqwest::Method::GET, "/v2/assets/spot/balance", None)
            .await?;
        let mut out = Vec::new();
        if let Some(rows) = response["data"].as_array() {
            for row in rows {
                let asset = row["ccy"].as_str().unwrap_or("").to_string();
                if asset.is_empty() {
                    continue;
                }
                out.push(AccountBalance {
                    asset,
                    free: coinex_decimal(row, "available"),
                    locked: coinex_decimal(row, "frozen"),
                });
            }
        }
        Ok(out)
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
