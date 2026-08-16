use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::{
    AccountBalance, Broker, BrokerResult, BrokerType, Kline, MarketData, OrderRequest,
    OrderResponse, OrderSide, OrderStatus, OrderType, Position, QuoteSignal, TimeInForce,
    WebSocketSignal,
};
use crate::brokers::websocket_manager::connect_with_retry;
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

pub struct KuCoinBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
}

fn split_delimited_symbol(symbol: &str) -> (Option<String>, Option<String>) {
    let normalized = symbol.replace('_', "-").replace('/', "-");
    if let Some((base, quote)) = normalized.split_once('-') {
        return (
            Some(base.trim().to_uppercase()),
            Some(quote.trim().to_uppercase()),
        );
    }
    (None, None)
}

impl KuCoinBroker {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://api.kucoin.com".to_string(),
        }
    }

    fn map_interval(timeframe: &str) -> &str {
        match timeframe {
            "1m" => "1min",
            "3m" => "3min",
            "5m" => "5min",
            "15m" => "15min",
            "30m" => "30min",
            "1h" => "1hour",
            "2h" => "2hour",
            "4h" => "4hour",
            "6h" => "6hour",
            "8h" => "8hour",
            "12h" => "12hour",
            "1d" => "1day",
            _ => "1min",
        }
    }

    fn interval_millis(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60_000,
            "3m" => 180_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "2h" => 7_200_000,
            "4h" => 14_400_000,
            "6h" => 21_600_000,
            "8h" => 28_800_000,
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            _ => 60_000,
        }
    }

    async fn fetch_ws_token(&self) -> BrokerResult<(String, String, u64)> {
        let url = format!("{}/api/v1/bullet-public", self.base_url);
        let resp: Value = self.client.post(url).send().await?.json().await?;

        let data = resp
            .get("data")
            .and_then(|d| d.as_object())
            .ok_or("Missing data field from KuCoin bullet response")?;

        let token = data
            .get("token")
            .and_then(|t| t.as_str())
            .ok_or("Missing token from KuCoin bullet response")?
            .to_string();

        let instance = data
            .get("instanceServers")
            .and_then(|v| v.as_array())
            .and_then(|arr| arr.first())
            .ok_or("Missing instanceServers from KuCoin bullet response")?;

        let endpoint = instance
            .get("endpoint")
            .and_then(|t| t.as_str())
            .ok_or("Missing endpoint for KuCoin WebSocket")?
            .to_string();

        let ping_interval = instance
            .get("pingInterval")
            .and_then(|t| t.as_u64())
            .unwrap_or(20_000);

        Ok((endpoint, token, ping_interval))
    }

    /// KuCoin V2 signature: HMAC-SHA256 over `timestamp + method + endpoint + body`,
    /// base64-encoded. Endpoint must include the query string for GET requests.
    fn sign(&self, timestamp: &str, method: &str, endpoint: &str, body: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let payload = format!("{timestamp}{method}{endpoint}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(payload.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    /// KuCoin V2 requires the passphrase itself to be HMAC-SHA256-signed and base64-encoded.
    fn signed_passphrase(&self) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(self.passphrase.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    async fn signed_request(
        &self,
        method: &str,
        endpoint: &str,
        body: Option<&str>,
    ) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let body_str = body.unwrap_or("");
        let signature = self.sign(&timestamp, method, endpoint, body_str);
        let passphrase = self.signed_passphrase();
        let url = format!("{}{}", self.base_url, endpoint);

        let req = match method {
            "GET" => self.client.get(&url),
            "POST" => self.client.post(&url),
            "DELETE" => self.client.delete(&url),
            _ => return Err(format!("Unsupported HTTP method: {method}").into()),
        };

        let req = req
            .header("KC-API-KEY", &self.api_key)
            .header("KC-API-SIGN", signature)
            .header("KC-API-TIMESTAMP", timestamp)
            .header("KC-API-PASSPHRASE", passphrase)
            .header("KC-API-KEY-VERSION", "2")
            .header("Content-Type", "application/json");

        let resp: Value = if let Some(body_str) = body {
            req.body(body_str.to_string()).send().await?.json().await?
        } else {
            req.send().await?.json().await?
        };

        let code = resp.get("code").and_then(|v| v.as_str()).unwrap_or("");
        if code != "200000" && !code.is_empty() {
            let msg = resp
                .get("msg")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            return Err(format!("KuCoin error {code}: {msg}").into());
        }
        Ok(resp)
    }

    async fn convert_fee_asset_to_quote(
        &self,
        fee_amount: Decimal,
        fee_asset: &str,
        symbol: &str,
        executed_price: Decimal,
    ) -> BrokerResult<Decimal> {
        if fee_amount <= Decimal::ZERO {
            return Ok(Decimal::ZERO);
        }
        let (base_asset, quote_asset) = split_delimited_symbol(symbol);
        let fee_asset = fee_asset.to_uppercase();
        if Some(fee_asset.clone()) == quote_asset {
            return Ok(fee_amount);
        }
        if Some(fee_asset.clone()) == base_asset {
            return Ok(fee_amount * executed_price.max(Decimal::ZERO));
        }
        Ok(Decimal::ZERO)
    }

}

#[async_trait]
impl Broker for KuCoinBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::KuCoin
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v2/symbols", self.base_url);
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let symbols = resp["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|s| s.get("symbol").and_then(|v| v.as_str()).map(String::from))
            .collect();
        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/api/v1/market/orderbook/level1?symbol={}",
            self.base_url, symbol
        );
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let data = resp.get("data").and_then(|d| {
            // KuCoin returns `data: null` when the symbol is unknown — a
            // bare `is_null` check beats accepting that and producing zeros.
            if d.is_null() { None } else { Some(d) }
        }).ok_or_else(|| {
            let msg = resp
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("missing or null data");
            format!("KuCoin level1: {msg} (symbol={symbol})")
        })?;

        let price = data
            .get("price")
            .and_then(Value::as_str)
            .ok_or("KuCoin level1: missing price")?
            .parse()?;
        let bid_price = data
            .get("bestBid")
            .and_then(Value::as_str)
            .ok_or("KuCoin level1: missing bestBid")?
            .parse()?;
        let ask_price = data
            .get("bestAsk")
            .and_then(Value::as_str)
            .ok_or("KuCoin level1: missing bestAsk")?
            .parse()?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price,
            ask_price,
            volume: data
                .get("size")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let endpoint = "/api/v1/orders";
        let order_type_str = match order.order_type {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
            OrderType::Stop | OrderType::StopLimit => "limit",
        };

        let mut body = json!({
            "clientOid": Uuid::new_v4().to_string(),
            "symbol": order.symbol,
            "type": order_type_str,
            "side": match order.side {
                OrderSide::Buy => "buy",
                OrderSide::Sell => "sell",
            },
            "size": order.quantity.to_string(),
        });

        if matches!(order.order_type, OrderType::Limit | OrderType::StopLimit) {
            let price = order
                .price
                .ok_or("KuCoin limit orders require a price")?;
            body["price"] = json!(price.to_string());
            body["timeInForce"] = json!(match order.time_in_force.unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
            });
        }

        if matches!(order.order_type, OrderType::Stop | OrderType::StopLimit) {
            let stop_price = order
                .stop_price
                .ok_or("KuCoin stop orders require a stop_price")?;
            body["stop"] = json!(match order.side {
                OrderSide::Buy => "entry",
                OrderSide::Sell => "loss",
            });
            body["stopPrice"] = json!(stop_price.to_string());
        }

        let body_str = body.to_string();
        let response = self
            .signed_request("POST", endpoint, Some(&body_str))
            .await?;

        let id = response["data"]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if id.is_empty() {
            return Err("KuCoin place_order ack had empty orderId".into());
        }

        Ok(OrderResponse {
            id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            quoted_price: None,
            execution_fee_cost: None,
            network_cost: None,
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> BrokerResult<()> {
        let endpoint = format!("/api/v1/orders/{order_id}");
        self.signed_request("DELETE", &endpoint, None).await?;
        Ok(())
    }

    async fn get_order(&self, _symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let endpoint = format!("/api/v1/orders/{order_id}");
        let response = self.signed_request("GET", &endpoint, None).await?;
        let data = response.get("data").ok_or("Missing order data")?;

        let symbol = data["symbol"].as_str().unwrap_or_default().to_string();
        let side = match data["side"].as_str().unwrap_or("buy") {
            "sell" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let quantity: Decimal = data["size"].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO);
        let filled_quantity: Decimal = data["dealSize"]
            .as_str()
            .unwrap_or("0")
            .parse()
            .unwrap_or(Decimal::ZERO);
        let price: Decimal = data["price"].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO);

        let cancelled = data["cancelExist"].as_bool().unwrap_or(false);
        let is_active = data["isActive"].as_bool().unwrap_or(false);
        let status = if cancelled {
            OrderStatus::Canceled
        } else if is_active {
            if filled_quantity > Decimal::ZERO {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::New
            }
        } else {
            OrderStatus::Filled
        };

        let created_at = data["createdAt"]
            .as_i64()
            .and_then(|ms| chrono::DateTime::from_timestamp_millis(ms))
            .unwrap_or_else(chrono::Utc::now);

        let fee = data["fee"].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO);
        let fee_currency = data["feeCurrency"].as_str().unwrap_or("");
        let execution_fee_cost = self
            .convert_fee_asset_to_quote(fee, fee_currency, &symbol, price)
            .await
            .ok();

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol,
            side,
            quantity,
            filled_quantity,
            price,
            quoted_price: None,
            execution_fee_cost,
            network_cost: None,
            status,
            created_at,
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let endpoint = "/api/v1/accounts";
        let response = self.signed_request("GET", endpoint, None).await?;

        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            // The /accounts endpoint returns one row per (currency, account-type).
            // We surface the trade-account balance to the bot; main/margin live elsewhere.
            .filter(|entry| entry["type"].as_str() == Some("trade"))
            .map(|entry| AccountBalance {
                asset: entry["currency"].as_str().unwrap_or_default().to_string(),
                free: entry["available"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(Decimal::ZERO),
                locked: entry["holds"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(Decimal::ZERO),
            })
            .collect())
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        // Spot has no positions; KuCoin Futures lives on a different host.
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("KuCoin spot does not support leverage; use KuCoin Futures".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let url = format!(
            "{}/api/v1/market/candles?type={}&symbol={}&limit={}",
            self.base_url,
            mapped,
            symbol,
            limit.unwrap_or(200)
        );
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let data = resp["data"].as_array().ok_or("Missing candle data")?;

        let candles = data
            .iter()
            .filter_map(|entry| entry.as_array())
            .filter_map(|values| {
                let ts = values.get(0)?.as_str()?.parse::<i64>().ok()?;
                let open = values.get(1)?.as_str()?.parse().ok()?;
                let close = values.get(2)?.as_str()?.parse().ok()?;
                let high = values.get(3)?.as_str()?.parse().ok()?;
                let low = values.get(4)?.as_str()?.parse().ok()?;
                let volume = values.get(5)?.as_str()?.parse().ok()?;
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

        Ok(candles)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let (endpoint, token, ping_interval) = self.fetch_ws_token().await?;
        let connect_id = Uuid::new_v4().to_string();
        let ws_url = format!("{endpoint}?token={token}&connectId={connect_id}");

        let topic = format!(
            "/market/candles:{}_{}",
            symbol,
            Self::map_interval(timeframe)
        );
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to KuCoin WebSocket: {}", topic);
                        let (mut write, mut read) = ws_stream.split();

                        let sub_msg = json!({
                            "id": connect_id,
                            "type": "subscribe",
                            "topic": topic,
                            "privateChannel": false,
                            "response": true
                        });

                        if let Err(e) = write.send(Message::Text(sub_msg.to_string().into())).await
                        {
                            println!("⚠️ KuCoin subscribe failed: {}", e);
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_millis(
                            ping_interval.saturating_sub(500),
                        ));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"id": chrono::Utc::now().timestamp_millis().to_string(), "type": "ping"});
                                    if let Err(e) = write.send(Message::Text(ping.to_string().into())).await {
                                        println!("⚠️ KuCoin ping failed: {}", e);
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                match json_msg.get("type").and_then(|v| v.as_str()) {
                                                    Some("message") => {
                                                        if let Some(data) = json_msg.get("data") {
                                                            if let Some(candles) = data.get("candles").and_then(|c| c.as_array()) {
                                                                if candles.len() >= 6 {
                                                                    if let (Some(ts), Some(open), Some(close), Some(high), Some(low), Some(volume)) = (
                                                                        candles.get(0).and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok()),
                                                                        candles.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(2).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(3).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(4).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(5).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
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
                                                                            broker_type: BrokerType::KuCoin,
                                                                        };
                                                                        if signal_sender.send(signal).is_err() {
                                                                            println!("❌ KuCoin signal channel closed");
                                                                            return;
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                    Some("ping") => {
                                                        // Respond to KuCoin server ping promptly to avoid disconnects
                                                        let pong = json!({"id": json_msg.get("id").cloned().unwrap_or(Value::Null), "type": "pong"});
                                                        if let Err(e) = write.send(Message::Text(pong.to_string().into())).await {
                                                            println!("⚠️ KuCoin pong failed: {}", e);
                                                            break;
                                                        }
                                                    }
                                                    _ => {}
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                                println!("⚠️ KuCoin pong failed: {}", e);
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => break,
                                        Some(Err(e)) => {
                                            println!("⚠️ KuCoin WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }
                        println!("🔄 Reconnecting KuCoin WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ KuCoin WebSocket connection failed: {}", e);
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
        let (endpoint, token, ping_interval) = self.fetch_ws_token().await?;
        let connect_id = Uuid::new_v4().to_string();
        let ws_url = format!("{endpoint}?token={token}&connectId={connect_id}");
        let topic = format!("/market/ticker:{symbol}");
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let sub_msg = json!({
                            "id": connect_id,
                            "type": "subscribe",
                            "topic": topic,
                            "privateChannel": false,
                            "response": true
                        });

                        if write
                            .send(Message::Text(sub_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_millis(
                            ping_interval.saturating_sub(500),
                        ));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"id": chrono::Utc::now().timestamp_millis().to_string(), "type": "ping"});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                if json_msg.get("type").and_then(|v| v.as_str()) == Some("message") {
                                                    let Some(data) = json_msg.get("data") else {
                                                        continue;
                                                    };
                                                    let best_bid = data["bestBid"].as_str().and_then(|v| v.parse().ok());
                                                    let best_ask = data["bestAsk"].as_str().and_then(|v| v.parse().ok());
                                                    let best_bid_size = data["bestBidSize"].as_str().and_then(|v| v.parse().ok()).unwrap_or(Decimal::ONE);
                                                    let best_ask_size = data["bestAskSize"].as_str().and_then(|v| v.parse().ok()).unwrap_or(Decimal::ONE);

                                                    if let (Some(bid_price), Some(ask_price)) = (best_bid, best_ask) {
                                                        let signal = QuoteSignal {
                                                            symbol: symbol.clone(),
                                                            bid_price,
                                                            ask_price,
                                                            bid_size: best_bid_size,
                                                            ask_size: best_ask_size,
                                                            timestamp: chrono::Utc::now(),
                                                            broker_type: BrokerType::KuCoin,
                                                        };

                                                        if signal_sender.send(signal).is_err() {
                                                            return;
                                                        }
                                                    }
                                                } else if json_msg.get("type").and_then(|v| v.as_str()) == Some("ping") {
                                                    let pong = json!({"id": json_msg.get("id").cloned().unwrap_or(Value::Null), "type": "pong"});
                                                    if write.send(Message::Text(pong.to_string().into())).await.is_err() {
                                                        break;
                                                    }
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
        println!("Stopping KuCoin WebSocket for bot {}", bot_id);
        Ok(())
    }
}
