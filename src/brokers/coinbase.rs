use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use crate::brokers::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use serde_json::json;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// Map a Coinbase Exchange order payload to the trait's `OrderStatus`.
/// Coinbase reports lifecycle via `status` ("received"/"pending"/"open"/
/// "active"/"done"/"rejected") plus `done_reason` ("filled"/"canceled") once
/// terminal. Hardcoding `New` here (the old behaviour) broke the settle loop:
/// it only stops polling on a definitive status, and cancels + records FAILED
/// when it never sees one — even for orders that really filled.
fn coinbase_order_status(json: &Value, filled: Decimal, orig: Decimal) -> OrderStatus {
    let fully_filled = orig > Decimal::ZERO && filled >= orig;
    match json.get("status").and_then(Value::as_str) {
        Some("done") => match json.get("done_reason").and_then(Value::as_str) {
            Some("filled") => OrderStatus::Filled,
            Some("canceled") | Some("cancelled") => OrderStatus::Canceled,
            // done with an unknown reason: trust the fill arithmetic.
            _ if fully_filled => OrderStatus::Filled,
            _ if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
            _ => OrderStatus::Canceled,
        },
        Some("rejected") => OrderStatus::Rejected,
        Some("open") | Some("active") if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        Some("open") | Some("active") | Some("received") | Some("pending") => OrderStatus::New,
        // Unknown/missing status: infer from quantities, else keep polling.
        _ if fully_filled => OrderStatus::Filled,
        _ if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        _ => OrderStatus::New,
    }
}

fn parse_str_field(value: &Value, key: &str) -> Option<Decimal> {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|s| s.parse().ok())
}

/// Average fill price for a Coinbase Exchange order. Market orders carry no
/// `price` field, so the venue reports the quote spent as `executed_value`;
/// the average price is `executed_value / filled_size`. Falling back to a
/// missing `price` (which parses to 0) made `record_bot_trade` silently drop
/// the fill — no history row, blind cost basis, and a blocked closing order.
/// Prefer the explicit `price` when present (limit orders), else derive it.
fn coinbase_average_fill_price(json: &Value, filled_quantity: Decimal) -> Decimal {
    if let Some(price) = parse_str_field(json, "price") {
        if price > Decimal::ZERO {
            return price;
        }
    }
    if filled_quantity > Decimal::ZERO {
        if let Some(executed_value) = parse_str_field(json, "executed_value") {
            if executed_value > Decimal::ZERO {
                return executed_value / filled_quantity;
            }
        }
    }
    Decimal::ZERO
}

pub struct CoinbaseBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
}

impl CoinbaseBroker {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://api.exchange.coinbase.com".to_string(),
        }
    }

    pub fn new_sandbox(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://api-public.sandbox.exchange.coinbase.com".to_string(),
        }
    }

    fn generate_signature(
        &self,
        timestamp: &str,
        method: &str,
        request_path: &str,
        body: &str,
    ) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        let message = format!("{}{}{}{}", timestamp, method, request_path, body);
        let secret = general_purpose::STANDARD.decode(&self.secret_key).unwrap();

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(&secret).unwrap();
        mac.update(message.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }
}

#[async_trait]
impl Broker for CoinbaseBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Coinbase
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/products", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let symbols = response
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|product| product["id"].as_str())
            .map(|s| s.to_string())
            .collect();

        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/products/{}/ticker", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let price = parse_str_field(&response, "price")
            .ok_or("Coinbase ticker: missing price")?;
        let bid_price = parse_str_field(&response, "bid")
            .ok_or("Coinbase ticker: missing bid")?;
        let ask_price = parse_str_field(&response, "ask")
            .ok_or("Coinbase ticker: missing ask")?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price,
            ask_price,
            volume: parse_str_field(&response, "volume").unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        if matches!(order.order_type, OrderType::Stop | OrderType::StopLimit) {
            return Err("Coinbase broker does not support generic STOP or STOP_LIMIT orders in this adapter yet".into());
        }

        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = "/orders";

        let mut order_data = serde_json::json!({
            "product_id": order.symbol,
            "side": match order.side {
                OrderSide::Buy => "buy",
                OrderSide::Sell => "sell",
            },
            "type": match order.order_type {
                OrderType::Market => "market",
                OrderType::Limit => "limit",
                _ => unreachable!("validated above"),
            },
            "size": order.quantity.to_string(),
            "price": order.price.map(|p| p.to_string()),
        });

        // Coinbase Exchange uses GTC/IOC/FOK on limit orders. Market orders
        // don't accept a TIF field (they're effectively IOC at the venue).
        if matches!(order.order_type, OrderType::Limit) {
            let tif = match order.time_in_force.unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
            };
            order_data["time_in_force"] = Value::String(tif.to_string());
        }

        let body = order_data.to_string();
        let signature = self.generate_signature(&timestamp, "POST", request_path, &body);

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .post(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await?;

        let json: Value = response.json().await?;

        // Coinbase Exchange surfaces venue rejections as HTTP 200 bodies of
        // shape `{"message":"Invalid order"}`. Inspect this BEFORE extracting
        // `id` so a rejection doesn't slip through as a phantom success.
        if let Some(msg) = json.get("message").and_then(Value::as_str) {
            if !msg.is_empty() {
                return Err(format!("Coinbase place_order rejected: {msg}").into());
            }
        }

        let id = json
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "Coinbase place_order ack had empty id".to_string())?
            .to_string();

        let filled_quantity = parse_str_field(&json, "filled_size").unwrap_or(Decimal::ZERO);
        Ok(OrderResponse {
            id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity,
            price: coinbase_average_fill_price(&json, filled_quantity),
            quoted_price: None,
            execution_fee_cost: None,
            network_cost: None,
            status: coinbase_order_status(&json, filled_quantity, order.quantity),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> BrokerResult<()> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = format!("/orders/{}", order_id);
        let signature = self.generate_signature(&timestamp, "DELETE", &request_path, "");

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .delete(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .send()
            .await?;

        // Coinbase returns the cancelled order id as a bare JSON string on
        // success, or `{"message":"..."}` on failure. Surface that message
        // instead of swallowing it.
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if let Some(msg) = body.get("message").and_then(Value::as_str) {
            if !msg.is_empty() {
                return Err(format!("Coinbase cancel_order rejected: {msg}").into());
            }
        }
        Ok(())
    }

    async fn get_order(&self, _symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = format!("/orders/{}", order_id);
        let signature = self.generate_signature(&timestamp, "GET", &request_path, "");

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .get(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .send()
            .await?;

        let json: Value = response.json().await?;

        // Coinbase surfaces `{"message":"NotFound"}` etc as HTTP 200 — must
        // be checked before defaulting fields to zero, otherwise the bot
        // sees a phantom "active" order.
        if let Some(msg) = json.get("message").and_then(Value::as_str) {
            if !msg.is_empty() {
                return Err(format!("Coinbase get_order rejected: {msg}").into());
            }
        }

        let symbol = json
            .get("product_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let side = match json.get("side").and_then(Value::as_str).unwrap_or("buy") {
            "sell" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };

        let quantity = parse_str_field(&json, "size").unwrap_or(Decimal::ZERO);
        let filled_quantity = parse_str_field(&json, "filled_size").unwrap_or(Decimal::ZERO);
        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol,
            side,
            quantity,
            filled_quantity,
            price: coinbase_average_fill_price(&json, filled_quantity),
            quoted_price: None,
            execution_fee_cost: Some(parse_str_field(&json, "fill_fees").unwrap_or(Decimal::ZERO)),
            network_cost: None,
            status: coinbase_order_status(&json, filled_quantity, quantity),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = "/accounts";
        let signature = self.generate_signature(&timestamp, "GET", request_path, "");

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .get(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .send()
            .await?;

        let json: Value = response.json().await?;

        let balances = json
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|account| {
                        let asset =
                            account.get("currency").and_then(Value::as_str)?.to_string();
                        Some(AccountBalance {
                            asset,
                            free: parse_str_field(account, "available").unwrap_or(Decimal::ZERO),
                            locked: parse_str_field(account, "hold").unwrap_or(Decimal::ZERO),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        // Coinbase Pro doesn't have traditional positions like futures
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("Leverage not supported by Coinbase".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let granularity = match interval {
            "1m" => 60,
            "5m" => 300,
            "15m" => 900,
            "1h" => 3600,
            "6h" => 21600,
            "1d" => 86400,
            _ => 3600,
        };

        let url = format!(
            "{}/products/{}/candles?granularity={}",
            self.base_url, symbol, granularity
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;

        // Coinbase candles are returned as arrays of NUMBERS:
        // [time, low, high, open, close, volume]. Don't try to coerce to str.
        let parse_dec = |v: &Value| -> Option<Decimal> {
            v.as_f64()
                .and_then(Decimal::from_f64_retain)
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        };

        let klines = response
            .as_array()
            .map(|arr| {
                arr.iter()
                    .take(limit.unwrap_or(500) as usize)
                    .filter_map(|candle| {
                        let c = candle.as_array()?;
                        if c.len() < 6 {
                            return None;
                        }
                        let open_time = c[0].as_i64()?;
                        Some(Kline {
                            open_time: open_time * 1000,
                            low: parse_dec(&c[1])?,
                            high: parse_dec(&c[2])?,
                            open: parse_dec(&c[3])?,
                            close: parse_dec(&c[4])?,
                            volume: parse_dec(&c[5])?,
                            close_time: (open_time + granularity) * 1000,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let ws_url = "wss://ws-feed.exchange.coinbase.com";

        println!(
            "🔗 Starting Coinbase WebSocket for {} on {} (bot: {})",
            symbol, timeframe, bot_id
        );

        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to Coinbase WebSocket");
                        let (mut write, mut read) = ws_stream.split();

                        let subscribe_msg = json!({
                            "type": "subscribe",
                            "product_ids": [symbol.clone()],
                            "channels": [{
                                "name": "candles",
                                "product_ids": [symbol.clone()]
                            }]
                        });

                        if let Err(e) = write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                        {
                            println!("⚠️ Failed to subscribe: {}", e);
                            continue;
                        }

                        let mut heartbeat_interval =
                            tokio::time::interval(tokio::time::Duration::from_secs(30));

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                if let Ok(kline) = parse_coinbase_candle(&json) {
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    broker_type: BrokerType::Coinbase,
                                                };

                                                if signal_sender.send(signal).is_err() {
                                                    println!("❌ Signal sender closed for bot {}", bot_id);
                                                    return;
                                                }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => {
                                            println!("🔌 Coinbase WebSocket closed by server");
                                            break;
                                        }
                                        Some(Err(e)) => {
                                            println!("⚠️ Coinbase WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }

                                _ = heartbeat_interval.tick() => {
                                    let heartbeat = json!({"type": "heartbeat"});
                                    if let Err(e) = write.send(Message::Text(heartbeat.to_string().into())).await {
                                        println!("⚠️ Failed to send heartbeat: {}", e);
                                        break;
                                    }
                                }
                            }
                        }

                        println!("🔄 Reconnecting Coinbase WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Coinbase WebSocket: {}", e);
                        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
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
        let ws_url = "wss://ws-feed.exchange.coinbase.com";
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();

                        let subscribe_msg = json!({
                            "type": "subscribe",
                            "product_ids": [symbol.clone()],
                            "channels": ["ticker"]
                        });

                        if write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        loop {
                            match read.next().await {
                                Some(Ok(Message::Text(text))) => {
                                    if let Ok(json) = serde_json::from_str::<Value>(&text) {
                                        if json["type"].as_str() != Some("ticker") {
                                            continue;
                                        }

                                        let bid_price = json["best_bid"]
                                            .as_str()
                                            .and_then(|value| value.parse().ok());
                                        let ask_price = json["best_ask"]
                                            .as_str()
                                            .and_then(|value| value.parse().ok());
                                        let last_size = json["last_size"]
                                            .as_str()
                                            .and_then(|value| value.parse().ok());

                                        if let (Some(bid_price), Some(ask_price), Some(size)) =
                                            (bid_price, ask_price, last_size)
                                        {
                                            let signal = QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size: size,
                                                ask_size: size,
                                                timestamp: chrono::Utc::now(),
                                                broker_type: BrokerType::Coinbase,
                                            };

                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                _ => {}
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(tokio::time::Duration::from_secs(2)).await,
                }
            }
        });

        Ok(())
    }

    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        println!("Stopping Coinbase WebSocket for bot {}", bot_id);
        Ok(())
    }
}
