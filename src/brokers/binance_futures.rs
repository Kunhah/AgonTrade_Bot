use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use crate::brokers::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

pub struct BinanceFuturesBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl BinanceFuturesBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://fapi.binance.com".to_string(),
        }
    }

    pub fn new_testnet(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://testnet.binancefuture.com".to_string(),
        }
    }

    fn generate_signature(&self, query_string: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(query_string.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn signed_request(
        &self,
        endpoint: &str,
        params: &mut HashMap<String, String>,
    ) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis();
        params.insert("timestamp".to_string(), timestamp.to_string());

        let query_string = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.generate_signature(&query_string);
        params.insert("signature".to_string(), signature);

        let url = format!("{}/fapi/v1/{}", self.base_url, endpoint);
        let response = self
            .client
            .post(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .form(params)
            .send()
            .await?;

        let json: Value = response.json().await?;
        Ok(json)
    }
}

#[async_trait]
impl Broker for BinanceFuturesBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::BinanceFutures
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/fapi/v1/exchangeInfo", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let symbols = response["symbols"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|symbol| symbol["symbol"].as_str())
            .map(|s| s.to_string())
            .collect();

        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/fapi/v1/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: response["price"].as_str().unwrap().parse()?,
            bid_price: response["bidPrice"].as_str().unwrap().parse()?,
            ask_price: response["askPrice"].as_str().unwrap().parse()?,
            volume: Decimal::ZERO,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), order.symbol.clone());
        params.insert(
            "side".to_string(),
            match order.side {
                OrderSide::Buy => "BUY".to_string(),
                OrderSide::Sell => "SELL".to_string(),
            },
        );
        params.insert(
            "type".to_string(),
            match order.order_type {
                OrderType::Market => "MARKET".to_string(),
                OrderType::Limit => "LIMIT".to_string(),
                OrderType::Stop => "STOP_MARKET".to_string(),
                OrderType::StopLimit => "STOP".to_string(),
            },
        );
        params.insert("quantity".to_string(), order.quantity.to_string());

        if let Some(price) = order.price {
            params.insert("price".to_string(), price.to_string());
        }

        if let Some(stop_price) = order.stop_price {
            params.insert("stopPrice".to_string(), stop_price.to_string());
        }

        let response = self.signed_request("order", &mut params).await?;

        Ok(OrderResponse {
            id: response["orderId"].to_string(),
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: response["executedQty"].as_str().unwrap_or("0").parse()?,
            price: response["avgPrice"].as_str().unwrap_or("0").parse()?,
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());

        self.signed_request("order", &mut params).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());

        let response = self.signed_request("order", &mut params).await?;

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side: if response["side"].as_str().unwrap() == "BUY" {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            quantity: response["origQty"].as_str().unwrap().parse()?,
            filled_quantity: response["executedQty"].as_str().unwrap().parse()?,
            price: response["avgPrice"].as_str().unwrap_or("0").parse()?,
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let mut params = HashMap::new();
        let response = self.signed_request("balance", &mut params).await?;

        let balances = response
            .as_array()
            .unwrap()
            .iter()
            .map(|balance| AccountBalance {
                asset: balance["asset"].as_str().unwrap().to_string(),
                free: balance["availableBalance"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap_or(Decimal::ZERO),
                locked: balance["balance"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap_or(Decimal::ZERO)
                    - balance["availableBalance"]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap_or(Decimal::ZERO),
            })
            .collect();

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        let mut params = HashMap::new();
        let response = self.signed_request("positionRisk", &mut params).await?;

        let positions = response
            .as_array()
            .unwrap()
            .iter()
            .filter(|pos| {
                pos["positionAmt"]
                    .as_str()
                    .unwrap()
                    .parse::<f64>()
                    .unwrap_or(0.0)
                    != 0.0
            })
            .map(|pos| {
                let position_amt: Decimal = pos["positionAmt"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap_or(Decimal::ZERO);
                Position {
                    symbol: pos["symbol"].as_str().unwrap().to_string(),
                    side: if position_amt > Decimal::ZERO {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    size: position_amt.abs(),
                    entry_price: pos["entryPrice"]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap_or(Decimal::ZERO),
                    mark_price: pos["markPrice"]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap_or(Decimal::ZERO),
                    unrealized_pnl: pos["unRealizedProfit"]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap_or(Decimal::ZERO),
                    leverage: Some(pos["leverage"].as_str().unwrap().parse().unwrap_or(1)),
                }
            })
            .collect();

        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("leverage".to_string(), leverage.to_string());

        self.signed_request("leverage", &mut params).await?;
        Ok(())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let limit = limit.unwrap_or(500);
        let url = format!(
            "{}/fapi/v1/klines?symbol={}&interval={}&limit={}",
            self.base_url, symbol, interval, limit
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;

        let klines = response
            .as_array()
            .unwrap()
            .iter()
            .map(|kline| {
                let k = kline.as_array().unwrap();
                Kline {
                    open_time: k[0].as_i64().unwrap(),
                    open: k[1].as_str().unwrap().parse().unwrap(),
                    high: k[2].as_str().unwrap().parse().unwrap(),
                    low: k[3].as_str().unwrap().parse().unwrap(),
                    close: k[4].as_str().unwrap().parse().unwrap(),
                    volume: k[5].as_str().unwrap().parse().unwrap(),
                    close_time: k[6].as_i64().unwrap(),
                }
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
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let stream_name = format!("{}@kline_{}", symbol.to_lowercase(), timeframe);
        let ws_url = format!("wss://fstream.binance.com/ws/{}", stream_name);

        println!(
            "🔗 Starting Binance Futures WebSocket for {} on {} (bot: {})",
            symbol, timeframe, bot_id
        );

        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry_binance(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to Binance Futures WebSocket: {}", stream_name);
                        let (mut write, mut read) = ws_stream.split();

                        let mut last_ping = tokio::time::Instant::now();
                        let mut last_send_at =
                            tokio::time::Instant::now() - tokio::time::Duration::from_secs(1);
                        let ping_interval = tokio::time::Duration::from_secs(20);

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                if let Ok(kline) = parse_binance_kline(&json) {
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    broker_type: BrokerType::BinanceFutures,
                                                };

                                                if signal_sender.send(signal).is_err() {
                                                    println!("❌ Signal sender closed for bot {}", bot_id);
                                                    return;
                                                }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            binance_wait_for_send_slot(&mut last_send_at).await;
                                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                                println!("⚠️ Failed to send pong: {}", e);
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => {
                                            println!("🔌 WebSocket closed by server");
                                            break;
                                        }
                                        Some(Err(e)) => {
                                            println!("⚠️ WebSocket error: {}", e);
                                            break;
                                        }
                                        None => {
                                            println!("⚠️ WebSocket stream ended");
                                            break;
                                        }
                                        _ => {}
                                    }
                                }

                                _ = tokio::time::sleep_until(last_ping + ping_interval) => {
                                    binance_wait_for_send_slot(&mut last_send_at).await;
                                    if let Err(e) = send_ping(&mut write).await {
                                        println!("⚠️ Failed to send ping: {}", e);
                                        break;
                                    }
                                    last_ping = tokio::time::Instant::now();
                                }
                            }
                        }

                        println!("🔄 Reconnecting Binance Futures WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Binance Futures WebSocket: {}", e);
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
        let stream_name = format!("{}@bookTicker", symbol.to_lowercase());
        let ws_url = format!("wss://fstream.binance.com/ws/{}", stream_name);
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry_binance(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let mut last_ping = tokio::time::Instant::now();
                        let mut last_send_at =
                            tokio::time::Instant::now() - tokio::time::Duration::from_secs(1);
                        let ping_interval = tokio::time::Duration::from_secs(20);

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<Value>(&text) {
                                                let bid_price = json["b"].as_str().and_then(|value| value.parse().ok());
                                                let ask_price = json["a"].as_str().and_then(|value| value.parse().ok());
                                                let bid_size = json["B"].as_str().and_then(|value| value.parse().ok());
                                                let ask_size = json["A"].as_str().and_then(|value| value.parse().ok());

                                                if let (Some(bid_price), Some(ask_price), Some(bid_size), Some(ask_size)) =
                                                    (bid_price, ask_price, bid_size, ask_size)
                                                {
                                                    let signal = QuoteSignal {
                                                        symbol: symbol.clone(),
                                                        bid_price,
                                                        ask_price,
                                                        bid_size,
                                                        ask_size,
                                                        timestamp: chrono::Utc::now(),
                                                        broker_type: BrokerType::BinanceFutures,
                                                    };

                                                    if signal_sender.send(signal).is_err() {
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            binance_wait_for_send_slot(&mut last_send_at).await;
                                            if write.send(Message::Pong(payload)).await.is_err() {
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
                                    }
                                }
                                _ = tokio::time::sleep_until(last_ping + ping_interval) => {
                                    binance_wait_for_send_slot(&mut last_send_at).await;
                                    if send_ping(&mut write).await.is_err() {
                                        break;
                                    }
                                    last_ping = tokio::time::Instant::now();
                                }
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
        println!("Stopping Binance Futures WebSocket for bot {}", bot_id);
        Ok(())
    }
}
