use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use crate::brokers::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde_json::Value;
use serde_json::json;
use std::collections::HashMap;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

pub struct KrakenBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl KrakenBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.kraken.com".to_string(),
        }
    }

    fn generate_signature(&self, urlpath: &str, data: &str, nonce: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256, Sha512};

        let postdata = format!("nonce={}&{}", nonce, data);
        let encoded = format!("{}{}", nonce, postdata);
        let hash = Sha256::digest(encoded.as_bytes());

        let hmac_data = [urlpath.as_bytes(), &hash].concat();
        let secret = general_purpose::STANDARD.decode(&self.secret_key).unwrap();

        type HmacSha512 = Hmac<Sha512>;
        let mut mac = HmacSha512::new_from_slice(&secret).unwrap();
        mac.update(&hmac_data);
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }
}

#[async_trait]
impl Broker for KrakenBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Kraken
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/0/public/AssetPairs", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let symbols = response["result"]
            .as_object()
            .unwrap()
            .keys()
            .map(|s| s.clone())
            .collect();

        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/0/public/Ticker?pair={}", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let data = &response["result"][symbol];

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: data["c"][0].as_str().unwrap().parse()?,
            bid_price: data["b"][0].as_str().unwrap().parse()?,
            ask_price: data["a"][0].as_str().unwrap().parse()?,
            volume: data["v"][1].as_str().unwrap().parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        if matches!(order.order_type, OrderType::Stop | OrderType::StopLimit) {
            return Err("Kraken broker does not support generic STOP or STOP_LIMIT orders in this adapter yet".into());
        }

        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/AddOrder";

        let mut params = HashMap::new();
        params.insert("pair", order.symbol.as_str());
        params.insert(
            "type",
            match order.side {
                OrderSide::Buy => "buy",
                OrderSide::Sell => "sell",
            },
        );
        params.insert(
            "ordertype",
            match order.order_type {
                OrderType::Market => "market",
                OrderType::Limit => "limit",
                _ => unreachable!("validated above"),
            },
        );
        let volume_str = order.quantity.to_string();
        params.insert("volume", &volume_str);

        let price_str = order.price.map(|p| p.to_string());
        if let Some(ref price) = price_str {
            params.insert("price", price);
        }

        let data = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.generate_signature(urlpath, &data, &nonce);

        let mut form_params = params.clone();
        form_params.insert("nonce", &nonce);

        let url = format!("{}{}", self.base_url, urlpath);
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&form_params)
            .send()
            .await?;

        let json: Value = response.json().await?;

        let txid = json["result"]["txid"][0].as_str().unwrap();

        Ok(OrderResponse {
            id: txid.to_string(),
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> BrokerResult<()> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/CancelOrder";
        let data = format!("txid={}", order_id);
        let signature = self.generate_signature(urlpath, &data, &nonce);

        let mut params = HashMap::new();
        params.insert("nonce", nonce.as_str());
        params.insert("txid", order_id);

        let url = format!("{}{}", self.base_url, urlpath);
        self.client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?;

        Ok(())
    }

    async fn get_order(&self, _symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/QueryOrders";
        let data = format!("txid={}", order_id);
        let signature = self.generate_signature(urlpath, &data, &nonce);

        let mut params = HashMap::new();
        params.insert("nonce", nonce.as_str());
        params.insert("txid", order_id);

        let url = format!("{}{}", self.base_url, urlpath);
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?;

        let json: Value = response.json().await?;
        let order_data = &json["result"][order_id];

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: order_data["descr"]["pair"].as_str().unwrap().to_string(),
            side: if order_data["descr"]["type"].as_str().unwrap() == "buy" {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            quantity: order_data["vol"].as_str().unwrap().parse()?,
            filled_quantity: order_data["vol_exec"].as_str().unwrap().parse()?,
            price: order_data["price"].as_str().unwrap_or("0").parse()?,
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/Balance";
        let data = "";
        let signature = self.generate_signature(urlpath, data, &nonce);

        let mut params = HashMap::new();
        params.insert("nonce", nonce.as_str());

        let url = format!("{}{}", self.base_url, urlpath);
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?;

        let json: Value = response.json().await?;

        let balances = json["result"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(asset, balance)| AccountBalance {
                asset: asset.clone(),
                free: balance.as_str().unwrap().parse().unwrap_or(Decimal::ZERO),
                locked: Decimal::ZERO, // Kraken doesn't separate locked funds in balance endpoint
            })
            .collect();

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        // Kraken spot doesn't have positions like futures
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("Leverage not supported in Kraken spot trading".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let interval_value = match interval {
            "1m" => "1",
            "5m" => "5",
            "15m" => "15",
            "30m" => "30",
            "1h" => "60",
            "4h" => "240",
            "1d" => "1440",
            _ => "60",
        };

        let url = format!(
            "{}/0/public/OHLC?pair={}&interval={}",
            self.base_url, symbol, interval_value
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;

        let data = response["result"][symbol].as_array().unwrap();
        let klines = data
            .iter()
            .take(limit.unwrap_or(500) as usize)
            .map(|kline| {
                let k = kline.as_array().unwrap();
                Kline {
                    open_time: k[0].as_i64().unwrap() * 1000,
                    open: k[1].as_str().unwrap().parse().unwrap(),
                    high: k[2].as_str().unwrap().parse().unwrap(),
                    low: k[3].as_str().unwrap().parse().unwrap(),
                    close: k[4].as_str().unwrap().parse().unwrap(),
                    volume: k[6].as_str().unwrap().parse().unwrap(),
                    close_time: (k[0].as_i64().unwrap() + 60) * 1000, // Approximate close time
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
        let ws_url = "wss://ws.kraken.com/v2";

        println!(
            "🔗 Starting Kraken WebSocket v2 for {} on {} (bot: {})",
            symbol, timeframe, bot_id
        );

        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to Kraken WebSocket v2");
                        let (mut write, mut read) = ws_stream.split();

                        let subscribe_msg = json!({
                            "method": "subscribe",
                            "params": {
                                "channel": "ohlc",
                                "symbol": [symbol.clone()],
                                "interval": 1
                            }
                        });

                        if let Err(e) = write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                        {
                            println!("⚠️ Failed to subscribe: {}", e);
                            continue;
                        }

                        let mut ping_interval =
                            tokio::time::interval(tokio::time::Duration::from_secs(50));

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                if let Ok(kline) = parse_kraken_ohlc(&json) {
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    broker_type: BrokerType::Kraken,
                                                };

                                                if signal_sender.send(signal).is_err() {
                                                    println!("❌ Signal sender closed for bot {}", bot_id);
                                                    return;
                                                }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Pong(_))) => {
                                            println!("📡 Kraken pong received");
                                        }
                                        Some(Ok(Message::Close(_))) => {
                                            println!("🔌 Kraken WebSocket closed by server");
                                            break;
                                        }
                                        Some(Err(e)) => {
                                            println!("⚠️ Kraken WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }

                                _ = ping_interval.tick() => {
                                    if let Err(e) = send_ping(&mut write).await {
                                        println!("⚠️ Failed to send ping: {}", e);
                                        break;
                                    }
                                }
                            }
                        }

                        println!("🔄 Reconnecting Kraken WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Kraken WebSocket: {}", e);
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
        let ws_url = "wss://ws.kraken.com/v2";
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let subscribe_msg = json!({
                            "method": "subscribe",
                            "params": {
                                "channel": "ticker",
                                "symbol": [symbol.clone()]
                            }
                        });

                        if write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        while let Some(message) = read.next().await {
                            match message {
                                Ok(Message::Text(text)) => {
                                    if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                        let Some(data) =
                                            json_msg.get("data").and_then(|value| value.as_array())
                                        else {
                                            continue;
                                        };
                                        let Some(entry) = data.first() else {
                                            continue;
                                        };

                                        let bid_price = entry
                                            .get("bid")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64);
                                        let ask_price = entry
                                            .get("ask")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64);
                                        let bid_size = entry
                                            .get("bid_qty")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64)
                                            .unwrap_or(Decimal::ONE);
                                        let ask_size = entry
                                            .get("ask_qty")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64)
                                            .unwrap_or(Decimal::ONE);

                                        if let (Some(bid_price), Some(ask_price)) =
                                            (bid_price, ask_price)
                                        {
                                            let signal = QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size,
                                                ask_size,
                                                timestamp: chrono::Utc::now(),
                                                broker_type: BrokerType::Kraken,
                                            };

                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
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
        println!("Stopping Kraken WebSocket for bot {}", bot_id);
        Ok(())
    }
}
