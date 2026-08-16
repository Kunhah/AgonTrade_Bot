use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::symbols::kraken_rest_symbol;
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
use std::str::FromStr;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

pub struct KrakenBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

/// Surface Kraken's `error` array as an Err instead of falling through to a
/// missing-key panic on the result side.
fn check_kraken_error(value: &Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(errs) = value.get("error").and_then(Value::as_array) {
        if !errs.is_empty() {
            return Err(format!("Kraken error: {errs:?}").into());
        }
    }
    Ok(())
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

        check_kraken_error(&response)?;

        let symbols = response
            .get("result")
            .and_then(Value::as_object)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();

        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let rest_symbol = kraken_rest_symbol(symbol);
        let url = format!("{}/0/public/Ticker?pair={}", self.base_url, rest_symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        check_kraken_error(&response)?;

        // Kraken rekeys results by altname (e.g. XBTUSDT -> XXBTZUSDT). Look up
        // by the requested key first; fall back to the first object value if
        // missing. Only one pair was queried, so taking the first value is safe.
        let result = response
            .get("result")
            .ok_or("Kraken Ticker: missing `result`")?;
        let data = result
            .get(&rest_symbol)
            .or_else(|| result.get(symbol))
            .or_else(|| {
                result
                    .as_object()
                    .and_then(|m| m.values().next())
            })
            .ok_or_else(|| format!("Kraken Ticker: no data for {symbol}"))?;

        let parse = |path: &[&str]| -> Result<Decimal, Box<dyn std::error::Error + Send + Sync>> {
            let mut node = data;
            for segment in path {
                node = node
                    .get(*segment)
                    .or_else(|| segment.parse::<usize>().ok().and_then(|i| node.get(i)))
                    .ok_or_else(|| format!("Kraken Ticker: missing field {segment}"))?;
            }
            let s = node
                .as_str()
                .ok_or_else(|| format!("Kraken Ticker: field {path:?} not a string"))?;
            Ok(Decimal::from_str(s)?)
        };

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: parse(&["c", "0"])?,
            bid_price: parse(&["b", "0"])?,
            ask_price: parse(&["a", "0"])?,
            volume: parse(&["v", "1"])?,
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

        let pair = kraken_rest_symbol(&order.symbol);
        let mut params = HashMap::new();
        params.insert("pair", pair.as_str());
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

        // Kraken AddOrder honours `timeinforce` on limit orders. The venue
        // supports GTC and IOC only; FOK isn't available, so we refuse it
        // rather than silently downgrade.
        if matches!(order.order_type, OrderType::Limit) {
            let tif_str = match order.time_in_force.unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => {
                    return Err(
                        "Kraken does not support FOK time-in-force; use IOC or GTC".into(),
                    );
                }
            };
            params.insert("timeinforce", tif_str);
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

        check_kraken_error(&json)?;

        let txid = json
            .get("result")
            .and_then(|v| v.get("txid"))
            .and_then(|v| v.get(0))
            .and_then(Value::as_str)
            .ok_or("Kraken AddOrder: missing result.txid[0]")?;

        Ok(OrderResponse {
            id: txid.to_string(),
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
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?;

        let json: Value = response.json().await?;
        check_kraken_error(&json)?;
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
        check_kraken_error(&json)?;

        // Kraken QueryOrders returns `result.<txid>` keyed by the txid we
        // requested. If the order isn't known (expired/cancelled/typo), the
        // map is empty — fall back to the first entry instead of panicking.
        let result = json
            .get("result")
            .ok_or("Kraken QueryOrders: missing `result`")?;
        let order_data = result
            .get(order_id)
            .or_else(|| result.as_object().and_then(|m| m.values().next()))
            .ok_or_else(|| format!("Kraken QueryOrders: no entry for {order_id}"))?;

        let descr = order_data
            .get("descr")
            .ok_or("Kraken QueryOrders: missing descr")?;
        let pair = descr
            .get("pair")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let side = match descr.get("type").and_then(Value::as_str).unwrap_or("buy") {
            "sell" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let parse_dec = |key: &str| -> Decimal {
            order_data
                .get(key)
                .and_then(Value::as_str)
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO)
        };

        // Kraken QueryOrders reports lifecycle via `status`: pending/open/
        // closed/canceled/expired. `closed` means fully executed. Mapping it
        // (instead of the old hardcoded `New`) is what lets the settle loop
        // recognise a real fill rather than cancelling it after the poll
        // budget and recording the trade as FAILED.
        let quantity = parse_dec("vol");
        let filled_quantity = parse_dec("vol_exec");
        let status = match order_data.get("status").and_then(Value::as_str) {
            Some("closed") => OrderStatus::Filled,
            Some("canceled") | Some("cancelled") => OrderStatus::Canceled,
            Some("expired") => OrderStatus::Expired,
            Some("pending") | Some("open") if filled_quantity > Decimal::ZERO => {
                OrderStatus::PartiallyFilled
            }
            Some("pending") | Some("open") => OrderStatus::New,
            _ if quantity > Decimal::ZERO && filled_quantity >= quantity => OrderStatus::Filled,
            _ if filled_quantity > Decimal::ZERO => OrderStatus::PartiallyFilled,
            _ => OrderStatus::New,
        };

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: pair,
            side,
            quantity,
            filled_quantity,
            price: parse_dec("price"),
            quoted_price: None,
            execution_fee_cost: Some(parse_dec("fee")),
            network_cost: None,
            status,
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
        check_kraken_error(&json)?;

        let balances = json
            .get("result")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .map(|(asset, balance)| AccountBalance {
                        asset: asset.clone(),
                        free: balance
                            .as_str()
                            .and_then(|s| Decimal::from_str(s).ok())
                            .unwrap_or(Decimal::ZERO),
                        locked: Decimal::ZERO,
                    })
                    .collect()
            })
            .unwrap_or_default();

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

        let rest_symbol = kraken_rest_symbol(symbol);
        let url = format!(
            "{}/0/public/OHLC?pair={}&interval={}",
            self.base_url, rest_symbol, interval_value
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;

        // Kraken returns OHLC keyed under its canonical symbol, not what you
        // asked for: e.g. requesting `XBTUSD` returns data under `XXBTZUSD`.
        // Look up the requested symbol first; if missing, take the first
        // array-valued key under `result` (skipping `last`, which is a scalar
        // cursor). If the response carries an `error` array, surface that
        // instead of panicking.
        if let Some(errs) = response.get("error").and_then(|v| v.as_array()) {
            if !errs.is_empty() {
                return Err(format!("Kraken OHLC error for {symbol}: {errs:?}").into());
            }
        }
        let result = response.get("result").ok_or_else(|| {
            format!("Kraken OHLC response missing `result` for {symbol}")
        })?;
        let data = result
            .get(&rest_symbol)
            .and_then(|v| v.as_array())
            .or_else(|| result.get(symbol).and_then(|v| v.as_array()))
            .or_else(|| {
                result
                    .as_object()
                    .and_then(|m| {
                        m.iter()
                            .find(|(k, v)| k.as_str() != "last" && v.is_array())
                            .and_then(|(_, v)| v.as_array())
                    })
            })
            .ok_or_else(|| format!("Kraken OHLC: no array data for {symbol}"))?;

        let mut klines = Vec::with_capacity(data.len().min(limit.unwrap_or(500) as usize));
        for entry in data.iter().take(limit.unwrap_or(500) as usize) {
            let k = match entry.as_array() {
                Some(arr) if arr.len() >= 7 => arr,
                _ => continue,
            };
            let open_time = k[0].as_i64().unwrap_or(0);
            let parse_field = |idx: usize| -> Option<Decimal> {
                k.get(idx)
                    .and_then(|v| v.as_str())
                    .and_then(|s| Decimal::from_str(s).ok())
            };
            let (Some(open), Some(high), Some(low), Some(close), Some(volume)) = (
                parse_field(1),
                parse_field(2),
                parse_field(3),
                parse_field(4),
                parse_field(6),
            ) else {
                continue;
            };
            klines.push(Kline {
                open_time: open_time * 1000,
                open,
                high,
                low,
                close,
                volume,
                close_time: (open_time + 60) * 1000,
            });
        }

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
                match connect_with_retry_kraken(ws_url).await {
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
                match connect_with_retry_kraken(ws_url).await {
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
