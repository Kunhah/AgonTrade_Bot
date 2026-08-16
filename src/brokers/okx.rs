use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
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

pub struct OkxBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
    /// OKX demo trading: REST stays on www.okx.com but every signed request
    /// must carry `x-simulated-trading: 1`, and WebSockets use wspap.okx.com.
    simulated: bool,
}

impl OkxBroker {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://www.okx.com".to_string(),
            simulated: false,
        }
    }

    pub fn new_demo(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://www.okx.com".to_string(),
            simulated: true,
        }
    }

    fn ws_host(&self) -> &'static str {
        if self.simulated {
            "wss://wspap.okx.com:8443"
        } else {
            "wss://ws.okx.com:8443"
        }
    }

    /// OKX uses suffixes (`m`, `H`, `D`) and uppercase letters that don't
    /// match what Binance/MEXC use; centralise the mapping so callers only
    /// see the canonical timeframe.
    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1m",
            "3m" => "3m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1H",
            "2h" => "2H",
            "4h" => "4H",
            "6h" => "6H",
            "12h" => "12H",
            "1d" => "1D",
            "1w" => "1W",
            _ => "1m",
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
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    fn sign(&self, timestamp: &str, method: &str, request_path: &str, body: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let payload = format!("{timestamp}{method}{request_path}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    async fn signed_get(&self, request_path: &str) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let signature = self.sign(&timestamp, "GET", request_path, "");
        let mut request = self
            .client
            .get(format!("{}{}", self.base_url, request_path))
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase);
        if self.simulated {
            request = request.header("x-simulated-trading", "1");
        }
        let response: Value = request.send().await?.json().await?;
        okx_check_code(&response)?;
        Ok(response)
    }

    async fn signed_post(&self, request_path: &str, body: &Value) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let body_str = body.to_string();
        let signature = self.sign(&timestamp, "POST", request_path, &body_str);
        let mut request = self
            .client
            .post(format!("{}{}", self.base_url, request_path))
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body_str);
        if self.simulated {
            request = request.header("x-simulated-trading", "1");
        }
        let response: Value = request.send().await?.json().await?;
        okx_check_code(&response)?;
        Ok(response)
    }

    async fn convert_fee_asset_to_quote(
        &self,
        fee_amount: Decimal,
        fee_asset: &str,
        symbol: &str,
        executed_price: Decimal,
    ) -> BrokerResult<Decimal> {
        let fee_amount = fee_amount.abs();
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

        let Some(quote_asset) = quote_asset else {
            return Ok(fee_amount);
        };
        let direct_symbol = format!("{fee_asset}-{quote_asset}");
        if let Ok(market) = self.get_market_data(&direct_symbol).await {
            return Ok(fee_amount * market.price.max(Decimal::ZERO));
        }
        let inverse_symbol = format!("{quote_asset}-{fee_asset}");
        if let Ok(market) = self.get_market_data(&inverse_symbol).await {
            if market.price > Decimal::ZERO {
                return Ok(fee_amount / market.price);
            }
        }
        Ok(fee_amount)
    }
}

fn okx_check_code(response: &Value) -> BrokerResult<()> {
    // OKX has two layers: top-level `code` (transport) and per-item `data[i].sCode`
    // (venue). A bad order can come back as code="0" + sCode="51008"; only the
    // inner code carries the rejection. Treat either non-zero as an error.
    let top_code = response["code"].as_str();
    if let Some(code) = top_code {
        if code != "0" {
            let msg = response["msg"].as_str().unwrap_or("");
            let inner = response["data"][0]["sMsg"].as_str().unwrap_or("");
            return Err(format!("OKX error {code}: {msg} {inner}").trim().into());
        }
    } else {
        return Err("OKX response missing code".into());
    }
    if let Some(scode) = response["data"][0]["sCode"].as_str() {
        if !scode.is_empty() && scode != "0" {
            let smsg = response["data"][0]["sMsg"].as_str().unwrap_or("");
            return Err(format!("OKX item rejected (sCode={scode}): {smsg}")
                .trim()
                .into());
        }
    }
    Ok(())
}

fn okx_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn split_delimited_symbol(symbol: &str) -> (Option<String>, Option<String>) {
    let upper = symbol.trim().to_uppercase();
    for delimiter in ['-', '_', '/'] {
        if let Some((base, quote)) = upper.split_once(delimiter) {
            return (Some(base.to_string()), Some(quote.to_string()));
        }
    }
    (None, None)
}

fn okx_order_status(text: &str) -> OrderStatus {
    match text {
        "live" | "effective" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        _ => OrderStatus::Rejected,
    }
}

#[async_trait]
impl Broker for OkxBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::OKX
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v5/public/instruments?instType=SPOT", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["instId"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/api/v5/market/ticker?instId={}", self.base_url, symbol);
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = response
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .ok_or_else(|| {
                let msg = response
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or("missing data[0]");
                format!("OKX ticker: {msg} (instId={symbol})")
            })?;
        let price = ticker
            .get("last")
            .and_then(Value::as_str)
            .ok_or("OKX ticker: missing last")?
            .parse()?;
        let bid_price = ticker
            .get("bidPx")
            .and_then(Value::as_str)
            .ok_or("OKX ticker: missing bidPx")?
            .parse()?;
        let ask_price = ticker
            .get("askPx")
            .and_then(Value::as_str)
            .ok_or("OKX ticker: missing askPx")?
            .parse()?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price,
            ask_price,
            volume: ticker
                .get("vol24h")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let request_path = "/api/v5/trade/order";
        // OKX routes spot and derivatives through the same endpoint; the trade
        // mode distinguishes them. Spot uses "cash"; SWAP/FUTURES margined
        // contracts require a margin mode ("cross" or "isolated").
        let td_mode = if order.contract_type.is_derivative() {
            match order.margin_mode {
                Some(crate::brokers::traits::MarginMode::Isolated) => "isolated",
                _ => "cross",
            }
        } else {
            "cash"
        };
        let body = json!({
            "instId": order.symbol,
            "tdMode": td_mode,
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "ordType": match order.order_type { OrderType::Market => "market", _ => "limit" },
            "sz": order.quantity.to_string(),
            "px": order.price.map(|value| value.to_string()),
        })
        .to_string();
        let signature = self.sign(&timestamp, "POST", request_path, &body);
        let url = format!("{}{}", self.base_url, request_path);
        let mut request = self
            .client
            .post(url)
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body);
        if self.simulated {
            request = request.header("x-simulated-trading", "1");
        }
        let response: Value = request.send().await?.json().await?;
        okx_check_code(&response)?;
        let order_id = response["data"][0]["ordId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("OKX place_order ack had empty ordId".into());
        }
        Ok(OrderResponse {
            id: order_id,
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

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let body = json!({
            "instId": symbol,
            "ordId": order_id,
        });
        self.signed_post("/api/v5/trade/cancel-order", &body).await?;
        Ok(())
    }
    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let path = format!("/api/v5/trade/order?instId={symbol}&ordId={order_id}");
        let response = self.signed_get(&path).await?;
        let item = response["data"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or("OKX get_order: order not found")?;
        let price = okx_decimal(item, "avgPx").max(okx_decimal(item, "px"));
        let fee = okx_decimal(item, "fee");
        let fee_currency = item["feeCcy"].as_str().unwrap_or("");
        let execution_fee_cost = self
            .convert_fee_asset_to_quote(fee, fee_currency, symbol, price)
            .await?;
        Ok(OrderResponse {
            id: item["ordId"].as_str().unwrap_or(order_id).to_string(),
            symbol: symbol.to_string(),
            side: match item["side"].as_str() {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: okx_decimal(item, "sz"),
            filled_quantity: okx_decimal(item, "accFillSz"),
            price,
            quoted_price: None,
            execution_fee_cost: Some(execution_fee_cost),
            network_cost: None,
            status: okx_order_status(item["state"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }
    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let response = self.signed_get("/api/v5/account/balance").await?;
        let mut out = Vec::new();
        if let Some(rows) = response["data"].as_array() {
            for row in rows {
                if let Some(details) = row["details"].as_array() {
                    for detail in details {
                        let asset = detail["ccy"].as_str().unwrap_or("").to_string();
                        if asset.is_empty() {
                            continue;
                        }
                        out.push(AccountBalance {
                            asset,
                            free: okx_decimal(detail, "availBal")
                                .max(okx_decimal(detail, "availEq")),
                            locked: okx_decimal(detail, "frozenBal"),
                        });
                    }
                }
            }
        }
        Ok(out)
    }
    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("OKX leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let bar = Self::map_interval(interval);
        let limit = limit.unwrap_or(100).clamp(1, 300);
        let url = format!(
            "{}/api/v5/market/candles?instId={}&bar={}&limit={}",
            self.base_url, symbol, bar, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        okx_check_code(&response)?;
        let data = response["data"]
            .as_array()
            .ok_or("OKX klines: missing data")?;
        let interval_ms = Self::interval_millis(interval);

        // OKX candle row: [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm].
        // Returned newest-first; reverse for chronological order.
        let mut klines: Vec<Kline> = data
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| {
                let ts = row.get(0)?.as_str()?.parse::<i64>().ok()?;
                let open = row.get(1)?.as_str()?.parse().ok()?;
                let high = row.get(2)?.as_str()?.parse().ok()?;
                let low = row.get(3)?.as_str()?.parse().ok()?;
                let close = row.get(4)?.as_str()?.parse().ok()?;
                let volume = row.get(5)?.as_str()?.parse().ok()?;
                Some(Kline {
                    open_time: ts,
                    close_time: ts + interval_ms,
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect();
        klines.reverse();
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let ws_url = format!("{}/ws/v5/business", self.ws_host());
        let bar = Self::map_interval(timeframe);
        let channel = format!("candle{bar}");
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let interval_ms = Self::interval_millis(&timeframe);

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((stream, _)) => {
                        println!("✅ Connected to OKX kline WebSocket: {}", channel);
                        let (mut write, mut read) = stream.split();
                        let payload = json!({
                            "op": "subscribe",
                            "args": [{"channel": channel, "instId": symbol}],
                        });
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    // OKX accepts the literal "ping" frame and replies with "pong".
                                    if write.send(Message::Text("ping".to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            if text == "pong" { continue; }
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                let Some(rows) = json_msg.get("data").and_then(|v| v.as_array()) else {
                                                    continue;
                                                };
                                                for row in rows.iter().filter_map(|r| r.as_array()) {
                                                    let ts = row.get(0).and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok());
                                                    let open = row.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let high = row.get(2).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let low = row.get(3).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let close = row.get(4).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let volume = row.get(5).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    if let (Some(ts), Some(open), Some(high), Some(low), Some(close), Some(volume)) =
                                                        (ts, open, high, low, close, volume)
                                                    {
                                                        let kline = Kline {
                                                            open_time: ts,
                                                            close_time: ts + interval_ms,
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
                                                            broker_type: BrokerType::OKX,
                                                        };
                                                        if signal_sender.send(signal).is_err() {
                                                            return;
                                                        }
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
                        println!("🔄 Reconnecting OKX kline WebSocket...");
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(5)).await,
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
        let ws_url = format!("{}/ws/v5/public", self.ws_host());
        let symbol = symbol.to_string();
        tokio::spawn(async move {
            loop {
                match tokio_tungstenite::connect_async(&ws_url).await {
                    Ok((stream, _)) => {
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[{"channel":"tickers","instId":symbol}]});
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }
                        while let Some(message) = read.next().await {
                            match message {
                                Ok(Message::Text(text)) => {
                                    if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                        let Some(data) = json_msg
                                            .get("data")
                                            .and_then(|v| v.as_array())
                                            .and_then(|v| v.first())
                                        else {
                                            continue;
                                        };
                                        let bid =
                                            data["bidPx"].as_str().and_then(|v| v.parse().ok());
                                        let ask =
                                            data["askPx"].as_str().and_then(|v| v.parse().ok());
                                        let bid_size = data["bidSz"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        let ask_size = data["askSz"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                            let _ = signal_sender.send(QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size,
                                                ask_size,
                                                timestamp: chrono::Utc::now(),
                                                broker_type: BrokerType::OKX,
                                            });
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

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
