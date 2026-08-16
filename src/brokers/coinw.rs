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
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// CoinW spot broker. Uses the public Open API at api.coinw.com with
/// HMAC-SHA256 signing on private endpoints. Symbol convention is `BASE_QUOTE`
/// (e.g. `BTC_USDT`); we accept either `BTC/USDT` or `BTC-USDT` and normalise.
pub struct CoinWBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    ws_url: String,
}

impl CoinWBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.coinw.com".to_string(),
            ws_url: "wss://ws.futurescw.info/perpum".to_string(),
        }
    }

    fn normalize_symbol(symbol: &str) -> String {
        symbol.replace('/', "_").replace('-', "_").to_uppercase()
    }

    fn split_symbol(symbol: &str) -> (Option<String>, Option<String>) {
        let upper = Self::normalize_symbol(symbol);
        if let Some((base, quote)) = upper.split_once('_') {
            return (Some(base.to_string()), Some(quote.to_string()));
        }
        (None, None)
    }

    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1m",
            "3m" => "3m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1h",
            "2h" => "2h",
            "4h" => "4h",
            "6h" => "6h",
            "12h" => "12h",
            "1d" | "1D" => "1d",
            "1w" => "1w",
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
            "1d" | "1D" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    /// Build the signing payload from sorted parameters: `key1=value1&key2=value2&...&secret_key=SECRET`,
    /// then HMAC-SHA256 with the secret key, returned as uppercase hex.
    /// Mirrors the canonical CoinW Open-API signing scheme.
    fn sign(&self, params: &BTreeMap<String, String>) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;

        let mut payload = String::new();
        for (key, value) in params {
            if !payload.is_empty() {
                payload.push('&');
            }
            payload.push_str(key);
            payload.push('=');
            payload.push_str(value);
        }
        if !payload.is_empty() {
            payload.push('&');
        }
        payload.push_str("secret_key=");
        payload.push_str(&self.secret_key);

        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(payload.as_bytes());
        hex::encode_upper(mac.finalize().into_bytes())
    }

    fn check_response(response: &Value) -> Result<(), String> {
        // CoinW returns either {"code":0,...} for success or non-zero with msg/error_msg.
        let code = response
            .get("code")
            .and_then(|v| v.as_i64())
            .or_else(|| {
                response
                    .get("code")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
            });
        if let Some(code) = code {
            if code != 0 && code != 200 {
                let msg = response
                    .get("msg")
                    .or_else(|| response.get("message"))
                    .or_else(|| response.get("error_msg"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown error");
                return Err(format!("CoinW error {code}: {msg}"));
            }
        }
        Ok(())
    }

    async fn signed_post(&self, endpoint: &str, mut params: BTreeMap<String, String>) -> BrokerResult<Value> {
        params.insert("api_key".to_string(), self.api_key.clone());
        let signature = self.sign(&params);
        params.insert("sign".to_string(), signature);
        let url = format!("{}{}", self.base_url, endpoint);

        let response: Value = self
            .client
            .post(&url)
            .form(&params)
            .send()
            .await?
            .json()
            .await?;

        Self::check_response(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        Ok(response)
    }

    async fn signed_get(&self, endpoint: &str, mut params: BTreeMap<String, String>) -> BrokerResult<Value> {
        params.insert("api_key".to_string(), self.api_key.clone());
        let signature = self.sign(&params);

        let mut query = String::new();
        for (k, v) in &params {
            if !query.is_empty() {
                query.push('&');
            }
            query.push_str(k);
            query.push('=');
            query.push_str(v);
        }
        if !query.is_empty() {
            query.push('&');
        }
        query.push_str("sign=");
        query.push_str(&signature);

        let url = format!("{}{}?{}", self.base_url, endpoint, query);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        Self::check_response(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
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

        let (base_asset, quote_asset) = Self::split_symbol(symbol);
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
        let direct_symbol = format!("{fee_asset}_{quote_asset}");
        if let Ok(market) = self.get_market_data(&direct_symbol).await {
            return Ok(fee_amount * market.price.max(Decimal::ZERO));
        }
        let inverse_symbol = format!("{quote_asset}_{fee_asset}");
        if let Ok(market) = self.get_market_data(&inverse_symbol).await {
            if market.price > Decimal::ZERO {
                return Ok(fee_amount / market.price);
            }
        }
        Ok(fee_amount)
    }
}

#[async_trait]
impl Broker for CoinWBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::CoinW
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v1/public/symbols", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;

        let mut out = Vec::new();
        if let Some(arr) = response.get("data").and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(symbol) = item.get("symbol").and_then(|v| v.as_str()) {
                    out.push(symbol.to_uppercase());
                }
            }
        } else if let Some(map) = response.get("data").and_then(|v| v.as_object()) {
            // Older endpoint returned a map keyed by symbol.
            out.extend(map.keys().map(|k| k.to_uppercase()));
        }
        Ok(out)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let symbol = Self::normalize_symbol(symbol);
        let url = format!(
            "{}/api/v1/public/ticker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let data = response
            .get("data")
            .ok_or("Missing CoinW ticker payload")?;

        // CoinW returns either a flat object or a single-element array depending on the endpoint;
        // accept either shape.
        let ticker = if data.is_array() {
            data.get(0).ok_or("Empty ticker array")?
        } else {
            data
        };

        let parse_opt = |name: &str| -> Option<Decimal> {
            ticker
                .get(name)
                .and_then(|v| {
                    v.as_str()
                        .map(String::from)
                        .or_else(|| v.as_f64().map(|f| f.to_string()))
                })
                .and_then(|s| s.parse().ok())
        };
        let parse_required = |names: &[&str]| -> BrokerResult<Decimal> {
            for name in names {
                if let Some(v) = parse_opt(name) {
                    if v > Decimal::ZERO {
                        return Ok(v);
                    }
                }
            }
            Err(format!("CoinW ticker: none of {names:?} present (symbol={symbol})").into())
        };

        Ok(MarketData {
            symbol: symbol.clone(),
            price: parse_required(&["last"])?,
            bid_price: parse_required(&["highestBid", "buy"])?,
            ask_price: parse_required(&["lowestAsk", "sell"])?,
            volume: parse_opt("baseVolume")
                .or_else(|| parse_opt("vol"))
                .unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        // CoinW's spot REST API has no native time-in-force field — limits are
        // implicitly GTC and there's no way to express IOC/FOK. Refuse rather
        // than silently downgrade, so callers (e.g. an arb leg that requires
        // IOC) don't end up with a resting order they didn't ask for.
        if matches!(
            order.time_in_force,
            Some(TimeInForce::IOC) | Some(TimeInForce::FOK)
        ) && matches!(
            order.order_type,
            OrderType::Limit | OrderType::StopLimit
        ) {
            return Err(
                "CoinW spot REST does not support IOC/FOK time-in-force; only GTC is available"
                    .into(),
            );
        }
        let symbol = Self::normalize_symbol(&order.symbol);
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.clone());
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
                OrderType::Stop | OrderType::StopLimit => "LIMIT".to_string(),
            },
        );
        params.insert("quantity".to_string(), order.quantity.to_string());
        if matches!(order.order_type, OrderType::Limit | OrderType::StopLimit) {
            let price = order
                .price
                .ok_or("CoinW limit orders require a price")?;
            params.insert("price".to_string(), price.to_string());
        }
        params.insert("clientOrderId".to_string(), Uuid::new_v4().to_string());

        let response = self.signed_post("/api/v1/private/createOrder", params).await?;
        let data = response.get("data").unwrap_or(&Value::Null);

        let id = data
            .get("orderId")
            .and_then(|v| v.as_str().map(String::from).or_else(|| v.as_i64().map(|n| n.to_string())))
            .unwrap_or_default();

        Ok(OrderResponse {
            id,
            symbol,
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
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), Self::normalize_symbol(symbol));
        params.insert("orderId".to_string(), order_id.to_string());
        self.signed_post("/api/v1/private/cancelOrder", params).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), Self::normalize_symbol(symbol));
        params.insert("orderId".to_string(), order_id.to_string());
        let response = self.signed_get("/api/v1/private/orderInfo", params).await?;
        let data = response.get("data").ok_or("Missing CoinW order data")?;
        let data = if data.is_array() {
            data.get(0).ok_or("Empty CoinW order data array")?
        } else {
            data
        };

        let parse_dec = |key: &str| -> Decimal {
            data.get(key)
                .and_then(|v| v.as_str().map(String::from).or_else(|| v.as_f64().map(|f| f.to_string())))
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO)
        };

        let side = match data
            .get("side")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_uppercase()
            .as_str()
        {
            "SELL" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };

        let status_str = data
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_uppercase();
        let status = match status_str.as_str() {
            "NEW" | "OPEN" | "PENDING" => OrderStatus::New,
            "PARTIALLY_FILLED" | "PART_FILLED" => OrderStatus::PartiallyFilled,
            "FILLED" | "DONE" => OrderStatus::Filled,
            "CANCELED" | "CANCELLED" => OrderStatus::Canceled,
            "REJECTED" => OrderStatus::Rejected,
            "EXPIRED" => OrderStatus::Expired,
            _ => OrderStatus::New,
        };

        let created_at = data
            .get("createTime")
            .or_else(|| data.get("createdAt"))
            .and_then(|v| v.as_i64())
            .and_then(chrono::DateTime::from_timestamp_millis)
            .unwrap_or_else(chrono::Utc::now);
        let normalized_symbol = Self::normalize_symbol(symbol);
        let price = parse_dec("avgPrice")
            .max(parse_dec("price"))
            .max(parse_dec("avgFillPrice"));
        let raw_fee = parse_dec("fee")
            .max(parse_dec("dealFee"))
            .max(parse_dec("tradeFee"))
            .max(parse_dec("executedFee"));
        let fee_currency = data
            .get("feeCurrency")
            .or_else(|| data.get("feeCcy"))
            .or_else(|| data.get("feeAsset"))
            .or_else(|| data.get("commissionAsset"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let execution_fee_cost = self
            .convert_fee_asset_to_quote(raw_fee, fee_currency, &normalized_symbol, price)
            .await?;

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: normalized_symbol,
            side,
            quantity: parse_dec("quantity"),
            filled_quantity: parse_dec("executedQty").max(parse_dec("filledQty")),
            price,
            quoted_price: None,
            execution_fee_cost: Some(execution_fee_cost),
            network_cost: None,
            status,
            created_at,
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let response = self
            .signed_get("/api/v1/private/balance", BTreeMap::new())
            .await?;
        let data = response.get("data").unwrap_or(&Value::Null);

        let mut balances = Vec::new();
        let parse_dec = |v: &Value| -> Decimal {
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_f64().map(|f| f.to_string()))
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO)
        };

        if let Some(arr) = data.as_array() {
            for entry in arr {
                let asset = entry
                    .get("currency")
                    .or_else(|| entry.get("asset"))
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                if asset.is_empty() {
                    continue;
                }
                balances.push(AccountBalance {
                    asset,
                    free: parse_dec(entry.get("available").unwrap_or(&Value::Null)),
                    locked: parse_dec(entry.get("frozen").unwrap_or(&Value::Null)),
                });
            }
        } else if let Some(map) = data.as_object() {
            for (asset, entry) in map {
                balances.push(AccountBalance {
                    asset: asset.clone(),
                    free: parse_dec(entry.get("available").unwrap_or(&Value::Null)),
                    locked: parse_dec(entry.get("frozen").unwrap_or(&Value::Null)),
                });
            }
        }

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        // Spot has no positions. Futures positions live on /api/v1/private/positions
        // and are only meaningful for the futures product, which is out of scope here.
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("CoinW spot does not support leverage".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let symbol = Self::normalize_symbol(symbol);
        let period = Self::map_interval(interval);
        let url = format!(
            "{}/api/v1/public/kline?symbol={}&period={}&size={}",
            self.base_url,
            symbol,
            period,
            limit.unwrap_or(200)
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let data = response
            .get("data")
            .and_then(|v| v.as_array())
            .ok_or("Missing CoinW kline data")?;

        let mut klines = Vec::with_capacity(data.len());
        for entry in data {
            // Each row: [timestamp, open, high, low, close, volume]
            let arr = match entry.as_array() {
                Some(a) => a,
                None => continue,
            };
            if arr.len() < 6 {
                continue;
            }
            let parse_dec = |v: &Value| -> Decimal {
                v.as_str()
                    .map(String::from)
                    .or_else(|| v.as_f64().map(|f| f.to_string()))
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(Decimal::ZERO)
            };
            let ts = arr[0]
                .as_i64()
                .or_else(|| arr[0].as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(0);
            // Normalise to milliseconds — CoinW returns either seconds or millis depending on endpoint version.
            let ts_ms = if ts > 10_000_000_000 { ts } else { ts * 1000 };
            klines.push(Kline {
                open_time: ts_ms,
                open: parse_dec(&arr[1]),
                high: parse_dec(&arr[2]),
                low: parse_dec(&arr[3]),
                close: parse_dec(&arr[4]),
                volume: parse_dec(&arr[5]),
                close_time: ts_ms + Self::interval_millis(interval),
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
    ) -> BrokerResult<()> {
        let symbol = Self::normalize_symbol(symbol);
        let period = Self::map_interval(timeframe).to_string();
        let timeframe = timeframe.to_string();
        let ws_url = self.ws_url.clone();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to CoinW WebSocket: {}", symbol);
                        let (mut write, mut read) = ws_stream.split();

                        let sub_msg = json!({
                            "event": "sub",
                            "params": {
                                "biz": "spot",
                                "type": "candle",
                                "symbol": symbol,
                                "period": period,
                            }
                        });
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
                                    let ping = json!({"event": "ping", "ts": chrono::Utc::now().timestamp_millis()});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            let Ok(json_msg) = serde_json::from_str::<Value>(&text) else {
                                                continue;
                                            };
                                            if json_msg.get("event").and_then(|v| v.as_str()) == Some("ping") {
                                                let pong = json!({"event": "pong", "ts": json_msg.get("ts").cloned().unwrap_or(Value::Null)});
                                                let _ = write.send(Message::Text(pong.to_string().into())).await;
                                                continue;
                                            }
                                            let Some(data) = json_msg.get("data").or_else(|| json_msg.get("tick")) else {
                                                continue;
                                            };
                                            let parse_dec = |v: &Value| -> Option<Decimal> {
                                                v.as_str()
                                                    .map(String::from)
                                                    .or_else(|| v.as_f64().map(|f| f.to_string()))
                                                    .and_then(|s| s.parse().ok())
                                            };
                                            let ts = data.get("t").or_else(|| data.get("time")).and_then(|v| v.as_i64()).unwrap_or(0);
                                            let ts_ms = if ts > 10_000_000_000 { ts } else { ts * 1000 };
                                            let (Some(open), Some(close), Some(high), Some(low), Some(volume)) = (
                                                data.get("o").and_then(parse_dec),
                                                data.get("c").and_then(parse_dec),
                                                data.get("h").and_then(parse_dec),
                                                data.get("l").and_then(parse_dec),
                                                data.get("v").and_then(parse_dec),
                                            ) else { continue };
                                            let kline = Kline {
                                                open_time: ts_ms,
                                                close_time: ts_ms + Self::interval_millis(&timeframe),
                                                open, high, low, close, volume,
                                            };
                                            let signal = WebSocketSignal {
                                                bot_id,
                                                symbol: symbol.clone(),
                                                timeframe: timeframe.clone(),
                                                kline,
                                                broker_type: BrokerType::CoinW,
                                            };
                                            if signal_sender.send(signal).is_err() {
                                                println!("❌ CoinW signal channel closed");
                                                return;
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
        let symbol = Self::normalize_symbol(symbol);
        let ws_url = self.ws_url.clone();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let sub_msg = json!({
                            "event": "sub",
                            "params": {
                                "biz": "spot",
                                "type": "ticker",
                                "symbol": symbol,
                            }
                        });
                        if write
                            .send(Message::Text(sub_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }
                        while let Some(message) = read.next().await {
                            match message {
                                Ok(Message::Text(text)) => {
                                    let Ok(json_msg) = serde_json::from_str::<Value>(&text) else {
                                        continue;
                                    };
                                    let Some(data) = json_msg.get("data").or_else(|| json_msg.get("tick")) else { continue };
                                    let parse_dec = |v: &Value| -> Option<Decimal> {
                                        v.as_str()
                                            .map(String::from)
                                            .or_else(|| v.as_f64().map(|f| f.to_string()))
                                            .and_then(|s| s.parse().ok())
                                    };
                                    let bid = data.get("bid").or_else(|| data.get("buy")).and_then(parse_dec);
                                    let ask = data.get("ask").or_else(|| data.get("sell")).and_then(parse_dec);
                                    if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                        let _ = signal_sender.send(QuoteSignal {
                                            symbol: symbol.clone(),
                                            bid_price,
                                            ask_price,
                                            bid_size: Decimal::ONE,
                                            ask_size: Decimal::ONE,
                                            timestamp: chrono::Utc::now(),
                                            broker_type: BrokerType::CoinW,
                                        });
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
                                _ => {}
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
                }
            }
        });
        Ok(())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
