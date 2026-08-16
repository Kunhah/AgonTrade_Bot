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
use std::str::FromStr;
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

    /// CoinEx v1 signing: build `key1=val1&key2=val2...&secret_key=SECRET`,
    /// MD5 / HMAC-SHA256 hex-uppercase. We use HMAC-SHA256 over the canonical
    /// payload — supported by the v1 endpoints and avoids the legacy MD5 dep.
    fn sign(&self, params: &BTreeMap<String, String>) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;

        let mut payload = String::new();
        for (k, v) in params {
            if !payload.is_empty() {
                payload.push('&');
            }
            payload.push_str(k);
            payload.push('=');
            payload.push_str(v);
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
        let code = response.get("code").and_then(|v| v.as_i64()).unwrap_or(0);
        if code != 0 {
            let msg = response
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            return Err(format!("CoinEx error {code}: {msg}"));
        }
        Ok(())
    }

    async fn signed_request(
        &self,
        method: &str,
        endpoint: &str,
        mut params: BTreeMap<String, String>,
    ) -> BrokerResult<Value> {
        params.insert("access_id".to_string(), self.api_key.clone());
        params.insert(
            "tonce".to_string(),
            chrono::Utc::now().timestamp_millis().to_string(),
        );
        let signature = self.sign(&params);

        let url = format!("{}{}", self.base_url, endpoint);
        let req = match method {
            "GET" => {
                let mut query = String::new();
                for (k, v) in &params {
                    if !query.is_empty() {
                        query.push('&');
                    }
                    query.push_str(k);
                    query.push('=');
                    query.push_str(v);
                }
                self.client.get(format!("{url}?{query}"))
            }
            "POST" => self.client.post(&url).form(
                &params
                    .iter()
                    .collect::<Vec<_>>(),
            ),
            "DELETE" => self.client.delete(&url).form(
                &params
                    .iter()
                    .collect::<Vec<_>>(),
            ),
            _ => return Err(format!("Unsupported method: {method}").into()),
        };

        let response: Value = req
            .header("authorization", signature)
            .send()
            .await?
            .json()
            .await?;
        Self::check_response(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        Ok(response)
    }

    fn split_symbol(symbol: &str) -> (Option<String>, Option<String>) {
        const QUOTES: [&str; 11] = [
            "USDT", "USDC", "BUSD", "FDUSD", "USD", "BTC", "ETH", "EUR", "GBP", "BRL", "TRY",
        ];
        let upper = symbol.trim().to_uppercase();
        for delimiter in ['/', '-', '_'] {
            if let Some((base, quote)) = upper.split_once(delimiter) {
                return (Some(base.to_string()), Some(quote.to_string()));
            }
        }
        for quote in QUOTES {
            if upper.len() > quote.len() && upper.ends_with(quote) {
                return (
                    Some(upper[..upper.len() - quote.len()].to_string()),
                    Some(quote.to_string()),
                );
            }
        }
        (None, None)
    }

    fn parse_dec_field(data: &Value, key: &str) -> Decimal {
        data.get(key)
            .and_then(|v| {
                v.as_str()
                    .map(str::to_string)
                    .or_else(|| v.as_f64().map(|n| n.to_string()))
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
            .and_then(|raw| Decimal::from_str(&raw).ok())
            .unwrap_or(Decimal::ZERO)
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
        let direct_symbol = format!("{fee_asset}{quote_asset}");
        if let Ok(market) = self.get_market_data(&direct_symbol).await {
            return Ok(fee_amount * market.price.max(Decimal::ZERO));
        }
        let inverse_symbol = format!("{quote_asset}{fee_asset}");
        if let Ok(market) = self.get_market_data(&inverse_symbol).await {
            if market.price > Decimal::ZERO {
                return Ok(fee_amount / market.price);
            }
        }
        Ok(fee_amount)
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
            .ok_or_else(|| {
                let msg = resp
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Missing ticker");
                format!("CoinEx ticker: {msg} (market={symbol})")
            })?;

        let price = ticker
            .get("last")
            .and_then(Value::as_str)
            .ok_or("CoinEx ticker: missing last")?
            .parse()?;
        let bid_price = ticker
            .get("buy")
            .and_then(Value::as_str)
            .ok_or("CoinEx ticker: missing buy")?
            .parse()?;
        let ask_price = ticker
            .get("sell")
            .and_then(Value::as_str)
            .ok_or("CoinEx ticker: missing sell")?
            .parse()?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price,
            ask_price,
            volume: ticker
                .get("vol")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        // CoinEx v1 spot has no TIF field — orders are implicitly GTC. Refuse
        // IOC/FOK so the caller doesn't think the venue will respect them.
        if matches!(
            order.time_in_force,
            Some(TimeInForce::IOC) | Some(TimeInForce::FOK)
        ) && matches!(
            order.order_type,
            OrderType::Limit | OrderType::StopLimit
        ) {
            return Err(
                "CoinEx spot v1 does not support IOC/FOK time-in-force; only GTC is available"
                    .into(),
            );
        }
        let mut params = BTreeMap::new();
        params.insert("market".to_string(), order.symbol.clone());
        params.insert(
            "type".to_string(),
            match order.side {
                OrderSide::Buy => "buy".to_string(),
                OrderSide::Sell => "sell".to_string(),
            },
        );
        params.insert("amount".to_string(), order.quantity.to_string());

        let endpoint = match order.order_type {
            OrderType::Market => "/v1/order/market",
            OrderType::Limit | OrderType::Stop | OrderType::StopLimit => {
                let price = order.price.ok_or("CoinEx limit orders require a price")?;
                params.insert("price".to_string(), price.to_string());
                "/v1/order/limit"
            }
        };

        let response = self.signed_request("POST", endpoint, params).await?;
        let data = response.get("data").ok_or("Missing CoinEx order data")?;

        let id = data
            .get("id")
            .and_then(|v| v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(String::from)))
            .unwrap_or_default();
        if id.is_empty() {
            return Err("CoinEx place_order ack had empty id".into());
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

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let mut params = BTreeMap::new();
        params.insert("market".to_string(), symbol.to_string());
        params.insert("id".to_string(), order_id.to_string());
        self.signed_request("DELETE", "/v1/order/pending", params).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = BTreeMap::new();
        params.insert("market".to_string(), symbol.to_string());
        params.insert("id".to_string(), order_id.to_string());
        let response = self.signed_request("GET", "/v1/order/status", params).await?;
        let data = response.get("data").ok_or("Missing CoinEx order data")?;

        let side = match data.get("type").and_then(|v| v.as_str()).unwrap_or("buy") {
            "sell" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };

        // CoinEx reports `status` as one of: not_deal, part_deal, done, cancel, ...
        let status = match data.get("status").and_then(|v| v.as_str()).unwrap_or("") {
            "done" => OrderStatus::Filled,
            "part_deal" => OrderStatus::PartiallyFilled,
            "cancel" | "canceled" | "cancelled" => OrderStatus::Canceled,
            _ => OrderStatus::New,
        };

        let created_at = data
            .get("create_time")
            .and_then(|v| v.as_i64())
            .and_then(|s| chrono::DateTime::from_timestamp(s, 0))
            .unwrap_or_else(chrono::Utc::now);
        let price = Self::parse_dec_field(data, "avg_price").max(Self::parse_dec_field(data, "price"));
        let fee_asset = data
            .get("fee_asset")
            .and_then(Value::as_str)
            .unwrap_or("");
        let direct_fee_cost = Self::parse_dec_field(data, "deal_fee")
            + Self::parse_dec_field(data, "asset_fee") * price.max(Decimal::ZERO)
            + Self::parse_dec_field(data, "money_fee");
        let execution_fee_cost = if direct_fee_cost > Decimal::ZERO && fee_asset.is_empty() {
            direct_fee_cost
        } else {
            let raw_fee = if direct_fee_cost > Decimal::ZERO {
                direct_fee_cost
            } else {
                Self::parse_dec_field(data, "deal_fee")
            };
            self.convert_fee_asset_to_quote(raw_fee, fee_asset, symbol, price)
                .await?
        };

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side,
            quantity: Self::parse_dec_field(data, "amount"),
            filled_quantity: Self::parse_dec_field(data, "deal_amount"),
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
            .signed_request("GET", "/v1/balance/info", BTreeMap::new())
            .await?;
        let map = response
            .get("data")
            .and_then(|v| v.as_object())
            .ok_or("Missing CoinEx balance data")?;

        let mut balances = Vec::new();
        for (asset, entry) in map {
            let parse_dec = |key: &str| -> Decimal {
                entry
                    .get(key)
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(Decimal::ZERO)
            };
            balances.push(AccountBalance {
                asset: asset.clone(),
                free: parse_dec("available"),
                locked: parse_dec("frozen"),
            });
        }
        Ok(balances)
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
