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

/// The futures exchange-info response contains every listed contract and is
/// several megabytes. Bot startup can request filters concurrently, so guard
/// the process-wide cache fill and let all waiters reuse the first response.
static FILTER_FETCH_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> =
    std::sync::OnceLock::new();

fn parse_str_field(value: &Value, key: &str) -> Option<Decimal> {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|s| s.parse().ok())
}

/// Binance REST returns errors as HTTP-200 JSON of the shape
/// `{"code":-1234,"msg":"…"}`. Surface them as `Err` instead of letting them
/// flow through as a phantom success.
fn binance_check_error(response: &Value) -> BrokerResult<()> {
    if let Some(code) = response.get("code").and_then(Value::as_i64) {
        // Success bodies omit `code`; informational payloads use 200.
        if code != 200 {
            let msg = response
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            return Err(format!("Binance Futures error {code}: {msg}").into());
        }
    }
    Ok(())
}

fn split_compact_symbol(symbol: &str) -> (Option<String>, Option<String>) {
    const QUOTES: [&str; 11] = [
        "USDT", "USDC", "BUSD", "FDUSD", "USD", "BTC", "ETH", "EUR", "GBP", "BRL", "TRY",
    ];
    let upper = symbol.trim().to_uppercase();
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

    async fn signed_get(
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
        let url = format!(
            "{}/fapi/v1/{}?{}&signature={}",
            self.base_url, endpoint, query_string, signature
        );
        let response = self
            .client
            .get(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        let json: Value = response.json().await?;
        Ok(json)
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
        let (base_asset, quote_asset) = split_compact_symbol(symbol);
        let fee_asset = fee_asset.to_uppercase();
        if Some(fee_asset.clone()) == quote_asset {
            return Ok(fee_amount);
        }
        if Some(fee_asset.clone()) == base_asset {
            return Ok(fee_amount * executed_price.max(Decimal::ZERO));
        }

        let Some(quote_asset) = quote_asset else {
            return Ok(Decimal::ZERO);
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

        Ok(Decimal::ZERO)
    }

    async fn fetch_order_fee_cost(&self, symbol: &str, order_id: &str, executed_price: Decimal) -> BrokerResult<Decimal> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());
        let response = self.signed_get("userTrades", &mut params).await?;
        let Some(trades) = response.as_array() else {
            return Ok(Decimal::ZERO);
        };

        let mut total = Decimal::ZERO;
        for trade in trades {
            let commission = parse_str_field(trade, "commission").unwrap_or(Decimal::ZERO);
            let commission_asset = trade
                .get("commissionAsset")
                .and_then(Value::as_str)
                .unwrap_or("");
            total += self
                .convert_fee_asset_to_quote(commission, commission_asset, symbol, executed_price)
                .await?;
        }
        Ok(total)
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

    async fn get_symbol_filters(&self, symbol: &str) -> BrokerResult<Option<crate::brokers::traits::SymbolFilters>> {
        let key = format!("futures:{symbol}");
        if let Some(cached) = crate::brokers::binance_spot::cached_symbol_filters(&key) {
            return Ok(Some(cached));
        }
        let _fetch_guard = FILTER_FETCH_LOCK
            .get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await;
        // A concurrent order may have populated every futures symbol while
        // this request waited for the single-flight lock.
        if let Some(cached) = crate::brokers::binance_spot::cached_symbol_filters(&key) {
            return Ok(Some(cached));
        }
        // Futures exchangeInfo has no per-symbol param, so this pulls the whole
        // multi-MB payload. It lands on the ORDER path (a cache miss right
        // before submit), so parse EVERY symbol's filters and warm the cache
        // for all of them in one pass — otherwise the first order on each new
        // symbol pays its own full fetch. One fetch/hour warms the venue.
        let url = format!("{}/fapi/v1/exchangeInfo", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        let mut requested: Option<crate::brokers::traits::SymbolFilters> = None;
        if let Some(arr) = response.get("symbols").and_then(Value::as_array) {
            for entry in arr {
                let Some(sym) = entry.get("symbol").and_then(Value::as_str) else {
                    continue;
                };
                let Some(filter_arr) = entry.get("filters").and_then(Value::as_array) else {
                    continue;
                };
                let parsed = crate::brokers::binance_spot::parse_binance_filters(filter_arr);
                crate::brokers::binance_spot::store_symbol_filters(
                    &format!("futures:{sym}"),
                    parsed.clone(),
                );
                if sym == symbol {
                    requested = Some(parsed);
                }
            }
        }
        Ok(requested)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/fapi/v1/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let bid_price: Decimal = response
            .get("bidPrice")
            .and_then(Value::as_str)
            .ok_or("Binance Futures bookTicker: missing bidPrice")?
            .parse()?;
        let ask_price: Decimal = response
            .get("askPrice")
            .and_then(Value::as_str)
            .ok_or("Binance Futures bookTicker: missing askPrice")?
            .parse()?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid_price + ask_price) / Decimal::from(2),
            bid_price,
            ask_price,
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

        if let Some(cid) = &order.client_order_id {
            params.insert("newClientOrderId".to_string(), cid.clone());
        }

        if let Some(price) = order.price {
            params.insert("price".to_string(), price.to_string());
        }

        if let Some(stop_price) = order.stop_price {
            params.insert("stopPrice".to_string(), stop_price.to_string());
        }

        // Binance Futures requires timeInForce on LIMIT and STOP variants.
        if matches!(
            order.order_type,
            OrderType::Limit | OrderType::StopLimit
        ) {
            params.insert(
                "timeInForce".to_string(),
                match order.time_in_force.unwrap_or(TimeInForce::GTC) {
                    TimeInForce::GTC => "GTC".to_string(),
                    TimeInForce::IOC => "IOC".to_string(),
                    TimeInForce::FOK => "FOK".to_string(),
                },
            );
        }

        // The trading API will already have called set_leverage / set_margin_mode
        // beforehand for derivatives — but we accept either flow.

        let response = self.signed_request("order", &mut params).await?;
        binance_check_error(&response)?;

        let order_id = response
            .get("orderId")
            .map(|v| match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => String::new(),
            })
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err("Binance Futures place_order ack had empty orderId".into());
        }

        let executed_price = parse_str_field(&response, "avgPrice").unwrap_or(Decimal::ZERO);
        let execution_fee_cost = self
            .fetch_order_fee_cost(&order.symbol, &order_id, executed_price)
            .await
            .ok();

        let filled_quantity = parse_str_field(&response, "executedQty").unwrap_or(Decimal::ZERO);
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity,
            price: executed_price,
            quoted_price: None,
            execution_fee_cost,
            network_cost: None,
            status: crate::brokers::binance_spot::binance_order_status(
                &response,
                filled_quantity,
                order.quantity,
            ),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());

        let response = self.signed_request("order", &mut params).await?;
        binance_check_error(&response)?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());

        let response = self.signed_request("order", &mut params).await?;
        binance_check_error(&response)?;

        let side = match response.get("side").and_then(Value::as_str).unwrap_or("BUY") {
            "SELL" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };

        let executed_price = parse_str_field(&response, "avgPrice").unwrap_or(Decimal::ZERO);
        let execution_fee_cost = self
            .fetch_order_fee_cost(symbol, order_id, executed_price)
            .await
            .ok();

        let filled_quantity = parse_str_field(&response, "executedQty").unwrap_or(Decimal::ZERO);
        let orig_quantity = parse_str_field(&response, "origQty")
            .ok_or("Binance Futures get_order: missing origQty")?;
        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side,
            quantity: orig_quantity,
            filled_quantity,
            price: executed_price,
            quoted_price: None,
            execution_fee_cost,
            network_cost: None,
            status: crate::brokers::binance_spot::binance_order_status(
                &response,
                filled_quantity,
                orig_quantity,
            ),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_order_by_client_id(&self, symbol: &str, client_order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("origClientOrderId".to_string(), client_order_id.to_string());

        let response = self.signed_request("order", &mut params).await?;
        binance_check_error(&response)?;

        let venue_order_id = response
            .get("orderId")
            .map(|v| match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => String::new(),
            })
            .unwrap_or_default();
        let side = match response.get("side").and_then(Value::as_str).unwrap_or("BUY") {
            "SELL" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let executed_price = parse_str_field(&response, "avgPrice").unwrap_or(Decimal::ZERO);
        let execution_fee_cost = self
            .fetch_order_fee_cost(symbol, &venue_order_id, executed_price)
            .await
            .ok();
        let filled_quantity = parse_str_field(&response, "executedQty").unwrap_or(Decimal::ZERO);
        let orig_quantity = parse_str_field(&response, "origQty")
            .ok_or("Binance Futures get_order_by_client_id: missing origQty")?;
        Ok(OrderResponse {
            id: venue_order_id,
            symbol: symbol.to_string(),
            side,
            quantity: orig_quantity,
            filled_quantity,
            price: executed_price,
            quoted_price: None,
            execution_fee_cost,
            network_cost: None,
            status: crate::brokers::binance_spot::binance_order_status(
                &response,
                filled_quantity,
                orig_quantity,
            ),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let mut params = HashMap::new();
        let response = self.signed_request("balance", &mut params).await?;

        let balances = response
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|balance| {
                        let asset = balance.get("asset").and_then(Value::as_str)?.to_string();
                        let available =
                            parse_str_field(balance, "availableBalance").unwrap_or(Decimal::ZERO);
                        let total = parse_str_field(balance, "balance").unwrap_or(Decimal::ZERO);
                        Some(AccountBalance {
                            asset,
                            free: available,
                            locked: total - available,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        let mut params = HashMap::new();
        let response = self.signed_request("positionRisk", &mut params).await?;

        let positions = response
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|pos| {
                        let position_amt = parse_str_field(pos, "positionAmt")?;
                        if position_amt.is_zero() {
                            return None;
                        }
                        let symbol = pos.get("symbol").and_then(Value::as_str)?.to_string();
                        let side = if position_amt > Decimal::ZERO {
                            OrderSide::Buy
                        } else {
                            OrderSide::Sell
                        };
                        Some(Position {
                            symbol,
                            side,
                            size: position_amt.abs(),
                            entry_price: parse_str_field(pos, "entryPrice")
                                .unwrap_or(Decimal::ZERO),
                            mark_price: parse_str_field(pos, "markPrice").unwrap_or(Decimal::ZERO),
                            unrealized_pnl: parse_str_field(pos, "unRealizedProfit")
                                .unwrap_or(Decimal::ZERO),
                            leverage: pos
                                .get("leverage")
                                .and_then(Value::as_str)
                                .and_then(|s| s.parse().ok()),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("leverage".to_string(), leverage.to_string());

        self.signed_request("leverage", &mut params).await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, margin_mode: MarginMode) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert(
            "marginType".to_string(),
            match margin_mode {
                MarginMode::Isolated => "ISOLATED".to_string(),
                MarginMode::Cross => "CROSSED".to_string(),
            },
        );
        let resp = self.signed_request("marginType", &mut params).await?;
        // Binance returns code -4046 ("No need to change margin type") if already set.
        if let Some(code) = resp["code"].as_i64() {
            if code != 200 && code != -4046 {
                let msg = resp["msg"].as_str().unwrap_or("unknown error").to_string();
                if !msg.to_lowercase().contains("no need to change") {
                    return Err(format!("Binance set margin type failed: {} (code {})", msg, code).into());
                }
            }
        }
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
                if signal_sender.receiver_count() == 0 {
                    tracing::info!(%bot_id, "binance_futures kline stream stopped: no subscribers");
                    return;
                }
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
                                    // The aggregation manager drops its receiver when the
                                    // final bot leaves. Check on every Binance update (about
                                    // every two seconds), rather than only on candle close;
                                    // otherwise an orphan 1h/1d stream keeps downloading
                                    // until that entire candle closes.
                                    if signal_sender.receiver_count() == 0 {
                                        tracing::info!(%bot_id, "binance_futures kline stream stopped: no subscribers");
                                        return;
                                    }
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                // Binance pushes a kline-update every ~2s during the bar's
                                                // life; `k.x == true` marks the final tick when the bar closes.
                                                // Only that tick should drive the strategy — otherwise a 1h bot
                                                // sees ~1800 "klines" per hour and trades on each one.
                                                let is_closed = json["k"]["x"].as_bool().unwrap_or(false);
                                                if is_closed {
                                                    if let Ok(kline) = parse_binance_kline(&json) {
                                                        let signal = WebSocketSignal {
                                                            bot_id,
                                                            symbol: symbol.clone(),
                                                            timeframe: timeframe.clone(),
                                                            kline,
                                                            broker_type: BrokerType::BinanceFutures,
                                                        };

                                                        if signal_sender.send(signal).is_err() {
                                                            tracing::warn!(%bot_id, "binance_futures kline signal_sender closed");
                                                            return;
                                                        }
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
