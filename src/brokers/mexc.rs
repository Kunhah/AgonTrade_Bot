use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

fn mexc_check_error(response: &Value) -> BrokerResult<()> {
    if let Some(code) = response.get("code").and_then(Value::as_i64) {
        if code != 200 {
            let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
            return Err(format!("MEXC error {code}: {msg}").into());
        }
    }
    Ok(())
}

fn mexc_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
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

fn mexc_order_status(text: &str) -> OrderStatus {
    match text {
        "NEW" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        _ => OrderStatus::Rejected,
    }
}

pub struct MexcBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl MexcBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.mexc.com".to_string(),
        }
    }

    /// MEXC's REST kline expects "60m" instead of "1h" — they share most
    /// labels with Binance otherwise. Pass through the rest unchanged.
    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "60m",
            "4h" => "4h",
            "1d" => "1d",
            "1w" => "1W",
            _ => "1m",
        }
    }

    fn interval_millis(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "4h" => 14_400_000,
            "1d" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    fn generate_signature(&self, query: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(query.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        mut params: HashMap<String, String>,
    ) -> BrokerResult<Value> {
        params.insert(
            "timestamp".to_string(),
            chrono::Utc::now().timestamp_millis().to_string(),
        );
        let query = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let signature = self.generate_signature(&query);
        let url = format!(
            "{}/{}?{}&signature={}",
            self.base_url, endpoint, query, signature
        );
        let response = self
            .client
            .request(method, url)
            .header("X-MEXC-APIKEY", &self.api_key)
            .send()
            .await?;
        Ok(response.json().await?)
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
        let response = self
            .signed_request(reqwest::Method::GET, "api/v3/myTrades", params)
            .await?;
        mexc_check_error(&response)?;
        let Some(trades) = response.as_array() else {
            return Ok(Decimal::ZERO);
        };
        let mut total = Decimal::ZERO;
        for trade in trades {
            let commission = mexc_decimal(trade, "commission");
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
impl Broker for MexcBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::MEXC
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v3/exchangeInfo", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["symbols"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/api/v3/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let bid_price: Decimal = response
            .get("bidPrice")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                let msg = response
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or("missing bidPrice");
                format!("MEXC bookTicker: {msg} (symbol={symbol})")
            })?
            .parse()?;
        let ask_price: Decimal = response
            .get("askPrice")
            .and_then(Value::as_str)
            .ok_or("MEXC bookTicker: missing askPrice")?
            .parse()?;

        // bookTicker has no last-trade price; mid is a reasonable proxy.
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid_price + ask_price) / Decimal::from(2),
            bid_price,
            ask_price,
            volume: response
                .get("bidQty")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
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
                _ => "LIMIT".to_string(),
            },
        );
        // LIMIT orders need a TIF; MARKET orders ignore it. Map from caller
        // intent instead of hardcoding IOC, which silently turned every grid
        // GTC into an immediate-or-cancel.
        if !matches!(order.order_type, OrderType::Market) {
            let tif = match order.time_in_force.unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
            };
            params.insert("timeInForce".to_string(), tif.to_string());
        }
        params.insert("quantity".to_string(), order.quantity.to_string());
        if let Some(price) = order.price {
            params.insert("price".to_string(), price.to_string());
        }
        let response = self
            .signed_request(reqwest::Method::POST, "api/v3/order", params)
            .await?;
        mexc_check_error(&response)?;
        // MEXC's POST /api/v3/order returns the filled state synchronously
        // for IOC; using `executedQty` here is what gives the adapter an
        // accurate fill amount instead of a silent zero.
        let order_id = response
            .get("orderId")
            .and_then(|v| match v {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err("MEXC place_order ack had empty orderId".into());
        }
        let executed_price = mexc_decimal(&response, "price").max(order.price.unwrap_or(Decimal::ZERO));
        let execution_fee_cost = self
            .fetch_order_fee_cost(&order.symbol, &order_id, executed_price)
            .await
            .ok();
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: mexc_decimal(&response, "executedQty"),
            price: executed_price,
            quoted_price: None,
            execution_fee_cost,
            network_cost: None,
            status: mexc_order_status(response["status"].as_str().unwrap_or("NEW")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());
        let response = self
            .signed_request(reqwest::Method::DELETE, "api/v3/order", params)
            .await?;
        mexc_check_error(&response)?;
        Ok(())
    }
    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());
        let response = self
            .signed_request(reqwest::Method::GET, "api/v3/order", params)
            .await?;
        mexc_check_error(&response)?;
        let executed_price = mexc_decimal(&response, "price");
        let execution_fee_cost = self
            .fetch_order_fee_cost(symbol, order_id, executed_price)
            .await
            .ok();
        let returned_id = response
            .get("orderId")
            .and_then(|v| match v {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .unwrap_or_else(|| order_id.to_string());
        Ok(OrderResponse {
            id: returned_id,
            symbol: symbol.to_string(),
            side: match response["side"].as_str() {
                Some("SELL") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: mexc_decimal(&response, "origQty"),
            filled_quantity: mexc_decimal(&response, "executedQty"),
            price: executed_price,
            quoted_price: None,
            execution_fee_cost,
            network_cost: None,
            status: mexc_order_status(response["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }
    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let response = self
            .signed_request(reqwest::Method::GET, "api/v3/account", HashMap::new())
            .await?;
        mexc_check_error(&response)?;
        let mut out = Vec::new();
        if let Some(balances) = response["balances"].as_array() {
            for balance in balances {
                let asset = balance["asset"].as_str().unwrap_or("").to_string();
                if asset.is_empty() {
                    continue;
                }
                out.push(AccountBalance {
                    asset,
                    free: mexc_decimal(balance, "free"),
                    locked: mexc_decimal(balance, "locked"),
                });
            }
        }
        Ok(out)
    }
    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("MEXC leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let limit = limit.unwrap_or(500).clamp(1, 1000);
        let url = format!(
            "{}/api/v3/klines?symbol={}&interval={}&limit={}",
            self.base_url, symbol, mapped, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        // MEXC returns either an error object (`code` != 200) or the candle array directly.
        if response.is_object() {
            mexc_check_error(&response)?;
        }
        let rows = response
            .as_array()
            .ok_or("MEXC klines: expected array")?;
        let interval_ms = Self::interval_millis(interval);

        // Row layout: [open_time, open, high, low, close, volume, close_time, quote_volume].
        Ok(rows
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| {
                let open_time = row.get(0)?.as_i64()?;
                let open = row.get(1)?.as_str()?.parse().ok()?;
                let high = row.get(2)?.as_str()?.parse().ok()?;
                let low = row.get(3)?.as_str()?.parse().ok()?;
                let close = row.get(4)?.as_str()?.parse().ok()?;
                let volume = row.get(5)?.as_str()?.parse().ok()?;
                let close_time = row
                    .get(6)
                    .and_then(|v| v.as_i64())
                    .unwrap_or(open_time + interval_ms);
                Some(Kline {
                    open_time,
                    close_time,
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect())
    }

    /// MEXC's V3 WebSocket is Protocol-Buffers only, so this falls back to
    /// REST polling — same trait surface, no extra dependency, and accurate
    /// enough for the timeframes we trade on.
    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let mapped = Self::map_interval(&timeframe).to_string();
        let interval_ms = Self::interval_millis(&timeframe);
        let poll_secs = std::cmp::max(2, interval_ms / 1000 / 6) as u64;
        let base_url = self.base_url.clone();
        let client = self.client.clone();

        tokio::spawn(async move {
            let mut last_open_time: i64 = 0;
            loop {
                let url = format!(
                    "{}/api/v3/klines?symbol={}&interval={}&limit=2",
                    base_url, symbol, mapped
                );
                if let Ok(resp) = client.get(&url).send().await {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(rows) = json.as_array() {
                            if let Some(row) = rows.last().and_then(|r| r.as_array()) {
                                let open_time = row.get(0).and_then(|v| v.as_i64()).unwrap_or(0);
                                if open_time > last_open_time {
                                    let open = row
                                        .get(1)
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok());
                                    let high = row
                                        .get(2)
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok());
                                    let low = row
                                        .get(3)
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok());
                                    let close = row
                                        .get(4)
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok());
                                    let volume = row
                                        .get(5)
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok());
                                    if let (
                                        Some(open),
                                        Some(high),
                                        Some(low),
                                        Some(close),
                                        Some(volume),
                                    ) = (open, high, low, close, volume)
                                    {
                                        let close_time = row
                                            .get(6)
                                            .and_then(|v| v.as_i64())
                                            .unwrap_or(open_time + interval_ms);
                                        last_open_time = open_time;
                                        let signal = WebSocketSignal {
                                            bot_id,
                                            symbol: symbol.clone(),
                                            timeframe: timeframe.clone(),
                                            kline: Kline {
                                                open_time,
                                                close_time,
                                                open,
                                                high,
                                                low,
                                                close,
                                                volume,
                                            },
                                            broker_type: BrokerType::MEXC,
                                        };
                                        if signal_sender.send(signal).is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(poll_secs)).await;
            }
        });

        Ok(())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> BrokerResult<()> {
        // MEXC's public spot websocket migrated to protobuf-encoded streams,
        // which is too heavyweight to implement here — and the legacy JSON
        // endpoint is being phased out. We poll bookTicker fast enough that
        // the freshness window of the aggregator (≥1s) never invalidates a
        // quote that just arrived. 200ms cadence is 4× tighter than the worst
        // freshness bound.
        let symbol = symbol.to_string();
        let base_url = self.base_url.clone();
        let client = self.client.clone();
        const POLL: Duration = Duration::from_millis(200);

        tokio::spawn(async move {
            loop {
                let url = format!(
                    "{}/api/v3/ticker/bookTicker?symbol={}",
                    base_url, symbol
                );
                if let Ok(resp) = client.get(&url).send().await {
                    if let Ok(json) = resp.json::<Value>().await {
                        let bid = json
                            .get("bidPrice")
                            .and_then(Value::as_str)
                            .and_then(|v| Decimal::from_str(v).ok());
                        let ask = json
                            .get("askPrice")
                            .and_then(Value::as_str)
                            .and_then(|v| Decimal::from_str(v).ok());
                        let bid_size = json
                            .get("bidQty")
                            .and_then(Value::as_str)
                            .and_then(|v| Decimal::from_str(v).ok())
                            .unwrap_or(Decimal::ONE);
                        let ask_size = json
                            .get("askQty")
                            .and_then(Value::as_str)
                            .and_then(|v| Decimal::from_str(v).ok())
                            .unwrap_or(Decimal::ONE);
                        if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                            let signal = QuoteSignal {
                                symbol: symbol.clone(),
                                bid_price,
                                ask_price,
                                bid_size,
                                ask_size,
                                timestamp: chrono::Utc::now(),
                                broker_type: BrokerType::MEXC,
                            };
                            if signal_sender.send(signal).is_err() {
                                return;
                            }
                        }
                    }
                }
                tokio::time::sleep(POLL).await;
            }
        });

        Ok(())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
