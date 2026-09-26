use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use crate::brokers::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

/// Pull a string-encoded numeric field out of a JSON object and parse it. Returns
/// `None` if the field is missing or not a string — callers decide whether that
/// is an error or should fall back to zero.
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
            return Err(format!("Binance Spot error {code}: {msg}").into());
        }
    }
    Ok(())
}

/// Extract Binance's `orderId` field as a string regardless of whether the
/// venue sent it as a number or a string. Returns `None` on missing/invalid
/// so the caller can surface the actual rejection reason instead of the
/// literal `"null"` string that `Value::to_string()` would produce.
fn binance_order_id(value: &Value, key: &str) -> Option<String> {
    match value.get(key)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Map Binance's `status` field (shared by spot and futures) to the broker
/// trait's `OrderStatus`. This mapping is LOAD-BEARING for live trading:
/// `settle_ioc_or_market_order` keeps polling until it sees a definitive
/// status and, when it never does, CANCELS the order and records the trade as
/// FAILED — so a broker that reports every order as `New` (the old hardcoded
/// value) makes the engine cancel-and-drop orders that actually filled: money
/// moved, ledger says nothing did, and the strategy re-fires from a state it
/// isn't in.
///
/// A missing/unknown status falls back to executed-vs-original quantity
/// (`filled >= orig` on a real order can only mean Filled), then to `New` —
/// "keep polling" is the only safe reading of a status we can't interpret.
pub(crate) fn binance_order_status(
    response: &Value,
    filled_quantity: Decimal,
    orig_quantity: Decimal,
) -> OrderStatus {
    match response.get("status").and_then(Value::as_str) {
        Some("NEW") | Some("PENDING_NEW") => OrderStatus::New,
        Some("PARTIALLY_FILLED") => OrderStatus::PartiallyFilled,
        Some("FILLED") => OrderStatus::Filled,
        Some("CANCELED") | Some("PENDING_CANCEL") => OrderStatus::Canceled,
        Some("REJECTED") => OrderStatus::Rejected,
        // EXPIRED_IN_MATCH is futures' self-trade-prevention expiry.
        Some("EXPIRED") | Some("EXPIRED_IN_MATCH") => OrderStatus::Expired,
        _ => {
            if orig_quantity > Decimal::ZERO && filled_quantity >= orig_quantity {
                OrderStatus::Filled
            } else if filled_quantity > Decimal::ZERO {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::New
            }
        }
    }
}

/// Average fill price for a spot order. Spot payloads report `price: "0"` on
/// MARKET orders; the truthful executed price is cummulativeQuoteQty divided
/// by executedQty (exactly how futures' `avgPrice` is derived). Falls back to
/// the literal `price` field for unfilled/limit orders.
fn spot_average_fill_price(response: &Value, filled_quantity: Decimal) -> Decimal {
    let quote = parse_str_field(response, "cummulativeQuoteQty").unwrap_or(Decimal::ZERO);
    if filled_quantity > Decimal::ZERO && quote > Decimal::ZERO {
        return quote / filled_quantity;
    }
    parse_str_field(response, "price").unwrap_or(Decimal::ZERO)
}

/// Process-global cache of parsed exchange-info filters. Broker instances are
/// built fresh per order (see `create_broker_for_bot` / `load_bot_and_broker`),
/// so an instance-level cache would never hit — the cache MUST be global. Keyed
/// by `"<venue>:<symbol>"` (e.g. `"spot:BTCUSDT"`). Entries live for
/// `FILTER_CACHE_TTL`; venue filters change rarely, so an hour is safe and
/// keeps the order path off the exchangeInfo endpoint on the hot path.
static FILTER_CACHE: std::sync::OnceLock<
    std::sync::RwLock<std::collections::HashMap<String, (crate::brokers::traits::SymbolFilters, std::time::Instant)>>,
> = std::sync::OnceLock::new();

const FILTER_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

fn filter_cache(
) -> &'static std::sync::RwLock<std::collections::HashMap<String, (crate::brokers::traits::SymbolFilters, std::time::Instant)>>
{
    FILTER_CACHE.get_or_init(|| std::sync::RwLock::new(std::collections::HashMap::new()))
}

/// Look up a fresh cached filter set for `key`, or `None` if absent/expired.
pub(crate) fn cached_symbol_filters(key: &str) -> Option<crate::brokers::traits::SymbolFilters> {
    let guard = filter_cache().read().ok()?;
    let (filters, stored_at) = guard.get(key)?;
    if stored_at.elapsed() < FILTER_CACHE_TTL {
        Some(filters.clone())
    } else {
        None
    }
}

/// Store a parsed filter set for `key` with the current timestamp.
pub(crate) fn store_symbol_filters(key: &str, filters: crate::brokers::traits::SymbolFilters) {
    if let Ok(mut guard) = filter_cache().write() {
        guard.insert(key.to_string(), (filters, std::time::Instant::now()));
    }
}

/// Parse a Binance `filters` array (shared shape across spot and futures) into
/// the trait's `SymbolFilters`. Reads LOT_SIZE (stepSize/minQty), the market
/// variant MARKET_LOT_SIZE when present (market orders use it and its step can
/// differ), NOTIONAL/MIN_NOTIONAL (minNotional/notional), and PRICE_FILTER
/// (tickSize). A missing filter leaves its field `None` — not enforced.
pub(crate) fn parse_binance_filters(filters: &[Value]) -> crate::brokers::traits::SymbolFilters {
    let mut out = crate::brokers::traits::SymbolFilters::default();
    for f in filters {
        let kind = f.get("filterType").and_then(Value::as_str).unwrap_or("");
        match kind {
            "LOT_SIZE" => {
                out.step_size = parse_str_field(f, "stepSize").filter(|d| *d > Decimal::ZERO);
                out.min_qty = parse_str_field(f, "minQty").filter(|d| *d > Decimal::ZERO);
            }
            // Market orders are bound by MARKET_LOT_SIZE when the venue sets a
            // distinct step for them; prefer it over LOT_SIZE for the step.
            "MARKET_LOT_SIZE" => {
                if let Some(step) = parse_str_field(f, "stepSize").filter(|d| *d > Decimal::ZERO) {
                    out.step_size = Some(step);
                }
            }
            "MIN_NOTIONAL" | "NOTIONAL" => {
                out.min_notional = parse_str_field(f, "minNotional")
                    .or_else(|| parse_str_field(f, "notional"))
                    .filter(|d| *d > Decimal::ZERO);
            }
            "PRICE_FILTER" => {
                out.tick_size = parse_str_field(f, "tickSize").filter(|d| *d > Decimal::ZERO);
            }
            _ => {}
        }
    }
    out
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

pub struct BinanceSpotBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    ws_api_url: String,
    order_ws: Arc<Mutex<Option<WebSocketStream<MaybeTlsStream<TcpStream>>>>>,
}

impl BinanceSpotBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.binance.com".to_string(),
            ws_api_url: "wss://ws-api.binance.com:443/ws-api/v3".to_string(),
            order_ws: Arc::new(Mutex::new(None)),
        }
    }

    pub fn new_testnet(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://testnet.binance.vision".to_string(),
            ws_api_url: "wss://ws-api.testnet.binance.vision/ws-api/v3".to_string(),
            order_ws: Arc::new(Mutex::new(None)),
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

        let url = format!("{}/api/v3/{}", self.base_url, endpoint);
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
            "{}/api/v3/{}?{}&signature={}",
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
        let response = self.signed_get("myTrades", &mut params).await?;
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

    async fn fills_fee_cost(&self, fills: &[Value], symbol: &str, executed_price: Decimal) -> BrokerResult<Decimal> {
        let mut total = Decimal::ZERO;
        for fill in fills {
            let commission = parse_str_field(fill, "commission").unwrap_or(Decimal::ZERO);
            let commission_asset = fill
                .get("commissionAsset")
                .and_then(Value::as_str)
                .unwrap_or("");
            total += self
                .convert_fee_asset_to_quote(commission, commission_asset, symbol, executed_price)
                .await?;
        }
        Ok(total)
    }

    fn signed_query_string(&self, params: &[(String, String)]) -> String {
        let query_string = params
            .iter()
            .map(|(key, value)| format!("{}={}", key, value))
            .collect::<Vec<_>>()
            .join("&");
        let signature = self.generate_signature(&query_string);
        format!("{}&signature={}", query_string, signature)
    }

    async fn websocket_order_place(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let timestamp = chrono::Utc::now().timestamp_millis();
        let request_id = format!("{}-{}", order.symbol, timestamp);
        let side = match order.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        };

        let mut params = vec![
            ("apiKey".to_string(), self.api_key.clone()),
            ("newOrderRespType".to_string(), "ACK".to_string()),
            (
                "price".to_string(),
                order.price.unwrap_or(Decimal::ZERO).to_string(),
            ),
            ("quantity".to_string(), order.quantity.to_string()),
            ("recvWindow".to_string(), "1000".to_string()),
            ("side".to_string(), side.to_string()),
            ("symbol".to_string(), order.symbol.clone()),
            ("timeInForce".to_string(), "IOC".to_string()),
            ("timestamp".to_string(), timestamp.to_string()),
            ("type".to_string(), "LIMIT".to_string()),
        ];
        params.sort_by(|left, right| left.0.cmp(&right.0));

        let signed_params = self.signed_query_string(&params);
        let mut payload_params = serde_json::Map::new();
        for (key, value) in signed_params
            .split('&')
            .filter_map(|item| item.split_once('='))
        {
            payload_params.insert(key.to_string(), Value::String(value.to_string()));
        }

        let payload = json!({
            "id": request_id,
            "method": "order.place",
            "params": payload_params,
        });

        let mut guard = self.order_ws.lock().await;
        if guard.is_none() {
            let (stream, _) = connect_async(&self.ws_api_url).await?;
            *guard = Some(stream);
        }

        let ws = guard.as_mut().ok_or("missing Binance order websocket")?;
        if let Err(error) = ws.send(Message::Text(payload.to_string().into())).await {
            *guard = None;
            return Err(error.into());
        }

        while let Some(message) = ws.next().await {
            let text = match message {
                Ok(Message::Text(text)) => text,
                Ok(Message::Ping(payload)) => {
                    ws.send(Message::Pong(payload)).await?;
                    continue;
                }
                Ok(Message::Close(_)) => {
                    *guard = None;
                    return Err("Binance order websocket closed".into());
                }
                Ok(_) => continue,
                Err(error) => {
                    *guard = None;
                    return Err(error.into());
                }
            };

            let response: Value = serde_json::from_str(&text)?;
            if response["id"].as_str() != Some(&request_id) {
                continue;
            }

            let status = response["status"].as_i64().unwrap_or_default();
            if status != 200 {
                return Err(format!("Binance WebSocket order failed: {}", response).into());
            }

            let result = &response["result"];
            let order_id = binance_order_id(result, "orderId").ok_or_else(|| {
                let msg = result
                    .get("msg")
                    .and_then(Value::as_str)
                    .or_else(|| response.get("msg").and_then(Value::as_str))
                    .unwrap_or("missing orderId");
                format!("Binance Spot WS place_order: {msg}")
            })?;
            let filled_quantity =
                parse_str_field(result, "executedQty").unwrap_or(Decimal::ZERO);
            return Ok(OrderResponse {
                id: order_id,
                symbol: order.symbol,
                side: order.side,
                quantity: order.quantity,
                filled_quantity,
                price: order.price.unwrap_or(Decimal::ZERO),
                quoted_price: None,
                execution_fee_cost: None,
                network_cost: None,
                status: binance_order_status(result, filled_quantity, order.quantity),
                created_at: chrono::Utc::now(),
            });
        }

        *guard = None;
        Err("Binance order websocket ended".into())
    }
}

#[async_trait]
impl Broker for BinanceSpotBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::BinanceSpot
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v3/exchangeInfo", self.base_url);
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
            "{}/api/v3/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;

        // bookTicker returns {symbol, bidPrice, bidQty, askPrice, askQty} —
        // there is no `price` field. Use mid-of-book as a reference price so
        // callers don't get a panic and don't get a silent zero either.
        let bid_price: Decimal = response
            .get("bidPrice")
            .and_then(Value::as_str)
            .ok_or("Binance bookTicker: missing bidPrice")?
            .parse()?;
        let ask_price: Decimal = response
            .get("askPrice")
            .and_then(Value::as_str)
            .ok_or("Binance bookTicker: missing askPrice")?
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
                OrderType::Stop => "STOP_LOSS".to_string(),
                OrderType::StopLimit => "STOP_LOSS_LIMIT".to_string(),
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

        if matches!(order.order_type, OrderType::Limit | OrderType::StopLimit) {
            params.insert(
                "timeInForce".to_string(),
                match order.time_in_force.unwrap_or(TimeInForce::GTC) {
                    TimeInForce::GTC => "GTC".to_string(),
                    TimeInForce::IOC => "IOC".to_string(),
                    TimeInForce::FOK => "FOK".to_string(),
                },
            );
        }

        let response = self.signed_request("order", &mut params).await?;
        binance_check_error(&response)?;

        let order_id = binance_order_id(&response, "orderId").ok_or_else(|| {
            let msg = response
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("missing orderId");
            format!("Binance Spot place_order: {msg}")
        })?;

        let filled_quantity = parse_str_field(&response, "executedQty").unwrap_or(Decimal::ZERO);
        // Spot MARKET orders carry `price: "0"` — the real average fill price
        // is cummulativeQuoteQty / executedQty. Recording 0 here made
        // `record_bot_trade` silently drop the fill from trading_history.
        let executed_price = spot_average_fill_price(&response, filled_quantity);
        let execution_fee_cost = match response.get("fills").and_then(Value::as_array) {
            Some(fills) => self.fills_fee_cost(fills, &order.symbol, executed_price).await.ok(),
            None => None,
        };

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
            status: binance_order_status(&response, filled_quantity, order.quantity),
            created_at: chrono::Utc::now(),
        })
    }

    async fn place_order_fast(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let is_fast_ioc_limit = matches!(order.order_type, OrderType::Limit)
            && matches!(order.time_in_force, Some(TimeInForce::IOC))
            && order.price.is_some();

        if is_fast_ioc_limit {
            match self.websocket_order_place(order.clone()).await {
                Ok(response) => return Ok(response),
                Err(_) => {}
            }
        }

        self.place_order(order).await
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

        let filled_quantity = parse_str_field(&response, "executedQty").unwrap_or(Decimal::ZERO);
        let executed_price = spot_average_fill_price(&response, filled_quantity);
        let execution_fee_cost = self
            .fetch_order_fee_cost(symbol, order_id, executed_price)
            .await
            .ok();
        let orig_quantity = parse_str_field(&response, "origQty")
            .ok_or("Binance get_order: missing origQty")?;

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
            status: binance_order_status(&response, filled_quantity, orig_quantity),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_order_by_client_id(&self, symbol: &str, client_order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("origClientOrderId".to_string(), client_order_id.to_string());

        let response = self.signed_request("order", &mut params).await?;
        binance_check_error(&response)?;

        let venue_order_id = binance_order_id(&response, "orderId").unwrap_or_default();
        let side = match response.get("side").and_then(Value::as_str).unwrap_or("BUY") {
            "SELL" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let filled_quantity = parse_str_field(&response, "executedQty").unwrap_or(Decimal::ZERO);
        let executed_price = spot_average_fill_price(&response, filled_quantity);
        let execution_fee_cost = self
            .fetch_order_fee_cost(symbol, &venue_order_id, executed_price)
            .await
            .ok();
        let orig_quantity = parse_str_field(&response, "origQty")
            .ok_or("Binance get_order_by_client_id: missing origQty")?;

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
            status: binance_order_status(&response, filled_quantity, orig_quantity),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_symbol_filters(&self, symbol: &str) -> BrokerResult<Option<crate::brokers::traits::SymbolFilters>> {
        let key = format!("spot:{symbol}");
        if let Some(cached) = cached_symbol_filters(&key) {
            return Ok(Some(cached));
        }
        // Per-symbol exchangeInfo keeps the payload tiny vs. the full dump.
        let url = format!("{}/api/v3/exchangeInfo?symbol={}", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        let filters = response
            .get("symbols")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|s| s.get("filters"))
            .and_then(Value::as_array)
            .map(|f| parse_binance_filters(f));
        match filters {
            Some(filters) => {
                store_symbol_filters(&key, filters.clone());
                Ok(Some(filters))
            }
            None => Ok(None),
        }
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let mut params = HashMap::new();
        let response = self.signed_request("account", &mut params).await?;

        let balances = response
            .get("balances")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|balance| {
                        let asset = balance.get("asset").and_then(Value::as_str)?.to_string();
                        Some(AccountBalance {
                            asset,
                            free: parse_str_field(balance, "free").unwrap_or(Decimal::ZERO),
                            locked: parse_str_field(balance, "locked").unwrap_or(Decimal::ZERO),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        // Spot trading doesn't have positions
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("Leverage not supported in spot trading".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let limit = limit.unwrap_or(500);
        let url = format!(
            "{}/api/v3/klines?symbol={}&interval={}&limit={}",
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
        let ws_url = format!("wss://stream.binance.com:9443/ws/{}", stream_name);

        println!(
            "🔗 Starting Binance Spot WebSocket for {} on {} (bot: {})",
            symbol, timeframe, bot_id
        );

        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    tracing::info!(%bot_id, "binance_spot kline stream stopped: no subscribers");
                    return;
                }
                match connect_with_retry_binance(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to Binance Spot WebSocket: {}", stream_name);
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
                                        tracing::info!(%bot_id, "binance_spot kline stream stopped: no subscribers");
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
                                                            broker_type: BrokerType::BinanceSpot,
                                                        };

                                                        if signal_sender.send(signal).is_err() {
                                                            tracing::warn!(%bot_id, "binance_spot kline signal_sender closed");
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

                        println!("🔄 Reconnecting Binance Spot WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Binance Spot WebSocket: {}", e);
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
        let ws_url = format!("wss://stream.binance.com:9443/ws/{}", stream_name);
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
                                                        broker_type: BrokerType::BinanceSpot,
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
        println!("Stopping Binance Spot WebSocket for bot {}", bot_id);
        // In real implementation, close the WebSocket connection
        Ok(())
    }
}
