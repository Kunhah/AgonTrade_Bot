//! BloFin — USDT-margined perpetual swaps (`instType: SWAP`, `BTC-USDT` form).
//!
//! The transport resembles OKX, but three details differ and each one silently
//! breaks the venue if copied from the OKX adapter:
//!
//! 1. **Sizing is in CONTRACTS.** `BTC-USDT` is 0.001 BTC per contract, so a
//!    0.5 BTC order is `size: "500"`. The engine, risk caps, PnL, and every
//!    other broker here speak base units, so this adapter converts at its edge:
//!    base → contracts on submit, contracts → base on read. `get_symbol_filters`
//!    reports the venue's lot/min already converted to BASE units, so
//!    `normalize_quantity` keeps working untouched.
//! 2. **The signature base64-encodes the HEX STRING**, not the raw HMAC digest,
//!    and mixes a per-request nonce into the prehash. See [`BloFinBroker::sign`].
//! 3. **The prehash puts the path FIRST** (`path+method+timestamp+nonce+body`),
//!    where OKX puts the timestamp first.
//!
//! BloFin has no spot market, so `contract_type` is ignored — every order is a
//! perp, matching how the Bitget (perps-only) adapter behaves. The venue also
//! lists 14 *inverse* contracts (`BTC-USD`, settled in BTC) whose sizing is
//! denominated in USD rather than base units; those are filtered out of
//! `get_symbols` and rejected at submit rather than mis-sized.

use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use crate::brokers::websocket_manager::connect_with_retry;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const LIVE_REST: &str = "https://openapi.blofin.com";
const DEMO_REST: &str = "https://demo-trading-openapi.blofin.com";
const LIVE_WS: &str = "wss://openapi.blofin.com";
const DEMO_WS: &str = "wss://demo-trading-openapi.blofin.com";

/// BloFin's `/market/candles` serves up to 1440 rows. The engine seeds long
/// moving averages (an MA-800 needs >800 bars) so the ceiling is kept high
/// rather than clamped to the usual 100.
const MAX_KLINE_LIMIT: u32 = 1440;

/// Per-instrument contract metadata, the conversion table between the engine's
/// base units and BloFin's contracts.
#[derive(Debug, Clone)]
struct Instrument {
    /// Base-asset units per contract (`contractValue`): 0.001 BTC for BTC-USDT.
    contract_value: Decimal,
    /// Order-size increment, in CONTRACTS.
    lot_size: Decimal,
    /// Minimum order size, in CONTRACTS.
    min_size: Decimal,
    /// Price increment, in quote terms (already base-unit agnostic).
    tick_size: Decimal,
    /// False for inverse (coin-margined) contracts, which this adapter refuses.
    is_linear: bool,
}

/// Instrument metadata changes rarely; cache it for an hour. Broker instances
/// are cheap and short-lived, so per the `get_symbol_filters` contract the cache
/// must be process-global rather than a struct field.
static INSTRUMENT_CACHE: std::sync::OnceLock<
    std::sync::RwLock<std::collections::HashMap<String, (Instrument, std::time::Instant)>>,
> = std::sync::OnceLock::new();

const INSTRUMENT_CACHE_TTL: Duration = Duration::from_secs(3600);

fn instrument_cache()
-> &'static std::sync::RwLock<std::collections::HashMap<String, (Instrument, std::time::Instant)>> {
    INSTRUMENT_CACHE.get_or_init(|| std::sync::RwLock::new(std::collections::HashMap::new()))
}

pub struct BloFinBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
    ws_host: String,
    /// Demo and live publish different instrument universes, so cache keys are
    /// namespaced by environment to stop one leaking into the other.
    env_tag: &'static str,
}

impl BloFinBroker {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: LIVE_REST.to_string(),
            ws_host: LIVE_WS.to_string(),
            env_tag: "live",
        }
    }

    /// BloFin demo trading is a separate host (unlike OKX, which flags demo with
    /// a header on the production host).
    pub fn new_demo(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: DEMO_REST.to_string(),
            ws_host: DEMO_WS.to_string(),
            env_tag: "demo",
        }
    }

    /// `ACCESS-SIGN` = base64(ASCII-hex(HMAC-SHA256(path+method+timestamp+nonce+body))).
    ///
    /// The double encoding is deliberate on BloFin's side and is the single
    /// easiest thing to get wrong: base64-ing the raw 32-byte digest (what OKX
    /// and Bitget do) yields a well-formed but always-rejected signature.
    fn sign(&self, path: &str, method: &str, timestamp: &str, nonce: &str, body: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;

        let prehash = format!("{path}{method}{timestamp}{nonce}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .expect("HMAC accepts keys of any length");
        mac.update(prehash.as_bytes());
        let hex_digest = hex::encode(mac.finalize().into_bytes());
        general_purpose::STANDARD.encode(hex_digest.as_bytes())
    }

    fn auth_headers(
        &self,
        request: reqwest::RequestBuilder,
        path: &str,
        method: &str,
        body: &str,
    ) -> reqwest::RequestBuilder {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let nonce = Uuid::new_v4().to_string();
        let signature = self.sign(path, method, &timestamp, &nonce, body);
        request
            .header("ACCESS-KEY", &self.api_key)
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-TIMESTAMP", timestamp)
            .header("ACCESS-NONCE", nonce)
            .header("ACCESS-PASSPHRASE", &self.passphrase)
    }

    async fn signed_get(&self, path: &str) -> BrokerResult<Value> {
        let request = self.client.get(format!("{}{}", self.base_url, path));
        let request = self.auth_headers(request, path, "GET", "");
        let response: Value = request.send().await?.json().await?;
        blofin_check_code(&response)?;
        Ok(response)
    }

    async fn signed_post(&self, path: &str, body: &Value) -> BrokerResult<Value> {
        // The signed body and the transmitted body must be byte-identical, so
        // serialize once and reuse the string for both.
        let body_str = body.to_string();
        let request = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .header("Content-Type", "application/json")
            .body(body_str.clone());
        let request = self.auth_headers(request, path, "POST", &body_str);
        let response: Value = request.send().await?.json().await?;
        blofin_check_code(&response)?;
        Ok(response)
    }

    /// Fetch (and cache) contract metadata for every live instrument.
    ///
    /// `/market/instruments` returns all ~510 instruments in one small payload
    /// and this lands on the order path, so warm the whole venue in one pass
    /// rather than paying a fetch per new symbol.
    async fn instrument(&self, inst_id: &str) -> BrokerResult<Instrument> {
        let key = format!("{}:{inst_id}", self.env_tag);
        if let Some(cached) = self.cached_instrument(&key) {
            return Ok(cached);
        }

        let url = format!("{}/api/v1/market/instruments", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let rows = response["data"]
            .as_array()
            .ok_or("BloFin instruments: missing data")?;

        let mut requested = None;
        for row in rows {
            let Some(id) = row.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(parsed) = parse_instrument(row) else {
                continue;
            };
            if id == inst_id {
                requested = Some(parsed.clone());
            }
            if let Ok(mut guard) = instrument_cache().write() {
                guard.insert(
                    format!("{}:{id}", self.env_tag),
                    (parsed, std::time::Instant::now()),
                );
            }
        }

        requested.ok_or_else(|| format!("BloFin: unknown instrument '{inst_id}'").into())
    }

    fn cached_instrument(&self, key: &str) -> Option<Instrument> {
        let guard = instrument_cache().read().ok()?;
        let (instrument, stored_at) = guard.get(key)?;
        (stored_at.elapsed() < INSTRUMENT_CACHE_TTL).then(|| instrument.clone())
    }

    /// Resolve an instrument and refuse the inverse (coin-margined) ones, whose
    /// `contractValue` is denominated in USD rather than the base asset. Sizing
    /// them with the linear formula would be silently and badly wrong.
    async fn linear_instrument(&self, inst_id: &str) -> BrokerResult<Instrument> {
        let instrument = self.instrument(inst_id).await?;
        if !instrument.is_linear {
            return Err(format!(
                "BloFin: '{inst_id}' is an inverse (coin-margined) contract, which this \
                 integration does not support. Use the USDT-margined pair instead."
            )
            .into());
        }
        Ok(instrument)
    }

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
            "8h" => "8H",
            "12h" => "12H",
            "1d" => "1D",
            "3d" => "3D",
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
            "8h" => 28_800_000,
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            "3d" => 259_200_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }
}

/// BloFin reports failures at two layers, exactly like OKX: a transport-level
/// `code` and a per-item `data[i].code`. A rejected order can arrive as
/// top-level `code: "0"` with an inner non-zero code, so both must be checked or
/// a rejection reads as a success.
fn blofin_check_code(response: &Value) -> BrokerResult<()> {
    let Some(code) = response.get("code").and_then(Value::as_str) else {
        return Err("BloFin response missing code".into());
    };
    if code != "0" {
        let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
        return Err(format!("BloFin error {code}: {msg}").trim().into());
    }

    // `data` is an object on some endpoints and an array on others; the
    // per-item code only exists on the array form.
    if let Some(item) = response.get("data").and_then(Value::as_array).and_then(|d| d.first()) {
        if let Some(item_code) = item.get("code").and_then(Value::as_str) {
            if !item_code.is_empty() && item_code != "0" {
                let msg = item.get("msg").and_then(Value::as_str).unwrap_or("");
                return Err(format!("BloFin item rejected (code={item_code}): {msg}")
                    .trim()
                    .into());
            }
        }
    }
    Ok(())
}

fn parse_instrument(row: &Value) -> Option<Instrument> {
    // Only live instruments are tradable; a delisted one would parse fine and
    // then reject every order.
    if row.get("state").and_then(Value::as_str) != Some("live") {
        return None;
    }
    let contract_value = blofin_decimal(row, "contractValue");
    if contract_value <= Decimal::ZERO {
        return None;
    }
    Some(Instrument {
        contract_value,
        lot_size: blofin_decimal(row, "lotSize"),
        min_size: blofin_decimal(row, "minSize"),
        tick_size: blofin_decimal(row, "tickSize"),
        is_linear: row.get("contractType").and_then(Value::as_str) == Some("linear"),
    })
}

fn blofin_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn blofin_order_status(text: &str) -> OrderStatus {
    match text {
        "live" | "pending" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        _ => OrderStatus::Rejected,
    }
}

/// Convert an engine base-unit quantity into BloFin contracts, snapped DOWN to
/// the venue's lot size.
///
/// Rounding down mirrors `normalize_quantity`: rounding up could overshoot the
/// available balance. Returns an error rather than a zero-size order when the
/// quantity is too small to express.
fn base_to_contracts(quantity: Decimal, instrument: &Instrument) -> BrokerResult<Decimal> {
    if instrument.contract_value <= Decimal::ZERO {
        return Err("BloFin: instrument has no contract value".into());
    }
    let raw = quantity / instrument.contract_value;

    let mut contracts = raw;
    if instrument.lot_size > Decimal::ZERO {
        let lots = (raw / instrument.lot_size).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        contracts = (lots * instrument.lot_size)
            .round_dp_with_strategy(instrument.lot_size.scale(), RoundingStrategy::ToZero);
    }

    if contracts <= Decimal::ZERO {
        return Err(format!(
            "BloFin: quantity {quantity} is smaller than one lot ({} base units)",
            instrument.lot_size * instrument.contract_value
        )
        .into());
    }
    if instrument.min_size > Decimal::ZERO && contracts < instrument.min_size {
        return Err(format!(
            "BloFin: quantity {quantity} is below the venue minimum of {} base units",
            instrument.min_size * instrument.contract_value
        )
        .into());
    }
    Ok(contracts)
}

/// Convert a BloFin contract count back into engine base units.
fn contracts_to_base(contracts: Decimal, instrument: &Instrument) -> Decimal {
    contracts * instrument.contract_value
}

#[async_trait]
impl Broker for BloFinBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::BloFin
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v1/market/instruments", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            // Inverse contracts are excluded: the rest of this integration
            // assumes linear USDT-margined sizing.
            .filter(|row| row.get("contractType").and_then(Value::as_str) == Some("linear"))
            .filter(|row| row.get("state").and_then(Value::as_str) == Some("live"))
            .filter_map(|row| row.get("instId").and_then(Value::as_str).map(str::to_string))
            .collect())
    }

    /// Filters are reported in BASE units so the engine's `normalize_quantity`
    /// keeps its base-unit contract; the contracts conversion happens later, in
    /// `place_order`.
    async fn get_symbol_filters(&self, symbol: &str) -> BrokerResult<Option<SymbolFilters>> {
        let instrument = self.instrument(symbol).await?;
        if !instrument.is_linear {
            return Ok(None);
        }
        Ok(Some(SymbolFilters {
            step_size: (instrument.lot_size > Decimal::ZERO)
                .then(|| instrument.lot_size * instrument.contract_value),
            min_qty: (instrument.min_size > Decimal::ZERO)
                .then(|| instrument.min_size * instrument.contract_value),
            // BloFin publishes no minimum notional.
            min_notional: None,
            tick_size: (instrument.tick_size > Decimal::ZERO).then_some(instrument.tick_size),
        }))
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/api/v1/market/tickers?instId={symbol}", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let ticker = response
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .ok_or_else(|| format!("BloFin ticker: no data for instId={symbol}"))?;

        // Note the field names are `bidPrice`/`askPrice`, not OKX's `bidPx`/`askPx`.
        let price = blofin_decimal(ticker, "last");
        let bid_price = blofin_decimal(ticker, "bidPrice");
        let ask_price = blofin_decimal(ticker, "askPrice");
        if price <= Decimal::ZERO {
            return Err(format!("BloFin ticker: missing last price for {symbol}").into());
        }
        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price,
            ask_price,
            // `vol24h` counts CONTRACTS; `volCurrency24h` is the same volume in
            // base units, which is what every other broker reports here.
            volume: blofin_decimal(ticker, "volCurrency24h"),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        // `contract_type` is ignored: BloFin lists no spot market, so every
        // order is a perp (same treatment as the Bitget adapter).
        let instrument = self.linear_instrument(&order.symbol).await?;
        let contracts = base_to_contracts(order.quantity, &instrument)?;

        if matches!(order.order_type, OrderType::Stop | OrderType::StopLimit) {
            return Err(
                "BloFin: stop orders are not wired for this venue; attach TP/SL to the position \
                 instead"
                    .into(),
            );
        }

        // Time-in-force is folded into `orderType` on BloFin. This matters: the
        // engine's max-slippage path submits Limit+IOC, and mapping that to a
        // plain "limit" would rest the order on the book instead of crossing,
        // silently defeating the slippage cap.
        let order_type = match (order.order_type, order.time_in_force.as_ref()) {
            (OrderType::Market, _) => "market",
            (OrderType::Limit, Some(TimeInForce::IOC)) => "ioc",
            (OrderType::Limit, Some(TimeInForce::FOK)) => "fok",
            (OrderType::Limit, _) => "limit",
            (OrderType::Stop | OrderType::StopLimit, _) => unreachable!("rejected above"),
        };

        let margin_mode = match order.margin_mode {
            Some(MarginMode::Isolated) => "isolated",
            _ => "cross",
        };

        let mut body = json!({
            "instId": order.symbol,
            "marginMode": margin_mode,
            // One-way (net) mode. Hedge mode would need an explicit
            // long/short, which an OrderRequest carries no intent to derive:
            // a "sell" could close a long or open a short. The venue rejects
            // this field if the account is in hedge mode, which surfaces as a
            // loud error rather than a mis-routed position.
            "positionSide": "net",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "orderType": order_type,
            "size": contracts.normalize().to_string(),
        });
        if order.order_type.requires_price() {
            let price = order
                .price
                .ok_or("BloFin: limit orders require a price")?;
            body["price"] = json!(price.normalize().to_string());
        }
        if let Some(client_id) = order.client_order_id.as_ref() {
            body["clientOrderId"] = json!(client_id);
        }

        let response = self.signed_post("/api/v1/trade/order", &body).await?;
        let order_id = response["data"][0]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("BloFin place_order ack had empty orderId".into());
        }

        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            // Report the base-unit quantity actually sent, which may be less
            // than requested after snapping down to the lot size.
            quantity: contracts_to_base(contracts, &instrument),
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
        let body = json!({ "instId": symbol, "orderId": order_id });
        self.signed_post("/api/v1/trade/cancel-order", &body).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        self.order_detail(symbol, &format!("orderId={order_id}"))
            .await
    }

    async fn get_order_by_client_id(
        &self,
        symbol: &str,
        client_order_id: &str,
    ) -> BrokerResult<OrderResponse> {
        self.order_detail(symbol, &format!("clientOrderId={client_order_id}"))
            .await
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let response = self
            .signed_get("/api/v1/asset/balances?accountType=futures")
            .await?;
        let mut out = Vec::new();
        for row in response["data"].as_array().unwrap_or(&vec![]) {
            let asset = row
                .get("currency")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if asset.is_empty() {
                continue;
            }
            out.push(AccountBalance {
                asset,
                free: blofin_decimal(row, "available"),
                locked: blofin_decimal(row, "frozen"),
            });
        }
        Ok(out)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        let response = self.signed_get("/api/v1/trade/positions").await?;
        let mut out = Vec::new();
        for row in response["data"].as_array().unwrap_or(&vec![]) {
            let Some(symbol) = row.get("instId").and_then(Value::as_str) else {
                continue;
            };
            // `positions` is a SIGNED contract count: negative means short.
            let signed_contracts = blofin_decimal(row, "positions");
            if signed_contracts.is_zero() {
                continue;
            }
            let Ok(instrument) = self.instrument(symbol).await else {
                continue;
            };

            // The trait is explicit that `size` is a non-negative magnitude and
            // `side` is the only source of sign.
            let side = if signed_contracts.is_sign_negative() {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            out.push(Position {
                symbol: symbol.to_string(),
                side,
                size: contracts_to_base(signed_contracts.abs(), &instrument),
                entry_price: blofin_decimal(row, "averagePrice"),
                mark_price: blofin_decimal(row, "markPrice"),
                unrealized_pnl: blofin_decimal(row, "unrealizedPnl"),
                leverage: row
                    .get("leverage")
                    .and_then(Value::as_str)
                    .and_then(|raw| raw.parse::<u32>().ok()),
            });
        }
        Ok(out)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let body = json!({
            "instId": symbol,
            "leverage": leverage.to_string(),
            "marginMode": "cross",
        });
        self.signed_post("/api/v1/account/set-leverage", &body)
            .await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, margin_mode: MarginMode) -> BrokerResult<()> {
        // BloFin has no standalone margin-mode endpoint; the mode is carried on
        // each order and on set-leverage. Re-assert it here against the
        // instrument's current leverage so the setting is not silently dropped.
        let positions = self.signed_get("/api/v1/trade/positions").await?;
        let leverage = positions["data"]
            .as_array()
            .and_then(|rows| {
                rows.iter()
                    .find(|row| row.get("instId").and_then(Value::as_str) == Some(symbol))
            })
            .and_then(|row| row.get("leverage").and_then(Value::as_str))
            .unwrap_or("1")
            .to_string();
        let body = json!({
            "instId": symbol,
            "leverage": leverage,
            "marginMode": margin_mode.as_str(),
        });
        self.signed_post("/api/v1/account/set-leverage", &body)
            .await?;
        Ok(())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let bar = Self::map_interval(interval);
        let limit = limit.unwrap_or(100).clamp(1, MAX_KLINE_LIMIT);
        let url = format!(
            "{}/api/v1/market/candles?instId={symbol}&bar={bar}&limit={limit}",
            self.base_url
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let data = response["data"]
            .as_array()
            .ok_or("BloFin klines: missing data")?;
        let interval_ms = Self::interval_millis(interval);

        let mut klines: Vec<Kline> = data
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| parse_candle(row, interval_ms))
            .collect();
        // BloFin returns newest-first; the engine wants chronological order.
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
        let ws_url = format!("{}/ws/public", self.ws_host);
        let channel = format!("candle{}", Self::map_interval(timeframe));
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let interval_ms = Self::interval_millis(&timeframe);

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((stream, _)) => {
                        println!("✅ Connected to BloFin kline WebSocket: {}", channel);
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

                        // BloFin drops the connection if no message is seen for
                        // 30s; ping well inside that window.
                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    if write.send(Message::Text("ping".to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            if text == "pong" { continue; }
                                            let Ok(json_msg) = serde_json::from_str::<Value>(&text) else {
                                                continue;
                                            };
                                            let Some(rows) = json_msg.get("data").and_then(|v| v.as_array()) else {
                                                continue;
                                            };
                                            for row in rows.iter().filter_map(|r| r.as_array()) {
                                                let Some(kline) = parse_candle(row, interval_ms) else {
                                                    continue;
                                                };
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    broker_type: BrokerType::BloFin,
                                                };
                                                if signal_sender.send(signal).is_err() {
                                                    return;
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
                        println!("🔄 Reconnecting BloFin kline WebSocket...");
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
        let ws_url = format!("{}/ws/public", self.ws_host);
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match connect_with_retry(&ws_url).await {
                    Ok((stream, _)) => {
                        let (mut write, mut read) = stream.split();
                        let payload = json!({
                            "op": "subscribe",
                            "args": [{"channel": "tickers", "instId": symbol}],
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
                                    if write.send(Message::Text("ping".to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            if text == "pong" { continue; }
                                            let Ok(json_msg) = serde_json::from_str::<Value>(&text) else {
                                                continue;
                                            };
                                            let Some(data) = json_msg
                                                .get("data")
                                                .and_then(|v| v.as_array())
                                                .and_then(|v| v.first())
                                            else {
                                                continue;
                                            };
                                            let bid_price = blofin_decimal(data, "bidPrice");
                                            let ask_price = blofin_decimal(data, "askPrice");
                                            if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
                                                continue;
                                            }
                                            let _ = signal_sender.send(QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                // Sizes stay in contracts here; the
                                                // quote consumers use them only as
                                                // relative depth weights.
                                                bid_size: blofin_decimal(data, "bidSize"),
                                                ask_size: blofin_decimal(data, "askSize"),
                                                timestamp: chrono::Utc::now(),
                                                broker_type: BrokerType::BloFin,
                                            });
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

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}

impl BloFinBroker {
    /// Shared body of `get_order` / `get_order_by_client_id`. `selector` is the
    /// already-encoded `orderId=…` or `clientOrderId=…` query fragment.
    async fn order_detail(&self, symbol: &str, selector: &str) -> BrokerResult<OrderResponse> {
        let path = format!("/api/v1/trade/order-detail?instId={symbol}&{selector}");
        let response = self.signed_get(&path).await?;
        // order-detail returns a bare object, not an array.
        let item = response
            .get("data")
            .filter(|d| !d.is_null())
            .ok_or("BloFin get_order: order not found")?;
        let instrument = self.instrument(symbol).await?;

        let price = blofin_decimal(item, "averagePrice").max(blofin_decimal(item, "price"));
        Ok(OrderResponse {
            id: item
                .get("orderId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            symbol: symbol.to_string(),
            side: match item.get("side").and_then(Value::as_str) {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: contracts_to_base(blofin_decimal(item, "size"), &instrument),
            filled_quantity: contracts_to_base(blofin_decimal(item, "filledSize"), &instrument),
            price,
            quoted_price: None,
            // BloFin reports fees negative-for-charged and always in the
            // settlement currency (USDT), which is already the quote asset.
            execution_fee_cost: Some(blofin_decimal(item, "fee").abs()),
            network_cost: None,
            status: blofin_order_status(item.get("state").and_then(Value::as_str).unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }
}

/// Parse one BloFin candle row, shared by REST and WebSocket (identical layout):
/// `[ts, open, high, low, close, volContracts, volBase, volQuote, confirm]`.
fn parse_candle(row: &[Value], interval_ms: i64) -> Option<Kline> {
    let cell = |i: usize| row.get(i)?.as_str()?.parse::<Decimal>().ok();
    let ts = row.get(0)?.as_str()?.parse::<i64>().ok()?;
    Some(Kline {
        open_time: ts,
        close_time: ts + interval_ms,
        open: cell(1)?,
        high: cell(2)?,
        low: cell(3)?,
        close: cell(4)?,
        // Index 5 is volume in CONTRACTS; index 6 is the same volume in base
        // units, which is what every other broker reports.
        volume: cell(6)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn btc_usdt() -> Instrument {
        // Real BTC-USDT metadata from /api/v1/market/instruments.
        Instrument {
            contract_value: dec!(0.001),
            lot_size: dec!(0.1),
            min_size: dec!(0.1),
            tick_size: dec!(0.1),
            is_linear: true,
        }
    }

    #[test]
    fn signature_base64_encodes_the_hex_digest_not_the_raw_digest() {
        // Pinned against BloFin's documented algorithm:
        // base64(ascii_hex(hmac_sha256(path+method+timestamp+nonce+body))).
        // A raw-digest base64 (the OKX/Bitget style) is 44 chars; the hex form
        // is 88, which is the cheapest way to catch a regression here.
        let broker = BloFinBroker::new("key".into(), "secret".into(), "pass".into());
        let signature = broker.sign("/api/v1/asset/balances", "GET", "1597026383085", "nonce", "");

        use base64::{Engine as _, engine::general_purpose};
        let decoded = general_purpose::STANDARD.decode(&signature).unwrap();
        assert_eq!(decoded.len(), 64, "must decode to a 64-char hex STRING");
        let hex_text = String::from_utf8(decoded).unwrap();
        assert!(hex_text.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(hex_text.chars().all(|c| !c.is_ascii_uppercase()), "hex must be lowercase");

        // Independently recompute the expected digest.
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        let mut mac = Hmac::<Sha256>::new_from_slice(b"secret").unwrap();
        mac.update(b"/api/v1/asset/balancesGET1597026383085nonce");
        assert_eq!(hex_text, hex::encode(mac.finalize().into_bytes()));
    }

    #[test]
    fn prehash_orders_path_before_method() {
        // Guards against copying OKX's timestamp-first prehash, which would
        // produce a valid-looking but always-rejected signature.
        let broker = BloFinBroker::new("k".into(), "secret".into(), "p".into());
        let blofin_order = broker.sign("/path", "GET", "123", "n", "");

        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        let mut okx_style = Hmac::<Sha256>::new_from_slice(b"secret").unwrap();
        okx_style.update(b"123GET/path");
        let okx_hex = hex::encode(okx_style.finalize().into_bytes());

        use base64::{Engine as _, engine::general_purpose};
        let got = String::from_utf8(general_purpose::STANDARD.decode(&blofin_order).unwrap()).unwrap();
        assert_ne!(got, okx_hex);
    }

    #[test]
    fn base_quantity_converts_to_contracts() {
        // 0.5 BTC / 0.001 BTC-per-contract = 500 contracts.
        let contracts = base_to_contracts(dec!(0.5), &btc_usdt()).unwrap();
        assert_eq!(contracts, dec!(500));
    }

    #[test]
    fn contracts_round_down_to_lot_size() {
        // 0.000515 BTC = 0.515 contracts, which must snap DOWN to the 0.1 lot.
        let contracts = base_to_contracts(dec!(0.000515), &btc_usdt()).unwrap();
        assert_eq!(contracts, dec!(0.5));
    }

    #[test]
    fn contracts_round_trip_back_to_base_units() {
        let instrument = btc_usdt();
        let contracts = base_to_contracts(dec!(0.5), &instrument).unwrap();
        assert_eq!(contracts_to_base(contracts, &instrument), dec!(0.5));
    }

    #[test]
    fn quantity_below_one_lot_is_rejected_not_silently_zeroed() {
        // 0.00001 BTC = 0.01 contracts < the 0.1 lot. Sending size "0" would be
        // accepted-then-ignored by the venue; this must error instead.
        let err = base_to_contracts(dec!(0.00001), &btc_usdt()).unwrap_err();
        assert!(err.to_string().contains("smaller than one lot"));
    }

    #[test]
    fn quantity_below_min_size_is_rejected() {
        let instrument = Instrument {
            min_size: dec!(10),
            ..btc_usdt()
        };
        // 0.005 BTC = 5 contracts, on the lot grid but under the 10 minimum.
        let err = base_to_contracts(dec!(0.005), &instrument).unwrap_err();
        assert!(err.to_string().contains("below the venue minimum"));
    }

    #[test]
    fn filters_are_reported_in_base_units() {
        // lot 0.1 contracts * 0.001 BTC = 0.0001 BTC step, so the engine's
        // normalize_quantity keeps operating purely in base units.
        let instrument = btc_usdt();
        let step = instrument.lot_size * instrument.contract_value;
        assert_eq!(step, dec!(0.0001));

        // A base quantity snapped to that step must convert to a whole lot.
        let snapped = crate::brokers::symbols::normalize_quantity(
            dec!(0.00051),
            dec!(65000),
            &SymbolFilters {
                step_size: Some(step),
                min_qty: Some(dec!(0.0001)),
                min_notional: None,
                tick_size: Some(dec!(0.1)),
            },
        )
        .unwrap();
        assert_eq!(snapped, dec!(0.0005));
        assert_eq!(base_to_contracts(snapped, &instrument).unwrap(), dec!(0.5));
    }

    #[test]
    fn inverse_contracts_are_flagged_not_traded() {
        // BTC-USD is inverse: contractValue "1" means 1 USD, not 1 BTC.
        let row = json!({
            "instId": "BTC-USD",
            "contractValue": "1",
            "lotSize": "1",
            "minSize": "1",
            "tickSize": "0.1",
            "contractType": "inverse",
            "state": "live",
        });
        let instrument = parse_instrument(&row).unwrap();
        assert!(!instrument.is_linear);
    }

    #[test]
    fn delisted_instruments_are_skipped() {
        let row = json!({
            "instId": "DEAD-USDT",
            "contractValue": "0.001",
            "lotSize": "0.1",
            "minSize": "0.1",
            "tickSize": "0.1",
            "contractType": "linear",
            "state": "suspend",
        });
        assert!(parse_instrument(&row).is_none());
    }

    #[test]
    fn inner_rejection_code_is_an_error_despite_top_level_success() {
        // The dangerous shape: transport says code "0", the item says 4001.
        let response = json!({
            "code": "0",
            "msg": "success",
            "data": [{ "orderId": "", "code": "4001", "msg": "Insufficient balance" }],
        });
        let err = blofin_check_code(&response).unwrap_err();
        assert!(err.to_string().contains("Insufficient balance"));
    }

    #[test]
    fn top_level_error_code_is_an_error() {
        let response = json!({ "code": "152408", "msg": "Invalid signature" });
        let err = blofin_check_code(&response).unwrap_err();
        assert!(err.to_string().contains("Invalid signature"));
    }

    #[test]
    fn successful_response_passes_the_code_check() {
        let response = json!({
            "code": "0",
            "msg": "success",
            "data": [{ "orderId": "28150801", "code": "0", "msg": "" }],
        });
        assert!(blofin_check_code(&response).is_ok());
    }

    #[test]
    fn candle_volume_is_read_from_the_base_unit_column() {
        // Real row: 598 contracts == 0.5983 BTC. Index 5 is contracts (what OKX
        // uses); index 6 is base units (what the engine expects).
        let row: Vec<Value> = serde_json::from_str(
            r#"["1784146020000","64926.2","64944.6","64926.2","64941.9","598","0.5983","38852.30922","1"]"#,
        )
        .unwrap();
        let kline = parse_candle(&row, 60_000).unwrap();
        assert_eq!(kline.volume, dec!(0.5983));
        assert_eq!(kline.close, dec!(64941.9));
        assert_eq!(kline.open_time, 1784146020000);
        assert_eq!(kline.close_time, 1784146080000);
    }

    #[test]
    fn order_status_maps_venue_states() {
        assert_eq!(blofin_order_status("filled"), OrderStatus::Filled);
        assert_eq!(blofin_order_status("live"), OrderStatus::New);
        assert_eq!(blofin_order_status("partially_filled"), OrderStatus::PartiallyFilled);
        assert_eq!(blofin_order_status("canceled"), OrderStatus::Canceled);
        // An unrecognised state must never read as a fill.
        assert_eq!(blofin_order_status("something_new"), OrderStatus::Rejected);
    }
}
