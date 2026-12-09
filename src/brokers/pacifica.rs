//! Solana Perps broker: perpetual futures on Pacifica, an order-book exchange
//! on Solana. The app shows it as "Solana Perps"; `pacifica` is the id used in
//! data, credentials and config.
//!
//! Every write is a JSON body signed with Ed25519 and POSTed to the REST API;
//! there is no gas per trade. Reads are plain GETs keyed by wallet address.
//!
//! **Custody model: agent wallets.** The user's own Solana wallet signs ONE
//! `bind_agent_wallet` message authorising a keypair we generate. That agent
//! key signs orders for the user's account. So credentials map as:
//!
//! - `api_key`    = the user's wallet address (the account we trade)
//! - `secret_key` = the agent's secret key (signs orders)
//!
//! Unlike a Hyperliquid agent, this venue's API also accepts an agent
//! signature on a withdrawal request. The request carries an amount and no
//! destination, so it returns USDC to the account's own wallet; it cannot send
//! funds anywhere else. This broker never calls that endpoint. A user who
//! turns on two-factor authentication at the venue makes every withdrawal,
//! agent-signed ones included, need a code.
//!
//! **Spot contract type.** `ContractType::Spot` orders are routed to the perp
//! at 1x with every sell marked reduce-only, as on Hyperliquid: a long-only
//! spot strategy gets the same exposure and can never open a short by accident.
//!
//! API reference: docs.pacifica.fi/api-documentation (read 2026-12-08).

use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::prelude::*;
use rust_decimal::Decimal;
use serde_json::{json, Map, Value};
use sha3::{Digest, Keccak256};
use solana_sdk::signature::{Keypair, Signer};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const MAINNET_API: &str = "https://api.pacifica.fi/api/v1";
const TESTNET_API: &str = "https://test-api.pacifica.fi/api/v1";
const MAINNET_WS: &str = "wss://ws.pacifica.fi/ws";
const TESTNET_WS: &str = "wss://test-ws.pacifica.fi/ws";

/// The name shown to people. Errors go to the user, so they use this.
const NAME: &str = "Solana Perps";
/// How far through the book a market order may fill, in percent.
const MARKET_SLIPPAGE_PERCENT: &str = "2";
/// How long a signed request stays valid, in milliseconds (the venue's default).
const EXPIRY_WINDOW_MS: u64 = 30_000;
const MARKETS_TTL: Duration = Duration::from_secs(300);
/// The socket closes after 60 seconds without a message from us.
const WS_PING_EVERY: Duration = Duration::from_secs(30);
/// Optional API config key (`PF-API-KEY`), which raises the request quota.
const CONFIG_KEY_ENV: &str = "PACIFICA_API_CONFIG_KEY";

#[derive(Debug, Clone)]
struct Market {
    symbol: String,
    tick_size: Decimal,
    lot_size: Decimal,
    max_leverage: u32,
    /// Smallest order the venue takes, in USD.
    min_order_usd: Decimal,
}

/// Process-global market list keyed by API host: broker instances are built
/// per operation, so a per-instance cache would never hit.
fn markets_cache() -> &'static Mutex<HashMap<&'static str, (Instant, Vec<Market>)>> {
    static CACHE: OnceLock<Mutex<HashMap<&'static str, (Instant, Vec<Market>)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

// ─── Symbols ────────────────────────────────────────────────────────────────

/// Map a pair (`BTCUSDT`, `BTC/USDC`, `1000PEPE-USDT`) to the venue's market
/// name (`BTC`, `kPEPE`). Every perp is USDC-margined and named by its base;
/// 1000x memecoins carry a `k` prefix. A name with no separator and no
/// stablecoin suffix (`EURUSD`, `SP500`) is already a market name.
pub fn market_for_symbol(symbol: &str) -> String {
    let raw = symbol.trim();
    let base = match raw.split_once(['/', '-', '_']) {
        Some((base, quote)) if !base.is_empty() && !quote.is_empty() => base,
        _ => {
            let upper = raw.to_ascii_uppercase();
            match ["USDT", "USDC"].iter().find(|q| upper.len() > q.len() && upper.ends_with(**q)) {
                Some(q) => &raw[..raw.len() - q.len()],
                None => raw,
            }
        }
    };
    match base.strip_prefix("1000") {
        Some(rest) if !rest.is_empty() => format!("k{rest}"),
        _ => base.to_string(),
    }
}

// ─── Wire formatting and signing ────────────────────────────────────────────

/// Plain decimal, no trailing zeros, no exponent.
fn to_wire(value: Decimal) -> String {
    let s = value.normalize().to_string();
    if s == "-0" { "0".to_string() } else { s }
}

/// Round to a whole multiple of `step`. Prices and amounts that are not
/// multiples of the tick and lot size are rejected with HTTP 400.
fn round_to_step(value: Decimal, step: Decimal, strategy: RoundingStrategy) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    ((value / step).round_dp_with_strategy(0, strategy) * step).normalize()
}

/// Client order ids must be UUIDs. Derive one from our free-form id so the
/// reconciliation worker can re-derive it.
fn cloid_for(client_order_id: &str) -> String {
    let hash = Keccak256::digest(client_order_id.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid().to_string()
}

/// The exact text that gets signed: keys sorted at every level, no spaces,
/// non-ASCII escaped. It must match the venue's own serialisation byte for
/// byte (Python `json.dumps(sorted, separators=(",", ":"))`), or the signature
/// does not verify.
fn canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json_string(key, out);
                out.push(':');
                canonical_json(&map[key], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_json(item, out);
            }
            out.push(']');
        }
        Value::String(s) => write_json_string(s, out),
        other => out.push_str(&other.to_string()),
    }
}

fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if c.is_ascii() && !c.is_ascii_control() => out.push(c),
            c => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out.push('"');
}

/// The message to sign for one operation: the header fields with the payload
/// under `data`.
pub(crate) fn signing_message(op_type: &str, timestamp: u64, expiry_window: u64, payload: &Value) -> String {
    let message = json!({
        "timestamp": timestamp,
        "expiry_window": expiry_window,
        "type": op_type,
        "data": payload,
    });
    let mut out = String::new();
    canonical_json(&message, &mut out);
    out
}

/// The request body: the payload's own fields next to the account, the agent
/// wallet and the signature (the `data` wrapper is only for signing).
fn signed_body(account: &str, agent: &Keypair, op_type: &str, timestamp: u64, payload: &Value) -> Value {
    let message = signing_message(op_type, timestamp, EXPIRY_WINDOW_MS, payload);
    let signature = agent.sign_message(message.as_bytes());
    let mut body = Map::new();
    body.insert("account".into(), json!(account));
    body.insert("agent_wallet".into(), json!(agent.pubkey().to_string()));
    body.insert("signature".into(), json!(signature.to_string()));
    body.insert("timestamp".into(), json!(timestamp));
    body.insert("expiry_window".into(), json!(EXPIRY_WINDOW_MS));
    if let Value::Object(fields) = payload {
        for (key, value) in fields {
            body.insert(key.clone(), value.clone());
        }
    }
    Value::Object(body)
}

/// Read an agent secret in either Solana format: the base58 64-byte string or
/// the JSON array of 64 bytes.
fn parse_agent_key(raw: &str) -> BrokerResult<Keypair> {
    let trimmed = raw.trim();
    let bytes: Vec<u8> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).map_err(|_| format!("invalid {NAME} agent key"))?
    } else {
        bs58::decode(trimmed)
            .into_vec()
            .map_err(|_| format!("invalid {NAME} agent key"))?
    };
    Keypair::from_bytes(&bytes).map_err(|_| format!("invalid {NAME} agent key").into())
}

/// Names for the venue's business-rule codes (HTTP 422) a trader can act on.
fn business_error(code: i64) -> Option<&'static str> {
    Some(match code {
        1 => "this wallet has no account on the venue yet: deposit first",
        4 | 16 => "price is not a multiple of the tick size",
        5 => "insufficient balance",
        6 => "order not found",
        7 => "order is below the minimum size",
        8 => "order is above the maximum size",
        11 => "leverage not allowed for this market",
        12 => "margin mode cannot change while a position is open",
        23 => "there is no position to reduce",
        25 => "no reasonable price in the book",
        28 => "order would be liquidated immediately",
        30 => "price is too far from the mark price",
        36 => "this order was already sent",
        38 => "trading is disabled for this market",
        41 => "the market's open-interest limit is reached",
        _ => return None,
    })
}

fn dec(v: &Value) -> Decimal {
    match v {
        Value::String(s) => Decimal::from_str(s).unwrap_or_default(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).unwrap_or_default(),
        _ => Decimal::ZERO,
    }
}

fn side_of(v: &Value) -> OrderSide {
    if v == "bid" { OrderSide::Buy } else { OrderSide::Sell }
}

fn status_of(status: &str, filled: Decimal) -> OrderStatus {
    match status {
        "open" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "open" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Canceled,
    }
}

/// One order from its event list (`orders/history_by_id`). The newest event
/// carries the status and the running filled amount; the fill price is the
/// average over the fill events, weighted by how much each one added.
fn order_from_events(symbol: &str, events: &[Value]) -> Option<OrderResponse> {
    let mut events: Vec<&Value> = events.iter().collect();
    events.sort_by_key(|e| e["history_id"].as_i64().unwrap_or(0));
    let last = *events.last()?;
    let first = events[0];
    let filled = dec(&last["filled_amount"]);
    let (mut cost, mut counted, mut prev, mut last_fill_px) =
        (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO, None);
    for e in &events {
        if !e["event_type"].as_str().unwrap_or("").starts_with("fulfill") {
            continue;
        }
        let px = dec(&e["price"]);
        let running = dec(&e["filled_amount"]);
        let added = running - prev;
        if added > Decimal::ZERO && px > Decimal::ZERO {
            cost += added * px;
            counted += added;
        }
        prev = prev.max(running);
        last_fill_px = Some(px);
    }
    let price = if counted > Decimal::ZERO {
        // An average over several fills; keep it to a storable precision.
        (cost / counted).round_dp(8)
    } else {
        last_fill_px.unwrap_or_else(|| dec(&first["price"]))
    };
    let created = events.iter().filter_map(|e| e["created_at"].as_i64()).min().unwrap_or(0);
    Some(OrderResponse {
        id: last["order_id"].as_i64().map(|o| o.to_string()).unwrap_or_default(),
        symbol: symbol.to_string(),
        side: side_of(&last["side"]),
        quantity: dec(&last["initial_amount"]),
        filled_quantity: filled,
        price,
        quoted_price: None,
        execution_fee_cost: None,
        network_cost: Some(Decimal::ZERO),
        status: status_of(last["order_status"].as_str().unwrap_or(""), filled),
        created_at: chrono::DateTime::from_timestamp_millis(created).unwrap_or_else(chrono::Utc::now),
    })
}

/// One order from the summarised list (`orders/history`).
fn order_from_summary(symbol: &str, o: &Value) -> OrderResponse {
    let filled = dec(&o["filled_amount"]);
    let average = dec(&o["average_filled_price"]);
    OrderResponse {
        id: o["order_id"].as_i64().map(|i| i.to_string()).unwrap_or_default(),
        symbol: symbol.to_string(),
        side: side_of(&o["side"]),
        quantity: dec(&o["amount"]),
        filled_quantity: filled,
        price: if average > Decimal::ZERO { average } else { dec(&o["initial_price"]) },
        quoted_price: None,
        execution_fee_cost: None,
        network_cost: Some(Decimal::ZERO),
        status: status_of(o["order_status"].as_str().unwrap_or(""), filled),
        created_at: chrono::DateTime::from_timestamp_millis(o["created_at"].as_i64().unwrap_or(0))
            .unwrap_or_else(chrono::Utc::now),
    }
}

fn parse_markets(info: &Value) -> Vec<Market> {
    info["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["instrument_type"].as_str().unwrap_or("perpetual") == "perpetual")
        .filter_map(|m| {
            Some(Market {
                symbol: m["symbol"].as_str()?.to_string(),
                tick_size: dec(&m["tick_size"]),
                lot_size: dec(&m["lot_size"]),
                max_leverage: m["max_leverage"].as_u64().unwrap_or(1) as u32,
                min_order_usd: dec(&m["min_order_size"]),
            })
        })
        .filter(|m| m.tick_size > Decimal::ZERO && m.lot_size > Decimal::ZERO)
        .collect()
}

fn kline_from_candle(c: &Value) -> Option<Kline> {
    Some(Kline {
        open_time: c["t"].as_i64()?,
        open: Decimal::from_str(c["o"].as_str()?).ok()?,
        high: Decimal::from_str(c["h"].as_str()?).ok()?,
        low: Decimal::from_str(c["l"].as_str()?).ok()?,
        close: Decimal::from_str(c["c"].as_str()?).ok()?,
        volume: Decimal::from_str(c["v"].as_str()?).ok()?,
        close_time: c["T"].as_i64()?,
    })
}

fn interval_ms(interval: &str) -> Option<i64> {
    let (num, unit) = interval.split_at(interval.len().checked_sub(1)?);
    let n: i64 = num.parse().ok()?;
    let unit_ms = match unit {
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        "w" => 604_800_000,
        "M" => 2_592_000_000,
        _ => return None,
    };
    Some(n * unit_ms)
}

// ─── Broker ────────────────────────────────────────────────────────────────

pub struct PacificaBroker {
    client: Client,
    /// The account being traded: the user's wallet address.
    account: String,
    /// Agent key that signs orders. `None` for public-data-only instances.
    agent: Option<Keypair>,
    is_mainnet: bool,
}

impl PacificaBroker {
    /// `account_address` is the user's wallet; `agent_secret_key` the bound
    /// agent's secret. Either may be empty for public market-data use.
    pub fn new(account_address: String, agent_secret_key: String, is_testnet: bool) -> BrokerResult<Self> {
        let account = account_address.trim().to_string();
        let agent = match agent_secret_key.trim() {
            // Placeholders the platform passes when it only needs market data.
            "" | "dummy" | "public_data" => None,
            key => Some(parse_agent_key(key)?),
        };
        if let Some(agent) = &agent {
            // A key whose address IS the account is the user's own wallet key,
            // which controls the wallet itself. Refuse it: we only hold agent keys.
            if agent.pubkey().to_string() == account {
                return Err(format!("Refusing a wallet key for {NAME}: bind an agent wallet instead").into());
            }
        }
        Ok(Self { client: build_low_latency_client(), account, agent, is_mainnet: !is_testnet })
    }

    fn api(&self) -> &'static str {
        if self.is_mainnet { MAINNET_API } else { TESTNET_API }
    }

    fn with_config_key(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match std::env::var(CONFIG_KEY_ENV) {
            Ok(key) if !key.trim().is_empty() => request.header("PF-API-KEY", key.trim()),
            _ => request,
        }
    }

    /// Turn a response into its JSON, or into an error a trader can read.
    async fn read(&self, what: &str, resp: reqwest::Response) -> BrokerResult<Value> {
        let status = resp.status();
        let text = resp.text().await?;
        let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if status.is_success() && body["success"] != json!(false) {
            return Ok(body);
        }
        let reason = match (status.as_u16(), body["code"].as_i64().and_then(business_error)) {
            (422, Some(name)) => name.to_string(),
            (429, _) => "too many requests, try again in a minute".to_string(),
            _ => body["error"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| text.chars().take(200).collect()),
        };
        Err(format!("{NAME} {what} failed ({status}): {reason}").into())
    }

    async fn get(&self, path: &str) -> BrokerResult<Value> {
        let request = self.with_config_key(self.client.get(format!("{}{path}", self.api())));
        self.read(path.split('?').next().unwrap_or(path), request.send().await?).await
    }

    /// Sign one operation with the agent key and POST it.
    async fn post_signed(&self, path: &str, op_type: &str, payload: Value) -> BrokerResult<Value> {
        let agent = self
            .agent
            .as_ref()
            .ok_or_else(|| format!("{NAME} agent key not configured for this account"))?;
        let timestamp = chrono::Utc::now().timestamp_millis() as u64;
        let body = signed_body(&self.account, agent, op_type, timestamp, &payload);
        let request = self.with_config_key(self.client.post(format!("{}{path}", self.api()))).json(&body);
        self.read(op_type, request.send().await?).await
    }

    async fn markets(&self) -> BrokerResult<Vec<Market>> {
        let host = self.api();
        if let Some((at, markets)) = markets_cache().lock().unwrap_or_else(|e| e.into_inner()).get(host) {
            if at.elapsed() < MARKETS_TTL {
                return Ok(markets.clone());
            }
        }
        let markets = parse_markets(&self.get("/info").await?);
        if markets.is_empty() {
            return Err(format!("{NAME} returned no markets").into());
        }
        markets_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(host, (Instant::now(), markets.clone()));
        Ok(markets)
    }

    async fn market(&self, symbol: &str) -> BrokerResult<Market> {
        let name = market_for_symbol(symbol);
        self.markets()
            .await?
            .into_iter()
            .find(|m| m.symbol.eq_ignore_ascii_case(&name))
            .ok_or_else(|| format!("{name} is not listed on {NAME}").into())
    }

    async fn top_of_book(&self, market: &str) -> BrokerResult<(Decimal, Decimal)> {
        let book = self.get(&format!("/book?symbol={market}")).await?;
        let top = |side: usize| {
            book["data"]["l"][side][0]["p"]
                .as_str()
                .and_then(|s| Decimal::from_str(s).ok())
        };
        match (top(0), top(1)) {
            (Some(bid), Some(ask)) if bid > Decimal::ZERO && ask >= bid => Ok((bid, ask)),
            _ => Err(format!("empty {NAME} book for {market}").into()),
        }
    }

    async fn has_position(&self, market: &str) -> bool {
        match self.get(&format!("/positions?account={}", self.account)).await {
            Ok(v) => v["data"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|p| p["symbol"] == market && dec(&p["amount"]) > Decimal::ZERO),
            Err(_) => false,
        }
    }

    /// Apply leverage and margin mode before an order. The venue refuses to
    /// lower leverage or switch margin mode while a position is open; that
    /// must not block the order that closes or adds to that position, so a
    /// refusal is only an error when the market is flat.
    async fn prepare_account(&self, market: &Market, order: &OrderRequest, spot_mode: bool) -> BrokerResult<()> {
        let mut steps: Vec<(&str, &str, Value)> = Vec::new();
        if let Some(mode) = order.margin_mode.filter(|_| !spot_mode) {
            let isolated = matches!(mode, MarginMode::Isolated);
            steps.push((
                "/account/margin",
                "update_margin_mode",
                json!({ "symbol": market.symbol, "is_isolated": isolated }),
            ));
        }
        if let Some(lev) = if spot_mode { Some(1) } else { order.leverage } {
            let lev = lev.clamp(1, market.max_leverage.max(1));
            steps.push(("/account/leverage", "update_leverage", json!({ "symbol": market.symbol, "leverage": lev })));
        }
        for (path, op_type, payload) in steps {
            if let Err(error) = self.post_signed(path, op_type, payload).await {
                if !self.has_position(&market.symbol).await {
                    return Err(error);
                }
                tracing::warn!(market = %market.symbol, %error, "account setting kept as is: a position is open");
            }
        }
        Ok(())
    }

    /// Build, sign and send one order, then read back what it filled.
    async fn submit(&self, order: &OrderRequest) -> BrokerResult<OrderResponse> {
        let market = self.market(&order.symbol).await?;
        let is_buy = matches!(order.side, OrderSide::Buy);
        let spot_mode = !order.contract_type.is_derivative();
        // Spot-mode sells only ever close the long, never open a short.
        let reduce_only = spot_mode && !is_buy;

        let amount = round_to_step(order.quantity, market.lot_size, RoundingStrategy::ToZero);
        if amount <= Decimal::ZERO {
            return Err(format!(
                "order size {} rounds to zero at {}'s lot size {}",
                order.quantity, market.symbol, market.lot_size
            )
            .into());
        }
        let tick = |px: Decimal| round_to_step(px, market.tick_size, RoundingStrategy::MidpointNearestEven);
        let side = if is_buy { "bid" } else { "ask" };
        let cloid = order.client_order_id.as_deref().map(cloid_for);

        if !reduce_only {
            self.prepare_account(&market, order, spot_mode).await?;
        }

        let mut quoted_price = None;
        let (path, op_type, mut payload, resting) = match order.order_type {
            OrderType::Market => {
                let (bid, ask) = self.top_of_book(&market.symbol).await?;
                let reference = (bid + ask) / Decimal::TWO;
                if !reduce_only && amount * reference < market.min_order_usd {
                    return Err(format!(
                        "order of ${} is below {NAME}'s ${} minimum for {}",
                        (amount * reference).round_dp(2),
                        market.min_order_usd,
                        market.symbol
                    )
                    .into());
                }
                quoted_price = Some(reference);
                (
                    "/orders/create_market",
                    "create_market_order",
                    json!({
                        "symbol": market.symbol,
                        "amount": to_wire(amount),
                        "side": side,
                        "slippage_percent": MARKET_SLIPPAGE_PERCENT,
                        "reduce_only": reduce_only,
                    }),
                    false,
                )
            }
            OrderType::Limit => {
                let px = tick(order.price.ok_or("limit order requires a price")?);
                // The venue has no fill-or-kill; immediate-or-cancel is the closest.
                let tif = match order.time_in_force {
                    Some(TimeInForce::IOC) | Some(TimeInForce::FOK) => "IOC",
                    _ => "GTC",
                };
                (
                    "/orders/create",
                    "create_order",
                    json!({
                        "symbol": market.symbol,
                        "price": to_wire(px),
                        "amount": to_wire(amount),
                        "side": side,
                        "tif": tif,
                        "reduce_only": reduce_only,
                    }),
                    tif == "GTC",
                )
            }
            OrderType::Stop | OrderType::StopLimit => {
                let trigger = tick(order.stop_price.ok_or("stop order requires a stop_price")?);
                let mut stop = json!({ "stop_price": to_wire(trigger), "amount": to_wire(amount) });
                if order.order_type == OrderType::StopLimit {
                    let px = tick(order.price.ok_or("stop-limit order requires a price")?);
                    stop["limit_price"] = json!(to_wire(px));
                }
                if let Some(cloid) = &cloid {
                    stop["client_order_id"] = json!(cloid);
                }
                (
                    "/orders/stop/create",
                    "create_stop_order",
                    json!({
                        "symbol": market.symbol,
                        "side": side,
                        "reduce_only": reduce_only,
                        "stop_order": stop,
                    }),
                    true,
                )
            }
        };
        if op_type != "create_stop_order" {
            if let Some(cloid) = &cloid {
                payload["client_order_id"] = json!(cloid);
            }
        }

        let ack = self.post_signed(path, op_type, payload).await?;
        let order_id = ack["data"]["order_id"]
            .as_i64()
            .or_else(|| ack["order_id"].as_i64())
            .ok_or_else(|| format!("{NAME} accepted the order but returned no order id: {ack}"))?
            .to_string();

        // Market and immediate orders pass a ~200 ms speed bump before they
        // match, so read the result back until it is final. A resting order is
        // reported as placed straight away.
        let mut result = None;
        let attempts = if resting { 1 } else { 8 };
        for attempt in 0..attempts {
            if !resting {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            match self.get_order(&order.symbol, &order_id).await {
                Ok(found) => {
                    let done = resting || !matches!(found.status, OrderStatus::New);
                    result = Some(found);
                    if done {
                        break;
                    }
                }
                Err(error) if attempt + 1 == attempts => {
                    tracing::warn!(order_id = %order_id, %error, "order placed but not yet readable")
                }
                Err(_) => {}
            }
        }
        let mut response = result.unwrap_or(OrderResponse {
            id: order_id,
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: amount,
            filled_quantity: Decimal::ZERO,
            price: order.price.or(quoted_price).unwrap_or_default(),
            quoted_price: None,
            execution_fee_cost: None,
            network_cost: Some(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        });
        response.symbol = order.symbol.clone();
        response.quoted_price = quoted_price;
        Ok(response)
    }
}

#[async_trait]
impl Broker for PacificaBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Pacifica
    }

    /// `get_balances` reports `account_equity`, which includes unrealized PnL.
    fn balances_include_unrealized_pnl(&self) -> bool {
        true
    }

    async fn get_symbol_filters(&self, symbol: &str) -> BrokerResult<Option<SymbolFilters>> {
        let market = self.market(symbol).await?;
        Ok(Some(SymbolFilters {
            step_size: Some(market.lot_size),
            min_qty: Some(market.lot_size),
            min_notional: Some(market.min_order_usd),
            tick_size: Some(market.tick_size),
        }))
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let mut names: Vec<String> = self.markets().await?.into_iter().map(|m| m.symbol).collect();
        names.sort();
        Ok(names.into_iter().map(|n| format!("{n}-USDC")).collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let market = self.market(symbol).await?;
        let (bid, ask) = self.top_of_book(&market.symbol).await?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid + ask) / Decimal::TWO,
            bid_price: bid,
            ask_price: ask,
            volume: Decimal::ZERO,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        self.submit(&order).await
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let market = self.market(symbol).await?;
        let id: i64 = order_id.parse().map_err(|_| format!("bad {NAME} order id {order_id}"))?;
        let payload = json!({ "symbol": market.symbol, "order_id": id });
        if self.post_signed("/orders/cancel", "cancel_order", payload.clone()).await.is_ok() {
            return Ok(());
        }
        // A stop order that has not triggered lives in a separate book.
        self.post_signed("/orders/stop/cancel", "cancel_stop_order", payload).await.map(|_| ())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let id: i64 = order_id.parse().map_err(|_| format!("bad {NAME} order id {order_id}"))?;
        let v = self.get(&format!("/orders/history_by_id?order_id={id}")).await?;
        let events = v["data"].as_array().cloned().unwrap_or_default();
        order_from_events(symbol, &events).ok_or_else(|| format!("{NAME} has no order {order_id}").into())
    }

    async fn get_order_by_client_id(&self, symbol: &str, client_order_id: &str) -> BrokerResult<OrderResponse> {
        let cloid = cloid_for(client_order_id);
        let v = self.get(&format!("/orders/history?account={}&limit=100", self.account)).await?;
        v["data"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|o| o["client_order_id"] == json!(cloid))
            .map(|o| order_from_summary(symbol, o))
            .ok_or_else(|| format!("{NAME} has no order for client id {client_order_id}").into())
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let v = self.get(&format!("/account?account={}", self.account)).await?;
        let equity = dec(&v["data"]["account_equity"]);
        let free = dec(&v["data"]["available_to_withdraw"]);
        Ok(vec![AccountBalance {
            asset: "USDC".to_string(),
            free,
            locked: (equity - free).max(Decimal::ZERO),
        }])
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        let v = self.get(&format!("/positions?account={}", self.account)).await?;
        let prices = self.get("/info/prices").await.unwrap_or(Value::Null);
        let mark_of = |market: &str| {
            prices["data"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|p| p["symbol"] == market)
                .map(|p| dec(&p["mark"]))
                .filter(|m| *m > Decimal::ZERO)
        };
        let mut out = Vec::new();
        for p in v["data"].as_array().into_iter().flatten() {
            let size = dec(&p["amount"]);
            if size <= Decimal::ZERO {
                continue;
            }
            let market = p["symbol"].as_str().unwrap_or_default();
            let side = side_of(&p["side"]);
            let entry = dec(&p["entry_price"]);
            let mark = mark_of(market).unwrap_or(entry);
            let direction = if matches!(side, OrderSide::Buy) { Decimal::ONE } else { -Decimal::ONE };
            out.push(Position {
                symbol: format!("{market}-USDC"),
                side,
                size,
                entry_price: entry,
                mark_price: mark,
                unrealized_pnl: (mark - entry) * size * direction,
                leverage: None,
            });
        }
        Ok(out)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let market = self.market(symbol).await?;
        let lev = leverage.clamp(1, market.max_leverage.max(1));
        self.post_signed("/account/leverage", "update_leverage", json!({ "symbol": market.symbol, "leverage": lev }))
            .await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, margin_mode: MarginMode) -> BrokerResult<()> {
        let market = self.market(symbol).await?;
        let isolated = matches!(margin_mode, MarginMode::Isolated);
        self.post_signed(
            "/account/margin",
            "update_margin_mode",
            json!({ "symbol": market.symbol, "is_isolated": isolated }),
        )
        .await?;
        Ok(())
    }

    async fn get_klines(&self, symbol: &str, interval: &str, limit: Option<u32>) -> BrokerResult<Vec<Kline>> {
        let market = market_for_symbol(symbol);
        let step = interval_ms(interval).ok_or_else(|| format!("unsupported interval {interval}"))?;
        // The venue serves at most 4000 candles per request.
        let count = limit.unwrap_or(500).min(4000) as i64;
        // The range may not span more than `limit` candles, so start on a
        // candle boundary: the forming candle plus the `count - 1` before it.
        let now = chrono::Utc::now().timestamp_millis();
        let start = now - now.rem_euclid(step) - step * (count - 1);
        let v = self
            .get(&format!("/kline?symbol={market}&interval={interval}&start_time={start}&limit={count}"))
            .await?;
        Ok(v["data"].as_array().into_iter().flatten().filter_map(kline_from_candle).collect())
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let ws_url = if self.is_mainnet { MAINNET_WS } else { TESTNET_WS };
        let market = self.market(symbol).await?.symbol;
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        tokio::spawn(async move {
            loop {
                if let Ok((stream, _)) = tokio_tungstenite::connect_async(ws_url).await {
                    let (mut write, mut read) = stream.split();
                    let sub = json!({
                        "method": "subscribe",
                        "params": { "source": "candle", "symbol": market, "interval": timeframe }
                    });
                    if write.send(Message::Text(sub.to_string().into())).await.is_err() {
                        continue;
                    }
                    let mut ping = tokio::time::interval(WS_PING_EVERY);
                    // The feed re-sends the forming candle on every trade; emit
                    // a kline only once it closes (when the next one starts).
                    let mut forming: Option<Kline> = None;
                    loop {
                        let text = tokio::select! {
                            _ = ping.tick() => {
                                if write.send(Message::Text(json!({ "method": "ping" }).to_string().into())).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                            msg = read.next() => match msg {
                                Some(Ok(Message::Text(text))) => text,
                                Some(Ok(_)) => continue,
                                _ => break,
                            },
                        };
                        let Ok(v) = serde_json::from_str::<Value>(&text) else { continue };
                        if v["channel"] != "candle" {
                            continue;
                        }
                        let Some(kline) = kline_from_candle(&v["data"]) else { continue };
                        if let Some(prev) = forming.take() {
                            if kline.open_time > prev.open_time {
                                let signal = WebSocketSignal {
                                    bot_id,
                                    symbol: symbol.clone(),
                                    timeframe: timeframe.clone(),
                                    kline: prev,
                                    broker_type: BrokerType::Pacifica,
                                };
                                if signal_sender.send(signal).is_err() {
                                    return; // every receiver dropped: the bot stopped
                                }
                            }
                        }
                        forming = Some(kline);
                    }
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
        Ok(())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        // The stream task exits once the bot's broadcast receivers are dropped.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn maps_symbols_to_market_names() {
        assert_eq!(market_for_symbol("BTCUSDT"), "BTC");
        assert_eq!(market_for_symbol("BTC/USDC"), "BTC");
        assert_eq!(market_for_symbol("sol-usdc"), "sol");
        assert_eq!(market_for_symbol("1000PEPE-USDT"), "kPEPE");
        assert_eq!(market_for_symbol("kPEPE-USDC"), "kPEPE");
        // Names that end in USD or have no quote are markets already.
        assert_eq!(market_for_symbol("EURUSD"), "EURUSD");
        assert_eq!(market_for_symbol("USDJPY-USDC"), "USDJPY");
        assert_eq!(market_for_symbol("SP500"), "SP500");
    }

    /// The worked example from the venue's signing guide, character for character.
    #[test]
    fn signing_message_matches_the_documented_example() {
        let payload = json!({
            "symbol": "BTC",
            "price": "100000",
            "amount": "0.1",
            "side": "bid",
            "tif": "GTC",
            "reduce_only": false,
            "client_order_id": "12345678-1234-1234-1234-123456789abc",
        });
        assert_eq!(
            signing_message("create_order", 1748970123456, 5000, &payload),
            r#"{"data":{"amount":"0.1","client_order_id":"12345678-1234-1234-1234-123456789abc","price":"100000","reduce_only":false,"side":"bid","symbol":"BTC","tif":"GTC"},"expiry_window":5000,"timestamp":1748970123456,"type":"create_order"}"#
        );
    }

    #[test]
    fn nested_objects_are_sorted_and_non_ascii_is_escaped() {
        let payload = json!({ "symbol": "BTC", "stop_order": { "stop_price": "1", "amount": "2" }, "note": "é" });
        assert_eq!(
            signing_message("create_stop_order", 1, 2, &payload),
            r#"{"data":{"note":"\u00e9","stop_order":{"amount":"2","stop_price":"1"},"symbol":"BTC"},"expiry_window":2,"timestamp":1,"type":"create_stop_order"}"#
        );
    }

    #[test]
    fn signed_body_verifies_against_the_agent_key_and_has_no_data_wrapper() {
        let agent = Keypair::new();
        let payload = json!({ "symbol": "SOL", "leverage": 3 });
        let body = signed_body("WalletAddress", &agent, "update_leverage", 1_700_000_000_000, &payload);
        assert_eq!(body["account"], "WalletAddress");
        assert_eq!(body["agent_wallet"], agent.pubkey().to_string());
        assert_eq!((body["symbol"].clone(), body["leverage"].clone()), (json!("SOL"), json!(3)));
        assert!(body.get("data").is_none() && body.get("type").is_none());
        let message = signing_message("update_leverage", 1_700_000_000_000, EXPIRY_WINDOW_MS, &payload);
        let signature: solana_sdk::signature::Signature = body["signature"].as_str().unwrap().parse().unwrap();
        assert!(signature.verify(agent.pubkey().as_ref(), message.as_bytes()));
        // A different payload must not verify under the same signature.
        let other = signing_message("update_leverage", 1_700_000_000_000, EXPIRY_WINDOW_MS, &json!({ "symbol": "SOL", "leverage": 4 }));
        assert!(!signature.verify(agent.pubkey().as_ref(), other.as_bytes()));
    }

    #[test]
    fn refuses_the_wallet_key_and_accepts_an_agent_key() {
        let wallet = Keypair::new();
        let agent = Keypair::new();
        let refused = PacificaBroker::new(wallet.pubkey().to_string(), wallet.to_base58_string(), false);
        assert!(refused.is_err_and(|e| e.to_string().contains("agent wallet")));
        assert!(PacificaBroker::new(wallet.pubkey().to_string(), agent.to_base58_string(), false).is_ok());
        // The JSON-array form of the same agent key is accepted too.
        let array = serde_json::to_string(&agent.to_bytes().to_vec()).unwrap();
        assert!(PacificaBroker::new(wallet.pubkey().to_string(), array, false).is_ok());
        assert!(PacificaBroker::new(wallet.pubkey().to_string(), "not-a-key".into(), false).is_err());
        // No key: market data only.
        assert!(PacificaBroker::new(String::new(), String::new(), false).is_ok());
    }

    #[test]
    fn rounds_amounts_down_and_prices_to_the_tick() {
        assert_eq!(round_to_step(dec!(0.123456), dec!(0.00001), RoundingStrategy::ToZero), dec!(0.12345));
        assert_eq!(round_to_step(dec!(1.999), dec!(0.01), RoundingStrategy::ToZero), dec!(1.99));
        assert_eq!(round_to_step(dec!(0.000004), dec!(0.00001), RoundingStrategy::ToZero), dec!(0));
        assert_eq!(round_to_step(dec!(100000.5), dec!(1), RoundingStrategy::MidpointNearestEven), dec!(100000));
        assert_eq!(round_to_step(dec!(60.317), dec!(0.01), RoundingStrategy::MidpointNearestEven), dec!(60.32));
        assert_eq!(to_wire(dec!(0.10)), "0.1");
        assert_eq!(to_wire(dec!(100000)), "100000");
    }

    #[test]
    fn client_order_ids_are_stable_uuids() {
        let a = cloid_for("bot-42-entry-1");
        assert_eq!(a, cloid_for("bot-42-entry-1"));
        assert_ne!(a, cloid_for("bot-42-entry-2"));
        assert!(Uuid::parse_str(&a).is_ok());
    }

    #[test]
    fn reads_perpetual_markets_only() {
        let info = json!({ "data": [
            { "symbol": "SOL", "tick_size": "0.01", "lot_size": "0.01", "max_leverage": 20, "min_order_size": "10", "instrument_type": "perpetual" },
            { "symbol": "SOL-USDC", "tick_size": "0.01", "lot_size": "0.001", "max_leverage": 1, "min_order_size": "10", "instrument_type": "spot" },
            { "symbol": "BAD", "tick_size": "0", "lot_size": "1", "max_leverage": 5, "min_order_size": "10", "instrument_type": "perpetual" },
        ]});
        let markets = parse_markets(&info);
        assert_eq!(markets.len(), 1);
        assert_eq!((markets[0].symbol.as_str(), markets[0].max_leverage), ("SOL", 20));
        assert_eq!((markets[0].tick_size, markets[0].lot_size, markets[0].min_order_usd), (dec!(0.01), dec!(0.01), dec!(10)));
    }

    #[test]
    fn an_order_filled_in_two_parts_reports_the_average_price() {
        let events = vec![
            json!({ "history_id": 3, "order_id": 77, "side": "bid", "price": "102", "initial_amount": "3", "filled_amount": "3", "event_type": "fulfill_market", "order_status": "filled", "created_at": 1700000000300i64 }),
            json!({ "history_id": 1, "order_id": 77, "side": "bid", "price": "100", "initial_amount": "3", "filled_amount": "0", "event_type": "make", "order_status": "open", "created_at": 1700000000000i64 }),
            json!({ "history_id": 2, "order_id": 77, "side": "bid", "price": "101", "initial_amount": "3", "filled_amount": "1", "event_type": "fulfill_market", "order_status": "partially_filled", "created_at": 1700000000200i64 }),
        ];
        let order = order_from_events("SOL-USDC", &events).unwrap();
        assert!(order.id == "77" && matches!(order.side, OrderSide::Buy));
        assert_eq!((order.quantity, order.filled_quantity), (dec!(3), dec!(3)));
        // 1 at 101 and 2 at 102.
        assert_eq!(order.price.round_dp(4), dec!(101.6667));
        assert!(matches!(order.status, OrderStatus::Filled));
        assert_eq!(order.created_at.timestamp_millis(), 1700000000000);
    }

    /// The cancelled limit order from the venue's own documentation.
    #[test]
    fn a_cancelled_order_keeps_its_limit_price_and_zero_fill() {
        let events = vec![
            json!({ "history_id": 641452639i64, "order_id": 315992721i64, "side": "ask", "price": "1.0865", "initial_amount": "984", "filled_amount": "0", "cancelled_amount": "984", "event_type": "cancel", "order_status": "cancelled", "created_at": 1759224895038i64 }),
            json!({ "history_id": 641452513i64, "order_id": 315992721i64, "side": "ask", "price": "1.0865", "initial_amount": "984", "filled_amount": "0", "cancelled_amount": "0", "event_type": "make", "order_status": "open", "created_at": 1759224893638i64 }),
        ];
        let order = order_from_events("XPL-USDC", &events).unwrap();
        assert!(matches!((order.status, order.side), (OrderStatus::Canceled, OrderSide::Sell)));
        assert_eq!((order.filled_quantity, order.price, order.quantity), (dec!(0), dec!(1.0865), dec!(984)));
        assert!(order_from_events("XPL-USDC", &[]).is_none());
    }

    #[test]
    fn a_summarised_order_uses_the_average_fill_when_there_is_one() {
        let open = json!({ "order_id": 5, "side": "ask", "initial_price": "1.0865", "average_filled_price": "0", "amount": "984", "filled_amount": "0", "order_status": "open", "created_at": 1759224893638i64 });
        let o = order_from_summary("XPL-USDC", &open);
        assert!(matches!(o.status, OrderStatus::New));
        assert_eq!((o.price, o.filled_quantity), (dec!(1.0865), dec!(0)));
        let part = json!({ "order_id": 6, "side": "bid", "initial_price": "50", "average_filled_price": "49.5", "amount": "2", "filled_amount": "1", "order_status": "open", "created_at": 1 });
        let o = order_from_summary("SOL-USDC", &part);
        assert!(matches!((o.status, o.side), (OrderStatus::PartiallyFilled, OrderSide::Buy)));
        assert_eq!(o.price, dec!(49.5));
    }

    #[test]
    fn parses_candles_and_intervals() {
        let c = json!({ "t": 1748954160000i64, "T": 1748954220000i64, "s": "BTC", "i": "1m", "o": "105376", "c": "105380", "h": "105390", "l": "105370", "v": "0.00022", "n": 2 });
        let k = kline_from_candle(&c).unwrap();
        assert_eq!((k.open_time, k.close_time), (1748954160000, 1748954220000));
        assert_eq!((k.open, k.high, k.low, k.close, k.volume), (dec!(105376), dec!(105390), dec!(105370), dec!(105380), dec!(0.00022)));
        assert_eq!(interval_ms("15m"), Some(900_000));
        assert_eq!(interval_ms("x"), None);
    }

    #[test]
    fn business_codes_read_as_plain_reasons() {
        assert_eq!(business_error(5), Some("insufficient balance"));
        assert_eq!(business_error(7), Some("order is below the minimum size"));
        assert_eq!(business_error(999), None);
    }

    /// Signature check against the venue's TEST network with a key made on
    /// the spot: no funds, no real account, nothing is created. The same
    /// request is sent twice, once signed correctly and once with a payload
    /// changed after signing. The venue must refuse the tampered one for its
    /// signature and must NOT name the signature when refusing the good one
    /// (an unknown account is refused for a different reason).
    /// `cargo test --lib pacifica_testnet_signature -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_testnet_signature_is_accepted() {
        let key = Keypair::new();
        let account = key.pubkey().to_string();
        let timestamp = chrono::Utc::now().timestamp_millis() as u64;
        let payload = json!({ "symbol": "BTC", "leverage": 2 });
        // Five minutes, the window the wallet-connect flow gives a user to sign.
        let window: u64 = 300_000;
        let message = signing_message("update_leverage", timestamp, window, &payload);
        let signature = key.sign_message(message.as_bytes()).to_string();
        let client = reqwest::Client::new();
        let send = |leverage: u32| {
            let body = json!({
                "account": account, "agent_wallet": null, "signature": signature,
                "timestamp": timestamp, "expiry_window": window,
                "symbol": "BTC", "leverage": leverage,
            });
            let request = client.post(format!("{TESTNET_API}/account/leverage")).json(&body);
            async move {
                let resp = request.send().await.unwrap();
                (resp.status().as_u16(), resp.text().await.unwrap())
            }
        };
        let (good_status, good) = send(2).await;
        let (bad_status, bad) = send(3).await;
        println!("signed correctly: {good_status} {good}\ntampered: {bad_status} {bad}");
        assert!(bad.contains("signature") || bad.to_lowercase().contains("verif"), "tampered request was not refused for its signature: {bad}");
        assert!(!good.contains("signature_verification_failed") && !good.contains("signed_message_invalid"), "{good}");
        assert_ne!(good, bad, "the venue answered both requests the same way");
    }

    /// Order round trip on the venue's TEST network only (the network is
    /// hard-coded here, so this can never reach the main network). Needs a
    /// funded test account and an agent key bound to it, read from the
    /// environment so neither is ever written down:
    ///   PACIFICA_TEST_ACCOUNT    the wallet address of the test account
    ///   PACIFICA_TEST_AGENT_KEY  the bound agent's secret key (base58)
    /// `cargo test --lib pacifica_testnet_order -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_testnet_order_round_trip() {
        let _ = dotenvy::dotenv();
        let (Ok(account), Ok(agent)) = (std::env::var("PACIFICA_TEST_ACCOUNT"), std::env::var("PACIFICA_TEST_AGENT_KEY")) else {
            panic!("set PACIFICA_TEST_ACCOUNT and PACIFICA_TEST_AGENT_KEY");
        };
        let broker = PacificaBroker::new(account, agent, true).unwrap();
        let symbol = "SOL-USDC";
        let request = |side: OrderSide, order_type: OrderType, quantity: Decimal, price: Option<Decimal>| OrderRequest {
            symbol: symbol.to_string(),
            side,
            order_type,
            quantity,
            price,
            stop_price: None,
            time_in_force: price.map(|_| TimeInForce::GTC),
            leverage: Some(2),
            contract_type: ContractType::LinearPerpetual,
            margin_mode: None,
            collateral: None,
            client_order_id: None,
            maker_first: false,
        };
        let sol_position = |positions: Vec<Position>| positions.into_iter().find(|p| p.symbol.starts_with("SOL"));

        let before = broker.get_balances().await.unwrap();
        println!("balances before: {before:?}");
        let md = broker.get_market_data(symbol).await.unwrap();
        let filters = broker.get_symbol_filters(symbol).await.unwrap().unwrap();
        println!("quote: bid {} ask {}; filters {filters:?}", md.bid_price, md.ask_price);
        let step = filters.step_size.unwrap();
        // About 25 USD of SOL, rounded up to the lot size.
        let quantity = ((dec!(25) / md.ask_price) / step).ceil() * step;

        // 1. Market buy opens a long.
        let bought = broker.place_order(request(OrderSide::Buy, OrderType::Market, quantity, None)).await.unwrap();
        println!("market buy: {bought:?}");
        assert!(matches!(bought.status, OrderStatus::Filled), "{bought:?}");
        assert_eq!(bought.filled_quantity, quantity);
        assert!(bought.price > Decimal::ZERO);
        let found = broker.get_order(symbol, &bought.id).await.unwrap();
        assert_eq!(found.filled_quantity, quantity, "{found:?}");
        let long = sol_position(broker.get_positions().await.unwrap()).expect("a SOL position after the buy");
        println!("position: {long:?}");
        assert!(matches!(long.side, OrderSide::Buy) && long.size >= quantity);

        // 2. A limit buy well under the market rests, is found, and cancels.
        let tick = filters.tick_size.unwrap();
        let far = ((md.bid_price * dec!(0.9)) / tick).floor() * tick;
        let resting = broker.place_order(request(OrderSide::Buy, OrderType::Limit, quantity, Some(far))).await.unwrap();
        println!("resting limit: {resting:?}");
        assert!(matches!(resting.status, OrderStatus::New), "{resting:?}");
        broker.cancel_order(symbol, &resting.id).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let cancelled = broker.get_order(symbol, &resting.id).await.unwrap();
        println!("after cancel: {cancelled:?}");
        assert!(matches!(cancelled.status, OrderStatus::Canceled), "{cancelled:?}");

        // 3. Market sell of the same size closes what step 1 opened.
        let sold = broker.place_order(request(OrderSide::Sell, OrderType::Market, quantity, None)).await.unwrap();
        println!("market sell: {sold:?}");
        assert!(matches!(sold.status, OrderStatus::Filled), "{sold:?}");
        let after = sol_position(broker.get_positions().await.unwrap());
        let left = after.map(|p| p.size).unwrap_or_default();
        assert_eq!(left, long.size - quantity, "position did not shrink by the sold size");
        println!("balances after: {:?}", broker.get_balances().await.unwrap());
    }

    /// The paths a default bot uses, on the TEST network only: spot mode (the
    /// perpetual at 1x, sells only to close), a stop order, and finding an
    /// order by the id the bot gave it. Same environment as the round trip.
    /// `cargo test --lib pacifica_testnet_spot_mode -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_testnet_spot_mode_and_stop() {
        let (Ok(account), Ok(agent)) = (std::env::var("PACIFICA_TEST_ACCOUNT"), std::env::var("PACIFICA_TEST_AGENT_KEY")) else {
            panic!("set PACIFICA_TEST_ACCOUNT and PACIFICA_TEST_AGENT_KEY");
        };
        let broker = PacificaBroker::new(account, agent, true).unwrap();
        let symbol = "SOLUSDT";
        let request = |side: OrderSide, order_type: OrderType, quantity: Decimal, stop: Option<Decimal>, cloid: Option<String>| OrderRequest {
            symbol: symbol.to_string(),
            side,
            order_type,
            quantity,
            price: None,
            stop_price: stop,
            time_in_force: None,
            leverage: None,
            contract_type: ContractType::Spot,
            margin_mode: None,
            collateral: None,
            client_order_id: cloid,
            maker_first: false,
        };
        let sol_position = |positions: Vec<Position>| positions.into_iter().find(|p| p.symbol.starts_with("SOL"));
        assert!(sol_position(broker.get_positions().await.unwrap()).is_none(), "start flat");

        // A spot sell with nothing held must be refused, never open a short.
        let refused = broker.place_order(request(OrderSide::Sell, OrderType::Market, dec!(0.43), None, None)).await;
        println!("sell with nothing held: {:?}", refused.as_ref().map_err(|e| e.to_string()));
        assert!(refused.is_err() || matches!(refused.as_ref().unwrap().status, OrderStatus::Rejected | OrderStatus::Canceled));
        assert!(sol_position(broker.get_positions().await.unwrap()).is_none(), "a spot sell opened a short");

        let md = broker.get_market_data(symbol).await.unwrap();
        let quantity = (dec!(25) / md.ask_price).round_dp(2) + dec!(0.01);
        let cloid = format!("agon-test-{}", chrono::Utc::now().timestamp_millis());
        let bought = broker.place_order(request(OrderSide::Buy, OrderType::Market, quantity, None, Some(cloid.clone()))).await.unwrap();
        println!("spot buy: {bought:?}");
        assert!(matches!(bought.status, OrderStatus::Filled) && bought.filled_quantity == quantity, "{bought:?}");
        let by_cloid = broker.get_order_by_client_id(symbol, &cloid).await.unwrap();
        println!("found by client id: {by_cloid:?}");
        assert_eq!(by_cloid.id, bought.id);
        assert_eq!(by_cloid.filled_quantity, quantity);
        let held = sol_position(broker.get_positions().await.unwrap()).expect("a position after the buy");
        println!("held: {held:?}");
        assert!(matches!(held.side, OrderSide::Buy));

        // A protective stop under the market rests and cancels.
        let trigger = (md.bid_price * dec!(0.9)).round_dp(2);
        let stop = broker.place_order(request(OrderSide::Sell, OrderType::Stop, quantity, Some(trigger), None)).await.unwrap();
        println!("stop: {stop:?}");
        assert!(matches!(stop.status, OrderStatus::New), "{stop:?}");
        broker.cancel_order(symbol, &stop.id).await.unwrap();

        let sold = broker.place_order(request(OrderSide::Sell, OrderType::Market, quantity, None, None)).await.unwrap();
        println!("spot sell: {sold:?}");
        assert!(matches!(sold.status, OrderStatus::Filled) && sold.filled_quantity == quantity, "{sold:?}");
        assert!(sol_position(broker.get_positions().await.unwrap()).is_none(), "position still open");
        println!("balances after: {:?}", broker.get_balances().await.unwrap());
    }

    /// Live read-only check against the public API: no key, no orders.
    /// `cargo test --lib pacifica_live -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_live_market_data_reads() {
        let broker = PacificaBroker::new(String::new(), String::new(), false).unwrap();
        let symbols = broker.get_symbols().await.unwrap();
        assert!(symbols.len() > 20 && symbols.contains(&"SOL-USDC".to_string()));
        let md = broker.get_market_data("SOLUSDT").await.unwrap();
        assert!(md.bid_price > Decimal::ZERO && md.ask_price >= md.bid_price);
        let filters = broker.get_symbol_filters("BTC-USDC").await.unwrap().unwrap();
        assert!(filters.tick_size.unwrap() > Decimal::ZERO && filters.step_size.unwrap() > Decimal::ZERO);
        let klines = broker.get_klines("BTCUSDT", "1h", Some(24)).await.unwrap();
        assert!(klines.len() >= 20, "got {} candles", klines.len());
        println!("{} markets, SOL {}/{}, {} candles", symbols.len(), md.bid_price, md.ask_price, klines.len());
        // An order without an agent key must be refused before any request.
        let refused = broker
            .set_leverage("SOL-USDC", 2)
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("agent key not configured"), "{refused}");
    }
}
