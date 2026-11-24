//! Hyperliquid (on-chain perpetuals order book) broker.
//!
//! Hyperliquid is a CLOB exchange running on its own L1. Orders are signed
//! EIP-712 messages POSTed to `/exchange`; there is no gas per trade.
//!
//! **Custody model — agent wallets.** The user's own wallet (MetaMask etc.)
//! signs ONE `approveAgent` message authorising a keypair we generate. That
//! agent key can place and cancel orders for the user's account but the
//! protocol does not let it withdraw or transfer funds. So credentials map as:
//!
//! - `api_key`    = the user's master wallet address (whose account we trade)
//! - `secret_key` = the agent's private key (signs orders; cannot withdraw)
//!
//! Onboarding lives in `api/hyperliquid_agent.rs`; the user never pastes a key.
//!
//! **Spot contract type.** Hyperliquid's spot book only lists a handful of
//! pairs, so `ContractType::Spot` orders are routed to the perp at 1x with
//! every sell marked reduce-only — a long-only spot strategy gets the same
//! exposure and can never open a short by accident.

use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use ethers::signers::{LocalWallet, Signer};
use ethers::types::H256;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::prelude::*;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha3::{Digest, Keccak256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const MAINNET_API: &str = "https://api.hyperliquid.xyz";
const TESTNET_API: &str = "https://api.hyperliquid-testnet.xyz";
const MAINNET_WS: &str = "wss://api.hyperliquid.xyz/ws";
const TESTNET_WS: &str = "wss://api.hyperliquid-testnet.xyz/ws";

/// Aggressive-limit band for "market" orders. Hyperliquid has no true market
/// order; the official SDKs send an IOC limit 5% through the mid.
const MARKET_SLIPPAGE: &str = "0.05";
/// Hyperliquid rejects orders under $10 notional.
const MIN_NOTIONAL_USD: i64 = 10;
const META_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
struct AssetInfo {
    index: u32,
    sz_decimals: u32,
    max_leverage: u32,
}

/// Process-global `meta` cache keyed by API host — broker instances are
/// constructed per operation, so a per-instance cache would never hit.
fn meta_cache() -> &'static Mutex<HashMap<&'static str, (Instant, HashMap<String, AssetInfo>)>> {
    static CACHE: OnceLock<Mutex<HashMap<&'static str, (Instant, HashMap<String, AssetInfo>)>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Nonces must be unique per signer; ms timestamps collide when two orders go
/// out in the same millisecond, so hand out `max(now, last + 1)`.
fn next_nonce() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = chrono::Utc::now().timestamp_millis() as u64;
    let mut prev = LAST.load(Ordering::Relaxed);
    loop {
        let candidate = now.max(prev + 1);
        match LAST.compare_exchange_weak(prev, candidate, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => return candidate,
            Err(actual) => prev = actual,
        }
    }
}

/// Map any canonical pair (`BTCUSDT`, `BTC/USDC`, `1000PEPE-USDT`) to a
/// Hyperliquid coin name. Hyperliquid quotes every perp in USDC and lists
/// 1000x-denominated memecoins with a `k` prefix (`kPEPE`).
pub fn coin_for_symbol(symbol: &str) -> String {
    let base = crate::brokers::symbols::split_symbol(symbol)
        .map(|(base, _)| base)
        .unwrap_or_else(|| symbol.trim().to_ascii_uppercase());
    match base.strip_prefix("1000") {
        Some(rest) if !rest.is_empty() => format!("k{rest}"),
        _ => base,
    }
}

// ─── Wire formatting ────────────────────────────────────────────────────────

/// Hyperliquid's `float_to_wire`: plain decimal, no trailing zeros, no exponent.
fn to_wire(value: Decimal) -> String {
    let s = value.normalize().to_string();
    if s == "-0" { "0".to_string() } else { s }
}

/// Perp prices: at most 5 significant figures AND at most `6 - szDecimals`
/// decimals. Integer prices are always valid regardless of significant figures.
fn round_perp_price(px: Decimal, sz_decimals: u32) -> Decimal {
    if px <= Decimal::ZERO {
        return px;
    }
    let max_decimals = 6u32.saturating_sub(sz_decimals);
    let int_digits = px.trunc().to_string().trim_start_matches('-').len() as u32;
    let sig_decimals = if px >= Decimal::ONE { 5u32.saturating_sub(int_digits) } else {
        // For px < 1, keep 5 significant figures after the leading zeros.
        let scaled = px.normalize().to_string();
        let frac = scaled.split('.').nth(1).unwrap_or("");
        let leading_zeros = frac.chars().take_while(|c| *c == '0').count() as u32;
        leading_zeros + 5
    };
    px.round_dp_with_strategy(sig_decimals.min(max_decimals), RoundingStrategy::MidpointNearestEven)
}

fn round_size(sz: Decimal, sz_decimals: u32) -> Decimal {
    sz.round_dp_with_strategy(sz_decimals, RoundingStrategy::ToZero)
}

/// Hyperliquid cloids are exactly 16 bytes. Derive one deterministically from
/// our free-form client order id so the reconciliation worker can re-derive it.
fn cloid_for(client_order_id: &str) -> String {
    let hash = Keccak256::digest(client_order_id.as_bytes());
    format!("0x{}", hex::encode(&hash[..16]))
}

// ─── MessagePack (ordered) ─────────────────────────────────────────────────
//
// The action hash is keccak(msgpack(action) ‖ nonce ‖ vault flag). Hyperliquid
// re-serialises with the Python SDK's key order, so map keys MUST be emitted in
// exactly the order below — a generic serializer that sorts keys would produce
// signatures the exchange rejects as coming from a different address.

enum Mp {
    Str(String),
    UInt(u64),
    Bool(bool),
    Arr(Vec<Mp>),
    Map(Vec<(&'static str, Mp)>),
}

fn mp_encode(value: &Mp, out: &mut Vec<u8>) {
    match value {
        Mp::Str(s) => mp_str(s, out),
        Mp::UInt(n) => {
            let n = *n;
            if n < 128 {
                out.push(n as u8);
            } else if n <= u8::MAX as u64 {
                out.extend_from_slice(&[0xcc, n as u8]);
            } else if n <= u16::MAX as u64 {
                out.push(0xcd);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            } else if n <= u32::MAX as u64 {
                out.push(0xce);
                out.extend_from_slice(&(n as u32).to_be_bytes());
            } else {
                out.push(0xcf);
                out.extend_from_slice(&n.to_be_bytes());
            }
        }
        Mp::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        Mp::Arr(items) => {
            let n = items.len();
            if n < 16 {
                out.push(0x90 | n as u8);
            } else {
                out.push(0xdc);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            }
            for item in items {
                mp_encode(item, out);
            }
        }
        Mp::Map(entries) => {
            let n = entries.len();
            if n < 16 {
                out.push(0x80 | n as u8);
            } else {
                out.push(0xde);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            }
            for (k, v) in entries {
                mp_str(k, out);
                mp_encode(v, out);
            }
        }
    }
}

fn mp_str(s: &str, out: &mut Vec<u8>) {
    let n = s.len();
    if n < 32 {
        out.push(0xa0 | n as u8);
    } else if n <= u8::MAX as usize {
        out.extend_from_slice(&[0xd9, n as u8]);
    } else {
        out.push(0xda);
        out.extend_from_slice(&(n as u16).to_be_bytes());
    }
    out.extend_from_slice(s.as_bytes());
}

/// JSON twin of an `Mp` value — the body we POST must match what we hashed.
fn mp_to_json(value: &Mp) -> Value {
    match value {
        Mp::Str(s) => Value::String(s.clone()),
        Mp::UInt(n) => json!(n),
        Mp::Bool(b) => json!(b),
        Mp::Arr(items) => Value::Array(items.iter().map(mp_to_json).collect()),
        Mp::Map(entries) => {
            let mut map = serde_json::Map::new();
            for (k, v) in entries {
                map.insert((*k).to_string(), mp_to_json(v));
            }
            Value::Object(map)
        }
    }
}

// ─── EIP-712 "phantom agent" signing for L1 actions ────────────────────────

fn keccak(data: &[u8]) -> [u8; 32] {
    Keccak256::digest(data).into()
}

fn u256_be(n: u64) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[24..].copy_from_slice(&n.to_be_bytes());
    out
}

/// Digest the agent key signs for an L1 action (order / cancel / leverage):
/// EIP-712 `Agent { source, connectionId }` under the fixed `Exchange` domain
/// (chainId 1337), where connectionId = keccak(msgpack(action) ‖ nonce ‖ 0x00).
fn l1_action_digest(action: &Mp, nonce: u64, is_mainnet: bool) -> [u8; 32] {
    let mut data = Vec::with_capacity(128);
    mp_encode(action, &mut data);
    data.extend_from_slice(&nonce.to_be_bytes());
    data.push(0x00); // no vault address
    let connection_id = keccak(&data);

    let domain_type = keccak(
        b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
    );
    let mut domain = Vec::with_capacity(160);
    domain.extend_from_slice(&domain_type);
    domain.extend_from_slice(&keccak(b"Exchange"));
    domain.extend_from_slice(&keccak(b"1"));
    domain.extend_from_slice(&u256_be(1337));
    domain.extend_from_slice(&[0u8; 32]);
    let domain_separator = keccak(&domain);

    let agent_type = keccak(b"Agent(string source,bytes32 connectionId)");
    let source: &[u8] = if is_mainnet { b"a" } else { b"b" };
    let mut agent = Vec::with_capacity(96);
    agent.extend_from_slice(&agent_type);
    agent.extend_from_slice(&keccak(source));
    agent.extend_from_slice(&connection_id);
    let struct_hash = keccak(&agent);

    let mut digest = Vec::with_capacity(66);
    digest.extend_from_slice(&[0x19, 0x01]);
    digest.extend_from_slice(&domain_separator);
    digest.extend_from_slice(&struct_hash);
    keccak(&digest)
}

fn sign_digest(wallet: &LocalWallet, digest: [u8; 32]) -> BrokerResult<Value> {
    let sig = wallet.sign_hash(H256::from(digest))?;
    let word = |n: ethers::types::U256| {
        let mut buf = [0u8; 32];
        n.to_big_endian(&mut buf);
        format!("0x{}", hex::encode(buf))
    };
    Ok(json!({ "r": word(sig.r), "s": word(sig.s), "v": sig.v }))
}

// ─── Broker ────────────────────────────────────────────────────────────────

pub struct HyperliquidBroker {
    client: Client,
    /// The account being traded — the user's master wallet address.
    account: String,
    /// Agent key that signs orders. `None` for public-data-only instances.
    agent: Option<LocalWallet>,
    is_mainnet: bool,
}

impl HyperliquidBroker {
    /// `account_address` is the user's wallet; `agent_private_key` the approved
    /// agent's key. Either may be empty for public market-data use.
    pub fn new(account_address: String, agent_private_key: String, is_testnet: bool) -> BrokerResult<Self> {
        let agent = match agent_private_key.trim().trim_start_matches("0x") {
            "" | "dummy" => None,
            key => Some(
                key.parse::<LocalWallet>()
                    .map_err(|e| format!("invalid Hyperliquid agent key: {e}"))?,
            ),
        };
        if let Some(agent) = &agent {
            // A key whose address IS the account is the user's master key, which
            // can withdraw. Refuse it — we only ever hold withdraw-less agents.
            if format!("{:#x}", agent.address()).eq_ignore_ascii_case(account_address.trim()) {
                return Err("Refusing a Hyperliquid master key: approve an agent wallet instead".into());
            }
        }
        Ok(Self {
            client: build_low_latency_client(),
            account: account_address.trim().to_ascii_lowercase(),
            agent,
            is_mainnet: !is_testnet,
        })
    }

    fn api(&self) -> &'static str {
        if self.is_mainnet { MAINNET_API } else { TESTNET_API }
    }

    async fn info(&self, body: Value) -> BrokerResult<Value> {
        let resp = self
            .client
            .post(format!("{}/info", self.api()))
            .json(&body)
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            return Err(format!("Hyperliquid /info {status}: {text}").into());
        }
        Ok(serde_json::from_str(&text)?)
    }

    /// Sign and submit an L1 action; returns the `response.data` payload.
    async fn exchange(&self, action: Mp) -> BrokerResult<Value> {
        let agent = self
            .agent
            .as_ref()
            .ok_or("Hyperliquid agent key not configured for this account")?;
        let nonce = next_nonce();
        let digest = l1_action_digest(&action, nonce, self.is_mainnet);
        let body = json!({
            "action": mp_to_json(&action),
            "nonce": nonce,
            "signature": sign_digest(agent, digest)?,
            "vaultAddress": Value::Null,
        });
        let resp = self
            .client
            .post(format!("{}/exchange", self.api()))
            .json(&body)
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            return Err(format!("Hyperliquid /exchange {status}: {text}").into());
        }
        let parsed: Value = serde_json::from_str(&text)?;
        if parsed["status"] != "ok" {
            return Err(format!("Hyperliquid rejected action: {}", parsed["response"]).into());
        }
        Ok(parsed["response"]["data"].clone())
    }

    async fn asset_map(&self) -> BrokerResult<HashMap<String, AssetInfo>> {
        let host = self.api();
        if let Some((at, map)) = meta_cache().lock().unwrap().get(host) {
            if at.elapsed() < META_TTL {
                return Ok(map.clone());
            }
        }
        let meta = self.info(json!({ "type": "meta" })).await?;
        let universe = meta["universe"].as_array().ok_or("Hyperliquid meta: no universe")?;
        let mut map = HashMap::with_capacity(universe.len());
        for (index, asset) in universe.iter().enumerate() {
            if asset["isDelisted"].as_bool().unwrap_or(false) {
                continue;
            }
            let Some(name) = asset["name"].as_str() else { continue };
            map.insert(
                name.to_string(),
                AssetInfo {
                    index: index as u32,
                    sz_decimals: asset["szDecimals"].as_u64().unwrap_or(0) as u32,
                    max_leverage: asset["maxLeverage"].as_u64().unwrap_or(1) as u32,
                },
            );
        }
        meta_cache().lock().unwrap().insert(host, (Instant::now(), map.clone()));
        Ok(map)
    }

    async fn asset(&self, symbol: &str) -> BrokerResult<(String, AssetInfo)> {
        let coin = coin_for_symbol(symbol);
        let info = self
            .asset_map()
            .await?
            .get(&coin)
            .cloned()
            .ok_or_else(|| format!("{coin} is not listed on Hyperliquid"))?;
        Ok((coin, info))
    }

    async fn mid(&self, coin: &str) -> BrokerResult<Decimal> {
        let mids = self.info(json!({ "type": "allMids" })).await?;
        mids[coin]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .ok_or_else(|| format!("no mid price for {coin}").into())
    }

    fn update_leverage_action(asset: u32, is_cross: bool, leverage: u32) -> Mp {
        Mp::Map(vec![
            ("type", Mp::Str("updateLeverage".into())),
            ("asset", Mp::UInt(asset as u64)),
            ("isCross", Mp::Bool(is_cross)),
            ("leverage", Mp::UInt(leverage as u64)),
        ])
    }

    async fn current_margin_is_cross(&self, coin: &str) -> bool {
        match self
            .info(json!({ "type": "activeAssetData", "user": self.account, "coin": coin }))
            .await
        {
            Ok(v) => v["leverage"]["type"] == "cross",
            Err(_) => false,
        }
    }

    fn parse_order_status(&self, symbol: &str, v: &Value) -> BrokerResult<OrderResponse> {
        if v["status"] == "unknownOid" {
            return Err(format!("Hyperliquid has no order {symbol}").into());
        }
        let order = &v["order"]["order"];
        let dec = |key: &str| {
            order[key].as_str().and_then(|s| Decimal::from_str(s).ok()).unwrap_or_default()
        };
        let orig = dec("origSz");
        let remaining = dec("sz");
        let filled = (orig - remaining).max(Decimal::ZERO);
        let status = match v["order"]["status"].as_str().unwrap_or("") {
            "open" | "triggered" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
            "open" | "triggered" => OrderStatus::New,
            "filled" => OrderStatus::Filled,
            "rejected" | "minTradeNtlRejected" | "perpMarginRejected" | "tickRejected"
            | "badAloPxRejected" | "iocCancelRejected" => OrderStatus::Rejected,
            _ => OrderStatus::Canceled,
        };
        let ts = order["timestamp"].as_i64().unwrap_or(0);
        Ok(OrderResponse {
            id: order["oid"].as_u64().map(|o| o.to_string()).unwrap_or_default(),
            symbol: symbol.to_string(),
            side: if order["side"] == "B" { OrderSide::Buy } else { OrderSide::Sell },
            quantity: orig,
            filled_quantity: filled,
            price: dec("limitPx"),
            quoted_price: None,
            execution_fee_cost: None,
            network_cost: Some(Decimal::ZERO),
            status,
            created_at: chrono::DateTime::from_timestamp_millis(ts).unwrap_or_else(chrono::Utc::now),
        })
    }

    /// Build, sign and send one order. `place_order` routes here directly, or
    /// twice (post-only then taker) for maker-first orders.
    async fn submit(&self, order: &OrderRequest, opts: SubmitOpts) -> BrokerResult<OrderResponse> {
        let (coin, info) = self.asset(&order.symbol).await?;
        let is_buy = matches!(order.side, OrderSide::Buy);
        let spot_mode = !order.contract_type.is_derivative();

        let requested_leverage = if spot_mode { Some(1) } else { order.leverage };
        if let Some(lev) = requested_leverage.filter(|_| opts.set_leverage) {
            let lev = lev.clamp(1, info.max_leverage.max(1));
            let is_cross = matches!(order.margin_mode, Some(MarginMode::Cross));
            self.exchange(Self::update_leverage_action(info.index, is_cross, lev)).await?;
        }

        let size = round_size(order.quantity, info.sz_decimals);
        if size <= Decimal::ZERO {
            return Err(format!(
                "order size {} rounds to zero at {coin}'s {} size decimals",
                order.quantity, info.sz_decimals
            )
            .into());
        }

        let slip = Decimal::from_str(MARKET_SLIPPAGE)?;
        let aggressive = |ref_px: Decimal| {
            let px = if is_buy { ref_px * (Decimal::ONE + slip) } else { ref_px * (Decimal::ONE - slip) };
            round_perp_price(px, info.sz_decimals)
        };
        let mut quoted_price = None;
        let (limit_px, order_type) = match order.order_type {
            OrderType::Market => {
                let mid = self.mid(&coin).await?;
                quoted_price = Some(mid);
                (aggressive(mid), Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Ioc".into()))]))]))
            }
            OrderType::Limit => {
                let px = order.price.ok_or("limit order requires a price")?;
                let tif = match order.time_in_force {
                    _ if opts.post_only => "Alo",
                    Some(TimeInForce::IOC) | Some(TimeInForce::FOK) => "Ioc",
                    _ => "Gtc",
                };
                (
                    round_perp_price(px, info.sz_decimals),
                    Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str(tif.into()))]))]),
                )
            }
            OrderType::Stop | OrderType::StopLimit => {
                let trigger = order.stop_price.ok_or("stop order requires a stop_price")?;
                let trigger = round_perp_price(trigger, info.sz_decimals);
                let is_market = order.order_type == OrderType::Stop;
                let px = if is_market {
                    aggressive(trigger)
                } else {
                    round_perp_price(order.price.ok_or("stop-limit order requires a price")?, info.sz_decimals)
                };
                (
                    px,
                    Mp::Map(vec![(
                        "trigger",
                        Mp::Map(vec![
                            ("isMarket", Mp::Bool(is_market)),
                            ("triggerPx", Mp::Str(to_wire(trigger))),
                            ("tpsl", Mp::Str("sl".into())),
                        ]),
                    )]),
                )
            }
        };

        let mut wire = vec![
            ("a", Mp::UInt(info.index as u64)),
            ("b", Mp::Bool(is_buy)),
            ("p", Mp::Str(to_wire(limit_px))),
            ("s", Mp::Str(to_wire(size))),
            // Spot-mode sells only ever close the long — never open a short.
            ("r", Mp::Bool(spot_mode && !is_buy)),
            ("t", order_type),
        ];
        if let Some(cid) = order.client_order_id.as_deref() {
            wire.push(("c", Mp::Str(cloid_for(&format!("{cid}{}", opts.cloid_suffix)))));
        }
        let builder = self.approved_builder().await;
        let mut action = vec![
            ("type", Mp::Str("order".into())),
            ("orders", Mp::Arr(vec![Mp::Map(wire)])),
            ("grouping", Mp::Str("na".into())),
        ];
        if let Some((address, fee_tenths_bps)) = &builder {
            action.push((
                "builder",
                Mp::Map(vec![("b", Mp::Str(address.clone())), ("f", Mp::UInt(*fee_tenths_bps))]),
            ));
        }
        let action = Mp::Map(action);

        let data = self.exchange(action).await?;
        let status = &data["statuses"][0];
        if let Some(err) = status["error"].as_str() {
            return Err(format!("Hyperliquid order rejected: {err}").into());
        }
        let dec = |v: &Value| v.as_str().and_then(|s| Decimal::from_str(s).ok());
        let (id, filled, avg_px, status) = if let Some(f) = status.get("filled") {
            let filled = dec(&f["totalSz"]).unwrap_or(size);
            let st = if filled >= size { OrderStatus::Filled } else { OrderStatus::PartiallyFilled };
            (f["oid"].as_u64(), filled, dec(&f["avgPx"]).unwrap_or(limit_px), st)
        } else if let Some(r) = status.get("resting") {
            (r["oid"].as_u64(), Decimal::ZERO, limit_px, OrderStatus::New)
        } else if status == "waitingForTrigger" || status == "waitingForFill" {
            (None, Decimal::ZERO, limit_px, OrderStatus::New)
        } else {
            return Err(format!("unexpected Hyperliquid order status: {status}").into());
        };

        // Estimate for the immediate fill only (an Alo order never fills on
        // entry, so an immediate fill is always taker). userFills is the
        // authoritative record; this is the pre-reconciliation figure.
        let rate = TAKER_FEE_RATE + builder_rate(&builder);
        let fee = (filled * avg_px * rate).round_dp(6);
        Ok(OrderResponse {
            id: id.map(|o| o.to_string()).unwrap_or_default(),
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: size,
            filled_quantity: filled,
            price: avg_px,
            quoted_price,
            execution_fee_cost: Some(fee),
            network_cost: Some(Decimal::ZERO),
            status,
            created_at: chrono::Utc::now(),
        })
    }

    /// Maker-first "market" order: post-only at the touch (best bid to buy,
    /// best ask to sell), wait up to `maker_wait()` for fills at the 1.5 bps
    /// maker fee, then cancel and send only the unfilled remainder as a taker
    /// IOC (4.5 bps). If the price has already moved through the touch, the
    /// post-only is rejected and we go straight to taker.
    async fn place_maker_first(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let (coin, info) = self.asset(&order.symbol).await?;
        let is_buy = matches!(order.side, OrderSide::Buy);
        let book = self.info(json!({ "type": "l2Book", "coin": coin })).await?;
        let level = |side: usize| {
            book["levels"][side][0]["px"].as_str().and_then(|s| Decimal::from_str(s).ok())
        };
        let (Some(bid), Some(ask)) = (level(0), level(1)) else {
            return self.submit(&order, SubmitOpts::TAKER).await;
        };
        let mut maker = order.clone();
        maker.order_type = OrderType::Limit;
        maker.price = Some(if is_buy { bid } else { ask });
        let first = match self.submit(&maker, SubmitOpts::POST_ONLY).await {
            Ok(r) => r,
            // "Post only order would have immediately matched" — the touch moved.
            Err(e) if e.to_string().contains("Post only") => {
                return self.submit(&order, SubmitOpts { set_leverage: false, ..SubmitOpts::TAKER }).await;
            }
            Err(e) => return Err(e),
        };

        let size = first.quantity;
        let maker_px = first.price;
        let mut maker_filled = first.filled_quantity;
        let deadline = Instant::now() + maker_wait();
        while maker_filled < size && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_secs(2)).await;
            match self.get_order(&order.symbol, &first.id).await {
                Ok(st) if st.status == OrderStatus::Filled => maker_filled = size,
                Ok(st) if matches!(st.status, OrderStatus::Canceled | OrderStatus::Rejected) => {
                    maker_filled = st.filled_quantity;
                    break;
                }
                Ok(st) => maker_filled = st.filled_quantity,
                Err(_) => {} // transient; keep waiting
            }
        }
        if maker_filled < size {
            // Cancel can lose a race with a last-moment fill, so re-read after.
            let _ = self.cancel_order(&order.symbol, &first.id).await;
            if let Ok(st) = self.get_order(&order.symbol, &first.id).await {
                maker_filled = if st.status == OrderStatus::Filled { size } else { st.filled_quantity.max(maker_filled) };
            }
        }

        let remaining = round_size(size - maker_filled, info.sz_decimals);
        let mut taker: Option<OrderResponse> = None;
        if remaining > Decimal::ZERO {
            let mut rest = order.clone();
            rest.quantity = remaining;
            let opts = SubmitOpts { set_leverage: false, cloid_suffix: "-t", ..SubmitOpts::TAKER };
            match self.submit(&rest, opts).await {
                Ok(r) => taker = Some(r),
                // e.g. a sub-$10 remainder after a mostly-maker fill: keep what filled.
                Err(e) if maker_filled > Decimal::ZERO => {
                    tracing::warn!(symbol = %order.symbol, %remaining, error = %e,
                        "hyperliquid maker-first: taker remainder not placed");
                }
                Err(e) => return Err(e),
            }
        }

        let builder = self.approved_builder().await;
        let (taker_filled, taker_px, taker_fee) = taker
            .as_ref()
            .map(|t| (t.filled_quantity, t.price, t.execution_fee_cost.unwrap_or_default()))
            .unwrap_or_default();
        let filled = maker_filled + taker_filled;
        let avg_px = if filled > Decimal::ZERO {
            (maker_filled * maker_px + taker_filled * taker_px) / filled
        } else {
            maker_px
        };
        let maker_fee = maker_filled * maker_px * (MAKER_FEE_RATE + builder_rate(&builder));
        Ok(OrderResponse {
            id: first.id,
            symbol: order.symbol,
            side: order.side,
            quantity: size,
            filled_quantity: filled,
            price: avg_px,
            quoted_price: Some((bid + ask) / Decimal::TWO),
            execution_fee_cost: Some((maker_fee + taker_fee).round_dp(6)),
            network_cost: Some(Decimal::ZERO),
            status: if filled >= size { OrderStatus::Filled } else { OrderStatus::PartiallyFilled },
            created_at: chrono::Utc::now(),
        })
    }

    /// The platform's builder address and fee (tenths of a bp) — only when
    /// this user has approved at least that fee. Hyperliquid rejects orders
    /// carrying an unapproved builder fee, so an unapproved user simply
    /// trades without one.
    async fn approved_builder(&self) -> Option<(String, u64)> {
        let (address, fee) = builder_config()?;
        let key = format!("{}:{}", self.account, address);
        if let Some((at, approved)) = builder_cache().lock().unwrap().get(&key) {
            if at.elapsed() < META_TTL {
                return (*approved >= fee).then(|| (address, fee));
            }
        }
        let approved = self
            .info(json!({ "type": "maxBuilderFee", "user": self.account, "builder": address }))
            .await
            .ok()
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        builder_cache().lock().unwrap().insert(key, (Instant::now(), approved));
        (approved >= fee).then(|| (address, fee))
    }
}

#[derive(Clone, Copy)]
struct SubmitOpts {
    post_only: bool,
    set_leverage: bool,
    /// Appended to the client order id before hashing, so a maker-first
    /// order's taker leg gets its own cloid.
    cloid_suffix: &'static str,
}

impl SubmitOpts {
    const TAKER: Self = Self { post_only: false, set_leverage: true, cloid_suffix: "" };
    const POST_ONLY: Self = Self { post_only: true, set_leverage: true, cloid_suffix: "" };
}

/// Base-tier fees: 0.015% maker, 0.045% taker.
const MAKER_FEE_RATE: Decimal = Decimal::from_parts(15, 0, 0, false, 5);
const TAKER_FEE_RATE: Decimal = Decimal::from_parts(45, 0, 0, false, 5);

/// How long a maker-first order rests before the remainder goes taker.
fn maker_wait() -> Duration {
    let secs = std::env::var("HYPERLIQUID_MAKER_WAIT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(20);
    Duration::from_secs(secs.min(300))
}

/// `HYPERLIQUID_BUILDER_ADDRESS` + `HYPERLIQUID_BUILDER_FEE_TENTHS_BPS`
/// (10 = 1 bp = 0.01%). Unset or zero → no builder fee on any order.
/// Hyperliquid caps perp builder fees at 0.1% (100 tenths of a bp).
pub fn builder_config() -> Option<(String, u64)> {
    let address = std::env::var("HYPERLIQUID_BUILDER_ADDRESS").ok()?.trim().to_ascii_lowercase();
    if !(address.len() == 42 && address.starts_with("0x")) {
        return None;
    }
    let fee = std::env::var("HYPERLIQUID_BUILDER_FEE_TENTHS_BPS").ok()?.trim().parse::<u64>().ok()?;
    (1..=100).contains(&fee).then_some((address, fee))
}

fn builder_rate(builder: &Option<(String, u64)>) -> Decimal {
    builder.as_ref().map(|(_, f)| Decimal::new(*f as i64, 5)).unwrap_or_default()
}

fn builder_cache() -> &'static Mutex<HashMap<String, (Instant, u64)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (Instant, u64)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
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

fn kline_from_candle(c: &Value) -> Option<Kline> {
    let d = |k: &str| c[k].as_str().and_then(|s| Decimal::from_str(s).ok());
    Some(Kline {
        open_time: c["t"].as_i64()?,
        close_time: c["T"].as_i64()?,
        open: d("o")?,
        high: d("h")?,
        low: d("l")?,
        close: d("c")?,
        volume: d("v")?,
    })
}

#[async_trait]
impl Broker for HyperliquidBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Hyperliquid
    }

    /// `get_balances` reports `marginSummary.accountValue`, which already
    /// includes unrealized PnL.
    fn balances_include_unrealized_pnl(&self) -> bool {
        true
    }

    async fn get_symbol_filters(&self, symbol: &str) -> BrokerResult<Option<SymbolFilters>> {
        let (_, info) = self.asset(symbol).await?;
        Ok(Some(SymbolFilters {
            step_size: Some(Decimal::new(1, info.sz_decimals)),
            min_qty: Some(Decimal::new(1, info.sz_decimals)),
            min_notional: Some(Decimal::from(MIN_NOTIONAL_USD)),
            // Prices follow a significant-figure rule, not a fixed tick;
            // `place_order` rounds them itself.
            tick_size: None,
        }))
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let mut coins: Vec<String> = self.asset_map().await?.into_keys().collect();
        coins.sort();
        Ok(coins.into_iter().map(|c| format!("{c}-USDC")).collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let coin = coin_for_symbol(symbol);
        let book = self.info(json!({ "type": "l2Book", "coin": coin })).await?;
        let top = |side: usize| {
            book["levels"][side][0]["px"]
                .as_str()
                .and_then(|s| Decimal::from_str(s).ok())
        };
        let (bid, ask) = match (top(0), top(1)) {
            (Some(b), Some(a)) => (b, a),
            _ => return Err(format!("empty Hyperliquid book for {coin}").into()),
        };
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
        if order.maker_first && order.order_type == OrderType::Market {
            return self.place_maker_first(order).await;
        }
        self.submit(&order, SubmitOpts::TAKER).await
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let (_, info) = self.asset(symbol).await?;
        let oid: u64 = order_id.parse().map_err(|_| format!("bad Hyperliquid oid {order_id}"))?;
        let action = Mp::Map(vec![
            ("type", Mp::Str("cancel".into())),
            (
                "cancels",
                Mp::Arr(vec![Mp::Map(vec![("a", Mp::UInt(info.index as u64)), ("o", Mp::UInt(oid))])]),
            ),
        ]);
        let data = self.exchange(action).await?;
        if let Some(err) = data["statuses"][0]["error"].as_str() {
            return Err(format!("Hyperliquid cancel failed: {err}").into());
        }
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let oid: u64 = order_id.parse().map_err(|_| format!("bad Hyperliquid oid {order_id}"))?;
        let v = self
            .info(json!({ "type": "orderStatus", "user": self.account, "oid": oid }))
            .await?;
        self.parse_order_status(symbol, &v)
    }

    async fn get_order_by_client_id(&self, symbol: &str, client_order_id: &str) -> BrokerResult<OrderResponse> {
        let v = self
            .info(json!({ "type": "orderStatus", "user": self.account, "oid": cloid_for(client_order_id) }))
            .await?;
        self.parse_order_status(symbol, &v)
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let state = self
            .info(json!({ "type": "clearinghouseState", "user": self.account }))
            .await?;
        let dec = |v: &Value| v.as_str().and_then(|s| Decimal::from_str(s).ok()).unwrap_or_default();
        let account_value = dec(&state["marginSummary"]["accountValue"]);
        let withdrawable = dec(&state["withdrawable"]);
        Ok(vec![AccountBalance {
            asset: "USDC".to_string(),
            free: withdrawable,
            locked: (account_value - withdrawable).max(Decimal::ZERO),
        }])
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        let state = self
            .info(json!({ "type": "clearinghouseState", "user": self.account }))
            .await?;
        let mids = self.info(json!({ "type": "allMids" })).await.unwrap_or(Value::Null);
        let dec = |v: &Value| v.as_str().and_then(|s| Decimal::from_str(s).ok()).unwrap_or_default();
        let mut out = Vec::new();
        for ap in state["assetPositions"].as_array().into_iter().flatten() {
            let p = &ap["position"];
            let szi = dec(&p["szi"]);
            if szi.is_zero() {
                continue;
            }
            let coin = p["coin"].as_str().unwrap_or_default();
            let entry = dec(&p["entryPx"]);
            let mark = mids[coin].as_str().and_then(|s| Decimal::from_str(s).ok()).unwrap_or(entry);
            out.push(Position {
                symbol: format!("{coin}-USDC"),
                side: if szi > Decimal::ZERO { OrderSide::Buy } else { OrderSide::Sell },
                size: szi.abs(),
                entry_price: entry,
                mark_price: mark,
                unrealized_pnl: dec(&p["unrealizedPnl"]),
                leverage: p["leverage"]["value"].as_u64().map(|l| l as u32),
            });
        }
        Ok(out)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let (coin, info) = self.asset(symbol).await?;
        let lev = leverage.clamp(1, info.max_leverage.max(1));
        let is_cross = self.current_margin_is_cross(&coin).await;
        self.exchange(Self::update_leverage_action(info.index, is_cross, lev)).await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, margin_mode: MarginMode) -> BrokerResult<()> {
        // Hyperliquid sets margin mode and leverage in one action, so keep the
        // coin's current leverage and flip only the mode.
        let (coin, info) = self.asset(symbol).await?;
        let current = self
            .info(json!({ "type": "activeAssetData", "user": self.account, "coin": coin }))
            .await
            .ok()
            .and_then(|v| v["leverage"]["value"].as_u64())
            .unwrap_or(1) as u32;
        let is_cross = matches!(margin_mode, MarginMode::Cross);
        self.exchange(Self::update_leverage_action(info.index, is_cross, current)).await?;
        Ok(())
    }

    async fn get_klines(&self, symbol: &str, interval: &str, limit: Option<u32>) -> BrokerResult<Vec<Kline>> {
        let coin = coin_for_symbol(symbol);
        let step = interval_ms(interval).ok_or_else(|| format!("unsupported interval {interval}"))?;
        let end = chrono::Utc::now().timestamp_millis();
        // Hyperliquid serves at most 5000 candles per request.
        let count = limit.unwrap_or(500).min(5000) as i64;
        let body = json!({
            "type": "candleSnapshot",
            "req": { "coin": coin, "interval": interval, "startTime": end - step * count, "endTime": end }
        });
        let candles = self.info(body).await?;
        Ok(candles
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(kline_from_candle)
            .collect())
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let ws_url = if self.is_mainnet { MAINNET_WS } else { TESTNET_WS };
        let coin = coin_for_symbol(symbol);
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        tokio::spawn(async move {
            loop {
                if let Ok((stream, _)) = tokio_tungstenite::connect_async(ws_url).await {
                    let (mut write, mut read) = stream.split();
                    let sub = json!({
                        "method": "subscribe",
                        "subscription": { "type": "candle", "coin": coin, "interval": timeframe }
                    });
                    if write.send(Message::Text(sub.to_string().into())).await.is_err() {
                        continue;
                    }
                    // The feed re-sends the forming candle on every trade; emit a
                    // kline only once it closes (when the next one starts).
                    let mut forming: Option<Kline> = None;
                    while let Some(Ok(msg)) = read.next().await {
                        let Message::Text(text) = msg else { continue };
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
                                    broker_type: BrokerType::Hyperliquid,
                                };
                                if signal_sender.send(signal).is_err() {
                                    return; // every receiver dropped — bot stopped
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
    fn maps_symbols_to_hyperliquid_coins() {
        assert_eq!(coin_for_symbol("BTCUSDT"), "BTC");
        assert_eq!(coin_for_symbol("ETH/USDC"), "ETH");
        assert_eq!(coin_for_symbol("1000PEPEUSDT"), "kPEPE");
    }

    #[test]
    fn perp_prices_keep_five_significant_figures() {
        assert_eq!(round_perp_price(dec!(97123.456), 5), dec!(97123));
        assert_eq!(round_perp_price(dec!(3456.789), 4), dec!(3456.8));
        assert_eq!(round_perp_price(dec!(0.123456789), 0), dec!(0.12346));
        // max decimals = 6 - szDecimals caps precision on cheap coins
        assert_eq!(round_perp_price(dec!(0.0001234567), 2), dec!(0.0001));
    }

    #[test]
    fn wire_format_strips_trailing_zeros() {
        assert_eq!(to_wire(dec!(1.2300)), "1.23");
        assert_eq!(to_wire(dec!(100)), "100");
        assert_eq!(to_wire(dec!(-0.0)), "0");
    }

    #[test]
    fn msgpack_matches_python_encoding() {
        // msgpack.packb({"type": "cancel", "cancels": [{"a": 0, "o": 300}]})
        let action = Mp::Map(vec![
            ("type", Mp::Str("cancel".into())),
            ("cancels", Mp::Arr(vec![Mp::Map(vec![("a", Mp::UInt(0)), ("o", Mp::UInt(300))])])),
        ]);
        let mut out = Vec::new();
        mp_encode(&action, &mut out);
        assert_eq!(
            hex::encode(out),
            "82a474797065a663616e63656ca763616e63656c739182a16100a16fcd012c"
        );
    }

    /// Vectors from the official hyperliquid-python-sdk `sign_l1_action` with
    /// key 0x0123…0123 — any drift in msgpack key order, integer width, or the
    /// EIP-712 envelope breaks these.
    #[test]
    fn signatures_match_official_sdk() {
        let wallet: LocalWallet =
            "0123456789012345678901234567890123456789012345678901234567890123".parse().unwrap();
        let order = || {
            Mp::Map(vec![
                ("type", Mp::Str("order".into())),
                (
                    "orders",
                    Mp::Arr(vec![Mp::Map(vec![
                        ("a", Mp::UInt(0)),
                        ("b", Mp::Bool(true)),
                        ("p", Mp::Str(to_wire(dec!(50000.0)))),
                        ("s", Mp::Str(to_wire(dec!(0.001)))),
                        ("r", Mp::Bool(false)),
                        ("t", Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Ioc".into()))]))])),
                    ])]),
                ),
                ("grouping", Mp::Str("na".into())),
            ])
        };
        let check = |action: Mp, nonce: u64, mainnet: bool, r: &str, s: &str, v: u64| {
            let sig = sign_digest(&wallet, l1_action_digest(&action, nonce, mainnet)).unwrap();
            assert_eq!(sig["r"], r);
            assert_eq!(sig["s"], s);
            assert_eq!(sig["v"], v);
        };
        check(order(), 1700000000000, true,
            "0x2307ece5759825148bc702908dea771b8412f3125effcc99bd1ce99c59fe1813",
            "0x119028826d02b91da7f53d79f6a0e785e54df446c45fbad353e40de53a3ec798", 28);
        check(order(), 1700000000000, false,
            "0x75065d7477634296ef1a30d29b6e4416f663cb8f80076af1061b0495ce66214a",
            "0x7f3f4ce2f22edbc8b74c713bb66bbb80f0869b5d4fef7fbf11872a7bcea2534b", 28);
        let cancel = Mp::Map(vec![
            ("type", Mp::Str("cancel".into())),
            ("cancels", Mp::Arr(vec![Mp::Map(vec![("a", Mp::UInt(3)), ("o", Mp::UInt(123456789))])])),
        ]);
        check(cancel, 1700000000001, true,
            "0xdd3806e5881cc3fedd0d25e012acec5d9348b315bc2855b039261d6466184ab6",
            "0x3cd67e0826468f2672e759c85234698899b00ec2fd0096c4cf11eaa4a328c80b", 27);
        // Post-only (maker-first leg) order carrying a builder fee of 1 bp.
        let with_builder = Mp::Map(vec![
            ("type", Mp::Str("order".into())),
            (
                "orders",
                Mp::Arr(vec![Mp::Map(vec![
                    ("a", Mp::UInt(0)),
                    ("b", Mp::Bool(true)),
                    ("p", Mp::Str("50000".into())),
                    ("s", Mp::Str("0.001".into())),
                    ("r", Mp::Bool(false)),
                    ("t", Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Alo".into()))]))])),
                ])]),
            ),
            ("grouping", Mp::Str("na".into())),
            (
                "builder",
                Mp::Map(vec![
                    ("b", Mp::Str("0x2222222222222222222222222222222222222222".into())),
                    ("f", Mp::UInt(10)),
                ]),
            ),
        ]);
        check(with_builder, 1700000000003, true,
            "0xa315af77645bfe1590920412432e6b1d1c6224770047af65516dca31e1d9fa2b",
            "0x1dafc681d09234b560d4ac1edd0d425863b1a04dc6ac756cf450f9200760bd2f", 28);
        check(HyperliquidBroker::update_leverage_action(1, false, 10), 1700000000002, true,
            "0x54fdebe767b1d7953ee1dc3b8bb72483cfe22a8085f652d3fd076e8fd0675f00",
            "0x2c8a6d11add1a324fbf2a50e2a21e4ce3ba525f9fd352fd40a72b8bfb635ced4", 28);
    }

    /// Read-only calls against the live public API (no key needed).
    /// `cargo test --lib hyperliquid::tests::live_public -- --ignored`
    #[tokio::test]
    #[ignore]
    async fn live_public_endpoints() {
        let hl = HyperliquidBroker::new(String::new(), String::new(), false).unwrap();
        let symbols = hl.get_symbols().await.unwrap();
        assert!(symbols.contains(&"BTC-USDC".to_string()), "{symbols:?}");
        let md = hl.get_market_data("BTCUSDT").await.unwrap();
        assert!(md.bid_price > Decimal::ZERO && md.ask_price >= md.bid_price);
        let klines = hl.get_klines("ETHUSDT", "1h", Some(48)).await.unwrap();
        assert!(klines.len() >= 40, "got {}", klines.len());
        let filters = hl.get_symbol_filters("SOLUSDT").await.unwrap().unwrap();
        println!("BTC mid {} | {} markets | SOL step {:?}", md.price, symbols.len(), filters.step_size);
    }

    /// Sends a real signed order to TESTNET from a fresh, unfunded key. The
    /// exchange can't fill it, but its rejection names the address it
    /// recovered from our signature — which must be our agent's address.
    /// `cargo test --lib hyperliquid::tests::testnet_recovers -- --ignored`
    #[tokio::test]
    #[ignore]
    async fn testnet_recovers_our_signer() {
        let agent = LocalWallet::new(&mut ethers::core::rand::thread_rng());
        let account = LocalWallet::new(&mut ethers::core::rand::thread_rng());
        let hl = HyperliquidBroker::new(
            format!("{:#x}", account.address()),
            hex::encode(agent.signer().to_bytes()),
            true,
        )
        .unwrap();
        let order = OrderRequest {
            symbol: "BTCUSDT".into(),
            side: OrderSide::Buy,
            order_type: OrderType::Market,
            quantity: dec!(0.001),
            price: None,
            stop_price: None,
            time_in_force: None,
            leverage: None,
            contract_type: ContractType::LinearPerpetual,
            margin_mode: None,
            collateral: None,
            client_order_id: Some("eq-testnet-probe".into()),
            maker_first: false,
        };
        let err = hl.submit(&order, SubmitOpts { set_leverage: false, ..SubmitOpts::TAKER }).await.unwrap_err().to_string();
        println!("testnet reply: {err}");
        let agent_addr = format!("{:#x}", agent.address());
        assert!(err.to_lowercase().contains(&agent_addr), "exchange recovered a different signer: {err}");
    }

    #[test]
    fn refuses_master_key() {
        let wallet: LocalWallet =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318".parse().unwrap();
        let addr = format!("{:#x}", wallet.address());
        let res = HyperliquidBroker::new(
            addr,
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318".into(),
            false,
        );
        assert!(res.is_err());
    }
}
