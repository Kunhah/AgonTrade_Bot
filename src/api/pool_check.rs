//! Pool check: what a DEX trader should see about a pair before swapping.
//!
//! `GET /api/evm/pool-check?chain=polygon&from=USDC&to=WETH&amount=1000000000`
//!
//! * **Pools** for the pair on the chain, across DEXes (DexScreener's public
//!   API): liquidity, 24h and 1h volume, volume/liquidity, an estimated fee
//!   APR where the fee tier is known, each pool's price for the pair and how
//!   far it sits from the others, buys/sells and pool age.
//! * **Depth** of the deepest Uniswap-v3-style pool (Uniswap v3, Sushi v3,
//!   Pancake v3 and other forks with the same interface), read from the chain:
//!   liquidity by price band within ±30% of the price, and the user's trade
//!   walked tick by tick through it. Price impact on that one pool, the
//!   average price and the price after. The aggregator may split the trade
//!   across pools and do better; this says what the deepest single pool can
//!   absorb.
//! * **Checks**: plain findings with the numbers behind them (trade large
//!   next to the pool, high impact, a pool younger than a week, pools that
//!   disagree on price, a volume spike in the last hour, selling far ahead of
//!   buying, a pool that barely trades).
//!
//! Amounts follow the quote endpoint: `amount` is in the token's base units.
//! Read-only, no key: tokens resolve by address or by the symbols in
//! `config/chains.yaml`, and on-chain reads go to that chain's RPC there, or a
//! public endpoint (overridable with `POOL_CHECK_RPC__<CHAIN>`). Answers are
//! cached for a minute per pair and amount.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::{extract::Query, http::StatusCode, Json};
use ethers::abi::{self, ParamType, Token};
use ethers::types::{Address, I256, U256};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::web3::chain_config::{configured_rpc, configured_token};

const MULTICALL3: &str = "0xcA11bde05977b3631167028862bE2a173976CA11";
const CACHE_TTL: Duration = Duration::from_secs(60);
/// Ticks read on each side of the price: ln(1.5)/ln(1.0001), i.e. ±50%.
const TICK_SPAN: i64 = 4_055;
/// Band chart range on each side of the price.
const BAND_SPAN: f64 = 0.30;
const BANDS: usize = 48;
/// Ticks per multicall; some public RPCs cap a call's output at 100 KB.
const TICKS_PER_CALL: usize = 100;
/// Pools probed for a v3 interface, deepest first.
const PROBE: usize = 6;

// ───────────────────────────── types ─────────────────────────────

#[derive(Debug, Deserialize)]
pub struct PoolCheckQuery {
    pub chain: String,
    pub from: String,
    pub to: String,
    /// In the `from` token's base units, as for /api/evm/quote.
    pub amount: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TokenView {
    pub address: String,
    pub symbol: String,
    pub decimals: u8,
    pub price_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PoolRow {
    pub dex: String,
    pub label: Option<String>,
    pub address: String,
    pub url: Option<String>,
    pub fee_bps: Option<f64>,
    pub liquidity_usd: f64,
    pub volume_24h: f64,
    pub volume_1h: f64,
    /// 24h volume over liquidity.
    pub turnover_24h: f64,
    /// Fee tier × 24h volume × 365 / liquidity, percent. Pool-wide average;
    /// a concentrated position earns more while in range and nothing outside.
    pub fee_apr_pct: Option<f64>,
    /// `to` tokens per `from` token in this pool.
    pub price: Option<f64>,
    /// Percent from the liquidity-weighted median price of all pools.
    pub price_dev_pct: Option<f64>,
    pub buys_24h: u64,
    pub sells_24h: u64,
    pub buys_1h: u64,
    pub sells_1h: u64,
    pub age_days: Option<f64>,
    pub v3: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Band {
    /// `to` per `from`.
    pub price_lo: f64,
    pub price_hi: f64,
    /// Dollar value of the liquidity in this band.
    pub value_usd: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct TradeSim {
    pub amount_in: f64,
    pub amount_out: f64,
    pub value_usd: Option<f64>,
    /// `to` received per `from` paid, pool fee included.
    pub avg_price: f64,
    pub price_after: f64,
    /// How far the average price is below the pool price, percent, fee excluded.
    pub impact_pct: f64,
    pub fee_pct: f64,
    /// The trade ran past the ±50% of ticks read; the numbers are a floor.
    pub exhausted: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Depth {
    pub pool: String,
    pub dex: String,
    pub fee_bps: f64,
    pub price: f64,
    pub bands: Vec<Band>,
    pub trade: Option<TradeSim>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Check {
    /// `alert`, `warn` or `info`.
    pub level: &'static str,
    pub code: &'static str,
    pub params: HashMap<&'static str, String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PoolCheck {
    pub chain: String,
    pub from: TokenView,
    pub to: TokenView,
    pub pools: Vec<PoolRow>,
    pub depth: Option<Depth>,
    pub depth_note: Option<String>,
    pub checks: Vec<Check>,
    pub fetched_at: i64,
}

// ───────────────────────────── v3 math (pure) ─────────────────────────────

/// A stretch of ticks with constant active liquidity.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Segment {
    pub lo: i64,
    pub hi: i64,
    pub liquidity: f64,
}

fn sqrt_at(tick: i64) -> f64 {
    1.0001f64.powf(tick as f64 / 2.0)
}

/// Piecewise-constant liquidity over `[cur - span, cur + span]` from the
/// initialized ticks (`(tick, liquidityNet)`, any order) and the active
/// liquidity at `cur`.
pub fn segments(cur: i64, active: f64, mut ticks: Vec<(i64, f64)>, span: i64) -> Vec<Segment> {
    ticks.sort_by_key(|t| t.0);
    let (lo_edge, hi_edge) = (cur - span, cur + span);
    let mut out = Vec::new();
    // Upward: the active range ends at the first initialized tick above cur.
    let mut l = active;
    let mut start = cur;
    for &(t, net) in ticks.iter().filter(|(t, _)| *t > cur && *t <= hi_edge) {
        out.push(Segment { lo: start, hi: t, liquidity: l.max(0.0) });
        l += net;
        start = t;
    }
    out.push(Segment { lo: start, hi: hi_edge, liquidity: l.max(0.0) });
    // Downward: crossing an initialized tick t going down removes its net.
    let mut l = active;
    let mut end = cur;
    for &(t, net) in ticks.iter().rev().filter(|(t, _)| *t <= cur && *t >= lo_edge) {
        if t < end {
            out.push(Segment { lo: t, hi: end, liquidity: l.max(0.0) });
        }
        l -= net;
        end = t;
    }
    if lo_edge < end {
        out.push(Segment { lo: lo_edge, hi: end, liquidity: l.max(0.0) });
    }
    out.sort_by_key(|s| s.lo);
    out
}

/// Walk `amount_in_raw` (after the fee) through the segments from `sqrt_p`.
/// `zero_for_one`: token0 in, price (token1/token0) falls. Returns
/// (raw amount out, sqrt price after, exhausted).
pub fn swap(segs: &[Segment], sqrt_p: f64, zero_for_one: bool, amount_in_raw: f64) -> (f64, f64, bool) {
    let mut rem = amount_in_raw;
    let mut out = 0.0;
    let mut sp = sqrt_p;
    let ordered: Vec<&Segment> = if zero_for_one {
        segs.iter().rev().filter(|s| sqrt_at(s.lo) < sp).collect()
    } else {
        segs.iter().filter(|s| sqrt_at(s.hi) > sp).collect()
    };
    for s in ordered {
        if rem <= 0.0 {
            break;
        }
        let l = s.liquidity;
        if zero_for_one {
            let target = sqrt_at(s.lo);
            if l <= 0.0 {
                sp = target;
                continue;
            }
            let max_in = l * (1.0 / target - 1.0 / sp);
            if rem < max_in {
                let next = l * sp / (l + rem * sp);
                out += l * (sp - next);
                return (out, next, false);
            }
            out += l * (sp - target);
            rem -= max_in;
            sp = target;
        } else {
            let target = sqrt_at(s.hi);
            if l <= 0.0 {
                sp = target;
                continue;
            }
            let max_in = l * (target - sp);
            if rem < max_in {
                let next = sp + rem / l;
                out += l * (1.0 / sp - 1.0 / next);
                return (out, next, false);
            }
            out += l * (1.0 / sp - 1.0 / target);
            rem -= max_in;
            sp = target;
        }
    }
    (out, sp, rem > 0.0)
}

/// Liquidity value per band of `to`-per-`from` price, in dollars.
/// `scale`: human token1 per raw token1 times token1's dollar price.
pub fn bands(segs: &[Segment], cur: i64, to_per_from: impl Fn(f64) -> f64, token1_usd_per_raw: f64) -> Vec<Band> {
    let span = ((1.0 + BAND_SPAN).ln() / 1.0001f64.ln()).round() as i64;
    let (lo, hi) = (cur - span, cur + span);
    let width = (hi - lo) as f64 / BANDS as f64;
    (0..BANDS)
        .map(|i| {
            let a = lo as f64 + i as f64 * width;
            let b = a + width;
            // Token1 value of the band if every position in it were all token1.
            let value_raw: f64 = segs
                .iter()
                .filter_map(|s| {
                    let (x, y) = ((s.lo as f64).max(a), (s.hi as f64).min(b));
                    (y > x).then(|| s.liquidity * (1.0001f64.powf(y / 2.0) - 1.0001f64.powf(x / 2.0)))
                })
                .sum();
            let (pa, pb) = (to_per_from(1.0001f64.powf(a)), to_per_from(1.0001f64.powf(b)));
            Band { price_lo: pa.min(pb), price_hi: pa.max(pb), value_usd: value_raw * token1_usd_per_raw }
        })
        .collect()
}

// ───────────────────────────── checks (pure) ─────────────────────────────

fn check(level: &'static str, code: &'static str, params: &[(&'static str, String)]) -> Check {
    Check { level, code, params: params.iter().cloned().collect() }
}

pub fn checks(pools: &[PoolRow], depth: Option<&Depth>, trade_usd: Option<f64>) -> Vec<Check> {
    let mut out = Vec::new();
    let Some(top) = pools.first() else {
        out.push(check("alert", "no_pools", &[]));
        return out;
    };
    let total_liq: f64 = pools.iter().map(|p| p.liquidity_usd).sum();
    if let Some(usd) = trade_usd.filter(|u| *u > 0.0) {
        let share = usd / top.liquidity_usd.max(1.0) * 100.0;
        if share >= 2.0 {
            out.push(check(
                if share >= 10.0 { "alert" } else { "warn" },
                "thin_liquidity",
                &[("pct", format!("{share:.1}")), ("dex", top.dex.clone()), ("total", format!("{total_liq:.0}"))],
            ));
        }
    }
    if let Some(t) = depth.and_then(|d| d.trade.as_ref()) {
        if t.exhausted {
            out.push(check("alert", "depth_exhausted", &[]));
        } else if t.impact_pct >= 1.0 {
            out.push(check(
                if t.impact_pct >= 3.0 { "alert" } else { "warn" },
                "high_impact",
                &[("pct", format!("{:.2}", t.impact_pct)), ("dex", depth.map(|d| d.dex.clone()).unwrap_or_default())],
            ));
        }
    }
    for p in pools.iter().filter(|p| p.liquidity_usd >= total_liq * 0.10) {
        if let Some(age) = p.age_days.filter(|a| *a < 7.0) {
            out.push(check("warn", "new_pool", &[("dex", p.dex.clone()), ("days", format!("{age:.1}"))]));
        }
        if let Some(dev) = p.price_dev_pct.filter(|d| d.abs() >= 1.0) {
            out.push(check("warn", "price_spread", &[("dex", p.dex.clone()), ("pct", format!("{dev:+.2}"))]));
        }
    }
    if top.volume_24h > 0.0 && top.volume_1h > 4.0 * top.volume_24h / 24.0 && top.volume_1h > 10_000.0 {
        out.push(check("info", "volume_spike", &[("dex", top.dex.clone()), ("x", format!("{:.1}", top.volume_1h / (top.volume_24h / 24.0)))]));
    }
    if top.sells_1h >= 20 && top.sells_1h >= 3 * top.buys_1h.max(1) {
        out.push(check("info", "sell_heavy", &[("sells", top.sells_1h.to_string()), ("buys", top.buys_1h.to_string())]));
    }
    if top.turnover_24h < 0.01 {
        out.push(check("info", "quiet_pool", &[("dex", top.dex.clone()), ("pct", format!("{:.2}", top.turnover_24h * 100.0))]));
    }
    out
}

/// Liquidity-weighted median of the pools' prices, then each pool's deviation.
pub fn mark_deviation(pools: &mut [PoolRow]) {
    let mut priced: Vec<(f64, f64)> = pools.iter().filter_map(|p| Some((p.price?, p.liquidity_usd))).filter(|(p, _)| *p > 0.0).collect();
    if priced.len() < 2 {
        return;
    }
    priced.sort_by(|a, b| a.0.total_cmp(&b.0));
    let half = priced.iter().map(|x| x.1).sum::<f64>() / 2.0;
    let mut acc = 0.0;
    let median = priced.iter().find(|x| {
        acc += x.1;
        acc >= half
    }).map(|x| x.0).unwrap_or(priced[0].0);
    for p in pools.iter_mut() {
        p.price_dev_pct = p.price.map(|x| (x / median - 1.0) * 100.0);
    }
}

// ───────────────────────────── sources ─────────────────────────────

static HTTP: Lazy<reqwest::Client> = Lazy::new(|| {
    reqwest::Client::builder().timeout(Duration::from_secs(10)).user_agent("agontrade-pool-check").build().expect("http client")
});

static CACHE: Lazy<Mutex<HashMap<String, (Instant, PoolCheck)>>> = Lazy::new(|| Mutex::new(HashMap::new()));

fn chain_key(chain: &str) -> Option<&'static str> {
    Some(match chain.trim().to_ascii_lowercase().as_str() {
        "ethereum" | "eth" => "ethereum",
        "bsc" | "binance" => "bsc",
        "polygon" | "matic" => "polygon",
        "arbitrum" => "arbitrum",
        "optimism" => "optimism",
        "base" => "base",
        "avalanche" | "avax" => "avalanche",
        _ => return None,
    })
}

fn rpc_url(chain: &str) -> String {
    if let Ok(v) = std::env::var(format!("POOL_CHECK_RPC__{}", chain.to_ascii_uppercase())) {
        if !v.trim().is_empty() {
            return v;
        }
    }
    configured_rpc(chain).unwrap_or_else(|| {
        match chain {
            "ethereum" => "https://ethereum-rpc.publicnode.com",
            "bsc" => "https://bsc-rpc.publicnode.com",
            "polygon" => "https://polygon-bor-rpc.publicnode.com",
            "arbitrum" => "https://arbitrum-one-rpc.publicnode.com",
            "optimism" => "https://optimism-rpc.publicnode.com",
            "base" => "https://base-rpc.publicnode.com",
            _ => "https://avalanche-c-chain-rpc.publicnode.com",
        }
        .to_string()
    })
}

fn is_address(s: &str) -> bool {
    let s = s.trim();
    s.len() == 42 && s.starts_with("0x") && s[2..].chars().all(|c| c.is_ascii_hexdigit())
}

async fn eth_call(rpc: &str, to: &str, data: Vec<u8>) -> Result<Vec<u8>, String> {
    let body = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{"to": to, "data": format!("0x{}", hex::encode(data))}, "latest"]});
    let v: Value = HTTP.post(rpc).json(&body).send().await.map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())?;
    if let Some(err) = v.get("error") {
        return Err(err.to_string());
    }
    let s = v.get("result").and_then(Value::as_str).ok_or("no result")?;
    hex::decode(s.trim_start_matches("0x")).map_err(|e| e.to_string())
}

/// Multicall3 aggregate3 with every call allowed to fail.
async fn multicall(rpc: &str, calls: &[(Address, Vec<u8>)]) -> Result<Vec<Option<Vec<u8>>>, String> {
    let tokens = Token::Array(
        calls.iter().map(|(a, d)| Token::Tuple(vec![Token::Address(*a), Token::Bool(true), Token::Bytes(d.clone())])).collect(),
    );
    let mut data = hex::decode("82ad56cb").unwrap();
    data.extend(abi::encode(&[tokens]));
    let raw = eth_call(rpc, MULTICALL3, data).await?;
    let decoded = abi::decode(&[ParamType::Array(Box::new(ParamType::Tuple(vec![ParamType::Bool, ParamType::Bytes])))], &raw)
        .map_err(|e| e.to_string())?;
    let Some(Token::Array(items)) = decoded.into_iter().next() else { return Err("bad multicall reply".into()) };
    Ok(items
        .into_iter()
        .map(|t| match t {
            Token::Tuple(v) => match (v.first(), v.get(1)) {
                (Some(Token::Bool(true)), Some(Token::Bytes(b))) if !b.is_empty() => Some(b.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect())
}

fn sel(hex4: &str) -> Vec<u8> {
    hex::decode(hex4).unwrap()
}

fn sel_int(hex4: &str, v: i64) -> Vec<u8> {
    let mut d = sel(hex4);
    d.extend(abi::encode(&[Token::Int(I256::from(v).into_raw())]));
    d
}

fn word(b: &[u8], i: usize) -> Option<U256> {
    b.get(i * 32..i * 32 + 32).map(U256::from_big_endian)
}

fn word_i64(b: &[u8], i: usize) -> Option<i64> {
    word(b, i).map(|u| I256::from_raw(u).as_i64())
}

fn word_f64(b: &[u8], i: usize) -> Option<f64> {
    word(b, i).map(|u| u.to_string().parse::<f64>().unwrap_or(0.0))
}

fn word_signed_f64(b: &[u8], i: usize) -> Option<f64> {
    word(b, i).map(|u| {
        let s = I256::from_raw(u);
        let mag = s.unsigned_abs().to_string().parse::<f64>().unwrap_or(0.0);
        if s.is_negative() { -mag } else { mag }
    })
}

fn num(v: &Value, path: &[&str]) -> f64 {
    let mut cur = v;
    for p in path {
        match cur.get(*p) {
            Some(x) => cur = x,
            None => return 0.0,
        }
    }
    cur.as_f64().or_else(|| cur.as_str().and_then(|s| s.parse().ok())).unwrap_or(0.0)
}

async fn dexscreener_pairs(chain: &str, a: &str, b: &str) -> Result<Vec<Value>, String> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for token in [a, b] {
        let url = format!("https://api.dexscreener.com/token-pairs/v1/{chain}/{token}");
        let v: Value = HTTP.get(&url).send().await.map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())?;
        for p in v.as_array().cloned().unwrap_or_default() {
            let base = p.pointer("/baseToken/address").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
            let quote = p.pointer("/quoteToken/address").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
            let both = (base == a && quote == b) || (base == b && quote == a);
            let addr = p.get("pairAddress").and_then(Value::as_str).unwrap_or("").to_string();
            if both && seen.insert(addr) {
                out.push(p);
            }
        }
    }
    Ok(out)
}

async fn token_view(rpc: &str, raw: &str, chain: &str) -> Result<TokenView, String> {
    let (address, symbol, decimals) = if is_address(raw) {
        (raw.trim().to_ascii_lowercase(), None, None)
    } else {
        let t = configured_token(chain, raw).ok_or_else(|| format!("token {raw} is not configured on {chain}; paste its address"))?;
        (t.address.to_ascii_lowercase(), Some(t.symbol), Some(t.decimals))
    };
    let decimals = match decimals {
        Some(d) => d,
        None => {
            let b = eth_call(rpc, &address, sel("313ce567")).await.map_err(|e| format!("could not read {address}: {e}"))?;
            word(&b, 0).map(|u| u.low_u32() as u8).ok_or("not a token")?
        }
    };
    Ok(TokenView { address, symbol: symbol.unwrap_or_default(), decimals, price_usd: None })
}

// ───────────────────────────── assembly ─────────────────────────────

pub async fn run(q: &PoolCheckQuery) -> Result<PoolCheck, String> {
    let chain = chain_key(&q.chain).ok_or("unsupported chain")?;
    let rpc = rpc_url(chain);
    let mut from = token_view(&rpc, &q.from, chain).await?;
    let mut to = token_view(&rpc, &q.to, chain).await?;
    if from.address == to.address {
        return Err("from and to are the same token".into());
    }
    let pairs = dexscreener_pairs(chain, &from.address, &to.address).await?;
    let now_ms = chrono::Utc::now().timestamp_millis();

    let mut pools: Vec<PoolRow> = pairs
        .iter()
        .map(|p| {
            let base = p.pointer("/baseToken/address").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
            let native = num(p, &["priceNative"]);
            let price = (native > 0.0).then(|| if base == from.address { native } else { 1.0 / native });
            let liq = num(p, &["liquidity", "usd"]);
            let v24 = num(p, &["volume", "h24"]);
            PoolRow {
                dex: p.get("dexId").and_then(Value::as_str).unwrap_or("?").to_string(),
                label: p.get("labels").and_then(Value::as_array).and_then(|l| l.first()).and_then(Value::as_str).map(String::from),
                address: p.get("pairAddress").and_then(Value::as_str).unwrap_or("").to_string(),
                url: p.get("url").and_then(Value::as_str).map(String::from),
                fee_bps: None,
                liquidity_usd: liq,
                volume_24h: v24,
                volume_1h: num(p, &["volume", "h1"]),
                turnover_24h: if liq > 0.0 { v24 / liq } else { 0.0 },
                fee_apr_pct: None,
                price,
                price_dev_pct: None,
                buys_24h: num(p, &["txns", "h24", "buys"]) as u64,
                sells_24h: num(p, &["txns", "h24", "sells"]) as u64,
                buys_1h: num(p, &["txns", "h1", "buys"]) as u64,
                sells_1h: num(p, &["txns", "h1", "sells"]) as u64,
                age_days: p.get("pairCreatedAt").and_then(Value::as_i64).map(|c| (now_ms - c) as f64 / 86_400_000.0),
                v3: false,
            }
        })
        .filter(|p| p.liquidity_usd > 0.0)
        .collect();
    pools.sort_by(|a, b| b.liquidity_usd.total_cmp(&a.liquidity_usd));
    mark_deviation(&mut pools);

    // Dollar prices from the deepest pool.
    if let Some(p) = pairs.iter().max_by(|a, b| num(a, &["liquidity", "usd"]).total_cmp(&num(b, &["liquidity", "usd"]))) {
        let base = p.pointer("/baseToken/address").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
        let (usd, native) = (num(p, &["priceUsd"]), num(p, &["priceNative"]));
        if usd > 0.0 && native > 0.0 {
            let (base_usd, quote_usd) = (usd, usd / native);
            if base == from.address {
                (from.price_usd, to.price_usd) = (Some(base_usd), Some(quote_usd));
            } else {
                (from.price_usd, to.price_usd) = (Some(quote_usd), Some(base_usd));
            }
        }
        for (tok, side) in [(&mut from, "baseToken"), (&mut to, "quoteToken")] {
            if tok.symbol.is_empty() {
                let other = if side == "baseToken" { "quoteToken" } else { "baseToken" };
                for s in [side, other] {
                    if p.pointer(&format!("/{s}/address")).and_then(Value::as_str).map(str::to_ascii_lowercase).as_deref() == Some(tok.address.as_str()) {
                        tok.symbol = p.pointer(&format!("/{s}/symbol")).and_then(Value::as_str).unwrap_or("").to_string();
                    }
                }
            }
        }
    }

    // Probe the deepest pools for a v3 interface: fee() and tickSpacing().
    let probe: Vec<(usize, Address)> = pools.iter().enumerate().filter(|(_, p)| is_address(&p.address)).take(PROBE)
        .filter_map(|(i, p)| p.address.parse().ok().map(|a| (i, a))).collect();
    let mut calls = Vec::new();
    for (_, a) in &probe {
        calls.push((*a, sel("ddca3f43")));
        calls.push((*a, sel("d0c93a7c")));
    }
    if !calls.is_empty() {
        if let Ok(res) = multicall(&rpc, &calls).await {
            for (k, (i, _)) in probe.iter().enumerate() {
                if let (Some(Some(fee)), Some(Some(_))) = (res.get(2 * k), res.get(2 * k + 1)) {
                    if let Some(f) = word(fee, 0) {
                        let p = &mut pools[*i];
                        p.v3 = true;
                        p.fee_bps = Some(f.low_u64() as f64 / 100.0);
                    }
                }
            }
        }
    }
    for p in pools.iter_mut() {
        if p.fee_bps.is_none() && p.label.as_deref() == Some("v2") {
            // Uniswap v2 and its forks charge 0.30% (some 0.25%); shown only when labelled.
            p.fee_bps = Some(30.0);
        }
        p.fee_apr_pct = p.fee_bps.filter(|_| p.liquidity_usd > 0.0).map(|f| f / 10_000.0 * p.volume_24h * 365.0 / p.liquidity_usd * 100.0);
    }

    let amount_raw: Option<f64> = q.amount.as_deref().and_then(|a| U256::from_dec_str(a.trim()).ok()).map(|u| u.to_string().parse().unwrap_or(0.0)).filter(|a: &f64| *a > 0.0);
    let (depth, depth_note) = match pools.iter().find(|p| p.v3) {
        Some(p) => match read_depth(&rpc, p, &from, &to, amount_raw).await {
            Ok(d) => (Some(d), None),
            Err(e) => (None, Some(format!("depth unavailable: {e}"))),
        },
        None => (None, Some("no Uniswap-v3-style pool for this pair".into())),
    };
    let trade_usd = amount_raw.zip(from.price_usd).map(|(a, px)| a / 10f64.powi(from.decimals as i32) * px);
    let checks = checks(&pools, depth.as_ref(), trade_usd);
    Ok(PoolCheck { chain: chain.into(), from, to, pools, depth, depth_note, checks, fetched_at: now_ms / 1000 })
}

async fn read_depth(rpc: &str, pool: &PoolRow, from: &TokenView, to: &TokenView, amount_raw: Option<f64>) -> Result<Depth, String> {
    let addr: Address = pool.address.parse().map_err(|_| "bad pool address")?;
    let head = multicall(rpc, &[(addr, sel("3850c7bd")), (addr, sel("1a686502")), (addr, sel("d0c93a7c")), (addr, sel("0dfe1681"))]).await?;
    let slot0 = head[0].as_ref().ok_or("slot0")?;
    let sqrt_x96 = word_f64(slot0, 0).ok_or("slot0")?;
    let tick = word_i64(slot0, 1).ok_or("tick")?;
    let active = word_f64(head[1].as_ref().ok_or("liquidity")?, 0).ok_or("liquidity")?;
    let spacing = word_i64(head[2].as_ref().ok_or("tickSpacing")?, 0).ok_or("tickSpacing")?.max(1);
    let token0 = head[3].as_ref().and_then(|b| b.get(12..32)).map(|a| format!("0x{}", hex::encode(a))).ok_or("token0")?;
    let from_is_0 = token0 == from.address;
    let (d0, d1) = if from_is_0 { (from.decimals, to.decimals) } else { (to.decimals, from.decimals) };

    // Initialized ticks within ±50%: bitmap words, then ticks(int24).
    let (wlo, whi) = (((tick - TICK_SPAN) / spacing) >> 8, ((tick + TICK_SPAN) / spacing) >> 8);
    let words: Vec<i64> = (wlo..=whi).collect();
    let bitmaps = multicall(rpc, &words.iter().map(|w| (addr, sel_int("5339c296", *w))).collect::<Vec<_>>()).await?;
    let mut inited = Vec::new();
    for (w, b) in words.iter().zip(bitmaps) {
        let Some(bits) = b.as_ref().and_then(|b| word(b, 0)) else { continue };
        for i in 0..256usize {
            if bits.bit(i) {
                let t = (w * 256 + i as i64) * spacing;
                if (t - tick).abs() <= TICK_SPAN {
                    inited.push(t);
                }
            }
        }
    }
    let mut ticks = Vec::with_capacity(inited.len());
    for chunk in inited.chunks(TICKS_PER_CALL) {
        let res = multicall(rpc, &chunk.iter().map(|t| (addr, sel_int("f30dba93", *t))).collect::<Vec<_>>()).await?;
        for (t, r) in chunk.iter().zip(res) {
            if let Some(net) = r.as_ref().and_then(|b| word_signed_f64(b, 1)) {
                ticks.push((*t, net));
            }
        }
    }
    let segs = segments(tick, active, ticks, TICK_SPAN);
    let sp = sqrt_x96 / 2f64.powi(96);
    let human01 = 10f64.powi(d0 as i32 - d1 as i32); // raw price -> token1 per token0
    let to_per_from = move |raw_p: f64| if from_is_0 { raw_p * human01 } else { 1.0 / (raw_p * human01) };
    let price = to_per_from(sp * sp);
    let token1_usd = if from_is_0 { to.price_usd } else { from.price_usd }.unwrap_or(0.0);
    let bands = bands(&segs, tick, to_per_from, token1_usd / 10f64.powi(d1 as i32));

    let fee_frac = pool.fee_bps.unwrap_or(0.0) / 10_000.0;
    let trade = amount_raw.map(|amt| {
        let (out_raw, sp_after, exhausted) = swap(&segs, sp, from_is_0, amt * (1.0 - fee_frac));
        let amount_in = amt / 10f64.powi(from.decimals as i32);
        let amount_out = out_raw / 10f64.powi(to.decimals as i32);
        // What the trader gets per unit, fee included; impact is measured before the fee.
        let avg_price = if amount_in > 0.0 { amount_out / amount_in } else { 0.0 };
        let pre_fee = if fee_frac < 1.0 { avg_price / (1.0 - fee_frac) } else { avg_price };
        TradeSim {
            amount_in,
            amount_out,
            value_usd: from.price_usd.map(|p| p * amount_in),
            avg_price,
            price_after: to_per_from(sp_after * sp_after),
            impact_pct: ((1.0 - pre_fee / price) * 100.0).max(0.0),
            fee_pct: fee_frac * 100.0,
            exhausted,
        }
    });
    Ok(Depth { pool: pool.address.clone(), dex: pool.dex.clone(), fee_bps: pool.fee_bps.unwrap_or(0.0), price, bands, trade })
}

/// `GET /api/evm/pool-check`
pub async fn get_pool_check(Query(q): Query<PoolCheckQuery>) -> Result<Json<PoolCheck>, (StatusCode, Json<Value>)> {
    let key = format!("{}|{}|{}|{}", q.chain.to_ascii_lowercase(), q.from.to_ascii_lowercase(), q.to.to_ascii_lowercase(), q.amount.as_deref().unwrap_or(""));
    if let Some((at, hit)) = CACHE.lock().ok().and_then(|c| c.get(&key).cloned()) {
        if at.elapsed() < CACHE_TTL {
            return Ok(Json(hit));
        }
    }
    match run(&q).await {
        Ok(res) => {
            if let Ok(mut c) = CACHE.lock() {
                c.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
                if c.len() < 500 {
                    c.insert(key, (Instant::now(), res.clone()));
                }
            }
            Ok(Json(res))
        }
        Err(e) => Err((StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": e})))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(dex: &str, liq: f64, price: Option<f64>) -> PoolRow {
        PoolRow {
            dex: dex.into(), label: None, address: String::new(), url: None, fee_bps: None, liquidity_usd: liq,
            volume_24h: liq, volume_1h: liq / 24.0, turnover_24h: 1.0, fee_apr_pct: None, price, price_dev_pct: None,
            buys_24h: 0, sells_24h: 0, buys_1h: 0, sells_1h: 0, age_days: Some(100.0), v3: false,
        }
    }

    #[test]
    fn constant_liquidity_swap_matches_the_closed_form() {
        // One wide segment: x*y=k inside it. token1 in, price rises.
        let segs = segments(0, 1e6, vec![], 50_000);
        let (out, sp_after, exhausted) = swap(&segs, 1.0, false, 1e4);
        assert!(!exhausted);
        // sqrtP' = 1 + dy/L; dx = L(1 - 1/sqrtP').
        let expect_sp = 1.0 + 1e4 / 1e6;
        assert!((sp_after - expect_sp).abs() < 1e-12);
        assert!((out - 1e6 * (1.0 - 1.0 / expect_sp)).abs() < 1e-6);
        // And token0 in, price falls.
        let (out0, sp0, _) = swap(&segs, 1.0, true, 1e4);
        assert!((sp0 - 1e6 / (1e6 + 1e4)).abs() < 1e-12);
        assert!((out0 - 1e6 * (1.0 - sp0)).abs() < 1e-6);
    }

    #[test]
    fn crossing_a_tick_changes_liquidity_and_running_out_is_flagged() {
        // Liquidity 1e6 up to tick 100, nothing above (net -1e6 at 100).
        let segs = segments(0, 1e6, vec![(100, -1e6), (-100, 1e6)], 1_000);
        assert_eq!(segs.iter().find(|s| s.lo == 100).unwrap().liquidity, 0.0);
        let cap = 1e6 * (sqrt_at(100) - 1.0);
        let (_, sp, exhausted) = swap(&segs, 1.0, false, cap * 0.5);
        assert!(!exhausted && sp < sqrt_at(100));
        let (_, _, exhausted) = swap(&segs, 1.0, false, cap * 2.0);
        assert!(exhausted, "no liquidity past tick 100 within the window");
    }

    #[test]
    fn segments_cover_the_window_without_gaps() {
        let segs = segments(15, 500.0, vec![(10, 100.0), (20, -50.0), (-30, 400.0)], 100);
        assert_eq!(segs.first().unwrap().lo, -85);
        assert_eq!(segs.last().unwrap().hi, 115);
        for w in segs.windows(2) {
            assert_eq!(w[0].hi, w[1].lo);
        }
        // Above 20: 500 - 50. Below 10: 500 - 100. Below -30: 400 - 400.
        let at = |t: i64| segs.iter().find(|s| s.lo <= t && t < s.hi).unwrap().liquidity;
        assert_eq!(at(25), 450.0);
        assert_eq!(at(0), 400.0);
        assert_eq!(at(-50), 0.0);
    }

    #[test]
    fn bands_sum_to_the_window_value() {
        let segs = segments(0, 1e6, vec![], 10_000);
        let b = bands(&segs, 0, |p| p, 1.0);
        assert_eq!(b.len(), BANDS);
        let span = ((1.0 + BAND_SPAN).ln() / 1.0001f64.ln()).round() as i64;
        let total: f64 = b.iter().map(|x| x.value_usd).sum();
        let expect = 1e6 * (sqrt_at(span) - sqrt_at(-span));
        assert!((total - expect).abs() / expect < 1e-9);
        assert!(b.windows(2).all(|w| w[0].price_hi <= w[1].price_lo + 1e-12));
    }

    #[test]
    fn deviation_is_from_the_liquidity_weighted_median() {
        let mut p = vec![pool("a", 1e6, Some(100.0)), pool("b", 1e5, Some(102.0)), pool("c", 1e4, Some(90.0))];
        mark_deviation(&mut p);
        assert_eq!(p[0].price_dev_pct, Some(0.0));
        assert!((p[1].price_dev_pct.unwrap() - 2.0).abs() < 1e-9);
    }

    #[test]
    fn checks_flag_size_impact_age_and_spread() {
        let mut pools = vec![pool("uniswap", 1e6, Some(100.0)), pool("sushiswap", 5e5, Some(102.0))];
        pools[1].age_days = Some(2.0);
        mark_deviation(&mut pools);
        let depth = Depth {
            pool: String::new(), dex: "uniswap".into(), fee_bps: 5.0, price: 100.0, bands: vec![],
            trade: Some(TradeSim { amount_in: 1.0, amount_out: 1.0, value_usd: None, avg_price: 98.0, price_after: 96.0, impact_pct: 2.0, fee_pct: 0.05, exhausted: false }),
        };
        let c = checks(&pools, Some(&depth), Some(50_000.0));
        let codes: Vec<&str> = c.iter().map(|x| x.code).collect();
        assert!(codes.contains(&"thin_liquidity"));
        assert!(codes.contains(&"high_impact"));
        assert!(codes.contains(&"new_pool"));
        assert!(codes.contains(&"price_spread"));
        assert_eq!(checks(&[], None, None)[0].code, "no_pools");
        // A small trade on calm, deep pools raises nothing.
        let calm = vec![pool("uniswap", 1e7, Some(100.0))];
        assert!(checks(&calm, None, Some(1_000.0)).is_empty());
    }

    /// Live check against DexScreener and public RPCs: `cargo test --lib pool_check_live -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore]
    async fn pool_check_live() {
        for (chain, from, to, amount) in [
            ("polygon", "USDC", "WETH", "50000000000"),
            ("ethereum", "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2", "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", "100000000000000000000"),
            ("base", "0x4200000000000000000000000000000000000006", "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", "1000000000000000000"),
        ] {
            let q = PoolCheckQuery { chain: chain.into(), from: from.into(), to: to.into(), amount: Some(amount.into()) };
            match run(&q).await {
                Ok(r) => {
                    println!("== {chain} {}→{} pools={} note={:?}", r.from.symbol, r.to.symbol, r.pools.len(), r.depth_note);
                    for p in r.pools.iter().take(4) {
                        println!("  {} {:?} fee={:?} liq={:?} vol={:?} price={:?} dev={:?}", p.dex, p.label, p.fee_bps, p.liquidity_usd, p.volume_24h, p.price, p.price_dev_pct);
                    }
                    if let Some(d) = &r.depth {
                        let total: f64 = d.bands.iter().map(|b| b.value_usd).sum();
                        println!("  depth {} price={} bands={} band_total_usd={total:.0}", d.dex, d.price, d.bands.len());
                        println!("  trade {:?}", d.trade);
                    }
                    for c in &r.checks { println!("  check {} {} {:?}", c.level, c.code, c.params); }
                }
                Err(e) => println!("== {chain} ERROR {e}"),
            }
        }
    }
}
