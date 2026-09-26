//! Read-only clients for the public endpoints of the venues we analyse.
//!
//! Everything here is unauthenticated market data: klines, tickers, open
//! interest, funding, long/short ratios, order books and trades. No key is
//! sent, no order can be placed, and nothing in this file has write access to
//! anything.
//!
//! # Why not reuse `brokers::`
//!
//! `brokers::` models an account: it signs requests, tracks credentials, and
//! its `Broker` trait is shaped around placing and settling orders. The
//! analytics surface needs none of that and needs several things `Broker` has
//! no notion of — open-interest history, taker ratios, depth snapshots, per
//! venue. Bolting those onto the trading trait would put market-data
//! endpoints behind a credential requirement they do not have.
//!
//! # Failure is data
//!
//! Every call returns `Result<_, String>` and callers are expected to record
//! the failure in [`Coverage`](super::Coverage) rather than drop it. A venue
//! that rate-limited us is a fact about the response, not an internal detail.

use std::{sync::Arc, time::Duration};

use dashmap::DashMap;
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;

use super::cache::{self, Ttl};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(12);

/// One pooled client for every public market-data request. Constructing a
/// client per call discarded keep-alive connections and repeated DNS/TLS work
/// during large analytics fan-outs.
static HTTP_CLIENT: Lazy<reqwest::Client> = Lazy::new(|| {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .user_agent("EpochalQuant/1.0 (market-analytics; read-only)")
        .build()
        .unwrap_or_default()
});

/// Coalesce simultaneous cache misses for the same upstream URL. Dashboard
/// fan-out commonly asks for the same all-market payload concurrently; only
/// the first caller should download it, while the rest consume its cached
/// result after acquiring this lock.
static IN_FLIGHT_FETCHES: Lazy<DashMap<String, Arc<Mutex<()>>>> = Lazy::new(DashMap::new);
const MAX_FETCH_LOCKS: usize = 4_096;

/// The venues this module can read.
///
/// Five, not fifteen. Each one here is actually implemented and actually
/// tested against; a longer list would be a marketing number rather than a
/// capability, and the coverage block on every response would have to admit
/// it anyway.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    Binance,
    Bybit,
    Okx,
    Bitget,
    Kucoin,
}

impl Venue {
    pub fn as_str(self) -> &'static str {
        match self {
            Venue::Binance => "binance",
            Venue::Bybit => "bybit",
            Venue::Okx => "okx",
            Venue::Bitget => "bitget",
            Venue::Kucoin => "kucoin",
        }
    }

    pub fn parse(value: &str) -> Option<Venue> {
        match value.trim().to_ascii_lowercase().as_str() {
            "binance" => Some(Venue::Binance),
            "bybit" => Some(Venue::Bybit),
            "okx" => Some(Venue::Okx),
            "bitget" => Some(Venue::Bitget),
            "kucoin" => Some(Venue::Kucoin),
            _ => None,
        }
    }

    /// Venues that serve every endpoint this module uses. The other two are
    /// price-and-volume only, which matters for tools that need funding or
    /// open interest.
    pub const FULL_DERIVATIVES: [Venue; 3] = [Venue::Binance, Venue::Bybit, Venue::Okx];

    pub const ALL: [Venue; 5] = [Venue::Binance, Venue::Bybit, Venue::Okx, Venue::Bitget, Venue::Kucoin];

    pub fn serves_derivatives(self) -> bool {
        Venue::FULL_DERIVATIVES.contains(&self)
    }

    /// Translate a canonical `BTCUSDT` into the venue's own spelling.
    ///
    /// Getting this wrong does not error — it returns an empty result that
    /// looks like "this market does not trade here" — so it is one function
    /// with a test per venue rather than a format string at each call site.
    pub fn symbol_for(self, canonical: &str) -> String {
        let upper = canonical.to_uppercase();
        match self {
            Venue::Binance | Venue::Bybit | Venue::Bitget => upper,
            Venue::Okx => {
                // OKX perpetual: BASE-QUOTE-SWAP.
                for quote in ["USDT", "USDC", "USD"] {
                    if let Some(base) = upper.strip_suffix(quote) {
                        if !base.is_empty() {
                            return format!("{base}-{quote}-SWAP");
                        }
                    }
                }
                upper
            }
            Venue::Kucoin => {
                for quote in ["USDT", "USDC", "USD"] {
                    if let Some(base) = upper.strip_suffix(quote) {
                        if !base.is_empty() {
                            return format!("{base}-{quote}");
                        }
                    }
                }
                upper
            }
        }
    }

    /// Translate a canonical interval into the venue's own spelling.
    pub fn interval_for(self, interval: Interval) -> &'static str {
        match self {
            Venue::Binance | Venue::Bitget => interval.binance(),
            Venue::Bybit => interval.bybit(),
            Venue::Okx => interval.okx(),
            Venue::Kucoin => interval.kucoin(),
        }
    }
}

/// The bar intervals the analytics surface offers.
///
/// A closed set rather than a free string: intervals are interpolated into
/// upstream URLs, and every venue spells them differently, so an unrecognised
/// one has to fail here rather than 400 five different ways downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Interval {
    OneMinute,
    FiveMinutes,
    FifteenMinutes,
    OneHour,
    FourHours,
    OneDay,
}

impl Interval {
    pub fn parse(value: &str) -> Option<Interval> {
        match value.trim().to_ascii_lowercase().as_str() {
            "1m" => Some(Interval::OneMinute),
            "5m" => Some(Interval::FiveMinutes),
            "15m" => Some(Interval::FifteenMinutes),
            "1h" => Some(Interval::OneHour),
            "4h" => Some(Interval::FourHours),
            "1d" => Some(Interval::OneDay),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        self.binance()
    }

    pub fn binance(self) -> &'static str {
        match self {
            Interval::OneMinute => "1m",
            Interval::FiveMinutes => "5m",
            Interval::FifteenMinutes => "15m",
            Interval::OneHour => "1h",
            Interval::FourHours => "4h",
            Interval::OneDay => "1d",
        }
    }

    pub fn bybit(self) -> &'static str {
        match self {
            Interval::OneMinute => "1",
            Interval::FiveMinutes => "5",
            Interval::FifteenMinutes => "15",
            Interval::OneHour => "60",
            Interval::FourHours => "240",
            Interval::OneDay => "D",
        }
    }

    pub fn okx(self) -> &'static str {
        match self {
            Interval::OneMinute => "1m",
            Interval::FiveMinutes => "5m",
            Interval::FifteenMinutes => "15m",
            Interval::OneHour => "1H",
            Interval::FourHours => "4H",
            Interval::OneDay => "1D",
        }
    }

    pub fn kucoin(self) -> &'static str {
        match self {
            Interval::OneMinute => "1min",
            Interval::FiveMinutes => "5min",
            Interval::FifteenMinutes => "15min",
            Interval::OneHour => "1hour",
            Interval::FourHours => "4hour",
            Interval::OneDay => "1day",
        }
    }

    /// Milliseconds in one bar. Used to turn a bar count into a time window.
    pub fn millis(self) -> i64 {
        match self {
            Interval::OneMinute => 60_000,
            Interval::FiveMinutes => 300_000,
            Interval::FifteenMinutes => 900_000,
            Interval::OneHour => 3_600_000,
            Interval::FourHours => 14_400_000,
            Interval::OneDay => 86_400_000,
        }
    }

    /// The period spelling Binance's `futures/data/*` endpoints want, which is
    /// a different (and smaller) set than the kline intervals.
    pub fn binance_stat_period(self) -> &'static str {
        match self {
            Interval::OneMinute => "5m",
            other => other.binance(),
        }
    }
}

// ---------------------------------------------------------------------------
// Shapes
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    pub open_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    /// Base-asset volume.
    pub volume: f64,
    /// Quote-asset volume, where the venue reports it. Zero when it does not.
    pub quote_volume: f64,
    /// Taker buy base volume, where the venue reports it. Binance only, and
    /// the reason the net-taker-flow tool is Binance-only.
    pub taker_buy_volume: Option<f64>,
}

impl Candle {
    /// Convert to the platform's kline type so the existing indicator and
    /// pattern code can run on it unchanged.
    pub fn to_kline(self, interval: Interval) -> Option<crate::brokers::traits::Kline> {
        use rust_decimal::Decimal;
        use rust_decimal::prelude::FromPrimitive;
        Some(crate::brokers::traits::Kline {
            open_time: self.open_time,
            open: Decimal::from_f64(self.open)?,
            high: Decimal::from_f64(self.high)?,
            low: Decimal::from_f64(self.low)?,
            close: Decimal::from_f64(self.close)?,
            volume: Decimal::from_f64(self.volume)?,
            close_time: self.open_time + interval.millis(),
        })
    }
}

pub fn to_klines(candles: &[Candle], interval: Interval) -> Vec<crate::brokers::traits::Kline> {
    candles.iter().filter_map(|candle| candle.to_kline(interval)).collect()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ticker {
    pub symbol: String,
    pub last_price: f64,
    pub change_pct_24h: f64,
    pub high_24h: f64,
    pub low_24h: f64,
    /// Quote-currency turnover over 24h.
    pub quote_volume_24h: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct OpenInterestPoint {
    pub time_ms: i64,
    /// In contracts or base units, depending on the venue's convention.
    pub value: f64,
    /// Notional, where the venue reports it.
    pub value_usd: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FundingPoint {
    pub time_ms: i64,
    /// Per-interval rate as a decimal fraction, e.g. 0.0001 = 1 bp.
    pub rate: f64,
}

/// A long/short participation reading. Which population it describes depends
/// on the endpoint — see [`RatioKind`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RatioPoint {
    pub time_ms: i64,
    pub long_share: f64,
    pub short_share: f64,
    pub ratio: f64,
}

/// Which long/short statistic is being asked for.
///
/// These are genuinely different populations and are routinely conflated: the
/// global account ratio counts *accounts*, the top-trader position ratio
/// weights by *size*, and they frequently disagree — which is itself the
/// signal in the "whale versus retail" tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RatioKind {
    /// All accounts holding a position, unweighted.
    GlobalAccounts,
    /// The largest accounts, counted as accounts.
    TopAccounts,
    /// The largest accounts, weighted by position size.
    TopPositions,
}

impl RatioKind {
    fn binance_path(self) -> &'static str {
        match self {
            RatioKind::GlobalAccounts => "globalLongShortAccountRatio",
            RatioKind::TopAccounts => "topLongShortAccountRatio",
            RatioKind::TopPositions => "topLongShortPositionRatio",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            RatioKind::GlobalAccounts => "global_accounts",
            RatioKind::TopAccounts => "top_accounts",
            RatioKind::TopPositions => "top_positions",
        }
    }

    pub fn parse(value: &str) -> Option<RatioKind> {
        match value.trim().to_ascii_lowercase().as_str() {
            "global_accounts" | "global" => Some(RatioKind::GlobalAccounts),
            "top_accounts" => Some(RatioKind::TopAccounts),
            "top_positions" | "top" => Some(RatioKind::TopPositions),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TakerFlowPoint {
    pub time_ms: i64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub ratio: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: f64,
    pub quantity: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DepthSnapshot {
    pub time_ms: i64,
    /// Descending by price.
    pub bids: Vec<BookLevel>,
    /// Ascending by price.
    pub asks: Vec<BookLevel>,
}

impl DepthSnapshot {
    pub fn mid(&self) -> Option<f64> {
        let bid = self.bids.first()?.price;
        let ask = self.asks.first()?.price;
        ((bid + ask) / 2.0).is_finite().then_some((bid + ask) / 2.0)
    }

    pub fn spread_bps(&self) -> Option<f64> {
        let bid = self.bids.first()?.price;
        let ask = self.asks.first()?.price;
        let mid = self.mid()?;
        (mid > 0.0).then(|| (ask - bid) / mid * 10_000.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub time_ms: i64,
    pub price: f64,
    pub quantity: f64,
    /// True when the buyer was the maker — i.e. the aggressor was a seller.
    pub buyer_is_maker: bool,
}

impl Trade {
    pub fn notional(&self) -> f64 {
        self.price * self.quantity
    }

    /// Signed by aggressor: positive when a taker bought.
    pub fn signed_notional(&self) -> f64 {
        if self.buyer_is_maker { -self.notional() } else { self.notional() }
    }
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

/// GET a URL, returning the body, with the TTL cache in front of it.
async fn fetch(url: &str, ttl: Ttl) -> Result<String, String> {
    if let Some(cached) = cache::get(url) {
        return Ok(cached.to_string());
    }

    if IN_FLIGHT_FETCHES.len() >= MAX_FETCH_LOCKS {
        // Retain only locks currently cloned by active/waiting requests.
        // This bounds attacker-controlled symbol URLs without disrupting a
        // fetch already in progress.
        IN_FLIGHT_FETCHES.retain(|_, lock| Arc::strong_count(lock) > 1);
    }
    let fetch_lock = IN_FLIGHT_FETCHES
        .entry(url.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone();
    let _fetch_guard = fetch_lock.lock().await;

    // Another request may have filled the cache while this caller waited.
    if let Some(cached) = cache::get(url) {
        return Ok(cached.to_string());
    }

    let response = HTTP_CLIENT
        .get(url)
        .send()
        .await
        .map_err(|error| describe_transport_error(&error))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| format!("The response could not be read: {error}"))?;
    if !status.is_success() {
        // 418/429 are the rate-limit codes on the venues we read, and they are
        // worth naming because the caller's correct response is different:
        // back off rather than retry.
        return Err(match status.as_u16() {
            418 | 429 => "The venue is rate-limiting this deployment; try again shortly.".to_string(),
            451 | 403 => "The venue refused the request from this region.".to_string(),
            other => format!("The venue returned HTTP {other}."),
        });
    }
    cache::put(url, &body, ttl);
    Ok(body)
}

fn describe_transport_error(error: &reqwest::Error) -> String {
    if error.is_timeout() {
        "The venue did not answer in time.".to_string()
    } else if error.is_connect() {
        "The venue could not be reached.".to_string()
    } else {
        format!("Network error talking to the venue: {error}")
    }
}

/// GET an arbitrary public URL through the same client, cache and error
/// vocabulary as the venue calls.
///
/// Exposed for the handful of non-venue public sources the analytics surface
/// reads — the third-party sentiment index, the on-chain aggregator — so they
/// do not each grow their own HTTP client with its own timeout and its own
/// idea of what a rate-limit response means.
pub async fn fetch_public(url: &str, ttl: Ttl) -> Result<String, String> {
    fetch(url, ttl).await
}

async fn fetch_json(url: &str, ttl: Ttl) -> Result<Value, String> {
    let body = fetch(url, ttl).await?;
    serde_json::from_str(&body).map_err(|error| format!("The venue's reply was not JSON: {error}"))
}

/// Numbers arrive as JSON strings on every venue here except Binance's kline
/// arrays, and as numbers there. One extractor rather than a `parse()` at each
/// of a hundred call sites.
fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64().filter(|value| value.is_finite()),
        Value::String(text) => text.trim().parse::<f64>().ok().filter(|value| value.is_finite()),
        _ => None,
    }
}

fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64().or_else(|| number.as_f64().map(|value| value as i64)),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn bound(limit: usize, max: usize) -> usize {
    limit.clamp(1, max)
}

// ---------------------------------------------------------------------------
// Klines
// ---------------------------------------------------------------------------

/// Recent bars from one venue, newest last.
pub async fn klines(venue: Venue, symbol: &str, interval: Interval, limit: usize) -> Result<Vec<Candle>, String> {
    let limit = bound(limit, 1_000);
    let venue_symbol = venue.symbol_for(symbol);
    let ttl = if matches!(interval, Interval::OneMinute) { Ttl::Realtime } else { Ttl::Fast };
    match venue {
        Venue::Binance => {
            let url = format!(
                "https://fapi.binance.com/fapi/v1/klines?symbol={venue_symbol}&interval={}&limit={limit}",
                interval.binance()
            );
            parse_binance_klines(&fetch_json(&url, ttl).await?)
        }
        Venue::Bybit => {
            let url = format!(
                "https://api.bybit.com/v5/market/kline?category=linear&symbol={venue_symbol}&interval={}&limit={limit}",
                interval.bybit()
            );
            parse_bybit_klines(&fetch_json(&url, ttl).await?)
        }
        Venue::Okx => {
            let url = format!(
                "https://www.okx.com/api/v5/market/candles?instId={venue_symbol}&bar={}&limit={}",
                interval.okx(),
                limit.min(300)
            );
            parse_okx_klines(&fetch_json(&url, ttl).await?)
        }
        Venue::Bitget => {
            let url = format!(
                "https://api.bitget.com/api/v2/mix/market/candles?symbol={venue_symbol}&productType=USDT-FUTURES&granularity={}&limit={limit}",
                interval.binance()
            );
            parse_bitget_klines(&fetch_json(&url, ttl).await?)
        }
        Venue::Kucoin => {
            let url = format!(
                "https://api.kucoin.com/api/v1/market/candles?type={}&symbol={venue_symbol}",
                interval.kucoin()
            );
            parse_kucoin_klines(&fetch_json(&url, ttl).await?, limit)
        }
    }
}

fn parse_binance_klines(value: &Value) -> Result<Vec<Candle>, String> {
    let rows = value.as_array().ok_or("The venue returned an unexpected kline shape.")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let row = row.as_array()?;
            Some(Candle {
                open_time: integer(row.first()?)?,
                open: number(row.get(1)?)?,
                high: number(row.get(2)?)?,
                low: number(row.get(3)?)?,
                close: number(row.get(4)?)?,
                volume: number(row.get(5)?)?,
                quote_volume: row.get(7).and_then(number).unwrap_or(0.0),
                taker_buy_volume: row.get(9).and_then(number),
            })
        })
        .collect())
}

fn parse_bybit_klines(value: &Value) -> Result<Vec<Candle>, String> {
    let rows = value
        .get("result")
        .and_then(|result| result.get("list"))
        .and_then(Value::as_array)
        .ok_or("Bybit returned an unexpected kline shape.")?;
    let mut candles: Vec<Candle> = rows
        .iter()
        .filter_map(|row| {
            let row = row.as_array()?;
            Some(Candle {
                open_time: integer(row.first()?)?,
                open: number(row.get(1)?)?,
                high: number(row.get(2)?)?,
                low: number(row.get(3)?)?,
                close: number(row.get(4)?)?,
                volume: number(row.get(5)?)?,
                quote_volume: row.get(6).and_then(number).unwrap_or(0.0),
                taker_buy_volume: None,
            })
        })
        .collect();
    // Bybit returns newest first; every consumer here assumes chronological.
    candles.reverse();
    Ok(candles)
}

fn parse_okx_klines(value: &Value) -> Result<Vec<Candle>, String> {
    let rows = value.get("data").and_then(Value::as_array).ok_or("OKX returned an unexpected kline shape.")?;
    let mut candles: Vec<Candle> = rows
        .iter()
        .filter_map(|row| {
            let row = row.as_array()?;
            Some(Candle {
                open_time: integer(row.first()?)?,
                open: number(row.get(1)?)?,
                high: number(row.get(2)?)?,
                low: number(row.get(3)?)?,
                close: number(row.get(4)?)?,
                volume: number(row.get(5)?)?,
                quote_volume: row.get(7).and_then(number).unwrap_or(0.0),
                taker_buy_volume: None,
            })
        })
        .collect();
    candles.reverse();
    Ok(candles)
}

fn parse_bitget_klines(value: &Value) -> Result<Vec<Candle>, String> {
    let rows = value.get("data").and_then(Value::as_array).ok_or("Bitget returned an unexpected kline shape.")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let row = row.as_array()?;
            Some(Candle {
                open_time: integer(row.first()?)?,
                open: number(row.get(1)?)?,
                high: number(row.get(2)?)?,
                low: number(row.get(3)?)?,
                close: number(row.get(4)?)?,
                volume: number(row.get(5)?)?,
                quote_volume: row.get(6).and_then(number).unwrap_or(0.0),
                taker_buy_volume: None,
            })
        })
        .collect())
}

fn parse_kucoin_klines(value: &Value, limit: usize) -> Result<Vec<Candle>, String> {
    let rows = value.get("data").and_then(Value::as_array).ok_or("KuCoin returned an unexpected kline shape.")?;
    let mut candles: Vec<Candle> = rows
        .iter()
        .filter_map(|row| {
            let row = row.as_array()?;
            // KuCoin: [time(seconds), open, close, high, low, volume, turnover].
            Some(Candle {
                open_time: integer(row.first()?)? * 1_000,
                open: number(row.get(1)?)?,
                close: number(row.get(2)?)?,
                high: number(row.get(3)?)?,
                low: number(row.get(4)?)?,
                volume: number(row.get(5)?)?,
                quote_volume: row.get(6).and_then(number).unwrap_or(0.0),
                taker_buy_volume: None,
            })
        })
        .collect();
    candles.reverse();
    if candles.len() > limit {
        candles.drain(..candles.len() - limit);
    }
    Ok(candles)
}

// ---------------------------------------------------------------------------
// Tickers
// ---------------------------------------------------------------------------

/// Every symbol's 24h summary on one venue.
pub async fn all_tickers(venue: Venue) -> Result<Vec<Ticker>, String> {
    match venue {
        Venue::Binance => {
            let value = fetch_json("https://fapi.binance.com/fapi/v1/ticker/24hr", Ttl::Fast).await?;
            let rows = value.as_array().ok_or("Binance returned an unexpected ticker shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(Ticker {
                        symbol: row.get("symbol")?.as_str()?.to_string(),
                        last_price: number(row.get("lastPrice")?)?,
                        change_pct_24h: number(row.get("priceChangePercent")?)?,
                        high_24h: row.get("highPrice").and_then(number).unwrap_or(0.0),
                        low_24h: row.get("lowPrice").and_then(number).unwrap_or(0.0),
                        quote_volume_24h: row.get("quoteVolume").and_then(number).unwrap_or(0.0),
                    })
                })
                .collect())
        }
        Venue::Bybit => {
            let value =
                fetch_json("https://api.bybit.com/v5/market/tickers?category=linear", Ttl::Fast).await?;
            let rows = value
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .ok_or("Bybit returned an unexpected ticker shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(Ticker {
                        symbol: row.get("symbol")?.as_str()?.to_string(),
                        last_price: number(row.get("lastPrice")?)?,
                        change_pct_24h: row.get("price24hPcnt").and_then(number).unwrap_or(0.0) * 100.0,
                        high_24h: row.get("highPrice24h").and_then(number).unwrap_or(0.0),
                        low_24h: row.get("lowPrice24h").and_then(number).unwrap_or(0.0),
                        quote_volume_24h: row.get("turnover24h").and_then(number).unwrap_or(0.0),
                    })
                })
                .collect())
        }
        Venue::Okx => {
            let value =
                fetch_json("https://www.okx.com/api/v5/market/tickers?instType=SWAP", Ttl::Fast).await?;
            let rows = value.get("data").and_then(Value::as_array).ok_or("OKX returned an unexpected ticker shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    let last = number(row.get("last")?)?;
                    let open = number(row.get("open24h")?)?;
                    Some(Ticker {
                        symbol: row.get("instId")?.as_str()?.to_string(),
                        last_price: last,
                        change_pct_24h: if open > 0.0 { (last / open - 1.0) * 100.0 } else { 0.0 },
                        high_24h: row.get("high24h").and_then(number).unwrap_or(0.0),
                        low_24h: row.get("low24h").and_then(number).unwrap_or(0.0),
                        quote_volume_24h: row.get("volCcy24h").and_then(number).unwrap_or(0.0),
                    })
                })
                .collect())
        }
        Venue::Bitget => {
            let value = fetch_json(
                "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES",
                Ttl::Fast,
            )
            .await?;
            let rows = value.get("data").and_then(Value::as_array).ok_or("Bitget returned an unexpected ticker shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(Ticker {
                        symbol: row.get("symbol")?.as_str()?.to_string(),
                        last_price: number(row.get("lastPr")?)?,
                        change_pct_24h: row.get("change24h").and_then(number).unwrap_or(0.0) * 100.0,
                        high_24h: row.get("high24h").and_then(number).unwrap_or(0.0),
                        low_24h: row.get("low24h").and_then(number).unwrap_or(0.0),
                        quote_volume_24h: row.get("usdtVolume").and_then(number).unwrap_or(0.0),
                    })
                })
                .collect())
        }
        Venue::Kucoin => {
            let value = fetch_json("https://api.kucoin.com/api/v1/market/allTickers", Ttl::Fast).await?;
            let rows = value
                .get("data")
                .and_then(|data| data.get("ticker"))
                .and_then(Value::as_array)
                .ok_or("KuCoin returned an unexpected ticker shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(Ticker {
                        symbol: row.get("symbol")?.as_str()?.to_string(),
                        last_price: number(row.get("last")?)?,
                        change_pct_24h: row.get("changeRate").and_then(number).unwrap_or(0.0) * 100.0,
                        high_24h: row.get("high").and_then(number).unwrap_or(0.0),
                        low_24h: row.get("low").and_then(number).unwrap_or(0.0),
                        quote_volume_24h: row.get("volValue").and_then(number).unwrap_or(0.0),
                    })
                })
                .collect())
        }
    }
}

/// One symbol's 24h summary.
pub async fn ticker(venue: Venue, symbol: &str) -> Result<Ticker, String> {
    let wanted = venue.symbol_for(symbol);
    all_tickers(venue)
        .await?
        .into_iter()
        .find(|ticker| ticker.symbol == wanted)
        .ok_or_else(|| format!("{wanted} does not trade on {}.", venue.as_str()))
}

// ---------------------------------------------------------------------------
// Open interest
// ---------------------------------------------------------------------------

/// Current open interest.
pub async fn open_interest(venue: Venue, symbol: &str) -> Result<OpenInterestPoint, String> {
    let venue_symbol = venue.symbol_for(symbol);
    match venue {
        Venue::Binance => {
            let url = format!("https://fapi.binance.com/fapi/v1/openInterest?symbol={venue_symbol}");
            let value = fetch_json(&url, Ttl::Fast).await?;
            Ok(OpenInterestPoint {
                time_ms: value.get("time").and_then(integer).unwrap_or_else(super::now_ms),
                value: value.get("openInterest").and_then(number).ok_or("Binance did not report open interest.")?,
                value_usd: None,
            })
        }
        Venue::Bybit => {
            let url = format!(
                "https://api.bybit.com/v5/market/open-interest?category=linear&symbol={venue_symbol}&intervalTime=5min&limit=1"
            );
            let value = fetch_json(&url, Ttl::Fast).await?;
            let row = value
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .ok_or("Bybit did not report open interest.")?;
            Ok(OpenInterestPoint {
                time_ms: row.get("timestamp").and_then(integer).unwrap_or_else(super::now_ms),
                value: row.get("openInterest").and_then(number).ok_or("Bybit did not report open interest.")?,
                value_usd: None,
            })
        }
        Venue::Okx => {
            let url = format!("https://www.okx.com/api/v5/public/open-interest?instId={venue_symbol}");
            let value = fetch_json(&url, Ttl::Fast).await?;
            let row = value
                .get("data")
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .ok_or("OKX did not report open interest.")?;
            Ok(OpenInterestPoint {
                time_ms: row.get("ts").and_then(integer).unwrap_or_else(super::now_ms),
                value: row.get("oi").and_then(number).ok_or("OKX did not report open interest.")?,
                value_usd: row.get("oiCcy").and_then(number),
            })
        }
        other => Err(format!("{} is read for price and volume only; it has no open-interest endpoint here.", other.as_str())),
    }
}

/// Historical open interest, oldest first.
pub async fn open_interest_history(
    venue: Venue,
    symbol: &str,
    interval: Interval,
    limit: usize,
) -> Result<Vec<OpenInterestPoint>, String> {
    let limit = bound(limit, 500);
    let venue_symbol = venue.symbol_for(symbol);
    match venue {
        Venue::Binance => {
            let url = format!(
                "https://fapi.binance.com/futures/data/openInterestHist?symbol={venue_symbol}&period={}&limit={limit}",
                interval.binance_stat_period()
            );
            let value = fetch_json(&url, Ttl::Slow).await?;
            let rows = value.as_array().ok_or("Binance returned an unexpected open-interest shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(OpenInterestPoint {
                        time_ms: integer(row.get("timestamp")?)?,
                        value: number(row.get("sumOpenInterest")?)?,
                        value_usd: row.get("sumOpenInterestValue").and_then(number),
                    })
                })
                .collect())
        }
        Venue::Bybit => {
            let url = format!(
                "https://api.bybit.com/v5/market/open-interest?category=linear&symbol={venue_symbol}&intervalTime={}&limit={limit}",
                match interval {
                    Interval::OneMinute | Interval::FiveMinutes => "5min",
                    Interval::FifteenMinutes => "15min",
                    Interval::OneHour => "1h",
                    Interval::FourHours => "4h",
                    Interval::OneDay => "1d",
                }
            );
            let value = fetch_json(&url, Ttl::Slow).await?;
            let rows = value
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .ok_or("Bybit returned an unexpected open-interest shape.")?;
            let mut points: Vec<OpenInterestPoint> = rows
                .iter()
                .filter_map(|row| {
                    Some(OpenInterestPoint {
                        time_ms: integer(row.get("timestamp")?)?,
                        value: number(row.get("openInterest")?)?,
                        value_usd: None,
                    })
                })
                .collect();
            points.sort_by_key(|point| point.time_ms);
            Ok(points)
        }
        other => Err(format!(
            "{} does not publish an open-interest history endpoint we can read without a key.",
            other.as_str()
        )),
    }
}

// ---------------------------------------------------------------------------
// Funding
// ---------------------------------------------------------------------------

/// The current funding rate and the time of the next settlement.
pub async fn funding_now(venue: Venue, symbol: &str) -> Result<(FundingPoint, Option<i64>), String> {
    let venue_symbol = venue.symbol_for(symbol);
    match venue {
        Venue::Binance => {
            let url = format!("https://fapi.binance.com/fapi/v1/premiumIndex?symbol={venue_symbol}");
            let value = fetch_json(&url, Ttl::Fast).await?;
            Ok((
                FundingPoint {
                    time_ms: value.get("time").and_then(integer).unwrap_or_else(super::now_ms),
                    rate: value.get("lastFundingRate").and_then(number).ok_or("Binance did not report funding.")?,
                },
                value.get("nextFundingTime").and_then(integer),
            ))
        }
        Venue::Bybit => {
            let url = format!("https://api.bybit.com/v5/market/tickers?category=linear&symbol={venue_symbol}");
            let value = fetch_json(&url, Ttl::Fast).await?;
            let row = value
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .ok_or("Bybit did not report funding.")?;
            Ok((
                FundingPoint {
                    time_ms: super::now_ms(),
                    rate: row.get("fundingRate").and_then(number).ok_or("Bybit did not report funding.")?,
                },
                row.get("nextFundingTime").and_then(integer),
            ))
        }
        Venue::Okx => {
            let url = format!("https://www.okx.com/api/v5/public/funding-rate?instId={venue_symbol}");
            let value = fetch_json(&url, Ttl::Fast).await?;
            let row = value
                .get("data")
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .ok_or("OKX did not report funding.")?;
            Ok((
                FundingPoint {
                    time_ms: row.get("ts").and_then(integer).unwrap_or_else(super::now_ms),
                    rate: row.get("fundingRate").and_then(number).ok_or("OKX did not report funding.")?,
                },
                row.get("nextFundingTime").and_then(integer),
            ))
        }
        other => Err(format!("{} has no funding endpoint here.", other.as_str())),
    }
}

/// Settled funding history, oldest first.
pub async fn funding_history(venue: Venue, symbol: &str, limit: usize) -> Result<Vec<FundingPoint>, String> {
    let limit = bound(limit, 500);
    let venue_symbol = venue.symbol_for(symbol);
    match venue {
        Venue::Binance => {
            let url = format!(
                "https://fapi.binance.com/fapi/v1/fundingRate?symbol={venue_symbol}&limit={limit}"
            );
            let value = fetch_json(&url, Ttl::Slow).await?;
            let rows = value.as_array().ok_or("Binance returned an unexpected funding shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(FundingPoint {
                        time_ms: integer(row.get("fundingTime")?)?,
                        rate: number(row.get("fundingRate")?)?,
                    })
                })
                .collect())
        }
        Venue::Bybit => {
            let url = format!(
                "https://api.bybit.com/v5/market/funding/history?category=linear&symbol={venue_symbol}&limit={limit}"
            );
            let value = fetch_json(&url, Ttl::Slow).await?;
            let rows = value
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .ok_or("Bybit returned an unexpected funding shape.")?;
            let mut points: Vec<FundingPoint> = rows
                .iter()
                .filter_map(|row| {
                    Some(FundingPoint {
                        time_ms: integer(row.get("fundingRateTimestamp")?)?,
                        rate: number(row.get("fundingRate")?)?,
                    })
                })
                .collect();
            points.sort_by_key(|point| point.time_ms);
            Ok(points)
        }
        Venue::Okx => {
            let url = format!(
                "https://www.okx.com/api/v5/public/funding-rate-history?instId={venue_symbol}&limit={}",
                limit.min(100)
            );
            let value = fetch_json(&url, Ttl::Slow).await?;
            let rows = value.get("data").and_then(Value::as_array).ok_or("OKX returned an unexpected funding shape.")?;
            let mut points: Vec<FundingPoint> = rows
                .iter()
                .filter_map(|row| {
                    Some(FundingPoint {
                        time_ms: integer(row.get("fundingTime")?)?,
                        rate: number(row.get("fundingRate")?)?,
                    })
                })
                .collect();
            points.sort_by_key(|point| point.time_ms);
            Ok(points)
        }
        other => Err(format!("{} has no funding history endpoint here.", other.as_str())),
    }
}

// ---------------------------------------------------------------------------
// Positioning statistics (Binance only)
// ---------------------------------------------------------------------------

/// Long/short participation over time.
///
/// Binance is the only venue of the five that publishes this without a key,
/// which is why every tool built on it says so rather than implying a
/// market-wide reading.
pub async fn long_short_ratio(
    symbol: &str,
    kind: RatioKind,
    interval: Interval,
    limit: usize,
) -> Result<Vec<RatioPoint>, String> {
    let limit = bound(limit, 500);
    let venue_symbol = Venue::Binance.symbol_for(symbol);
    let url = format!(
        "https://fapi.binance.com/futures/data/{}?symbol={venue_symbol}&period={}&limit={limit}",
        kind.binance_path(),
        interval.binance_stat_period()
    );
    let value = fetch_json(&url, Ttl::Slow).await?;
    let rows = value.as_array().ok_or("Binance returned an unexpected ratio shape.")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some(RatioPoint {
                time_ms: integer(row.get("timestamp")?)?,
                long_share: number(row.get("longAccount").or_else(|| row.get("longPosition"))?)?,
                short_share: number(row.get("shortAccount").or_else(|| row.get("shortPosition"))?)?,
                ratio: number(row.get("longShortRatio")?)?,
            })
        })
        .collect())
}

/// Aggressive buy versus aggressive sell volume over time. Binance only.
pub async fn taker_flow(symbol: &str, interval: Interval, limit: usize) -> Result<Vec<TakerFlowPoint>, String> {
    let limit = bound(limit, 500);
    let venue_symbol = Venue::Binance.symbol_for(symbol);
    let url = format!(
        "https://fapi.binance.com/futures/data/takerlongshortRatio?symbol={venue_symbol}&period={}&limit={limit}",
        interval.binance_stat_period()
    );
    let value = fetch_json(&url, Ttl::Slow).await?;
    let rows = value.as_array().ok_or("Binance returned an unexpected taker-flow shape.")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some(TakerFlowPoint {
                time_ms: integer(row.get("timestamp")?)?,
                buy_volume: number(row.get("buyVol")?)?,
                sell_volume: number(row.get("sellVol")?)?,
                ratio: number(row.get("buySellRatio")?)?,
            })
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Depth and trades
// ---------------------------------------------------------------------------

/// One order-book snapshot.
///
/// A snapshot, emphatically — not a history. Every tool built on this says so,
/// because a depth heatmap assembled from snapshots is a different object from
/// one assembled from a continuous feed, and only the second one can show you
/// resting liquidity being pulled.
pub async fn depth(venue: Venue, symbol: &str, limit: usize) -> Result<DepthSnapshot, String> {
    let limit = bound(limit, 1_000);
    let venue_symbol = venue.symbol_for(symbol);
    let (bids_value, asks_value, time_ms) = match venue {
        Venue::Binance => {
            let url = format!("https://fapi.binance.com/fapi/v1/depth?symbol={venue_symbol}&limit={}", nearest_binance_depth(limit));
            let value = fetch_json(&url, Ttl::Realtime).await?;
            (
                value.get("bids").cloned().unwrap_or(Value::Null),
                value.get("asks").cloned().unwrap_or(Value::Null),
                value.get("T").and_then(integer).unwrap_or_else(super::now_ms),
            )
        }
        Venue::Bybit => {
            let url = format!(
                "https://api.bybit.com/v5/market/orderbook?category=linear&symbol={venue_symbol}&limit={}",
                limit.min(500)
            );
            let value = fetch_json(&url, Ttl::Realtime).await?;
            let result = value.get("result").cloned().unwrap_or(Value::Null);
            (
                result.get("b").cloned().unwrap_or(Value::Null),
                result.get("a").cloned().unwrap_or(Value::Null),
                result.get("ts").and_then(integer).unwrap_or_else(super::now_ms),
            )
        }
        Venue::Okx => {
            let url = format!(
                "https://www.okx.com/api/v5/market/books?instId={venue_symbol}&sz={}",
                limit.min(400)
            );
            let value = fetch_json(&url, Ttl::Realtime).await?;
            let row = value
                .get("data")
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .cloned()
                .unwrap_or(Value::Null);
            (
                row.get("bids").cloned().unwrap_or(Value::Null),
                row.get("asks").cloned().unwrap_or(Value::Null),
                row.get("ts").and_then(integer).unwrap_or_else(super::now_ms),
            )
        }
        other => return Err(format!("{} has no depth endpoint here.", other.as_str())),
    };

    let parse_side = |value: &Value| -> Vec<BookLevel> {
        value
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let row = row.as_array()?;
                        Some(BookLevel { price: number(row.first()?)?, quantity: number(row.get(1)?)? })
                    })
                    .filter(|level| level.price > 0.0 && level.quantity > 0.0)
                    .collect()
            })
            .unwrap_or_default()
    };

    let mut bids = parse_side(&bids_value);
    let mut asks = parse_side(&asks_value);
    if bids.is_empty() || asks.is_empty() {
        return Err("The venue returned an empty order book.".to_string());
    }
    bids.sort_by(|left, right| right.price.total_cmp(&left.price));
    asks.sort_by(|left, right| left.price.total_cmp(&right.price));
    Ok(DepthSnapshot { time_ms, bids, asks })
}

/// Binance only accepts a fixed set of depth limits and 400s on anything else.
fn nearest_binance_depth(limit: usize) -> usize {
    const ALLOWED: [usize; 6] = [5, 10, 20, 50, 100, 500];
    ALLOWED
        .into_iter()
        .find(|allowed| *allowed >= limit)
        .unwrap_or(1_000)
}

/// Recent trades, oldest first.
pub async fn recent_trades(venue: Venue, symbol: &str, limit: usize) -> Result<Vec<Trade>, String> {
    let limit = bound(limit, 1_000);
    let venue_symbol = venue.symbol_for(symbol);
    match venue {
        Venue::Binance => {
            let url = format!("https://fapi.binance.com/fapi/v1/aggTrades?symbol={venue_symbol}&limit={limit}");
            let value = fetch_json(&url, Ttl::Realtime).await?;
            let rows = value.as_array().ok_or("Binance returned an unexpected trade shape.")?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    Some(Trade {
                        time_ms: integer(row.get("T")?)?,
                        price: number(row.get("p")?)?,
                        quantity: number(row.get("q")?)?,
                        buyer_is_maker: row.get("m")?.as_bool()?,
                    })
                })
                .collect())
        }
        Venue::Bybit => {
            let url = format!(
                "https://api.bybit.com/v5/market/recent-trade?category=linear&symbol={venue_symbol}&limit={}",
                limit.min(1_000)
            );
            let value = fetch_json(&url, Ttl::Realtime).await?;
            let rows = value
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .ok_or("Bybit returned an unexpected trade shape.")?;
            let mut trades: Vec<Trade> = rows
                .iter()
                .filter_map(|row| {
                    // Bybit reports the TAKER side in `S`, so a taker sell is
                    // Binance's buyer_is_maker == true. Getting this backwards
                    // inverts every order-flow reading built on it.
                    let taker_side = row.get("S")?.as_str()?;
                    Some(Trade {
                        time_ms: integer(row.get("time")?)?,
                        price: number(row.get("price")?)?,
                        quantity: number(row.get("size")?)?,
                        buyer_is_maker: taker_side.eq_ignore_ascii_case("sell"),
                    })
                })
                .collect();
            trades.sort_by_key(|trade| trade.time_ms);
            Ok(trades)
        }
        Venue::Okx => {
            let url = format!(
                "https://www.okx.com/api/v5/market/trades?instId={venue_symbol}&limit={}",
                limit.min(500)
            );
            let value = fetch_json(&url, Ttl::Realtime).await?;
            let rows = value.get("data").and_then(Value::as_array).ok_or("OKX returned an unexpected trade shape.")?;
            let mut trades: Vec<Trade> = rows
                .iter()
                .filter_map(|row| {
                    let taker_side = row.get("side")?.as_str()?;
                    Some(Trade {
                        time_ms: integer(row.get("ts")?)?,
                        price: number(row.get("px")?)?,
                        quantity: number(row.get("sz")?)?,
                        buyer_is_maker: taker_side.eq_ignore_ascii_case("sell"),
                    })
                })
                .collect();
            trades.sort_by_key(|trade| trade.time_ms);
            Ok(trades)
        }
        other => Err(format!("{} has no public trade endpoint here.", other.as_str())),
    }
}

// ---------------------------------------------------------------------------
// Symbol universe
// ---------------------------------------------------------------------------

/// Perpetual symbols on a venue, most liquid first.
pub async fn liquid_symbols(venue: Venue, limit: usize) -> Result<Vec<String>, String> {
    let mut tickers = all_tickers(venue).await?;
    tickers.retain(|ticker| ticker.quote_volume_24h > 0.0 && ticker.last_price > 0.0);
    tickers.sort_by(|left, right| right.quote_volume_24h.total_cmp(&left.quote_volume_24h));
    tickers.truncate(bound(limit, 500));
    Ok(tickers.into_iter().map(|ticker| ticker.symbol).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn venue_symbols_are_translated_per_venue() {
        assert_eq!(Venue::Binance.symbol_for("btcusdt"), "BTCUSDT");
        assert_eq!(Venue::Okx.symbol_for("BTCUSDT"), "BTC-USDT-SWAP");
        assert_eq!(Venue::Okx.symbol_for("ETHUSDC"), "ETH-USDC-SWAP");
        assert_eq!(Venue::Kucoin.symbol_for("BTCUSDT"), "BTC-USDT");
        // A symbol with no recognised quote passes through rather than being
        // mangled into something that looks valid and is not.
        assert_eq!(Venue::Okx.symbol_for("WEIRD"), "WEIRD");
    }

    #[test]
    fn intervals_round_trip_and_have_a_spelling_per_venue() {
        for interval in [
            Interval::OneMinute,
            Interval::FiveMinutes,
            Interval::FifteenMinutes,
            Interval::OneHour,
            Interval::FourHours,
            Interval::OneDay,
        ] {
            assert_eq!(Interval::parse(interval.as_str()), Some(interval));
            for venue in Venue::ALL {
                assert!(!venue.interval_for(interval).is_empty());
            }
            assert!(interval.millis() > 0);
        }
        assert_eq!(Interval::parse("3d"), None);
    }

    #[test]
    fn binance_depth_limits_snap_to_the_allowed_set() {
        assert_eq!(nearest_binance_depth(1), 5);
        assert_eq!(nearest_binance_depth(30), 50);
        assert_eq!(nearest_binance_depth(500), 500);
        assert_eq!(nearest_binance_depth(900), 1_000);
    }

    #[test]
    fn binance_klines_parse_including_taker_volume() {
        let body = serde_json::json!([
            ["1700000000000", "100.0", "110.0", "95.0", "105.0", "12.5", "1700000059999", "1300.0", 42, "7.5", "780.0", "0"]
        ]);
        let candles = parse_binance_klines(&body).expect("parse");
        assert_eq!(candles.len(), 1);
        assert_eq!(candles[0].open_time, 1_700_000_000_000);
        assert_eq!(candles[0].close, 105.0);
        assert_eq!(candles[0].quote_volume, 1_300.0);
        assert_eq!(candles[0].taker_buy_volume, Some(7.5));
    }

    /// Bybit and OKX both return newest-first. Everything downstream — every
    /// indicator, every pattern, every CVD — assumes chronological order, and
    /// a reversed series produces plausible numbers that are all backwards.
    #[test]
    fn newest_first_venues_are_reversed_into_chronological_order() {
        let bybit = serde_json::json!({
            "result": { "list": [
                ["1700000120000", "3", "3", "3", "3", "1", "3"],
                ["1700000060000", "2", "2", "2", "2", "1", "2"],
                ["1700000000000", "1", "1", "1", "1", "1", "1"]
            ]}
        });
        let candles = parse_bybit_klines(&bybit).expect("parse");
        assert_eq!(candles.first().expect("first").open_time, 1_700_000_000_000);
        assert_eq!(candles.last().expect("last").open_time, 1_700_000_120_000);

        let okx = serde_json::json!({
            "data": [
                ["1700000120000", "3", "3", "3", "3", "1", "3", "3", "1"],
                ["1700000000000", "1", "1", "1", "1", "1", "1", "1", "1"]
            ]
        });
        let candles = parse_okx_klines(&okx).expect("parse");
        assert_eq!(candles.first().expect("first").open_time, 1_700_000_000_000);
    }

    #[test]
    fn kucoin_columns_are_in_their_own_order_and_bounded() {
        // KuCoin: [time_s, open, close, high, low, volume, turnover] — close
        // and high are swapped relative to every other venue here.
        let body = serde_json::json!({
            "data": [
                ["1700000120", "10", "12", "13", "9", "5", "60"],
                ["1700000060", "8", "10", "11", "7", "4", "40"],
                ["1700000000", "6", "8", "9", "5", "3", "24"]
            ]
        });
        let candles = parse_kucoin_klines(&body, 2).expect("parse");
        assert_eq!(candles.len(), 2, "limit was not applied");
        assert_eq!(candles.last().expect("last").open_time, 1_700_000_120_000);
        assert_eq!(candles.last().expect("last").close, 12.0);
        assert_eq!(candles.last().expect("last").high, 13.0);
    }

    #[test]
    fn numbers_parse_from_strings_and_reject_nonsense() {
        assert_eq!(number(&serde_json::json!("1.5")), Some(1.5));
        assert_eq!(number(&serde_json::json!(2)), Some(2.0));
        assert_eq!(number(&serde_json::json!("nope")), None);
        assert_eq!(number(&serde_json::json!(null)), None);
        assert_eq!(integer(&serde_json::json!("17")), Some(17));
    }

    #[test]
    fn a_trade_is_signed_by_its_aggressor() {
        let taker_buy = Trade { time_ms: 0, price: 100.0, quantity: 2.0, buyer_is_maker: false };
        let taker_sell = Trade { time_ms: 0, price: 100.0, quantity: 2.0, buyer_is_maker: true };
        assert_eq!(taker_buy.signed_notional(), 200.0);
        assert_eq!(taker_sell.signed_notional(), -200.0);
    }

    #[test]
    fn depth_reports_a_spread_only_when_both_sides_exist() {
        let snapshot = DepthSnapshot {
            time_ms: 0,
            bids: vec![BookLevel { price: 99.0, quantity: 1.0 }],
            asks: vec![BookLevel { price: 101.0, quantity: 1.0 }],
        };
        assert_eq!(snapshot.mid(), Some(100.0));
        assert!((snapshot.spread_bps().expect("spread") - 200.0).abs() < 1e-9);
        let empty = DepthSnapshot { time_ms: 0, bids: Vec::new(), asks: Vec::new() };
        assert_eq!(empty.spread_bps(), None);
    }

    #[test]
    fn only_the_three_derivatives_venues_claim_derivatives_endpoints() {
        assert!(Venue::Binance.serves_derivatives());
        assert!(Venue::Bybit.serves_derivatives());
        assert!(Venue::Okx.serves_derivatives());
        assert!(!Venue::Bitget.serves_derivatives());
        assert!(!Venue::Kucoin.serves_derivatives());
    }

    #[test]
    fn ratio_kinds_round_trip() {
        for kind in [RatioKind::GlobalAccounts, RatioKind::TopAccounts, RatioKind::TopPositions] {
            assert_eq!(RatioKind::parse(kind.as_str()), Some(kind));
        }
        assert_eq!(RatioKind::parse("nonsense"), None);
    }
}
