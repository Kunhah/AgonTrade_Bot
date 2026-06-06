//! Deribit broker — implements the venue-agnostic [`OptionsMarketData`] trait.
//!
//! REST-only and read-only for now (public endpoints, no auth). The struct is
//! the natural home for future additions:
//!   * authenticated REST (`/private/...`) for order routing
//!   * WebSocket subscriptions for low-latency tickers + DVOL stream
//!
//! Docs: <https://docs.deribit.com/>

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use reqwest::Client;
use serde::Deserialize;

use super::options::{
    OptionInstrument, OptionKind, OptionQuote, OptionTicker, OptionsMarketData,
};

const BASE_URL: &str = "https://www.deribit.com/api/v2";
const REQUEST_TIMEOUT_SECS: u64 = 15;

/// Outcome of an order placed against Deribit. `paper` is `true` when no live
/// credentials were configured and the fill was simulated at the live mark.
#[derive(Debug, Clone)]
pub struct OptionOrderResult {
    pub order_id: String,
    pub instrument_name: String,
    pub direction: String,
    pub filled_amount: f64,
    pub average_price: f64,
    pub order_state: String,
    pub paper: bool,
}

/// Read-only Deribit broker. Cheap to construct; holds one keep-alive HTTP
/// client. Safe to share via `Arc` across tasks.
pub struct DeribitBroker {
    http: Client,
    base_url: String,
    client_id: Option<String>,
    client_secret: Option<String>,
}

impl Default for DeribitBroker {
    fn default() -> Self {
        Self::new()
    }
}

impl DeribitBroker {
    pub fn new() -> Self {
        Self::with_base_url(BASE_URL.to_string())
    }

    /// Construct from environment. `DERIBIT_BASE_URL` overrides the venue
    /// (set it to `https://test.deribit.com/api/v2` for the testnet).
    /// `DERIBIT_CLIENT_ID` + `DERIBIT_CLIENT_SECRET`, when both present, enable
    /// live order routing; otherwise order placement falls back to paper fills.
    pub fn from_env() -> Self {
        let base_url = std::env::var("DERIBIT_BASE_URL").unwrap_or_else(|_| BASE_URL.to_string());
        let mut broker = Self::with_base_url(base_url);
        let id = std::env::var("DERIBIT_CLIENT_ID").ok().filter(|s| !s.is_empty());
        let secret = std::env::var("DERIBIT_CLIENT_SECRET")
            .ok()
            .filter(|s| !s.is_empty());
        if let (Some(id), Some(secret)) = (id, secret) {
            broker.client_id = Some(id);
            broker.client_secret = Some(secret);
        }
        broker
    }

    /// Construct with explicit credentials and base URL — used when routing a
    /// specific user's vault-stored keys to the selected venue (live/testnet).
    pub fn with_credentials(client_id: String, client_secret: String, base_url: String) -> Self {
        let mut broker = Self::with_base_url(base_url);
        if !client_id.is_empty() && !client_secret.is_empty() {
            broker.client_id = Some(client_id);
            broker.client_secret = Some(client_secret);
        }
        broker
    }

    /// `true` when live API credentials are configured (orders route to the
    /// real venue rather than being simulated).
    pub fn has_live_credentials(&self) -> bool {
        self.client_id.is_some() && self.client_secret.is_some()
    }

    /// Construct with a custom base URL — useful for pointing at a mock
    /// server in tests, or at Deribit's test environment
    /// (`https://test.deribit.com/api/v2`).
    pub fn with_base_url(base_url: String) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
            .user_agent("epochalquant-bot/deribit")
            .build()
            .expect("failed to build reqwest client");
        Self {
            http,
            base_url,
            client_id: None,
            client_secret: None,
        }
    }

    /// Map a generic `underlying` symbol to its perpetual instrument name on
    /// Deribit (used as the price proxy for realized-vol history).
    fn perp_instrument_name(underlying: &str) -> Option<&'static str> {
        match underlying.to_ascii_uppercase().as_str() {
            "BTC" => Some("BTC-PERPETUAL"),
            "ETH" => Some("ETH-PERPETUAL"),
            _ => None,
        }
    }

    fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    /// Daily DVOL closes (in percent) for `underlying` over the last `days`
    /// calendar days, oldest first. Empty if the venue has no DVOL index.
    pub async fn fetch_dvol_history(&self, underlying: &str, days: i64) -> Result<Vec<f64>> {
        if Self::dvol_index_name(underlying).is_none() {
            return Ok(Vec::new());
        }
        let end = Self::now_ms();
        let start = end - days.max(1) * 86_400_000;
        let url = format!("{}/public/get_volatility_index_data", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("currency", underlying.to_ascii_uppercase().as_str()),
                ("start_timestamp", &start.to_string()),
                ("end_timestamp", &end.to_string()),
                ("resolution", "1D"),
            ])
            .send()
            .await
            .context("deribit volatility_index_data request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "deribit volatility_index_data returned non-2xx: {}",
                resp.status()
            ));
        }
        let parsed: JsonRpcResponse<RawVolIndex> = resp
            .json()
            .await
            .context("deribit volatility_index_data parse failed")?;
        // Each row is [timestamp, open, high, low, close]; take the close.
        Ok(parsed
            .result
            .data
            .into_iter()
            .filter_map(|row| row.get(4).copied())
            .collect())
    }

    /// Daily index/perp closes for `underlying` over the last `days` days,
    /// oldest first. Used to compute realized volatility.
    pub async fn fetch_index_history(&self, underlying: &str, days: i64) -> Result<Vec<f64>> {
        let instrument = Self::perp_instrument_name(underlying).ok_or_else(|| {
            anyhow!("deribit: no perpetual mapping for underlying '{}'", underlying)
        })?;
        let end = Self::now_ms();
        let start = end - days.max(1) * 86_400_000;
        let url = format!("{}/public/get_tradingview_chart_data", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("instrument_name", instrument),
                ("start_timestamp", &start.to_string()),
                ("end_timestamp", &end.to_string()),
                ("resolution", "1D"),
            ])
            .send()
            .await
            .context("deribit chart_data request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "deribit chart_data returned non-2xx: {}",
                resp.status()
            ));
        }
        let parsed: JsonRpcResponse<RawChartData> = resp
            .json()
            .await
            .context("deribit chart_data parse failed")?;
        Ok(parsed.result.close)
    }

    /// Daily OHLC (open, high, low, close) for `underlying` over the last `days`
    /// days, oldest first — for range-based realized-vol estimators (Parkinson,
    /// Garman-Klass) that need the intrabar range.
    pub async fn fetch_ohlc_history(
        &self,
        underlying: &str,
        days: i64,
    ) -> Result<(Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>)> {
        let instrument = Self::perp_instrument_name(underlying).ok_or_else(|| {
            anyhow!("deribit: no perpetual mapping for underlying '{}'", underlying)
        })?;
        let end = Self::now_ms();
        let start = end - days.max(1) * 86_400_000;
        let url = format!("{}/public/get_tradingview_chart_data", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("instrument_name", instrument),
                ("start_timestamp", &start.to_string()),
                ("end_timestamp", &end.to_string()),
                ("resolution", "1D"),
            ])
            .send()
            .await
            .context("deribit chart_data request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!("deribit chart_data returned non-2xx: {}", resp.status()));
        }
        let parsed: JsonRpcResponse<RawChartData> = resp
            .json()
            .await
            .context("deribit chart_data parse failed")?;
        let r = parsed.result;
        Ok((r.open, r.high, r.low, r.close))
    }

    /// DVOL daily closes over an explicit `[start_ms, end_ms]` window as
    /// `(timestamp_ms, close_percent)` pairs. Deribit caps a single response at
    /// ~1000 points, so paginate by walking `end_ms` backwards. Empty if no DVOL.
    pub async fn fetch_dvol_range(
        &self,
        underlying: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<(i64, f64)>> {
        if Self::dvol_index_name(underlying).is_none() {
            return Ok(Vec::new());
        }
        let url = format!("{}/public/get_volatility_index_data", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("currency", underlying.to_ascii_uppercase().as_str()),
                ("start_timestamp", &start_ms.to_string()),
                ("end_timestamp", &end_ms.to_string()),
                ("resolution", "1D"),
            ])
            .send()
            .await
            .context("deribit volatility_index_data(range) failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!("deribit volatility_index_data(range) non-2xx: {}", resp.status()));
        }
        let parsed: JsonRpcResponse<RawVolIndex> = resp
            .json()
            .await
            .context("deribit volatility_index_data(range) parse failed")?;
        Ok(parsed
            .result
            .data
            .into_iter()
            .filter_map(|row| Some((*row.first()? as i64, *row.get(4)?)))
            .collect())
    }

    /// Daily OHLC over an explicit `[start_ms, end_ms]` window as
    /// `(timestamp_ms, open, high, low, close)` tuples (capped ~1000/req).
    pub async fn fetch_ohlc_range(
        &self,
        underlying: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<(i64, f64, f64, f64, f64)>> {
        let instrument = Self::perp_instrument_name(underlying)
            .ok_or_else(|| anyhow!("deribit: no perp mapping for '{}'", underlying))?;
        let url = format!("{}/public/get_tradingview_chart_data", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("instrument_name", instrument),
                ("start_timestamp", &start_ms.to_string()),
                ("end_timestamp", &end_ms.to_string()),
                ("resolution", "1D"),
            ])
            .send()
            .await
            .context("deribit chart_data(range) failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!("deribit chart_data(range) non-2xx: {}", resp.status()));
        }
        let parsed: JsonRpcResponse<RawChartData> = resp
            .json()
            .await
            .context("deribit chart_data(range) parse failed")?;
        let r = parsed.result;
        let n = r.ticks.len().min(r.open.len()).min(r.high.len()).min(r.low.len()).min(r.close.len());
        Ok((0..n)
            .map(|i| (r.ticks[i] as i64, r.open[i], r.high[i], r.low[i], r.close[i]))
            .collect())
    }

    /// Best bid / best ask for an instrument (from `/public/ticker`), for
    /// pricing limit orders at the mid. Either side may be `None` if the book is
    /// one-sided.
    pub async fn fetch_best_bid_ask(
        &self,
        instrument_name: &str,
    ) -> Result<(Option<f64>, Option<f64>)> {
        let url = format!("{}/public/ticker", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("instrument_name", instrument_name)])
            .send()
            .await
            .context("deribit ticker(bbo) request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!("deribit ticker(bbo) non-2xx: {}", resp.status()));
        }
        let parsed: JsonRpcResponse<RawBbo> = resp
            .json()
            .await
            .context("deribit ticker(bbo) parse failed")?;
        Ok((parsed.result.best_bid_price, parsed.result.best_ask_price))
    }

    /// Authenticate via client-credentials and return a bearer access token.
    async fn fetch_access_token(&self) -> Result<String> {
        let (id, secret) = match (&self.client_id, &self.client_secret) {
            (Some(id), Some(secret)) => (id, secret),
            _ => return Err(anyhow!("deribit: no live credentials configured")),
        };
        let url = format!("{}/public/auth", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("grant_type", "client_credentials"),
                ("client_id", id.as_str()),
                ("client_secret", secret.as_str()),
            ])
            .send()
            .await
            .context("deribit auth request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!("deribit auth returned non-2xx: {}", resp.status()));
        }
        let parsed: JsonRpcResponse<RawAuth> = resp
            .json()
            .await
            .context("deribit auth parse failed")?;
        Ok(parsed.result.access_token)
    }

    /// Place an order against Deribit. Requires live credentials; routes a
    /// `/private/buy` or `/private/sell`. `direction` is `"buy"` or `"sell"`,
    /// `order_type` is `"market"` or `"limit"`, `amount` is contracts.
    pub async fn place_live_order(
        &self,
        instrument_name: &str,
        direction: &str,
        amount: f64,
        order_type: &str,
        price: Option<f64>,
    ) -> Result<OptionOrderResult> {
        let token = self.fetch_access_token().await?;
        let endpoint = match direction {
            "buy" => "private/buy",
            "sell" => "private/sell",
            other => return Err(anyhow!("deribit: invalid direction '{}'", other)),
        };
        let url = format!("{}/{}", self.base_url, endpoint);
        let amount_s = amount.to_string();
        let mut query: Vec<(&str, String)> = vec![
            ("instrument_name", instrument_name.to_string()),
            ("amount", amount_s),
            ("type", order_type.to_string()),
        ];
        if order_type == "limit" {
            if let Some(p) = price {
                query.push(("price", p.to_string()));
            }
        }
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&token)
            .query(&query)
            .send()
            .await
            .context("deribit place order request failed")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("deribit order returned {}: {}", status, body));
        }
        let parsed: JsonRpcResponse<RawOrderResult> = resp
            .json()
            .await
            .context("deribit order parse failed")?;
        let o = parsed.result.order;
        Ok(OptionOrderResult {
            order_id: o.order_id,
            instrument_name: o.instrument_name,
            direction: o.direction,
            filled_amount: o.filled_amount.unwrap_or(0.0),
            average_price: o.average_price.unwrap_or(0.0),
            order_state: o.order_state,
            paper: false,
        })
    }

    /// Map a generic `underlying` symbol ("BTC", "ETH") to the Deribit
    /// spot-index name (`btc_usd`, `eth_usd`). Returns `None` for unknown.
    fn spot_index_name(underlying: &str) -> Option<&'static str> {
        match underlying.to_ascii_uppercase().as_str() {
            "BTC" => Some("btc_usd"),
            "ETH" => Some("eth_usd"),
            _ => None,
        }
    }

    /// Map a generic `underlying` symbol to the Deribit DVOL index name.
    fn dvol_index_name(underlying: &str) -> Option<&'static str> {
        match underlying.to_ascii_uppercase().as_str() {
            "BTC" => Some("btcdvol_usdc"),
            "ETH" => Some("ethdvol_usdc"),
            _ => None,
        }
    }

    /// Raw helper for any Deribit index. Public so callers can probe niche
    /// indices the trait does not surface.
    pub async fn fetch_index_price_raw(&self, index_name: &str) -> Result<f64> {
        let url = format!("{}/public/get_index_price", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("index_name", index_name)])
            .send()
            .await
            .context("deribit get_index_price request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "deribit get_index_price returned non-2xx for {}: {}",
                index_name,
                resp.status()
            ));
        }
        let parsed: JsonRpcResponse<RawIndexPrice> = resp
            .json()
            .await
            .context("deribit get_index_price parse failed")?;
        Ok(parsed.result.index_price)
    }
}

// ---------- raw response shapes (private) ----------

#[derive(Deserialize)]
struct JsonRpcResponse<T> {
    result: T,
}

#[derive(Deserialize)]
struct RawInstrument {
    instrument_name: String,
    base_currency: String,
    strike: f64,
    expiration_timestamp: i64,
    option_type: OptionKind,
}

#[derive(Deserialize)]
struct RawBookSummary {
    instrument_name: String,
    bid_price: Option<f64>,
    ask_price: Option<f64>,
    mark_price: Option<f64>,
    mark_iv: Option<f64>,
    underlying_price: Option<f64>,
}

#[derive(Deserialize)]
struct RawIndexPrice {
    index_price: f64,
}

#[derive(Deserialize)]
struct RawVolIndex {
    /// Rows of [timestamp, open, high, low, close].
    data: Vec<Vec<f64>>,
}

#[derive(Deserialize)]
struct RawBbo {
    #[serde(default)]
    best_bid_price: Option<f64>,
    #[serde(default)]
    best_ask_price: Option<f64>,
}

#[derive(Deserialize)]
struct RawChartData {
    #[serde(default)]
    ticks: Vec<f64>,
    #[serde(default)]
    open: Vec<f64>,
    #[serde(default)]
    high: Vec<f64>,
    #[serde(default)]
    low: Vec<f64>,
    #[serde(default)]
    close: Vec<f64>,
}

#[derive(Deserialize)]
struct RawAuth {
    access_token: String,
}

#[derive(Deserialize)]
struct RawOrderResult {
    order: RawOrder,
}

#[derive(Deserialize)]
struct RawOrder {
    order_id: String,
    instrument_name: String,
    direction: String,
    order_state: String,
    #[serde(default)]
    average_price: Option<f64>,
    #[serde(default)]
    filled_amount: Option<f64>,
}

#[derive(Deserialize)]
struct RawTickerGreeks {
    delta: f64,
    gamma: f64,
    vega: f64,
    theta: f64,
}

#[derive(Deserialize)]
struct RawTicker {
    instrument_name: String,
    mark_price: f64,
    mark_iv: f64,
    underlying_price: f64,
    greeks: RawTickerGreeks,
}

#[async_trait]
impl OptionsMarketData for DeribitBroker {
    async fn fetch_instruments(&self, underlying: &str) -> Result<Vec<OptionInstrument>> {
        let url = format!("{}/public/get_instruments", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("currency", underlying),
                ("kind", "option"),
                ("expired", "false"),
            ])
            .send()
            .await
            .context("deribit get_instruments request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "deribit get_instruments returned non-2xx: {}",
                resp.status()
            ));
        }
        let parsed: JsonRpcResponse<Vec<RawInstrument>> = resp
            .json()
            .await
            .context("deribit get_instruments parse failed")?;
        Ok(parsed
            .result
            .into_iter()
            .map(|r| OptionInstrument {
                instrument_name: r.instrument_name,
                underlying: r.base_currency,
                strike: r.strike,
                expiration_ms: r.expiration_timestamp,
                kind: r.option_type,
            })
            .collect())
    }

    async fn fetch_book_summary(&self, underlying: &str) -> Result<Vec<OptionQuote>> {
        let url = format!("{}/public/get_book_summary_by_currency", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("currency", underlying), ("kind", "option")])
            .send()
            .await
            .context("deribit book_summary request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "deribit book_summary returned non-2xx: {}",
                resp.status()
            ));
        }
        let parsed: JsonRpcResponse<Vec<RawBookSummary>> = resp
            .json()
            .await
            .context("deribit book_summary parse failed")?;
        Ok(parsed
            .result
            .into_iter()
            .map(|r| OptionQuote {
                instrument_name: r.instrument_name,
                bid_price: r.bid_price,
                ask_price: r.ask_price,
                mark_price: r.mark_price,
                mark_iv: r.mark_iv,
                underlying_price: r.underlying_price,
            })
            .collect())
    }

    async fn fetch_spot_price(&self, underlying: &str) -> Result<f64> {
        let index = Self::spot_index_name(underlying).ok_or_else(|| {
            anyhow!("deribit: no spot index mapping for underlying '{}'", underlying)
        })?;
        self.fetch_index_price_raw(index).await
    }

    async fn fetch_dvol(&self, underlying: &str) -> Result<Option<f64>> {
        let Some(index) = Self::dvol_index_name(underlying) else {
            return Ok(None);
        };
        Ok(Some(self.fetch_index_price_raw(index).await?))
    }

    async fn fetch_ticker(&self, instrument_name: &str) -> Result<OptionTicker> {
        let url = format!("{}/public/ticker", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("instrument_name", instrument_name)])
            .send()
            .await
            .context("deribit ticker request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "deribit ticker returned non-2xx for {}: {}",
                instrument_name,
                resp.status()
            ));
        }
        let parsed: JsonRpcResponse<RawTicker> = resp
            .json()
            .await
            .context("deribit ticker parse failed")?;
        let t = parsed.result;
        Ok(OptionTicker {
            instrument_name: t.instrument_name,
            mark_price: t.mark_price,
            mark_iv: t.mark_iv,
            underlying_price: t.underlying_price,
            delta: t.greeks.delta,
            gamma: t.greeks.gamma,
            vega: t.greeks.vega,
            theta: t.greeks.theta,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spot_index_mapping_covers_btc_eth() {
        assert_eq!(DeribitBroker::spot_index_name("BTC"), Some("btc_usd"));
        assert_eq!(DeribitBroker::spot_index_name("btc"), Some("btc_usd"));
        assert_eq!(DeribitBroker::spot_index_name("ETH"), Some("eth_usd"));
        assert_eq!(DeribitBroker::spot_index_name("DOGE"), None);
    }

    #[test]
    fn dvol_index_mapping_covers_btc_eth() {
        assert_eq!(DeribitBroker::dvol_index_name("BTC"), Some("btcdvol_usdc"));
        assert_eq!(DeribitBroker::dvol_index_name("ETH"), Some("ethdvol_usdc"));
        assert_eq!(DeribitBroker::dvol_index_name("SOL"), None);
    }

    #[tokio::test]
    async fn fetch_dvol_returns_none_for_unsupported_underlying() {
        let broker = DeribitBroker::new();
        // No network call should be made when the symbol is unmapped.
        let result = broker.fetch_dvol("DOGE").await.unwrap();
        assert!(result.is_none());
    }
}
