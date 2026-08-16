//! Bybit USDT-perpetual funding rate history.
//!
//! Public REST endpoint, no auth, documented at
//! <https://bybit-exchange.github.io/docs/v5/market/history-fund-rate>.
//! Returns funding events for a symbol; we normalize to the same
//! `FundingPoint` shape the binance_funding module uses so the
//! cross-venue strategy can mix them without per-venue branching.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;

use super::binance_funding::FundingPoint;

const FUNDING_URL: &str = "https://api.bybit.com/v5/market/funding/history";
const REQUEST_TIMEOUT_SECS: u64 = 15;
const MAX_LIMIT: u32 = 200;

#[derive(Debug, Clone, Deserialize)]
struct BybitEnvelope {
    #[serde(rename = "retCode")]
    ret_code: i32,
    #[serde(rename = "retMsg", default)]
    ret_msg: String,
    result: BybitResult,
}

#[derive(Debug, Clone, Deserialize)]
struct BybitResult {
    list: Vec<RawBybitFunding>,
}

#[derive(Debug, Clone, Deserialize)]
struct RawBybitFunding {
    #[serde(rename = "fundingRate")]
    funding_rate: String,
    #[serde(rename = "fundingRateTimestamp")]
    funding_rate_timestamp: String,
}

fn build_client() -> Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .user_agent("epochalquant-bot/featured-leaders")
        .build()
        .context("failed to build reqwest client")
}

/// Fetch up to `limit` recent funding events for `symbol` (e.g. "BTCUSDT").
/// Bybit caps each page at 200; v1 fetches one page (~66 days of 8h
/// funding) which is enough for cross-exchange spread comparison.
pub async fn fetch_funding_history(symbol: &str, limit: u32) -> Result<Vec<FundingPoint>> {
    let limit = limit.min(MAX_LIMIT).max(1);
    let client = build_client()?;
    let resp = client
        .get(FUNDING_URL)
        .query(&[
            ("category", "linear"),
            ("symbol", symbol),
            ("limit", &limit.to_string()),
        ])
        .send()
        .await
        .context("bybit funding request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!(
            "bybit funding returned non-2xx: {}",
            resp.status()
        ));
    }
    let body: BybitEnvelope = resp
        .json()
        .await
        .context("bybit funding response parse failed")?;
    if body.ret_code != 0 {
        return Err(anyhow!(
            "bybit returned retCode={} ({})",
            body.ret_code,
            body.ret_msg
        ));
    }
    let mut points: Vec<FundingPoint> = body
        .result
        .list
        .into_iter()
        .filter_map(|row| {
            let rate = row.funding_rate.parse::<f64>().ok()?;
            let time_ms = row.funding_rate_timestamp.parse::<i64>().ok()?;
            Some(FundingPoint { time_ms, rate })
        })
        .collect();
    points.sort_by_key(|p| p.time_ms);
    Ok(points)
}

#[cfg(test)]
mod tests {
    // Live-fetch tests live in the worker module and are gated on
    // LIVE_HTTP_TESTS=1. The pure-data tests for FundingPoint helpers
    // live in binance_funding (since both venues emit the same shape).
}
