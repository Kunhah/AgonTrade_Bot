//! Bybit USDT-perpetual open-interest history.
//!
//! Public REST, no auth:
//! <https://bybit-exchange.github.io/docs/v5/market/open-interest>. Unlike
//! Binance's `openInterestHist` (retains only the last 30 days — useless for a
//! 2022–2026 walk-forward), Bybit serves OI back to the symbol's launch, so it's
//! the only free source that reaches our candle window. We pull DAILY (`1d`)
//! granularity: the fade-funding hold is ≥1d, so daily OI is enough, and daily
//! paginates back years in a handful of 200-row pages.
//!
//! We deliberately mix this Bybit OI with the Binance price/funding used
//! elsewhere. For major-coin OI *changes* and OI/price *divergence* (the only
//! things screened downstream — never the absolute level), the cross-venue
//! difference is immaterial for a research IC screen.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;

const OI_URL: &str = "https://api.bybit.com/v5/market/open-interest";
const REQUEST_TIMEOUT_SECS: u64 = 20;
const MAX_LIMIT: u32 = 200;

/// One open-interest observation. `oi` is in base units (e.g. BTC for BTCUSDT);
/// only relative changes / z-scores are used downstream, so the unit is irrelevant.
#[derive(Debug, Clone, Copy)]
pub struct OpenInterestPoint {
    pub time_ms: i64,
    pub oi: f64,
}

#[derive(Debug, Deserialize)]
struct Envelope {
    #[serde(rename = "retCode")]
    ret_code: i32,
    #[serde(rename = "retMsg", default)]
    ret_msg: String,
    result: ResultBody,
}

#[derive(Debug, Deserialize)]
struct ResultBody {
    #[serde(default)]
    list: Vec<RawOi>,
}

#[derive(Debug, Deserialize)]
struct RawOi {
    #[serde(rename = "openInterest")]
    open_interest: String,
    timestamp: String,
}

fn build_client() -> Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .user_agent("epochalquant-bot/featured-leaders")
        .build()
        .context("failed to build reqwest client")
}

/// Fetch open interest for `symbol` in `[start_ms, end_ms]` at Bybit
/// `interval` (e.g. "1d", "4h", "1h"), paginating BACKWARD over the 200-row page
/// cap: each page returns the newest rows up to `end`, and we then move `end`
/// just before the oldest row seen and repeat until a page is empty, stops
/// advancing, or reaches `start`. Returns ascending, de-duplicated points clipped
/// to the requested range. The 120-page cap (≈24k daily points) is a runaway
/// backstop far beyond any real window.
pub async fn fetch_oi_range(
    symbol: &str,
    interval: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<OpenInterestPoint>> {
    if end_ms < start_ms {
        return Ok(Vec::new());
    }
    let client = build_client()?;
    let mut out: Vec<OpenInterestPoint> = Vec::new();
    let mut cur_end = end_ms;
    for _ in 0..120 {
        let resp = client
            .get(OI_URL)
            .query(&[
                ("category", "linear"),
                ("symbol", symbol),
                ("intervalTime", interval),
                ("start", &start_ms.to_string()),
                ("end", &cur_end.to_string()),
                ("limit", &MAX_LIMIT.to_string()),
            ])
            .send()
            .await
            .context("bybit oi request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!("bybit oi returned non-2xx: {}", resp.status()));
        }
        let body: Envelope = resp.json().await.context("bybit oi response parse failed")?;
        if body.ret_code != 0 {
            return Err(anyhow!("bybit oi retCode={} ({})", body.ret_code, body.ret_msg));
        }
        if body.result.list.is_empty() {
            break;
        }
        let before = out.len();
        let mut min_ts = i64::MAX;
        for row in &body.result.list {
            if let (Ok(oi), Ok(ts)) =
                (row.open_interest.parse::<f64>(), row.timestamp.parse::<i64>())
            {
                if ts >= start_ms && ts <= cur_end {
                    out.push(OpenInterestPoint { time_ms: ts, oi });
                }
                min_ts = min_ts.min(ts);
            }
        }
        // No new rows, no oldest seen, or we've reached the start → done.
        if out.len() == before || min_ts == i64::MAX || min_ts <= start_ms {
            break;
        }
        cur_end = min_ts - 1;
    }
    out.sort_by_key(|p| p.time_ms);
    out.dedup_by_key(|p| p.time_ms);
    out.retain(|p| p.time_ms >= start_ms && p.time_ms <= end_ms);
    Ok(out)
}

/// Load full OI history from `{data_dir}/{symbol}/open_interest/{symbol}-oi.csv`
/// (two columns `timeMs,openInterest`; a header row or any non-numeric line is
/// skipped). Returns ascending points. Mirrors `binance_funding::load_funding_csv`.
pub fn load_oi_csv(data_dir: &str, symbol: &str) -> Result<Vec<OpenInterestPoint>> {
    use std::path::Path;
    let path = Path::new(data_dir)
        .join(symbol)
        .join("open_interest")
        .join(format!("{symbol}-oi.csv"));
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("reading oi csv {}", path.display()))?;
    let mut points: Vec<OpenInterestPoint> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut cols = line.split(',');
        let (Some(t), Some(v)) = (cols.next(), cols.next()) else {
            continue;
        };
        let (Ok(time_ms), Ok(oi)) = (t.trim().parse::<i64>(), v.trim().parse::<f64>()) else {
            continue;
        };
        points.push(OpenInterestPoint { time_ms, oi });
    }
    points.sort_by_key(|p| p.time_ms);
    Ok(points)
}
