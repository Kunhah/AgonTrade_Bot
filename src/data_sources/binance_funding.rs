//! Binance USDT-margined Futures funding rate history.
//!
//! Public REST endpoint, no auth, free, documented at
//! <https://binance-docs.github.io/apidocs/futures/en/#get-funding-rate-history>.
//! Returns up to 1000 funding events at a time; bigger windows would need
//! pagination via `startTime`/`endTime`. v1 fetches one page (most recent
//! ~1000 events ≈ 333 days of 8h funding) which is enough for a year-ish
//! backtest window.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;

use crate::research::ic::TakerFlowPoint;

const FUNDING_URL: &str = "https://fapi.binance.com/fapi/v1/fundingRate";
const REQUEST_TIMEOUT_SECS: u64 = 15;
const MAX_LIMIT: u32 = 1000;

/// One settled funding event.
#[derive(Debug, Clone, Copy)]
pub struct FundingPoint {
    pub time_ms: i64,
    /// Per-period funding rate (NOT annualized). e.g. 0.0001 = 1 bp.
    pub rate: f64,
}

#[derive(Debug, Clone, Deserialize)]
struct RawBinanceFunding {
    #[serde(rename = "fundingTime")]
    funding_time: i64,
    #[serde(rename = "fundingRate")]
    funding_rate: String,
}

fn build_client() -> Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .user_agent("epochalquant-bot/featured-leaders")
        .build()
        .context("failed to build reqwest client")
}

/// Fetch the most recent `limit` funding events for `symbol` (e.g. "BTCUSDT").
/// Capped at 1000 per Binance's spec.
pub async fn fetch_funding_history(symbol: &str, limit: u32) -> Result<Vec<FundingPoint>> {
    let limit = limit.min(MAX_LIMIT).max(1);
    let client = build_client()?;
    let resp = client
        .get(FUNDING_URL)
        .query(&[("symbol", symbol), ("limit", &limit.to_string())])
        .send()
        .await
        .context("binance funding request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!(
            "binance funding returned non-2xx: {}",
            resp.status()
        ));
    }
    let raw: Vec<RawBinanceFunding> = resp
        .json()
        .await
        .context("binance funding response parse failed")?;
    let mut points: Vec<FundingPoint> = raw
        .into_iter()
        .filter_map(|row| {
            row.funding_rate.parse::<f64>().ok().map(|rate| FundingPoint {
                time_ms: row.funding_time,
                rate,
            })
        })
        .collect();
    points.sort_by_key(|p| p.time_ms);
    Ok(points)
}

const PRICE_URL: &str = "https://fapi.binance.com/fapi/v1/ticker/price";

#[derive(Debug, Clone, Deserialize)]
struct RawBinancePrice {
    price: String,
}

/// Current mark/last price for a USDT-perp `symbol` from Binance's public
/// futures ticker (no auth). Used by the funding-fade paper simulation to mark
/// per-symbol entry/exit returns; quote units per base.
pub async fn fetch_mark_price(symbol: &str) -> Result<f64> {
    let client = build_client()?;
    let resp = client
        .get(PRICE_URL)
        .query(&[("symbol", symbol)])
        .send()
        .await
        .context("binance price request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!("binance price returned non-2xx: {}", resp.status()));
    }
    let raw: RawBinancePrice = resp
        .json()
        .await
        .context("binance price response parse failed")?;
    raw.price
        .parse::<f64>()
        .map_err(|e| anyhow!("binance price parse failed: {e}"))
}

const KLINES_URL: &str = "https://fapi.binance.com/fapi/v1/klines";

/// Current live order-flow z-score (`ofi_z`) for a USDT-perp `symbol`, computed
/// from the same taker-buy-volume imbalance the research uses — so the live
/// divergence filter matches `ml_test --ofilter` exactly. Fetches recent
/// `interval` klines (the 12-column array carries `takerBuyBaseVolume`), drops
/// the in-progress candle (closeTime > `now_ms`), and runs the research aligner
/// (`align_taker_flow`, z_window 96 / cum_window 8). Returns the `ofi_z` of the
/// most recently CLOSED bar. Errors if the endpoint fails or there isn't enough
/// closed history to define the z-score (the caller then fails closed: no entry).
pub async fn fetch_recent_ofi_z(symbol: &str, interval: &str, now_ms: i64) -> Result<f64> {
    use crate::research::ic::align_taker_flow;

    let points = fetch_recent_taker_flow(symbol, interval, now_ms).await?;
    if points.len() < 3 {
        return Err(anyhow!("not enough closed klines for ofi_z ({})", points.len()));
    }
    let times: Vec<i64> = points.iter().map(|p| p.time_ms).collect();
    let tf = align_taker_flow(
        &times,
        &points,
        crate::data::spec::DEFAULT_Z_WINDOW,
        crate::data::spec::DEFAULT_CUM_WINDOW,
    );
    tf.ofi_z
        .iter()
        .rev()
        .find(|z| z.is_finite())
        .copied()
        .ok_or_else(|| anyhow!("ofi_z undefined (insufficient flow history)"))
}

/// Closed-bar taker-flow points from the live kline endpoint — the live-side
/// twin of the disk loader (`ic::load_taker_flow_csv`); both feed the same
/// `align_taker_flow`, which is what keeps research and live OFI identical.
/// Drops the in-progress candle (closeTime > `now_ms`) so only settled flow is
/// used. Returns ascending points.
pub async fn fetch_recent_taker_flow(
    symbol: &str,
    interval: &str,
    now_ms: i64,
) -> Result<Vec<TakerFlowPoint>> {
    let client = build_client()?;
    // 130 bars comfortably covers the 96-bar z-window plus the dropped in-progress one.
    let resp = client
        .get(KLINES_URL)
        .query(&[("symbol", symbol), ("interval", interval), ("limit", "130")])
        .send()
        .await
        .context("binance klines request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!("binance klines returned non-2xx: {}", resp.status()));
    }
    // Each kline is a heterogeneous JSON array: [0]=openTime(int), [5]=volume(str),
    // [6]=closeTime(int), [9]=takerBuyBase(str), ...
    let raw: Vec<Vec<serde_json::Value>> =
        resp.json().await.context("binance klines parse failed")?;

    let mut points: Vec<TakerFlowPoint> = Vec::with_capacity(raw.len());
    for k in &raw {
        if k.len() < 10 {
            continue;
        }
        let open_time = k[0].as_i64();
        let close_time = k[6].as_i64();
        let volume = k[5].as_str().and_then(|s| s.parse::<f64>().ok());
        let taker_buy = k[9].as_str().and_then(|s| s.parse::<f64>().ok());
        let (Some(open_time), Some(close_time), Some(volume), Some(taker_buy)) =
            (open_time, close_time, volume, taker_buy)
        else {
            continue;
        };
        // Drop the in-progress candle so we only use closed-bar flow (causal).
        if close_time > now_ms {
            continue;
        }
        if !volume.is_finite() || !taker_buy.is_finite() {
            continue;
        }
        points.push(TakerFlowPoint { time_ms: open_time, taker_buy_base: taker_buy, total_base: volume });
    }
    points.sort_by_key(|p| p.time_ms);
    Ok(points)
}

/// Fetch every funding settlement for `symbol` in `[start_ms, end_ms]`,
/// paginating forward over Binance's 1000-event page cap. Binance funding
/// history reaches back to contract inception, so this covers multi-year
/// backtest windows (one page ≈ 333 days of 8h funding). Pages are stitched by
/// advancing `startTime` past the last event seen; the loop ends when a page is
/// short, empty, or stops advancing. Returns ascending, de-duplicated points
/// clipped to the requested range. This is the source the funding backfill
/// tooling writes to CSV so the per-fold IC screen sees funding in every fold.
pub async fn fetch_funding_range(
    symbol: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<FundingPoint>> {
    if end_ms < start_ms {
        return Ok(Vec::new());
    }
    let client = build_client()?;
    let mut out: Vec<FundingPoint> = Vec::new();
    let mut cursor = start_ms;
    // Page cap so a misbehaving endpoint can't loop forever. 60 pages ≈ 54 years
    // of 8h funding — far beyond any real window.
    for _ in 0..60 {
        let resp = client
            .get(FUNDING_URL)
            .query(&[
                ("symbol", symbol),
                ("startTime", &cursor.to_string()),
                ("endTime", &end_ms.to_string()),
                ("limit", &MAX_LIMIT.to_string()),
            ])
            .send()
            .await
            .context("binance funding range request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "binance funding range returned non-2xx: {}",
                resp.status()
            ));
        }
        let raw: Vec<RawBinanceFunding> = resp
            .json()
            .await
            .context("binance funding range response parse failed")?;
        if raw.is_empty() {
            break;
        }
        let page_len = raw.len();
        let last_time = raw.iter().map(|r| r.funding_time).max().unwrap_or(cursor);
        for row in raw {
            if let Ok(rate) = row.funding_rate.parse::<f64>() {
                out.push(FundingPoint { time_ms: row.funding_time, rate });
            }
        }
        // Short page (reached the end) or no forward progress → stop.
        if page_len < MAX_LIMIT as usize || last_time <= cursor {
            break;
        }
        cursor = last_time + 1;
    }
    out.sort_by_key(|p| p.time_ms);
    out.dedup_by_key(|p| p.time_ms);
    out.retain(|p| p.time_ms >= start_ms && p.time_ms <= end_ms);
    Ok(out)
}

/// Load full funding history from the on-disk CSV at
/// `{data_dir}/{symbol}/funding/{symbol}-funding.csv`. The file is the
/// `fundingTime_ms,fundingRate` two-column form written by the backfill tooling
/// and spans the whole candle history (vs. the live endpoint's ~1000-event tail),
/// which is what the per-fold IC screen needs to see funding in every fold.
///
/// A leading non-numeric header row is tolerated and skipped. Returns the points
/// sorted ascending by time. Errors only on a genuinely unreadable file; an empty
/// or header-only file yields an empty vec so callers can fall back to the live
/// endpoint.
pub fn load_funding_csv(data_dir: &str, symbol: &str) -> Result<Vec<FundingPoint>> {
    use std::path::Path;
    let path = Path::new(data_dir)
        .join(symbol)
        .join("funding")
        .join(format!("{symbol}-funding.csv"));
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("reading funding csv {}", path.display()))?;
    let mut points: Vec<FundingPoint> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut cols = line.split(',');
        let (Some(t), Some(r)) = (cols.next(), cols.next()) else {
            continue;
        };
        // Header row (or any non-numeric line) is skipped silently.
        let (Ok(time_ms), Ok(rate)) = (t.trim().parse::<i64>(), r.trim().parse::<f64>()) else {
            continue;
        };
        points.push(FundingPoint { time_ms, rate });
    }
    points.sort_by_key(|p| p.time_ms);
    Ok(points)
}

/// Total funding earned by being short the perp over `points` settlements,
/// expressed as a fraction of notional. Positive means shorts profited
/// (longs paid them). Each event contributes `rate * hedge_ratio`.
pub fn total_short_side_yield(points: &[FundingPoint], hedge_ratio: f64) -> f64 {
    points.iter().map(|p| p.rate * hedge_ratio).sum()
}

/// Win rate over the funding events: % where the short side earned (rate > 0).
pub fn short_side_win_rate(points: &[FundingPoint]) -> f64 {
    if points.is_empty() {
        return 0.0;
    }
    let wins = points.iter().filter(|p| p.rate > 0.0).count();
    wins as f64 / points.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn total_short_side_yield_sums_rates_at_full_hedge() {
        let pts = vec![
            FundingPoint { time_ms: 1, rate: 0.0001 },
            FundingPoint { time_ms: 2, rate: -0.0002 },
            FundingPoint { time_ms: 3, rate: 0.0003 },
        ];
        let total = total_short_side_yield(&pts, 1.0);
        assert!((total - 0.0002).abs() < 1e-9);
    }

    #[test]
    fn total_short_side_yield_scales_with_hedge_ratio() {
        let pts = vec![FundingPoint { time_ms: 1, rate: 0.001 }];
        assert!((total_short_side_yield(&pts, 0.5) - 0.0005).abs() < 1e-9);
        assert!((total_short_side_yield(&pts, 2.0) - 0.002).abs() < 1e-9);
    }

    #[test]
    fn short_side_win_rate_counts_positive_funding_only() {
        let pts = vec![
            FundingPoint { time_ms: 1, rate: 0.0001 },
            FundingPoint { time_ms: 2, rate: -0.0001 },
            FundingPoint { time_ms: 3, rate: 0.0001 },
            FundingPoint { time_ms: 4, rate: 0.0 },
        ];
        let wr = short_side_win_rate(&pts);
        // 2 strict-positive out of 4 → 0.5
        assert!((wr - 0.5).abs() < 1e-9);
    }

    #[test]
    fn short_side_win_rate_handles_empty() {
        assert_eq!(short_side_win_rate(&[]), 0.0);
    }
}
