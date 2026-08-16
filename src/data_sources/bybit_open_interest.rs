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

/// Load full OI history from `{data_dir}/{symbol}/open_interest/`, merging the
/// Bybit daily backfill (`{symbol}-oi.csv`) with the forward-capture file the
/// live collector appends to (`{symbol}-oi-live.csv`, hourly Binance polls).
/// Two columns `timeMs,openInterest`; header/non-numeric lines are skipped.
/// On a timestamp collision the backfill row wins (it is the curated series).
/// Returns ascending, de-duplicated points. The backfill file is required;
/// the live file is optional (absent until the collector has been deployed).
pub fn load_oi_csv(data_dir: &str, symbol: &str) -> Result<Vec<OpenInterestPoint>> {
    use std::path::Path;
    let dir = Path::new(data_dir).join(symbol).join("open_interest");

    let backfill = dir.join(format!("{symbol}-oi.csv"));
    let text = std::fs::read_to_string(&backfill)
        .with_context(|| format!("reading oi csv {}", backfill.display()))?;
    // (time, priority): backfill=0, live=1 — after a stable sort, dedup keeps
    // the first row per timestamp, i.e. the backfill one.
    let mut rows: Vec<(OpenInterestPoint, u8)> =
        parse_oi_lines(&text).into_iter().map(|p| (p, 0)).collect();

    let live = dir.join(format!("{symbol}-oi-live.csv"));
    if let Ok(text) = std::fs::read_to_string(&live) {
        // The live collector polls hourly, but the daily backfill AND the live
        // engine path (which fetches Bybit "1d") are daily. Merging the raw
        // hourly tail makes `align_open_interest`'s N-observation change/z
        // window silently become N *hours* in the tail — so research/training
        // computes a different `oi_*` feature than live. Collapse the live tail
        // to one point per UTC day first so the merged grid stays daily.
        let mut live_points = parse_oi_lines(&text);
        live_points.sort_by_key(|p| p.time_ms);
        rows.extend(
            downsample_daily_last(&live_points)
                .into_iter()
                .map(|p| (p, 1)),
        );
    }

    rows.sort_by_key(|(p, priority)| (p.time_ms, *priority));
    rows.dedup_by_key(|(p, _)| p.time_ms);
    Ok(rows.into_iter().map(|(p, _)| p).collect())
}

/// Collapse sub-daily OI points to one per UTC day — the last observation of
/// each day. Input must be ascending by `time_ms`. Used to bring the hourly
/// live-capture file onto the same daily cadence as the backfill and the live
/// engine, so the change/z window is measured in days everywhere.
fn downsample_daily_last(ascending: &[OpenInterestPoint]) -> Vec<OpenInterestPoint> {
    const DAY_MS: i64 = 86_400_000;
    let mut out: Vec<OpenInterestPoint> = Vec::new();
    for p in ascending {
        let day = p.time_ms.div_euclid(DAY_MS);
        match out.last_mut() {
            Some(last) if last.time_ms.div_euclid(DAY_MS) == day => *last = *p,
            _ => out.push(*p),
        }
    }
    out
}

fn parse_oi_lines(text: &str) -> Vec<OpenInterestPoint> {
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
    points
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_live_tail_and_prefers_backfill_on_collision() {
        let tmp = std::env::temp_dir().join(format!("oi_merge_test_{}", std::process::id()));
        let dir = tmp.join("TESTUSDT").join("open_interest");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("TESTUSDT-oi.csv"),
            "timeMs,openInterest\n1000,10.0\n2000,20.0\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("TESTUSDT-oi-live.csv"),
            "timeMs,openInterest\n2000,99.0\n3000,30.0\n",
        )
        .unwrap();

        let pts = load_oi_csv(tmp.to_str().unwrap(), "TESTUSDT").unwrap();
        std::fs::remove_dir_all(&tmp).ok();

        assert_eq!(pts.len(), 3);
        assert_eq!(pts[0].time_ms, 1000);
        // Collision at t=2000: backfill (20.0) wins over live (99.0).
        assert!((pts[1].oi - 20.0).abs() < 1e-12);
        // Live-only tail is appended.
        assert_eq!(pts[2].time_ms, 3000);
        assert!((pts[2].oi - 30.0).abs() < 1e-12);
    }

    #[test]
    fn live_tail_downsampled_to_one_point_per_day() {
        const DAY: i64 = 86_400_000;
        let tmp = std::env::temp_dir().join(format!("oi_daily_test_{}", std::process::id()));
        let dir = tmp.join("TESTUSDT").join("open_interest");
        std::fs::create_dir_all(&dir).unwrap();
        // Backfill: one daily point on day 0.
        std::fs::write(dir.join("TESTUSDT-oi.csv"), "timeMs,openInterest\n0,10.0\n").unwrap();
        // Live: three hourly points on day 1, two on day 2.
        std::fs::write(
            dir.join("TESTUSDT-oi-live.csv"),
            format!(
                "timeMs,openInterest\n{},1.0\n{},2.0\n{},3.0\n{},4.0\n{},5.0\n",
                DAY + 3_600_000,
                DAY + 7_200_000,
                DAY + 10_800_000,
                2 * DAY + 3_600_000,
                2 * DAY + 7_200_000,
            ),
        )
        .unwrap();

        let pts = load_oi_csv(tmp.to_str().unwrap(), "TESTUSDT").unwrap();
        std::fs::remove_dir_all(&tmp).ok();

        // day 0 backfill + one point for day 1 (last = 3.0) + one for day 2 (5.0).
        assert_eq!(pts.len(), 3);
        assert!((pts[0].oi - 10.0).abs() < 1e-12);
        assert!((pts[1].oi - 3.0).abs() < 1e-12);
        assert!((pts[2].oi - 5.0).abs() < 1e-12);
    }

    #[test]
    fn works_without_live_file() {
        let tmp = std::env::temp_dir().join(format!("oi_nolive_test_{}", std::process::id()));
        let dir = tmp.join("TESTUSDT").join("open_interest");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("TESTUSDT-oi.csv"), "timeMs,openInterest\n1000,10.0\n").unwrap();

        let pts = load_oi_csv(tmp.to_str().unwrap(), "TESTUSDT").unwrap();
        std::fs::remove_dir_all(&tmp).ok();
        assert_eq!(pts.len(), 1);
    }
}

