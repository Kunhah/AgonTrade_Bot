//! Lossless 12-column kline loading.
//!
//! `brokers::Kline` keeps only columns 0–6 of the standard Binance kline CSV,
//! which forced `research::ic` to re-parse the raw files whenever it needed the
//! flow columns (taker buy volume etc.). [`KlineFull`] is the lossless superset:
//! load once, down-convert to `brokers::Kline` where the old shape is expected,
//! and derive flow/basis series without a second parse.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{anyhow, Context, Result};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;

use crate::brokers::Kline;
use crate::research::ic::TakerFlowPoint;

/// All 12 columns of the standard Binance kline CSV / REST array:
/// `0=open_time, 1=open, 2=high, 3=low, 4=close, 5=volume(base),
/// 6=close_time, 7=quote_volume, 8=trade_count, 9=taker_buy_base,
/// 10=taker_buy_quote, 11=ignore`.
///
/// Column 9 vs 10 matters: 9 is taker-buy volume in BASE units (same unit as
/// `volume`), 10 is in QUOTE units. Flow ratios must use 9/5 — the live
/// fetcher (`binance_funding::fetch_recent_ofi_z`) already does; the old CSV
/// re-parse in `ic::load_taker_flow_csv` mistakenly read column 10.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KlineFull {
    pub open_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub close_time: i64,
    pub quote_volume: f64,
    pub trade_count: f64,
    pub taker_buy_base: f64,
    pub taker_buy_quote: f64,
}

impl KlineFull {
    /// Lossy down-convert to the broker/backtest candle shape.
    pub fn to_broker_kline(&self) -> Kline {
        let d = |x: f64| Decimal::from_f64(x).unwrap_or_default();
        Kline {
            open_time: self.open_time,
            open: d(self.open),
            high: d(self.high),
            low: d(self.low),
            close: d(self.close),
            volume: d(self.volume),
            close_time: self.close_time,
        }
    }

    /// Per-bar taker-flow observation in base units (matches what the live
    /// path feeds `align_taker_flow`).
    pub fn taker_flow_point(&self) -> TakerFlowPoint {
        TakerFlowPoint {
            time_ms: self.open_time,
            taker_buy_base: self.taker_buy_base,
            total_base: self.volume,
        }
    }
}

/// Some monthly files switch ms (13-digit) -> microseconds (16-digit) ->
/// nanoseconds (19-digit) mid-stream; normalise to ms so all series join on
/// the same grid (mirrors `research::parse_timestamp_value`).
pub(crate) fn normalize_ts_ms(raw: i64) -> i64 {
    if raw.abs() >= 1_000_000_000_000_000_000 {
        raw / 1_000_000
    } else if raw.abs() >= 1_000_000_000_000_000 {
        raw / 1_000
    } else {
        raw
    }
}

fn parse_row(line: &str) -> Option<KlineFull> {
    let cols: Vec<&str> = line.split(',').collect();
    if cols.len() < 11 {
        return None;
    }
    let ts = |i: usize| cols[i].trim().parse::<i64>().ok().map(normalize_ts_ms);
    let f = |i: usize| cols[i].trim().parse::<f64>().ok().filter(|x| x.is_finite());
    Some(KlineFull {
        open_time: ts(0)?,
        open: f(1)?,
        high: f(2)?,
        low: f(3)?,
        close: f(4)?,
        volume: f(5)?,
        close_time: ts(6)?,
        quote_volume: f(7)?,
        trade_count: f(8)?,
        taker_buy_base: f(9)?,
        taker_buy_quote: f(10)?,
    })
}

/// Load the full 12-column klines from `{data_dir}/{symbol}/{timeframe}/*.csv`
/// (sorted monthly files, headerless Binance format; malformed/header rows are
/// skipped). `range` filters on `open_time`, inclusive. Returns ascending,
/// de-duplicated candles.
pub fn load_klines_full(
    data_dir: &str,
    symbol: &str,
    timeframe: &str,
    range: Option<(i64, i64)>,
) -> Result<Vec<KlineFull>> {
    let dir = Path::new(data_dir).join(symbol).join(timeframe);
    if !dir.exists() {
        return Err(anyhow!("no kline data at {}", dir.display()));
    }
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("csv"))
        .collect();
    files.sort();

    let mut out: Vec<KlineFull> = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file)
            .with_context(|| format!("reading {}", file.display()))?;
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Some(k) = parse_row(line) {
                if let Some((lo, hi)) = range {
                    if k.open_time < lo || k.open_time > hi {
                        continue;
                    }
                }
                out.push(k);
            }
        }
    }
    if out.is_empty() {
        return Err(anyhow!("no kline rows parsed for {symbol} {timeframe}"));
    }
    out.sort_by_key(|k| k.open_time);
    out.dedup_by_key(|k| k.open_time);
    Ok(out)
}

/// Resample base-timeframe candles up to `target_ms`, keeping only COMPLETE
/// groups (same contract as `research::resample_klines`: the group must start
/// exactly on the target boundary and contain every base bar). Volume-like
/// columns (base, quote, trades, taker buys) sum; OHLC aggregates.
pub fn resample_klines_full(
    klines: &[KlineFull],
    base_ms: i64,
    target_ms: i64,
) -> Result<Vec<KlineFull>> {
    if base_ms <= 0 || target_ms <= 0 || target_ms % base_ms != 0 {
        return Err(anyhow!(
            "invalid resample {base_ms}ms -> {target_ms}ms (must be a positive multiple)"
        ));
    }
    if target_ms == base_ms {
        return Ok(klines.to_vec());
    }
    let expected = (target_ms / base_ms) as usize;
    let mut out = Vec::new();
    let mut group: Vec<&KlineFull> = Vec::new();
    let mut group_start: Option<i64> = None;

    let mut flush = |start: i64, group: &[&KlineFull], out: &mut Vec<KlineFull>| {
        let complete = group.len() == expected
            && group
                .iter()
                .enumerate()
                .all(|(idx, k)| k.open_time == start + idx as i64 * base_ms);
        if !complete {
            return;
        }
        let first = group[0];
        let last = group[group.len() - 1];
        out.push(KlineFull {
            open_time: start,
            open: first.open,
            high: group.iter().map(|k| k.high).fold(f64::MIN, f64::max),
            low: group.iter().map(|k| k.low).fold(f64::MAX, f64::min),
            close: last.close,
            volume: group.iter().map(|k| k.volume).sum(),
            close_time: start + target_ms - 1,
            quote_volume: group.iter().map(|k| k.quote_volume).sum(),
            trade_count: group.iter().map(|k| k.trade_count).sum(),
            taker_buy_base: group.iter().map(|k| k.taker_buy_base).sum(),
            taker_buy_quote: group.iter().map(|k| k.taker_buy_quote).sum(),
        });
    };

    for k in klines {
        let start = k.open_time - k.open_time.rem_euclid(target_ms);
        if group_start != Some(start) {
            if let Some(s) = group_start {
                flush(s, &group, &mut out);
            }
            group.clear();
            group_start = Some(start);
        }
        group.push(k);
    }
    if let Some(s) = group_start {
        flush(s, &group, &mut out);
    }
    if out.is_empty() {
        return Err(anyhow!("no complete groups after resample"));
    }
    Ok(out)
}

/// Bucket per-bar taker flow onto a `target_ms` grid (sum of taker-buy and
/// total base volume within each bucket — the same grid `resample_klines`
/// produces, so emitted `time_ms` matches resampled kline `open_time` 1:1).
/// Partial edge buckets are kept, matching the historical loader semantics.
pub fn taker_flow_from_klines(klines: &[KlineFull], target_ms: i64) -> Result<Vec<TakerFlowPoint>> {
    if target_ms <= 0 {
        return Err(anyhow!("invalid target_ms {target_ms}"));
    }
    let mut buckets: BTreeMap<i64, (f64, f64)> = BTreeMap::new();
    for k in klines {
        let bucket = k.open_time - k.open_time.rem_euclid(target_ms);
        let entry = buckets.entry(bucket).or_insert((0.0, 0.0));
        entry.0 += k.taker_buy_base;
        entry.1 += k.volume;
    }
    Ok(buckets
        .into_iter()
        .map(|(time_ms, (taker_buy_base, total_base))| TakerFlowPoint {
            time_ms,
            taker_buy_base,
            total_base,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROW: &str = "1704067200000,42283.58,42397.23,42261.02,42397.23,155.25731,1704067499999,6572925.83,6350,106.05732,4490262.47,0";

    #[test]
    fn parses_all_12_columns_with_base_taker_volume() {
        let k = parse_row(ROW).expect("row parses");
        assert_eq!(k.open_time, 1704067200000);
        assert_eq!(k.close_time, 1704067499999);
        assert!((k.taker_buy_base - 106.05732).abs() < 1e-9);
        assert!((k.taker_buy_quote - 4490262.47).abs() < 1e-9);
        // The flow ratio must be dimensionless: taker base over total base.
        let p = k.taker_flow_point();
        let ratio = p.taker_buy_base / p.total_base;
        assert!(ratio > 0.0 && ratio < 1.0, "ratio {ratio} not in (0,1)");
    }

    #[test]
    fn skips_headers_and_short_rows() {
        assert!(parse_row("open_time,open,high,low,close,volume,close_time,qv,n,tb,tq,i").is_none());
        assert!(parse_row("123,1,2").is_none());
    }

    #[test]
    fn normalizes_us_and_ns_timestamps() {
        assert_eq!(normalize_ts_ms(1704067200000), 1704067200000);
        assert_eq!(normalize_ts_ms(1704067200000000), 1704067200000);
        assert_eq!(normalize_ts_ms(1704067200000000000), 1704067200000);
    }

    #[test]
    fn taker_flow_buckets_sum_and_keep_partials() {
        let mk = |t: i64, vol: f64, tb: f64| KlineFull {
            open_time: t,
            open: 1.0,
            high: 1.0,
            low: 1.0,
            close: 1.0,
            volume: vol,
            close_time: t + 300_000,
            quote_volume: 0.0,
            trade_count: 0.0,
            taker_buy_base: tb,
            taker_buy_quote: 0.0,
        };
        // Two bars in the first hour bucket, one partial in the second.
        let klines = vec![
            mk(0, 10.0, 6.0),
            mk(300_000, 10.0, 2.0),
            mk(3_600_000, 5.0, 5.0),
        ];
        let pts = taker_flow_from_klines(&klines, 3_600_000).unwrap();
        assert_eq!(pts.len(), 2);
        assert_eq!(pts[0].time_ms, 0);
        assert!((pts[0].taker_buy_base - 8.0).abs() < 1e-12);
        assert!((pts[0].total_base - 20.0).abs() < 1e-12);
        assert_eq!(pts[1].time_ms, 3_600_000);
        assert!((pts[1].total_base - 5.0).abs() < 1e-12);
    }
}
