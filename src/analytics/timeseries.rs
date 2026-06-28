//! Pure time-based analytics built on the same realized-fill
//! [`TradePoint`](crate::analytics::performance::TradePoint) stream the
//! [`performance`](crate::analytics::performance) engine consumes.
//!
//! Like that engine these are *pure* functions with no DB/async dependency:
//! they take an already-loaded `&[TradePoint]` (FAILED rows already excluded by
//! the caller) and produce JSON-serializable series/buckets for charting:
//!
//! * [`equity_curve`] — running cumulative realized PnL + running drawdown %.
//! * [`volume_series`] — gross traded notional bucketed by UTC calendar day.
//! * [`hour_of_day`] — 24 buckets (UTC hour) of closed-trade count / wins /
//!   win-rate / net PnL.
//! * [`day_of_week`] — 7 buckets (Mon..Sun, UTC) of the same.
//!
//! A "win" is a closing trade (`is_sell`) with `realized_pnl > 0`; only closing
//! trades feed win-rate and net PnL, matching the closed-trade semantics in the
//! performance engine.

use chrono::{Datelike, TimeZone, Timelike, Utc};
use serde::{Deserialize, Serialize};

use super::performance::{peak_deployed_capital, TradePoint};

/// Max points emitted by [`equity_curve`]; longer curves are downsampled while
/// always keeping the first and last point.
const MAX_EQUITY_POINTS: usize = 500;

const MS_PER_DAY: i64 = 86_400_000;

/// One point on the cumulative-PnL equity curve.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EquityPoint {
    /// Fill time, epoch milliseconds (UTC).
    pub t: i64,
    /// Capital base + cumulative realized PnL up to and including this close.
    pub equity: f64,
    /// `(equity - running_peak) / running_peak * 100`, ≤ 0.
    pub drawdown_pct: f64,
}

/// Gross traded notional for one UTC calendar day.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumePoint {
    /// Day-start (00:00 UTC) of the bucket, epoch milliseconds.
    pub t: i64,
    /// Sum of fill notional (BUYs + SELLs) that day.
    pub volume: f64,
    /// Number of fills (BUYs + SELLs) that day.
    pub trades: u32,
}

/// Closed-trade stats for one UTC hour-of-day bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HourBucket {
    /// UTC hour, 0..=23.
    pub hour: u8,
    /// Closing (SELL) trades in this hour.
    pub trades: u32,
    /// Closing trades with `realized_pnl > 0`.
    pub wins: u32,
    /// `wins / trades * 100`, 0 when no trades.
    pub win_rate: f64,
    /// Net realized PnL across closing trades in this hour.
    pub net_pnl: f64,
}

/// Closed-trade stats for one UTC day-of-week bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DowBucket {
    /// 0 = Monday .. 6 = Sunday.
    pub dow: u8,
    /// Short label (`Mon`..`Sun`).
    pub label: String,
    /// Closing (SELL) trades on this weekday.
    pub trades: u32,
    pub wins: u32,
    pub win_rate: f64,
    pub net_pnl: f64,
}

/// Closed-trade stats for one joint (UTC weekday, UTC hour) cell of the
/// hour-of-week heatmap.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeatBucket {
    /// UTC hour, 0..=23.
    pub hour: u8,
    /// 0 = Monday .. 6 = Sunday (UTC).
    pub dow: u8,
    /// Closing (SELL) trades in this cell.
    pub trades: u32,
    /// Closing trades with `realized_pnl > 0`.
    pub wins: u32,
    /// `wins / trades * 100`, 0 when no trades.
    pub win_rate: f64,
    /// Net realized PnL across closing trades in this cell.
    pub net_pnl: f64,
}

const DOW_LABELS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

/// Running cumulative realized-PnL equity curve with running drawdown.
///
/// Only closing trades (`is_sell`) move equity. The curve starts at the capital
/// base — the supplied `capital_base`, else [`peak_deployed_capital`], else 0.0.
/// Output is sorted ascending by timestamp and downsampled to at most
/// [`MAX_EQUITY_POINTS`] (first and last always kept).
pub fn equity_curve(trades: &[TradePoint], capital_base: Option<f64>) -> Vec<EquityPoint> {
    let base = capital_base
        .or_else(|| peak_deployed_capital(trades))
        .unwrap_or(0.0);

    let mut closes: Vec<&TradePoint> = trades.iter().filter(|t| t.is_sell).collect();
    closes.sort_by_key(|t| t.timestamp_ms);

    let mut equity = base;
    let mut peak = base;
    let mut points: Vec<EquityPoint> = Vec::with_capacity(closes.len());
    for t in closes {
        equity += t.realized_pnl;
        if equity > peak {
            peak = equity;
        }
        let drawdown_pct = if peak > 0.0 {
            ((equity - peak) / peak * 100.0).min(0.0)
        } else {
            0.0
        };
        points.push(EquityPoint {
            t: t.timestamp_ms,
            equity,
            drawdown_pct,
        });
    }

    downsample(points, MAX_EQUITY_POINTS)
}

/// Downsample `points` to at most `max` entries, evenly spaced, always keeping
/// the first and last point.
fn downsample(points: Vec<EquityPoint>, max: usize) -> Vec<EquityPoint> {
    let n = points.len();
    if n <= max || max < 2 {
        return points;
    }
    let last = n - 1;
    // step in source index per emitted point (excluding the forced last point).
    let step = last as f64 / (max - 1) as f64;
    let mut out = Vec::with_capacity(max);
    for i in 0..(max - 1) {
        let idx = (i as f64 * step).round() as usize;
        out.push(points[idx.min(last)].clone());
    }
    out.push(points[last].clone());
    out
}

/// Gross traded notional + fill count bucketed by UTC calendar day, sorted asc.
pub fn volume_series(trades: &[TradePoint]) -> Vec<VolumePoint> {
    use std::collections::BTreeMap;
    let mut by_day: BTreeMap<i64, (f64, u32)> = BTreeMap::new();
    for t in trades {
        // floor to the start of the UTC day (handles negative epochs too).
        let day_start = t.timestamp_ms.div_euclid(MS_PER_DAY) * MS_PER_DAY;
        let e = by_day.entry(day_start).or_insert((0.0, 0));
        e.0 += t.notional;
        e.1 += 1;
    }
    by_day
        .into_iter()
        .map(|(t, (volume, trades))| VolumePoint { t, volume, trades })
        .collect()
}

/// 24 hour-of-day buckets (UTC), index == hour. Only closing trades counted.
pub fn hour_of_day(trades: &[TradePoint]) -> Vec<HourBucket> {
    let mut buckets: Vec<HourBucket> = (0..24)
        .map(|hour| HourBucket {
            hour,
            trades: 0,
            wins: 0,
            win_rate: 0.0,
            net_pnl: 0.0,
        })
        .collect();

    for t in trades.iter().filter(|t| t.is_sell) {
        let Some(dt) = Utc.timestamp_millis_opt(t.timestamp_ms).single() else {
            continue;
        };
        let b = &mut buckets[dt.hour() as usize];
        b.trades += 1;
        if t.realized_pnl > 0.0 {
            b.wins += 1;
        }
        b.net_pnl += t.realized_pnl;
    }
    for b in &mut buckets {
        b.win_rate = win_rate(b.wins, b.trades);
    }
    buckets
}

/// 7 day-of-week buckets (UTC), index 0=Mon..6=Sun. Only closing trades.
pub fn day_of_week(trades: &[TradePoint]) -> Vec<DowBucket> {
    let mut buckets: Vec<DowBucket> = (0..7u8)
        .map(|dow| DowBucket {
            dow,
            label: DOW_LABELS[dow as usize].to_string(),
            trades: 0,
            wins: 0,
            win_rate: 0.0,
            net_pnl: 0.0,
        })
        .collect();

    for t in trades.iter().filter(|t| t.is_sell) {
        let Some(dt) = Utc.timestamp_millis_opt(t.timestamp_ms).single() else {
            continue;
        };
        let dow = dt.weekday().num_days_from_monday() as usize;
        let b = &mut buckets[dow];
        b.trades += 1;
        if t.realized_pnl > 0.0 {
            b.wins += 1;
        }
        b.net_pnl += t.realized_pnl;
    }
    for b in &mut buckets {
        b.win_rate = win_rate(b.wins, b.trades);
    }
    buckets
}

/// Joint hour-of-week heatmap: closed-trade stats bucketed by (UTC weekday
/// Mon=0..Sun=6, UTC hour 0..23). Only closing trades are counted. Returns ONLY
/// non-empty cells (`trades > 0`), sorted by `(dow, hour)`, to keep the payload
/// small (most of the 168 cells are typically empty).
pub fn hour_dow_matrix(trades: &[TradePoint]) -> Vec<HeatBucket> {
    use std::collections::BTreeMap;
    // key = dow * 24 + hour, so BTreeMap iteration is ordered by (dow, hour).
    let mut cells: BTreeMap<u16, (u32, u32, f64)> = BTreeMap::new();
    for t in trades.iter().filter(|t| t.is_sell) {
        let Some(dt) = Utc.timestamp_millis_opt(t.timestamp_ms).single() else {
            continue;
        };
        let dow = dt.weekday().num_days_from_monday() as u16;
        let hour = dt.hour() as u16;
        let e = cells.entry(dow * 24 + hour).or_insert((0, 0, 0.0));
        e.0 += 1;
        if t.realized_pnl > 0.0 {
            e.1 += 1;
        }
        e.2 += t.realized_pnl;
    }
    cells
        .into_iter()
        .map(|(key, (trades, wins, net_pnl))| HeatBucket {
            hour: (key % 24) as u8,
            dow: (key / 24) as u8,
            trades,
            wins,
            win_rate: win_rate(wins, trades),
            net_pnl,
        })
        .collect()
}

#[inline]
fn win_rate(wins: u32, trades: u32) -> f64 {
    if trades > 0 {
        wins as f64 / trades as f64 * 100.0
    } else {
        0.0
    }
}

/// `(hour, net_pnl)` of the best and worst hour-of-day by net PnL, or `None`
/// when no closing trades fell in any bucket.
pub fn best_worst_hour(buckets: &[HourBucket]) -> Option<(u8, u8)> {
    let active: Vec<&HourBucket> = buckets.iter().filter(|b| b.trades > 0).collect();
    let best = active
        .iter()
        .max_by(|a, b| a.net_pnl.total_cmp(&b.net_pnl))?
        .hour;
    let worst = active
        .iter()
        .min_by(|a, b| a.net_pnl.total_cmp(&b.net_pnl))?
        .hour;
    Some((best, worst))
}

/// `(dow, dow)` of the best and worst weekday by net PnL, or `None` when no
/// closing trades fell in any bucket.
pub fn best_worst_dow(buckets: &[DowBucket]) -> Option<(u8, u8)> {
    let active: Vec<&DowBucket> = buckets.iter().filter(|b| b.trades > 0).collect();
    let best = active
        .iter()
        .max_by(|a, b| a.net_pnl.total_cmp(&b.net_pnl))?
        .dow;
    let worst = active
        .iter()
        .min_by(|a, b| a.net_pnl.total_cmp(&b.net_pnl))?
        .dow;
    Some((best, worst))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;
    const HOUR: i64 = 3_600_000;

    fn buy(ts: i64, notional: f64) -> TradePoint {
        TradePoint {
            timestamp_ms: ts,
            realized_pnl: 0.0,
            notional,
            fees: 0.0,
            is_sell: false,
        }
    }
    fn sell(ts: i64, notional: f64, pnl: f64) -> TradePoint {
        TradePoint {
            timestamp_ms: ts,
            realized_pnl: pnl,
            notional,
            fees: 0.0,
            is_sell: true,
        }
    }

    #[test]
    fn empty_inputs_are_safe() {
        assert!(equity_curve(&[], None).is_empty());
        assert!(volume_series(&[]).is_empty());
        assert_eq!(hour_of_day(&[]).len(), 24);
        assert_eq!(day_of_week(&[]).len(), 7);
        assert!(best_worst_hour(&hour_of_day(&[])).is_none());
        assert!(best_worst_dow(&day_of_week(&[])).is_none());
    }

    #[test]
    fn equity_curve_runs_cumulative_with_drawdown() {
        let trades = vec![
            buy(0, 1000.0),
            sell(DAY, 1000.0, 100.0),
            sell(2 * DAY, 1000.0, -40.0),
        ];
        let curve = equity_curve(&trades, Some(1000.0));
        assert_eq!(curve.len(), 2); // only closes
        assert_eq!(curve[0].equity, 1100.0);
        assert_eq!(curve[0].drawdown_pct, 0.0);
        assert_eq!(curve[1].equity, 1060.0);
        // dropped 40 off a 1100 peak.
        assert!((curve[1].drawdown_pct - (-40.0 / 1100.0 * 100.0)).abs() < 1e-9);
    }

    #[test]
    fn equity_curve_downsamples_keeping_ends() {
        let trades: Vec<TradePoint> = (0..1000)
            .map(|i| sell(i as i64 * HOUR, 100.0, 1.0))
            .collect();
        let curve = equity_curve(&trades, Some(0.0));
        assert!(curve.len() <= MAX_EQUITY_POINTS);
        assert_eq!(curve.first().unwrap().equity, 1.0);
        assert_eq!(curve.last().unwrap().equity, 1000.0);
    }

    #[test]
    fn volume_buckets_by_utc_day() {
        let trades = vec![
            buy(0, 500.0),
            sell(HOUR, 500.0, 10.0),
            buy(DAY + HOUR, 300.0),
        ];
        let vol = volume_series(&trades);
        assert_eq!(vol.len(), 2);
        assert_eq!(vol[0].t, 0);
        assert_eq!(vol[0].volume, 1000.0);
        assert_eq!(vol[0].trades, 2);
        assert_eq!(vol[1].t, DAY);
        assert_eq!(vol[1].trades, 1);
    }

    #[test]
    fn hour_and_dow_count_only_closes() {
        // 1970-01-01 is a Thursday (dow index 3). 00:00 + 1h = hour 1.
        let trades = vec![buy(HOUR, 100.0), sell(HOUR, 100.0, 5.0), sell(2 * HOUR, 100.0, -3.0)];
        let hours = hour_of_day(&trades);
        assert_eq!(hours[1].trades, 1);
        assert_eq!(hours[1].wins, 1);
        assert_eq!(hours[1].net_pnl, 5.0);
        assert_eq!(hours[2].trades, 1);
        assert_eq!(hours[2].wins, 0);

        let dows = day_of_week(&trades);
        assert_eq!(dows[3].label, "Thu");
        assert_eq!(dows[3].trades, 2);
        assert_eq!(dows[3].wins, 1);
        assert_eq!(dows[3].net_pnl, 2.0);

        let (best, worst) = best_worst_hour(&hours).unwrap();
        assert_eq!(best, 1);
        assert_eq!(worst, 2);
    }

    #[test]
    fn hour_dow_matrix_buckets_jointly_and_skips_empty() {
        // 1970-01-01 is a Thursday (dow index 3). Two closes in hour 1 (one win,
        // one loss) plus a BUY in hour 1 that must be ignored, and one close in
        // hour 2 the next week (Thursday again).
        let trades = vec![
            buy(HOUR, 100.0),
            sell(HOUR, 100.0, 5.0),
            sell(HOUR + 60_000, 100.0, -3.0),
            sell(7 * DAY + 2 * HOUR, 100.0, 4.0),
        ];
        let cells = hour_dow_matrix(&trades);
        // Only two non-empty cells: (Thu, h1) and (Thu, h2).
        assert_eq!(cells.len(), 2);

        let c0 = &cells[0]; // sorted by (dow, hour) → hour 1 first
        assert_eq!(c0.dow, 3);
        assert_eq!(c0.hour, 1);
        assert_eq!(c0.trades, 2);
        assert_eq!(c0.wins, 1);
        assert_eq!(c0.net_pnl, 2.0);
        assert!((c0.win_rate - 50.0).abs() < 1e-9);

        let c1 = &cells[1];
        assert_eq!(c1.dow, 3);
        assert_eq!(c1.hour, 2);
        assert_eq!(c1.trades, 1);
        assert_eq!(c1.wins, 1);
        assert_eq!(c1.net_pnl, 4.0);

        // Empty input yields no cells.
        assert!(hour_dow_matrix(&[]).is_empty());
    }
}
