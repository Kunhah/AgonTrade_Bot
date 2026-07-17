//! Causal alignment of irregular event streams onto a bar grid.
//!
//! Convention (matches the contemporaneous-bar rule the flow features use): an
//! event with knowable-time `t + publish_lag` that falls inside bar i's span
//! `[open_time_i, open_time_i + bar_ms)` contributes to bar i — the feature is
//! read at bar close, before the forward return it would be screened against.
//! Events past the last bar's span are dropped, never folded back.

use anyhow::{Context, Result};
use std::path::Path;

use crate::data::series::EventPoint;
use crate::data::spec::{AlignParams, EventAgg};

/// The packaged liquidation column set (rolling windows over per-bar buckets).
#[derive(Debug, Clone)]
pub struct EventFeatures {
    /// Rolling event count over `cum_window` bars.
    pub count: Vec<f64>,
    /// Rolling sum of sign×value over `cum_window` bars.
    pub net: Vec<f64>,
    /// Exponentially decayed sum of sign×value (`half_life_bars`).
    pub decay: Vec<f64>,
    /// Z-score of the per-bar net over the trailing `z_window` bars.
    pub net_z: Vec<f64>,
}

/// Bucket events onto the bar grid. Returns per-bar `(count, sum_abs, net)`.
fn bucket_events(
    times_ms: &[i64],
    bar_ms: i64,
    events: &[EventPoint],
    publish_lag_ms: i64,
) -> Vec<(f64, f64, f64)> {
    let n = times_ms.len();
    let mut out = vec![(0.0, 0.0, 0.0); n];
    if n == 0 || bar_ms <= 0 {
        return out;
    }
    let mut evs: Vec<EventPoint> = events.to_vec();
    evs.sort_by_key(|e| e.time_ms);

    // Two-pointer sweep: both grids ascend. Bars may have gaps (missing
    // candles), so membership is per-bar-span, not arithmetic on the first bar.
    let mut j = 0usize;
    for (i, &open) in times_ms.iter().enumerate() {
        let close = open + bar_ms;
        while j < evs.len() && evs[j].time_ms + publish_lag_ms < open {
            j += 1; // event fell in a gap before this bar: dropped, stays causal
        }
        let mut k = j;
        while k < evs.len() && evs[k].time_ms + publish_lag_ms < close {
            let e = &evs[k];
            if e.value.is_finite() {
                out[i].0 += 1.0;
                out[i].1 += e.value.abs();
                out[i].2 += f64::from(e.sign) * e.value;
            }
            k += 1;
        }
        j = k;
    }
    out
}

/// One aggregated column for a generic event stream.
pub fn align_events(
    times_ms: &[i64],
    bar_ms: i64,
    events: &[EventPoint],
    agg: EventAgg,
    params: &AlignParams,
    publish_lag_ms: i64,
) -> Vec<f64> {
    let buckets = bucket_events(times_ms, bar_ms, events, publish_lag_ms);
    let n = buckets.len();
    let window = params.cum_window.max(1);
    match agg {
        EventAgg::Count => rolling_sum(&buckets.iter().map(|b| b.0).collect::<Vec<_>>(), window),
        EventAgg::Sum => rolling_sum(&buckets.iter().map(|b| b.1).collect::<Vec<_>>(), window),
        EventAgg::NetSum => rolling_sum(&buckets.iter().map(|b| b.2).collect::<Vec<_>>(), window),
        EventAgg::DecayedSum { half_life_bars } => {
            let hl = if half_life_bars > 0.0 { half_life_bars } else { window as f64 };
            let lambda = 0.5f64.powf(1.0 / hl);
            let mut out = vec![0.0; n];
            let mut acc = 0.0;
            for i in 0..n {
                acc = acc * lambda + buckets[i].2;
                out[i] = acc;
            }
            out
        }
    }
}

/// The packaged liquidation set: count / net / decayed-net / net z-score, all
/// causal per the module convention.
pub fn align_liquidation_events(
    times_ms: &[i64],
    bar_ms: i64,
    events: &[EventPoint],
    params: &AlignParams,
    publish_lag_ms: i64,
) -> EventFeatures {
    let buckets = bucket_events(times_ms, bar_ms, events, publish_lag_ms);
    let n = buckets.len();
    let counts: Vec<f64> = buckets.iter().map(|b| b.0).collect();
    let nets: Vec<f64> = buckets.iter().map(|b| b.2).collect();
    let window = params.cum_window.max(1);

    let hl = window as f64;
    let lambda = 0.5f64.powf(1.0 / hl);
    let mut decay = vec![0.0; n];
    let mut acc = 0.0;
    for i in 0..n {
        acc = acc * lambda + nets[i];
        decay[i] = acc;
    }

    EventFeatures {
        count: rolling_sum(&counts, window),
        net: rolling_sum(&nets, window),
        decay,
        net_z: trailing_z(&nets, params.z_window.max(2)),
    }
}

fn rolling_sum(vals: &[f64], window: usize) -> Vec<f64> {
    let n = vals.len();
    let mut out = vec![0.0; n];
    let mut acc = 0.0;
    for i in 0..n {
        acc += vals[i];
        if i >= window {
            acc -= vals[i - window];
        }
        out[i] = acc;
    }
    out
}

/// Trailing z-score with the same window semantics the flow aligner uses
/// (window includes the current bar; needs ≥2 points; sd=0 → 0). Event buckets
/// have no NaN holes (empty bar = 0), so no NaN-skip is needed.
fn trailing_z(vals: &[f64], z_window: usize) -> Vec<f64> {
    let n = vals.len();
    let mut out = vec![f64::NAN; n];
    for i in 0..n {
        let lo = (i + 1).saturating_sub(z_window);
        let win = &vals[lo..=i];
        if win.len() < 2 {
            continue;
        }
        let mean = win.iter().sum::<f64>() / win.len() as f64;
        let var =
            win.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>() / (win.len() as f64 - 1.0);
        let sd = var.sqrt();
        out[i] = if sd > 0.0 { (vals[i] - mean) / sd } else { 0.0 };
    }
    out
}

/// Load the liquidation tape from
/// `{data_dir}/{symbol}/liquidations/{symbol}-liq.csv`
/// (`timeMs,side,price,qty,notional`, header tolerated). `side=SELL` is a LONG
/// being force-closed (forced selling) → sign -1; `BUY` → +1. `value` =
/// notional. Returns ascending events.
pub fn load_liquidations_csv(data_dir: &str, symbol: &str) -> Result<Vec<EventPoint>> {
    let path = Path::new(data_dir)
        .join(symbol)
        .join("liquidations")
        .join(format!("{symbol}-liq.csv"));
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("reading liquidation csv {}", path.display()))?;
    let mut out: Vec<EventPoint> = Vec::new();
    for line in text.lines() {
        let cols: Vec<&str> = line.trim().split(',').collect();
        if cols.len() < 5 {
            continue;
        }
        let (Ok(time_ms), Ok(notional)) =
            (cols[0].trim().parse::<i64>(), cols[4].trim().parse::<f64>())
        else {
            continue; // header or malformed row
        };
        if !notional.is_finite() {
            continue;
        }
        let sign = match cols[1].trim() {
            "SELL" | "sell" => -1,
            "BUY" | "buy" => 1,
            _ => continue,
        };
        out.push(EventPoint { time_ms, value: notional, sign });
    }
    out.sort_by_key(|e| e.time_ms);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BAR: i64 = 300_000;

    fn grid(n: usize) -> Vec<i64> {
        (0..n as i64).map(|i| i * BAR).collect()
    }

    #[test]
    fn event_lands_in_its_bar_and_shifts_with_boundary() {
        let times = grid(3);
        // Last ms of bar 0.
        let e = vec![EventPoint { time_ms: BAR - 1, value: 100.0, sign: -1 }];
        let f = align_liquidation_events(&times, BAR, &e, &AlignParams { z_window: 96, cum_window: 1 }, 0);
        assert_eq!(f.count[0], 1.0);
        assert_eq!(f.count[1], 0.0);

        // +1ms crosses the boundary → contributes to bar 1 instead (no lookahead).
        let e = vec![EventPoint { time_ms: BAR, value: 100.0, sign: -1 }];
        let f = align_liquidation_events(&times, BAR, &e, &AlignParams { z_window: 96, cum_window: 1 }, 0);
        assert_eq!(f.count[0], 0.0);
        assert_eq!(f.count[1], 1.0);
    }

    #[test]
    fn publish_lag_delays_contribution() {
        let times = grid(3);
        let e = vec![EventPoint { time_ms: BAR - 1, value: 50.0, sign: 1 }];
        let f = align_liquidation_events(&times, BAR, &e, &AlignParams { z_window: 96, cum_window: 1 }, 1);
        assert_eq!(f.count[0], 0.0, "lag pushes the event past the bar-0 span");
        assert_eq!(f.count[1], 1.0);
    }

    #[test]
    fn net_is_signed_and_windowed() {
        let times = grid(4);
        let e = vec![
            EventPoint { time_ms: 10, value: 100.0, sign: -1 }, // long liq, bar 0
            EventPoint { time_ms: BAR + 10, value: 40.0, sign: 1 }, // short liq, bar 1
        ];
        let f = align_liquidation_events(&times, BAR, &e, &AlignParams { z_window: 96, cum_window: 2 }, 0);
        assert!((f.net[0] + 100.0).abs() < 1e-12);
        assert!((f.net[1] + 60.0).abs() < 1e-12, "window of 2 sums both bars");
        assert!((f.net[2] - 40.0).abs() < 1e-12, "bar 0 rolls out of the window");
        assert!((f.net[3] - 0.0).abs() < 1e-12);
    }

    #[test]
    fn events_beyond_last_bar_span_are_dropped() {
        let times = grid(2);
        let e = vec![EventPoint { time_ms: 2 * BAR + 5, value: 10.0, sign: 1 }];
        let f = align_liquidation_events(&times, BAR, &e, &AlignParams::default(), 0);
        assert!(f.count.iter().all(|&c| c == 0.0));
    }

    #[test]
    fn gap_bars_stay_causal() {
        // Bar grid with a missing candle between 0 and 2*BAR.
        let times = vec![0, 2 * BAR];
        // Event during the missing bar's span: dropped (we cannot assign it to
        // a bar whose close already passed without lookahead into bar 2's span).
        let e = vec![EventPoint { time_ms: BAR + 5, value: 10.0, sign: 1 }];
        let f = align_liquidation_events(&times, BAR, &e, &AlignParams::default(), 0);
        assert_eq!(f.count[0], 0.0);
        assert_eq!(f.count[1], 0.0);
    }

    #[test]
    fn decayed_sum_halves_per_half_life() {
        let times = grid(3);
        let e = vec![EventPoint { time_ms: 10, value: 8.0, sign: 1 }];
        let col = align_events(
            &times,
            BAR,
            &e,
            EventAgg::DecayedSum { half_life_bars: 1.0 },
            &AlignParams::default(),
            0,
        );
        assert!((col[0] - 8.0).abs() < 1e-12);
        assert!((col[1] - 4.0).abs() < 1e-12);
        assert!((col[2] - 2.0).abs() < 1e-12);
    }
}
