//! A deliberately narrow replication test of the crypto cross-sectional
//! reversal hypothesis: after an 8--10 week formation period, long recent
//! relative losers and short recent relative winners.  This is not a parameter
//! search.  The 63-calendar-day formation, one-week non-overlapping hold and
//! 20% legs are fixed before looking at this repository's results.
//!
//! Funding and borrow costs are deliberately not modelled, so this is a
//! price-return diagnostic rather than an execution-ready perpetual book.
//!
//! It also reports performance by *realised* BTC-volatility quartile.  Those
//! quartiles are descriptive answers to "when did it work?", not a live regime
//! gate: their cut-offs use the whole sample and must not be traded as-is.
//!
//! Usage: cargo run --release --bin cross_sectional_reversal --target-dir target-local

use anyhow::Result;
use epochalquant::data::{load_klines_full, resample_klines_full, KlineFull};
use epochalquant::research::ic::pearson;
use std::collections::HashMap;

const FIVE_MIN_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;
const FORM_DAYS: usize = 63;
const HOLD_DAYS: usize = 7;
const VOL_DAYS: usize = 21;
const LEG_FRACTION: f64 = 0.20;
const ROUND_TRIP_COST: f64 = 0.0010; // 10bp on gross one-times capital.

fn daily(symbol: &str) -> Option<Vec<KlineFull>> {
    let raw = load_klines_full("past_data", symbol, "5m", None).ok()?;
    resample_klines_full(&raw, FIVE_MIN_MS, DAY_MS).ok()
}

fn mean(xs: &[f64]) -> f64 { xs.iter().sum::<f64>() / xs.len().max(1) as f64 }
fn stdev(xs: &[f64]) -> f64 {
    let m = mean(xs);
    (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / xs.len().max(1) as f64).sqrt()
}
fn stats(xs: &[f64]) -> (f64, f64, f64) {
    let ppy = 365.0 / HOLD_DAYS as f64;
    let mut equity: f64 = 1.0;
    let mut peak: f64 = 1.0;
    let mut dd = 0.0_f64;
    for &r in xs {
        equity *= 1.0 + r;
        peak = peak.max(equity);
        dd = dd.max((peak - equity) / peak);
    }
    let years = xs.len() as f64 / ppy;
    let cagr = if equity > 0.0 { equity.powf(1.0 / years.max(1e-9)) - 1.0 } else { -1.0 };
    let sd = stdev(xs);
    let sharpe = if sd > 0.0 { mean(xs) / sd * ppy.sqrt() } else { 0.0 };
    (cagr, sharpe, dd)
}

struct Reb { rev: f64, hold: f64, btc: f64, vol: f64 }

fn main() -> Result<()> {
    let symbols = [
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT",
        "ADAUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT", "ATOMUSDT", "DOTUSDT",
        "ETCUSDT", "FILUSDT", "NEARUSDT", "TRXUSDT", "UNIUSDT", "XLMUSDT",
    ];
    let mut raw: Vec<(String, Vec<i64>, Vec<f64>)> = Vec::new();
    for symbol in symbols {
        if let Some(k) = daily(symbol) {
            raw.push((symbol.to_string(), k.iter().map(|x| x.open_time).collect(),
                      k.iter().map(|x| x.close).collect()));
        }
    }
    let owner = raw.iter().enumerate().max_by_key(|(_, x)| x.1.len()).map(|(i, _)| i)
        .ok_or_else(|| anyhow::anyhow!("no daily candles found"))?;
    let grid = raw[owner].1.clone();
    let mut names = Vec::new();
    let mut closes = Vec::new();
    for (name, times, close) in raw {
        let map: HashMap<i64, f64> = times.into_iter().zip(close).collect();
        closes.push(grid.iter().map(|t| map.get(t).copied().unwrap_or(f64::NAN)).collect::<Vec<_>>());
        names.push(name);
    }
    let btc = names.iter().position(|s| s == "BTCUSDT").unwrap_or(0);
    let n = grid.len();
    let mut rebs = Vec::new();
    let mut i = FORM_DAYS.max(VOL_DAYS) + 1;
    while i + HOLD_DAYS < n {
        let mut row = Vec::new();
        for series in &closes {
            let (a, b, c, d) = (series[i - FORM_DAYS], series[i], series[i], series[i + HOLD_DAYS]);
            if a.is_finite() && b.is_finite() && c.is_finite() && d.is_finite() && a > 0.0 && b > 0.0 {
                row.push((b / a - 1.0, d / c - 1.0));
            }
        }
        let b = &closes[btc];
        let mut btc_returns = Vec::new();
        for j in (i - VOL_DAYS + 1)..=i {
            if b[j - 1] > 0.0 && b[j] > 0.0 { btc_returns.push((b[j] / b[j - 1]).ln()); }
        }
        if row.len() >= 6 && btc_returns.len() == VOL_DAYS {
            row.sort_by(|x, y| x.0.partial_cmp(&y.0).unwrap());
            let k = ((row.len() as f64 * LEG_FRACTION).floor() as usize).max(1);
            let loser = mean(&row[..k].iter().map(|x| x.1).collect::<Vec<_>>());
            let winner = mean(&row[row.len() - k..].iter().map(|x| x.1).collect::<Vec<_>>());
            let hold = mean(&row.iter().map(|x| x.1).collect::<Vec<_>>());
            let btc_fwd = b[i + HOLD_DAYS] / b[i] - 1.0;
            rebs.push(Reb { rev: 0.5 * (loser - winner) - ROUND_TRIP_COST, hold, btc: btc_fwd,
                            vol: stdev(&btc_returns) * 365.0_f64.sqrt() });
        }
        i += HOLD_DAYS;
    }
    let series: Vec<f64> = rebs.iter().map(|r| r.rev).collect();
    let hold: Vec<f64> = rebs.iter().map(|r| r.hold).collect();
    let btc_series: Vec<f64> = rebs.iter().map(|r| r.btc).collect();
    let (c, sh, dd) = stats(&series);
    let (hc, hs, hd) = stats(&hold);
    println!("=== CROSS-SECTIONAL REVERSAL — PRE-SPECIFIED REPLICATION ===");
    println!("  {} coins; long bottom {:.0}% / short top {:.0}% by trailing {}d return; hold {}d; net {}bp/rebalance.",
             names.len(), LEG_FRACTION * 100.0, LEG_FRACTION * 100.0, FORM_DAYS, HOLD_DAYS, ROUND_TRIP_COST * 10_000.0);
    println!("  {} non-overlapping rebalances.  Caveat: present-day universe only (survivorship bias).", rebs.len());
    println!("  Further caveat: no perp funding / spot borrow is charged; this is not an execution-ready result.\n");
    println!("  reversal L/S: CAGR {:+.1}%  Sharpe {:+.2}  maxDD {:.1}%  beta-to-BTC {:+.2}  corr {:+.2}",
             c * 100.0, sh, dd * 100.0, {
                 let m = mean(&series); let bm = mean(&btc_series);
                 let var = btc_series.iter().map(|x| (x - bm).powi(2)).sum::<f64>();
                 if var > 0.0 { series.iter().zip(&btc_series).map(|(x, y)| (x-m)*(y-bm)).sum::<f64>() / var } else { 0.0 }
             }, pearson(&series, &btc_series));
    println!("  equal-weight hold: CAGR {:+.1}%  Sharpe {:+.2}  maxDD {:.1}%\n", hc * 100.0, hs, hd * 100.0);

    let mut vols: Vec<f64> = rebs.iter().map(|r| r.vol).collect();
    vols.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let q1 = vols[vols.len() / 4];
    let q3 = vols[3 * vols.len() / 4];
    println!("  DESCRIPTIVE MARKET MOMENTS (BTC {}d realised-vol; full-sample quartiles, NOT a live gate):", VOL_DAYS);
    for (label, selected) in [
        ("low-vol quartile", rebs.iter().filter(|r| r.vol <= q1).map(|r| r.rev).collect::<Vec<_>>()),
        ("middle 50%", rebs.iter().filter(|r| r.vol > q1 && r.vol < q3).map(|r| r.rev).collect::<Vec<_>>()),
        ("high-vol quartile", rebs.iter().filter(|r| r.vol >= q3).map(|r| r.rev).collect::<Vec<_>>()),
    ] {
        let (cc, ss, d) = stats(&selected);
        println!("    {:<18} n={:>3}  CAGR {:+.1}%  Sharpe {:+.2}  maxDD {:.1}%", label, selected.len(), cc*100.0, ss, d*100.0);
    }
    println!("\n  WALK-FORWARD SIGN CHECK (six chronological blocks; no parameters selected by a block):");
    let width = rebs.len() / 6;
    let mut positive = 0;
    for f in 0..6 {
        let end = if f == 5 { rebs.len() } else { (f + 1) * width };
        let x: Vec<f64> = rebs[f * width..end].iter().map(|r| r.rev).collect();
        let (fc, fs, _) = stats(&x);
        if mean(&x) > 0.0 { positive += 1; }
        println!("    fold {}: CAGR {:+.1}%  Sharpe {:+.2}", f + 1, fc*100.0, fs);
    }
    println!("  positive-mean folds: {positive}/6");
    Ok(())
}
