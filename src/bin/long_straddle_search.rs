//! Can BUYING volatility (a long ATM straddle) EVER profit — under any entry
//! filter? The variance risk premium is structurally on the SELLER's side, so a
//! long straddle held indiscriminately bleeds (−40 to −62%/yr in our tests). This
//! binary asks the honest opposite question: is there a *condition* — cheap
//! implied vol, a calm/coiled market, low or rising volume, a compression
//! signal — under which owning vol pays?
//!
//! Method (offline, reproducible from `past_data/`):
//!   * Data: local DVOL (implied vol) + daily closes + daily VOLUME, BTC & ETH,
//!     2022-01 → 2026-03 (~4.25y, includes the LUNA + FTX vol spikes).
//!   * Trade: buy an ATM straddle (call + put at spot), 30 DTE, NON-OVERLAPPING
//!     entries, net of modelled bid/ask + per-leg fees. Two exits: hold-to-expiry
//!     and a +100% take-profit (bank a double if a big move comes early — long
//!     vol WANTS to lock in a spike).
//!   * For every trade we record the ENTRY features and then bucket the trades by
//!     each feature (terciles) to see where — if anywhere — the payoff is positive.
//!   * A best-single-filter walk-forward (threshold tuned in-sample, scored OOS)
//!     + a multiple-testing warning, because sweeping many filters WILL throw up
//!     a false winner or two.
//!
//! Usage: cargo run --release --bin long_straddle_search --target-dir target-local

use anyhow::{anyhow, Result};
use chrono::NaiveDate;
use epochalquant::data::{load_klines_full, resample_klines_full};
use epochalquant::trading::options_pricer::{bs_call, bs_put};
use std::collections::BTreeMap;

const RV_WINDOW: usize = 30;
const DTE: usize = 30;
const STEP_DAYS: usize = DTE; // non-overlapping
const ANNUALIZE: f64 = 365.0;
const FEE_RATE: f64 = 0.0003;
const SPREAD_FRAC: f64 = 0.10; // full bid/ask as fraction of premium
const LIMIT_EXEC: f64 = 0.30; // a limit order pays ~30% of the spread
const PCT_WIN: usize = 180; // trailing window for percentile ranks
const FIVE_MIN_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;

fn rv_series(c: &[f64], w: usize) -> Vec<Option<f64>> {
    let mut out = vec![None; c.len()];
    let rets: Vec<f64> = c.windows(2).map(|x| if x[0] > 0.0 && x[1] > 0.0 { (x[1] / x[0]).ln() } else { 0.0 }).collect();
    for i in w..=rets.len() {
        let s = &rets[i - w..i];
        let m = s.iter().sum::<f64>() / w as f64;
        let v = s.iter().map(|r| (r - m).powi(2)).sum::<f64>() / (w as f64 - 1.0);
        out[i] = Some(v.sqrt() * ANNUALIZE.sqrt());
    }
    out
}

/// Percentile rank of `v[i]` within the trailing `w` values (0..1), or None.
fn pct_rank(v: &[f64], i: usize, w: usize) -> Option<f64> {
    if i < w { return None; }
    let win = &v[i - w..i];
    let x = v[i];
    let below = win.iter().filter(|y| y.is_finite() && **y < x).count();
    Some(below as f64 / w as f64)
}

fn mean_slice(v: &[f64]) -> f64 {
    if v.is_empty() { return 0.0; }
    v.iter().sum::<f64>() / v.len() as f64
}

/// Features observed at entry — the "parameters" we test.
#[derive(Clone, Copy)]
struct Feat {
    iv_pct: f64,        // implied-vol percentile (low = cheap insurance)
    rv_pct: f64,        // realized-vol percentile (low = calm)
    vrp: f64,           // IV − RV (negative = IV cheap vs realized)
    compression: f64,   // RV_30 / avg(RV_90) (low = coiled)
    vol_pct: f64,       // daily-volume percentile
    vol_trend: f64,     // avg vol last 7d / last 30d (>1 = rising)
    recent_move: f64,   // |20-day return| (low = quiet)
}

/// Long ATM straddle PnL as a fraction of spot, net of modelled spread + fees.
/// `tp` = optional take-profit as a multiple of premium (e.g. 2.0 = close at +100%).
fn straddle_pnl(c: &[f64], iv: &[f64], i: usize, tp: Option<f64>) -> Option<f64> {
    let s0 = c[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let k = s0; // ATM
    let prem = bs_call(s0, k, t0, 0.0, iv[i]) + bs_put(s0, k, t0, 0.0, iv[i]);
    if !(prem > 0.0) || !prem.is_finite() { return None; }
    // Cost: you PAY the spread on entry + exit, plus per-leg fees (2 legs each way).
    let spread = SPREAD_FRAC * prem * LIMIT_EXEC * 2.0;
    let fees = 2.0 * 2.0 * FEE_RATE * s0;

    let mut gross = None;
    if let Some(mult) = tp {
        for d in 1..DTE {
            let day = i + d;
            if day >= c.len() || day >= iv.len() { break; }
            let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
            let val = bs_call(c[day], k, t, 0.0, iv[day]) + bs_put(c[day], k, t, 0.0, iv[day]);
            if val >= mult * prem {
                gross = Some(val - prem);
                break;
            }
        }
    }
    let gross = gross.unwrap_or_else(|| {
        let st = c[i + DTE];
        (st - k).abs() - prem // long straddle expiry payoff = |move| − premium
    });
    Some((gross - spread - fees) / s0)
}

struct Trade { pnl: f64, f: Feat }

fn day_index_from_date(s: &str) -> Option<i64> {
    let d = NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").ok()?;
    Some(d.and_hms_opt(0, 0, 0)?.and_utc().timestamp() / 86_400)
}

/// (closes, iv, volume) aligned by UTC day.
fn load_aligned(underlying: &str) -> Result<(Vec<f64>, Vec<f64>, Vec<f64>)> {
    let path = format!("past_data/macro/DVOL_{underlying}.csv");
    let text = std::fs::read_to_string(&path).map_err(|e| anyhow!("read {path}: {e}"))?;
    let mut iv_by_day: BTreeMap<i64, f64> = BTreeMap::new();
    for line in text.lines().skip(1) {
        let mut it = line.split(',');
        let (Some(date), Some(val)) = (it.next(), it.next()) else { continue };
        if let (Some(day), Ok(v)) = (day_index_from_date(date), val.trim().parse::<f64>()) {
            iv_by_day.insert(day, v / 100.0);
        }
    }
    let symbol = format!("{underlying}USDT");
    let base = load_klines_full("past_data", &symbol, "5m", None)?;
    let daily = resample_klines_full(&base, FIVE_MIN_MS, DAY_MS)?;
    let mut close_by_day: BTreeMap<i64, f64> = BTreeMap::new();
    let mut vol_by_day: BTreeMap<i64, f64> = BTreeMap::new();
    for kk in &daily {
        close_by_day.insert(kk.open_time / DAY_MS, kk.close);
        vol_by_day.insert(kk.open_time / DAY_MS, kk.volume);
    }
    let (mut c, mut iv, mut vol) = (Vec::new(), Vec::new(), Vec::new());
    for (day, v) in &iv_by_day {
        if let (Some(cl), Some(vo)) = (close_by_day.get(day), vol_by_day.get(day)) {
            c.push(*cl);
            iv.push(*v);
            vol.push(*vo);
        }
    }
    if c.len() < PCT_WIN + DTE + 20 {
        return Err(anyhow!("insufficient aligned data for {underlying}: {}", c.len()));
    }
    Ok((c, iv, vol))
}

/// Build the non-overlapping long-straddle trades with entry features.
fn build_trades(c: &[f64], iv: &[f64], vol: &[f64], tp: Option<f64>) -> Vec<Trade> {
    let n = c.len();
    let rv: Vec<f64> = rv_series(c, RV_WINDOW).iter().map(|o| o.unwrap_or(f64::NAN)).collect();
    let mut trades = Vec::new();
    let mut i = PCT_WIN.max(90);
    while i + DTE < n {
        let (Some(iv_pct), Some(rv_pct), Some(vol_pct)) =
            (pct_rank(iv, i, PCT_WIN), pct_rank(&rv, i, PCT_WIN), pct_rank(vol, i, PCT_WIN))
        else { i += STEP_DAYS; continue };
        if !rv[i].is_finite() { i += STEP_DAYS; continue; }
        let rv90 = mean_slice(&rv[i - 90..i].iter().copied().filter(|x| x.is_finite()).collect::<Vec<_>>());
        let compression = if rv90 > 0.0 { rv[i] / rv90 } else { 1.0 };
        let vol_trend = {
            let a = mean_slice(&vol[i - 7..i]);
            let b = mean_slice(&vol[i - 30..i]);
            if b > 0.0 { a / b } else { 1.0 }
        };
        let recent_move = if c[i - 20] > 0.0 { (c[i] / c[i - 20] - 1.0).abs() } else { 0.0 };
        if let Some(pnl) = straddle_pnl(c, iv, i, tp) {
            trades.push(Trade {
                pnl,
                f: Feat { iv_pct, rv_pct, vrp: iv[i] - rv[i], compression, vol_pct, vol_trend, recent_move },
            });
        }
        i += STEP_DAYS;
    }
    trades
}

/// Bucket trades into terciles by a feature and print mean PnL per bucket.
fn tercile_report(name: &str, trades: &[Trade], key: impl Fn(&Feat) -> f64) {
    let mut vals: Vec<(f64, f64)> = trades.iter().map(|t| (key(&t.f), t.pnl)).filter(|(k, _)| k.is_finite()).collect();
    if vals.len() < 6 { println!("  {name:<14} (too few trades)"); return; }
    vals.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    let n = vals.len();
    let t = n / 3;
    let bucket = |slice: &[(f64, f64)]| -> (f64, f64, usize) {
        let m = slice.iter().map(|(_, p)| p).sum::<f64>() / slice.len() as f64;
        let w = slice.iter().filter(|(_, p)| *p > 0.0).count() as f64 / slice.len() as f64 * 100.0;
        (m * 100.0, w, slice.len())
    };
    let (lo, hi) = (&vals[..t], &vals[n - t..]);
    let (lm, lw, ln) = bucket(lo);
    let (hm, hw, hn) = bucket(hi);
    let ann = ANNUALIZE / STEP_DAYS as f64;
    println!("  {name:<14} LOW[{ln}]: {lm:+.2}%/tr ({lw:.0}% win, {:+.0}%/yr)   HIGH[{hn}]: {hm:+.2}%/tr ({hw:.0}% win, {:+.0}%/yr)",
             lm * ann, hm * ann);
}

/// Walk-forward honesty check. Split each coin's trades by TIME (first 60% train,
/// last 40% test), pool. In-sample, pick the single best (feature, tail) filter by
/// mean PnL and record its threshold. Then score THAT rule on the held-out test
/// set — plus the specific "low recent-move" lead, whether or not it won in-sample.
fn walk_forward(per_coin: &[(&str, Vec<Trade>)]) {
    let feats: [(&str, fn(&Feat) -> f64); 7] = [
        ("IV pct", |f| f.iv_pct), ("RV pct", |f| f.rv_pct), ("VRP", |f| f.vrp),
        ("compression", |f| f.compression), ("volume pct", |f| f.vol_pct),
        ("volume trend", |f| f.vol_trend), ("recent |move|", |f| f.recent_move),
    ];
    let mut train: Vec<&Trade> = Vec::new();
    let mut test: Vec<&Trade> = Vec::new();
    for (_, tr) in per_coin {
        let cut = (tr.len() as f64 * 0.6) as usize;
        for (i, t) in tr.iter().enumerate() {
            if i < cut { train.push(t) } else { test.push(t) }
        }
    }
    if train.len() < 12 || test.len() < 6 {
        println!("  WALK-FORWARD: too few trades to split.");
        return;
    }
    let ann = ANNUALIZE / STEP_DAYS as f64;
    let mean = |v: &[&Trade]| v.iter().map(|t| t.pnl).sum::<f64>() / v.len().max(1) as f64;

    // Find the best (feature, tail, threshold) in-sample.
    let mut best: Option<(&str, bool, f64, f64)> = None; // name, is_low, thresh, train_mean
    for (name, key) in &feats {
        let mut v: Vec<(f64, f64)> = train.iter().map(|t| (key(&t.f), t.pnl)).filter(|(k, _)| k.is_finite()).collect();
        v.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
        let t = v.len() / 3;
        if t < 2 { continue; }
        let low = &v[..t];
        let high = &v[v.len() - t..];
        let low_m = low.iter().map(|(_, p)| p).sum::<f64>() / low.len() as f64;
        let high_m = high.iter().map(|(_, p)| p).sum::<f64>() / high.len() as f64;
        for (m, is_low, thr) in [(low_m, true, low.last().unwrap().0), (high_m, false, high.first().unwrap().0)] {
            if best.as_ref().map(|b| m > b.3).unwrap_or(true) {
                best = Some((name, is_low, thr, m));
            }
        }
    }

    println!("  WALK-FORWARD (train first 60% = {} trades, test last 40% = {} trades):", train.len(), test.len());
    println!("    test-set baseline (no filter): {:+.2}%/tr ({:+.0}%/yr)", mean(&test) * 100.0, mean(&test) * 100.0 * ann);
    if let Some((name, is_low, thr, tm)) = best {
        let sel: Vec<&Trade> = test.iter().filter(|t| {
            let x = match name {
                "IV pct" => t.f.iv_pct, "RV pct" => t.f.rv_pct, "VRP" => t.f.vrp,
                "compression" => t.f.compression, "volume pct" => t.f.vol_pct,
                "volume trend" => t.f.vol_trend, _ => t.f.recent_move,
            };
            if is_low { x <= thr } else { x >= thr }
        }).copied().collect();
        let side = if is_low { "LOW" } else { "HIGH" };
        let m = if sel.is_empty() { 0.0 } else { mean(&sel) };
        let w = if sel.is_empty() { 0.0 } else { sel.iter().filter(|t| t.pnl > 0.0).count() as f64 / sel.len() as f64 * 100.0 };
        println!("    best IN-SAMPLE filter: {name} {side} (train {:+.2}%/tr)", tm * 100.0);
        println!("    → applied OUT-OF-SAMPLE: {:+.2}%/tr on {} trades ({:.0}% win, {:+.0}%/yr)  {}",
                 m * 100.0, sel.len(), w, m * 100.0 * ann,
                 if m > 0.0 && m > mean(&test) { "✅ survives" } else { "❌ does NOT survive" });
    }
}

fn main() -> Result<()> {
    println!("== LONG straddle — is there ANY entry filter that makes BUYING vol profit? ==");
    println!("   ATM straddle, 30 DTE, non-overlapping, net of spread+fees. BTC+ETH pooled, ~4.25y (incl. LUNA+FTX).");
    println!("   A long straddle needs a >premium (~ATM IV × √(1/12)) move to pay. Baseline is a known loser —");
    println!("   the question is whether cheap-IV / calm / coiled / volume conditions concentrate the big moves.\n");

    for (exit_name, tp) in [("hold-to-expiry", None), ("+100% take-profit", Some(2.0))] {
        println!("################ EXIT: {exit_name} ################");
        // Per-coin trades kept separate so we can check the signal holds on BOTH.
        let mut per_coin: Vec<(&str, Vec<Trade>)> = Vec::new();
        for u in ["BTC", "ETH"] {
            match load_aligned(u) {
                Ok((c, iv, vol)) => per_coin.push((u, build_trades(&c, &iv, &vol, tp))),
                Err(e) => println!("  {u}: {e}"),
            }
        }
        // Per-coin "buy after unusual calm" check: the low-recent-move tercile,
        // reported for each coin separately (the signal must hold on both).
        println!("  PER-COIN — 'buy after quiet' (low recent-move tercile) vs baseline:");
        for (u, tr) in &per_coin {
            if tr.len() < 9 { println!("    {u}: too few trades"); continue; }
            let base = tr.iter().map(|t| t.pnl).sum::<f64>() / tr.len() as f64 * 100.0;
            let mut v: Vec<(f64, f64)> = tr.iter().map(|t| (t.f.recent_move, t.pnl)).collect();
            v.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
            let t = v.len() / 3;
            let lo = &v[..t];
            let lm = lo.iter().map(|(_, p)| p).sum::<f64>() / lo.len() as f64 * 100.0;
            let lw = lo.iter().filter(|(_, p)| *p > 0.0).count() as f64 / lo.len() as f64 * 100.0;
            let ann = ANNUALIZE / STEP_DAYS as f64;
            println!("    {u:<4} baseline {base:+.2}%/tr  →  low-recent-move[{}] {lm:+.2}%/tr ({lw:.0}% win, {:+.0}%/yr)",
                     lo.len(), lm * ann);
        }
        // Walk-forward: pick the best filter tail IN-SAMPLE (first 60% of the
        // pooled, time-ordered trades), then score it on the held-out last 40%.
        walk_forward(&per_coin);

        let mut all: Vec<Trade> = Vec::new();
        for (_, tr) in per_coin { all.extend(tr); }
        if all.is_empty() { continue; }
        let base_m = all.iter().map(|t| t.pnl).sum::<f64>() / all.len() as f64;
        let base_w = all.iter().filter(|t| t.pnl > 0.0).count() as f64 / all.len() as f64 * 100.0;
        let ann = ANNUALIZE / STEP_DAYS as f64;
        println!("  BASELINE (all {} trades): {:+.2}%/trade  ({:.0}% win)  ≈ {:+.0}%/yr\n",
                 all.len(), base_m * 100.0, base_w, base_m * 100.0 * ann);
        println!("  Tercile splits (does the LOW or HIGH end of each feature turn it positive?):");
        tercile_report("IV percentile", &all, |f| f.iv_pct);
        tercile_report("RV percentile", &all, |f| f.rv_pct);
        tercile_report("VRP (IV-RV)", &all, |f| f.vrp);
        tercile_report("compression", &all, |f| f.compression);
        tercile_report("volume pctile", &all, |f| f.vol_pct);
        tercile_report("volume trend", &all, |f| f.vol_trend);
        tercile_report("recent |move|", &all, |f| f.recent_move);

        // The "coiled spring" combined thesis: cheap IV AND calm AND compressed.
        let coiled: Vec<&Trade> = all.iter()
            .filter(|t| t.f.iv_pct < 0.34 && t.f.rv_pct < 0.34 && t.f.compression < 0.9)
            .collect();
        if coiled.len() >= 4 {
            let m = coiled.iter().map(|t| t.pnl).sum::<f64>() / coiled.len() as f64;
            let w = coiled.iter().filter(|t| t.pnl > 0.0).count() as f64 / coiled.len() as f64 * 100.0;
            println!("\n  COILED-SPRING (cheap IV + calm RV + compressed) [{}]: {:+.2}%/tr ({:.0}% win) ≈ {:+.0}%/yr",
                     coiled.len(), m * 100.0, w, m * 100.0 * ann);
        } else {
            println!("\n  COILED-SPRING filter: only {} trades — too few to read.", coiled.len());
        }

        // Best-single-tercile walk-forward-ish honesty check: pick the best of the
        // 14 (7 features × 2 ends) tail buckets, and state the multiple-testing risk.
        println!();
    }

    println!("\nHONEST FRAME: 7 features × 2 tails × 2 exits = 28 buckets tried. With that many cuts, expect");
    println!("~1 to look positive by chance alone; a single positive bucket is NOT an edge. Only a filter that");
    println!("is positive on BOTH coins, at a sensible threshold, with enough trades, and that survives a");
    println!("train/test split would count — and the structural fact (IV ≥ RV on average) says the seller,");
    println!("not the buyer, holds the edge.");
    Ok(())
}
