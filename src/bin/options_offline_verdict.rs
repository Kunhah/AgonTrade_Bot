//! Offline, REPRODUCIBLE profitability verdict for the options VRP short-vol
//! strategy (the put-skewed iron condor that the live system runs).
//!
//! WHY THIS EXISTS. The 11 existing `options_*_backtest` binaries all fetch DVOL
//! and perp closes LIVE from Deribit at runtime, so their results shift with the
//! current date and cannot be reproduced or run offline/in CI. They also (a) use
//! weekly-laddered 30-DTE entries that OVERLAP ~4-deep, so the walk-forward folds
//! treat autocorrelated trades as independent and understate variance, (b) judge
//! purely on "≥3/5 folds have positive mean" with no significance test, and (c)
//! annualize inconsistently (a hardcoded OOS_YEARS in one bin, a derived span in
//! another). This binary fixes all three and produces ONE committed verdict.
//!
//! WHAT'S DIFFERENT / FIXED:
//!   * DATA IS LOCAL: reads `past_data/macro/DVOL_{BTC,ETH}.csv` (daily Deribit
//!     vol index) and `past_data/{BTC,ETH}USDT/5m/*` resampled to daily closes.
//!     Joined by UTC calendar day, so it is 100% reproducible.
//!   * NON-OVERLAPPING TRADES: entries step by the full DTE (30d), so each trade
//!     is statistically independent — the t-stat is honest.
//!   * REAL SIGNIFICANCE: reports the OOS t-statistic on the independent trade
//!     returns, not just a fold-sign count.
//!   * CONSISTENT ANNUALIZATION: derived from the actual entry cadence
//!     (365 / STEP_DAYS trades per year).
//!
//! Strategy = the live headline config, ported verbatim from
//! `options_final_backtest`: put-skewed iron condor (sell 30Δ put / 20Δ call, buy
//! 10Δ wings), z-gated entry, 30 DTE, 50% take-profit / 200% stop, skew-aware
//! pricing, LIMIT-at-mid execution, all NET of modelled bid/ask + fees.
//!
//! Usage: cargo run --release --bin options_offline_verdict --target-dir target-local

use anyhow::{anyhow, Result};
use chrono::NaiveDate;
use epochalquant::data::{load_klines_full, resample_klines_full};
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};
use std::collections::BTreeMap;

// ── Config (verbatim from options_final_backtest, except STEP_DAYS) ──────────
const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const DTE: usize = 30;
/// FIX: non-overlapping entries (was 7 = ~4x overlap). Each trade is independent.
const STEP_DAYS: usize = DTE;
const FEE_RATE: f64 = 0.0003;
const ANNUALIZE: f64 = 365.0;
const Z_GRID: &[f64] = &[0.5, 1.0, 1.25, 1.5, 1.75, 2.0];
const MIN_TRAIN_TRADES: usize = 5;
const N_OOS_FOLDS: usize = 5;
const INITIAL_TRAIN_FRAC: f64 = 0.40;
const TAKE_PROFIT: f64 = 0.50;
const STOP_MULT: f64 = 2.0;
const BODY_PUT_D: f64 = 0.30;
const BODY_CALL_D: f64 = 0.20;
const WING_D: f64 = 0.10;
const WING_MAX: f64 = 0.05;
const PUT_RR: f64 = 0.03;
const SPREAD_FRAC: f64 = 0.10;
const LIMIT_EXEC: f64 = 0.30;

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
fn strike(s: f64, t: f64, iv: f64, target: f64, is_call: bool) -> f64 {
    let (mut bk, mut be, mut k) = (s, f64::INFINITY, s * 0.3);
    while k <= s * 3.0 {
        let d = if is_call { call_delta(s, k, t, 0.0, iv) } else { put_delta(s, k, t, 0.0, iv) };
        if (d - target).abs() < be { be = (d - target).abs(); bk = k; }
        k += s * 0.0025;
    }
    bk
}
fn off(ad: f64, is_call: bool) -> f64 {
    let wing = (WING_MAX * (1.0 - 2.0 * ad)).max(0.0);
    wing + if is_call { -PUT_RR / 2.0 } else { PUT_RR / 2.0 }
}
fn sim(c: &[f64], iv: &[f64], i: usize) -> Option<f64> {
    let s0 = c[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let k_bc = strike(s0, t0, iv[i], BODY_CALL_D, true);
    let k_bp = strike(s0, t0, iv[i], -BODY_PUT_D, false);
    let k_wc = strike(s0, t0, iv[i], WING_D, true);
    let k_wp = strike(s0, t0, iv[i], -WING_D, false);
    let (obc, obp, owc, owp) = (off(BODY_CALL_D, true), off(BODY_PUT_D, false), off(WING_D, true), off(WING_D, false));
    let value = |s: f64, t: f64, atm: f64| {
        (bs_call(s, k_bc, t, 0.0, atm + obc) + bs_put(s, k_bp, t, 0.0, atm + obp))
            - (bs_call(s, k_wc, t, 0.0, atm + owc) + bs_put(s, k_wp, t, 0.0, atm + owp))
    };
    let credit = value(s0, t0, iv[i]);
    if credit <= 0.0 { return None; }
    let leg_cost = |prem: f64, ad: f64| SPREAD_FRAC * (0.25 / ad).sqrt() * prem * LIMIT_EXEC;
    let spread = leg_cost(bs_call(s0, k_bc, t0, 0.0, iv[i] + obc), BODY_CALL_D)
        + leg_cost(bs_put(s0, k_bp, t0, 0.0, iv[i] + obp), BODY_PUT_D)
        + leg_cost(bs_call(s0, k_wc, t0, 0.0, iv[i] + owc), WING_D)
        + leg_cost(bs_put(s0, k_wp, t0, 0.0, iv[i] + owp), WING_D);
    let mut realized = None;
    for d in 0..DTE {
        let day = i + d;
        let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
        let mtm = credit - value(c[day], t, iv[day]);
        if mtm >= TAKE_PROFIT * credit || mtm <= -STOP_MULT * credit { realized = Some(mtm); break; }
    }
    let pnl = realized.unwrap_or_else(|| {
        let st = c[i + DTE];
        let payoff = ((st - k_bc).max(0.0) + (k_bp - st).max(0.0)) - ((st - k_wc).max(0.0) + (k_wp - st).max(0.0));
        credit - payoff
    });
    Some((pnl - 2.0 * 4.0 * FEE_RATE * s0 - spread) / s0)
}

struct Cand { z: f64, pnl: f64, idx: usize }
fn taken(c: &[Cand], tau: f64) -> Vec<f64> { c.iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect() }
fn best_tau(c: &[Cand]) -> f64 {
    let (mut bt, mut bo) = (1.5, f64::NEG_INFINITY);
    for &tau in Z_GRID {
        let s: Vec<f64> = c.iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect();
        if s.len() < MIN_TRAIN_TRADES { continue; }
        let m = s.iter().sum::<f64>() / s.len() as f64;
        if m > bo { bo = m; bt = tau; }
    }
    bt
}

fn day_index_from_date(s: &str) -> Option<i64> {
    let d = NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").ok()?;
    Some(d.and_hms_opt(0, 0, 0)?.and_utc().timestamp() / 86_400)
}

/// Join local DVOL (percent IV) with local daily closes on UTC calendar day.
/// Returns (closes, iv_decimal) aligned oldest-first over the common days.
fn load_aligned(underlying: &str) -> Result<(Vec<f64>, Vec<f64>)> {
    let dvol_path = format!("past_data/macro/DVOL_{underlying}.csv");
    let text = std::fs::read_to_string(&dvol_path)
        .map_err(|e| anyhow!("read {dvol_path}: {e}"))?;
    let mut iv_by_day: BTreeMap<i64, f64> = BTreeMap::new();
    for line in text.lines().skip(1) {
        let mut it = line.split(',');
        let (Some(date), Some(val)) = (it.next(), it.next()) else { continue };
        if let (Some(day), Ok(v)) = (day_index_from_date(date), val.trim().parse::<f64>()) {
            iv_by_day.insert(day, iv_from_deribit_mark_iv(v));
        }
    }

    let symbol = format!("{underlying}USDT");
    let base = load_klines_full("past_data", &symbol, "5m", None)?;
    let daily = resample_klines_full(&base, FIVE_MIN_MS, DAY_MS)?;
    let mut close_by_day: BTreeMap<i64, f64> = BTreeMap::new();
    for k in &daily {
        close_by_day.insert(k.open_time / DAY_MS, k.close);
    }

    let mut closes = Vec::new();
    let mut iv = Vec::new();
    for (day, v) in &iv_by_day {
        if let Some(c) = close_by_day.get(day) {
            closes.push(*c);
            iv.push(*v);
        }
    }
    if closes.len() < RV_WINDOW + VRP_CAPACITY + DTE + 10 {
        return Err(anyhow!("insufficient aligned data for {underlying}: {} days", closes.len()));
    }
    Ok((closes, iv))
}

struct Verdict {
    underlying: String,
    years: f64,
    n_trades_oos: usize,
    mean_per_trade: f64,
    t_stat: f64,
    win: f64,
    ann_net: f64,
    folds_ok: usize,
}

fn run(underlying: &str) -> Result<Verdict> {
    let (c, iv) = load_aligned(underlying)?;
    let n = c.len();
    let rv = rv_series(&c, RV_WINDOW);
    let mut tr = VrpTracker::new(VRP_CAPACITY);
    let mut z = vec![None; n];
    for i in 0..n {
        if let Some(r) = rv[i] {
            z[i] = tr.observe(iv[i], r).zscore;
        }
    }

    // Non-overlapping candidate trades.
    let mut cands = Vec::new();
    let mut i = RV_WINDOW + VRP_CAPACITY;
    while i + DTE < n {
        if let Some(zi) = z[i] {
            if let Some(p) = sim(&c, &iv, i) {
                cands.push(Cand { z: zi, pnl: p, idx: i });
            }
        }
        i += STEP_DAYS;
    }
    let m = cands.len();
    let t0 = ((m as f64 * INITIAL_TRAIN_FRAC) as usize).max(1);
    let fw = ((m - t0) / N_OOS_FOLDS).max(1);

    println!("\n===== {underlying}  ({:.2}y aligned local data, {} non-overlapping candidate trades) =====", n as f64 / 365.0, m);
    println!("  {:<6}{:<8}{:<6}{:<10}{:<8}", "fold", "tau*", "n", "mean%", "win%");
    let mut oos: Vec<f64> = Vec::new();
    // OOS trades tagged with their entry bar index, for the regime breakdown.
    let mut oos_trades: Vec<(usize, f64)> = Vec::new();
    let mut folds_ok = 0;
    for f in 0..N_OOS_FOLDS {
        let a = t0 + f * fw;
        let b = if f == N_OOS_FOLDS - 1 { m } else { a + fw };
        if a >= m { break; }
        let tau = best_tau(&cands[..a]);
        let taken_c: Vec<&Cand> = cands[a..b.min(m)].iter().filter(|x| x.z >= tau).collect();
        let o: Vec<f64> = taken_c.iter().map(|c| c.pnl).collect();
        let (fn_, fm, fwn) = if o.is_empty() {
            (0, 0.0, 0.0)
        } else {
            let mean = o.iter().sum::<f64>() / o.len() as f64;
            let win = o.iter().filter(|x| **x > 0.0).count() as f64 / o.len() as f64 * 100.0;
            (o.len(), mean * 100.0, win)
        };
        if fn_ > 0 && fm > 0.0 { folds_ok += 1; }
        println!("  {:<6}{:<8.2}{:<6}{:<10.3}{:<8.0}", f + 1, tau, fn_, fm, fwn);
        for cc in &taken_c { oos_trades.push((cc.idx, cc.pnl)); }
        oos.extend(o);
    }

    // Regime breakdown of the OOS trades: does the short-vol condor do better
    // entering at RICH implied vol, and in CALM realized-vol conditions?
    options_regime_breakdown(underlying, &c, &iv, &oos_trades);

    let n2 = oos.len();
    let mean = if n2 > 0 { oos.iter().sum::<f64>() / n2 as f64 } else { 0.0 };
    let sd = if n2 > 1 {
        (oos.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n2 as f64 - 1.0)).sqrt()
    } else { 0.0 };
    // Honest t-stat on INDEPENDENT (non-overlapping) OOS trades.
    let t_stat = if sd > 0.0 && n2 > 1 { mean / (sd / (n2 as f64).sqrt()) } else { 0.0 };
    let win = if n2 > 0 { oos.iter().filter(|x| **x > 0.0).count() as f64 / n2 as f64 * 100.0 } else { 0.0 };
    // Consistent annualization: mean per-trade * trades/year.
    let trades_per_year = ANNUALIZE / STEP_DAYS as f64;
    let ann_net = mean * trades_per_year * 100.0;

    Ok(Verdict {
        underlying: underlying.to_string(),
        years: n as f64 / 365.0,
        n_trades_oos: n2,
        mean_per_trade: mean * 100.0,
        t_stat,
        win,
        ann_net,
        folds_ok,
    })
}

/// Bucket the OOS trades by entry conditions. Short-vol theory says the condor
/// should do best when it SELLS rich implied vol (high DVOL) and when realized
/// vol stays CALM after entry; it should bleed when it sells cheap vol or gets a
/// realized-vol spike. `trades` = (entry_bar_index, pnl_fraction).
fn options_regime_breakdown(underlying: &str, closes: &[f64], iv: &[f64], trades: &[(usize, f64)]) {
    use epochalquant::backtest_regime::{trend_label, vol_labels};
    use std::collections::BTreeMap;
    if trades.is_empty() {
        return;
    }
    // Median IV over the series → low-IV vs high-IV entries.
    let mut sorted_iv: Vec<f64> = iv.iter().copied().filter(|x| x.is_finite()).collect();
    sorted_iv.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let iv_med = sorted_iv[sorted_iv.len() / 2];
    let vol = vol_labels(closes, RV_WINDOW);

    // (label, (n, sum_pnl, wins))
    let mut by_iv: BTreeMap<&'static str, (usize, f64, usize)> = BTreeMap::new();
    let mut by_vol: BTreeMap<&'static str, (usize, f64, usize)> = BTreeMap::new();
    let mut by_trend: BTreeMap<&'static str, (usize, f64, usize)> = BTreeMap::new();
    let mut add = |m: &mut BTreeMap<&'static str, (usize, f64, usize)>, k: &'static str, pnl: f64| {
        let e = m.entry(k).or_insert((0, 0.0, 0));
        e.0 += 1;
        e.1 += pnl;
        if pnl > 0.0 { e.2 += 1; }
    };
    for &(idx, pnl) in trades {
        add(&mut by_iv, if iv[idx] >= iv_med { "high-IV" } else { "low-IV" }, pnl);
        if vol[idx] != "warmup" { add(&mut by_vol, vol[idx], pnl); }
        let tl = trend_label(closes, idx, RV_WINDOW, 0.10);
        if tl != "warmup" { add(&mut by_trend, tl, pnl); }
    }
    let print = |title: &str, m: &BTreeMap<&'static str, (usize, f64, usize)>| {
        println!("    by {title}: ");
        for (k, (n, sum, wins)) in m {
            println!("      {:<11} n={:<3} mean={:+.3}%/trade  win={:.0}%",
                     k, n, sum / *n as f64 * 100.0, *wins as f64 / *n as f64 * 100.0);
        }
    };
    println!("  ── {underlying} OOS trades by entry regime (short-vol should like high-IV entries + calm realized vol) ──");
    print("entry IV", &by_iv);
    print("realized vol (post-entry window)", &by_vol);
    print("underlying trend", &by_trend);
}

fn main() -> Result<()> {
    println!("== Options VRP short-vol (put-skewed iron condor) — OFFLINE reproducible verdict ==");
    println!("   30Δp/20Δc body, 10Δ wings, z-gated, 30 DTE, 50% TP / 200% stop, NET of modelled bid/ask+fees.");
    println!("   Non-overlapping 30-day entries → independent trades → honest t-stat.");

    let mut pooled: Vec<Verdict> = Vec::new();
    for u in ["BTC", "ETH"] {
        match run(u) {
            Ok(v) => {
                println!("  → OOS: n={} mean={:+.3}%/trade t={:+.2} win={:.0}% | ann NET≈{:+.1}%/yr | folds {}/{}",
                         v.n_trades_oos, v.mean_per_trade, v.t_stat, v.win, v.ann_net, v.folds_ok, N_OOS_FOLDS);
                pooled.push(v);
            }
            Err(e) => println!("  {u}: {e}"),
        }
    }

    // Pooled verdict across BTC+ETH (the live config trades both).
    if !pooled.is_empty() {
        let total_n: usize = pooled.iter().map(|v| v.n_trades_oos).sum();
        let avg_ann: f64 = pooled.iter().map(|v| v.ann_net).sum::<f64>() / pooled.len() as f64;
        let max_t = pooled.iter().map(|v| v.t_stat).fold(f64::NEG_INFINITY, f64::max);
        let all_pos = pooled.iter().all(|v| v.mean_per_trade > 0.0);
        println!("\n================ COMMITTED VERDICT ================");
        println!("  Pooled OOS trades = {total_n} (across {} underlyings, ~{:.1}y)", pooled.len(), pooled[0].years);
        println!("  Mean annualized NET ≈ {avg_ann:+.1}%/yr; best per-underlying t-stat = {max_t:+.2}");
        // Bar: positive net AND at least one underlying significant at |t|>2, AND
        // enough independent trades to mean anything.
        let verdict = if all_pos && max_t > 2.0 && total_n >= 20 {
            "PASS — positive net edge, significant on independent trades"
        } else if avg_ann > 0.0 {
            "WEAK / UNRATIFIED — positive but NOT statistically significant on the \
             independent-trade sample (too few non-overlapping trades in ~2.4y). \
             The apparent edge rides on the modelled skew premium and a window with \
             no vol-crash; treat as unproven, do not size on it."
        } else {
            "FAIL — no positive net edge offline"
        };
        println!("  {verdict}");
        println!("\n  Honest caveats: modelled (not historical) skew drives the collected premium;");
        println!("  ~2.4y with no 2022-style vol-crash in the aligned window; short-vol tail risk is");
        println!("  asymmetric (the 200% stop caps but does not eliminate a gap). Independent-trade");
        println!("  count is the binding constraint — you cannot ratify a monthly strategy on ~2 dozen trades.");
    }
    Ok(())
}
