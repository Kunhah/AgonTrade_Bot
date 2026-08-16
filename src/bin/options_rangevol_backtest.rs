//! Does a RANGE-BASED realized-vol input (Parkinson / Garman-Klass) sharpen the
//! VRP signal vs close-to-close? Holds the live config fixed (short 25Δ/10Δ
//! condor, 30 DTE, 50% take-profit, unhedged) and ONLY varies how RV — and thus
//! the VRP z-score that gates entries — is computed. Anchored 5-fold walk-forward.
//!
//! Real Deribit OHLC + DVOL (~2.7y). Same caveats as the other backtests
//! (no skew/bid-ask, small sample). Usage: cargo run --release --bin options_rangevol_backtest

use anyhow::Result;
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::brokers::options::OptionsMarketData;
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
use epochalquant::trading::volatility::{garman_klass_vol, parkinson_vol};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};

const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const DTE: usize = 30;
const STEP_DAYS: usize = 7;
const FEE_RATE: f64 = 0.0003;
const ANNUALIZE: f64 = 365.0;
const Z_GRID: &[f64] = &[0.5, 1.0, 1.25, 1.5, 1.75, 2.0];
const MIN_TRAIN_TRADES: usize = 8;
const N_OOS_FOLDS: usize = 5;
const INITIAL_TRAIN_FRAC: f64 = 0.40;
const TAKE_PROFIT: f64 = 0.50;
const STOP_MULT: f64 = 2.0;
const OOS_YEARS: f64 = 1.5;

fn strike(s: f64, t: f64, iv: f64, target: f64, is_call: bool) -> f64 {
    let (mut bk, mut be, mut k) = (s, f64::INFINITY, s * 0.3);
    while k <= s * 3.0 {
        let d = if is_call { call_delta(s, k, t, 0.0, iv) } else { put_delta(s, k, t, 0.0, iv) };
        if (d - target).abs() < be { be = (d - target).abs(); bk = k; }
        k += s * 0.0025;
    }
    bk
}

/// Short iron condor + take-profit/stop, unhedged. Returns P&L%. (Independent of
/// the RV estimator — only the z-gating differs across methods.)
fn sim(closes: &[f64], iv: &[f64], i: usize) -> Option<f64> {
    let s0 = closes[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let (bc, bp) = (strike(s0, t0, iv[i], 0.25, true), strike(s0, t0, iv[i], -0.25, false));
    let (wc, wp) = (strike(s0, t0, iv[i], 0.10, true), strike(s0, t0, iv[i], -0.10, false));
    let value = |s: f64, t: f64, v: f64| {
        (bs_call(s, bc, t, 0.0, v) + bs_put(s, bp, t, 0.0, v)) - (bs_call(s, wc, t, 0.0, v) + bs_put(s, wp, t, 0.0, v))
    };
    let credit = value(s0, t0, iv[i]);
    if credit <= 0.0 { return None; }
    let mut realized = None;
    for d in 0..DTE {
        let day = i + d;
        let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
        let mtm = credit - value(closes[day], t, iv[day]);
        if mtm >= TAKE_PROFIT * credit || mtm <= -STOP_MULT * credit { realized = Some(mtm); break; }
    }
    let pnl = realized.unwrap_or_else(|| {
        let st = closes[i + DTE];
        let payoff = ((st - bc).max(0.0) + (bp - st).max(0.0)) - ((st - wc).max(0.0) + (wp - st).max(0.0));
        credit - payoff
    });
    Some((pnl - 2.0 * 4.0 * FEE_RATE * s0) / s0)
}

/// Trailing realized-vol series (annualized) by the chosen estimator. `None`
/// until the window is full.
fn rv_series(method: &str, o: &[f64], h: &[f64], l: &[f64], c: &[f64], w: usize) -> Vec<Option<f64>> {
    let n = c.len();
    let mut out = vec![None; n];
    for i in w..=n {
        let (oo, hh, ll, cc) = (&o[i - w..i], &h[i - w..i], &l[i - w..i], &c[i - w..i]);
        let rv = match method {
            "parkinson" => parkinson_vol(hh, ll, ANNUALIZE),
            "garman_klass" => garman_klass_vol(oo, hh, ll, cc, ANNUALIZE),
            _ => {
                // close-to-close
                let rets: Vec<f64> = cc.windows(2).filter(|x| x[0] > 0.0 && x[1] > 0.0).map(|x| (x[1] / x[0]).ln()).collect();
                if rets.len() < 2 { None } else {
                    let m = rets.iter().sum::<f64>() / rets.len() as f64;
                    let v = rets.iter().map(|r| (r - m).powi(2)).sum::<f64>() / (rets.len() as f64 - 1.0);
                    Some(v.sqrt() * ANNUALIZE.sqrt())
                }
            }
        };
        if i - 1 < n { out[i - 1] = rv; }
    }
    out
}

struct C { z: f64, pnl: f64 }
fn taken(c: &[C], tau: f64) -> Vec<f64> { c.iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect() }
fn best_tau(c: &[&C]) -> f64 {
    let (mut bt, mut bo) = (1.5, f64::NEG_INFINITY);
    for &tau in Z_GRID {
        let s: Vec<f64> = c.iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect();
        if s.len() < MIN_TRAIN_TRADES { continue; }
        let m = s.iter().sum::<f64>() / s.len() as f64;
        if m > bo { bo = m; bt = tau; }
    }
    bt
}
fn wf(c: &[C]) -> (usize, usize, f64, f64, f64) {
    let m = c.len();
    let t0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
    let fw = (m - t0) / N_OOS_FOLDS;
    if fw < 1 { return (0, 0, 0.0, 0.0, 0.0); }
    let mut oos = Vec::new();
    let mut folds = 0;
    for f in 0..N_OOS_FOLDS {
        let a = t0 + f * fw;
        let b = if f == N_OOS_FOLDS - 1 { m } else { a + fw };
        let tau = best_tau(&c[..a].iter().collect::<Vec<_>>());
        let o = taken(&c[a..b], tau);
        if !o.is_empty() && o.iter().sum::<f64>() / o.len() as f64 > 0.0 { folds += 1; }
        oos.extend(o);
    }
    let n = oos.len();
    let mean = if n > 0 { oos.iter().sum::<f64>() / n as f64 } else { 0.0 };
    let win = if n > 0 { oos.iter().filter(|x| **x > 0.0).count() as f64 / n as f64 * 100.0 } else { 0.0 };
    let ann = oos.iter().sum::<f64>() / OOS_YEARS;
    (folds, n, mean * 100.0, win, ann * 100.0)
}

async fn run(broker: &DeribitBroker, u: &str) -> Result<()> {
    let (o, h, l, c) = broker.fetch_ohlc_history(u, 1000).await?;
    let dvol = broker.fetch_dvol_history(u, 1000).await?;
    let n = c.len().min(dvol.len()).min(o.len()).min(h.len()).min(l.len());
    let (o, h, l, c) = (&o[o.len() - n..], &h[h.len() - n..], &l[l.len() - n..], &c[c.len() - n..]);
    let dvol = &dvol[dvol.len() - n..];
    let iv: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();

    println!("\n================ {u} (~{:.1}y real OHLC) ================", n as f64 / 365.0);
    println!("  {:<16}{:<8}{:<7}{:<10}{:<8}{:<10}", "RV estimator", "folds", "n", "mean%/tr", "win%", "ann%/y");
    for method in ["close-to-close", "parkinson", "garman_klass"] {
        let rv = rv_series(method, o, h, l, c, RV_WINDOW);
        let mut tr = VrpTracker::new(VRP_CAPACITY);
        let mut z = vec![None; n];
        for i in 0..n { if let Some(r) = rv[i] { z[i] = tr.observe(iv[i], r).zscore; } }
        let mut cands = Vec::new();
        let mut i = RV_WINDOW + VRP_CAPACITY;
        while i + DTE < n {
            if let Some(zi) = z[i] { if let Some(p) = sim(c, &iv, i) { cands.push(C { z: zi, pnl: p }); } }
            i += STEP_DAYS;
        }
        let (folds, nn, mean, win, ann) = wf(&cands);
        let v = if folds * 2 > N_OOS_FOLDS { "PASS" } else { "fail" };
        println!("  {:<16}{:<8}{:<7}{:<10.3}{:<8.0}{:<10.1}{v}", method, format!("{folds}/{N_OOS_FOLDS}"), nn, mean, win, ann);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("== RV estimator comparison (close-to-close vs Parkinson vs Garman-Klass) ==");
    println!("Live config fixed (short 25Δ/10Δ condor, 30 DTE, 50% take-profit, unhedged); only the RV→z signal changes.");
    let broker = DeribitBroker::new();
    for u in ["BTC", "ETH"] { run(&broker, u).await?; }
    println!("\n(Range estimators use the intrabar high-low; ~5-7x more efficient than close-to-close.)");
    Ok(())
}
