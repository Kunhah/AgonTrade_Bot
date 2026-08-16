//! Backtest of the CURRENT live config: short 25Δ/10Δ iron condor, z-gated
//! entry, 30 DTE, 50% take-profit + 200% stop. Real Deribit DVOL+perp closes,
//! laddered weekly entries, anchored walk-forward (z tuned in-sample, scored
//! OOS). Runs BTC + ETH, unhedged and delta-hedged, with per-fold detail.
//!
//! Same caveats as the other backtests (no skew, no bid/ask, ~2.7y, small n).
//!
//! Usage: cargo run --release --bin options_live_backtest

use anyhow::Result;
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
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
const BODY_DELTA: f64 = 0.25;
const WING_DELTA: f64 = 0.10;
const TAKE_PROFIT: f64 = 0.50; // 50% of credit
const STOP_MULT: f64 = 2.0; // 200% of credit

fn rv_series(closes: &[f64], w: usize) -> Vec<Option<f64>> {
    let mut out = vec![None; closes.len()];
    let rets: Vec<f64> = closes.windows(2)
        .map(|x| if x[0] > 0.0 && x[1] > 0.0 { (x[1] / x[0]).ln() } else { 0.0 }).collect();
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

/// Short iron condor with take-profit/stop. Returns P&L%.
fn sim_condor(closes: &[f64], iv: &[f64], i: usize, hedged: bool) -> Option<f64> {
    let s0 = closes[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let (bc, bp) = (strike(s0, t0, iv[i], BODY_DELTA, true), strike(s0, t0, iv[i], -BODY_DELTA, false));
    let (wc, wp) = (strike(s0, t0, iv[i], WING_DELTA, true), strike(s0, t0, iv[i], -WING_DELTA, false));
    let value = |s: f64, t: f64, v: f64| {
        (bs_call(s, bc, t, 0.0, v) + bs_put(s, bp, t, 0.0, v)) - (bs_call(s, wc, t, 0.0, v) + bs_put(s, wp, t, 0.0, v))
    };
    let delta = |s: f64, t: f64, v: f64| {
        (call_delta(s, bc, t, 0.0, v) + put_delta(s, bp, t, 0.0, v)) - (call_delta(s, wc, t, 0.0, v) + put_delta(s, wp, t, 0.0, v))
    };
    let credit = value(s0, t0, iv[i]);
    if credit <= 0.0 { return None; }
    let mut hedge_pnl = 0.0;
    let mut realized = None;
    for d in 0..DTE {
        let day = i + d;
        let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
        if hedged {
            // short structure: position delta = -structure delta; hedge flattens.
            let pos = -delta(closes[day], t, iv[day]);
            hedge_pnl += -pos * (closes[day + 1] - closes[day]);
        }
        let v = value(closes[day], t, iv[day]);
        let mtm = credit - v; // short profits as value falls
        if mtm >= TAKE_PROFIT * credit || mtm <= -STOP_MULT * credit {
            realized = Some(mtm);
            break;
        }
    }
    let pnl_opt = realized.unwrap_or_else(|| {
        let st = closes[i + DTE];
        let payoff = ((st - bc).max(0.0) + (bp - st).max(0.0)) - ((st - wc).max(0.0) + (wp - st).max(0.0));
        credit - payoff
    });
    let fee = 2.0 * 4.0 * FEE_RATE * s0; // 4 legs × 2 sides
    Some((pnl_opt + hedge_pnl - fee) / s0)
}

struct C { z: f64, pnl: f64 }

fn taken(c: &[C], tau: f64) -> Vec<f64> {
    c.iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect()
}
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
fn stats(v: &[f64]) -> (usize, f64, f64, f64, f64) {
    // n, mean%, win%, info_ratio, maxdd(% cumulative)
    let n = v.len();
    if n == 0 { return (0, 0.0, 0.0, 0.0, 0.0); }
    let m = v.iter().sum::<f64>() / n as f64;
    let sd = (v.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n as f64).sqrt();
    let win = v.iter().filter(|x| **x > 0.0).count() as f64 / n as f64 * 100.0;
    let (mut cum, mut peak, mut dd) = (0.0_f64, 0.0_f64, 0.0_f64);
    for x in v { cum += x; peak = peak.max(cum); dd = dd.max(peak - cum); }
    (n, m * 100.0, win, if sd > 0.0 { m / sd } else { 0.0 }, dd * 100.0)
}

async fn run_underlying(broker: &DeribitBroker, u: &str) -> Result<()> {
    let dvol = broker.fetch_dvol_history(u, 1000).await?;
    let closes = broker.fetch_index_history(u, 1000).await?;
    let n = dvol.len().min(closes.len());
    let dvol = &dvol[dvol.len() - n..];
    let closes = &closes[closes.len() - n..];
    let iv: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();
    let rv = rv_series(closes, RV_WINDOW);
    let mut tr = VrpTracker::new(VRP_CAPACITY);
    let mut z = vec![None; n];
    for i in 0..n { if let Some(r) = rv[i] { z[i] = tr.observe(iv[i], r).zscore; } }

    println!("\n================ {u}  (~{:.1}y real data) ================", n as f64 / 365.0);
    for hedged in [false, true] {
        let mut cands = Vec::new();
        let mut i = RV_WINDOW + VRP_CAPACITY;
        while i + DTE < n {
            if let Some(zi) = z[i] {
                if let Some(p) = sim_condor(closes, &iv, i, hedged) { cands.push(C { z: zi, pnl: p }); }
            }
            i += STEP_DAYS;
        }
        let m = cands.len();
        let t0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
        let fw = (m - t0) / N_OOS_FOLDS;
        println!("\n-- {} --", if hedged { "delta-hedged" } else { "unhedged" });
        println!("  {:<6}{:<8}{:<7}{:<9}{:<8}{:<9}", "fold", "tau*", "n", "mean%", "win%", "total%");
        let mut oos = Vec::new();
        let mut folds_ok = 0;
        for f in 0..N_OOS_FOLDS {
            let a = t0 + f * fw;
            let b = if f == N_OOS_FOLDS - 1 { m } else { a + fw };
            let tau = best_tau(&cands[..a].iter().collect::<Vec<_>>());
            let o = taken(&cands[a..b], tau);
            let (fn_, fm, fw_, _, _) = stats(&o);
            if fn_ > 0 && fm > 0.0 { folds_ok += 1; }
            println!("  {:<6}{:<8.2}{:<7}{:<9.3}{:<8.0}{:<9.2}", f + 1, tau, fn_, fm, fw_, fm * fn_ as f64 / 100.0);
            oos.extend(o);
        }
        let (an, am, aw, air, add) = stats(&oos);
        let verdict = if folds_ok * 2 > N_OOS_FOLDS { "PASS" } else { "FAIL" };
        println!("  OOS aggregate: n={an} mean={am:+.3}%/trade win={aw:.0}% info_ratio={air:+.2} maxDD={add:.1}% | folds {folds_ok}/{N_OOS_FOLDS} {verdict}");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("== LIVE CONFIG backtest: short 25Δ/10Δ iron condor, z-gated, 30 DTE, take-profit 50% / stop 200% ==");
    let broker = DeribitBroker::new();
    for u in ["BTC", "ETH"] {
        run_underlying(&broker, u).await?;
    }
    println!("\n(Modelled: no skew, no bid/ask, daily marks. Indicative, not a precise live return.)");
    Ok(())
}
