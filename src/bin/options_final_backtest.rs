//! Test the FULL current live config, net of costs:
//!   put-skewed iron condor (sell 30Δ put / 20Δ call, buy 10Δ wings),
//!   z-gated entry, 30 DTE, 50% take-profit / 200% stop,
//!   skew-aware pricing (collect the richer wings), LIMIT-at-mid execution.
//! Real Deribit DVOL+perp closes (~2.7y), laddered weekly entries, anchored
//! 5-fold walk-forward (z tuned in-sample, scored OOS). Detailed per-fold output
//! for BTC + ETH. Usage: cargo run --release --bin options_final_backtest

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
const TAKE_PROFIT: f64 = 0.50;
const STOP_MULT: f64 = 2.0;
const OOS_YEARS: f64 = 1.5;
// Live config: put-skewed body, 10Δ wings.
const BODY_PUT_D: f64 = 0.30;
const BODY_CALL_D: f64 = 0.20;
const WING_D: f64 = 0.10;
// Skew model (the live system collects this): wings up to +5pts; puts +3pts richer.
const WING_MAX: f64 = 0.05;
const PUT_RR: f64 = 0.03;
// Bid/ask (full spread, fraction of premium, wider on wings); limit-at-mid pays ~30%.
const SPREAD_FRAC: f64 = 0.10;
const LIMIT_EXEC: f64 = 0.30;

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
fn dd(v: &[f64]) -> f64 {
    let (mut cum, mut peak, mut mx) = (0.0_f64, 0.0_f64, 0.0_f64);
    for x in v { cum += x; peak = peak.max(cum); mx = mx.max(peak - cum); }
    mx * 100.0
}

async fn run(broker: &DeribitBroker, u: &str) -> Result<()> {
    let dvol = broker.fetch_dvol_history(u, 1000).await?;
    let closes = broker.fetch_index_history(u, 1000).await?;
    let n = dvol.len().min(closes.len());
    let dvol = &dvol[dvol.len() - n..];
    let c = &closes[closes.len() - n..];
    let iv: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();
    let rv = rv_series(c, RV_WINDOW);
    let mut tr = VrpTracker::new(VRP_CAPACITY);
    let mut z = vec![None; n];
    for i in 0..n { if let Some(r) = rv[i] { z[i] = tr.observe(iv[i], r).zscore; } }

    let mut cands = Vec::new();
    let mut i = RV_WINDOW + VRP_CAPACITY;
    while i + DTE < n {
        if let Some(zi) = z[i] { if let Some(p) = sim(c, &iv, i) { cands.push(C { z: zi, pnl: p }); } }
        i += STEP_DAYS;
    }
    let m = cands.len();
    let t0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
    let fw = (m - t0) / N_OOS_FOLDS;

    println!("\n================ {u}  (~{:.1}y real data, NET of costs) ================", n as f64 / 365.0);
    println!("  {:<6}{:<8}{:<6}{:<10}{:<8}{:<9}", "fold", "tau*", "n", "mean%", "win%", "net%");
    let mut oos = Vec::new();
    let mut folds_ok = 0;
    for f in 0..N_OOS_FOLDS {
        let a = t0 + f * fw;
        let b = if f == N_OOS_FOLDS - 1 { m } else { a + fw };
        let tau = best_tau(&cands[..a].iter().collect::<Vec<_>>());
        let o = taken(&cands[a..b], tau);
        let (fn_, fm, fwn) = if o.is_empty() { (0, 0.0, 0.0) } else {
            let mean = o.iter().sum::<f64>() / o.len() as f64;
            let win = o.iter().filter(|x| **x > 0.0).count() as f64 / o.len() as f64 * 100.0;
            (o.len(), mean * 100.0, win)
        };
        if fn_ > 0 && fm > 0.0 { folds_ok += 1; }
        println!("  {:<6}{:<8.2}{:<6}{:<10.3}{:<8.0}{:<9.2}", f + 1, tau, fn_, fm, fwn, fm * fn_ as f64 / 100.0);
        oos.extend(o);
    }
    let n2 = oos.len();
    let mean = if n2 > 0 { oos.iter().sum::<f64>() / n2 as f64 } else { 0.0 };
    let sd = if n2 > 0 { (oos.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n2 as f64).sqrt() } else { 0.0 };
    let win = if n2 > 0 { oos.iter().filter(|x| **x > 0.0).count() as f64 / n2 as f64 * 100.0 } else { 0.0 };
    let ir = if sd > 0.0 { mean / sd } else { 0.0 };
    let ann = oos.iter().sum::<f64>() / OOS_YEARS * 100.0;
    let verdict = if folds_ok * 2 > N_OOS_FOLDS { "PASS" } else { "FAIL" };
    println!("  OOS: n={n2} mean={:+.3}%/trade win={win:.0}% info_ratio={ir:+.2} maxDD={:.1}% | folds {folds_ok}/{N_OOS_FOLDS} {verdict}", mean * 100.0, dd(&oos));
    println!("  → annualized NET ≈ {ann:+.1}% of notional/yr");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("== LIVE config, NET of costs: put-skewed condor (30Δp/20Δc/10Δ wings), z-gated, 30 DTE,");
    println!("   50% take-profit/200% stop, skew capture, LIMIT-at-mid execution ==");
    let broker = DeribitBroker::new();
    for u in ["BTC", "ETH"] { run(&broker, u).await?; }
    println!("\nCaveats: modelled skew (not historical), limit-at-mid assumes fills capture ~70% of spread");
    println!("(real limit orders may rest), n small, no vol-crash in the 2.7y window. Indicative.");
    Ok(())
}
