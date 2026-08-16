//! Test the live config ACROSS REGIMES, including the 2022 bear (LUNA/FTX vol
//! spikes) — the test the 2.7y bull-ish sample couldn't do.
//!
//! Pulls the FULL Deribit DVOL history (paginated back to ~2021 inception) +
//! perp OHLC, runs the live config (put-skew condor, 30 DTE, 50% take-profit /
//! 200% stop, skew capture, limit-at-mid cost), and reports:
//!   * full-history anchored walk-forward (the headline)
//!   * P&L bucketed by REGIME (the realized 30d spot move while the trade was on)
//!   * P&L by calendar year (so 2022's bear is visible)
//!   * the single worst trade (does a vol spike blow through the wings?)
//!
//! Usage: cargo run --release --bin options_regime_backtest

use std::collections::BTreeMap;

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
const BODY_PUT_D: f64 = 0.30;
const BODY_CALL_D: f64 = 0.20;
const WING_D: f64 = 0.10;
const WING_MAX: f64 = 0.05;
const PUT_RR: f64 = 0.03;
const SPREAD_FRAC: f64 = 0.10;
const LIMIT_EXEC: f64 = 0.30;
const DAY: i64 = 86_400_000;
const REGIME_BAND: f64 = 0.08; // ±8% 30d move = the bull/bear cut
const REGIME_Z: f64 = 1.0; // fixed entry gate for the regime/calendar breakdown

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
    (WING_MAX * (1.0 - 2.0 * ad)).max(0.0) + if is_call { -PUT_RR / 2.0 } else { PUT_RR / 2.0 }
}
fn sim(c: &[f64], iv: &[f64], i: usize) -> Option<f64> {
    let s0 = c[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let kbc = strike(s0, t0, iv[i], BODY_CALL_D, true);
    let kbp = strike(s0, t0, iv[i], -BODY_PUT_D, false);
    let kwc = strike(s0, t0, iv[i], WING_D, true);
    let kwp = strike(s0, t0, iv[i], -WING_D, false);
    let (obc, obp, owc, owp) = (off(BODY_CALL_D, true), off(BODY_PUT_D, false), off(WING_D, true), off(WING_D, false));
    let value = |s: f64, t: f64, atm: f64| {
        (bs_call(s, kbc, t, 0.0, atm + obc) + bs_put(s, kbp, t, 0.0, atm + obp))
            - (bs_call(s, kwc, t, 0.0, atm + owc) + bs_put(s, kwp, t, 0.0, atm + owp))
    };
    let credit = value(s0, t0, iv[i]);
    if credit <= 0.0 { return None; }
    let lc = |p: f64, ad: f64| SPREAD_FRAC * (0.25 / ad).sqrt() * p * LIMIT_EXEC;
    let spread = lc(bs_call(s0, kbc, t0, 0.0, iv[i] + obc), BODY_CALL_D) + lc(bs_put(s0, kbp, t0, 0.0, iv[i] + obp), BODY_PUT_D)
        + lc(bs_call(s0, kwc, t0, 0.0, iv[i] + owc), WING_D) + lc(bs_put(s0, kwp, t0, 0.0, iv[i] + owp), WING_D);
    let mut realized = None;
    for d in 0..DTE {
        let day = i + d;
        let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
        let mtm = credit - value(c[day], t, iv[day]);
        if mtm >= TAKE_PROFIT * credit || mtm <= -STOP_MULT * credit { realized = Some(mtm); break; }
    }
    let pnl = realized.unwrap_or_else(|| {
        let st = c[i + DTE];
        let payoff = ((st - kbc).max(0.0) + (kbp - st).max(0.0)) - ((st - kwc).max(0.0) + (kwp - st).max(0.0));
        credit - payoff
    });
    Some((pnl - 2.0 * 4.0 * FEE_RATE * s0 - spread) / s0)
}

async fn full_history(broker: &DeribitBroker, u: &str) -> Result<(Vec<i64>, Vec<f64>, Vec<f64>)> {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
    let mut dvol: BTreeMap<i64, f64> = BTreeMap::new();
    let mut close: BTreeMap<i64, f64> = BTreeMap::new();
    let mut end = now;
    for _ in 0..8 {
        let start = end - 1000 * DAY;
        let dv = broker.fetch_dvol_range(u, start, end).await?;
        // DVOL is the binding constraint (perp prices go back much further); stop
        // once we're before DVOL inception (~2021-03) so we don't fetch forever.
        if dv.is_empty() { break; }
        let oh = broker.fetch_ohlc_range(u, start, end).await?;
        let earliest = dv.iter().map(|(t, _)| *t)
            .chain(oh.iter().map(|(t, _, _, _, _)| *t))
            .min()
            .unwrap_or(end);
        // Key by DAY bucket — DVOL and OHLC anchor at slightly different times,
        // so exact-ms intersection is empty; flooring to the day fixes it.
        for (t, v) in dv { dvol.insert(t / DAY, v); }
        for (t, _, _, _, c) in oh { close.insert(t / DAY, c); }
        if earliest >= end - DAY { break; }
        end = earliest - DAY;
    }
    let mut ts = Vec::new();
    let mut iv = Vec::new();
    let mut cl = Vec::new();
    for (day, dv) in &dvol {
        if let Some(c) = close.get(day) {
            ts.push(day * DAY);
            iv.push(iv_from_deribit_mark_iv(*dv));
            cl.push(*c);
        }
    }
    Ok((ts, iv, cl))
}

struct Trade { z: f64, pnl: f64, ret30: f64, year: i32 }

fn year_of(ms: i64) -> i32 {
    // ms → civil year (Howard Hinnant).
    let days = ms / DAY + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let doe = days - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    (if mp < 10 { y } else { y + 1 }) as i32
}

fn agg(v: &[f64]) -> (usize, f64, f64) {
    let n = v.len();
    if n == 0 { return (0, 0.0, 0.0); }
    let m = v.iter().sum::<f64>() / n as f64 * 100.0;
    let win = v.iter().filter(|x| **x > 0.0).count() as f64 / n as f64 * 100.0;
    (n, m, win)
}
fn best_tau(c: &[&Trade]) -> f64 {
    let (mut bt, mut bo) = (1.5, f64::NEG_INFINITY);
    for &tau in Z_GRID {
        let s: Vec<f64> = c.iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect();
        if s.len() < MIN_TRAIN_TRADES { continue; }
        let m = s.iter().sum::<f64>() / s.len() as f64;
        if m > bo { bo = m; bt = tau; }
    }
    bt
}

async fn run(broker: &DeribitBroker, u: &str) -> Result<()> {
    let (ts, iv, c) = full_history(broker, u).await?;
    let n = ts.len();
    if n < 200 { println!("{u}: only {n} aligned days"); return Ok(()); }
    let rv = rv_series(&c, RV_WINDOW);
    let mut tr = VrpTracker::new(VRP_CAPACITY);
    let mut z = vec![None; n];
    for i in 0..n { if let Some(r) = rv[i] { z[i] = tr.observe(iv[i], r).zscore; } }

    let mut trades = Vec::new();
    let mut i = RV_WINDOW + VRP_CAPACITY;
    while i + DTE < n {
        if let Some(zi) = z[i] {
            if let Some(p) = sim(&c, &iv, i) {
                trades.push(Trade { z: zi, pnl: p, ret30: c[i + DTE] / c[i] - 1.0, year: year_of(ts[i]) });
            }
        }
        i += STEP_DAYS;
    }
    let span_y = (ts[n - 1] - ts[0]) as f64 / (365.0 * DAY as f64);
    println!("\n================ {u}: {n} days ~{span_y:.1}y ({}..{}) ================", year_of(ts[0]), year_of(ts[n - 1]));

    // Full-history anchored walk-forward (tuned z).
    let m = trades.len();
    let t0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
    let fw = (m - t0).max(N_OOS_FOLDS) / N_OOS_FOLDS;
    let mut oos = Vec::new();
    let mut folds_ok = 0;
    for f in 0..N_OOS_FOLDS {
        let a = t0 + f * fw;
        let b = if f == N_OOS_FOLDS - 1 { m } else { (a + fw).min(m) };
        if a >= m { break; }
        let tau = best_tau(&trades[..a].iter().collect::<Vec<_>>());
        let o: Vec<f64> = trades[a..b].iter().filter(|x| x.z >= tau).map(|x| x.pnl).collect();
        if !o.is_empty() && o.iter().sum::<f64>() / o.len() as f64 > 0.0 { folds_ok += 1; }
        oos.extend(o);
    }
    let (on, om, ow) = agg(&oos);
    let oos_y = (oos.len() as f64 * STEP_DAYS as f64 / 365.0).max(0.5);
    let ann = oos.iter().sum::<f64>() / oos_y * 100.0;
    println!("  WALK-FORWARD (full history): n={on} mean={om:+.3}%/tr win={ow:.0}% folds {folds_ok}/{N_OOS_FOLDS} {} | ann≈{ann:+.1}%/yr",
        if folds_ok * 2 > N_OOS_FOLDS { "PASS" } else { "FAIL" });

    // Regime breakdown (fixed z gate so each bucket has trades).
    let gated: Vec<&Trade> = trades.iter().filter(|t| t.z >= REGIME_Z).collect();
    let bull: Vec<f64> = gated.iter().filter(|t| t.ret30 > REGIME_BAND).map(|t| t.pnl).collect();
    let bear: Vec<f64> = gated.iter().filter(|t| t.ret30 < -REGIME_BAND).map(|t| t.pnl).collect();
    let flat: Vec<f64> = gated.iter().filter(|t| t.ret30.abs() <= REGIME_BAND).map(|t| t.pnl).collect();
    println!("  BY REGIME (z≥{REGIME_Z}, 30d spot move):");
    for (name, v) in [("BULL (>+8%)", &bull), ("BEAR (<−8%)", &bear), ("FLAT (±8%)", &flat)] {
        let (gn, gm, gw) = agg(v);
        println!("    {name:<14} n={gn:<4} mean={gm:+.3}%/tr win={gw:.0}% total={:+.1}%", gm * gn as f64 / 100.0);
    }

    // Calendar year.
    println!("  BY YEAR (z≥{REGIME_Z}):");
    let years: BTreeMap<i32, Vec<f64>> = {
        let mut map: BTreeMap<i32, Vec<f64>> = BTreeMap::new();
        for t in &gated { map.entry(t.year).or_default().push(t.pnl); }
        map
    };
    for (y, v) in &years {
        let (gn, gm, gw) = agg(v);
        println!("    {y}: n={gn:<4} mean={gm:+.3}%/tr win={gw:.0}% total={:+.1}%", gm * gn as f64 / 100.0);
    }

    let worst = trades.iter().map(|t| t.pnl).fold(f64::INFINITY, f64::min);
    println!("  worst single trade: {:+.2}% of notional (defined-risk wings cap the tail)", worst * 100.0);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("== Regime test: live put-skew condor config across the FULL Deribit history (incl. 2022 bear) ==");
    let broker = DeribitBroker::new();
    for u in ["BTC", "ETH"] {
        if let Err(e) = run(&broker, u).await { println!("{u}: {e}"); }
    }
    println!("\nShort vol SHOULD shine in FLAT and survive BEAR (the wings cap it); BULL is where it lags hold.");
    Ok(())
}
