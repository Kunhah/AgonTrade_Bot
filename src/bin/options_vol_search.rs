//! Search for profitable volatility-options configs (Volatility-Vibes-inspired),
//! each validated with the SAME anchored walk-forward discipline.
//!
//! Sweeps the levers that actually matter for a vol book and that the naked
//! short-strangle test ignored:
//!   * mode      — SELL vol when rich (z high), BUY vol when cheap (z low), or BOTH
//!   * structure — 25Δ strangle, ATM straddle, or 25Δ/10Δ iron condor (defined risk, caps the tail)
//!   * exit      — hold-to-expiry, take-profit at 50% of credit, or take50 + 200% stop
//!   * hedge     — daily delta-hedge on/off
//!
//! Conservative pricing: NO modelled skew (wing premium = 0). Short configs would
//! collect MORE with real skew; long configs pay more — so this is a hard floor
//! for the sellers. Real Deribit DVOL + perp closes (~2.7y), laddered weekly
//! entries, z-threshold tuned in-sample / scored OOS. Prints ALL configs ranked,
//! so you can see how many pass out of how many tried (multiple-comparisons honesty).
//!
//! Usage: cargo run --release --bin options_vol_search -- [BTC|ETH]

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

#[derive(Clone, Copy, PartialEq)]
enum Mode { Short, Long, Both }
#[derive(Clone, Copy)]
enum Structure { Strangle, Straddle, Condor }
#[derive(Clone, Copy, PartialEq)]
enum Exit { Hold, Take50, Take50Stop200 }

fn realized_vol_series(closes: &[f64], window: usize) -> Vec<Option<f64>> {
    let mut out = vec![None; closes.len()];
    let rets: Vec<f64> = closes
        .windows(2)
        .map(|w| if w[0] > 0.0 && w[1] > 0.0 { (w[1] / w[0]).ln() } else { 0.0 })
        .collect();
    for i in window..=rets.len() {
        let s = &rets[i - window..i];
        let m = s.iter().sum::<f64>() / window as f64;
        let v = s.iter().map(|r| (r - m).powi(2)).sum::<f64>() / (window as f64 - 1.0);
        out[i] = Some(v.sqrt() * ANNUALIZE.sqrt());
    }
    out
}

fn strike_for_delta(s: f64, t: f64, iv: f64, target: f64, is_call: bool) -> f64 {
    let mut best_k = s;
    let mut best = f64::INFINITY;
    let mut k = s * 0.30;
    while k <= s * 3.0 {
        let d = if is_call { call_delta(s, k, t, 0.0, iv) } else { put_delta(s, k, t, 0.0, iv) };
        if (d - target).abs() < best {
            best = (d - target).abs();
            best_k = k;
        }
        k += s * 0.0025;
    }
    best_k
}

struct Legs { kc: f64, kp: f64, kc2: Option<f64>, kp2: Option<f64>, count: f64 }

fn build_legs(structure: Structure, s: f64, t: f64, iv: f64) -> Legs {
    match structure {
        Structure::Strangle => Legs {
            kc: strike_for_delta(s, t, iv, 0.25, true),
            kp: strike_for_delta(s, t, iv, -0.25, false),
            kc2: None, kp2: None, count: 2.0,
        },
        Structure::Straddle => Legs { kc: s, kp: s, kc2: None, kp2: None, count: 2.0 },
        Structure::Condor => Legs {
            kc: strike_for_delta(s, t, iv, 0.25, true),
            kp: strike_for_delta(s, t, iv, -0.25, false),
            kc2: Some(strike_for_delta(s, t, iv, 0.10, true)),
            kp2: Some(strike_for_delta(s, t, iv, -0.10, false)),
            count: 4.0,
        },
    }
}

fn legs_value(l: &Legs, s: f64, t: f64, iv: f64) -> f64 {
    let mut v = bs_call(s, l.kc, t, 0.0, iv) + bs_put(s, l.kp, t, 0.0, iv);
    if let Some(k) = l.kc2 { v -= bs_call(s, k, t, 0.0, iv); }
    if let Some(k) = l.kp2 { v -= bs_put(s, k, t, 0.0, iv); }
    v
}

fn legs_delta(l: &Legs, s: f64, t: f64, iv: f64) -> f64 {
    let mut d = call_delta(s, l.kc, t, 0.0, iv) + put_delta(s, l.kp, t, 0.0, iv);
    if let Some(k) = l.kc2 { d -= call_delta(s, k, t, 0.0, iv); }
    if let Some(k) = l.kp2 { d -= put_delta(s, k, t, 0.0, iv); }
    d
}

fn legs_payoff(l: &Legs, st: f64) -> f64 {
    let mut p = (st - l.kc).max(0.0) + (l.kp - st).max(0.0);
    if let Some(k) = l.kc2 { p -= (st - k).max(0.0); }
    if let Some(k) = l.kp2 { p -= (k - st).max(0.0); }
    p
}

/// Simulate one trade; `dir` = -1 short the structure, +1 long. Returns P&L%.
fn simulate(closes: &[f64], iv: &[f64], i: usize, dir: f64, structure: Structure, exit: Exit, hedged: bool) -> Option<f64> {
    let s0 = closes[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let l = build_legs(structure, s0, t0, iv[i]);
    let credit = legs_value(&l, s0, t0, iv[i]); // structure value at entry (>0)
    if credit <= 0.0 {
        return None;
    }
    let mut hedge_pnl = 0.0;
    let mut realized: Option<f64> = None;
    for d in 0..DTE {
        let day = i + d;
        let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
        if hedged {
            let pos_delta = dir * legs_delta(&l, closes[day], t, iv[day]);
            hedge_pnl += -pos_delta * (closes[day + 1] - closes[day]);
        }
        let v = legs_value(&l, closes[day], t, iv[day]);
        // MTM of the position (excl hedge): short profits as value falls.
        let mtm = if dir < 0.0 { credit - v } else { v - credit };
        let do_exit = match exit {
            Exit::Hold => false,
            Exit::Take50 => mtm >= 0.5 * credit,
            Exit::Take50Stop200 => mtm >= 0.5 * credit || mtm <= -2.0 * credit,
        };
        if do_exit {
            realized = Some(mtm);
            break;
        }
    }
    let pnl_options = match realized {
        Some(m) => m,
        None => {
            let st = closes[i + DTE];
            let payoff = legs_payoff(&l, st);
            if dir < 0.0 { credit - payoff } else { payoff - credit }
        }
    };
    let fee = 2.0 * l.count * FEE_RATE * s0;
    Some((pnl_options + hedge_pnl - fee) / s0)
}

struct Row { z: f64, short: Option<f64>, long: Option<f64> }

fn taken(rows: &[Row], mode: Mode, tau: f64) -> Vec<f64> {
    let mut v = Vec::new();
    for r in rows {
        if matches!(mode, Mode::Short | Mode::Both) && r.z >= tau {
            if let Some(p) = r.short { v.push(p); }
        }
        if matches!(mode, Mode::Long | Mode::Both) && r.z <= -tau {
            if let Some(p) = r.long { v.push(p); }
        }
    }
    v
}

fn best_tau(rows: &[Row], mode: Mode) -> f64 {
    let mut bt = 1.5;
    let mut bo = f64::NEG_INFINITY;
    for &tau in Z_GRID {
        let s = taken(rows, mode, tau);
        if s.len() < MIN_TRAIN_TRADES { continue; }
        let m = s.iter().sum::<f64>() / s.len() as f64;
        if m > bo { bo = m; bt = tau; }
    }
    bt
}

fn walk_forward(rows: &[Row], mode: Mode) -> (usize, usize, f64, f64) {
    let m = rows.len();
    let t0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
    let fw = (m - t0) / N_OOS_FOLDS;
    if fw < 1 { return (0, 0, 0.0, 0.0); }
    let mut oos = Vec::new();
    let mut folds = 0;
    for f in 0..N_OOS_FOLDS {
        let a = t0 + f * fw;
        let b = if f == N_OOS_FOLDS - 1 { m } else { a + fw };
        let tau = best_tau(&rows[..a], mode);
        let o = taken(&rows[a..b], mode, tau);
        if !o.is_empty() && o.iter().sum::<f64>() / o.len() as f64 > 0.0 { folds += 1; }
        oos.extend(o);
    }
    let n = oos.len();
    let mean = if n > 0 { oos.iter().sum::<f64>() / n as f64 } else { 0.0 };
    let win = if n > 0 { oos.iter().filter(|p| **p > 0.0).count() as f64 / n as f64 * 100.0 } else { 0.0 };
    (folds, n, mean * 100.0, win)
}

#[tokio::main]
async fn main() -> Result<()> {
    let underlying = std::env::args().nth(1).map(|s| s.to_ascii_uppercase())
        .filter(|s| s == "BTC" || s == "ETH").unwrap_or_else(|| "BTC".to_string());

    let broker = DeribitBroker::new();
    let dvol = broker.fetch_dvol_history(&underlying, 1000).await?;
    let closes = broker.fetch_index_history(&underlying, 1000).await?;
    let n = dvol.len().min(closes.len());
    anyhow::ensure!(n > 120, "not enough history ({n})");
    let dvol = &dvol[dvol.len() - n..];
    let closes = &closes[closes.len() - n..];
    let iv: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();

    let rv = realized_vol_series(closes, RV_WINDOW);
    let mut tracker = VrpTracker::new(VRP_CAPACITY);
    let mut z = vec![None; n];
    for i in 0..n {
        if let Some(r) = rv[i] { z[i] = tracker.observe(iv[i], r).zscore; }
    }

    println!("== Volatility-options config search — {underlying} (~{:.1}y, no modelled skew) ==", n as f64 / 365.0);
    println!("Anchored 5-fold walk-forward; z tuned in-sample. PASS = majority of OOS folds profitable.\n");
    println!("{:<10}{:<11}{:<16}{:<8}{:<8}{:<8}{:<10}{:<7}", "mode", "structure", "exit", "hedge", "folds", "OOS_n", "mean%", "win%");
    println!("------------------------------------------------------------------------------------------");

    let warmup = RV_WINDOW + VRP_CAPACITY;
    let structures = [(Structure::Strangle, "strangle25"), (Structure::Straddle, "straddle"), (Structure::Condor, "condor25/10")];
    let exits = [(Exit::Hold, "hold"), (Exit::Take50, "take50"), (Exit::Take50Stop200, "take50+stop")];
    let modes = [(Mode::Short, "short"), (Mode::Long, "long"), (Mode::Both, "both")];

    let mut results: Vec<(String, usize, usize, f64, f64)> = Vec::new();
    for (st, st_name) in structures {
        for (ex, ex_name) in exits {
            for &hedged in &[true, false] {
                // Precompute per-entry short/long P&L for this structure+exit+hedge.
                let mut rows = Vec::new();
                let mut i = warmup;
                while i + DTE < n {
                    if let Some(zi) = z[i] {
                        rows.push(Row {
                            z: zi,
                            short: simulate(closes, &iv, i, -1.0, st, ex, hedged),
                            long: simulate(closes, &iv, i, 1.0, st, ex, hedged),
                        });
                    }
                    i += STEP_DAYS;
                }
                for (mode, mode_name) in modes {
                    let (folds, oos_n, mean, win) = walk_forward(&rows, mode);
                    let label = format!("{mode_name}|{st_name}|{ex_name}|{}", if hedged { "H" } else { "-" });
                    results.push((label, folds, oos_n, mean, win));
                    let _ = (st_name, ex_name);
                    let pass = if folds * 2 > N_OOS_FOLDS { "PASS" } else { "" };
                    println!("{:<10}{:<11}{:<16}{:<8}{:<8}{:<8}{:<10.3}{:<7.0}{pass}",
                        mode_name, st_name, ex_name, if hedged { "yes" } else { "no" },
                        format!("{folds}/{N_OOS_FOLDS}"), oos_n, mean, win);
                }
            }
        }
    }

    println!("------------------------------------------------------------------------------------------");
    // Rank: passing configs first, then by OOS mean.
    results.sort_by(|a, b| {
        let pa = (a.1 * 2 > N_OOS_FOLDS) as i32;
        let pb = (b.1 * 2 > N_OOS_FOLDS) as i32;
        pb.cmp(&pa).then(b.3.partial_cmp(&a.3).unwrap())
    });
    let n_pass = results.iter().filter(|r| r.1 * 2 > N_OOS_FOLDS).count();
    println!("\n{n_pass}/{} configs PASS (majority of OOS folds profitable). Top 6 by OOS mean:", results.len());
    for (label, folds, oos_n, mean, win) in results.iter().take(6) {
        println!("  {label:<34} folds={folds}/{N_OOS_FOLDS}  n={oos_n}  mean={mean:+.3}%  win={win:.0}%");
    }
    println!("\nReminder: {} configs tried — expect ~{:.0} to PASS by chance alone. Treat single passes\nwith suspicion; look for a CONSISTENT family (e.g. all condor+take50) passing.", results.len(), results.len() as f64 * 0.15);
    Ok(())
}
