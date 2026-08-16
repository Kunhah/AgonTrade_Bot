//! Skew-AWARE walk-forward of the 25Δ VRP short strangle — the deciding test.
//!
//! The plain backtest priced both legs off the single ATM DVOL, ignoring skew.
//! A real short-strangle seller collects the WING premium: 25Δ options trade
//! ABOVE ATM IV, which is money in the seller's pocket the ATM-priced test
//! missed. Deribit's public API gives no multi-year per-strike IV history, so we
//! MODEL the smile with a wing premium `W` (25Δ IV = ATM + W) and SWEEP it
//! (0 → 8 vol points). If the edge only survives under generous skew, that is
//! itself the verdict.
//!
//! Everything else matches `options_vrp_walkforward`: real DVOL+perp closes,
//! laddered weekly entries, daily delta-hedge, anchored 5-fold WF with the
//! z-threshold tuned in-sample and scored OUT-OF-SAMPLE.
//!
//! Usage: cargo run --release --bin options_vrp_walkforward_skew -- [BTC|ETH]

use anyhow::Result;
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};

const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const HORIZON_DAYS: usize = 30;
const STEP_DAYS: usize = 7;
const TARGET_DELTA: f64 = 0.25;
const FEE_RATE: f64 = 0.0003;
const ANNUALIZE: f64 = 365.0;
const Z_GRID: &[f64] = &[0.5, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5];
const MIN_TRAIN_TRADES: usize = 8;
const N_OOS_FOLDS: usize = 5;
const INITIAL_TRAIN_FRAC: f64 = 0.40;
/// Wing-premium sweep, in vol points (decimal). 25Δ IV = ATM + W on each wing.
const WING_GRID: &[f64] = &[0.00, 0.02, 0.04, 0.06, 0.08];

struct Candidate {
    z: f64,
    pnl_pct: f64,
}

fn realized_vol_series(closes: &[f64], window: usize) -> Vec<Option<f64>> {
    let mut out = vec![None; closes.len()];
    let rets: Vec<f64> = closes
        .windows(2)
        .map(|w| if w[0] > 0.0 && w[1] > 0.0 { (w[1] / w[0]).ln() } else { 0.0 })
        .collect();
    for i in window..=rets.len() {
        let slice = &rets[i - window..i];
        let mean = slice.iter().sum::<f64>() / window as f64;
        let var = slice.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (window as f64 - 1.0);
        out[i] = Some(var.sqrt() * ANNUALIZE.sqrt());
    }
    out
}

fn find_strike_by_delta(s: f64, t: f64, iv: f64, target: f64, is_call: bool) -> f64 {
    let mut best_k = s;
    let mut best_err = f64::INFINITY;
    let mut k = s * 0.40;
    while k <= s * 2.50 {
        let d = if is_call { call_delta(s, k, t, 0.0, iv) } else { put_delta(s, k, t, 0.0, iv) };
        if (d - target).abs() < best_err {
            best_err = (d - target).abs();
            best_k = k;
        }
        k += s * 0.0025;
    }
    best_k
}

/// Delta-hedged 25Δ short-strangle P&L with a modelled WING premium `wing`
/// (vol points added to ATM IV on BOTH wings — the seller's skew edge).
fn strangle_pnl(closes: &[f64], iv: &[f64], i: usize, wing: f64) -> f64 {
    let s0 = closes[i];
    let atm0 = iv[i];
    let t0 = HORIZON_DAYS as f64 / ANNUALIZE;
    // Strike selection uses ATM IV (keeps ~25Δ); pricing/hedging uses wing IV.
    let kc = find_strike_by_delta(s0, t0, atm0, TARGET_DELTA, true);
    let kp = find_strike_by_delta(s0, t0, atm0, -TARGET_DELTA, false);
    let wing_iv = |day: usize| (iv[day] + wing).max(0.01);
    let premium = bs_call(s0, kc, t0, 0.0, wing_iv(i)) + bs_put(s0, kp, t0, 0.0, wing_iv(i));
    let mut hedge_pnl = 0.0;
    for d in 0..HORIZON_DAYS {
        let day = i + d;
        let tt = ((HORIZON_DAYS - d) as f64 / ANNUALIZE).max(1e-6);
        let s = closes[day];
        let wiv = wing_iv(day);
        let hedge_units = call_delta(s, kc, tt, 0.0, wiv) + put_delta(s, kp, tt, 0.0, wiv);
        hedge_pnl += hedge_units * (closes[day + 1] - closes[day]);
    }
    let st = closes[i + HORIZON_DAYS];
    let payoff = (st - kc).max(0.0) + (kp - st).max(0.0);
    premium - payoff + hedge_pnl - 4.0 * FEE_RATE * s0
}

fn best_threshold(cands: &[&Candidate]) -> f64 {
    let mut best_tau = 1.5;
    let mut best_obj = f64::NEG_INFINITY;
    for &tau in Z_GRID {
        let sel: Vec<f64> = cands.iter().filter(|c| c.z >= tau).map(|c| c.pnl_pct).collect();
        if sel.len() < MIN_TRAIN_TRADES {
            continue;
        }
        let mean = sel.iter().sum::<f64>() / sel.len() as f64;
        if mean > best_obj {
            best_obj = mean;
            best_tau = tau;
        }
    }
    best_tau
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() { 0.0 } else { v.iter().sum::<f64>() / v.len() as f64 }
}

/// Run the anchored WF for one wing value; return (folds_profitable, oos_n,
/// oos_mean_pct, oos_total_pct, oos_win_pct).
fn walk_forward(cands: &[Candidate]) -> (usize, usize, f64, f64, f64) {
    let m = cands.len();
    let train_end0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
    let fold_w = (m - train_end0) / N_OOS_FOLDS;
    let mut oos_all: Vec<f64> = Vec::new();
    let mut folds_profitable = 0;
    for f in 0..N_OOS_FOLDS {
        let a = train_end0 + f * fold_w;
        let b = if f == N_OOS_FOLDS - 1 { m } else { a + fold_w };
        let train: Vec<&Candidate> = cands[..a].iter().collect();
        let tau = best_threshold(&train);
        let oos: Vec<f64> = cands[a..b].iter().filter(|c| c.z >= tau).map(|c| c.pnl_pct).collect();
        if !oos.is_empty() && mean(&oos) > 0.0 {
            folds_profitable += 1;
        }
        oos_all.extend(oos);
    }
    let n = oos_all.len();
    let win = if n > 0 {
        oos_all.iter().filter(|p| **p > 0.0).count() as f64 / n as f64 * 100.0
    } else {
        0.0
    };
    (folds_profitable, n, mean(&oos_all) * 100.0, oos_all.iter().sum::<f64>() * 100.0, win)
}

#[tokio::main]
async fn main() -> Result<()> {
    let underlying = std::env::args()
        .nth(1)
        .map(|s| s.to_ascii_uppercase())
        .filter(|s| s == "BTC" || s == "ETH")
        .unwrap_or_else(|| "BTC".to_string());

    let broker = DeribitBroker::new();
    let dvol = broker.fetch_dvol_history(&underlying, 1000).await?;
    let closes = broker.fetch_index_history(&underlying, 1000).await?;
    let n = dvol.len().min(closes.len());
    anyhow::ensure!(n > 120, "not enough history ({n})");
    let dvol = &dvol[dvol.len() - n..];
    let closes = &closes[closes.len() - n..];
    let iv: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();

    // VRP z-score uses ATM DVOL vs realized — the signal is unchanged by skew.
    let rv = realized_vol_series(closes, RV_WINDOW);
    let mut tracker = VrpTracker::new(VRP_CAPACITY);
    let mut z: Vec<Option<f64>> = vec![None; n];
    for i in 0..n {
        if let Some(rv_i) = rv[i] {
            z[i] = tracker.observe(iv[i], rv_i).zscore;
        }
    }

    println!("== 25Δ VRP short strangle — SKEW-AWARE walk-forward — {underlying} ==");
    println!(
        "history ~{:.1}y; laddered weekly entries; wing premium MODELLED (no real skew history available).\n",
        n as f64 / 365.0
    );
    println!("{:<14}{:<9}{:<8}{:<12}{:<10}{:<10}", "wing(volpts)", "folds+", "OOS_n", "mean%/trade", "win%", "total%");
    println!("----------------------------------------------------------------------");

    let warmup = RV_WINDOW + VRP_CAPACITY;
    for &wing in WING_GRID {
        let mut cands: Vec<Candidate> = Vec::new();
        let mut i = warmup;
        while i + HORIZON_DAYS < n {
            if let Some(zi) = z[i] {
                let pnl = strangle_pnl(closes, &iv, i, wing);
                cands.push(Candidate { z: zi, pnl_pct: pnl / closes[i] });
            }
            i += STEP_DAYS;
        }
        let (folds, oos_n, m_pct, tot, win) = walk_forward(&cands);
        let verdict = if folds * 2 > N_OOS_FOLDS { "PASS" } else { "fail" };
        println!(
            "{:<14.1}{:<9}{:<8}{:<12.3}{:<10.0}{:<10.2}  {verdict}",
            wing * 100.0,
            format!("{folds}/{N_OOS_FOLDS}"),
            oos_n,
            m_pct,
            win,
            tot,
        );
    }
    println!("----------------------------------------------------------------------");
    println!(
        "Typical crypto 25Δ wing premium is ~2-6 vol points (regime-dependent). 'PASS' = profitable\n\
         in a MAJORITY of out-of-sample folds. Read the wing value where it flips to gauge how much\n\
         skew the edge actually needs."
    );
    Ok(())
}
