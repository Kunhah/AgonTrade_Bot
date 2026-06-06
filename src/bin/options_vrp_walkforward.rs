//! Anchored walk-forward validation of the 25Δ VRP short-strangle edge on real
//! Deribit history — the rigorous test (no single split), mirroring the
//! "honest seed search" methodology: tune the one free knob (the entry z-score)
//! IN-SAMPLE on data up to each fold, then score OUT-OF-SAMPLE on the next fold,
//! and ask: is it profitable in a MAJORITY of unseen folds?
//!
//! Trade generation uses laddered WEEKLY entries (a new 30d strangle each week
//! when the z-filter passes; positions overlap) so there are enough trades to
//! fold. Each position is delta-hedged daily and priced with Black-Scholes off
//! that day's DVOL. P&L is per 1 unit of underlying notional, reported as % of
//! entry spot.
//!
//! Same CAVEATS as `options_vrp_backtest`: ATM-DVOL pricing (no skew), no
//! bid/ask, daily granularity, ~2.7y is still a SMALL sample for a monthly-ish
//! strategy. This measures robustness/overfitting, not a precise return.
//!
//! Usage: cargo run --release --bin options_vrp_walkforward -- [BTC|ETH]

use anyhow::Result;
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};

const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const HORIZON_DAYS: usize = 30;
const STEP_DAYS: usize = 7; // laddered weekly entries
const TARGET_DELTA: f64 = 0.25;
const FEE_RATE: f64 = 0.0003;
const ANNUALIZE: f64 = 365.0;
const Z_GRID: &[f64] = &[0.5, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5];
const MIN_TRAIN_TRADES: usize = 8;
const N_OOS_FOLDS: usize = 5;
const INITIAL_TRAIN_FRAC: f64 = 0.40;

struct Candidate {
    idx: usize,
    z: f64,
    pnl_pct: f64, // P&L as fraction of entry spot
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
        let err = (d - target).abs();
        if err < best_err {
            best_err = err;
            best_k = k;
        }
        k += s * 0.0025;
    }
    best_k
}

/// Delta-hedged 25Δ short-strangle P&L (USD per 1 unit notional) opened at `i`.
fn strangle_pnl(closes: &[f64], iv: &[f64], i: usize) -> f64 {
    let s0 = closes[i];
    let iv0 = iv[i];
    let t0 = HORIZON_DAYS as f64 / ANNUALIZE;
    let kc = find_strike_by_delta(s0, t0, iv0, TARGET_DELTA, true);
    let kp = find_strike_by_delta(s0, t0, iv0, -TARGET_DELTA, false);
    let premium = bs_call(s0, kc, t0, 0.0, iv0) + bs_put(s0, kp, t0, 0.0, iv0);
    let mut hedge_pnl = 0.0;
    for d in 0..HORIZON_DAYS {
        let day = i + d;
        let tt = ((HORIZON_DAYS - d) as f64 / ANNUALIZE).max(1e-6);
        let s = closes[day];
        let ivv = iv[day];
        let hedge_units = call_delta(s, kc, tt, 0.0, ivv) + put_delta(s, kp, tt, 0.0, ivv);
        hedge_pnl += hedge_units * (closes[day + 1] - closes[day]);
    }
    let st = closes[i + HORIZON_DAYS];
    let payoff = (st - kc).max(0.0) + (kp - st).max(0.0);
    let fee = 4.0 * FEE_RATE * s0;
    premium - payoff + hedge_pnl - fee
}

struct Stats {
    n: usize,
    mean_pct: f64,
    win: f64,
    info_ratio: f64,
    total_pct: f64,
}

fn stats_of(pnls: &[f64]) -> Stats {
    let n = pnls.len();
    if n == 0 {
        return Stats { n: 0, mean_pct: 0.0, win: 0.0, info_ratio: 0.0, total_pct: 0.0 };
    }
    let total: f64 = pnls.iter().sum();
    let mean = total / n as f64;
    let var = pnls.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / n as f64;
    let sd = var.sqrt();
    let win = pnls.iter().filter(|p| **p > 0.0).count() as f64 / n as f64 * 100.0;
    Stats {
        n,
        mean_pct: mean * 100.0,
        win,
        info_ratio: if sd > 0.0 { mean / sd } else { 0.0 },
        total_pct: total * 100.0,
    }
}

/// In-sample best z-threshold = the one maximizing mean P&L% over `cands` in
/// the training window, requiring at least `MIN_TRAIN_TRADES` samples.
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

    let rv = realized_vol_series(closes, RV_WINDOW);
    let mut tracker = VrpTracker::new(VRP_CAPACITY);
    let mut z: Vec<Option<f64>> = vec![None; n];
    for i in 0..n {
        if let Some(rv_i) = rv[i] {
            z[i] = tracker.observe(iv[i], rv_i).zscore;
        }
    }

    // Laddered weekly candidate entries (every entry's P&L + z precomputed).
    let warmup = RV_WINDOW + VRP_CAPACITY;
    let mut cands: Vec<Candidate> = Vec::new();
    let mut i = warmup;
    while i + HORIZON_DAYS < n {
        if let Some(zi) = z[i] {
            let pnl = strangle_pnl(closes, &iv, i);
            cands.push(Candidate { idx: i, z: zi, pnl_pct: pnl / closes[i] });
        }
        i += STEP_DAYS;
    }
    anyhow::ensure!(cands.len() >= 30, "too few candidate trades ({})", cands.len());

    println!("== 25Δ VRP short-strangle — anchored WALK-FORWARD — {underlying} ==");
    println!(
        "history: {n} daily points (~{:.1}y); {} weekly candidate entries (laddered, delta-hedged)\n",
        n as f64 / 365.0,
        cands.len()
    );

    // Fold boundaries by candidate index (time-ordered).
    let m = cands.len();
    let train_end0 = (m as f64 * INITIAL_TRAIN_FRAC) as usize;
    let fold_w = (m - train_end0) / N_OOS_FOLDS;
    anyhow::ensure!(fold_w >= 2, "OOS folds too small ({fold_w})");

    println!("Anchored WF: tune z in {Z_GRID:?} on all data BEFORE each fold, test OOS on the fold.");
    println!("{:<6}{:<10}{:<8}{:<10}{:<8}{:<10}", "fold", "tau*", "OOS_n", "mean%", "win%", "total%");
    println!("------------------------------------------------------------");

    let mut oos_all: Vec<f64> = Vec::new();
    let mut folds_profitable = 0;
    for f in 0..N_OOS_FOLDS {
        let a = train_end0 + f * fold_w;
        let b = if f == N_OOS_FOLDS - 1 { m } else { a + fold_w };
        let train: Vec<&Candidate> = cands[..a].iter().collect();
        let tau = best_threshold(&train);
        let oos: Vec<f64> = cands[a..b].iter().filter(|c| c.z >= tau).map(|c| c.pnl_pct).collect();
        let s = stats_of(&oos);
        println!(
            "{:<6}{:<10.2}{:<8}{:<10.3}{:<8.0}{:<10.2}",
            f + 1, tau, s.n, s.mean_pct, s.win, s.total_pct
        );
        if s.n > 0 && s.mean_pct > 0.0 {
            folds_profitable += 1;
        }
        oos_all.extend(oos);
    }
    println!("------------------------------------------------------------");

    let agg = stats_of(&oos_all);
    println!(
        "\nAGGREGATE OUT-OF-SAMPLE (walk-forward tuned): n={} mean={:.3}%/trade win={:.0}% info_ratio={:+.2} total={:.1}%",
        agg.n, agg.mean_pct, agg.win, agg.info_ratio, agg.total_pct
    );
    println!(
        "FOLDS PROFITABLE OUT-OF-SAMPLE: {folds_profitable}/{N_OOS_FOLDS}  ->  {}",
        if folds_profitable * 2 > N_OOS_FOLDS { "PASS (majority profitable)" } else { "FAIL (not a majority)" }
    );

    // Baseline: the FIXED strategy default (tau = 1.5, no tuning) over the same OOS span.
    let oos_span_start = train_end0;
    let fixed: Vec<f64> = cands[oos_span_start..]
        .iter()
        .filter(|c| c.z >= 1.5)
        .map(|c| c.pnl_pct)
        .collect();
    let fs = stats_of(&fixed);
    println!(
        "\nBaseline (FIXED tau=1.5, no tuning, same OOS span): n={} mean={:.3}%/trade win={:.0}% info_ratio={:+.2} total={:.1}%",
        fs.n, fs.mean_pct, fs.win, fs.info_ratio, fs.total_pct
    );

    // In-hindsight best fixed tau over the WHOLE sample (overfit upper bound).
    let all: Vec<&Candidate> = cands.iter().collect();
    let tau_oracle = best_threshold(&all);
    let oracle: Vec<f64> = cands.iter().filter(|c| c.z >= tau_oracle).map(|c| c.pnl_pct).collect();
    let os = stats_of(&oracle);
    println!(
        "In-hindsight best tau={tau_oracle:.2} (overfit upper bound, full sample): n={} mean={:.3}%/trade win={:.0}%",
        os.n, os.mean_pct, os.win
    );

    Ok(())
}
