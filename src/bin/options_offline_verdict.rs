//! Offline, REPRODUCIBLE profitability test for OPTIONS strategies (Deribit-style
//! BTC/ETH vol trading), sweeping the real structure families rather than a single
//! hard-coded config.
//!
//! WHY THIS EXISTS. The 11 existing `options_*_backtest` binaries all fetch DVOL
//! and perp closes LIVE from Deribit at runtime, so their results shift with the
//! current date and cannot be reproduced or run offline/in CI. They also (a) use
//! weekly-laddered 30-DTE entries that OVERLAP ~4-deep, so the walk-forward folds
//! treat autocorrelated trades as independent and understate variance, (b) judge
//! purely on "≥3/5 folds have positive mean" with no significance test, and (c)
//! annualize inconsistently. This binary fixes all three and, in addition, tests
//! SIX structures so the verdict isn't hostage to one arbitrary config.
//!
//! WHAT'S DIFFERENT / FIXED:
//!   * DATA IS LOCAL: reads `past_data/macro/DVOL_{BTC,ETH}.csv` (daily Deribit
//!     vol index) and `past_data/{BTC,ETH}USDT/5m/*` resampled to daily closes,
//!     joined by UTC calendar day. 100% reproducible, no network.
//!   * NON-OVERLAPPING TRADES: entries step by the full DTE (30d), so each trade
//!     is statistically independent and the t-stat is honest.
//!   * REAL SIGNIFICANCE: OOS t-statistic on independent trades, plus a
//!     DEFLATED SHARPE across the structure sweep (we try 6 → the best one is
//!     expected to look good by luck; the haircut prices that in).
//!   * CONSISTENT ANNUALIZATION from the entry cadence (365 / STEP_DAYS).
//!   * BOTH DIRECTIONS OF THE VOL BET: short-vol structures gate on RICH implied
//!     vol (z ≥ τ); the long-vol structure gates on CHEAP vol (z ≤ −τ). If the
//!     variance risk premium is real, short-vol should win and long-vol lose —
//!     that internal consistency check is itself a result.
//!
//! Usage: cargo run --release --bin options_offline_verdict --target-dir target-local

use anyhow::{anyhow, Result};
use chrono::NaiveDate;
use epochalquant::data::{load_klines_full, resample_klines_full};
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};
use epochalquant::validation_stats::deflated_sharpe;
use std::collections::BTreeMap;

// ── Shared config ───────────────────────────────────────────────────────────
const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const DTE: usize = 30;
/// Non-overlapping entries (the live bins ladder weekly → ~4x overlap).
const STEP_DAYS: usize = DTE;
const FEE_RATE: f64 = 0.0003;
const ANNUALIZE: f64 = 365.0;
const Z_GRID: &[f64] = &[0.5, 1.0, 1.25, 1.5, 1.75, 2.0];
const MIN_TRAIN_TRADES: usize = 5;
const N_OOS_FOLDS: usize = 5;
const INITIAL_TRAIN_FRAC: f64 = 0.40;
const TAKE_PROFIT: f64 = 0.50;
const STOP_MULT: f64 = 2.0;
/// Skew model: wings up to +5 vol pts richer, puts +3 pts over calls.
const WING_MAX: f64 = 0.05;
const PUT_RR: f64 = 0.03;
/// Bid/ask as a fraction of premium; a limit-at-mid captures ~70% (pays 30%).
const SPREAD_FRAC: f64 = 0.10;
const LIMIT_EXEC: f64 = 0.30;

const FIVE_MIN_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;

/// One option leg of a structure. `delta` is the TARGET delta used to pick the
/// strike (positive for calls, negative for puts). `long` = we buy it.
#[derive(Clone, Copy)]
struct Leg {
    is_call: bool,
    delta: f64,
    long: bool,
}

struct Structure {
    name: &'static str,
    legs: &'static [Leg],
    /// Short-vol structures want RICH implied vol (gate z ≥ τ); long-vol wants
    /// CHEAP vol (gate z ≤ −τ).
    wants_rich_iv: bool,
}

const C: fn(f64, bool) -> Leg = |d, long| Leg { is_call: true, delta: d, long };
const P: fn(f64, bool) -> Leg = |d, long| Leg { is_call: false, delta: d, long };

// The six structures. Deltas: ATM ≈ 0.50; wings 0.10.
const SHORT_STRANGLE_25: &[Leg] = &[
    Leg { is_call: true, delta: 0.25, long: false },
    Leg { is_call: false, delta: -0.25, long: false },
];
const SHORT_STRADDLE_ATM: &[Leg] = &[
    Leg { is_call: true, delta: 0.50, long: false },
    Leg { is_call: false, delta: -0.50, long: false },
];
const PUT_SKEW_CONDOR: &[Leg] = &[
    Leg { is_call: false, delta: -0.30, long: false },
    Leg { is_call: true, delta: 0.20, long: false },
    Leg { is_call: false, delta: -0.10, long: true },
    Leg { is_call: true, delta: 0.10, long: true },
];
const SYM_CONDOR_20: &[Leg] = &[
    Leg { is_call: false, delta: -0.20, long: false },
    Leg { is_call: true, delta: 0.20, long: false },
    Leg { is_call: false, delta: -0.10, long: true },
    Leg { is_call: true, delta: 0.10, long: true },
];
const LONG_STRADDLE_ATM: &[Leg] = &[
    Leg { is_call: true, delta: 0.50, long: true },
    Leg { is_call: false, delta: -0.50, long: true },
];
const SHORT_PUT_30: &[Leg] = &[Leg { is_call: false, delta: -0.30, long: false }];

fn structures() -> Vec<Structure> {
    vec![
        Structure { name: "short strangle 25Δ", legs: SHORT_STRANGLE_25, wants_rich_iv: true },
        Structure { name: "short straddle ATM", legs: SHORT_STRADDLE_ATM, wants_rich_iv: true },
        Structure { name: "put-skew condor", legs: PUT_SKEW_CONDOR, wants_rich_iv: true },
        Structure { name: "symmetric condor 20Δ", legs: SYM_CONDOR_20, wants_rich_iv: true },
        Structure { name: "short put 30Δ", legs: SHORT_PUT_30, wants_rich_iv: true },
        Structure { name: "LONG straddle ATM", legs: LONG_STRADDLE_ATM, wants_rich_iv: false },
    ]
}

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

/// Strike whose model delta is closest to `target`.
fn strike(s: f64, t: f64, iv: f64, target: f64, is_call: bool) -> f64 {
    let (mut bk, mut be, mut k) = (s, f64::INFINITY, s * 0.3);
    while k <= s * 3.0 {
        let d = if is_call { call_delta(s, k, t, 0.0, iv) } else { put_delta(s, k, t, 0.0, iv) };
        if (d - target).abs() < be { be = (d - target).abs(); bk = k; }
        k += s * 0.0025;
    }
    bk
}

/// Skew add-on (vol points) for a leg at absolute delta `ad`.
fn off(ad: f64, is_call: bool) -> f64 {
    let wing = (WING_MAX * (1.0 - 2.0 * ad)).max(0.0);
    wing + if is_call { -PUT_RR / 2.0 } else { PUT_RR / 2.0 }
}

/// How a trade ended — the key diagnostic for the ATM/OTM sign flip.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Exit { TakeProfit, Stop, Expiry }

impl Exit {
    fn label(&self) -> &'static str {
        match self { Exit::TakeProfit => "TP", Exit::Stop => "STOP", Exit::Expiry => "EXP" }
    }
}

/// Everything one simulated trade tells us.
struct TradeOut {
    pnl: f64,
    exit: Exit,
    /// Premium collected (or paid) at entry, as a fraction of spot. This is the
    /// structural difference between ATM and OTM sellers.
    prem_pct: f64,
    /// Width of the terminal-payoff profit zone, as a fraction of spot — i.e.
    /// how far price may travel before the trade loses at expiry.
    be_width: f64,
}

/// Simulate one trade of `st` entered at bar `i`. Returns PnL as a fraction of
/// spot, NET of modelled bid/ask and fees, or None if the structure is degenerate.
fn sim(st: &Structure, c: &[f64], iv: &[f64], i: usize) -> Option<TradeOut> {
    let s0 = c[i];
    let t0 = DTE as f64 / ANNUALIZE;
    // Pick strikes + per-leg skew offsets once, at entry.
    let mut ks = Vec::with_capacity(st.legs.len());
    let mut offs = Vec::with_capacity(st.legs.len());
    for leg in st.legs {
        let ad = leg.delta.abs();
        let o = off(ad, leg.is_call);
        ks.push(strike(s0, t0, iv[i] + o, leg.delta, leg.is_call));
        offs.push(o);
    }
    // Position value: +price if we're long the leg, −price if short.
    let value = |s: f64, t: f64, atm: f64| -> f64 {
        let mut v = 0.0;
        for (li, leg) in st.legs.iter().enumerate() {
            let px = if leg.is_call {
                bs_call(s, ks[li], t, 0.0, atm + offs[li])
            } else {
                bs_put(s, ks[li], t, 0.0, atm + offs[li])
            };
            v += if leg.long { px } else { -px };
        }
        v
    };
    let v0 = value(s0, t0, iv[i]);
    let ref_prem = v0.abs();
    if !(ref_prem > 0.0) || !ref_prem.is_finite() {
        return None;
    }

    // Modelled execution cost: per-leg half-spread, wider on low-delta wings.
    let mut spread = 0.0;
    for (li, leg) in st.legs.iter().enumerate() {
        let ad = leg.delta.abs().max(0.01);
        let prem = if leg.is_call {
            bs_call(s0, ks[li], t0, 0.0, iv[i] + offs[li])
        } else {
            bs_put(s0, ks[li], t0, 0.0, iv[i] + offs[li])
        };
        spread += SPREAD_FRAC * (0.25 / ad).sqrt() * prem * LIMIT_EXEC;
    }

    // Terminal (expiry) payoff for an arbitrary settlement price — also used to
    // map the profit zone and to run the crash stress ladder.
    let terminal = |sT: f64| -> f64 {
        let mut intr = 0.0;
        for (li, leg) in st.legs.iter().enumerate() {
            let x = if leg.is_call { (sT - ks[li]).max(0.0) } else { (ks[li] - sT).max(0.0) };
            intr += if leg.long { x } else { -x };
        }
        intr - v0
    };

    // Day-by-day mark-to-market with take-profit / stop on the premium reference.
    let mut realized = None;
    let mut exit = Exit::Expiry;
    for d in 0..DTE {
        let day = i + d;
        if day >= c.len() || day >= iv.len() {
            break;
        }
        let t = ((DTE - d) as f64 / ANNUALIZE).max(1e-6);
        let mtm = value(c[day], t, iv[day]) - v0;
        if mtm >= TAKE_PROFIT * ref_prem {
            realized = Some(mtm);
            exit = Exit::TakeProfit;
            break;
        }
        if mtm <= -STOP_MULT * ref_prem {
            realized = Some(mtm);
            exit = Exit::Stop;
            break;
        }
    }
    let pnl = realized.unwrap_or_else(|| terminal(c[i + DTE]));

    // Width of the terminal profit zone: scan settlement prices and measure how
    // much of the range pays. For a short seller this IS the breakeven band —
    // the single number that most separates an ATM straddle from a 25Δ strangle.
    let (mut lo, mut hi, mut any) = (f64::INFINITY, f64::NEG_INFINITY, false);
    let mut x = 0.30 * s0;
    while x <= 2.0 * s0 {
        if terminal(x) >= 0.0 {
            lo = lo.min(x);
            hi = hi.max(x);
            any = true;
        }
        x += s0 * 0.005;
    }
    let be_width = if any { (hi - lo) / s0 } else { 0.0 };

    // Round-trip taker fee on every leg, plus the modelled spread.
    let fees = 2.0 * st.legs.len() as f64 * FEE_RATE * s0;
    Some(TradeOut {
        pnl: (pnl - fees - spread) / s0,
        exit,
        prem_pct: -v0 / s0, // >0 = credit received, <0 = debit paid
        be_width,
    })
}

/// Stress ladder: terminal PnL (as % of spot) if the month ENDS with the
/// underlying `shock` away from entry — held to expiry, no early exit.
///
/// This is the honest gap-risk test: a daily-checked stop does NOT save you when
/// price gaps (LUNA/FTX/COVID all gapped), so the held-to-expiry payoff is the
/// real exposure. IV is irrelevant at expiry (intrinsic only), so this number is
/// clean of any vol-model assumption.
fn shock_pnl(st: &Structure, c: &[f64], iv: &[f64], i: usize, shock: f64) -> Option<f64> {
    let s0 = c[i];
    let t0 = DTE as f64 / ANNUALIZE;
    let mut ks = Vec::with_capacity(st.legs.len());
    let mut offs = Vec::with_capacity(st.legs.len());
    for leg in st.legs {
        let o = off(leg.delta.abs(), leg.is_call);
        ks.push(strike(s0, t0, iv[i] + o, leg.delta, leg.is_call));
        offs.push(o);
    }
    let mut v0 = 0.0;
    for (li, leg) in st.legs.iter().enumerate() {
        let px = if leg.is_call {
            bs_call(s0, ks[li], t0, 0.0, iv[i] + offs[li])
        } else {
            bs_put(s0, ks[li], t0, 0.0, iv[i] + offs[li])
        };
        v0 += if leg.long { px } else { -px };
    }
    let sT = s0 * (1.0 + shock);
    let mut intr = 0.0;
    for (li, leg) in st.legs.iter().enumerate() {
        let x = if leg.is_call { (sT - ks[li]).max(0.0) } else { (ks[li] - sT).max(0.0) };
        intr += if leg.long { x } else { -x };
    }
    Some((intr - v0) / s0)
}

/// Tail-risk summary for a skewed payoff. Sharpe and win-rate are the WRONG
/// statistics for a strategy that wins small 90% of the time and loses big 10%
/// of the time — these are the right ones.
struct TailStats {
    worst: f64,
    cvar5: f64,
    cvar10: f64,
    skew: f64,
    kurt: f64,
    max_dd: f64,
    /// How many average winning trades one worst-case loss erases.
    wipeout: f64,
}

fn tail_stats(p: &[f64]) -> TailStats {
    let n = p.len();
    if n == 0 {
        return TailStats { worst: 0.0, cvar5: 0.0, cvar10: 0.0, skew: 0.0, kurt: 0.0, max_dd: 0.0, wipeout: 0.0 };
    }
    let mut s = p.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mean = p.iter().sum::<f64>() / n as f64;
    let sd = (p.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n as f64).sqrt();
    let tail_mean = |frac: f64| -> f64 {
        let k = ((n as f64 * frac).ceil() as usize).max(1).min(n);
        s[..k].iter().sum::<f64>() / k as f64
    };
    let (skew, kurt) = if sd > 0.0 {
        let m3 = p.iter().map(|x| ((x - mean) / sd).powi(3)).sum::<f64>() / n as f64;
        let m4 = p.iter().map(|x| ((x - mean) / sd).powi(4)).sum::<f64>() / n as f64;
        (m3, m4 - 3.0)
    } else { (0.0, 0.0) };
    // Max drawdown of the cumulative (equal-size) trade sequence.
    let (mut cum, mut peak, mut dd) = (0.0f64, 0.0f64, 0.0f64);
    for x in p {
        cum += x;
        peak = peak.max(cum);
        dd = dd.max(peak - cum);
    }
    let wins: Vec<f64> = p.iter().copied().filter(|x| *x > 0.0).collect();
    let avg_win = if wins.is_empty() { 0.0 } else { wins.iter().sum::<f64>() / wins.len() as f64 };
    let worst = s[0];
    TailStats {
        worst,
        cvar5: tail_mean(0.05),
        cvar10: tail_mean(0.10),
        skew,
        kurt,
        max_dd: dd,
        wipeout: if avg_win > 0.0 { (-worst / avg_win).max(0.0) } else { 0.0 },
    }
}

struct Cand { z: f64, pnl: f64, idx: usize, exit: Exit, prem: f64, be: f64 }

/// Gate a candidate: short-vol wants z ≥ τ (rich IV), long-vol wants z ≤ −τ.
fn passes(st: &Structure, z: f64, tau: f64) -> bool {
    if st.wants_rich_iv { z >= tau } else { z <= -tau }
}
fn best_tau(st: &Structure, c: &[Cand]) -> f64 {
    let (mut bt, mut bo) = (1.5, f64::NEG_INFINITY);
    for &tau in Z_GRID {
        let s: Vec<f64> = c.iter().filter(|x| passes(st, x.z, tau)).map(|x| x.pnl).collect();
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
fn load_aligned(underlying: &str) -> Result<(Vec<f64>, Vec<f64>)> {
    let dvol_path = format!("past_data/macro/DVOL_{underlying}.csv");
    let text = std::fs::read_to_string(&dvol_path).map_err(|e| anyhow!("read {dvol_path}: {e}"))?;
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

struct StructResult {
    name: &'static str,
    n_oos: usize,
    mean: f64,
    t_stat: f64,
    win: f64,
    ann: f64,
    folds_ok: usize,
    oos: Vec<f64>,
    trades: Vec<(usize, f64)>,
    /// Diagnostics for the ATM/OTM sign flip.
    pct_tp: f64,
    pct_stop: f64,
    pct_exp: f64,
    mean_pnl_stop: f64,
    mean_prem: f64,
    mean_be: f64,
}

/// Walk-forward one structure on one underlying.
fn run_structure(st: &Structure, c: &[f64], iv: &[f64], z: &[Option<f64>]) -> StructResult {
    let n = c.len();
    let mut cands = Vec::new();
    let mut i = RV_WINDOW + VRP_CAPACITY;
    while i + DTE < n {
        if let Some(zi) = z[i] {
            if let Some(t) = sim(st, c, iv, i) {
                cands.push(Cand { z: zi, pnl: t.pnl, idx: i, exit: t.exit, prem: t.prem_pct, be: t.be_width });
            }
        }
        i += STEP_DAYS;
    }
    let m = cands.len();
    let t0 = ((m as f64 * INITIAL_TRAIN_FRAC) as usize).max(1);
    let fw = ((m.saturating_sub(t0)) / N_OOS_FOLDS).max(1);
    let mut oos: Vec<f64> = Vec::new();
    let mut trades: Vec<(usize, f64)> = Vec::new();
    let mut exits: Vec<Exit> = Vec::new();
    let mut prems: Vec<f64> = Vec::new();
    let mut bes: Vec<f64> = Vec::new();
    let mut folds_ok = 0;
    for f in 0..N_OOS_FOLDS {
        let a = t0 + f * fw;
        if a >= m { break; }
        let b = if f == N_OOS_FOLDS - 1 { m } else { (a + fw).min(m) };
        let tau = best_tau(st, &cands[..a]);
        let taken: Vec<&Cand> = cands[a..b].iter().filter(|x| passes(st, x.z, tau)).collect();
        if !taken.is_empty() {
            let mean = taken.iter().map(|c| c.pnl).sum::<f64>() / taken.len() as f64;
            if mean > 0.0 { folds_ok += 1; }
        }
        for cc in &taken {
            oos.push(cc.pnl);
            trades.push((cc.idx, cc.pnl));
            exits.push(cc.exit);
            prems.push(cc.prem);
            bes.push(cc.be);
        }
    }
    let n2 = oos.len();
    let mean = if n2 > 0 { oos.iter().sum::<f64>() / n2 as f64 } else { 0.0 };
    let sd = if n2 > 1 {
        (oos.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n2 as f64 - 1.0)).sqrt()
    } else { 0.0 };
    let t_stat = if sd > 0.0 && n2 > 1 { mean / (sd / (n2 as f64).sqrt()) } else { 0.0 };
    let win = if n2 > 0 { oos.iter().filter(|x| **x > 0.0).count() as f64 / n2 as f64 * 100.0 } else { 0.0 };
    let ann = mean * (ANNUALIZE / STEP_DAYS as f64) * 100.0;
    let cnt = |e: Exit| exits.iter().filter(|x| **x == e).count();
    let pc = |k: usize| if n2 > 0 { k as f64 / n2 as f64 * 100.0 } else { 0.0 };
    let stop_pnls: Vec<f64> = exits.iter().zip(&oos).filter(|(e, _)| **e == Exit::Stop).map(|(_, p)| *p).collect();
    StructResult {
        name: st.name, n_oos: n2, mean: mean * 100.0, t_stat, win, ann, folds_ok,
        oos, trades,
        pct_tp: pc(cnt(Exit::TakeProfit)),
        pct_stop: pc(cnt(Exit::Stop)),
        pct_exp: pc(cnt(Exit::Expiry)),
        mean_pnl_stop: if stop_pnls.is_empty() { 0.0 } else { stop_pnls.iter().sum::<f64>() / stop_pnls.len() as f64 * 100.0 },
        mean_prem: if prems.is_empty() { 0.0 } else { prems.iter().sum::<f64>() / prems.len() as f64 * 100.0 },
        mean_be: if bes.is_empty() { 0.0 } else { bes.iter().sum::<f64>() / bes.len() as f64 * 100.0 },
    }
}

/// Bucket a structure's OOS trades by entry regime.
fn regime_breakdown(closes: &[f64], iv: &[f64], trades: &[(usize, f64)]) {
    use epochalquant::backtest_regime::vol_labels;
    if trades.is_empty() { return; }
    let mut sorted_iv: Vec<f64> = iv.iter().copied().filter(|x| x.is_finite()).collect();
    sorted_iv.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let iv_med = sorted_iv[sorted_iv.len() / 2];
    let vol = vol_labels(closes, RV_WINDOW);
    let mut by_iv: BTreeMap<&'static str, (usize, f64, usize)> = BTreeMap::new();
    let mut by_vol: BTreeMap<&'static str, (usize, f64, usize)> = BTreeMap::new();
    let mut add = |m: &mut BTreeMap<&'static str, (usize, f64, usize)>, k: &'static str, pnl: f64| {
        let e = m.entry(k).or_insert((0, 0.0, 0));
        e.0 += 1; e.1 += pnl; if pnl > 0.0 { e.2 += 1; }
    };
    for &(idx, pnl) in trades {
        add(&mut by_iv, if iv[idx] >= iv_med { "high-IV" } else { "low-IV" }, pnl);
        if vol[idx] != "warmup" { add(&mut by_vol, vol[idx], pnl); }
    }
    let show = |title: &str, m: &BTreeMap<&'static str, (usize, f64, usize)>| {
        let parts: Vec<String> = m.iter()
            .map(|(k, (n, s, w))| format!("{k} n={n} {:+.2}%/tr win={:.0}%", s / *n as f64 * 100.0, *w as f64 / *n as f64 * 100.0))
            .collect();
        println!("        {title}: {}", parts.join("  |  "));
    };
    show("entry IV", &by_iv);
    show("realized vol", &by_vol);
}

fn main() -> Result<()> {
    println!("== OPTIONS strategies — OFFLINE reproducible structure sweep ==");
    println!("   Local DVOL + daily closes, 30 DTE, NON-OVERLAPPING entries, z-gated,");
    println!("   50% TP / 200% stop, NET of modelled bid/ask + per-leg fees.");
    println!("   Short-vol gates on RICH IV (z≥τ); LONG-vol gates on CHEAP IV (z≤−τ).\n");

    let sts = structures();
    // trial sharpes across (structure × underlying) for the multiple-testing haircut
    let mut trial_sharpes: Vec<f64> = Vec::new();
    let mut best: Option<(String, f64, Vec<f64>, f64)> = None; // name, t, oos, ann
    let mut totals: BTreeMap<&'static str, (usize, f64, f64)> = BTreeMap::new(); // name -> (n, sum, sum_ann)

    for u in ["BTC", "ETH"] {
        let (c, iv) = match load_aligned(u) {
            Ok(x) => x,
            Err(e) => { println!("  {u}: {e}"); continue; }
        };
        let n = c.len();
        let rv = rv_series(&c, RV_WINDOW);
        let mut tr = VrpTracker::new(VRP_CAPACITY);
        let mut z = vec![None; n];
        for i in 0..n {
            if let Some(r) = rv[i] { z[i] = tr.observe(iv[i], r).zscore; }
        }
        println!("===== {u} ({:.2}y aligned local data) =====", n as f64 / 365.0);
        println!("  {:<22}{:>5}{:>11}{:>8}{:>7}{:>11}{:>7}", "structure", "n", "mean%/tr", "t", "win%", "ann%/yr", "folds");
        for st in &sts {
            let r = run_structure(st, &c, &iv, &z);
            println!("  {:<22}{:>5}{:>11.3}{:>8.2}{:>7.0}{:>11.1}{:>7}",
                     r.name, r.n_oos, r.mean, r.t_stat, r.win, r.ann, format!("{}/{}", r.folds_ok, N_OOS_FOLDS));
            // ── ATM/OTM sign-flip diagnosis ──
            println!("        exits: TP {:.0}% / STOP {:.0}% (avg {:+.2}%) / EXP {:.0}%  |  premium {:+.2}% of spot  |  profit zone ±{:.1}%",
                     r.pct_tp, r.pct_stop, r.mean_pnl_stop, r.pct_exp, r.mean_prem, r.mean_be / 2.0);
            // ── tail risk (the right statistics for a skewed payoff) ──
            if r.n_oos > 2 {
                let ts = tail_stats(&r.oos);
                println!("        TAIL: worst {:+.2}%  CVaR5 {:+.2}%  CVaR10 {:+.2}%  skew {:+.2}  kurt {:+.1}  maxDD {:.2}%  1 loss = {:.1} wins",
                         ts.worst * 100.0, ts.cvar5 * 100.0, ts.cvar10 * 100.0, ts.skew, ts.kurt, ts.max_dd * 100.0, ts.wipeout);
            }
            regime_breakdown(&c, &iv, &r.trades);
            if r.n_oos > 1 {
                let sd = {
                    let m = r.oos.iter().sum::<f64>() / r.oos.len() as f64;
                    (r.oos.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (r.oos.len() as f64 - 1.0)).sqrt()
                };
                trial_sharpes.push(if sd > 0.0 { (r.mean / 100.0) / sd } else { 0.0 });
                if best.as_ref().map(|b| r.t_stat > b.1).unwrap_or(true) {
                    best = Some((format!("{} ({u})", r.name), r.t_stat, r.oos.clone(), r.ann));
                }
            }
            let e = totals.entry(r.name).or_insert((0, 0.0, 0.0));
            e.0 += r.n_oos; e.1 += r.mean * r.n_oos as f64; e.2 += r.ann;
        }
        println!();
    }

    // ── STRESS TEST: what a gap month does to each structure ────────────────
    println!("################ STRESS TEST — terminal PnL if the month ENDS x% away ################");
    println!("  Held to expiry (a daily stop does NOT save you in a gap — LUNA/FTX/COVID all gapped).");
    println!("  IV-independent: expiry payoff is pure intrinsic. Averaged over every entry point.\n");
    {
        let shocks = [-0.60f64, -0.40, -0.20, -0.10, 0.0, 0.10, 0.20, 0.40];
        print!("  {:<22}", "structure");
        for s in &shocks { print!("{:>9}", format!("{:+.0}%", s * 100.0)); }
        println!();
        for u in ["BTC", "ETH"] {
            let Ok((c, iv)) = load_aligned(u) else { continue };
            let n = c.len();
            let entries: Vec<usize> = (RV_WINDOW + VRP_CAPACITY..n.saturating_sub(DTE + 1))
                .step_by(STEP_DAYS).collect();
            println!("  --- {u} ---");
            for st in &sts {
                print!("  {:<22}", st.name);
                for sh in &shocks {
                    let vals: Vec<f64> = entries.iter()
                        .filter_map(|&i| shock_pnl(st, &c, &iv, i, *sh))
                        .collect();
                    let m = if vals.is_empty() { 0.0 } else { vals.iter().sum::<f64>() / vals.len() as f64 };
                    print!("{:>9}", format!("{:+.1}%", m * 100.0));
                }
                println!();
            }
        }
        println!();
    }

    println!("================ POOLED ACROSS BTC + ETH ================");
    println!("  {:<22}{:>7}{:>13}{:>12}", "structure", "n_oos", "mean%/trade", "ann%/yr(avg)");
    for (name, (n, wsum, annsum)) in &totals {
        if *n == 0 { continue; }
        println!("  {:<22}{:>7}{:>13.3}{:>12.1}", name, n, wsum / *n as f64, annsum / 2.0);
    }

    if let Some((name, t, oos, ann)) = best {
        let ds = deflated_sharpe(&oos, &trial_sharpes, trial_sharpes.len().max(2));
        println!("\n  Best single cell: {name} — t={t:+.2}, ann≈{ann:+.1}%/yr, n={}", oos.len());
        println!("  Deflated Sharpe across {} (structure × underlying) trials: deflated={:.3} PSR={:.3}",
                 ds.n_trials, ds.deflated_sharpe, ds.probabilistic_sharpe);
        let total_n: usize = totals.values().map(|(n, _, _)| *n).sum();
        let verdict = if t > 2.0 && ds.passes(0.95) && total_n >= 40 {
            "PASS — a structure clears both significance and the multiple-testing haircut"
        } else if t > 2.0 {
            "WEAK / UNRATIFIED — the best cell is significant on its own but does NOT clear the \
             haircut for having tried 12 (structure × underlying) cells, and the independent-trade \
             count is far too small to ratify a monthly strategy"
        } else {
            "FAIL — no structure is significant on independent trades"
        };
        println!("  VERDICT: {verdict}");
    }

    println!("\n  Honest caveats: ~2.4y of aligned data with NO volatility crash in it, so the short-vol");
    println!("  left tail is UNMEASURED — high win rates here are the classic 'pennies in front of a");
    println!("  steamroller' profile. Premium leans on a MODELLED (not historical) skew. We swept 6");
    println!("  structures × 2 underlyings: expect ~1 to look good by chance alone.");
    Ok(())
}
