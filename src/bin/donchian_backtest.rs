//! Committed, reproducible profitability verdict for the `donchian` (Turtle
//! breakout) bot type.
//!
//! WHY THIS EXISTS. Donchian's only profitability check was an `#[ignore]`d
//! in-module test that PRINTS returns but never asserts a verdict, isn't run in
//! CI, and — unlike the signal pipeline — applies NO overfitting haircut to its
//! 3-config × 10-symbol sweep. That is exactly the multiple-testing setup the
//! repo's `validation_stats` deflated Sharpe was built to discount. This binary
//! promotes that self-check to a first-class, offline verdict: it drives the
//! REAL `decide` state machine over real daily klines from `past_data/`, marks
//! to market net of a 10bps taker round-trip, compares to buy-and-hold, and then
//! passes the winning config through the deflated / probabilistic Sharpe.
//!
//! Usage: cargo run --release --bin donchian_backtest --target-dir target-local

use anyhow::Result;
use epochalquant::data::{load_klines_full, resample_klines_full, KlineFull};
use epochalquant::trading::donchian::{
    decide, DonchianAction, DonchianConfig, DonchianQuote, DonchianState,
};
use epochalquant::validation_stats::{deflated_sharpe, series_sharpe};
use rust_decimal::Decimal;

const FIVE_MIN_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;
/// Taker cost per side (10 bps round trip), matching the module's `TAKER_RT`.
const FEE_PER_SIDE: f64 = 0.0005;

struct BtResult {
    symbol: String,
    total_return: f64,
    buyhold_return: f64,
    trades: u32,
    win_rate: f64,
    sharpe: f64,
    per_bar: Vec<f64>,
}

fn load_daily(symbol: &str) -> Option<Vec<KlineFull>> {
    let base = load_klines_full("past_data", symbol, "5m", None).ok()?;
    resample_klines_full(&base, FIVE_MIN_MS, DAY_MS).ok()
}

/// Faithful port of the module's in-test backtest driver (kept identical so this
/// verdict matches the self-check), plus it returns the per-bar return series so
/// the caller can deflate the Sharpe across the config×symbol trials.
fn backtest(symbol: &str, klines: &[KlineFull], cfg: &DonchianConfig) -> Option<BtResult> {
    let warmup = cfg.max_lookback() + 1;
    if klines.len() < warmup + 30 {
        return None;
    }
    let n = klines.len();
    let win_high = |i: usize, p: usize| -> f64 {
        klines[(i - p)..i].iter().map(|k| k.high).fold(f64::NEG_INFINITY, f64::max)
    };
    let win_low = |i: usize, p: usize| -> f64 {
        klines[(i - p)..i].iter().map(|k| k.low).fold(f64::INFINITY, f64::min)
    };

    let mut state = DonchianState::default();
    let mut equity = 1.0_f64;
    let mut daily_rets: Vec<f64> = Vec::new();
    let mut held: f64 = 0.0;

    for i in warmup..n {
        if held != 0.0 {
            let r = held * (klines[i].close / klines[i - 1].close - 1.0);
            equity *= 1.0 + r;
            daily_rets.push(r);
        } else {
            daily_rets.push(0.0);
        }

        let atr = cfg.atr_period.and_then(|p| {
            if p == 0 || i < p + 1 {
                return None;
            }
            let mut sum = 0.0;
            for j in (i - p)..i {
                let h = klines[j].high;
                let l = klines[j].low;
                let pc = klines[j - 1].close;
                sum += (h - l).max((h - pc).abs()).max((l - pc).abs());
            }
            Some(sum / p as f64)
        });
        let (fh, fl) = match cfg.failsafe_period {
            Some(p) if p > 0 && i >= p => (Some(win_high(i, p)), Some(win_low(i, p))),
            _ => (None, None),
        };
        let q = DonchianQuote {
            price: klines[i].close,
            entry_high: win_high(i, cfg.entry_period),
            entry_low: win_low(i, cfg.entry_period),
            exit_high: win_high(i, cfg.exit_period),
            exit_low: win_low(i, cfg.exit_period),
            failsafe_high: fh,
            failsafe_low: fl,
            atr,
            now_ms: klines[i].open_time,
        };
        let actions = decide(&mut state, cfg, &q);
        for a in &actions {
            let real = !matches!(
                a,
                DonchianAction::Open { phantom: true, .. } | DonchianAction::Close { phantom: true, .. }
            );
            if real {
                equity *= 1.0 - FEE_PER_SIDE;
                // Reflect the fee hit in the return series too (so Sharpe is net).
                if let Some(last) = daily_rets.last_mut() {
                    *last -= FEE_PER_SIDE;
                }
            }
        }
        held = match &state.position {
            Some(p) if !p.phantom => p.dir,
            _ => 0.0,
        };
    }

    let bh_last = klines[n - 1].close / klines[warmup].close;
    let buyhold_return = bh_last - 1.0;
    let mean = daily_rets.iter().sum::<f64>() / daily_rets.len().max(1) as f64;
    let var = daily_rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / daily_rets.len().max(1) as f64;
    let sd = var.sqrt();
    let sharpe = if sd > 0.0 { mean / sd * (365.0_f64).sqrt() } else { 0.0 };

    Some(BtResult {
        symbol: symbol.to_string(),
        total_return: equity - 1.0,
        buyhold_return,
        trades: state.trades,
        win_rate: if state.trades > 0 { state.wins as f64 / state.trades as f64 } else { 0.0 },
        sharpe,
        per_bar: daily_rets,
    })
}

fn dec(x: f64) -> Decimal {
    rust_decimal::prelude::FromPrimitive::from_f64(x).unwrap_or_default()
}

fn main() -> Result<()> {
    let symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
                   "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT"];

    let configs: Vec<(&str, DonchianConfig)> = vec![
        ("classic 20/10", DonchianConfig {
            entry_period: 20, exit_period: 10, order_size_base: dec(1.0),
            allow_short: false, trade_dependency: false, failsafe_period: None,
            atr_period: None, stop_atr_mult: None, quantity_scale: None,
        }),
        ("+trade-dep +55 failsafe", DonchianConfig {
            entry_period: 20, exit_period: 10, order_size_base: dec(1.0),
            allow_short: false, trade_dependency: true, failsafe_period: Some(55),
            atr_period: None, stop_atr_mult: None, quantity_scale: None,
        }),
        ("+2N ATR stop", DonchianConfig {
            entry_period: 20, exit_period: 10, order_size_base: dec(1.0),
            allow_short: false, trade_dependency: false, failsafe_period: None,
            atr_period: Some(20), stop_atr_mult: Some(dec(2.0)), quantity_scale: None,
        }),
    ];

    println!("== Donchian (Turtle breakout) — committed offline verdict ==");
    println!("   Daily bars from past_data/, long-only, net of 10bps taker round-trip, vs buy&hold.\n");

    // Collect every (config, symbol) trial for the deflated-Sharpe haircut.
    let mut all_trial_sharpes: Vec<f64> = Vec::new();
    let mut best: Option<(String, f64, Vec<f64>, f64, f64, usize, usize)> = None;
    // (name, pooled_sharpe, pooled_returns, avg_strat, avg_bh, beat, n)

    for (name, cfg) in &configs {
        println!("──────────── {name} ────────────");
        println!("  {:<10} {:>9} {:>9} {:>7} {:>6} {:>7}", "symbol", "strat", "buy&hold", "trades", "win%", "Sharpe");
        let mut rows: Vec<BtResult> = Vec::new();
        for sym in &symbols {
            let Some(kl) = load_daily(sym) else { continue };
            let Some(r) = backtest(sym, &kl, cfg) else { continue };
            println!("  {:<10} {:>8.1}% {:>8.1}% {:>7} {:>5.0}% {:>7.2}",
                     r.symbol, r.total_return * 100.0, r.buyhold_return * 100.0,
                     r.trades, r.win_rate * 100.0, r.sharpe);
            all_trial_sharpes.push(r.sharpe);
            rows.push(r);
        }
        if rows.is_empty() {
            continue;
        }
        let n = rows.len();
        let avg_s = rows.iter().map(|r| r.total_return).sum::<f64>() / n as f64;
        let avg_bh = rows.iter().map(|r| r.buyhold_return).sum::<f64>() / n as f64;
        let beat = rows.iter().filter(|r| r.total_return > r.buyhold_return).count();
        // Pool per-bar returns across symbols for this config's Sharpe.
        let mut pooled: Vec<f64> = Vec::new();
        for r in &rows { pooled.extend_from_slice(&r.per_bar); }
        let pooled_sharpe = series_sharpe(&pooled) * (365.0f64).sqrt();
        println!("  AVERAGE strat={:+.1}%  buy&hold={:+.1}%  beat_b&h={beat}/{n}  pooled_ann_sharpe={:.2}\n",
                 avg_s * 100.0, avg_bh * 100.0, pooled_sharpe);
        if best.as_ref().map(|b| pooled_sharpe > b.1).unwrap_or(true) {
            best = Some((name.to_string(), pooled_sharpe, pooled, avg_s, avg_bh, beat, n));
        }
    }

    if let Some((name, sharpe, returns, avg_s, avg_bh, beat, n)) = best {
        let ds = deflated_sharpe(&returns, &all_trial_sharpes, all_trial_sharpes.len());
        println!("================ COMMITTED VERDICT ================");
        println!("  Best config: {name} — pooled ann Sharpe {sharpe:.2}, mean strat {:+.1}% vs buy&hold {:+.1}%, beat {beat}/{n}",
                 avg_s * 100.0, avg_bh * 100.0);
        println!("  Deflated Sharpe across {} trials: deflated={:.3} PSR={:.3} (n_obs={})",
                 ds.n_trials, ds.deflated_sharpe, ds.probabilistic_sharpe, ds.n_obs);
        let verdict = if avg_s > avg_bh && ds.passes(0.95) {
            "PASS — beats buy&hold AND clears the multiple-testing haircut at 95%"
        } else if avg_s > avg_bh && sharpe > 0.0 {
            "MIXED — beats buy&hold on return but does NOT clear the overfitting haircut; \
             trend-following's value here is drawdown control, not a haircut-proof return edge"
        } else if sharpe > 0.0 {
            "WEAK — positive but neither beats buy&hold nor clears the haircut"
        } else {
            "FAIL — no positive edge"
        };
        println!("  {verdict}");
    }

    // Regime breakdown (classic 20/10 — most trades → cleanest per-regime read):
    // in which conditions does the breakout beat buy&hold?
    let classic = DonchianConfig {
        entry_period: 20, exit_period: 10, order_size_base: dec(1.0),
        allow_short: false, trade_dependency: false, failsafe_period: None,
        atr_period: None, stop_atr_mult: None, quantity_scale: None,
    };
    regime_breakdown(&symbols, &classic);
    Ok(())
}

/// Slice Donchian-vs-buy&hold by year and market regime (trend + vol) to expose
/// when a long-only trend follower actually helps. Uses the classic 20/10 config.
fn regime_breakdown(symbols: &[&str], cfg: &DonchianConfig) {
    use epochalquant::backtest_regime::{trend_label, vol_labels, year_of, Bucket};
    use std::collections::BTreeMap;

    let warmup = cfg.max_lookback() + 1;
    let mut by_year: BTreeMap<i32, Bucket> = BTreeMap::new();
    let mut by_trend: BTreeMap<&'static str, Bucket> = BTreeMap::new();
    let mut by_vol: BTreeMap<&'static str, Bucket> = BTreeMap::new();

    for &sym in symbols {
        let Some(daily) = load_daily(sym) else { continue };
        let Some(r) = backtest(sym, &daily, cfg) else { continue };
        let closes: Vec<f64> = daily.iter().map(|k| k.close).collect();
        let vol = vol_labels(&closes, 30);
        // r.per_bar[j] is the strat return over bar i = warmup + j.
        for (j, &sr) in r.per_bar.iter().enumerate() {
            let i = warmup + j;
            if i >= daily.len() || i == 0 || closes[i - 1] <= 0.0 {
                continue;
            }
            let bh = closes[i] / closes[i - 1] - 1.0;
            by_year.entry(year_of(daily[i].open_time)).or_default().push(sr, bh);
            let tl = trend_label(&closes, i, 60, 0.15);
            if tl != "warmup" {
                by_trend.entry(tl).or_default().push(sr, bh);
            }
            if vol[i] != "warmup" {
                by_vol.entry(vol[i]).or_default().push(sr, bh);
            }
        }
    }

    println!("\n  (Donchian classic 20/10 vs buy&hold, pooled across symbols)");
    print_group("year", &by_year);
    print_group("trend", &by_trend);
    print_group("vol", &by_vol);
}

fn print_group<K: std::fmt::Display + Ord>(
    title: &str,
    m: &std::collections::BTreeMap<K, epochalquant::backtest_regime::Bucket>,
) {
    // Daily bars → 365 periods/year. Annualized MEAN return conditional on regime.
    const PPY: f64 = 365.0;
    println!("  ── Donchian vs buy&hold by {title} (annualized mean return in-regime) ──");
    println!("  {:<12} {:>11} {:>11} {:>8} {:>7}", title, "donch%/yr", "b&h%/yr", "bars", "beats?");
    for (k, b) in m {
        let win = if b.strat_ann(PPY) > b.bh_ann(PPY) { "YES" } else { "no" };
        println!("  {:<12} {:>11.1} {:>11.1} {:>8} {:>7}",
                 k.to_string(), b.strat_ann(PPY) * 100.0, b.bh_ann(PPY) * 100.0, b.bars, win);
    }
}
