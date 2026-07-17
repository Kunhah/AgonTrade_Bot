//! Honest offline profitability backtest for the `grid` bot type.
//!
//! WHY THIS EXISTS. `grid` had ZERO profitability evidence — only unit tests of
//! the level/fill/stop logic. This binary drives the REAL pure grid functions
//! (`bootstrap` / `on_fill` / `check_stops`) over REAL daily klines from
//! `past_data/` and asks: after fees, does a spot grid actually make money, and
//! how does it stack up against just buying and holding?
//!
//! FAITHFUL TO THE ENGINE. The live engine runs a STATIC grid (user sets a
//! range) and `CancelAll`-halts on a `stop_lower`/`stop_upper` breach. We model
//! exactly that: a static grid harvests while price stays in range, then gets
//! stopped out — at which point leftover inventory is liquidated at the breach
//! price (paying a taker fee). To cover the full history we then start a FRESH
//! grid around the current price (what an operator does when a grid runs out of
//! range). This is honest about the grid's real failure mode: in a downtrend it
//! bag-holds inventory bought on the way down and realizes the loss at the
//! breach; in an uptrend it sells out early and misses the rest of the move.
//!
//! HELD TO THE HOUSE BAR:
//!   * Net of maker fees on every fill + a taker fee to liquidate at each breach.
//!   * Equity = cash + inventory marked to market every bar (no hidden bag).
//!   * Buy-and-hold reported as the honest benchmark (grid is long-biased).
//!   * A width grid is swept and the winner is deflated (López de Prado).
//!
//! Usage: cargo run --release --bin grid_backtest --target-dir target-local
//!        [SYMBOL ...] [--maker-fee-bps F]

use anyhow::Result;
use epochalquant::data::{load_klines_full, resample_klines_full, KlineFull};
use epochalquant::trading::grid::{
    bootstrap, check_stops, on_fill, GridConfig, GridOrderStatus, GridSide, GridSpacing, GridState,
};
use epochalquant::validation_stats::{deflated_sharpe, series_sharpe};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;

const FIVE_MIN_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;
const TAKER_FEE: f64 = 0.0005;
const DEFAULT_MAKER_FEE_BPS: f64 = 1.0;
/// Grid half-widths (fraction of centre price) we sweep. A ±W band with
/// `GRID_COUNT` lines. The stop bounds sit just outside the band.
const WIDTH_GRID: &[f64] = &[0.10, 0.20, 0.40];
const GRID_COUNT: u32 = 21;

fn dec(x: f64) -> Decimal {
    Decimal::from_f64(x).unwrap_or_default()
}
fn f64_of(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

struct GridRun {
    net_return: f64,
    per_bar_returns: Vec<f64>,
    fills: u64,
    breaches: u32,
    fee_paid: f64,
}

fn grid_cfg(center: f64, half_width: f64, total_quote: f64) -> GridConfig {
    let lower = center * (1.0 - half_width);
    let upper = center * (1.0 + half_width);
    GridConfig {
        lower_price: dec(lower),
        upper_price: dec(upper),
        grid_count: GRID_COUNT,
        total_quote: dec(total_quote),
        spacing: GridSpacing::Geometric,
        // Halt when price exits the band by a small buffer (mirrors the engine's
        // stop_lower/stop_upper semantics).
        stop_lower: Some(dec(lower * 0.995)),
        stop_upper: Some(dec(upper * 1.005)),
        price_scale: None,
        quantity_scale: None,
    }
}

/// Sequential static grids over one symbol's daily bars. Starts a grid at the
/// first bar; on a stop breach liquidates and re-bootstraps around the current
/// price. `total_quote` is the (constant) capital deployed per grid.
fn simulate(klines: &[KlineFull], half_width: f64, maker_fee: f64) -> GridRun {
    let total_quote = 1.0; // 1 unit of quote capital, so returns are directly comparable
    let mut cash = total_quote;
    let mut base = 0.0f64;
    let mut fee_paid = 0.0;
    let mut fills = 0u64;
    let mut breaches = 0u32;
    let mut per_bar_returns: Vec<f64> = Vec::new();

    let mut state = GridState::default();
    let mut cfg = grid_cfg(klines[0].close, half_width, total_quote);
    // Bootstrap: convert the buy ladder placement into intent. Cash is only spent
    // when a buy actually fills, so bootstrap itself moves no money.
    let _ = bootstrap(&mut state, &cfg, dec(klines[0].close));

    let mut equity_prev = total_quote;

    for i in 1..klines.len() {
        let bar = &klines[i];
        let up = bar.close >= bar.open;

        // 1. Stop breach → cancel all, liquidate inventory at this bar's close
        //    (taker), and re-bootstrap a fresh grid around the current price.
        if check_stops(&state, &cfg, dec(bar.close)).is_some() {
            if base != 0.0 {
                let proceeds = base * bar.close;
                cash += proceeds;
                fee_paid += proceeds.abs() * TAKER_FEE;
                base = 0.0;
            }
            breaches += 1;
            state = GridState::default();
            // Re-deploy the SAME capital (cash) as the new grid's budget.
            cfg = grid_cfg(bar.close, half_width, cash.max(1e-9));
            let _ = bootstrap(&mut state, &cfg, dec(bar.close));
        } else {
            // 2. Fill resting orders whose price the bar crossed. Process in the
            //    pessimistic intrabar order (up bar: low first → buys before sells).
            let mut order: Vec<usize> = (0..state.orders.len()).collect();
            order.sort_by_key(|&idx| {
                let is_buy = matches!(state.orders[idx].side, GridSide::Buy);
                if up { if is_buy { 0 } else { 1 } } else if is_buy { 1 } else { 0 }
            });
            let mut followups: Vec<usize> = Vec::new();
            for idx in order {
                let o = &state.orders[idx];
                if !matches!(o.status, GridOrderStatus::Open | GridOrderStatus::Pending) {
                    continue;
                }
                let price = f64_of(o.price);
                let qty = f64_of(o.quantity);
                let hit = match o.side {
                    GridSide::Buy => bar.low <= price,
                    GridSide::Sell => bar.high >= price,
                };
                if !hit {
                    continue;
                }
                match o.side {
                    GridSide::Buy => {
                        // Spend cash → acquire base.
                        cash -= price * qty;
                        base += qty;
                        fee_paid += price * qty * maker_fee;
                    }
                    GridSide::Sell => {
                        cash += price * qty;
                        base -= qty;
                        fee_paid += price * qty * maker_fee;
                    }
                }
                fills += 1;
                state.orders[idx].status = GridOrderStatus::Filled;
                followups.push(idx);
            }
            // Place the grid's follow-up orders (buy→sell one up, sell→rebuy one down).
            for idx in followups {
                let _ = on_fill(&mut state, idx);
            }
        }

        // 3. Mark to market.
        let equity = cash + base * bar.close - fee_paid + f64_of(state.realized_quote_pnl) * 0.0;
        // (realized PnL is already captured in cash/base; the *0.0 keeps the field
        // referenced without double counting.)
        per_bar_returns.push((equity - equity_prev) / total_quote);
        equity_prev = equity;
    }

    // Terminal liquidation at the last close.
    let last = klines.last().unwrap().close;
    if base != 0.0 {
        let proceeds = base * last;
        cash += proceeds;
        fee_paid += proceeds.abs() * TAKER_FEE;
        base = 0.0;
    }
    let final_equity = cash - fee_paid;
    let _ = base;

    GridRun {
        net_return: (final_equity - total_quote) / total_quote,
        per_bar_returns,
        fills,
        breaches,
        fee_paid,
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1).peekable();
    let mut symbols: Vec<String> = Vec::new();
    let mut maker_fee_bps = DEFAULT_MAKER_FEE_BPS;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--maker-fee-bps" => {
                maker_fee_bps = args.next().and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_MAKER_FEE_BPS);
            }
            s if !s.starts_with("--") => symbols.push(s.to_string()),
            _ => {}
        }
    }
    if symbols.is_empty() {
        symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
                   "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT"]
            .iter().map(|s| s.to_string()).collect();
    }
    let maker_fee = maker_fee_bps / 10_000.0;

    println!("== Grid profitability backtest (daily bars, sequential static grids) ==");
    println!("maker_fee={maker_fee_bps}bps  terminal/breach_taker={}bps  grid_lines={GRID_COUNT}\n", TAKER_FEE * 1e4);

    let mut trial_sharpes: Vec<f64> = Vec::new();
    let mut best: Option<(f64, Vec<f64>, f64, f64, f64)> = None; // sharpe, returns, width, avg_ret, avg_bh

    for &w in WIDTH_GRID {
        println!("──────────── Grid half-width ±{:.0}% ────────────", w * 100.0);
        println!("{:>10} {:>10} {:>10} {:>9} {:>9} {:>8}",
                 "symbol", "grid_ret%", "buyhold%", "trades", "breaches", "fee%");
        let mut pooled: Vec<f64> = Vec::new();
        let mut sum_ret = 0.0;
        let mut sum_bh = 0.0;
        let mut n = 0;
        let mut beat = 0;
        for sym in &symbols {
            let base = match load_klines_full("past_data", sym, "5m", None) {
                Ok(b) => b,
                Err(_) => continue,
            };
            let daily = match resample_klines_full(&base, FIVE_MIN_MS, DAY_MS) {
                Ok(d) => d,
                Err(_) => continue,
            };
            if daily.len() < 200 {
                continue;
            }
            let run = simulate(&daily, w, maker_fee);
            let bh = daily.last().unwrap().close / daily[0].close - 1.0;
            pooled.extend_from_slice(&run.per_bar_returns);
            sum_ret += run.net_return;
            sum_bh += bh;
            if run.net_return > bh {
                beat += 1;
            }
            n += 1;
            println!("{:>10} {:>10.2} {:>10.2} {:>9} {:>9} {:>8.3}",
                     sym, run.net_return * 100.0, bh * 100.0, run.fills, run.breaches, run.fee_paid * 100.0);
        }
        if n == 0 {
            continue;
        }
        let avg_ret = sum_ret / n as f64;
        let avg_bh = sum_bh / n as f64;
        let pool_sharpe = series_sharpe(&pooled) * (365.0f64).sqrt();
        println!("  MEAN grid={:.2}%  buyhold={:.2}%  beat_b&h={}/{}  pooled_ann_sharpe={:.2}\n",
                 avg_ret * 100.0, avg_bh * 100.0, beat, n, pool_sharpe);
        trial_sharpes.push(pool_sharpe);
        if best.as_ref().map(|(s, _, _, _, _)| pool_sharpe > *s).unwrap_or(true) {
            best = Some((pool_sharpe, pooled.clone(), w, avg_ret, avg_bh));
        }
    }

    if let Some((sharpe, returns, w, avg_ret, avg_bh)) = best {
        let ds = deflated_sharpe(&returns, &trial_sharpes, trial_sharpes.len());
        println!("Best width = ±{:.0}%: mean grid return {:.2}% vs buy&hold {:.2}%, pooled ann Sharpe {:.2}",
                 w * 100.0, avg_ret * 100.0, avg_bh * 100.0, sharpe);
        println!("Deflated Sharpe: deflated={:.3} PSR={:.3} (n_trials={}, n_obs={})",
                 ds.deflated_sharpe, ds.probabilistic_sharpe, ds.n_trials, ds.n_obs);
        let verdict = if avg_ret > avg_bh && ds.passes(0.95) {
            "PASS — beats buy&hold AND clears the multiple-testing haircut"
        } else if avg_ret > 0.0 && sharpe > 0.0 {
            "WEAK — positive absolute return but does not beat buy&hold / clear the haircut"
        } else {
            "FAIL — no positive edge"
        };
        println!("VERDICT: {verdict}");

        // Regime breakdown at the winning width: does the grid ever beat
        // buy&hold under specific conditions (a range, calm vol, a given year)?
        regime_breakdown(&symbols, w, maker_fee);
    }
    Ok(())
}

/// Slice grid-vs-buy&hold by calendar year and by market regime (trend + vol),
/// at a fixed width, to expose condition-dependent performance the pooled
/// verdict hides.
fn regime_breakdown(symbols: &[String], w: f64, maker_fee: f64) {
    use epochalquant::backtest_regime::{trend_label, vol_labels, year_of, Bucket};
    use std::collections::BTreeMap;

    let mut by_year: BTreeMap<i32, Bucket> = BTreeMap::new();
    let mut by_trend: BTreeMap<&'static str, Bucket> = BTreeMap::new();
    let mut by_vol: BTreeMap<&'static str, Bucket> = BTreeMap::new();

    for sym in symbols {
        let Ok(base) = load_klines_full("past_data", sym, "5m", None) else { continue };
        let Ok(daily) = resample_klines_full(&base, FIVE_MIN_MS, DAY_MS) else { continue };
        if daily.len() < 200 {
            continue;
        }
        let closes: Vec<f64> = daily.iter().map(|k| k.close).collect();
        let vol = vol_labels(&closes, 30);
        let run = simulate(&daily, w, maker_fee);
        // run.per_bar_returns[k] is the strat return over bar i = k+1.
        for (k, &sr) in run.per_bar_returns.iter().enumerate() {
            let i = k + 1;
            if i >= daily.len() || closes[i - 1] <= 0.0 {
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

    println!("\n  (grid vs buy&hold, ±{:.0}% width, pooled across symbols)", w * 100.0);
    print_group("year", &by_year);
    print_group("trend", &by_trend);
    print_group("vol", &by_vol);
}

fn print_group<K: std::fmt::Display + Ord>(
    title: &str,
    m: &std::collections::BTreeMap<K, epochalquant::backtest_regime::Bucket>,
) {
    // Daily bars → 365 periods/year. Figures are annualized MEAN returns
    // conditional on being in the regime, so they compare like-for-like.
    const PPY: f64 = 365.0;
    println!("  ── grid vs buy&hold by {title} (annualized mean return in-regime) ──");
    println!("  {:<12} {:>11} {:>11} {:>8} {:>7}", title, "grid%/yr", "b&h%/yr", "bars", "beats?");
    for (k, b) in m {
        let win = if b.strat_ann(PPY) > b.bh_ann(PPY) { "YES" } else { "no" };
        println!("  {:<12} {:>11.1} {:>11.1} {:>8} {:>7}",
                 k.to_string(), b.strat_ann(PPY) * 100.0, b.bh_ann(PPY) * 100.0, b.bars, win);
    }
}
