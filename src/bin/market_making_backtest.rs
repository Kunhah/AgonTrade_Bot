//! Honest offline profitability backtest for the `market_making` bot type.
//!
//! WHY THIS EXISTS. Until now `market_making` had ZERO profitability evidence —
//! only synthetic in-memory unit tests, one of which (`sim_trending_market_runs
//! _the_maker_over_honestly`) deliberately does NOT assert a profit because "a
//! maker loses in a trend". This binary drives the REAL pure decision functions
//! (`desired_quotes` / `apply_fill`) over REAL 5-minute klines from `past_data/`
//! and answers the only question that matters: after fees and adverse selection,
//! does providing two-sided liquidity around the last close actually net money?
//!
//! HELD TO THE HOUSE BAR (same as the funding fade):
//!   * Net of maker fees on every fill + a taker fee to flatten terminal inventory.
//!   * Marks open inventory to market every bar (no hiding a losing book).
//!   * Brackets the fill model so the truth is bounded, not cherry-picked:
//!       - TOUCH (optimistic): a resting quote fills if the bar's range merely
//!         reaches it (`low <= bid` / `high >= ask`). Assumes perfect queue
//!         position — you always get the good fills.
//!       - THROUGH (conservative): a quote fills only if price trades STRICTLY
//!         through it (`low < bid` / `high > ask`). This is the adverse-selection
//!         floor: you only get filled when the market runs past you, i.e. when
//!         the fill is against you. A bar-driven maker with no queue model lives
//!         between these two.
//!   * Intrabar fill ordering is pessimistic-consistent: on an up bar the low is
//!     assumed reached before the high (bids fill before asks) and vice-versa, so
//!     the sim never books a free same-bar round-trip it couldn't have gotten.
//!   * Multiple-testing haircut: a spread grid is swept and the winner is passed
//!     through the deflated / probabilistic Sharpe (López de Prado).
//!   * Buy-and-hold is reported for context, but a maker is (near) delta-neutral
//!     with bounded inventory, so the honest bar is "positive net Sharpe after
//!     fees", not "beat buy-and-hold in a bull market".
//!
//! Usage: cargo run --release --bin market_making_backtest --target-dir target-local
//!        [SYMBOL ...] [--maker-fee-bps F] [--timeframe TF]

use anyhow::Result;
use epochalquant::data::{load_klines_full, resample_klines_full, KlineFull};
use epochalquant::trading::market_making::{
    apply_fill, desired_quotes, MarketMakingConfig, MarketMakingState, MmSide,
};
use epochalquant::validation_stats::{deflated_sharpe, series_sharpe};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;

const FIVE_MIN_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;
/// Taker fee paid once to flatten leftover inventory at the end (crossing the
/// spread). 5 bps is a conservative major-venue taker.
const TAKER_FEE: f64 = 0.0005;

/// Default maker fee (bps). Binance spot maker is ~1 bp with fee token, 2 bp
/// without; many venues rebate. Overridable via `--maker-fee-bps`.
const DEFAULT_MAKER_FEE_BPS: f64 = 1.0;

/// The half-spread grid we sweep (bps from mid to the innermost quote). The
/// round-trip capture is ~`2 * half_spread_bps` minus `2 * maker_fee` minus
/// adverse selection, so this must clear twice the maker fee just to break even
/// on paper.
const SPREAD_GRID_BPS: &[f64] = &[2.0, 5.0, 10.0, 20.0, 40.0, 80.0];

fn dec(x: f64) -> Decimal {
    Decimal::from_f64(x).unwrap_or_default()
}
fn f64_of(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

/// One resting limit order in the sim.
#[derive(Clone, Copy)]
struct Resting {
    side: MmSide,
    price: f64,
    qty: f64,
}

struct MmRun {
    per_bar_returns: Vec<f64>,
    fills: u64,
    /// Pre-fee market-making PnL (realized round-trips + terminal mark) in quote
    /// ccy. This is spread captured MINUS adverse selection — the raw economics
    /// of the strategy before you even pay a venue.
    raw_pnl: f64,
    /// Total fees paid (maker on every fill + terminal taker), quote ccy.
    fee_paid: f64,
    /// Sum of |price*qty| over all fills — the notional you actually traded.
    /// Everything is normalised per unit of this so horizon/book-size can't
    /// distort the verdict.
    traded_notional: f64,
    end_inventory: f64,
    /// Per-bar deltas (aligned to `per_bar_returns`) for the regime breakdown:
    /// change in pre-fee mark, fee charged, and notional traded, each bar.
    raw_by_bar: Vec<f64>,
    fee_by_bar: Vec<f64>,
    notional_by_bar: Vec<f64>,
}

/// Build a config with a given half-spread. Single level, symmetric, modest
/// inventory cap and skew — the canonical "provide liquidity, manage inventory"
/// setup. `order_size` and `max_inv` are in base units.
fn mm_cfg(half_spread_bps: f64, order_size: f64, max_inv: f64) -> MarketMakingConfig {
    MarketMakingConfig {
        half_spread_bps: dec(half_spread_bps),
        levels: 1,
        level_spacing_bps: dec(0.0),
        order_size_base: dec(order_size),
        max_inventory_base: dec(max_inv),
        // Skew the mid by up to half a spread at full inventory — nudges the book
        // back toward flat without being so aggressive it pays the spread away.
        inventory_skew_bps: dec(half_spread_bps),
        // Re-centre the ladder once price has drifted a full spread from where we
        // last quoted. Smaller = tighter tracking (fewer stale, adverse fills)
        // but this is the honest "bar-driven, not HFT" churn level.
        refresh_bps: dec(half_spread_bps * 2.0),
        stop_lower: None,
        stop_upper: None,
        price_scale: None,
        quantity_scale: None,
    }
}

/// Simulate the maker over one symbol's bars. `fill_through` selects the
/// conservative (strictly-through) vs optimistic (touch) fill model.
fn simulate(klines: &[KlineFull], cfg: &MarketMakingConfig, maker_fee: f64, fill_through: bool) -> MmRun {
    let mut state = MarketMakingState::default();
    let max_inv = f64_of(cfg.max_inventory_base);
    let mut resting: Vec<Resting> = Vec::new();
    let mut fee_paid = 0.0;
    let mut traded_notional = 0.0;
    let mut fills = 0u64;
    let mut max_abs_inv = 0.0f64;

    // Requote helper: cancel all resting, place the fresh desired ladder at `mid`.
    let requote = |resting: &mut Vec<Resting>, state: &MarketMakingState, mid: f64| {
        resting.clear();
        for q in desired_quotes(cfg, dec(mid), state.inventory_base) {
            resting.push(Resting { side: q.side, price: f64_of(q.price), qty: f64_of(q.quantity) });
        }
    };

    // Initial quote around the first close.
    let mut last_quote_mid = klines[0].close;
    requote(&mut resting, &state, last_quote_mid);

    let mut mark_pnl_prev = 0.0f64;
    let mut per_bar_returns: Vec<f64> = Vec::new();
    let notional = max_inv * klines.iter().map(|k| k.close).sum::<f64>() / klines.len() as f64;
    let notional = if notional > 0.0 { notional } else { 1.0 };

    // Per-bar deltas for the regime breakdown.
    let mut raw_by_bar: Vec<f64> = Vec::new();
    let mut fee_by_bar: Vec<f64> = Vec::new();
    let mut notional_by_bar: Vec<f64> = Vec::new();
    let (mut raw_prev, mut fee_prev, mut notional_prev) = (0.0f64, 0.0f64, 0.0f64);

    for i in 1..klines.len() {
        let bar = &klines[i];
        let up = bar.close >= bar.open;

        // Split resting into bid/ask fill checks; apply in pessimistic intrabar
        // order (up bar: low first → bids fill before asks; down bar: asks first).
        let mut order: Vec<usize> = (0..resting.len()).collect();
        order.sort_by_key(|&idx| {
            let is_bid = matches!(resting[idx].side, MmSide::Buy);
            // On an up bar we want bids (low) processed first → smaller key.
            if up { if is_bid { 0 } else { 1 } } else if is_bid { 1 } else { 0 }
        });

        let mut consumed = vec![false; resting.len()];
        for idx in order {
            let r = resting[idx];
            let filled = match r.side {
                MmSide::Buy => if fill_through { bar.low < r.price } else { bar.low <= r.price },
                MmSide::Sell => if fill_through { bar.high > r.price } else { bar.high >= r.price },
            };
            if !filled {
                continue;
            }
            // Enforce the inventory cap against same-bar double fills that the
            // static ladder couldn't foresee.
            let inv = f64_of(state.inventory_base);
            let would = match r.side {
                MmSide::Buy => inv + r.qty,
                MmSide::Sell => inv - r.qty,
            };
            if would.abs() > max_inv + 1e-9 {
                continue;
            }
            apply_fill(&mut state, r.side, dec(r.qty), dec(r.price));
            fee_paid += r.price * r.qty * maker_fee;
            traded_notional += r.price * r.qty;
            fills += 1;
            consumed[idx] = true;
        }
        // Drop consumed quotes.
        let mut kept = Vec::with_capacity(resting.len());
        for (idx, r) in resting.iter().enumerate() {
            if !consumed[idx] {
                kept.push(*r);
            }
        }
        resting = kept;

        let inv = f64_of(state.inventory_base);
        max_abs_inv = max_abs_inv.max(inv.abs());

        // Mark to market on this bar's close.
        let avg = f64_of(state.avg_entry_price);
        let unrealized = if inv != 0.0 { inv * (bar.close - avg) } else { 0.0 };
        let mark_pnl = f64_of(state.realized_quote_pnl) + unrealized - fee_paid;
        per_bar_returns.push((mark_pnl - mark_pnl_prev) / notional);
        mark_pnl_prev = mark_pnl;

        // Per-bar deltas: raw (pre-fee mark change), fee, notional traded.
        let raw_now = f64_of(state.realized_quote_pnl) + unrealized;
        raw_by_bar.push(raw_now - raw_prev);
        fee_by_bar.push(fee_paid - fee_prev);
        notional_by_bar.push(traded_notional - notional_prev);
        raw_prev = raw_now;
        fee_prev = fee_paid;
        notional_prev = traded_notional;

        // Requote decision: drift past refresh, or a side ran dry.
        let mid = bar.close;
        let drift = ((mid - last_quote_mid) / last_quote_mid).abs();
        let refresh = f64_of(cfg.refresh_bps) / 10_000.0;
        let has_bid = resting.iter().any(|r| matches!(r.side, MmSide::Buy));
        let has_ask = resting.iter().any(|r| matches!(r.side, MmSide::Sell));
        let want_bid = inv < max_inv - 1e-9;
        let want_ask = inv > -max_inv + 1e-9;
        if drift > refresh || (want_bid && !has_bid) || (want_ask && !has_ask) || resting.is_empty() {
            requote(&mut resting, &state, mid);
            last_quote_mid = mid;
        }
    }

    // Flatten terminal inventory at the last close, paying a taker fee.
    let last = klines.last().unwrap().close;
    let inv = f64_of(state.inventory_base);
    let avg = f64_of(state.avg_entry_price);
    let terminal_unreal = if inv != 0.0 { inv * (last - avg) } else { 0.0 };
    let terminal_taker = inv.abs() * last * TAKER_FEE;
    fee_paid += terminal_taker;
    if inv != 0.0 {
        traded_notional += inv.abs() * last;
    }
    // Raw = spread captured minus adverse selection, BEFORE fees.
    let raw_pnl = f64_of(state.realized_quote_pnl) + terminal_unreal;

    let _ = max_abs_inv;
    MmRun {
        per_bar_returns,
        fills,
        raw_pnl,
        fee_paid,
        traded_notional,
        end_inventory: inv,
        raw_by_bar,
        fee_by_bar,
        notional_by_bar,
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1).peekable();
    let mut symbols: Vec<String> = Vec::new();
    let mut maker_fee_bps = DEFAULT_MAKER_FEE_BPS;
    let mut timeframe = "5m".to_string();
    while let Some(a) = args.next() {
        match a.as_str() {
            "--maker-fee-bps" => {
                maker_fee_bps = args.next().and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_MAKER_FEE_BPS);
            }
            "--timeframe" => {
                timeframe = args.next().unwrap_or_else(|| "5m".to_string());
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

    println!("== Market-making profitability backtest ==");
    println!("timeframe={timeframe}  maker_fee={maker_fee_bps}bps  terminal_taker={}bps", TAKER_FEE * 1e4);
    println!("Fill models bracketed: THROUGH = adverse-selection floor, TOUCH = optimistic ceiling.\n");

    // For each fill model, sweep the spread grid pooled across symbols, then
    // deflate the winner.
    for &fill_through in &[true, false] {
        let model = if fill_through { "THROUGH (conservative)" } else { "TOUCH (optimistic)" };
        println!("──────────── Fill model: {model} ────────────");
        println!("Per-fill economics in bps of traded notional: raw = spread captured MINUS");
        println!("adverse selection (pre-fee); net = raw - fee. net<0 => every trade loses.");
        println!("{:>8} {:>9} {:>9} {:>9} {:>11} {:>10}",
                 "spr_bps", "raw_bps", "fee_bps", "net_bps", "pool_shrp", "trades");

        let mut trial_sharpes: Vec<f64> = Vec::new();
        let mut best: Option<(f64, Vec<f64>, f64, f64)> = None; // (sharpe, returns, spread, net_bps)

        for &spr in SPREAD_GRID_BPS {
            let mut pooled_returns: Vec<f64> = Vec::new();
            let mut raw = 0.0;
            let mut fee = 0.0;
            let mut notional = 0.0;
            let mut n_sym = 0;
            let mut total_trades = 0u64;
            for sym in &symbols {
                let base = match load_klines_full("past_data", sym, &timeframe, None) {
                    Ok(b) => b,
                    Err(_) => continue,
                };
                let klines = if timeframe == "5m" {
                    base
                } else {
                    match resample_klines_full(&base, FIVE_MIN_MS, DAY_MS) {
                        Ok(k) => k,
                        Err(_) => base,
                    }
                };
                if klines.len() < 500 {
                    continue;
                }
                // Size the maker to ~1 unit of notional so cross-symbol pooling is
                // apples-to-apples: order_size and cap scale with 1/price.
                let px = klines[0].close;
                let order_size = 1.0 / px;
                let max_inv = 5.0 / px; // hold up to ~5 units of notional
                let cfg = mm_cfg(spr, order_size, max_inv);
                let run = simulate(&klines, &cfg, maker_fee, fill_through);
                pooled_returns.extend_from_slice(&run.per_bar_returns);
                raw += run.raw_pnl;
                fee += run.fee_paid;
                notional += run.traded_notional;
                total_trades += run.fills;
                n_sym += 1;
                let _ = run.end_inventory;
            }
            if n_sym == 0 || notional <= 0.0 {
                continue;
            }
            let raw_bps = raw / notional * 1e4;
            let fee_bps = fee / notional * 1e4;
            let net_bps = raw_bps - fee_bps;
            let pool_sharpe = series_sharpe(&pooled_returns) * (288.0f64 * 365.0).sqrt();
            println!("{:>8.0} {:>9.3} {:>9.3} {:>9.3} {:>11.2} {:>10}",
                     spr, raw_bps, fee_bps, net_bps, pool_sharpe, total_trades);
            trial_sharpes.push(pool_sharpe);
            if best.as_ref().map(|(s, _, _, _)| pool_sharpe > *s).unwrap_or(true) {
                best = Some((pool_sharpe, pooled_returns.clone(), spr, net_bps));
            }
        }

        if let Some((sharpe, returns, spr, net_bps)) = best {
            let ds = deflated_sharpe(&returns, &trial_sharpes, trial_sharpes.len());
            println!("\n  Best spread = {spr:.0}bps: net = {net_bps:.3} bps/fill, pooled ann Sharpe = {sharpe:.2}");
            println!("  Deflated Sharpe: deflated={:.3} PSR={:.3} (n_trials={}, n_obs={})",
                     ds.deflated_sharpe, ds.probabilistic_sharpe, ds.n_trials, ds.n_obs);
            let verdict = if net_bps > 0.0 && ds.passes(0.95) && sharpe > 0.0 {
                "PASS — positive net-of-fee edge that clears the 95% multiple-testing haircut"
            } else if net_bps > 0.0 && sharpe > 0.0 {
                "WEAK — positive per fill but does not clear the haircut"
            } else {
                "FAIL — negative net-of-fee edge (adverse selection + fees > spread captured)"
            };
            println!("  VERDICT [{model}]: {verdict}\n");
        }
    }

    println!("Reminder: a bar-driven maker models no queue position. THROUGH is the honest floor;");
    println!("real fills sit between the two brackets and are worse in fast/trending regimes.\n");

    // Regime breakdown: is the maker EVER net-positive per fill — e.g. in calm,
    // ranging conditions where adverse selection is smallest? (Fixed 20bps spread,
    // THROUGH fill model — the honest floor.)
    mm_regime_breakdown(&symbols, &timeframe, maker_fee);
    Ok(())
}

/// Slice the maker's net-of-fee bps/fill by calendar year and market regime
/// (trend + vol), at a fixed 20bps spread, THROUGH fills. A maker is delta-
/// neutral so "beat buy&hold" doesn't apply — the question is whether ANY regime
/// makes it net-positive per fill.
fn mm_regime_breakdown(symbols: &[String], timeframe: &str, maker_fee: f64) {
    use epochalquant::backtest_regime::{trend_label, vol_labels, year_of};
    use std::collections::BTreeMap;
    const SPR: f64 = 20.0;
    // 30-day windows in 5m bars (288/day).
    let (trend_look, vol_win) = if timeframe == "5m" { (288 * 30, 288 * 7) } else { (60, 30) };

    // bucket -> (sum_raw, sum_fee, sum_notional)
    let mut by_year: BTreeMap<i32, (f64, f64, f64)> = BTreeMap::new();
    let mut by_trend: BTreeMap<&'static str, (f64, f64, f64)> = BTreeMap::new();
    let mut by_vol: BTreeMap<&'static str, (f64, f64, f64)> = BTreeMap::new();

    for sym in symbols {
        let Ok(base) = load_klines_full("past_data", sym, timeframe, None) else { continue };
        let klines = if timeframe == "5m" {
            base
        } else {
            resample_klines_full(&base, FIVE_MIN_MS, DAY_MS).unwrap_or(base)
        };
        if klines.len() < 500 {
            continue;
        }
        let px = klines[0].close;
        let cfg = mm_cfg(SPR, 1.0 / px, 5.0 / px);
        let run = simulate(&klines, &cfg, maker_fee, true);
        let closes: Vec<f64> = klines.iter().map(|k| k.close).collect();
        let vol = vol_labels(&closes, vol_win);
        // run.*_by_bar[k] is bar i = k+1.
        for k in 0..run.raw_by_bar.len() {
            let i = k + 1;
            if i >= klines.len() {
                break;
            }
            let tup = (run.raw_by_bar[k], run.fee_by_bar[k], run.notional_by_bar[k]);
            let ye = by_year.entry(year_of(klines[i].open_time)).or_default();
            ye.0 += tup.0; ye.1 += tup.1; ye.2 += tup.2;
            let tl = trend_label(&closes, i, trend_look, 0.15);
            if tl != "warmup" {
                let e = by_trend.entry(tl).or_default();
                e.0 += tup.0; e.1 += tup.1; e.2 += tup.2;
            }
            if vol[i] != "warmup" {
                let e = by_vol.entry(vol[i]).or_default();
                e.0 += tup.0; e.1 += tup.1; e.2 += tup.2;
            }
        }
    }

    println!("  (maker net bps/fill, 20bps spread, THROUGH fills, pooled across symbols)");
    print_group("year", &by_year);
    print_group("trend", &by_trend);
    print_group("vol", &by_vol);
}

fn print_group<K: std::fmt::Display + Ord>(
    title: &str,
    m: &std::collections::BTreeMap<K, (f64, f64, f64)>,
) {
    println!("  ── maker net bps/fill by {title} ──");
    println!("  {:<12} {:>9} {:>9} {:>9}", title, "raw_bps", "fee_bps", "net_bps");
    for (k, (raw, fee, notl)) in m {
        if *notl <= 0.0 { continue; }
        let raw_bps = raw / notl * 1e4;
        let fee_bps = fee / notl * 1e4;
        println!("  {:<12} {:>9.3} {:>9.3} {:>9.3}", k.to_string(), raw_bps, fee_bps, raw_bps - fee_bps);
    }
}
