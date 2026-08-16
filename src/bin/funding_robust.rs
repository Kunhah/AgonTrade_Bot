//! Cross-coin robustness test for the "fade funding" rule with volatility-based
//! position sizing.
//!
//! The single-coin sweep (`ml_test --fsweep`) can cherry-pick the best
//! (horizon, gate) per coin — which overfits. The honest question is: does ONE
//! fixed policy generalize across a broad basket out-of-sample? This tool fixes a
//! policy (holding horizon + conviction gate), applies it identically to every
//! coin, and judges by **breadth** — how many coins it's significantly positive
//! on after realistic taker fees — not by the single best coin.
//!
//! Why one rule can serve all coins: the signal is `-sign(funding_z)`, and
//! funding_z is already coin-relative (a z-score vs each coin's own funding
//! history), so the same threshold means the same thing everywhere. Pooling is
//! valid precisely because the feature is normalized per coin.
//!
//! Volatility sizing: each trade is scaled by `clamp(target_vol / trailing_vol)`
//! so every trade carries roughly equal risk; fees scale with position size too.
//! target_vol is the train-prefix median trailing vol (per coin, no look-ahead).
//! This stops a few wild alt moves from dominating and is the codebase's standard
//! risk-targeting approach.
//!
//! Usage:
//!   cargo run --release --bin funding_robust --target-dir target-local -- \
//!       [SYMBOL ...] [--timeframe TF] [--candles N]

use std::env;

use anyhow::{Context, Result};
use epochalquant::data_sources::binance_funding::load_funding_csv;
use epochalquant::research::ic;
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};
use rust_decimal::prelude::ToPrimitive;

const TAKER_RT: f64 = 0.0010; // 5 bps one-way → 10 bps round trip (conservative)
const MAKER_RT: f64 = 0.0004; // 2 bps one-way → 4 bps round trip (assumes limit fill)
const VOL_LOOKBACK: usize = 100; // bars for trailing realized vol
const WEIGHT_LO: f64 = 0.2; // min position scale
const WEIGHT_HI: f64 = 3.0; // max position scale (leverage cap)
const MIN_TRAIN_PREFIX: usize = 5_000;

/// Per-coin result for one fixed policy.
struct CoinResult {
    symbol: String,
    trades: usize,
    net_per_trade: f64, // vol-sized, taker
    t_stat: f64,
    sign_stab: f64,
    sharpe_sized: f64,
    sharpe_fixed: f64, // same rule, fixed position size — to show sizing's effect
    real_positive: bool,
    trades_per_year: f64, // actual cadence, for pooled annualization
    pooled_sized: Vec<f64>, // per-trade net (vol-sized) for portfolio pooling
}

fn main() -> Result<()> {
    let mut symbols: Vec<String> = Vec::new();
    let mut timeframe = "5m".to_string();
    let mut max_candles: usize = 200_000;
    let mut holdout = false;
    let mut loco = false;
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--timeframe" => timeframe = args.next().context("--timeframe needs a value")?,
            "--candles" => max_candles = args.next().context("--candles")?.parse().context("--candles int")?,
            "--holdout" => holdout = true,
            "--loco" => loco = true,
            other => symbols.push(other.to_string()),
        }
    }
    if symbols.is_empty() {
        // Liquid basket with full history and funding backfilled.
        symbols = [
            "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT",
            "AVAXUSDT", "LINKUSDT", "LTCUSDT", "DOTUSDT", "ATOMUSDT", "UNIUSDT", "NEARUSDT",
            "TRXUSDT", "ETCUSDT", "FILUSDT", "XLMUSDT",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
    }

    let base_config_path = format!(
        "{}/config/historical_test_config.full.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let base_config = HistoricalRunnerConfig::from_path(&base_config_path)
        .with_context(|| format!("loading base config from {base_config_path}"))?;

    let bar_min = match timeframe.as_str() {
        "1m" => 1.0, "3m" => 3.0, "5m" => 5.0, "15m" => 15.0, "30m" => 30.0,
        "1h" => 60.0, "4h" => 240.0, "1d" => 1440.0, _ => 5.0,
    };

    // Fixed policy grid: holding horizon (hours) × conviction gate. The SAME grid
    // is applied to every coin; we read off which policy generalizes by breadth.
    let holds_h = [24.0_f64, 48.0, 96.0, 168.0]; // 1d, 2d, 4d, 7d
    let gates: [(f64, &str); 3] = [(0.0, "all"), (0.50, "top50"), (0.75, "top25")];

    // Load each coin's series ONCE (klines + funding + returns + trailing vol),
    // then evaluate every policy cheaply on top.
    println!(
        "Funding fade robustness — {} coins, {timeframe}, vol-sized, taker={:.0}bps RT",
        symbols.len(),
        TAKER_RT * 1e4
    );
    println!("loading coin series…");
    let mut series: Vec<CoinSeries> = Vec::new();
    for symbol in &symbols {
        let mut cfg = base_config.clone();
        cfg.symbol = symbol.clone();
        cfg.timeframe = timeframe.clone();
        cfg.data_timeframe = Some("5m".to_string());
        cfg.max_candles = Some(max_candles);
        match CoinSeries::load(&cfg, symbol) {
            Ok(s) => series.push(s),
            Err(e) => println!("  {symbol}: skipped ({e:#})"),
        }
    }
    if series.is_empty() {
        return Err(anyhow::anyhow!("no coins loaded"));
    }

    if loco {
        run_loco(&series, &holds_h, &gates, bar_min);
        return Ok(());
    }

    if holdout {
        run_holdout(&series, &holds_h, &gates, bar_min);
        return Ok(());
    }

    // policy_grid[h_idx][g_idx] = Vec<CoinResult>
    println!("\n================ POLICY GENERALIZATION (breadth across coins) ================");
    println!(
        "  {:>5} {:>6} {:>9} {:>9} {:>10} {:>11} {:>11}",
        "hold", "gate", "coins+", "real+", "mean_Shrp", "pooled_Shrp", "pooled_net%"
    );
    let n_coins = series.len();
    // Chosen by BREADTH (how many coins net-positive), tiebreak pooled Sharpe —
    // the right metric for a diversified cross-sectional book, where no single
    // coin need be individually significant.
    let mut best: Option<BestPolicy> = None;
    let mut best_results: Vec<CoinResult> = Vec::new();

    for &h_hours in &holds_h {
        let h = (h_hours * 60.0 / bar_min).round() as usize;
        for (gq, glabel) in gates {
            let mut results: Vec<CoinResult> = Vec::new();
            for s in &series {
                if let Some(r) = eval_policy(s, h, gq, bar_min) {
                    results.push(r);
                }
            }
            if results.is_empty() {
                continue;
            }
            let coins_pos = results.iter().filter(|r| r.net_per_trade > 0.0).count();
            let real_pos = results.iter().filter(|r| r.real_positive).count();
            let mean_sharpe = results.iter().map(|r| r.sharpe_sized).sum::<f64>() / results.len() as f64;
            // Equal-risk pooled portfolio: concatenate every coin's vol-sized net
            // trades (they're risk-normalized, so pooling ≈ equal-risk book).
            let pooled: Vec<f64> = results.iter().flat_map(|r| r.pooled_sized.clone()).collect();
            let pooled_mean = mean(&pooled);
            let pooled_sd = stdev(&pooled);
            // Annualize by average trade cadence across coins.
            let avg_trades_per_year = results
                .iter()
                .map(|r| r.trades_per_year)
                .sum::<f64>()
                / results.len() as f64;
            let pooled_sharpe = if pooled_sd > 0.0 {
                (pooled_mean / pooled_sd) * avg_trades_per_year.sqrt()
            } else {
                0.0
            };
            println!(
                "  {:>4}h {glabel:>6} {coins_pos:>5}/{n_coins:<2} {real_pos:>4}/{n_coins:<2} {mean_sharpe:>9.2} {pooled_sharpe:>11.2} {:>+10.4}%",
                h_hours as i64,
                100.0 * pooled_mean,
            );
            // Pick the most robust policy by breadth (coins net-positive), ties
            // broken by pooled Sharpe.
            let better = match &best {
                None => true,
                Some(b) => coins_pos > b.coins_pos || (coins_pos == b.coins_pos && pooled_sharpe > b.pooled_sharpe),
            };
            if better {
                best = Some(BestPolicy {
                    hold_h: h_hours,
                    gate: glabel,
                    coins_pos,
                    real_pos,
                    pooled_sharpe,
                });
                best_results = results;
            }
        }
    }

    // Detail the most robust policy: per coin, fixed vs vol-sized.
    if let Some(bp) = best {
        let (h_hours, glabel, real_pos, pooled_sharpe) = (bp.hold_h, bp.gate, bp.real_pos, bp.pooled_sharpe);
        let coins_pos = bp.coins_pos;
        // Binomial tail: P(≥coins_pos of n positive | fair coin). Small → the
        // basket-wide tilt is unlikely to be chance even if no single coin is.
        let binom_p = binomial_tail(coins_pos, best_results.len());
        println!(
            "\n================ MOST ROBUST POLICY: {}h hold, gate={} ================",
            h_hours as i64, glabel
        );
        println!(
            "  net-positive on {coins_pos}/{} coins (binomial p={binom_p:.4}) | per-coin significant: {real_pos}/{n_coins} | pooled equal-risk Sharpe ≈ {pooled_sharpe:.2}",
            best_results.len()
        );
        println!(
            "  {:>9} {:>7} {:>10} {:>7} {:>9} {:>11} {:>9}",
            "coin", "trades", "net/trade", "t_stat", "signstab", "Shrp(fixed)", "Shrp(vol)"
        );
        best_results.sort_by(|a, b| b.sharpe_sized.partial_cmp(&a.sharpe_sized).unwrap_or(std::cmp::Ordering::Equal));
        for r in &best_results {
            println!(
                "  {:>9} {:>7} {:>+9.4}% {:>+7.2} {:>8.0}% {:>11.2} {:>9.2}{}",
                r.symbol,
                r.trades,
                100.0 * r.net_per_trade,
                r.t_stat,
                r.sign_stab * 100.0,
                r.sharpe_fixed,
                r.sharpe_sized,
                if r.real_positive { "  <-- real" } else { "" },
            );
        }
        // Compare maker vs taker at the pooled level for the chosen policy.
        let pooled: Vec<f64> = best_results.iter().flat_map(|r| r.pooled_sized.clone()).collect();
        let gross_back: Vec<f64> = pooled.iter().map(|v| v + TAKER_RT).collect(); // approx un-fee'd (sizing≈1 avg)
        println!(
            "  pooled gross/trade≈{:+.4}%  net@taker(10bps)={:+.4}%  net@maker(4bps)≈{:+.4}%",
            100.0 * mean(&gross_back),
            100.0 * mean(&pooled),
            100.0 * (mean(&pooled) - (MAKER_RT - TAKER_RT)).max(mean(&gross_back) - MAKER_RT),
        );

        // Judge the BASKET, not individual coins: a diversified book is robust if
        // it's net-positive after taker fees on a clear majority of coins, and
        // that breadth is unlikely by chance (binomial p<0.05).
        let frac_pos = coins_pos as f64 / best_results.len() as f64;
        let pooled_net = mean(&best_results.iter().flat_map(|r| r.pooled_sized.clone()).collect::<Vec<_>>());
        let verdict = if frac_pos >= 0.6 && binom_p < 0.05 && pooled_net > 0.0 {
            "ROBUST AS A BASKET — net-positive after taker fees on a majority of coins, breadth unlikely by chance. \
             Deploy as a diversified book, NOT single-coin (per-coin samples are too thin to be individually significant)."
        } else if frac_pos >= 0.55 && pooled_net > 0.0 {
            "PARTIALLY ROBUST — positive cross-sectional tilt but modest; viable only as a diversified basket, edge is thin."
        } else {
            "NOT ROBUST — no single fixed policy generalizes across the basket."
        };
        println!("  -> verdict: {verdict}");
        println!(
            "  note: judge the BASKET (breadth + pooled), not single coins — each coin alone is too\n        \
             noisy (~few-hundred trades) to be significant. 'significant' per-coin = |t|≥2 & sign-stable.\n        \
             Maker line assumes limit fills. Shrp(vol) vs Shrp(fixed) shows the effect of vol sizing."
        );
    }
    Ok(())
}

/// Aggregate stats for one policy over a subset of coins (a "basket").
struct BasketStats {
    coins_pos: usize,
    n: usize,
    pooled_net: f64,
    pooled_sharpe: f64,
    results: Vec<CoinResult>,
}

/// Evaluate one fixed policy across a subset of coins and pool the (vol-sized)
/// per-trade nets into an equal-risk book.
fn basket_stats(subset: &[&CoinSeries], h: usize, gq: f64, bar_min: f64) -> BasketStats {
    let mut results: Vec<CoinResult> = Vec::new();
    for s in subset {
        if let Some(r) = eval_policy(s, h, gq, bar_min) {
            results.push(r);
        }
    }
    let coins_pos = results.iter().filter(|r| r.net_per_trade > 0.0).count();
    let pooled: Vec<f64> = results.iter().flat_map(|r| r.pooled_sized.clone()).collect();
    let pooled_net = mean(&pooled);
    let pooled_sd = stdev(&pooled);
    let avg_tpy = if results.is_empty() {
        0.0
    } else {
        results.iter().map(|r| r.trades_per_year).sum::<f64>() / results.len() as f64
    };
    let pooled_sharpe = if pooled_sd > 0.0 { (pooled_net / pooled_sd) * avg_tpy.sqrt() } else { 0.0 };
    BasketStats { coins_pos, n: results.len(), pooled_net, pooled_sharpe, results }
}

/// Pick the best policy over a coin subset by breadth (coins net-positive),
/// tiebreak pooled equal-risk Sharpe. Returns (h_bars, h_hours, gate_q).
fn select_policy(
    subset: &[&CoinSeries],
    holds_h: &[f64],
    gates: &[(f64, &str)],
    bar_min: f64,
) -> (usize, f64, f64) {
    let mut best: Option<(usize, f64, f64, usize, f64)> = None;
    for &h_hours in holds_h {
        let h = (h_hours * 60.0 / bar_min).round() as usize;
        for &(gq, _glabel) in gates {
            let bs = basket_stats(subset, h, gq, bar_min);
            let better = match &best {
                None => true,
                Some((_, _, _, bc, bsh)) => bs.coins_pos > *bc || (bs.coins_pos == *bc && bs.pooled_sharpe > *bsh),
            };
            if better {
                best = Some((h, h_hours, gq, bs.coins_pos, bs.pooled_sharpe));
            }
        }
    }
    let (h, hh, gq, _, _) = best.expect("non-empty grid");
    (h, hh, gq)
}

/// Gate label from its quantile (inverse of gq_of).
fn label_of_gq(gq: f64) -> &'static str {
    if gq >= 0.74 { "top25" } else if gq >= 0.49 { "top50" } else { "all" }
}

/// Leave-one-coin-out cross-validation: for each coin, pick the policy on the
/// OTHER N-1 coins, then score it on the held-out coin. Every coin is held out
/// exactly once, with a policy it never influenced — this averages over the
/// split-luck that made a single A/B cut ambiguous. The strongest generalization
/// test available here.
fn run_loco(series: &[CoinSeries], holds_h: &[f64], gates: &[(f64, &str)], bar_min: f64) {
    let n = series.len();
    println!("\n================ LEAVE-ONE-COIN-OUT CROSS-VALIDATION ================");
    println!("  For each coin: policy chosen on the other {} coins (breadth, time-WF), scored on the held-out coin.", n - 1);
    println!(
        "  {:>9} {:>10} {:>9} {:>7} {:>10}",
        "held-out", "net/trade", "Sharpe", "signif", "policy"
    );

    let mut held_pos = 0usize;
    let mut sig_pos = 0usize;
    let mut traded = 0usize;
    let mut pooled_all: Vec<f64> = Vec::new();
    let mut tpys: Vec<f64> = Vec::new();
    let mut policy_labels: Vec<String> = Vec::new();
    let mut rows: Vec<(String, f64, f64, bool, String)> = Vec::new();

    for c in 0..n {
        let train: Vec<&CoinSeries> = (0..n).filter(|&i| i != c).map(|i| &series[i]).collect();
        let (h, hh, gq) = select_policy(&train, holds_h, gates, bar_min);
        let plabel = format!("{}h/{}", hh as i64, label_of_gq(gq));
        policy_labels.push(plabel.clone());
        match eval_policy(&series[c], h, gq, bar_min) {
            Some(r) => {
                traded += 1;
                if r.net_per_trade > 0.0 {
                    held_pos += 1;
                }
                if r.real_positive {
                    sig_pos += 1;
                }
                pooled_all.extend(r.pooled_sized.clone());
                tpys.push(r.trades_per_year);
                rows.push((series[c].symbol.clone(), r.net_per_trade, r.sharpe_sized, r.real_positive, plabel));
            }
            None => rows.push((series[c].symbol.clone(), f64::NAN, 0.0, false, plabel)),
        }
    }

    rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    for (sym, net, sharpe, real, plabel) in &rows {
        if net.is_nan() {
            println!("  {:>9} {:>10} {:>9} {:>7} {:>10}", sym, "(skip)", "", "", plabel);
        } else {
            println!(
                "  {:>9} {:>+9.4}% {:>9.2} {:>7} {:>10}",
                sym, 100.0 * net, sharpe, if *real { "yes" } else { "no" }, plabel
            );
        }
    }

    // Modal policy across folds (stability of the choice).
    let modal = mode_label(&policy_labels);
    let same = policy_labels.iter().filter(|p| **p == modal).count();

    let p = binomial_tail(held_pos, traded);
    let pooled_net = mean(&pooled_all);
    let pooled_sd = stdev(&pooled_all);
    let avg_tpy = if tpys.is_empty() { 0.0 } else { tpys.iter().sum::<f64>() / tpys.len() as f64 };
    let pooled_sharpe = if pooled_sd > 0.0 { (pooled_net / pooled_sd) * avg_tpy.sqrt() } else { 0.0 };

    println!("  ----");
    println!(
        "  held-out coins net-positive: {held_pos}/{traded} (binomial p={p:.4}) | individually significant: {sig_pos}/{traded}"
    );
    println!(
        "  pooled equal-risk held-out book: net {:+.4}%/trade after taker, Sharpe ≈ {pooled_sharpe:.2}",
        100.0 * pooled_net
    );
    println!("  policy stability: '{modal}' chosen for {same}/{n} held-out folds");

    let frac = held_pos as f64 / traded.max(1) as f64;
    let verdict = if frac >= 0.6 && p < 0.05 && pooled_net > 0.0 {
        "GENERALIZES — held out one coin at a time, the policy chosen on the rest stays net-positive on a \
         clear majority (breadth beats chance). The basket edge is robust to which coins are included, not split-luck."
    } else if frac >= 0.55 && pooled_net > 0.0 {
        "PARTIALLY ROBUST — positive on a majority of held-out coins but breadth not decisively beyond chance; \
         real but thin, deploy only as a broad basket."
    } else {
        "DOES NOT GENERALIZE — held-out coins fail too often; the basket result was coin-selection-dependent."
    };
    println!("  -> verdict: {verdict}");
}

/// Most frequent label in a list.
fn mode_label(labels: &[String]) -> String {
    let mut best = String::new();
    let mut best_n = 0usize;
    for l in labels {
        let c = labels.iter().filter(|x| *x == l).count();
        if c > best_n {
            best_n = c;
            best = l.clone();
        }
    }
    best
}

/// Held-out-coins cross-validation. Splits the basket into two halves, picks the
/// best policy on each TRAIN half (by breadth, time-walk-forward within each
/// coin), then reports that policy's performance on the OTHER half — coins it
/// never influenced. Double out-of-sample: unseen time *and* unseen coins. Run
/// both directions so every coin is held out once.
fn run_holdout(series: &[CoinSeries], holds_h: &[f64], gates: &[(f64, &str)], bar_min: f64) {
    // Deterministic balanced split: sort by symbol, then alternate. Mixes
    // large/mid caps into both halves so neither is privileged.
    let mut idx: Vec<usize> = (0..series.len()).collect();
    idx.sort_by(|&a, &b| series[a].symbol.cmp(&series[b].symbol));
    let group_a: Vec<usize> = idx.iter().step_by(2).copied().collect();
    let group_b: Vec<usize> = idx.iter().skip(1).step_by(2).copied().collect();

    let names = |g: &[usize]| g.iter().map(|&i| series[i].symbol.clone()).collect::<Vec<_>>().join(",");
    println!("\n================ HELD-OUT-COINS CROSS-VALIDATION ================");
    println!("  Group A ({}): {}", group_a.len(), names(&group_a));
    println!("  Group B ({}): {}", group_b.len(), names(&group_b));
    println!("  Method: pick policy on TRAIN coins (breadth, time-WF) → score it on HELD-OUT coins.\n");

    let mut directions_ok = 0;
    let mut directions = 0;
    for (train_ix, test_ix, label) in [
        (&group_a, &group_b, "A→B"),
        (&group_b, &group_a, "B→A"),
    ] {
        let train: Vec<&CoinSeries> = train_ix.iter().map(|&i| &series[i]).collect();
        let test: Vec<&CoinSeries> = test_ix.iter().map(|&i| &series[i]).collect();

        // Select policy on TRAIN by breadth (coins+), tiebreak pooled Sharpe.
        let mut best: Option<(f64, &str, usize, BasketStats)> = None;
        for &h_hours in holds_h {
            let h = (h_hours * 60.0 / bar_min).round() as usize;
            for &(gq, glabel) in gates {
                let bs = basket_stats(&train, h, gq, bar_min);
                let better = match &best {
                    None => true,
                    Some((_, _, bc, bbs)) => bs.coins_pos > *bc || (bs.coins_pos == *bc && bs.pooled_sharpe > bbs.pooled_sharpe),
                };
                if better {
                    best = Some((h_hours, glabel, bs.coins_pos, bs));
                }
            }
        }
        let (h_hours, glabel, train_pos, train_bs) = best.unwrap();
        let h = (h_hours * 60.0 / bar_min).round() as usize;

        // Apply that EXACT policy to the held-out coins.
        let test_bs = basket_stats(&test, h, gq_of(glabel), bar_min);
        let p = binomial_tail(test_bs.coins_pos, test_bs.n);
        let generalizes = test_bs.coins_pos * 2 >= test_bs.n && p < 0.10 && test_bs.pooled_net > 0.0;

        println!("  [{label}] picked on TRAIN: {}h hold, gate={glabel}", h_hours as i64);
        println!(
            "        TRAIN  : {train_pos}/{} coins+, pooled net {:+.4}%, Sharpe {:.2}",
            train_bs.n, 100.0 * train_bs.pooled_net, train_bs.pooled_sharpe
        );
        println!(
            "        HELDOUT: {}/{} coins+ (binom p={p:.3}), pooled net {:+.4}%, Sharpe {:.2}   {}",
            test_bs.coins_pos, test_bs.n, 100.0 * test_bs.pooled_net, test_bs.pooled_sharpe,
            if generalizes { "<-- generalizes" } else { "<-- weak/fails" }
        );
        // Per-coin held-out detail.
        let mut rows = test_bs.results;
        rows.sort_by(|a, b| b.net_per_trade.partial_cmp(&a.net_per_trade).unwrap_or(std::cmp::Ordering::Equal));
        let detail = rows
            .iter()
            .map(|r| format!("{}={:+.3}%", r.symbol.trim_end_matches("USDT"), 100.0 * r.net_per_trade))
            .collect::<Vec<_>>()
            .join("  ");
        println!("        held-out per-coin net/trade: {detail}\n");

        directions += 1;
        if generalizes {
            directions_ok += 1;
        }
    }

    let verdict = if directions_ok == directions {
        "GENERALIZES — the policy chosen on one set of coins stays net-positive on coins it never saw, BOTH directions. \
         This is the strongest evidence yet that the funding-fade basket edge is real, not overfit."
    } else if directions_ok >= 1 {
        "MIXED — generalizes one direction but not the other; the edge is real but fragile / regime- and coin-mix-dependent."
    } else {
        "DOES NOT GENERALIZE — held-out coins collapse; the in-sample breadth was likely overfit to the specific coins."
    };
    println!("  -> verdict: {verdict}");
}

/// Recover the gate quantile from its label (the grid uses fixed labels).
fn gq_of(label: &str) -> f64 {
    match label {
        "all" => 0.0,
        "top50" => 0.50,
        "top25" => 0.75,
        _ => 0.0,
    }
}

/// The policy chosen as most robust (by breadth across coins).
struct BestPolicy {
    hold_h: f64,
    gate: &'static str,
    coins_pos: usize,
    real_pos: usize,
    pooled_sharpe: f64,
}

/// P(X ≥ k) for X ~ Binomial(n, 0.5) — the chance of seeing at least `k` of `n`
/// coins net-positive if the signal were a coin flip. Small = the cross-coin
/// breadth is unlikely to be luck.
fn binomial_tail(k: usize, n: usize) -> f64 {
    if n == 0 || k == 0 {
        return 1.0;
    }
    // Sum C(n,i)/2^n for i in k..=n, computed with an incremental coefficient to
    // avoid overflow for n up to a few dozen.
    let mut coef = 1.0_f64; // C(n,0)
    let mut total = 0.0_f64; // sum over all i (= 2^n in coefficient units)
    let mut tail = 0.0_f64; // sum over i>=k
    for i in 0..=n {
        if i >= k {
            tail += coef;
        }
        total += coef;
        // C(n, i+1) = C(n,i) * (n-i)/(i+1)
        coef *= (n - i) as f64 / (i + 1) as f64;
    }
    tail / total
}

/// A coin's precomputed series, loaded once and reused across policies.
struct CoinSeries {
    symbol: String,
    close: Vec<f64>,
    fz: Vec<f64>,    // funding z-score per candle (NaN before first settlement)
    tvol: Vec<f64>,  // trailing realized vol per candle (NaN during warmup)
}

impl CoinSeries {
    fn load(cfg: &HistoricalRunnerConfig, symbol: &str) -> Result<CoinSeries> {
        let klines = load_klines_from_runner_config(cfg)?;
        let n = klines.len();
        if n < 30_000 {
            return Err(anyhow::anyhow!("too few candles ({n})"));
        }
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let points = load_funding_csv(&cfg.data_dir, symbol)
            .ok()
            .filter(|p| !p.is_empty())
            .context("no funding csv (run funding_backfill first)")?;
        let fz = ic::align_funding(&times, &points, 30, 8).zscore;

        // Per-bar returns and trailing realized vol (causal: vol[i] uses returns
        // strictly before i).
        let mut ret = vec![f64::NAN; n];
        for i in 1..n {
            if close[i - 1] > 0.0 && close[i] > 0.0 {
                ret[i] = close[i] / close[i - 1] - 1.0;
            }
        }
        let mut tvol = vec![f64::NAN; n];
        for i in VOL_LOOKBACK..n {
            let w = &ret[i - VOL_LOOKBACK..i];
            if w.iter().all(|x| x.is_finite()) {
                tvol[i] = stdev(w);
            }
        }
        Ok(CoinSeries { symbol: symbol.to_string(), close, fz, tvol })
    }
}

/// Walk-forward evaluation of one fixed policy on one coin. Returns None if too
/// few trades.
fn eval_policy(s: &CoinSeries, h: usize, gate_q: f64, bar_min: f64) -> Option<CoinResult> {
    let n = s.close.len();
    if h == 0 || n <= h + MIN_TRAIN_PREFIX + 1_000 {
        return None;
    }
    let last = n - h;
    let folds = ic::equal_folds(n, 8);

    let mut pooled_sized: Vec<f64> = Vec::new();
    let mut pooled_fixed: Vec<f64> = Vec::new();
    let mut fold_means: Vec<f64> = Vec::new();
    let mut test_bars = 0usize;

    for &(lo, hi) in folds.iter() {
        if lo < MIN_TRAIN_PREFIX {
            continue;
        }
        // Gate threshold + vol target from the TRAIN prefix only (no look-ahead).
        let mut train_abs: Vec<f64> = (0..lo).filter(|&i| s.fz[i].is_finite()).map(|i| s.fz[i].abs()).collect();
        if train_abs.len() < 100 {
            continue;
        }
        train_abs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let thresh = quantile(&train_abs, gate_q);
        let mut train_vol: Vec<f64> = (0..lo).filter(|&i| s.tvol[i].is_finite()).map(|i| s.tvol[i]).collect();
        if train_vol.len() < 100 {
            continue;
        }
        train_vol.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let target_vol = train_vol[train_vol.len() / 2]; // median

        let test_hi = hi.min(last);
        let mut fold_sized: Vec<f64> = Vec::new();
        let mut i = lo;
        while i < test_hi {
            let z = s.fz[i];
            let tv = s.tvol[i];
            if z.is_finite() && z.abs() >= thresh && z != 0.0 && tv.is_finite() && tv > 0.0 {
                let c0 = s.close[i];
                let c1 = s.close[i + h];
                if c0 > 0.0 && c1 > 0.0 {
                    let r = c1 / c0 - 1.0;
                    let dir = -z.signum(); // fade the crowded side
                    let w = (target_vol / tv).clamp(WEIGHT_LO, WEIGHT_HI);
                    // Fee scales with position size; net = size*(dir*r - cost).
                    let net_sized = w * (dir * r - TAKER_RT);
                    let net_fixed = dir * r - TAKER_RT;
                    pooled_sized.push(net_sized);
                    pooled_fixed.push(net_fixed);
                    fold_sized.push(net_sized);
                }
            }
            i += h; // non-overlapping holds
        }
        if test_hi > lo {
            test_bars += test_hi - lo;
        }
        if !fold_sized.is_empty() {
            fold_means.push(mean(&fold_sized));
        }
    }

    let trades = pooled_sized.len();
    if trades < 30 {
        return None;
    }
    let net_mean = mean(&pooled_sized);
    let net_sd = stdev(&pooled_sized);
    let t_stat = if net_sd > 0.0 { net_mean / (net_sd / (trades as f64).sqrt()) } else { 0.0 };
    let test_years = (test_bars as f64 * bar_min) / (365.0 * 24.0 * 60.0);
    let tpy = if test_years > 0.0 { trades as f64 / test_years } else { 0.0 };
    let sharpe_sized = if net_sd > 0.0 { (net_mean / net_sd) * tpy.sqrt() } else { 0.0 };
    let fixed_mean = mean(&pooled_fixed);
    let fixed_sd = stdev(&pooled_fixed);
    let sharpe_fixed = if fixed_sd > 0.0 { (fixed_mean / fixed_sd) * tpy.sqrt() } else { 0.0 };
    let folds_pos = fold_means.iter().filter(|m| **m > 0.0).count();
    let sign_stab = folds_pos as f64 / fold_means.len().max(1) as f64;
    let real_positive = net_mean > 0.0 && t_stat.abs() >= 2.0 && sign_stab >= 0.75;

    Some(CoinResult {
        symbol: s.symbol.clone(),
        trades,
        net_per_trade: net_mean,
        t_stat,
        sign_stab,
        sharpe_sized,
        sharpe_fixed,
        real_positive,
        trades_per_year: tpy,
        pooled_sized,
    })
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() { return 0.0; }
    v.iter().sum::<f64>() / v.len() as f64
}

fn stdev(v: &[f64]) -> f64 {
    let n = v.len();
    if n < 2 { return 0.0; }
    let m = mean(v);
    (v.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / (n as f64 - 1.0)).sqrt()
}

fn quantile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() { return 0.0; }
    if q <= 0.0 { return sorted[0]; }
    if q >= 1.0 { return sorted[sorted.len() - 1]; }
    let pos = q * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    let frac = pos - lo as f64;
    sorted[lo] * (1.0 - frac) + sorted[hi] * frac
}
