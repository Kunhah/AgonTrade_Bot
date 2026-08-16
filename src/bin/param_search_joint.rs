//! Cross-symbol joint parameter search.
//!
//! Unlike `param_search` (one symbol at a time, easy to luck into a
//! symbol-specific overfit at 5k random tries), this binary scores each
//! candidate config across **all symbols simultaneously**. The ranking
//! score is `min(robustness)` over the cartesian product of
//! (symbol × {in-sample, out-of-sample half}) — so a config that scores 95
//! on BTC and 30 on DOGE gets penalized to 30, the weakest leg.
//!
//! This is much closer to "does this strategy have a real edge?" than
//! "which lucky symbol-specific config happened to fit this 2-year history".
//!
//! Walls of compute:
//!   trials × n_symbols × n_segments backtests
//!   = 5000 × 7 × 6 = 210,000 backtests on 12 cores ≈ 30-45 min
//!
//! Output CSV columns:
//!   ranking_score,mean_score,worst_symbol,best_symbol,n_passes_70,
//!   <per-symbol IS/OOS columns>,
//!   <the 22 sampled param values>
//!
//! Usage:
//!   param_search_joint --trials 5000 --segments 6 [--workers N] \
//!     [--data-dir <path>] [--out /tmp/joint.csv] [--top 10]

use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use rayon::prelude::*;

use epochalquant::brokers::Kline;
use epochalquant::research::{
    HistoricalRunnerConfig, build_trading_bot, compute_subset_metrics,
    load_klines_from_runner_config, resolve_costs_from_config, run_walk_forward_on_klines,
};
use epochalquant::strategy_search::{
    SampledParams, apply_sampled, build_base_config, sample,
};

#[derive(Clone, Debug)]
struct CliArgs {
    trials: usize,
    segments: usize,
    workers: Option<usize>,
    data_dir: Option<String>,
    out: Option<PathBuf>,
    top: usize,
}

fn parse_args() -> Result<CliArgs> {
    let mut args = env::args().skip(1);
    let mut trials = 5000usize;
    let mut segments = 6usize;
    let mut workers = None;
    let mut data_dir = None;
    let mut out = None;
    let mut top = 10usize;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--trials" => trials = args.next().and_then(|s| s.parse().ok()).unwrap_or(trials),
            "--segments" => segments = args.next().and_then(|s| s.parse().ok()).unwrap_or(segments),
            "--workers" => workers = args.next().and_then(|s| s.parse().ok()),
            "--data-dir" => data_dir = args.next(),
            "--out" => out = args.next().map(PathBuf::from),
            "--top" => top = args.next().and_then(|s| s.parse().ok()).unwrap_or(top),
            other => return Err(anyhow!("Unknown arg: {other}")),
        }
    }
    Ok(CliArgs { trials, segments, workers, data_dir, out, top })
}

/// One symbol target: its symbol, the catalog `quantity` (so position size
/// reflects what the catalog actually trades), the base runner config, and
/// the pre-loaded klines.
struct SymbolTarget {
    symbol: &'static str,
    base: HistoricalRunnerConfig,
    klines: Vec<Kline>,
}

const TARGETS: &[(&str, f64)] = &[
    ("BTCUSDT",  0.0005),
    ("ETHUSDT",  0.05),
    ("DOTUSDT",  30.0),
    ("ADAUSDT",  500.0),
    ("SOLUSDT",  2.0),
    ("DOGEUSDT", 1000.0),
    ("BNBUSDT",  0.2),
];

#[derive(Clone, Debug)]
struct PerSymbolMetrics {
    symbol: &'static str,
    combined_robustness: f64,
    is_robustness: f64,
    oos_robustness: f64,
    is_mean_return: f64,
    oos_mean_return: f64,
    is_worst_return: f64,
    oos_worst_return: f64,
    is_positive: u32,
    oos_positive: u32,
    is_total: u32,
    oos_total: u32,
}

#[derive(Clone, Debug)]
struct JointTrialResult {
    params: SampledParams,
    per_symbol: Vec<PerSymbolMetrics>,
    /// Worst (symbol, half) robustness — the conservative score.
    ranking_score: f64,
    /// Mean across all (symbol, half) robustnesses — the optimistic score.
    mean_score: f64,
    /// Count of (symbol, half) pairs above 70.
    n_passes_70: u32,
    /// Count above 50.
    n_passes_50: u32,
    /// Name of the worst-scoring symbol (limiting factor for the ranking).
    worst_symbol: &'static str,
    /// Name of the best-scoring symbol.
    best_symbol: &'static str,
}

fn run_trial(
    targets: &[SymbolTarget],
    params: SampledParams,
    n_segments: usize,
) -> Option<JointTrialResult> {
    let mut per_symbol: Vec<PerSymbolMetrics> = Vec::with_capacity(targets.len());
    for t in targets {
        let cfg = apply_sampled(&t.base, &params);
        let bot = build_trading_bot(&cfg).ok()?;
        let costs = resolve_costs_from_config(&cfg);
        let report = run_walk_forward_on_klines(
            t.symbol,
            &cfg.timeframe,
            &t.klines,
            &bot,
            cfg.backtest.initial_balance,
            costs,
            n_segments,
        )
        .ok()?;

        let split_at = (report.segments.len() + 1) / 2;
        let is_m = compute_subset_metrics(&report.segments[..split_at]);
        let oos_m = compute_subset_metrics(&report.segments[split_at..]);

        per_symbol.push(PerSymbolMetrics {
            symbol: t.symbol,
            combined_robustness: report.robustness_score,
            is_robustness: is_m.robustness_score,
            oos_robustness: oos_m.robustness_score,
            is_mean_return: is_m.mean_return_pct,
            oos_mean_return: oos_m.mean_return_pct,
            is_worst_return: is_m.worst_return_pct,
            oos_worst_return: oos_m.worst_return_pct,
            is_positive: is_m.positive,
            oos_positive: oos_m.positive,
            is_total: is_m.n,
            oos_total: oos_m.n,
        });
    }

    let mut all_halves: Vec<(f64, &'static str)> = Vec::with_capacity(per_symbol.len() * 2);
    for p in &per_symbol {
        all_halves.push((p.is_robustness, p.symbol));
        all_halves.push((p.oos_robustness, p.symbol));
    }
    let ranking_score = all_halves.iter().map(|(s, _)| *s).fold(f64::INFINITY, f64::min);
    let mean_score = all_halves.iter().map(|(s, _)| *s).sum::<f64>() / all_halves.len() as f64;
    let n_passes_70 = all_halves.iter().filter(|(s, _)| *s >= 70.0).count() as u32;
    let n_passes_50 = all_halves.iter().filter(|(s, _)| *s >= 50.0).count() as u32;
    let worst_symbol = all_halves
        .iter()
        .min_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(_, s)| *s)
        .unwrap_or("?");
    let best_symbol = all_halves
        .iter()
        .max_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(_, s)| *s)
        .unwrap_or("?");

    Some(JointTrialResult {
        params,
        per_symbol,
        ranking_score,
        mean_score,
        n_passes_70,
        n_passes_50,
        worst_symbol,
        best_symbol,
    })
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let data_dir = args.data_dir.clone().unwrap_or_else(|| {
        format!("{}/past_data", env!("CARGO_MANIFEST_DIR"))
    });

    if let Some(w) = args.workers {
        rayon::ThreadPoolBuilder::new()
            .num_threads(w)
            .build_global()
            .map_err(|e| anyhow!("rayon thread pool: {e}"))?;
    }

    // Load every symbol's klines once. Big mem footprint but avoids the
    // per-trial CSV reparse that would dominate wall time otherwise.
    println!("Loading klines for {} symbols (data_dir={})…", TARGETS.len(), data_dir);
    let load_start = Instant::now();
    let mut targets: Vec<SymbolTarget> = Vec::with_capacity(TARGETS.len());
    for &(sym, qty) in TARGETS {
        let base = build_base_config(sym, qty, &data_dir);
        let klines = load_klines_from_runner_config(&base)
            .with_context(|| format!("load klines for {sym}"))?;
        let klines = if let Some(max) = base.max_candles {
            if klines.len() > max {
                klines[klines.len() - max..].to_vec()
            } else {
                klines
            }
        } else {
            klines
        };
        println!("  {sym}: {} klines", klines.len());
        targets.push(SymbolTarget { symbol: sym, base, klines });
    }
    println!("All klines loaded in {:.1}s", load_start.elapsed().as_secs_f64());

    let workers = args
        .workers
        .or_else(|| std::thread::available_parallelism().ok().map(|n| n.get()))
        .unwrap_or(4);
    println!(
        "Joint sweep: {} trials × {} symbols × {} segments on {} workers",
        args.trials, TARGETS.len(), args.segments, workers
    );

    let started = Instant::now();
    let progress = Mutex::new(0usize);
    let results: Vec<JointTrialResult> = (0..args.trials)
        .into_par_iter()
        .filter_map(|_i| {
            let mut rng = rand::rng();
            let params = sample(&mut rng);
            let res = run_trial(&targets, params, args.segments);
            {
                let mut p = progress.lock().unwrap();
                *p += 1;
                if *p % 25 == 0 || *p == args.trials {
                    eprintln!("  …{}/{} trials done", *p, args.trials);
                }
            }
            res
        })
        .collect();
    let elapsed = started.elapsed().as_secs_f64();
    println!(
        "Done: {}/{} trials succeeded in {:.1}s ({:.2}s/trial — each evaluates all {} symbols)",
        results.len(),
        args.trials,
        elapsed,
        elapsed / (args.trials as f64).max(1.0),
        TARGETS.len(),
    );

    let mut sorted = results.clone();
    sorted.sort_by(|a, b| b.ranking_score.partial_cmp(&a.ranking_score).unwrap_or(std::cmp::Ordering::Equal));

    println!();
    println!("Top {} by min(robustness across symbol×half):", args.top.min(sorted.len()));
    println!(
        "  {:<4}  {:>6}  {:>6}  {:>6}/{:<2}  {:<8}  {:<8}  {:<14}",
        "rank", "min", "mean", "≥70", "14", "worst", "best", "mode"
    );
    for (i, r) in sorted.iter().take(args.top).enumerate() {
        let total = (r.per_symbol.len() * 2) as u32;
        println!(
            "  {:<4}  {:>6.1}  {:>6.1}  {:>6}/{:<2}  {:<8}  {:<8}  {:<14}",
            i + 1,
            r.ranking_score,
            r.mean_score,
            r.n_passes_70,
            total,
            r.worst_symbol,
            r.best_symbol,
            r.params.strategy_mode,
        );
        // Per-symbol breakdown (compact)
        let parts: Vec<String> = r.per_symbol.iter().map(|p| {
            format!("{}:{}/{:.0}", p.symbol.trim_end_matches("USDT"), p.is_robustness as i32, p.oos_robustness)
        }).collect();
        println!("        per-symbol IS/OOS: {}", parts.join("  "));
    }

    if let Some(out_path) = args.out.as_ref() {
        if let Some(parent) = out_path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(out_path)?;

        // Per-symbol columns (10 numeric fields each)
        let mut header = String::from("rank,ranking_score,mean_score,n_passes_70,n_passes_50,worst_symbol,best_symbol,strategy_mode");
        for (sym, _) in TARGETS {
            let s = sym.trim_end_matches("USDT");
            for suffix in &[
                "_combined", "_is", "_oos",
                "_is_mean", "_oos_mean",
                "_is_worst", "_oos_worst",
                "_is_pos", "_oos_pos",
            ] {
                header.push_str(",");
                header.push_str(s);
                header.push_str(suffix);
            }
        }
        // Param columns (22)
        header.push_str(",threshold,buying_exponent,selling_exponent,sensitivity_buy,sensitivity_sell,adx_filter_min,adx_filter_max,regime_adx_threshold,ema_exponent,bollinger_exponent,macd_exponent,rsi_exponent,vwap_exponent,ichimoku_exponent,ema_short_period,ema_long_period,bollinger_period,macd_fast,macd_slow,macd_signal,rsi_period,bollinger_stddev");
        writeln!(f, "{}", header)?;

        for (i, r) in sorted.iter().enumerate() {
            let mut row = format!(
                "{},{:.3},{:.3},{},{},{},{},{}",
                i + 1, r.ranking_score, r.mean_score, r.n_passes_70, r.n_passes_50,
                r.worst_symbol, r.best_symbol, r.params.strategy_mode,
            );
            for p in &r.per_symbol {
                row.push_str(&format!(
                    ",{:.3},{:.3},{:.3},{:.4},{:.4},{:.4},{:.4},{}/{},{}/{}",
                    p.combined_robustness, p.is_robustness, p.oos_robustness,
                    p.is_mean_return, p.oos_mean_return,
                    p.is_worst_return, p.oos_worst_return,
                    p.is_positive, p.is_total,
                    p.oos_positive, p.oos_total,
                ));
            }
            row.push_str(&format!(
                ",{:.4},{:.4},{:.4},{:.4},{:.4},{},{},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{},{},{},{},{},{},{},{:.4}",
                r.params.threshold, r.params.buying_exponent, r.params.selling_exponent,
                r.params.sensitivity_buy, r.params.sensitivity_sell,
                r.params.adx_filter_min.map(|v| format!("{:.4}", v)).unwrap_or_else(|| "".into()),
                r.params.adx_filter_max.map(|v| format!("{:.4}", v)).unwrap_or_else(|| "".into()),
                r.params.regime_adx_threshold,
                r.params.ema_exponent, r.params.bollinger_exponent, r.params.macd_exponent,
                r.params.rsi_exponent, r.params.vwap_exponent, r.params.ichimoku_exponent,
                r.params.ema_short_period, r.params.ema_long_period, r.params.bollinger_period,
                r.params.macd_fast, r.params.macd_slow, r.params.macd_signal, r.params.rsi_period,
                r.params.bollinger_stddev,
            ));
            writeln!(f, "{}", row)?;
        }
        println!("\nFull CSV: {}", out_path.display());
    }

    Ok(())
}
