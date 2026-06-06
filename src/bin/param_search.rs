//! Parameter search scored by walk-forward robustness.
//!
//! For a given symbol, randomly samples N candidate bot configurations
//! (strategy_mode, threshold, exponents, ADX filters, sensitivities, ...),
//! runs walk-forward on each (K segments, default 6), and ranks by
//! robustness score. Klines are loaded ONCE and shared across all trials —
//! the per-trial cost is just K backtests.
//!
//! Parallelism: rayon over the trial axis. Default workers = num_cpus.
//!
//! Usage:
//!   param_search \
//!     --symbol BTCUSDT --quantity 0.0005 \
//!     --trials 500 --segments 6 \
//!     [--workers 16] [--data-dir <path>] \
//!     [--out /tmp/eq_param_search/btc.csv] \
//!     [--top 10]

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
    SampledParams, apply_sampled, build_base_config, perturb, sample,
};

#[derive(Clone, Debug)]
struct CliArgs {
    symbol: String,
    quantity: f64,
    trials: usize,
    segments: usize,
    workers: Option<usize>,
    data_dir: Option<String>,
    out: Option<PathBuf>,
    top: usize,
    seed: Option<u64>,
    /// Path to a previous param_search CSV. When set, the binary loads the
    /// top-K rows as seeds and runs LOCAL refinement (perturb-then-evaluate)
    /// instead of pure random search. Mix with --trials to control the per-seed
    /// neighborhood budget.
    refine_from: Option<PathBuf>,
    refine_top: usize,
}

fn parse_args() -> Result<CliArgs> {
    let mut args = env::args().skip(1).peekable();
    let mut symbol = None;
    let mut quantity = None;
    let mut trials = 500usize;
    let mut segments = 6usize;
    let mut workers = None;
    let mut data_dir = None;
    let mut out = None;
    let mut top = 10usize;
    let mut seed = None;
    let mut refine_from = None;
    let mut refine_top = 20usize;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--symbol" => symbol = args.next(),
            "--quantity" => quantity = args.next().and_then(|s| s.parse().ok()),
            "--trials" => trials = args.next().and_then(|s| s.parse().ok()).unwrap_or(trials),
            "--segments" => segments = args.next().and_then(|s| s.parse().ok()).unwrap_or(segments),
            "--workers" => workers = args.next().and_then(|s| s.parse().ok()),
            "--data-dir" => data_dir = args.next(),
            "--out" => out = args.next().map(PathBuf::from),
            "--top" => top = args.next().and_then(|s| s.parse().ok()).unwrap_or(top),
            "--seed" => seed = args.next().and_then(|s| s.parse().ok()),
            "--refine-from" => refine_from = args.next().map(PathBuf::from),
            "--refine-top" => refine_top = args.next().and_then(|s| s.parse().ok()).unwrap_or(refine_top),
            other => return Err(anyhow!("Unknown arg: {other}")),
        }
    }
    Ok(CliArgs {
        symbol: symbol.ok_or_else(|| anyhow!("--symbol is required"))?,
        quantity: quantity.ok_or_else(|| anyhow!("--quantity is required"))?,
        trials,
        segments,
        workers,
        data_dir,
        out,
        top,
        seed,
        refine_from,
        refine_top,
    })
}

#[derive(Clone, Debug)]
struct TrialResult {
    params: SampledParams,
    // Combined (all-segment) robustness — kept for backwards comparison.
    robustness: f64,
    positive: u32,
    total: u32,
    mean_return: f64,
    std_return: f64,
    worst_return: f64,
    best_return: f64,
    worst_dd: f64,
    mean_sharpe: f64,
    // In-sample (first half of segments) — what a meta-tuner would optimize on.
    is_robustness: f64,
    is_positive: u32,
    is_total: u32,
    is_mean_return: f64,
    is_worst_return: f64,
    // Out-of-sample (second half) — the real generalization test.
    oos_robustness: f64,
    oos_positive: u32,
    oos_total: u32,
    oos_mean_return: f64,
    oos_worst_return: f64,
    // Ranking score = min(IS, OOS) so meta-overfit configs (great IS, weak
    // OOS) are penalized to the weaker half. This is the column callers
    // should sort by.
    ranking_score: f64,
}

fn load_seeds_from_csv(path: &std::path::Path, top_k: usize) -> Result<Vec<SampledParams>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("read refine-from CSV: {}", path.display()))?;
    let mut lines = text.lines();
    // Skip header
    lines.next();
    let mut seeds = Vec::new();
    for (i, line) in lines.enumerate() {
        if i >= top_k {
            break;
        }
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 19 {
            continue;
        }
        // Column order produced by `--out` writer:
        // 0:rank,1:robustness,2:positive,3:total,4:mean,5:std,6:worst,7:best,
        // 8:dd,9:sharpe,10:strategy_mode,11:threshold,12:buying_exponent,
        // 13:selling_exponent,14:sensitivity_buy,15:sensitivity_sell,
        // 16:adx_filter_min,17:adx_filter_max,18:regime_adx_threshold
        let parse_f = |s: &str| s.trim().parse::<f64>().ok();
        let parse_u = |s: &str| s.trim().parse::<usize>().ok();
        let parse_i = |s: &str| s.trim().parse::<i32>().ok();
        let parse_optf = |s: &str| if s.trim().is_empty() { None } else { s.trim().parse::<f64>().ok() };
        let mode_str = cols[10].trim();
        let strategy_mode: &'static str = match mode_str {
            "mean_reversion" => "mean_reversion",
            "trend_follow" => "trend_follow",
            "adaptive" => "adaptive",
            _ => continue,
        };
        let Some(threshold) = parse_f(cols[11]) else { continue };
        let Some(buying_exponent) = parse_f(cols[12]) else { continue };
        let Some(selling_exponent) = parse_f(cols[13]) else { continue };
        let Some(sensitivity_buy) = parse_f(cols[14]) else { continue };
        let Some(sensitivity_sell) = parse_f(cols[15]) else { continue };
        let adx_filter_min = parse_optf(cols[16]);
        let adx_filter_max = parse_optf(cols[17]);
        let Some(regime_adx_threshold) = parse_f(cols[18]) else { continue };
        // Extended fields (cols 30+). Older CSVs don't have these — fall
        // back to catalog defaults so refinement still works.
        let ema_exponent = cols.get(30).and_then(|s| parse_f(s)).unwrap_or(1.5);
        let bollinger_exponent = cols.get(31).and_then(|s| parse_f(s)).unwrap_or(1.15);
        let macd_exponent = cols.get(32).and_then(|s| parse_f(s)).unwrap_or(1.25);
        let rsi_exponent = cols.get(33).and_then(|s| parse_f(s)).unwrap_or(1.15);
        let vwap_exponent = cols.get(34).and_then(|s| parse_f(s)).unwrap_or(1.2);
        let ichimoku_exponent = cols.get(35).and_then(|s| parse_f(s)).unwrap_or(1.2);
        let ema_short_period = cols.get(36).and_then(|s| parse_i(s)).unwrap_or(24);
        let ema_long_period = cols.get(37).and_then(|s| parse_i(s)).unwrap_or(168);
        let bollinger_period = cols.get(38).and_then(|s| parse_i(s)).unwrap_or(48);
        let macd_fast = cols.get(39).and_then(|s| parse_u(s)).unwrap_or(24);
        let macd_slow = cols.get(40).and_then(|s| parse_u(s)).unwrap_or(168);
        let macd_signal = cols.get(41).and_then(|s| parse_u(s)).unwrap_or(30);
        let rsi_period = cols.get(42).and_then(|s| parse_u(s)).unwrap_or(14);
        let bollinger_stddev = cols.get(43).and_then(|s| parse_f(s)).unwrap_or(2.0);
        seeds.push(SampledParams {
            strategy_mode,
            threshold,
            buying_exponent,
            selling_exponent,
            sensitivity_buy,
            sensitivity_sell,
            adx_filter_min,
            adx_filter_max,
            regime_adx_threshold,
            ema_exponent,
            bollinger_exponent,
            macd_exponent,
            rsi_exponent,
            vwap_exponent,
            ichimoku_exponent,
            ema_short_period,
            ema_long_period,
            bollinger_period,
            macd_fast,
            macd_slow,
            macd_signal,
            rsi_period,
            bollinger_stddev,
            // Seed CSV predates the rsi_mode column; default to legacy RSI.
            rsi_mode: "legacy".to_string(),
        });
    }
    if seeds.is_empty() {
        return Err(anyhow!("no usable rows in {}", path.display()));
    }
    Ok(seeds)
}

fn run_trial(
    base: &HistoricalRunnerConfig,
    klines: &[Kline],
    params: SampledParams,
    n_segments: usize,
) -> Option<TrialResult> {
    let cfg = apply_sampled(base, &params);
    let bot = build_trading_bot(&cfg).ok()?;
    let costs = resolve_costs_from_config(&cfg);
    let report = run_walk_forward_on_klines(
        &cfg.symbol,
        &cfg.timeframe,
        klines,
        &bot,
        cfg.backtest.initial_balance,
        costs,
        n_segments,
    )
    .ok()?;
    // Train/test split: first half = in-sample, second half = out-of-sample.
    // For 6 segments → 3 IS + 3 OOS. We rank by min(IS, OOS) so a config
    // that scores 90 on IS and 30 on OOS gets ranked as 30 — penalized for
    // meta-overfitting to the segments we happened to test.
    let split_at = (report.segments.len() + 1) / 2;
    let is_metrics = compute_subset_metrics(&report.segments[..split_at]);
    let oos_metrics = compute_subset_metrics(&report.segments[split_at..]);
    let ranking_score = is_metrics.robustness_score.min(oos_metrics.robustness_score);
    Some(TrialResult {
        params,
        robustness: report.robustness_score,
        positive: report.positive_periods,
        total: report.total_periods,
        mean_return: report.mean_return_pct,
        std_return: report.std_return_pct,
        worst_return: report.worst_return_pct,
        best_return: report.best_return_pct,
        worst_dd: report.worst_drawdown_pct,
        mean_sharpe: report.mean_sharpe,
        is_robustness: is_metrics.robustness_score,
        is_positive: is_metrics.positive,
        is_total: is_metrics.n,
        is_mean_return: is_metrics.mean_return_pct,
        is_worst_return: is_metrics.worst_return_pct,
        oos_robustness: oos_metrics.robustness_score,
        oos_positive: oos_metrics.positive,
        oos_total: oos_metrics.n,
        oos_mean_return: oos_metrics.mean_return_pct,
        oos_worst_return: oos_metrics.worst_return_pct,
        ranking_score,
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

    let base = build_base_config(&args.symbol, args.quantity, &data_dir);
    println!(
        "Loading klines: {} {} (data_dir={})…",
        args.symbol, base.timeframe, data_dir
    );
    let load_started = Instant::now();
    let klines = load_klines_from_runner_config(&base)
        .context("load klines")?;
    let klines = if let Some(max) = base.max_candles {
        if klines.len() > max {
            klines[klines.len() - max..].to_vec()
        } else {
            klines
        }
    } else {
        klines
    };
    println!(
        "Loaded {} klines in {:.1}s",
        klines.len(),
        load_started.elapsed().as_secs_f64()
    );

    let workers = args
        .workers
        .or_else(|| std::thread::available_parallelism().ok().map(|n| n.get()))
        .unwrap_or(4);

    // Two modes: pure random search OR local refinement around top-K seeds
    // loaded from a previous run's CSV. Refinement perturbs each seed
    // `trials/refine_top` times and is what lifts random-search winners
    // into a local maximum.
    let seeds: Vec<SampledParams> = if let Some(path) = args.refine_from.as_ref() {
        load_seeds_from_csv(path, args.refine_top)?
    } else {
        Vec::new()
    };
    if !seeds.is_empty() {
        println!(
            "Refining {} seeds × {} perturbations each = {} total trials on {} workers",
            seeds.len(),
            args.trials / seeds.len().max(1),
            args.trials,
            workers
        );
    } else {
        println!(
            "Sweeping {} trials × {} segments on {} workers",
            args.trials, args.segments, workers
        );
    }
    let started = Instant::now();
    let progress = Mutex::new(0usize);
    let results: Vec<TrialResult> = (0..args.trials)
        .into_par_iter()
        .filter_map(|i| {
            let mut rng = rand::rng();
            let params = if seeds.is_empty() {
                sample(&mut rng)
            } else {
                let seed = &seeds[i % seeds.len()];
                perturb(seed, &mut rng)
            };
            let res = run_trial(&base, &klines, params, args.segments);
            {
                let mut p = progress.lock().unwrap();
                *p += 1;
                if *p % 50 == 0 || *p == args.trials {
                    eprintln!("  …{}/{} trials done", *p, args.trials);
                }
            }
            res
        })
        .collect();
    let elapsed = started.elapsed().as_secs_f64();
    println!(
        "Done: {}/{} trials succeeded in {:.1}s ({:.2}s/trial)",
        results.len(),
        args.trials,
        elapsed,
        elapsed / (args.trials as f64).max(1.0)
    );

    let mut sorted = results.clone();
    // Rank by min(IS, OOS) — penalizes meta-overfit.
    sorted.sort_by(|a, b| b.ranking_score.partial_cmp(&a.ranking_score).unwrap_or(std::cmp::Ordering::Equal));

    println!();
    println!("Top {} by min(IS, OOS) robustness — meta-overfit penalized:", args.top.min(sorted.len()));
    println!(
        "  {:<4} {:>5}  {:>5}  {:>5}  {:<14} {:>5}  {:>+7}  {:>+7}  {:>7}",
        "rank", "rank↓", "IS", "OOS", "mode", "all-pos", "IS-mean", "OOS-mean", "OOS-worst"
    );
    for (i, r) in sorted.iter().take(args.top).enumerate() {
        println!(
            "  {:<4} {:>5.1}  {:>5.1}  {:>5.1}  {:<14} {:>2}/{:<2}   {:>+6.2}%   {:>+6.2}%   {:>+6.2}%",
            i + 1,
            r.ranking_score,
            r.is_robustness,
            r.oos_robustness,
            r.params.strategy_mode,
            r.positive, r.total,
            r.is_mean_return,
            r.oos_mean_return,
            r.oos_worst_return,
        );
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
        // CSV is ranked by min(IS, OOS) = ranking_score. Columns 1-19 mirror
        // the older layout for backward-compat with the existing CSV loader
        // in --refine-from. Columns 20+ are the new IS/OOS split fields and
        // the expanded indicator dimensions.
        writeln!(
            f,
            "rank,robustness,positive,total,mean_return_pct,std_return_pct,worst_return_pct,best_return_pct,worst_dd_pct,mean_sharpe,strategy_mode,threshold,buying_exponent,selling_exponent,sensitivity_buy,sensitivity_sell,adx_filter_min,adx_filter_max,regime_adx_threshold,is_robustness,is_positive,is_total,is_mean_return_pct,is_worst_return_pct,oos_robustness,oos_positive,oos_total,oos_mean_return_pct,oos_worst_return_pct,ranking_score,ema_exponent,bollinger_exponent,macd_exponent,rsi_exponent,vwap_exponent,ichimoku_exponent,ema_short_period,ema_long_period,bollinger_period,macd_fast,macd_slow,macd_signal,rsi_period,bollinger_stddev"
        )?;
        for (i, r) in sorted.iter().enumerate() {
            writeln!(
                f,
                "{},{:.3},{},{},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{},{:.4},{:.4},{:.4},{:.4},{:.4},{},{},{:.4},{:.3},{},{},{:.4},{:.4},{:.3},{},{},{:.4},{:.4},{:.3},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{},{},{},{},{},{},{},{:.4}",
                i + 1, r.robustness, r.positive, r.total,
                r.mean_return, r.std_return, r.worst_return, r.best_return,
                r.worst_dd, r.mean_sharpe,
                r.params.strategy_mode,
                r.params.threshold, r.params.buying_exponent, r.params.selling_exponent,
                r.params.sensitivity_buy, r.params.sensitivity_sell,
                r.params.adx_filter_min.map(|v| format!("{:.4}", v)).unwrap_or_else(|| "".into()),
                r.params.adx_filter_max.map(|v| format!("{:.4}", v)).unwrap_or_else(|| "".into()),
                r.params.regime_adx_threshold,
                r.is_robustness, r.is_positive, r.is_total, r.is_mean_return, r.is_worst_return,
                r.oos_robustness, r.oos_positive, r.oos_total, r.oos_mean_return, r.oos_worst_return,
                r.ranking_score,
                r.params.ema_exponent, r.params.bollinger_exponent, r.params.macd_exponent,
                r.params.rsi_exponent, r.params.vwap_exponent, r.params.ichimoku_exponent,
                r.params.ema_short_period, r.params.ema_long_period, r.params.bollinger_period,
                r.params.macd_fast, r.params.macd_slow, r.params.macd_signal, r.params.rsi_period,
                r.params.bollinger_stddev,
            )?;
        }
        println!("\nFull CSV: {}", out_path.display());
    }
    // Suppress dead-code warning on unused trial seed CLI arg (reserved for
    // deterministic re-runs once we add a seeded RNG per worker).
    let _ = args.seed;

    Ok(())
}
