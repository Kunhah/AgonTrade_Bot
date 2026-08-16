//! Out-of-sample validation on a different time window.
//!
//! Loads the top-N configs from a `param_search_joint` CSV (or comparable),
//! and runs walk-forward on TWO time windows per symbol:
//!   - Window A: 2024-04 → 2026-03  (the "training" window the joint sweep used)
//!   - Window B: 2022-04 → 2024-03  (the 2y BEFORE that — never seen during search)
//!
//! For each (config, symbol, window), reports IS/OOS robustness scores. The
//! single number that matters: **does the config's Window-B score look
//! similar to its Window-A score?** If yes → real generalizing edge. If
//! Window-B collapses → the joint-sweep winners were still overfit, just
//! at a more subtle level than per-symbol overfitting.
//!
//! Usage:
//!   validate_configs --from <joint.csv> [--top 10] [--workers N] [--out cmp.csv]

use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use rayon::prelude::*;

use epochalquant::brokers::Kline;
use epochalquant::research::{
    HistoricalRunnerConfig, build_trading_bot, compute_subset_metrics,
    load_klines_from_runner_config, resolve_costs_from_config, run_walk_forward_on_klines,
};
use epochalquant::strategy_search::{
    SampledParams, apply_sampled, build_base_config,
};

// Window boundaries in milliseconds since epoch.
// Window A (training): 2024-04-01 → 2026-04-01  (most recent ~2 years, what the joint sweep saw)
// Window B (OOS):      2022-04-01 → 2024-04-01  (the 2 years BEFORE — never seen)
const WINDOW_A_START_MS: i64 = 1_711_929_600_000; // 2024-04-01 00:00 UTC
const WINDOW_A_END_MS: i64 = 1_775_001_600_000;   // 2026-04-01 00:00 UTC (2 years later)
const WINDOW_B_START_MS: i64 = 1_648_771_200_000; // 2022-04-01 00:00 UTC
const WINDOW_B_END_MS: i64 = 1_711_929_600_000;   // 2024-04-01 00:00 UTC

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
struct CliArgs {
    from: PathBuf,
    top: usize,
    workers: Option<usize>,
    out: Option<PathBuf>,
    data_dir: Option<String>,
    segments: usize,
}

fn parse_args() -> Result<CliArgs> {
    let mut args = env::args().skip(1);
    let mut from = None;
    let mut top = 10usize;
    let mut workers = None;
    let mut out = None;
    let mut data_dir = None;
    let mut segments = 6usize;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--from" => from = args.next().map(PathBuf::from),
            "--top" => top = args.next().and_then(|s| s.parse().ok()).unwrap_or(top),
            "--workers" => workers = args.next().and_then(|s| s.parse().ok()),
            "--out" => out = args.next().map(PathBuf::from),
            "--data-dir" => data_dir = args.next(),
            "--segments" => segments = args.next().and_then(|s| s.parse().ok()).unwrap_or(segments),
            other => return Err(anyhow!("Unknown arg: {other}")),
        }
    }
    Ok(CliArgs {
        from: from.ok_or_else(|| anyhow!("--from <csv> is required"))?,
        top,
        workers,
        out,
        data_dir,
        segments,
    })
}

/// Pull SampledParams from a joint-CSV row. Joint CSV column order (1-indexed):
///   1:rank, 2:ranking_score, 3:mean_score, 4:n_passes_70, 5:n_passes_50,
///   6:worst_symbol, 7:best_symbol, 8:strategy_mode,
///   9-71: per-symbol fields (9 cols × 7 syms = 63 cols)
///   72:threshold, 73:buy_exp, 74:sell_exp, 75:sens_buy, 76:sens_sell,
///   77:adx_min, 78:adx_max, 79:regime_adx,
///   80:ema_exp, 81:bb_exp, 82:macd_exp, 83:rsi_exp, 84:vwap_exp, 85:ichi_exp,
///   86:ema_short, 87:ema_long, 88:bb_period, 89:macd_fast, 90:macd_slow,
///   91:macd_signal, 92:rsi_period, 93:bb_stddev
fn load_joint_csv_configs(path: &std::path::Path, top_k: usize) -> Result<Vec<SampledParams>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("read joint csv: {}", path.display()))?;
    let mut lines = text.lines();
    lines.next(); // header
    let mut out = Vec::new();
    for (i, line) in lines.enumerate() {
        if i >= top_k {
            break;
        }
        let c: Vec<&str> = line.split(',').collect();
        if c.len() < 93 {
            continue;
        }
        let parse_f = |s: &str| s.trim().parse::<f64>().ok();
        let parse_u = |s: &str| s.trim().parse::<usize>().ok();
        let parse_i = |s: &str| s.trim().parse::<i32>().ok();
        let parse_optf = |s: &str| if s.trim().is_empty() { None } else { s.trim().parse::<f64>().ok() };

        // 1-indexed in the doc → 0-indexed in c[]
        let mode_str = c.get(7).map(|s| s.trim()).unwrap_or("");
        let strategy_mode: &'static str = match mode_str {
            "mean_reversion" => "mean_reversion",
            "trend_follow" => "trend_follow",
            "adaptive" => "adaptive",
            _ => continue,
        };

        let Some(threshold) = parse_f(c[71]) else { continue };
        let Some(buying_exponent) = parse_f(c[72]) else { continue };
        let Some(selling_exponent) = parse_f(c[73]) else { continue };
        let Some(sensitivity_buy) = parse_f(c[74]) else { continue };
        let Some(sensitivity_sell) = parse_f(c[75]) else { continue };
        let adx_filter_min = parse_optf(c[76]);
        let adx_filter_max = parse_optf(c[77]);
        let Some(regime_adx_threshold) = parse_f(c[78]) else { continue };

        let Some(ema_exponent) = parse_f(c[79]) else { continue };
        let Some(bollinger_exponent) = parse_f(c[80]) else { continue };
        let Some(macd_exponent) = parse_f(c[81]) else { continue };
        let Some(rsi_exponent) = parse_f(c[82]) else { continue };
        let Some(vwap_exponent) = parse_f(c[83]) else { continue };
        let Some(ichimoku_exponent) = parse_f(c[84]) else { continue };

        let Some(ema_short_period) = parse_i(c[85]) else { continue };
        let Some(ema_long_period) = parse_i(c[86]) else { continue };
        let Some(bollinger_period) = parse_i(c[87]) else { continue };
        let Some(macd_fast) = parse_u(c[88]) else { continue };
        let Some(macd_slow) = parse_u(c[89]) else { continue };
        let Some(macd_signal) = parse_u(c[90]) else { continue };
        let Some(rsi_period) = parse_u(c[91]) else { continue };
        let Some(bollinger_stddev) = parse_f(c[92]) else { continue };

        out.push(SampledParams {
            strategy_mode, threshold,
            buying_exponent, selling_exponent,
            sensitivity_buy, sensitivity_sell,
            adx_filter_min, adx_filter_max, regime_adx_threshold,
            ema_exponent, bollinger_exponent, macd_exponent,
            rsi_exponent, vwap_exponent, ichimoku_exponent,
            ema_short_period, ema_long_period, bollinger_period,
            macd_fast, macd_slow, macd_signal, rsi_period, bollinger_stddev,
            // Joint CSV predates the rsi_mode column; default to legacy RSI
            // (rsi_mode==0 equivalent) to preserve prior behavior.
            rsi_mode: "legacy".to_string(),
        });
    }
    if out.is_empty() {
        return Err(anyhow!("no usable rows in {}", path.display()));
    }
    Ok(out)
}

/// Filter klines to [start_ms, end_ms). Klines are assumed already sorted
/// by open_time.
fn slice_window(klines: &[Kline], start_ms: i64, end_ms: i64) -> Vec<Kline> {
    klines.iter().filter(|k| k.open_time >= start_ms && k.open_time < end_ms).cloned().collect()
}

#[derive(Clone, Debug)]
struct WindowResult {
    is_score: f64,
    oos_score: f64,
    combined_score: f64,
    is_mean: f64,
    oos_mean: f64,
    is_worst: f64,
    oos_worst: f64,
}

fn evaluate(
    base: &HistoricalRunnerConfig,
    klines: &[Kline],
    params: &SampledParams,
    n_segments: usize,
) -> Option<WindowResult> {
    let cfg = apply_sampled(base, params);
    let bot = build_trading_bot(&cfg).ok()?;
    let costs = resolve_costs_from_config(&cfg);
    let report = run_walk_forward_on_klines(
        &cfg.symbol, &cfg.timeframe, klines, &bot,
        cfg.backtest.initial_balance, costs, n_segments,
    ).ok()?;
    let split_at = (report.segments.len() + 1) / 2;
    let is_m = compute_subset_metrics(&report.segments[..split_at]);
    let oos_m = compute_subset_metrics(&report.segments[split_at..]);
    Some(WindowResult {
        is_score: is_m.robustness_score,
        oos_score: oos_m.robustness_score,
        combined_score: report.robustness_score,
        is_mean: is_m.mean_return_pct,
        oos_mean: oos_m.mean_return_pct,
        is_worst: is_m.worst_return_pct,
        oos_worst: oos_m.worst_return_pct,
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

    let configs = load_joint_csv_configs(&args.from, args.top)
        .context("load configs from joint CSV")?;
    println!("Loaded {} configs from {}", configs.len(), args.from.display());

    // Pre-load full historical data per symbol, then pre-slice to A/B once.
    println!("Loading + slicing klines for {} symbols…", TARGETS.len());
    let load_start = Instant::now();
    let mut per_symbol: Vec<(&'static str, HistoricalRunnerConfig, Vec<Kline>, Vec<Kline>)> = Vec::with_capacity(TARGETS.len());
    for &(sym, qty) in TARGETS {
        // Build the runner config with NO max_candles cap so we get every available kline.
        let mut base = build_base_config(sym, qty, &data_dir);
        base.max_candles = None;
        let klines = load_klines_from_runner_config(&base)
            .with_context(|| format!("load klines for {sym}"))?;
        let win_a = slice_window(&klines, WINDOW_A_START_MS, WINDOW_A_END_MS);
        let win_b = slice_window(&klines, WINDOW_B_START_MS, WINDOW_B_END_MS);
        println!(
            "  {sym}: {} total klines · window-A={} · window-B={}",
            klines.len(), win_a.len(), win_b.len()
        );
        per_symbol.push((sym, base, win_a, win_b));
    }
    println!("Loaded in {:.1}s\n", load_start.elapsed().as_secs_f64());

    // Evaluate each config × symbol × window. Parallelize over (config, symbol).
    let mut rows: Vec<(usize, &'static str, WindowResult, WindowResult)> = (0..configs.len())
        .flat_map(|i| per_symbol.iter().map(move |s| (i, s)))
        .collect::<Vec<_>>()
        .into_par_iter()
        .filter_map(|(i, (sym, base, win_a, win_b))| {
            let p = &configs[i];
            let a = evaluate(base, win_a, p, args.segments)?;
            let b = evaluate(base, win_b, p, args.segments)?;
            Some((i, *sym, a, b))
        })
        .collect();
    rows.sort_by_key(|(i, sym, _, _)| (*i, *sym));

    // Print compact comparison table.
    println!("===== Cross-window validation =====");
    println!("Window A (training):  2024-04 → 2026-04 — what the joint sweep saw");
    println!("Window B (true OOS):  2022-04 → 2024-04 — never seen by the search");
    println!();
    for i in 0..configs.len() {
        println!("--- Config rank {} ---", i + 1);
        println!(
            "  {:<8}  A-IS    A-OOS   ΔA      B-IS    B-OOS   ΔB      A-OOS  B-OOS   gap",
            "symbol",
        );
        let mut symbol_block: Vec<(&str, f64, f64, f64, f64)> = Vec::new();
        for (ci, sym, a, b) in rows.iter() {
            if *ci != i { continue; }
            let delta_a = a.oos_score - a.is_score;
            let delta_b = b.oos_score - b.is_score;
            let oos_gap = b.oos_score - a.oos_score;
            println!(
                "  {:<8} {:>6.1}  {:>6.1}  {:>+6.1}  {:>6.1}  {:>6.1}  {:>+6.1}  {:>6.1} {:>6.1} {:>+6.1}",
                sym,
                a.is_score, a.oos_score, delta_a,
                b.is_score, b.oos_score, delta_b,
                a.oos_score, b.oos_score, oos_gap,
            );
            symbol_block.push((sym, a.is_score, a.oos_score, b.is_score, b.oos_score));
        }
        // Per-config summary: min and mean across both windows × IS/OOS.
        let all_scores: Vec<f64> = symbol_block.iter()
            .flat_map(|(_, ai, ao, bi, bo)| vec![*ai, *ao, *bi, *bo])
            .collect();
        let min_all = all_scores.iter().cloned().fold(f64::INFINITY, f64::min);
        let mean_all = all_scores.iter().sum::<f64>() / all_scores.len() as f64;
        let b_legs: Vec<f64> = symbol_block.iter()
            .flat_map(|(_, _, _, bi, bo)| vec![*bi, *bo])
            .collect();
        let min_b = b_legs.iter().cloned().fold(f64::INFINITY, f64::min);
        let mean_b = b_legs.iter().sum::<f64>() / b_legs.len() as f64;
        println!(
            "  summary: min(all 28 legs)={:.1}  mean={:.1}  |  Window-B min={:.1}  Window-B mean={:.1}",
            min_all, mean_all, min_b, mean_b,
        );
        println!();
    }

    // CSV output.
    if let Some(out_path) = args.out.as_ref() {
        if let Some(parent) = out_path.parent() { std::fs::create_dir_all(parent).ok(); }
        let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(out_path)?;
        writeln!(f, "config_rank,symbol,A_is,A_oos,A_combined,A_is_mean,A_oos_mean,A_is_worst,A_oos_worst,B_is,B_oos,B_combined,B_is_mean,B_oos_mean,B_is_worst,B_oos_worst,oos_gap")?;
        for (i, sym, a, b) in rows.iter() {
            let oos_gap = b.oos_score - a.oos_score;
            writeln!(
                f,
                "{},{},{:.3},{:.3},{:.3},{:.4},{:.4},{:.4},{:.4},{:.3},{:.3},{:.3},{:.4},{:.4},{:.4},{:.4},{:+.3}",
                i + 1, sym,
                a.is_score, a.oos_score, a.combined_score, a.is_mean, a.oos_mean, a.is_worst, a.oos_worst,
                b.is_score, b.oos_score, b.combined_score, b.is_mean, b.oos_mean, b.is_worst, b.oos_worst,
                oos_gap,
            )?;
        }
        println!("CSV: {}", out_path.display());
    }

    Ok(())
}
