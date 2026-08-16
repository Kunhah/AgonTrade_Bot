//! CPU-only parameter search for a single (symbol, market) pair.
//!
//! Identical algorithm to `src/bin/gpu_param_search.rs` — both use the
//! production-faithful walk-forward kernel (`walk_forward_kernel::run_segment`)
//! verified bit-parity against the production engine by
//! `src/bin/kernel_parity_check.rs`. The same `--seed N` produces the same
//! configs and the same rankings on both binaries; the GPU one is ~50× faster
//! on suitable hardware.
//!
//! Why both: CPU runs anywhere `cargo build` works (no CUDA toolkit needed);
//! GPU runs at sweep scale. The CPU binary is also the reference for the
//! kernel-vs-CUDA parity script.
//!
//! Usage:
//!   cargo build --release --bin cpu_param_search
//!   ./target-local/release/cpu_param_search \
//!       --symbol ETHUSDT --quantity 0.05 \
//!       --trials 4096 --segments 6 \
//!       [--workers 12] [--out /tmp/cpu_search/ETHUSDT.csv] [--top 50]

use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rayon::prelude::*;
use rust_decimal::prelude::ToPrimitive;

use epochalquant::brokers::Kline;
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};
use epochalquant::walk_forward_kernel::{
    BacktestEnv, SampledConfig, SegmentResult, make_segments, run_segment, sample_config,
};

#[derive(Clone, Debug)]
struct CliArgs {
    symbol: String,
    quantity: f64,
    trials: usize,
    segments: usize,
    holdout_segments: usize,
    timeframe: String,
    max_candles: usize,
    allow_short: bool,
    workers: Option<usize>,
    data_dir: Option<String>,
    out: Option<PathBuf>,
    top: usize,
    seed: u64,
    initial_balance: f64,
    broker_fee_bps: f64,
    slippage_bps: f64,
    max_lots_cap: u32,
    /// Trailing fraction of klines carved off BEFORE segmentation as a truly
    /// locked holdout — never seen by the search, scored once on the top
    /// configs. 0.0 disables it (and the run is flagged NOT deploy-grade).
    lock_holdout_frac: f64,
    /// Bootstrap resamples for the per-config alpha p-value (0 disables).
    bootstrap_resamples: usize,
    /// If > 0, gate the winners: PASS requires deflated Sharpe > 0 AND
    /// probabilistic Sharpe >= this confidence (e.g. 0.95).
    gate_confidence: f64,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            symbol: String::new(), quantity: 0.0,
            trials: 4096, segments: 6,
            holdout_segments: 0,
            timeframe: "1h".to_string(), max_candles: 17520,
            allow_short: false,
            workers: None, data_dir: None, out: None,
            top: 50, seed: 0xC0FFEE,
            initial_balance: 10_000.0,
            broker_fee_bps: 6.0, slippage_bps: 10.0,
            max_lots_cap: 200,
            lock_holdout_frac: 0.2,
            bootstrap_resamples: 2000,
            gate_confidence: 0.0,
        }
    }
}

fn parse_args() -> Result<CliArgs> {
    let mut args = env::args().skip(1).peekable();
    let mut out = CliArgs::default();
    let mut symbol = None;
    let mut quantity = None;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--symbol"           => symbol = args.next(),
            "--quantity"         => quantity = args.next().and_then(|s| s.parse().ok()),
            "--trials"           => out.trials = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.trials),
            "--segments"         => out.segments = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.segments),
            "--holdout-segments" => out.holdout_segments = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.holdout_segments),
            "--timeframe"        => out.timeframe = args.next().unwrap_or(out.timeframe),
            "--max-candles"      => out.max_candles = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.max_candles),
            "--allow-short"      => out.allow_short = true,
            "--workers"          => out.workers = args.next().and_then(|s| s.parse().ok()),
            "--data-dir"         => out.data_dir = args.next(),
            "--out"              => out.out = args.next().map(PathBuf::from),
            "--top"              => out.top = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.top),
            "--seed"             => out.seed = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.seed),
            "--initial-balance"  => out.initial_balance = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.initial_balance),
            "--broker-fee-bps"   => out.broker_fee_bps = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.broker_fee_bps),
            "--slippage-bps"     => out.slippage_bps = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.slippage_bps),
            "--max-lots-cap"     => out.max_lots_cap = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.max_lots_cap),
            "--lock-holdout-frac" => out.lock_holdout_frac = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.lock_holdout_frac),
            "--bootstrap-resamples" => out.bootstrap_resamples = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.bootstrap_resamples),
            "--gate-confidence"  => out.gate_confidence = args.next().and_then(|s| s.parse().ok()).unwrap_or(out.gate_confidence),
            other => return Err(anyhow!("Unknown arg: {other}")),
        }
    }
    out.symbol   = symbol.ok_or_else(|| anyhow!("--symbol is required"))?;
    out.quantity = quantity.ok_or_else(|| anyhow!("--quantity is required"))?;
    Ok(out)
}

fn klines_to_arrays(klines: &[Kline]) -> (Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>) {
    let n = klines.len();
    let mut opens   = Vec::with_capacity(n);
    let mut highs   = Vec::with_capacity(n);
    let mut lows    = Vec::with_capacity(n);
    let mut closes  = Vec::with_capacity(n);
    let mut volumes = Vec::with_capacity(n);
    for k in klines {
        opens.push(k.open.to_f64().unwrap_or(0.0));
        highs.push(k.high.to_f64().unwrap_or(0.0));
        lows.push(k.low.to_f64().unwrap_or(0.0));
        closes.push(k.close.to_f64().unwrap_or(0.0));
        volumes.push(k.volume.to_f64().unwrap_or(0.0));
    }
    (opens, highs, lows, closes, volumes)
}

use epochalquant::param_search_common::{
    csv_row, finalize_validation, mode_name, print_validation_summary, rank_one, RankedConfig,
    ValidationInputs, CSV_HEADER,
};

fn write_csv(path: &PathBuf, ranked: &[RankedConfig]) -> Result<()> {
    if let Some(parent) = path.parent() { std::fs::create_dir_all(parent)?; }
    let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(path)?;
    writeln!(f, "{}", CSV_HEADER)?;
    for (i, r) in ranked.iter().enumerate() {
        writeln!(f, "{}", csv_row(i + 1, r))?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let started = Instant::now();

    if let Some(w) = args.workers {
        rayon::ThreadPoolBuilder::new().num_threads(w).build_global()
            .context("rayon thread pool init")?;
    }

    let data_dir = args.data_dir.clone().unwrap_or_else(||
        format!("{}/past_data", env::var("CARGO_MANIFEST_DIR").unwrap_or_default())
    );
    let mut runner = HistoricalRunnerConfig::default();
    runner.data_dir   = data_dir;
    runner.symbol     = args.symbol.clone();
    runner.timeframe  = args.timeframe.clone();
    runner.data_timeframe = Some("5m".to_string());
    runner.max_candles = Some(args.max_candles);
    let klines = load_klines_from_runner_config(&runner)
        .with_context(|| format!("loading klines for {}", args.symbol))?;
    if klines.len() < args.segments * 200 {
        return Err(anyhow!("not enough klines ({}) for {} segments × 200-bar warmup",
            klines.len(), args.segments));
    }
    if args.holdout_segments >= args.segments {
        return Err(anyhow!("--holdout-segments ({}) must be < --segments ({})",
            args.holdout_segments, args.segments));
    }
    println!("Loaded {} klines for {} ({}s)", klines.len(), args.symbol,
             started.elapsed().as_secs());

    let (opens, highs, lows, closes, volumes) = klines_to_arrays(&klines);

    // ── Locked holdout: carve a trailing fraction off BEFORE segmentation so
    //    it is NEVER seen by the search. Scored once on the top configs. This
    //    is the only holdout immune to re-searching with different --segments.
    let n_all = klines.len();
    let frac = args.lock_holdout_frac.clamp(0.0, 0.5);
    let lock_n = ((n_all as f64) * frac).round() as usize;
    let search_n = n_all - lock_n;
    if search_n < args.segments * 200 {
        return Err(anyhow!("after locking {} holdout bars only {} remain — too few for {} segments × 200-bar warmup",
            lock_n, search_n, args.segments));
    }
    if lock_n > 0 {
        println!("LOCKED HOLDOUT: last {} bars ({:.0}%) reserved & never searched; {} bars used for search.",
                 lock_n, frac * 100.0, search_n);
    } else {
        println!("⚠️  NO LOCKED HOLDOUT (--lock-holdout-frac 0) — results are NOT deploy-grade; \
                  nothing prevents re-searching the same history.");
    }

    let segments = make_segments(search_n, args.segments);
    // Per-segment buy-and-hold return % (close-to-close), aligned with segments.
    let seg_bh: Vec<f64> = segments.iter().map(|&(s, e)| {
        if e > s + 1 && closes[s] > 0.0 { (closes[e - 1] / closes[s] - 1.0) * 100.0 } else { 0.0 }
    }).collect();
    if args.holdout_segments > 0 {
        println!("Ranking on first {} search-segments; reserving last {} as soft OOS",
                 args.segments - args.holdout_segments, args.holdout_segments);
    }
    let mut rng = StdRng::seed_from_u64(args.seed);
    let configs: Vec<SampledConfig> = (0..args.trials).map(|_| sample_config(&mut rng)).collect();
    println!("Sampled {} configs × {} segments = {} backtests (CPU rayon)",
             configs.len(), args.segments, configs.len() * args.segments);
    let env = BacktestEnv {
        initial_balance: args.initial_balance,
        broker_fee_bps: args.broker_fee_bps,
        slippage_bps: args.slippage_bps,
        quantity_per_lot: args.quantity,
        max_lots_cap: args.max_lots_cap,
        allow_short: args.allow_short,
    };

    let kernel_started = Instant::now();
    let mut ranked: Vec<RankedConfig> = configs.par_iter().map(|cfg| {
        let seg_results: Vec<SegmentResult> = segments.iter().map(|&(s, e)| {
            run_segment(&opens, &highs, &lows, &closes, &volumes, s, e, cfg, &env)
        }).collect();
        rank_one(cfg, &seg_results, &seg_bh, args.holdout_segments)
    }).collect();
    let kernel_ms = kernel_started.elapsed().as_millis();
    println!("CPU sweep finished in {} ms ({:.0} configs/sec)",
             kernel_ms,
             (configs.len() as f64) / (kernel_ms as f64 / 1000.0).max(1e-3));

    ranked.sort_by(|a, b| b.ranking_score.partial_cmp(&a.ranking_score).unwrap_or(std::cmp::Ordering::Equal));

    // ── Honest validation stats on the winners (shared module) ──────────────
    let all_train_sharpes: Vec<f64> = ranked.iter().map(|r| r.train_sharpe).collect();
    let n_trials = ranked.len();
    let mut top: Vec<RankedConfig> = ranked.iter().take(args.top).cloned().collect();
    let vinp = ValidationInputs {
        opens: &opens, highs: &highs, lows: &lows, closes: &closes, volumes: &volumes,
        segments: &segments, seg_bh: &seg_bh, env: &env,
        holdout_segments: args.holdout_segments,
        lock_n, search_n, n_all,
        bootstrap_resamples: args.bootstrap_resamples,
        gate_confidence: args.gate_confidence,
        seed: args.seed,
    };
    finalize_validation(&mut top, &all_train_sharpes, n_trials, &vinp);

    println!("\nTop {} configs (ranked on train segments only; holdout = honest OOS):", top.len().min(10));
    println!(
        "{:>4} {:>9} {:>9} {:>10} {:>10} {:>12} {:>9} {:>10} {:>14}",
        "#", "score", "OOS_rob", "OOS_mean%", "hold_mean%", "hold_alpha%", "hold_dd%", "trainDD%", "mode"
    );
    for (i, r) in top.iter().take(10).enumerate() {
        println!(
            "{:>4} {:>9.2} {:>9.2} {:>10.2} {:>10.2} {:>12.2} {:>9.2} {:>10.2} {:>14}",
            i + 1, r.ranking_score, r.oos_robustness, r.oos_mean_return,
            r.holdout_mean_return, r.holdout_alpha, r.holdout_worst_dd, r.train_worst_dd,
            mode_name(r.config.strategy_mode)
        );
    }
    print_validation_summary(&top, &all_train_sharpes, n_trials, lock_n,
                             args.bootstrap_resamples, args.gate_confidence);

    let out_path = args.out.clone().unwrap_or_else(||
        PathBuf::from(format!("/tmp/cpu_search/{}.csv", args.symbol))
    );
    write_csv(&out_path, &top)?;
    println!("\nWrote top {} configs to {}", top.len(), out_path.display());
    println!("Total elapsed: {} ms", started.elapsed().as_millis());
    Ok(())
}
