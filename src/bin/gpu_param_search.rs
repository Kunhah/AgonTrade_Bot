//! GPU-accelerated parameter search for a single (symbol, market) pair.
//!
//! Same algorithm and ranking metric as `src/bin/cpu_param_search.rs` (same
//! `--seed` reproduces identical configs and rankings). The kernel
//! (`kernels/walk_forward_backtest.cu`) is a 1:1 mirror of the Rust port
//! (`src/walk_forward_kernel.rs`), which is bit-parity-verified against the
//! production engine by `src/bin/kernel_parity_check.rs`.
//!
//! Build & run (requires CUDA toolkit + GPU on host):
//!
//! ```sh
//! cargo build --release --features gpu --bin gpu_param_search
//! ./target-local/release/gpu_param_search \
//!     --symbol ETHUSDT --quantity 0.05 \
//!     --trials 4096 --segments 6 \
//!     [--data-dir ./past_data] \
//!     [--out /tmp/gpu_search/ETHUSDT.csv] \
//!     [--top 50]
//! ```

#![cfg(feature = "gpu")]

use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use cust::memory::CopyDestination;
use cust::prelude::*;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rust_decimal::prelude::ToPrimitive;

use epochalquant::brokers::Kline;
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};
use epochalquant::walk_forward_kernel::{BacktestEnv, SampledConfig, SegmentResult, sample_config};

const PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/walk_forward_backtest.ptx"));
// SampledConfig + SegmentResult derive DeviceCopy in the lib (gated on the
// `gpu` feature). See src/walk_forward_kernel.rs.

#[derive(Clone, Debug)]
struct CliArgs {
    symbol: String,
    quantity: f64,
    trials: usize,
    segments: usize,
    holdout_segments: usize,
    timeframe: String,
    max_candles: usize,
    data_dir: Option<String>,
    out: Option<PathBuf>,
    top: usize,
    seed: u64,
    initial_balance: f64,
    broker_fee_bps: f64,
    slippage_bps: f64,
    max_lots_cap: u32,
    lock_holdout_frac: f64,
    bootstrap_resamples: usize,
    gate_confidence: f64,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            symbol: String::new(), quantity: 0.0,
            trials: 4096, segments: 6,
            holdout_segments: 0,
            timeframe: "1h".to_string(), max_candles: 17520,
            data_dir: None, out: None,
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
            "--data-dir"         => out.data_dir = args.next(),
            "--out"               => out.out = args.next().map(PathBuf::from),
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

fn make_segments_i32(n_bars: usize, n_segments: usize) -> (Vec<i32>, Vec<i32>) {
    let per = n_bars / n_segments;
    let mut starts = Vec::with_capacity(n_segments);
    let mut ends   = Vec::with_capacity(n_segments);
    for i in 0..n_segments {
        let s = i * per;
        let e = if i == n_segments - 1 { n_bars } else { s + per };
        starts.push(s as i32);
        ends.push(e as i32);
    }
    (starts, ends)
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

    // Locked holdout: carve a trailing fraction off BEFORE segmentation so the
    // search (and the GPU kernel) never see it; scored once on the top configs.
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
        println!("⚠️  NO LOCKED HOLDOUT (--lock-holdout-frac 0) — results are NOT deploy-grade.");
    }

    let (seg_starts, seg_ends) = make_segments_i32(search_n, args.segments);
    // Per-segment buy-and-hold return % (close-to-close), aligned with segments.
    // Used to report holdout alpha — the strategy's edge over simply holding.
    let seg_bh: Vec<f64> = seg_starts.iter().zip(seg_ends.iter()).map(|(&s, &e)| {
        let (s, e) = (s as usize, e as usize);
        if e > s + 1 && closes[s] > 0.0 { (closes[e - 1] / closes[s] - 1.0) * 100.0 } else { 0.0 }
    }).collect();
    if args.holdout_segments > 0 {
        let train = args.segments - args.holdout_segments;
        println!("Ranking on first {} segments; reserving last {} as untouched holdout",
                 train, args.holdout_segments);
    }
    let mut rng = StdRng::seed_from_u64(args.seed);
    let configs: Vec<SampledConfig> = (0..args.trials).map(|_| sample_config(&mut rng)).collect();
    println!("Sampled {} configs across {} walk-forward segments → {} GPU threads",
             configs.len(), args.segments, configs.len() * args.segments);

    let _ctx = cust::quick_init().context("cust::quick_init (no GPU?)")?;
    let module = Module::from_ptx(PTX, &[]).context("loading walk_forward_backtest.ptx")?;
    let func = module.get_function("walk_forward_backtest")
        .context("kernel symbol walk_forward_backtest not found in PTX")?;
    let stream = Stream::new(StreamFlags::NON_BLOCKING, None)?;

    let d_opens   = DeviceBuffer::from_slice(&opens)?;
    let d_highs   = DeviceBuffer::from_slice(&highs)?;
    let d_lows    = DeviceBuffer::from_slice(&lows)?;
    let d_closes  = DeviceBuffer::from_slice(&closes)?;
    let d_volumes = DeviceBuffer::from_slice(&volumes)?;
    let d_seg_starts = DeviceBuffer::from_slice(&seg_starts)?;
    let d_seg_ends   = DeviceBuffer::from_slice(&seg_ends)?;
    let d_configs    = DeviceBuffer::from_slice(&configs)?;
    let total_results = configs.len() * args.segments;
    let d_results: DeviceBuffer<SegmentResult> =
        unsafe { DeviceBuffer::uninitialized(total_results)? };

    let block_size = 256u32;
    let grid_size  = ((total_results as u32) + block_size - 1) / block_size;
    println!("Launching kernel: grid={} blocks × {} threads", grid_size, block_size);

    let n_bars = search_n as i32;
    let n_segments = args.segments as i32;
    let n_configs = configs.len() as u32;
    let initial_balance = args.initial_balance;
    let broker_fee_bps  = args.broker_fee_bps;
    let slippage_bps    = args.slippage_bps;
    let quantity        = args.quantity;
    let max_lots_cap    = args.max_lots_cap;

    let kernel_started = Instant::now();
    unsafe {
        launch!(
            func<<<grid_size, block_size, 0, stream>>>(
                d_opens.as_device_ptr(),
                d_highs.as_device_ptr(),
                d_lows.as_device_ptr(),
                d_closes.as_device_ptr(),
                d_volumes.as_device_ptr(),
                n_bars,
                d_seg_starts.as_device_ptr(),
                d_seg_ends.as_device_ptr(),
                n_segments,
                d_configs.as_device_ptr(),
                n_configs,
                initial_balance,
                broker_fee_bps,
                slippage_bps,
                quantity,
                max_lots_cap,
                d_results.as_device_ptr()
            )
        )?;
    }
    stream.synchronize()?;
    let kernel_ms = kernel_started.elapsed().as_millis();
    println!("Kernel finished in {} ms ({:.0} configs/sec)",
             kernel_ms,
             (configs.len() as f64) / (kernel_ms as f64 / 1000.0));

    let mut results = vec![SegmentResult::default(); total_results];
    d_results.copy_to(&mut results)?;

    let mut ranked: Vec<RankedConfig> = configs.iter().enumerate().map(|(i, cfg)| {
        let seg_slice = &results[i * args.segments .. (i + 1) * args.segments];
        rank_one(cfg, seg_slice, &seg_bh, args.holdout_segments)
    }).collect();
    ranked.sort_by(|a, b| b.ranking_score.partial_cmp(&a.ranking_score).unwrap_or(std::cmp::Ordering::Equal));

    // Honest-validation stats on the winners (shared with cpu_param_search).
    let all_train_sharpes: Vec<f64> = ranked.iter().map(|r| r.train_sharpe).collect();
    let n_trials = ranked.len();
    let mut top: Vec<RankedConfig> = ranked.iter().take(args.top).cloned().collect();
    let segments: Vec<(usize, usize)> = seg_starts.iter().zip(seg_ends.iter())
        .map(|(&s, &e)| (s as usize, e as usize)).collect();
    let env = BacktestEnv {
        initial_balance: args.initial_balance,
        broker_fee_bps: args.broker_fee_bps,
        slippage_bps: args.slippage_bps,
        quantity_per_lot: args.quantity,
        max_lots_cap: args.max_lots_cap,
        allow_short: false,
    };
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
        PathBuf::from(format!("/tmp/gpu_search/{}.csv", args.symbol))
    );
    write_csv(&out_path, &top)?;
    println!("\nWrote top {} configs to {}", top.len(), out_path.display());
    println!("Total elapsed: {} ms", started.elapsed().as_millis());
    Ok(())
}
