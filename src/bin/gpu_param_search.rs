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
use epochalquant::walk_forward_kernel::{SampledConfig, SegmentResult, sample_config};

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

#[derive(Debug, Clone)]
struct RankedConfig {
    config: SampledConfig,
    is_robustness:  f64,
    oos_robustness: f64,
    ranking_score:  f64,
    is_mean_return:  f64,
    oos_mean_return: f64,
    is_worst_return:  f64,
    oos_worst_return: f64,
    is_positive: u32,
    oos_positive: u32,
    is_total: u32,
    oos_total: u32,
    mean_dd:  f64,
    worst_dd: f64,
    // Holdout window (most-recent K segments) — NEVER used in ranking_score.
    // These are the honest out-of-sample numbers the optimizer never saw.
    holdout_robustness: f64,
    holdout_mean_return: f64,
    holdout_worst_return: f64,
    holdout_positive: u32,
    holdout_total: u32,
    holdout_bh_mean_return: f64,
    holdout_alpha: f64,
    holdout_worst_dd: f64,
    train_worst_dd: f64,
}

fn subset_robustness(returns: &[f64]) -> (f64, f64, f64, u32) {
    if returns.is_empty() { return (0.0, 0.0, 0.0, 0); }
    let positive_pct = returns.iter().filter(|r| **r > 0.0).count() as f64 / returns.len() as f64;
    let mean   = returns.iter().sum::<f64>() / returns.len() as f64;
    let worst  = returns.iter().cloned().fold(f64::INFINITY, f64::min);
    let mean_term = (mean / 25.0).clamp(0.0, 1.0) * 40.0;
    (positive_pct * 60.0 + mean_term, mean, worst, returns.iter().filter(|r| **r > 0.0).count() as u32)
}

fn worst_dd_over(seg: &[SegmentResult]) -> f64 {
    seg.iter().map(|s| s.max_drawdown_pct).fold(0.0_f64, f64::max)
}

/// Rank a config using ONLY the training segments (the first
/// `n - holdout_k`). The most-recent `holdout_k` segments are reserved as a
/// true out-of-sample window: they never influence `ranking_score`, only the
/// reported `holdout_*` metrics. `seg_bh` is the per-segment buy-and-hold
/// return %, aligned 1:1 with `seg_results`, so we can report alpha vs simply
/// holding the asset over the same untouched window.
fn rank_one(
    cfg: &SampledConfig,
    seg_results: &[SegmentResult],
    seg_bh: &[f64],
    holdout_k: usize,
) -> RankedConfig {
    let n = seg_results.len();
    let train_n = n.saturating_sub(holdout_k).max(1);
    let train = &seg_results[..train_n];
    let holdout = &seg_results[train_n..];

    let split_at = (train.len() + 1) / 2;
    let is_returns: Vec<f64>  = train[..split_at].iter().map(|s| s.return_pct).collect();
    let oos_returns: Vec<f64> = train[split_at..].iter().map(|s| s.return_pct).collect();
    let (is_rob,  is_mean,  is_worst,  is_pos)  = subset_robustness(&is_returns);
    let (oos_rob, oos_mean, oos_worst, oos_pos) = subset_robustness(&oos_returns);
    let ranking_score = is_rob.min(oos_rob);
    let mean_dd  = train.iter().map(|s| s.max_drawdown_pct).sum::<f64>() / train.len() as f64;
    let worst_dd = worst_dd_over(seg_results);

    let holdout_returns: Vec<f64> = holdout.iter().map(|s| s.return_pct).collect();
    let (h_rob, h_mean, h_worst, h_pos) = subset_robustness(&holdout_returns);
    let h_bh_mean = if holdout.is_empty() {
        0.0
    } else {
        seg_bh[train_n..].iter().sum::<f64>() / holdout.len() as f64
    };

    RankedConfig {
        config: *cfg,
        is_robustness: is_rob, oos_robustness: oos_rob,
        ranking_score,
        is_mean_return: is_mean, oos_mean_return: oos_mean,
        is_worst_return: is_worst, oos_worst_return: oos_worst,
        is_positive: is_pos, oos_positive: oos_pos,
        is_total: split_at as u32, oos_total: (train.len() - split_at) as u32,
        mean_dd, worst_dd,
        holdout_robustness: h_rob,
        holdout_mean_return: h_mean,
        holdout_worst_return: h_worst,
        holdout_positive: h_pos,
        holdout_total: holdout.len() as u32,
        holdout_bh_mean_return: h_bh_mean,
        holdout_alpha: h_mean - h_bh_mean,
        holdout_worst_dd: worst_dd_over(holdout),
        train_worst_dd: worst_dd_over(train),
    }
}

fn write_csv(path: &PathBuf, ranked: &[RankedConfig]) -> Result<()> {
    if let Some(parent) = path.parent() { std::fs::create_dir_all(parent)?; }
    let mut f = OpenOptions::new().create(true).write(true).truncate(true).open(path)?;
    writeln!(f,
        "rank,ranking_score,is_robustness,oos_robustness,is_mean_return_pct,oos_mean_return_pct,\
         is_worst_return_pct,oos_worst_return_pct,is_positive,is_total,oos_positive,oos_total,\
         mean_dd_pct,worst_dd_pct,strategy_mode,threshold,sensitivity_buy,sensitivity_sell,\
         ema_exponent,bollinger_exponent,macd_exponent,rsi_exponent,vwap_exponent,ichimoku_exponent,\
         buying_exponent,selling_exponent,adx_filter_min,adx_filter_max,regime_adx_threshold,\
         ema_short_period,ema_long_period,signal_period,bollinger_period,\
         tenkan_period,kijun_period,senkou_span_b_period,donchian_period,adx_period,\
         holdout_robustness,holdout_mean_return_pct,holdout_worst_return_pct,holdout_positive,\
         holdout_total,holdout_bh_mean_return_pct,holdout_alpha_pct,holdout_worst_dd_pct,train_worst_dd_pct"
    )?;
    let mode_name = |m: u32| -> &'static str {
        match m { 0 => "mean_reversion", 1 => "trend_follow", 2 => "adaptive", _ => "unknown" }
    };
    for (i, r) in ranked.iter().enumerate() {
        let c = &r.config;
        writeln!(f,
            "{},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{},{},{},{},{:.4},{:.4},{},\
             {:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},\
             {},{},{},{},{},{},{},{},{},\
             {:.4},{:.4},{:.4},{},{},{:.4},{:.4},{:.4},{:.4}",
            i + 1, r.ranking_score, r.is_robustness, r.oos_robustness,
            r.is_mean_return, r.oos_mean_return, r.is_worst_return, r.oos_worst_return,
            r.is_positive, r.is_total, r.oos_positive, r.oos_total,
            r.mean_dd, r.worst_dd, mode_name(c.strategy_mode),
            c.threshold, c.sensitivity_buy, c.sensitivity_sell,
            c.ema_exponent, c.bollinger_exponent, c.macd_exponent, c.rsi_exponent,
            c.vwap_exponent, c.ichimoku_exponent,
            c.buying_exponent, c.selling_exponent,
            c.adx_filter_min, c.adx_filter_max, c.regime_adx_threshold,
            c.ema_short_period, c.ema_long_period, c.signal_period, c.bollinger_period,
            c.tenkan_period, c.kijun_period, c.senkou_span_b_period, c.donchian_period, c.adx_period,
            r.holdout_robustness, r.holdout_mean_return, r.holdout_worst_return, r.holdout_positive,
            r.holdout_total, r.holdout_bh_mean_return, r.holdout_alpha, r.holdout_worst_dd, r.train_worst_dd,
        )?;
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
    let (seg_starts, seg_ends) = make_segments_i32(klines.len(), args.segments);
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

    let n_bars = klines.len() as i32;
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
    let top: Vec<RankedConfig> = ranked.iter().take(args.top).cloned().collect();

    println!("\nTop {} configs (ranked on train segments only; holdout = honest OOS):", top.len().min(10));
    println!(
        "{:>4} {:>9} {:>9} {:>10} {:>10} {:>12} {:>9} {:>10} {:>14}",
        "#", "score", "OOS_rob", "OOS_mean%", "hold_mean%", "hold_alpha%", "hold_dd%", "trainDD%", "mode"
    );
    let mode_name = |m: u32| match m { 0 => "mean_reversion", 1 => "trend_follow", 2 => "adaptive", _ => "?" };
    for (i, r) in top.iter().take(10).enumerate() {
        println!(
            "{:>4} {:>9.2} {:>9.2} {:>10.2} {:>10.2} {:>12.2} {:>9.2} {:>10.2} {:>14}",
            i + 1, r.ranking_score, r.oos_robustness, r.oos_mean_return,
            r.holdout_mean_return, r.holdout_alpha, r.holdout_worst_dd, r.train_worst_dd,
            mode_name(r.config.strategy_mode)
        );
    }

    let out_path = args.out.clone().unwrap_or_else(||
        PathBuf::from(format!("/tmp/gpu_search/{}.csv", args.symbol))
    );
    write_csv(&out_path, &top)?;
    println!("\nWrote top {} configs to {}", top.len(), out_path.display());
    println!("Total elapsed: {} ms", started.elapsed().as_millis());
    Ok(())
}
