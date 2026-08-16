//! Standalone GPU Monte Carlo simulator (NOT wired into the production API).
//!
//! This binary exists as a research artifact: it ports the legacy
//! `research::run_monte_carlo` GBM model onto the GPU via the `cust` crate
//! and a CUDA kernel (kernels/monte_carlo.cu), so we can benchmark large
//! iteration counts (1e6+ paths) for tail-shape analysis without waiting on
//! the CPU loop. The server never imports from this file — both the binary
//! and its dependency on `cust` are gated behind the `gpu` feature.
//!
//! Build & run (requires the CUDA toolkit with nvcc on PATH):
//!
//! ```sh
//! cargo build --release --features gpu --bin gpu_monte_carlo
//! cargo run --release --features gpu --bin gpu_monte_carlo -- \
//!     --iterations 1000000 --steps 720 --initial 10000 \
//!     --mu-log 0.0001 --sigma-log 0.02 \
//!     --cost-rate 0.0008 --gas-cost 0.05 --trades-per-step 0.5 \
//!     --funding-bps-per-day 50 --days-per-step 0.04166667
//! ```
//!
//! Override the SM target with `CUDA_ARCH=sm_86 cargo build ...` (default
//! sm_70 covers Volta/Turing/Ampere/Ada; older cards need a lower value).

use cust::prelude::*;
use std::env;
use std::error::Error;
use std::time::Instant;

const PTX: &str = include_str!(concat!(env!("OUT_DIR"), "/monte_carlo.ptx"));

#[derive(Clone, Copy)]
struct Params {
    iterations: u32,
    steps: u32,
    initial_balance: f64,
    mu_log: f64,
    sigma_log: f64,
    cost_rate: f64,
    gas_cost_quote: f64,
    trades_per_step: f64,
    funding_bps_per_day: f64,
    days_per_step: f64,
    seed: u64,
}

impl Default for Params {
    fn default() -> Self {
        Self {
            iterations: 1_000_000,
            steps: 720,
            initial_balance: 10_000.0,
            mu_log: 0.0001,
            sigma_log: 0.02,
            cost_rate: 0.0,
            gas_cost_quote: 0.0,
            trades_per_step: 0.0,
            funding_bps_per_day: 0.0,
            days_per_step: 0.0,
            seed: 0xDEAD_BEEF,
        }
    }
}

fn parse_cli() -> Result<Params, String> {
    let mut p = Params::default();
    let args: Vec<String> = env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let key = &args[i];
        let val = args
            .get(i + 1)
            .ok_or_else(|| format!("missing value for {key}"))?;
        match key.as_str() {
            "--iterations" => p.iterations = val.parse().map_err(|e| format!("{e}"))?,
            "--steps" => p.steps = val.parse().map_err(|e| format!("{e}"))?,
            "--initial" => p.initial_balance = val.parse().map_err(|e| format!("{e}"))?,
            "--mu-log" => p.mu_log = val.parse().map_err(|e| format!("{e}"))?,
            "--sigma-log" => p.sigma_log = val.parse().map_err(|e| format!("{e}"))?,
            "--cost-rate" => p.cost_rate = val.parse().map_err(|e| format!("{e}"))?,
            "--gas-cost" => p.gas_cost_quote = val.parse().map_err(|e| format!("{e}"))?,
            "--trades-per-step" => p.trades_per_step = val.parse().map_err(|e| format!("{e}"))?,
            "--funding-bps-per-day" => {
                p.funding_bps_per_day = val.parse().map_err(|e| format!("{e}"))?;
            }
            "--days-per-step" => p.days_per_step = val.parse().map_err(|e| format!("{e}"))?,
            "--seed" => p.seed = val.parse().map_err(|e| format!("{e}"))?,
            other => return Err(format!("unknown arg: {other}")),
        }
        i += 2;
    }
    if p.iterations == 0 || p.steps < 2 || p.initial_balance <= 0.0 || p.sigma_log <= 0.0 {
        return Err("invalid params (iterations>0, steps>=2, initial>0, sigma_log>0)".into());
    }
    Ok(p)
}

// Mirrors research::funding_decay_per_step so the GPU output is comparable
// to the Rust reference under identical inputs.
fn funding_decay_per_step(funding_bps_per_day: f64, days_per_step: f64) -> f64 {
    if funding_bps_per_day <= 0.0 || days_per_step <= 0.0 {
        return 1.0;
    }
    let daily = (funding_bps_per_day / 10_000.0).clamp(0.0, 0.99);
    (1.0 - daily).powf(days_per_step)
}

fn main() -> Result<(), Box<dyn Error>> {
    let p = parse_cli().map_err(|e| -> Box<dyn Error> { e.into() })?;
    let funding_per_step = funding_decay_per_step(p.funding_bps_per_day, p.days_per_step);

    let _ctx = cust::quick_init()?;
    let module = Module::from_ptx(PTX, &[])?;
    let stream = Stream::new(StreamFlags::NON_BLOCKING, None)?;

    let n = p.iterations as usize;
    let mut finals_dev = unsafe { DeviceBuffer::<f64>::uninitialized(n)? };
    let mut drawdowns_dev = unsafe { DeviceBuffer::<f64>::uninitialized(n)? };

    const BLOCK: u32 = 256;
    let grid = p.iterations.div_ceil(BLOCK);

    let start = Instant::now();
    unsafe {
        launch!(
            module.monte_carlo_gbm<<<grid, BLOCK, 0, stream>>>(
                p.iterations,
                p.steps,
                p.initial_balance,
                p.mu_log,
                p.sigma_log,
                p.cost_rate,
                p.gas_cost_quote,
                p.trades_per_step,
                funding_per_step,
                finals_dev.as_device_ptr(),
                drawdowns_dev.as_device_ptr(),
                p.seed,
            )
        )?;
    }
    stream.synchronize()?;
    let kernel_elapsed = start.elapsed();

    let mut finals = vec![0.0_f64; n];
    let mut drawdowns = vec![0.0_f64; n];
    finals_dev.copy_to(&mut finals)?;
    drawdowns_dev.copy_to(&mut drawdowns)?;

    let nf = finals.len() as f64;
    let mean = finals.iter().sum::<f64>() / nf;
    let var = if finals.len() > 1 {
        finals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (nf - 1.0)
    } else {
        0.0
    };
    let std = var.sqrt();
    let win_rate = finals
        .iter()
        .filter(|v| **v > p.initial_balance)
        .count() as f64
        / nf;
    let max_dd = drawdowns.iter().copied().fold(0.0_f64, f64::max);

    let mut sorted = finals.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let pct = |q: f64| sorted[((sorted.len() - 1) as f64 * q).round() as usize];

    println!("GPU Monte Carlo (cust + CUDA, FP64)");
    println!("  iterations:     {}", p.iterations);
    println!("  steps:          {}", p.steps);
    println!("  kernel time:    {kernel_elapsed:.3?}");
    println!("  final_avg:      {mean:.6}");
    println!("  final_std:      {std:.6}");
    println!("  win_rate:       {win_rate:.6}");
    println!("  max_drawdown:   {max_dd:.6}");
    println!("  final_p05:      {:.6}", pct(0.05));
    println!("  final_p50:      {:.6}", pct(0.50));
    println!("  final_p95:      {:.6}", pct(0.95));

    Ok(())
}
