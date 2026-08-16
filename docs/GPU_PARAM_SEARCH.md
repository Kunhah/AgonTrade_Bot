# GPU-Accelerated Parameter Search

Automated discovery of profitable bot configurations on a **single (symbol, market)** pair, scored by walk-forward IS/OOS robustness — the realism metric from the catalog-stats investigation.

## What this is

Three things, all sharing one algorithm:

1. **[kernels/walk_forward_backtest.cu](../kernels/walk_forward_backtest.cu)** — CUDA kernel. One thread per (config, segment) pair.
2. **[src/walk_forward_kernel.rs](../src/walk_forward_kernel.rs)** — Pure-Rust reference port of the same algorithm. Used by:
   - `cpu_param_search` (the CPU fallback binary).
   - Unit tests in the module.
   - Parity verification of GPU output.
3. **Two binaries** doing the same sweep:
   - **[src/bin/cpu_param_search.rs](../src/bin/cpu_param_search.rs)** — uses `rayon` parallelism, no GPU required.
   - **[src/bin/gpu_param_search.rs](../src/bin/gpu_param_search.rs)** — uses the CUDA kernel for ~50× throughput on GPU hardware.

Both binaries take the same flags, sample configurations the same way (same `--seed` produces the same configs), produce the same CSV format. A user without CUDA can use the CPU binary; a user with CUDA gets the speedup but must trust the GPU output — that's what `scripts/check_gpu_cpu_parity.py` is for.

## Why "realistic"

The metric is **`min(IS_robustness, OOS_robustness)`** — the same one [src/bin/param_search.rs](../src/bin/param_search.rs) uses, per the policy in [saved_results/README.md](../saved_results/README.md):

- Walk-forward splits the kline history into 6 equal segments.
- Each candidate config is backtested independently on each segment (fresh $10k each time).
- IS robustness: score over segments 1-3 (the in-sample half).
- OOS robustness: score over segments 4-6 (the out-of-sample half).
- A config is ranked by the **minimum of the two**, so high IS + low OOS gets penalized.

The robustness score itself is a composite: `positive_pct × 60 + clamp(mean_return / 25, 0, 1) × 40`. Pure-positive configs get 60, and the rest of the 100 is earned by mean return. A config that's profitable in 4 of 6 segments with +10% mean return scores 67/100.

This metric directly answers "if a real user deploys this config at any of 6 different starting points in the recent past, how does it do?" — see [docs/CATALOG_STATS_INVESTIGATION.md](CATALOG_STATS_INVESTIGATION.md) for the rationale.

## What's in the kernel (v1)

- **Indicators**: EMA short/long, MACD (fast/slow/signal), RSI, Bollinger bands, ADX (Wilder's). Same math as the production CPU engine — converted from Decimal to f64.
- **Strategy modes**: `mean_reversion` (0), `trend_follow` (1), `adaptive` (2 — sigmoid blend on ADX).
- **Soft ADX gate**: continuous multiplier ∈ [0.25, 1.5] derived from how close ADX is to `adx_filter_min` / `adx_filter_max`. Replaces the old hard ADX cutoff.
- **Threshold gate**: normalised buy-vs-sell diff must exceed `threshold` (config field) before a trade fires.
- **Position management**: long-only, fixed-quantity pyramiding with `max_lots_cap`. Signal-driven exits: opposite signal flushes the entire pyramid.
- **Costs**: bps fees + bps slippage on entry and exit.

## What's NOT in v1 (deferred)

The production CPU engine has more — these aren't in the kernel yet:

- **Indicators**: VWAP, Ichimoku cloud, Donchian channels, and 10+ minor weights.
- **Risk management**: stop_loss_* / take_profit_* triggers. (Catalog presets all use 0 for these, so omission is safe for the current preset family — but you can't tune SL/TP with this tool yet.)
- **Perp economics**: funding rates, liquidation logic.
- **Sharpe ratio**: requires the per-bar equity curve, which we don't ship out of the kernel. Add later by exporting the equity series and computing on host.
- **Decimal precision**: kernel uses f64. Per-op error is ~1 ULP; accumulated over 2 years it's worth a few cents on a $10k baseline — fine for ranking, not for live execution.

Adding these is incremental: extend `SampledConfig`, extend the kernel's per-bar loop, and extend `walk_forward_kernel.rs` in lockstep. The Rust port is the easier place to prototype each addition; the CUDA port follows once the Rust math is correct.

## Build & run

### Building the CPU binary (no extra dependencies)

```sh
cargo build --release --bin cpu_param_search --target-dir target-local
```

### Running a sweep

```sh
./target-local/release/cpu_param_search \
    --symbol ETHUSDT --quantity 0.05 \
    --data-dir ./past_data \
    --trials 8192 --segments 6 --workers 16 \
    --top 20 --out /tmp/cpu_search/ETHUSDT.csv
```

Output (real run, ETHUSDT, 8192 trials, 16 CPU workers):
```
Loaded 37222 klines for ETHUSDT (0s)
Sampled 8192 configs × 6 segments = 49152 backtests (CPU rayon)
CPU sweep finished in 23279 ms (352 configs/sec)
```

That's ~2,100 backtests/second on a 16-core CPU. For larger sweeps (100k+ trials), use the GPU binary.

### Building the GPU binary

Requires the **CUDA toolkit** (not just the driver):

- **Arch Linux**: `sudo pacman -S cuda`. After install, `nvcc --version` must work.
- **Ubuntu/Debian**: `sudo apt install nvidia-cuda-toolkit`.
- Check: `which nvcc && nvcc --version` should both succeed.

Build:
```sh
cargo build --release --features gpu --bin gpu_param_search --target-dir target-local
```

The `gpu` feature gates:
- The `cust` (CUDA Rust bindings) dependency.
- The `nvcc` kernel compilation in `build.rs`.

Without the toolkit, `cargo build --features gpu` will fail with "Could not find a cuda installation" from `find_cuda_helper`. The CPU binary builds normally regardless.

### Running the GPU sweep

Same flags as CPU:
```sh
./target-local/release/gpu_param_search \
    --symbol ETHUSDT --quantity 0.05 \
    --trials 65536 --segments 6 \
    --top 20 --out /tmp/gpu_search/ETHUSDT.csv
```

Expect ~50–100× faster than the CPU binary on equivalent hardware (e.g., 1M trials in minutes vs. hours).

### CSV output format

Identical for CPU and GPU. Columns:

```
rank, ranking_score, is_robustness, oos_robustness,
is_mean_return_pct, oos_mean_return_pct, is_worst_return_pct, oos_worst_return_pct,
is_positive, is_total, oos_positive, oos_total,
mean_dd_pct, worst_dd_pct,
strategy_mode, threshold, buying_exponent, selling_exponent,
sensitivity_buy, sensitivity_sell,
adx_filter_min, adx_filter_max, regime_adx_threshold,
ema_short_period, ema_long_period, bollinger_period,
macd_fast, macd_slow, macd_signal,
rsi_period, adx_period, bollinger_stddev
```

The top N rows (configurable via `--top`) are written, sorted by `ranking_score` descending.

## Verifying GPU output (parity check)

Once you build the GPU binary, run:

```sh
python3 scripts/check_gpu_cpu_parity.py --symbol ETHUSDT --trials 256
```

The script:
1. Runs the CPU search with `--seed 0xC0FFEE --trials 256` and saves its CSV.
2. Runs the GPU search with the same flags and saves its CSV.
3. Diffs row-by-row, allowing `abs_tol=1e-6` / `rel_tol=1e-6` float drift on numeric columns.

If parity fails, the script lists the first 30 disagreeing cells. The CPU implementation is the authoritative reference (it's exercised by unit tests too).

## Catalog workflow

After running a search and finding a promising config:

1. Find the top-ranked row's parameters in the CSV.
2. Translate them into a `SeedRecipe` in [src/api/copy_trading.rs](../src/api/copy_trading.rs) (the const struct format).
3. Run [scripts/validate_seeds.py](../scripts/validate_seeds.py) to confirm the end-to-end backtest reproduces the kernel's numbers.
4. If yes → seed becomes a catalog candidate. If no → the kernel and the production engine disagree on this config; investigate the diff. (Most common cause in v1: catalog config relies on indicators not in the kernel yet, like VWAP or Ichimoku.)

## Tests

```sh
cargo test --lib walk_forward_kernel::
```

Three tests, all passing:
- `empty_config_no_trades` — impossibly-high threshold produces zero trades.
- `trend_follow_on_uptrend_trades_and_moves_balance` — sanity check that the algorithm actually fires on a known-uptrend.
- `make_segments_partitions_correctly` — segment boundaries form a non-overlapping partition.

## Extending the kernel

To add a new indicator (e.g., VWAP):

1. Add the field(s) to `SampledConfig` in [walk_forward_kernel.rs](../src/walk_forward_kernel.rs) AND `kernels/walk_forward_backtest.cu`. Field order MUST match (`#[repr(C)]` is exact).
2. Implement the indicator function in both files. The Rust version is the reference; the CUDA version must produce equivalent values within f64 tolerance.
3. Hook it into the buy_pts / sell_pts scoring loop in both files.
4. Add a unit test for the indicator math in `walk_forward_kernel::tests`.
5. Rebuild both binaries.
6. Run `scripts/check_gpu_cpu_parity.py` to confirm CPU and GPU still agree on a fresh sweep.

The same pattern applies for new strategy modes, position-management features, or cost-model refinements.

## Performance notes

- The kernel is memory-bound on the kline reads (Bollinger / RSI / ADX all scan windows of the global price array). Coalescing is good because threads within a warp tend to process the same bars.
- f64 throughput on consumer GPUs is much lower than f32. If you need ~5× more speed and can accept ~1e-7 precision loss per op, convert the kernel to f32 (one mechanical pass: `double` → `float`, `fmax` → `fmaxf`, etc.).
- For very large sweeps (>10⁶ configs), batch the launches so GPU memory doesn't overflow. Currently `gpu_param_search` allocates `n_configs × n_segments × sizeof(SegmentResult)` upfront.
