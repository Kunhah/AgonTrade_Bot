//! Kernel-vs-PRODUCTION parity harness.
//!
//! The CPU-vs-GPU parity script (scripts/check_gpu_cpu_parity.py) proves the
//! CUDA kernel matches the Rust reference port. THIS harness proves the Rust
//! reference port matches the actual PRODUCTION backtest engine
//! (research::run_strategy_backtest_on_klines) — the thing that the catalog,
//! the live bot, and validate_seeds.py all use.
//!
//! Both must hold for GPU sweep results to be trustworthy:
//!   production  ≟  Rust kernel  (this harness)
//!   Rust kernel ≟  CUDA kernel  (check_gpu_cpu_parity.py)
//!
//! It runs ONE config through both engines on the same kline slice and reports
//! final_balance + trade count + the gap. Drives the indicator-by-indicator
//! parity work: as the Rust port is rewritten to mirror production, the gap
//! here should shrink to ~0.
//!
//! Usage:
//!   cargo build --release --bin kernel_parity_check
//!   ./target-local/release/kernel_parity_check --symbol ETHUSDT --quantity 0.05 \
//!       --data-dir ./past_data [--bars 6000]

use std::env;

use anyhow::{Context, Result, anyhow};

use epochalquant::brokers::Kline;
use epochalquant::regime::run_regime_filtered_backtest_from_config;
use epochalquant::research::{
    HistoricalBotConfig, HistoricalIndicatorConfig, HistoricalRunnerConfig,
    load_klines_from_runner_config,
};
use epochalquant::walk_forward_kernel::{BacktestEnv, SampledConfig, run_segment};
use rust_decimal::prelude::ToPrimitive;

fn main() -> Result<()> {
    let mut symbol = "ETHUSDT".to_string();
    let mut quantity = 0.05_f64;
    let mut data_dir = format!("{}/past_data", env::var("CARGO_MANIFEST_DIR").unwrap_or_default());
    let mut bars = 6000usize;
    let mut args = env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--symbol"   => symbol = args.next().unwrap_or(symbol),
            "--quantity" => quantity = args.next().and_then(|s| s.parse().ok()).unwrap_or(quantity),
            "--data-dir" => data_dir = args.next().unwrap_or(data_dir),
            "--bars"     => bars = args.next().and_then(|s| s.parse().ok()).unwrap_or(bars),
            other => return Err(anyhow!("unknown arg {other}")),
        }
    }

    // A representative config to test parity on. Uses production-style
    // per-indicator exponents (the bot defaults) and 1h-scale periods.
    // strategy_mode = adaptive exercises the most code paths (sigmoid blend +
    // ADX + Donchian boost).
    let cfg = SampledConfig {
        strategy_mode: 2, // adaptive
        threshold: 0.50,
        sensitivity_buy: 1.20,
        sensitivity_sell: 0.40,
        ema_exponent: 1.5,
        bollinger_exponent: 1.15,
        macd_exponent: 1.25,
        rsi_exponent: 1.15,
        vwap_exponent: 1.2,
        ichimoku_exponent: 1.2,
        buying_exponent: 0.88,
        selling_exponent: 1.96,
        adx_filter_min: 10.0,
        adx_filter_max: 30.0,
        regime_adx_threshold: 23.0,
        ema_short_period: 24,
        ema_long_period: 168,
        bollinger_period: 48,
        signal_period: 30,
        tenkan_period: 24,
        kijun_period: 60,
        senkou_span_b_period: 120,
        donchian_period: 20,
        adx_period: 14,
        // Non-default multiplier so this parity run exercises the now-live
        // bollinger_stddev knob (proves production == kernel with stddev != 2.0).
        bollinger_stddev: 2.5,
        // Exercise the opt-in Wilder RSI path (rsi_mode=1) so parity covers it.
        rsi_period: 14,
        rsi_mode: 1,
    };

    // ── Load klines, take the last `bars` ─────────────────────────────────
    let mut runner = HistoricalRunnerConfig::default();
    runner.data_dir = data_dir.clone();
    runner.symbol = symbol.clone();
    runner.timeframe = "1h".to_string();
    runner.data_timeframe = Some("5m".to_string());
    runner.max_candles = None;
    let all = load_klines_from_runner_config(&runner)
        .with_context(|| format!("loading klines for {symbol}"))?;
    let start = all.len().saturating_sub(bars);
    let klines: Vec<Kline> = all[start..].to_vec();
    println!("Loaded {} klines, testing parity on last {}.", all.len(), klines.len());

    // ── Production engine ─────────────────────────────────────────────────
    let prod_runner = build_production_runner(&cfg, &symbol, &data_dir, quantity);
    let prod = run_regime_filtered_backtest_from_config(&prod_runner, &klines)
        .context("production backtest")?;

    // ── Rust kernel port ──────────────────────────────────────────────────
    let (opens, highs, lows, closes, volumes) = to_arrays(&klines);
    let env = BacktestEnv {
        initial_balance: 10_000.0,
        broker_fee_bps: 6.0,
        slippage_bps: 10.0,
        quantity_per_lot: quantity,
        max_lots_cap: 100_000, // effectively uncapped; production has no lot cap
        allow_short: false,
    };
    let kern = run_segment(&opens, &highs, &lows, &closes, &volumes, 0, klines.len(), &cfg, &env);

    // ── Report ────────────────────────────────────────────────────────────
    println!("\n{:<22} {:>16} {:>16}", "metric", "production", "rust_kernel");
    println!("{:<22} {:>16.2} {:>16.2}", "final_balance", prod.final_balance, kern.final_balance);
    println!("{:<22} {:>16.2} {:>16.2}", "return_pct", prod.return_pct, kern.return_pct);
    println!("{:<22} {:>16} {:>16}", "total_trades", prod.total_trades, kern.total_trades);
    println!("{:<22} {:>16.2} {:>16.2}", "max_drawdown", prod.max_drawdown, kern.max_drawdown_pct);

    let bal_gap = (prod.final_balance - kern.final_balance).abs();
    let bal_rel = bal_gap / prod.final_balance.abs().max(1.0) * 100.0;
    println!("\nfinal_balance gap: ${:.2} ({:.2}% relative)", bal_gap, bal_rel);
    if bal_rel < 0.5 {
        println!("PARITY OK — within 0.5% (residual = f64 vs Decimal + minor model differences).");
    } else {
        println!("PARITY GAP — kernel does not yet mirror production. Keep closing indicator/position divergences.");
    }

    // ── Indicator diff: feed the REAL production calculator bar-by-bar and
    //    compare its values to the kernel's snapshot_at the same bars. The
    //    first row that disagrees pinpoints the divergent indicator. ──────
    println!("\n=== Indicator diff (production calculator vs kernel) ===");
    diff_indicators(&cfg, &closes, &opens, &highs, &lows, &volumes);
    Ok(())
}

/// Feed a fresh production TechnicalIndicatorCalculator exactly as the backtest
/// does (max_history = ema_long.max(50), add_price_data each bar) and at
/// checkpoint bars print production's indicator values next to the kernel's.
fn diff_indicators(
    cfg: &SampledConfig,
    closes: &[f64], opens: &[f64], highs: &[f64], lows: &[f64], vols: &[f64],
) {
    use epochalquant::trading::indicators::TechnicalIndicatorCalculator;
    use rust_decimal::Decimal;
    use rust_decimal::prelude::FromPrimitive;

    let n = closes.len();
    let checkpoints: Vec<usize> = [0usize, 1, 2, 3, 5, 10, 30, 60, 100]
        .into_iter().filter(|&b| b < n).collect();

    let mut calc = TechnicalIndicatorCalculator::default();
    calc.max_history = (cfg.ema_long_period as usize).max(50);
    let d = |x: f64| Decimal::from_f64(x).unwrap_or(Decimal::ZERO);

    let mut cp_iter = checkpoints.iter().peekable();
    for bar in 0..n {
        calc.add_price_data(d(opens[bar]), d(closes[bar]), d(vols[bar]), d(highs[bar]), d(lows[bar]));
        // CRITICAL: the stateful indicators (EMA caches, MACD signal line) must
        // be advanced EVERY bar exactly as analyze() does — calculate_macd's
        // signal line steps only ONCE per call and is NOT catch-up-safe, so
        // calling it only at checkpoints would under-step it. Mirror analyze's
        // per-bar calls here.
        let p_ema_s = calc.calculate_ema_with_period(cfg.ema_short_period as usize).and_then(|d| d.to_f64()).unwrap_or(f64::NAN);
        let p_ema_l = calc.calculate_ema_with_period(cfg.ema_long_period as usize).and_then(|d| d.to_f64()).unwrap_or(f64::NAN);
        let (p_macd, p_sig) = calc.calculate_macd(cfg.ema_short_period as usize, cfg.ema_long_period as usize, cfg.signal_period as usize)
            .map(|(m, s, _)| (m.to_f64().unwrap_or(f64::NAN), s.to_f64().unwrap_or(f64::NAN))).unwrap_or((f64::NAN, f64::NAN));
        let _ = calc.calculate_rsi(cfg.ema_long_period as usize); // step RSI state too
        if cp_iter.peek().map_or(false, |&&cb| cb == bar) {
            cp_iter.next();
            // Stateless indicators (recompute from buffer) — safe at checkpoints.
            let (p_bbu, p_bbl) = calc.calculate_bollinger_bands(cfg.bollinger_period as usize, cfg.bollinger_stddev)
                .map(|(u, l, _)| (u.to_f64().unwrap_or(f64::NAN), l.to_f64().unwrap_or(f64::NAN))).unwrap_or((f64::NAN, f64::NAN));
            let p_vwap = calc.calculate_vwap().and_then(|d| d.to_f64()).unwrap_or(f64::NAN);
            let p_adx = calc.calculate_adx(cfg.adx_period as usize).and_then(|d| d.to_f64()).unwrap_or(f64::NAN);
            let (p_ct, p_cb) = calc.calculate_ichimoku_cloud(cfg.tenkan_period as usize, cfg.kijun_period as usize, cfg.senkou_span_b_period as usize)
                .map(|c| (c.cloud_top().to_f64().unwrap_or(f64::NAN), c.cloud_bottom().to_f64().unwrap_or(f64::NAN))).unwrap_or((f64::NAN, f64::NAN));

            // Kernel values.
            let k = epochalquant::walk_forward_kernel::snapshot_at(highs, lows, closes, vols, 0, bar, cfg);

            let flag = |a: f64, b: f64| -> &'static str {
                if a.is_nan() && b.is_nan() { "both NaN" }
                else if a.is_nan() != b.is_nan() { "  <<< NaN MISMATCH" }
                else if (a - b).abs() / a.abs().max(1e-9) > 1e-4 { "  <<< DIFF" }
                else { "ok" }
            };
            println!("\n-- bar {bar} --");
            println!("  ema_short  prod={:>12.5} kern={:>12.5} {}", p_ema_s, k.ema_short, flag(p_ema_s, k.ema_short));
            println!("  ema_long   prod={:>12.5} kern={:>12.5} {}", p_ema_l, k.ema_long, flag(p_ema_l, k.ema_long));
            println!("  macd_line  prod={:>12.5} kern={:>12.5} {}", p_macd, k.macd_line, flag(p_macd, k.macd_line));
            println!("  macd_sig   prod={:>12.5} kern={:>12.5} {}", p_sig, k.macd_signal, flag(p_sig, k.macd_signal));
            println!("  bb_upper   prod={:>12.5} kern={:>12.5} {}", p_bbu, k.bb_upper, flag(p_bbu, k.bb_upper));
            println!("  bb_lower   prod={:>12.5} kern={:>12.5} {}", p_bbl, k.bb_lower, flag(p_bbl, k.bb_lower));
            println!("  vwap       prod={:>12.5} kern={:>12.5} {}", p_vwap, k.vwap, flag(p_vwap, k.vwap));
            println!("  adx        prod={:>12.5} kern={:>12.5} {}", p_adx, k.adx, flag(p_adx, k.adx));
            println!("  cloud_top  prod={:>12.5} kern={:>12.5} {}", p_ct, k.cloud_top, flag(p_ct, k.cloud_top));
            println!("  cloud_bot  prod={:>12.5} kern={:>12.5} {}", p_cb, k.cloud_bottom, flag(p_cb, k.cloud_bottom));
        }
    }
}

/// Build a production HistoricalRunnerConfig that matches the kernel config:
/// per-indicator exponents set, ALL secondary-strategy weights zeroed (so only
/// the core 6 + Donchian-boost + soft-ADX fire — exactly what the kernel
/// models), regime_filter disabled.
fn build_production_runner(
    cfg: &SampledConfig,
    symbol: &str,
    data_dir: &str,
    quantity: f64,
) -> HistoricalRunnerConfig {
    let mode = match cfg.strategy_mode {
        1 => "trend_follow",
        2 => "adaptive",
        _ => "mean_reversion",
    };
    // Indicator config: zero every weight (secondary strategies off), set
    // strategy_mode + ADX fields. buying_exponent is unused by the signal
    // path but keep it at 1.0.
    let mut ic = HistoricalIndicatorConfig::default();
    // Zero ALL weights so only the always-on core indicators + Donchian boost fire.
    ic.sma_weight = 0.0; ic.ema_weight = 0.0; ic.wma_weight = 0.0; ic.hma_weight = 0.0;
    ic.vwma_weight = 0.0; ic.macd_weight = 0.0; ic.adx_weight = 0.0; ic.parabolic_sar_weight = 0.0;
    ic.ichimoku_weight = 0.0; ic.supertrend_weight = 0.0; ic.rsi_weight = 0.0; ic.stoch_rsi_weight = 0.0;
    ic.mfi_weight = 0.0; ic.cci_weight = 0.0; ic.momentum_weight = 0.0; ic.roc_weight = 0.0;
    ic.bollinger_weight = 0.0; ic.atr_weight = 0.0; ic.keltner_weight = 0.0; ic.donchian_weight = 0.0;
    ic.obv_weight = 0.0; ic.vwap_weight = 0.0; ic.volume_osc_weight = 0.0; ic.cmf_weight = 0.0;
    ic.support_resistance_weight = 0.0; ic.pivot_points_weight = 0.0; ic.fibonacci_weight = 0.0;
    ic.candles_weight = 0.0; ic.ml_weight = 0.0; ic.mean_reversion_weight = 0.0;
    ic.strategy_mode = Some(mode.to_string());
    ic.buying_exponent = cfg.buying_exponent; // position-aware buy-pressure exponent
    ic.bollinger_stddev = Some(cfg.bollinger_stddev);
    ic.rsi_period = Some(cfg.rsi_period as usize);
    ic.rsi_mode = if cfg.rsi_mode == 1 { Some("wilder".to_string()) } else { None };
    ic.regime_adx_threshold = Some(cfg.regime_adx_threshold);
    ic.adx_filter_min = if cfg.adx_filter_min > 0.0 { Some(cfg.adx_filter_min) } else { None };
    ic.adx_filter_max = if cfg.adx_filter_max > 0.0 { Some(cfg.adx_filter_max) } else { None };

    let bot = HistoricalBotConfig {
        name: "parity".to_string(),
        broker: "binance_spot".to_string(),
        watchlist: vec![symbol.to_string()],
        sensitivity_buy: cfg.sensitivity_buy,
        sensitivity_sell: cfg.sensitivity_sell,
        threshold: cfg.threshold,
        quantity,
        ema_short_period: cfg.ema_short_period as i32,
        ema_long_period: cfg.ema_long_period as i32,
        bollinger_period: cfg.bollinger_period as i32,
        signal_period: cfg.signal_period as i32,
        tenkan_period: cfg.tenkan_period as i32,
        kijun_period: cfg.kijun_period as i32,
        senkou_span_b_period: cfg.senkou_span_b_period as i32,
        chikou_span_period: cfg.kijun_period as i32,
        ema_exponent: cfg.ema_exponent,
        bollinger_exponent: cfg.bollinger_exponent,
        macd_exponent: cfg.macd_exponent,
        rsi_exponent: cfg.rsi_exponent,
        vwap_exponent: cfg.vwap_exponent,
        ichimoku_exponent: cfg.ichimoku_exponent,
        selling_exponent: cfg.selling_exponent,
        // SL/TP off.
        stop_loss_partial: 0.0, stop_loss_lower_half_average: 0.0, stop_loss_last: 0.0,
        stop_loss_trailing_start: 0.0, stop_loss_trailing_end: 0.0,
        take_profit_partial: 0.0, take_profit_lower_half_average: 0.0, take_profit_last: 0.0,
        take_profit_trailing_start: 0.0, take_profit_trailing_end: 0.0,
        indicator_config: ic,
        ..HistoricalBotConfig::default()
    };
    let mut r = HistoricalRunnerConfig::default();
    r.data_dir = data_dir.to_string();
    r.symbol = symbol.to_string();
    r.timeframe = "1h".to_string();
    r.data_timeframe = Some("5m".to_string());
    r.bot = bot;
    r.backtest.initial_balance = 10_000.0;
    r.backtest.broker_fee_bps = Some(6.0);
    r.backtest.slippage_bps = Some(10.0);
    r
}

fn to_arrays(klines: &[Kline]) -> (Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>) {
    let n = klines.len();
    let (mut o, mut h, mut l, mut c, mut v) = (
        Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n),
        Vec::with_capacity(n), Vec::with_capacity(n));
    for k in klines {
        o.push(k.open.to_f64().unwrap_or(0.0));
        h.push(k.high.to_f64().unwrap_or(0.0));
        l.push(k.low.to_f64().unwrap_or(0.0));
        c.push(k.close.to_f64().unwrap_or(0.0));
        v.push(k.volume.to_f64().unwrap_or(0.0));
    }
    (o, h, l, c, v)
}
