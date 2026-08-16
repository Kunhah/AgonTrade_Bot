//! Run the regime-switching meta-bot on each catalog symbol and compare
//! against a single-config baseline.
//!
//! Pipeline per symbol:
//!   1. Load 4+ years of klines
//!   2. Classify regime daily (Phase 1's classify_history)
//!   3. Apply hysteresis (must observe N consecutive same-regime
//!      classifications before switching)
//!   4. Build kline-aligned MetaSegments
//!   5. Run meta-backtest with 4 sub-configs (one per regime)
//!   6. Run single-config baseline (catalog default, no regime switching)
//!      on the same klines for comparison
//!   7. Print: total return, max DD, switches, per-regime P&L attribution
//!
//! Sub-config policy (v1, deliberately simple):
//!   bull_trending   → trend_follow + ADX-confirm filter
//!   bear_trending   → trend_follow (same recipe — symmetric trend strategy)
//!   choppy_low_vol  → mean_reversion (clean range conditions)
//!   choppy_high_vol → adaptive (let the bar-level mode-switcher react)

use anyhow::{Context, Result};
use std::collections::{HashMap, HashSet};

use epochalquant::regime::{
    Regime, MetaSegment, RegimePoint, RegimeThresholds, apply_hysteresis, build_meta_segments,
    classify_history, run_meta_backtest_on_klines,
};
use epochalquant::research::{
    HistoricalRunnerConfig, build_trading_bot, load_klines_from_runner_config,
    resolve_costs_from_config, run_strategy_backtest_on_klines,
};
use epochalquant::strategy_search::build_base_config;

/// (symbol, quantity, hysteresis). Hysteresis is per-symbol because regime
/// duration is per-symbol: BTC/ETH have multi-week regimes (7d confirmation
/// works), but DOGE's pumps are days, not weeks — hysteresis=2 captured
/// them in iteration 0, hysteresis=7 missed them entirely. Iteration B
/// gives each symbol its own setting.
const TARGETS: &[(&str, f64, usize)] = &[
    ("BTCUSDT",  0.0005, 7),
    ("ETHUSDT",  0.05,   7),
    ("DOTUSDT",  30.0,   7),
    ("ADAUSDT",  500.0,  7),
    ("SOLUSDT",  2.0,    5),  // moderately faster (SOL moves quickly)
    ("DOGEUSDT", 1000.0, 2),  // meme-coin pumps are days, not weeks
    ("BNBUSDT",  0.2,    7),
];

const WINDOW: usize = 168;
const STEP: usize = 24;
const ADX_PERIOD: usize = 14;
// Hysteresis is now per-symbol — see TARGETS.
const INITIAL_BALANCE: f64 = 10_000.0;

fn sub_config_for_regime(
    base_template: &HistoricalRunnerConfig,
    regime: Regime,
) -> HistoricalRunnerConfig {
    let mut cfg = base_template.clone();
    let ic = &mut cfg.bot.indicator_config;
    match regime {
        Regime::BullTrending | Regime::BearTrending => {
            // Trend-follow recipe — let it ride momentum.
            ic.strategy_mode = Some("trend_follow".into());
            ic.adx_filter_min = Some(15.0);
            ic.adx_filter_max = None;
            cfg.bot.threshold = 0.50;
            cfg.bot.sensitivity_buy = 1.20;
            cfg.bot.sensitivity_sell = 0.40;
            cfg.bot.selling_exponent = 2.50;
            ic.buying_exponent = 2.50;
        }
        Regime::ChoppyLowVol => {
            // Mean-reversion: ride small oscillations in a calm range.
            ic.strategy_mode = Some("mean_reversion".into());
            ic.adx_filter_min = None;
            ic.adx_filter_max = Some(25.0);
            cfg.bot.threshold = 0.50;
            cfg.bot.sensitivity_buy = 1.20;
            cfg.bot.sensitivity_sell = 0.40;
            cfg.bot.selling_exponent = 1.50;
            ic.buying_exponent = 1.64;
        }
        Regime::ChoppyHighVol => {
            // Adaptive mode lets the bar-level switcher react to short trends
            // within the high-vol chop. Tighter ADX window keeps it humble.
            ic.strategy_mode = Some("adaptive".into());
            ic.adx_filter_min = Some(10.0);
            ic.adx_filter_max = Some(30.0);
            cfg.bot.threshold = 0.55;
            cfg.bot.sensitivity_buy = 1.20;
            cfg.bot.sensitivity_sell = 0.40;
            cfg.bot.selling_exponent = 1.96;
            ic.buying_exponent = 0.88;
        }
    }
    cfg
}

fn baseline_config(template: &HistoricalRunnerConfig) -> HistoricalRunnerConfig {
    // Catalog default: adaptive mode, fixed params (the previous "best
    // single config" approach).
    let mut cfg = template.clone();
    let ic = &mut cfg.bot.indicator_config;
    ic.strategy_mode = Some("adaptive".into());
    ic.adx_filter_min = Some(10.0);
    ic.adx_filter_max = Some(30.0);
    ic.regime_adx_threshold = Some(23.0);
    cfg.bot.threshold = 0.50;
    cfg.bot.sensitivity_buy = 1.20;
    cfg.bot.sensitivity_sell = 0.40;
    cfg.bot.selling_exponent = 1.96;
    ic.buying_exponent = 0.88;
    cfg
}

fn print_summary(label: &str, ret_pct: f64, dd_pct: f64, trades: u32, segments: u32, switches: u32) {
    println!(
        "  {:<18} return={:>+8.2}%  max_dd={:>6.2}%  trades={:>5}  segments={:>3}  switches={:>3}",
        label, ret_pct, dd_pct, trades, segments, switches,
    );
}

fn main() -> Result<()> {
    let data_dir = format!("{}/past_data", env!("CARGO_MANIFEST_DIR"));
    let thr = RegimeThresholds::default();
    println!("Meta-bot console");
    println!("================");
    println!(
        "Classifier: window={WINDOW} bars, step={STEP}, ADX(14), hysteresis=per-symbol"
    );
    println!(
        "Thresholds: adx_trending={:.1}, vol_high={:.2}",
        thr.adx_trending, thr.vol_high
    );
    println!();

    for &(sym, qty, hysteresis) in TARGETS {
        let mut base = build_base_config(sym, qty, &data_dir);
        base.max_candles = None;
        let klines = load_klines_from_runner_config(&base)
            .with_context(|| format!("load klines for {sym}"))?;
        let timeframe = base.timeframe.clone();

        // Phase 1: classify
        let bars_per_year = epochalquant::trading::vol_targeting::bars_per_year(&timeframe);
        let raw: Vec<RegimePoint> =
            classify_history(&klines, WINDOW, STEP, ADX_PERIOD, &thr, bars_per_year);
        let stable: Vec<RegimePoint> = apply_hysteresis(&raw, hysteresis);
        let segments: Vec<MetaSegment> = build_meta_segments(&klines, &stable);

        // Sub-configs per regime
        let mut sub_configs = HashMap::new();
        for r in Regime::all() {
            sub_configs.insert(r, sub_config_for_regime(&base, r));
        }

        // Iteration B: trade ONLY in confirmed bull_trending. All other
        // regimes hold cash. The iter-A data showed chop sub-config losing
        // on most symbols (BTC -$2729, BNB -$1399, DOT -$3482, ADA -$3758,
        // DOGE -$105 in chop). Only ETH (-$179) and SOL (~+0) were close
        // to break-even. Dropping chop trades preserves more capital than
        // it loses in missed edges.
        let mut non_trading: HashSet<Regime> = HashSet::new();
        non_trading.insert(Regime::BearTrending);
        non_trading.insert(Regime::ChoppyHighVol);
        non_trading.insert(Regime::ChoppyLowVol);

        // Meta-backtest
        let meta = run_meta_backtest_on_klines(
            sym,
            &timeframe,
            &klines,
            &sub_configs,
            &segments,
            INITIAL_BALANCE,
            &non_trading,
        )?;

        // Single-config baseline on the SAME klines
        let baseline_cfg = baseline_config(&base);
        let baseline_bot = build_trading_bot(&baseline_cfg)?;
        let baseline_costs = resolve_costs_from_config(&baseline_cfg);
        let baseline_report = run_strategy_backtest_on_klines(
            sym,
            &timeframe,
            &klines,
            &baseline_bot,
            INITIAL_BALANCE,
            baseline_costs,
        )?;

        println!("## {sym}  (klines={}, segments={})", klines.len(), segments.len());
        print_summary(
            "META (4 sub-cfg)",
            meta.return_pct,
            meta.max_drawdown,
            meta.total_trades,
            meta.n_segments,
            meta.n_regime_switches,
        );
        print_summary(
            "Single (adaptive)",
            baseline_report.return_pct,
            baseline_report.max_drawdown,
            baseline_report.total_trades,
            1,
            0,
        );
        // Per-regime P&L attribution
        let mut pl_pairs: Vec<(Regime, f64)> = meta.pl_by_regime.iter()
            .map(|(r, v)| (*r, *v))
            .collect();
        pl_pairs.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        println!("  P&L by regime:");
        for (r, pl) in &pl_pairs {
            println!("    {:<18} ${:>+10.2}", r.as_str(), pl);
        }
        println!();
    }

    println!("Done. Compare META return vs Single — positive delta = regime switching adds value.");
    Ok(())
}
