//! Validate the regime classifier on real catalog data.
//!
//! Loads each catalog symbol's full kline history (4+ years of 1h candles
//! resampled from 5m), slides a regime classification window across it,
//! and prints:
//!   - overall occupancy per regime (% of history spent in each)
//!   - a coarse year-by-year breakdown so we can see regime shifts
//!   - feature percentiles (so we can sanity-check the thresholds)
//!
//! Run: target-local/release/regime_console
//!
//! Phase 1 deliverable for the adaptive meta-strategy work.

use anyhow::{Context, Result};

use epochalquant::brokers::Kline;
use epochalquant::regime::{
    Regime, RegimeFeatures, RegimePoint, RegimeThresholds, classify_history, occupancy,
};
use epochalquant::research::load_klines_from_runner_config;
use epochalquant::strategy_search::build_base_config;

const TARGETS: &[(&str, f64)] = &[
    ("BTCUSDT", 0.0005),
    ("ETHUSDT", 0.05),
    ("DOTUSDT", 30.0),
    ("ADAUSDT", 500.0),
    ("SOLUSDT", 2.0),
    ("DOGEUSDT", 1000.0),
    ("BNBUSDT", 0.2),
];

const WINDOW: usize = 168;   // 7 days of 1h candles
const STEP: usize = 24;      // re-classify once per day
const ADX_PERIOD: usize = 14;

fn ms_to_year(ms: i64) -> i32 {
    // Same numbers used elsewhere (1970 epoch, 1d = 86_400_000 ms).
    // Crude year inference: floor((ms / 31_557_600_000) + 1970).
    // Good enough for grouping (drift up to ~1 day per year ignored).
    let years = ms as f64 / 31_557_600_000.0;
    (1970.0 + years).floor() as i32
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((pct / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn print_symbol(sym: &str, klines: &[Kline], history: &[RegimePoint]) {
    let earliest = klines.first().map(|k| k.open_time).unwrap_or(0);
    let latest = klines.last().map(|k| k.close_time).unwrap_or(0);

    println!("\n## {sym}");
    println!(
        "klines: {} (≈ {} → {})  |  classifications: {}",
        klines.len(),
        ms_to_year(earliest),
        ms_to_year(latest),
        history.len(),
    );

    // Overall occupancy
    let occ = occupancy(history);
    println!("Overall regime occupancy:");
    for (regime, pct) in occ {
        let bar_n = (pct / 2.0).round() as usize;
        let bar = "█".repeat(bar_n.min(50));
        println!("  {:<18} {:>5.1}%  {}", regime.as_str(), pct, bar);
    }

    // Yearly breakdown — group classifications by year of view_time
    use std::collections::BTreeMap;
    let mut by_year: BTreeMap<i32, Vec<Regime>> = BTreeMap::new();
    for p in history {
        by_year
            .entry(ms_to_year(p.view_time_ms))
            .or_default()
            .push(p.regime);
    }
    if !by_year.is_empty() {
        println!("Year-by-year breakdown (bull / bear / lowvol_chop / highvol_chop):");
        for (year, regs) in by_year.iter() {
            let total = regs.len() as f64;
            let count_of = |r: Regime| regs.iter().filter(|x| **x == r).count() as f64;
            let bull = count_of(Regime::BullTrending) / total * 100.0;
            let bear = count_of(Regime::BearTrending) / total * 100.0;
            let lo = count_of(Regime::ChoppyLowVol) / total * 100.0;
            let hi = count_of(Regime::ChoppyHighVol) / total * 100.0;
            println!(
                "  {year}: bull={:>5.1}%  bear={:>5.1}%  lo_chop={:>5.1}%  hi_chop={:>5.1}%  (n={})",
                bull, bear, lo, hi, regs.len()
            );
        }
    }

    // Feature percentiles — useful for picking thresholds if defaults look off.
    let mut adxs: Vec<f64> = history.iter().map(|p| p.features.adx).collect();
    let mut vols: Vec<f64> = history.iter().map(|p| p.features.realized_vol_annual).collect();
    adxs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    vols.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if !adxs.is_empty() {
        println!(
            "Feature percentiles  |  ADX  p25={:.1} p50={:.1} p75={:.1}   |   vol_annual p25={:.2} p50={:.2} p75={:.2}",
            percentile(&adxs, 25.0), percentile(&adxs, 50.0), percentile(&adxs, 75.0),
            percentile(&vols, 25.0), percentile(&vols, 50.0), percentile(&vols, 75.0),
        );
    }
}

fn main() -> Result<()> {
    let data_dir = format!("{}/past_data", env!("CARGO_MANIFEST_DIR"));
    let thr = RegimeThresholds::default();
    println!(
        "Classifier: window={WINDOW} bars (≈{}d), step={STEP} bars, adx_period={ADX_PERIOD}",
        WINDOW / 24,
    );
    println!(
        "Thresholds: adx_trending={:.1}, vol_high_annual={:.2}",
        thr.adx_trending, thr.vol_high,
    );

    for &(sym, qty) in TARGETS {
        let mut base = build_base_config(sym, qty, &data_dir);
        base.max_candles = None;
        let klines = load_klines_from_runner_config(&base)
            .with_context(|| format!("load klines for {sym}"))?;
        let bars_per_year = epochalquant::trading::vol_targeting::bars_per_year(&base.timeframe);
        let history = classify_history(&klines, WINDOW, STEP, ADX_PERIOD, &thr, bars_per_year);
        print_symbol(sym, &klines, &history);
        // Suppress unused-warning on RegimeFeatures import — kept for callers.
        let _: Option<RegimeFeatures> = history.first().map(|p| p.features);
    }

    println!("\nDone. Next: Phase 2 wires this into a meta-bot that selects per-regime configs.");
    Ok(())
}
