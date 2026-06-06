//! Backfill Binance USDT-perp funding history to on-disk CSV so the funding IC
//! screen (`ml_test --ic`) sees real funding in every walk-forward fold.
//!
//! The live funding endpoint only returns the most-recent ~1000 settlements,
//! which don't overlap the historical `past_data` candles at all — so without a
//! backfill the funding columns are NaN everywhere and never get screened. This
//! tool paginates the full funding history covering each symbol's candle window
//! and writes `{data_dir}/{symbol}/funding/{symbol}-funding.csv` in the
//! `fundingTime_ms,fundingRate` form that [`load_funding_csv`] reads.
//!
//! Usage:
//!   cargo run --release --bin funding_backfill --target-dir target-local -- \
//!       [SYMBOL ...] [--timeframe TF]
//!
//! Defaults: ETHUSDT BTCUSDT SOLUSDT DOGEUSDT ADAUSDT, 5m candle span.
//! The window is the FULL on-disk candle range for each symbol (not limited by
//! any --candles cap), so the CSV covers every fold the IC screen might use.

use std::env;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use epochalquant::data_sources::binance_funding::fetch_funding_range;
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};

#[tokio::main]
async fn main() -> Result<()> {
    let mut symbols: Vec<String> = Vec::new();
    let mut timeframe = "5m".to_string();
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--timeframe" => timeframe = args.next().context("--timeframe needs a value")?,
            other => symbols.push(other.to_string()),
        }
    }
    if symbols.is_empty() {
        symbols = ["ETHUSDT", "BTCUSDT", "SOLUSDT", "DOGEUSDT", "ADAUSDT"]
            .iter()
            .map(|s| s.to_string())
            .collect();
    }

    let base_config_path = format!(
        "{}/config/historical_test_config.full.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let base_config = HistoricalRunnerConfig::from_path(&base_config_path)
        .with_context(|| format!("loading base config from {base_config_path}"))?;

    println!("Funding backfill — {} symbol(s), candle span on {timeframe}", symbols.len());

    for symbol in &symbols {
        let mut config = base_config.clone();
        config.symbol = symbol.clone();
        config.timeframe = timeframe.clone();
        config.data_timeframe = Some("5m".to_string());
        // Full on-disk range — don't cap, so the CSV spans every candle the IC
        // screen could load. ~1.4M 5m bars ≈ 13 years, an effectively-unbounded cap.
        config.max_candles = Some(usize::MAX);

        let klines = match load_klines_from_runner_config(&config) {
            Ok(k) if k.len() >= 2 => k,
            Ok(_) => {
                println!("  {symbol}: no candle data — skipped");
                continue;
            }
            Err(e) => {
                println!("  {symbol}: candle load failed ({e:#}) — skipped");
                continue;
            }
        };
        let start = klines.first().map(|k| k.open_time).unwrap_or(0);
        // Pad the end by ~9h so the last few bars' "next settled funding" exists.
        let end = klines.last().map(|k| k.open_time).unwrap_or(0) + 9 * 3_600_000;

        let points = match fetch_funding_range(symbol, start, end).await {
            Ok(p) => p,
            Err(e) => {
                println!("  {symbol}: funding fetch failed ({e:#}) — skipped");
                continue;
            }
        };
        if points.is_empty() {
            println!("  {symbol}: endpoint returned no funding in window — skipped");
            continue;
        }

        let dir = Path::new(&config.data_dir).join(symbol).join("funding");
        fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        let path = dir.join(format!("{symbol}-funding.csv"));
        let mut out = String::from("fundingTime_ms,fundingRate\n");
        for p in &points {
            out.push_str(&format!("{},{}\n", p.time_ms, p.rate));
        }
        fs::write(&path, out).with_context(|| format!("writing {}", path.display()))?;

        let span_days = (points.last().unwrap().time_ms - points.first().unwrap().time_ms) as f64
            / 86_400_000.0;
        println!(
            "  {symbol}: {} settlements over {:.0} days -> {}",
            points.len(),
            span_days,
            path.display()
        );
    }

    Ok(())
}
