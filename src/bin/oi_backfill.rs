//! Backfill Bybit USDT-perp DAILY open-interest history to on-disk CSV so the OI
//! IC screen sees real OI in every walk-forward fold — the OI analogue of
//! `funding_backfill`.
//!
//! Binance's OI endpoint only retains the last 30 days, which can't overlap the
//! 2022–2026 `past_data` candles; Bybit serves OI back to symbol launch, so we
//! pull from there. Writes `{data_dir}/{symbol}/open_interest/{symbol}-oi.csv` in
//! the `timeMs,openInterest` form that [`load_oi_csv`] reads. The first run also
//! prints the actual date span returned per symbol — the feasibility check for
//! whether Bybit reaches our candle window.
//!
//! Usage:
//!   cargo run --release --bin oi_backfill --target-dir target-local -- \
//!       [SYMBOL ...] [--interval 1d]
//!
//! Defaults: ETHUSDT BTCUSDT, daily OI over the full on-disk candle span.

use std::env;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use epochalquant::data_sources::bybit_open_interest::fetch_oi_range;
use epochalquant::research::{load_klines_from_runner_config, HistoricalRunnerConfig};

#[tokio::main]
async fn main() -> Result<()> {
    let mut symbols: Vec<String> = Vec::new();
    let mut interval = "1d".to_string();
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--interval" => interval = args.next().context("--interval needs a value")?,
            other => symbols.push(other.to_string()),
        }
    }
    if symbols.is_empty() {
        symbols = ["ETHUSDT", "BTCUSDT"].iter().map(|s| s.to_string()).collect();
    }

    let base_config_path = format!(
        "{}/config/historical_test_config.full.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let base_config = HistoricalRunnerConfig::from_path(&base_config_path)
        .with_context(|| format!("loading base config from {base_config_path}"))?;

    println!(
        "Bybit OI backfill — {} symbol(s), interval={interval}, full candle span",
        symbols.len()
    );

    for symbol in &symbols {
        let mut config = base_config.clone();
        config.symbol = symbol.clone();
        config.timeframe = "5m".to_string();
        config.data_timeframe = Some("5m".to_string());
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
        let end = klines.last().map(|k| k.open_time).unwrap_or(0);

        let points = match fetch_oi_range(symbol, &interval, start, end).await {
            Ok(p) => p,
            Err(e) => {
                println!("  {symbol}: oi fetch failed ({e:#}) — skipped");
                continue;
            }
        };
        if points.is_empty() {
            println!("  {symbol}: endpoint returned no OI in window — skipped");
            continue;
        }

        let dir = Path::new(&config.data_dir).join(symbol).join("open_interest");
        fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        let path = dir.join(format!("{symbol}-oi.csv"));
        let mut out = String::from("timeMs,openInterest\n");
        for p in &points {
            out.push_str(&format!("{},{}\n", p.time_ms, p.oi));
        }
        fs::write(&path, out).with_context(|| format!("writing {}", path.display()))?;

        // Feasibility report: does Bybit reach the candle window's start?
        let first = points.first().unwrap().time_ms;
        let last = points.last().unwrap().time_ms;
        let to_day = |ms: i64| -> String {
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
                .map(|d| d.format("%Y-%m-%d").to_string())
                .unwrap_or_else(|| ms.to_string())
        };
        let candle_start_gap_days = (first - start) as f64 / 86_400_000.0;
        println!(
            "  {symbol}: {} OI points, {} → {} (candles start {}; OI begins {:.0}d after candle start) -> {}",
            points.len(),
            to_day(first),
            to_day(last),
            to_day(start),
            candle_start_gap_days,
            path.display()
        );
    }

    Ok(())
}
