use std::env;
use std::time::Instant;

use anyhow::Result;
use epochalquant::research::{
    HistoricalRunnerConfig, format_backtest_report, format_event_profile,
    format_monte_carlo_report, hurst_exponent_from_klines, run_profiled_historical_suite,
};

fn main() -> Result<()> {
    let config_started = Instant::now();
    let config_path = env::args().nth(1).unwrap_or_else(|| {
        format!(
            "{}/config/historical_test_config.full.json",
            env!("CARGO_MANIFEST_DIR")
        )
    });

    if env::args().any(|arg| arg == "--write-example") {
        HistoricalRunnerConfig::write_example(&config_path)?;
        println!("Wrote example config to {}", config_path);
        return Ok(());
    }

    let config = HistoricalRunnerConfig::from_path(&config_path)?;
    let config_load_ms = config_started.elapsed().as_millis();
    let (klines, backtest, monte_carlo, mut profile) = run_profiled_historical_suite(&config)?;
    profile.config_load_ms = config_load_ms;
    let hurst = hurst_exponent_from_klines(&klines, Some(128));

    println!("{}", format_backtest_report(&backtest));
    println!();
    println!("{}", format_monte_carlo_report(&monte_carlo));
    if let Some(hurst) = hurst {
        println!();
        println!("Hurst exponent\nvalue={:.4}", hurst);
    }
    println!();
    println!("{}", format_event_profile(&profile));

    Ok(())
}
