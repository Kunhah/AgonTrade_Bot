//! Honest validation of a regime-filtered backtest: runs it via the SAME path
//! historical_console uses, then computes TRUE bar-by-bar max drawdown from the
//! equity curve (the meta-report only samples DD at segment boundaries), plus a
//! buy-and-hold benchmark on the identical window.
//!
//! Usage: regime_eq_check <config.json>

use anyhow::{Context, Result};
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};
use rust_decimal::prelude::ToPrimitive;

fn main() -> Result<()> {
    let path = std::env::args().nth(1).context("usage: regime_eq_check <config.json>")?;
    let config = HistoricalRunnerConfig::from_path(&path)?;
    let klines = load_klines_from_runner_config(&config)?;

    let report = epochalquant::regime::run_regime_filtered_backtest_from_config(&config, &klines)?;
    let eq = &report.equity_curve;

    // True bar-by-bar max drawdown.
    let mut peak = f64::MIN;
    let mut max_dd = 0.0_f64;
    for &v in eq {
        if v > peak { peak = v; }
        if peak > 0.0 {
            let dd = (peak - v) / peak * 100.0;
            if dd > max_dd { max_dd = dd; }
        }
    }

    // Buy-and-hold over the resampled klines used by the backtest.
    let n = klines.len();
    let first = klines.first().map(|k| k.close.to_f64().unwrap_or(0.0)).unwrap_or(0.0);
    let last = klines.last().map(|k| k.close.to_f64().unwrap_or(0.0)).unwrap_or(0.0);
    let bh_ret = if first > 0.0 { (last / first - 1.0) * 100.0 } else { 0.0 };
    // B&H drawdown on the same series.
    let mut bh_peak = f64::MIN; let mut bh_dd = 0.0_f64;
    for k in &klines {
        let p = k.close.to_f64().unwrap_or(0.0);
        if p > bh_peak { bh_peak = p; }
        if bh_peak > 0.0 { let dd = (bh_peak - p)/bh_peak*100.0; if dd > bh_dd { bh_dd = dd; } }
    }

    println!("symbol={} candles={} eq_points={}", config.symbol, n, eq.len());
    println!("STRATEGY: return={:+.2}%  TRUE_max_dd={:.2}%  (segment-DD reported={:.2}%)",
        report.return_pct, max_dd, report.max_drawdown);
    println!("BUY&HOLD: return={:+.2}%  max_dd={:.2}%", bh_ret, bh_dd);
    let alpha = report.return_pct - bh_ret;
    println!("ALPHA (strategy - B&H) = {:+.2}%   {}", alpha,
        if alpha > 0.0 { "*** BEATS BUY-AND-HOLD ***" } else { "does not beat B&H" });
    Ok(())
}
