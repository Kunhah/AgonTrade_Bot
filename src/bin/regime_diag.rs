//! Diagnose WHERE a regime-filtered backtest's drawdown comes from: prints the
//! regime segments with per-segment return + running equity, and flags the
//! segment containing the global max-drawdown trough.
//! Usage: regime_diag <config.json>

use anyhow::{Context, Result};
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};
use rust_decimal::prelude::ToPrimitive;

fn main() -> Result<()> {
    let path = std::env::args().nth(1).context("usage: regime_diag <config.json>")?;
    let config = HistoricalRunnerConfig::from_path(&path)?;
    let klines = load_klines_from_runner_config(&config)?;
    let report = epochalquant::regime::run_regime_filtered_backtest_from_config(&config, &klines)?;
    let eq = &report.equity_curve;

    // Global max-DD trough location.
    let mut peak = f64::MIN; let mut max_dd = 0.0; let mut trough_i = 0; let mut peak_i = 0; let mut peak_at_trough = 0;
    let mut cur_peak_i = 0;
    for (i, &v) in eq.iter().enumerate() {
        if v > peak { peak = v; cur_peak_i = i; }
        if peak > 0.0 {
            let dd = (peak - v) / peak * 100.0;
            if dd > max_dd { max_dd = dd; trough_i = i; peak_i = cur_peak_i; peak_at_trough = cur_peak_i; }
        }
    }
    let _ = peak_at_trough;
    println!("eq_points={} return={:+.2}% max_dd={:.2}%", eq.len(), report.return_pct, max_dd);
    println!("max-DD: peak@bar {} (${:.0}) -> trough@bar {} (${:.0})  [{} bars = {:.0} days @1h]",
        peak_i, eq[peak_i], trough_i, eq[trough_i], trough_i - peak_i, (trough_i - peak_i) as f64 / 24.0);

    // Per-segment summary from the meta report projection isn't exposed here,
    // but we can show equity at coarse milestones + how much of the curve is
    // "flat" (cash) vs moving (trading).
    let mut flat = 0usize;
    for w in eq.windows(2) { if (w[1]-w[0]).abs() < 1e-9 { flat += 1; } }
    println!("cash (flat) bars: {} / {} = {:.0}% of time in cash",
        flat, eq.len(), flat as f64 / eq.len() as f64 * 100.0);

    // Price drawdown over the same window (B&H) for context.
    let mut bhpeak = f64::MIN; let mut bhdd = 0.0;
    for k in &klines { let p = k.close.to_f64().unwrap_or(0.0); if p>bhpeak {bhpeak=p;} if bhpeak>0.0 {let d=(bhpeak-p)/bhpeak*100.0; if d>bhdd{bhdd=d;}} }
    println!("B&H max_dd over same window: {:.0}%", bhdd);
    Ok(())
}
