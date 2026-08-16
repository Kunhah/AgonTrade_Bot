//! Run a walk-forward robustness test from a HistoricalRunnerConfig JSON file.
//!
//! Usage: walk_forward_console <config.json> [n_segments]
//!
//! Splits the configured history into K contiguous segments (default 6),
//! runs the same bot config on each, and prints both a per-segment table
//! and an aggregate "robustness score". Designed to be batched by
//! `scripts/walk_forward_seeds.py` to validate every catalog seed +
//! frontend preset.

use std::env;

use anyhow::Result;
use epochalquant::research::{HistoricalRunnerConfig, run_walk_forward_from_config};

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let config_path = args.next().unwrap_or_else(|| {
        format!(
            "{}/config/historical_test_config.full.json",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    let n_segments: usize = args
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6);

    let config = HistoricalRunnerConfig::from_path(&config_path)?;
    let report = run_walk_forward_from_config(&config, n_segments)?;

    println!("Walk-Forward Robustness Report");
    println!("===============================");
    println!("symbol: {} | timeframe: {} | segments: {}", report.symbol, report.timeframe, report.n_segments);
    println!();
    println!(
        "{:>4} {:>21} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
        "seg", "window", "return %", "B&H %", "alpha %", "max DD %", "sharpe", "trades"
    );
    println!("{}", "-".repeat(98));
    for s in &report.segments {
        let sh = s
            .sharpe_ratio
            .map(|v| format!("{:>10.2}", v))
            .unwrap_or_else(|| "         —".to_string());
        let window = format!("{}→{}", s.start_date, s.end_date);
        println!(
            "{:>4} {:>21} {:>+10.2} {:>+10.2} {:>+10.2} {:>10.2} {} {:>10}",
            s.segment_index + 1,
            window,
            s.return_pct,
            s.buy_hold_return_pct,
            s.alpha_vs_hold_pct,
            s.max_drawdown,
            sh,
            s.total_trades,
        );
    }
    println!();
    println!("Aggregate");
    println!("---------");
    println!("positive periods:    {}/{} ({:.1}%)", report.positive_periods, report.total_periods, report.positive_pct);
    println!("beat buy & hold:     {}/{}", report.segments_beating_hold, report.total_periods);
    println!("mean buy & hold %:   {:+.2}", report.mean_buy_hold_return_pct);
    println!("mean alpha %:        {:+.2}", report.mean_alpha_pct);
    println!("mean return %:       {:+.2}", report.mean_return_pct);
    println!("std return %:        {:.2}", report.std_return_pct);
    println!("worst segment %:     {:+.2}", report.worst_return_pct);
    println!("best segment %:      {:+.2}", report.best_return_pct);
    println!("worst max DD %:      {:.2}", report.worst_drawdown_pct);
    println!("mean sharpe:         {:.2}", report.mean_sharpe);
    println!("robustness score:    {:.1}/100", report.robustness_score);
    let verdict = if report.robustness_score >= 70.0 {
        "ROBUST"
    } else if report.robustness_score >= 50.0 {
        "MARGINAL"
    } else {
        "FRAGILE"
    };
    println!("verdict:             {}", verdict);

    Ok(())
}
