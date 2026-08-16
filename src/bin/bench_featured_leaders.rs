//! One-shot benchmark of every featured leader. Calls the same
//! `compute_metrics_with_ingestion` the production worker uses, prints
//! ranked results, and flags candidates for catalog removal.
//!
//! Usage:
//!     cargo run --release --bin bench_featured_leaders

use epochalquant::models::featured_leaders::featured_leaders;
use epochalquant::workers::featured_leaders_recompute::{
    compute_metrics_with_ingestion, LeaderStatus,
};

#[tokio::main]
async fn main() {
    let leaders = featured_leaders();
    eprintln!("Benchmarking {} featured leaders...\n", leaders.len());

    let mut rows = Vec::with_capacity(leaders.len());
    for leader in &leaders {
        let row = compute_metrics_with_ingestion(leader).await;
        rows.push((leader.name.clone(), leader.risk_tier, row));
    }

    // Print ranked by monthly return desc, with status / error context.
    rows.sort_by(|a, b| {
        let a_ret = a.2.monthly_return_pct.unwrap_or(f64::NEG_INFINITY);
        let b_ret = b.2.monthly_return_pct.unwrap_or(f64::NEG_INFINITY);
        b_ret.partial_cmp(&a_ret).unwrap_or(std::cmp::Ordering::Equal)
    });

    println!(
        "{:<32} {:<8} {:>10} {:>10} {:>8} {:>10} {:>10} {}",
        "leader", "risk", "monthly%", "dd%", "win%", "sharpe", "trades", "status"
    );
    println!("{}", "-".repeat(120));
    for (name, risk, row) in &rows {
        let status_short = match row.status {
            LeaderStatus::Ok => "ok",
            LeaderStatus::NotYetImplemented => "stub",
            LeaderStatus::Error => "err",
        };
        let monthly = row
            .monthly_return_pct
            .map(|v| format!("{:>+9.4}%", v))
            .unwrap_or_else(|| "       —".to_string());
        let dd = row
            .max_drawdown_pct
            .map(|v| format!("{:>9.2}%", v))
            .unwrap_or_else(|| "       —".to_string());
        let win = row
            .win_rate_pct
            .map(|v| format!("{:>6.1}%", v))
            .unwrap_or_else(|| "     —".to_string());
        let sharpe = row
            .sharpe_ratio
            .map(|v| format!("{:>10.3}", v))
            .unwrap_or_else(|| "         —".to_string());
        let trades = row
            .total_trades
            .map(|v| format!("{:>10}", v))
            .unwrap_or_else(|| "         —".to_string());
        println!(
            "{:<32} {:<8} {} {} {} {} {} {} {}",
            name,
            risk.label(),
            monthly,
            dd,
            win,
            sharpe,
            trades,
            status_short,
            row.error_message.as_deref().unwrap_or(""),
        );
    }

    // Flag losers + stubs as removal candidates.
    println!("\n=== REMOVAL CANDIDATES ===");
    let mut flagged = 0usize;
    for (name, _, row) in &rows {
        let monthly = row.monthly_return_pct.unwrap_or(0.0);
        let reason = match row.status {
            LeaderStatus::NotYetImplemented => Some("phase-2 stub, no metrics"),
            LeaderStatus::Error => Some("backtest errored"),
            LeaderStatus::Ok if monthly < 0.5 => Some("monthly return < 0.5%"),
            _ => None,
        };
        if let Some(why) = reason {
            flagged += 1;
            println!("  {:<32} — {}", name, why);
        }
    }
    if flagged == 0 {
        println!("  (none — all leaders profitable enough to keep)");
    }
}
