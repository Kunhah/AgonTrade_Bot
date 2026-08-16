//! Portfolio backtest: combine N bot configs into a single equity curve.
//!
//! Each input config (HistoricalRunnerConfig JSON) runs an independent
//! single-asset backtest. The per-bar equity curves are timestamp-aligned
//! using each bot's kline open_time, then summed to produce a portfolio
//! equity curve. Portfolio metrics (total return, max drawdown, Sharpe,
//! cross-bot return correlation) are reported.
//!
//! Usage:
//!   portfolio_backtest config1.json config2.json ...
//!
//! Capital: each bot runs with its config's initial_balance. The portfolio
//! is the sum (default: 6 × $10k = $60k for the catalog test).

use std::env;
use std::path::Path;

use anyhow::{anyhow, Result};
use epochalquant::brokers::Kline;
use epochalquant::research::{
    build_trading_bot, load_klines_from_runner_config, resolve_costs_from_config,
    run_strategy_backtest_on_klines, HistoricalRunnerConfig,
};

struct BotRun {
    name: String,
    symbol: String,
    initial_balance: f64,
    final_balance: f64,
    return_pct: f64,
    max_drawdown: f64,
    sharpe: Option<f64>,
    trade_events: u32,
    /// (kline open_time ms, equity_value)
    equity_at_ts: Vec<(i64, f64)>,
}

fn run_one(path: &Path) -> Result<BotRun> {
    let config = HistoricalRunnerConfig::from_path(path.to_str().unwrap_or_default())?;
    let mut klines: Vec<Kline> = load_klines_from_runner_config(&config)?;
    if let Some(cap) = config.max_candles {
        if klines.len() > cap as usize {
            let drop = klines.len() - cap as usize;
            klines.drain(0..drop);
        }
    }
    let report = if config.bot.regime_filter.enabled {
        epochalquant::regime::run_regime_filtered_backtest_from_config(&config, &klines)?
    } else {
        let bot = build_trading_bot(&config)?;
        let costs = resolve_costs_from_config(&config);
        run_strategy_backtest_on_klines(
            &config.symbol,
            &config.timeframe,
            &klines,
            &bot,
            config.backtest.initial_balance,
            costs,
        )?
    };
    // Pair equity[i] with kline open_time so we can align across bots
    // when their kline ranges differ slightly.
    let n = klines.len().min(report.equity_curve.len());
    let equity_at_ts: Vec<(i64, f64)> = (0..n)
        .map(|i| (klines[i].open_time, report.equity_curve[i]))
        .collect();
    Ok(BotRun {
        name: config.bot.name.clone(),
        symbol: config.symbol.clone(),
        initial_balance: config.backtest.initial_balance,
        final_balance: report.final_balance,
        return_pct: report.return_pct,
        // BacktestReport.max_drawdown comes in two unit conventions:
        //   - single-asset path (run_strategy_backtest_on_klines): fraction (0–1)
        //   - regime-filtered path (run_meta_backtest_on_klines): percent (0–100)
        // Normalize to percent for display.
        max_drawdown: if report.max_drawdown > 1.0 { report.max_drawdown } else { report.max_drawdown * 100.0 },
        sharpe: report.sharpe_ratio,
        trade_events: report.total_trades,
        equity_at_ts,
    })
}

fn compute_portfolio_curve(bots: &[BotRun]) -> Vec<(i64, f64)> {
    // Union of all timestamps. For each ts, sum each bot's most recent
    // equity at-or-before that ts. If a bot has no equity yet at ts (run
    // hadn't started), use its initial_balance.
    let mut all_ts: Vec<i64> = bots.iter().flat_map(|b| b.equity_at_ts.iter().map(|(t, _)| *t)).collect();
    all_ts.sort_unstable();
    all_ts.dedup();

    // For each bot, build a sorted ts → equity index.
    let mut out = Vec::with_capacity(all_ts.len());
    let mut bot_cursors: Vec<usize> = vec![0; bots.len()];
    let mut bot_last: Vec<f64> = bots.iter().map(|b| b.initial_balance).collect();
    for ts in &all_ts {
        for (i, bot) in bots.iter().enumerate() {
            while bot_cursors[i] < bot.equity_at_ts.len() && bot.equity_at_ts[bot_cursors[i]].0 <= *ts {
                bot_last[i] = bot.equity_at_ts[bot_cursors[i]].1;
                bot_cursors[i] += 1;
            }
        }
        out.push((*ts, bot_last.iter().sum()));
    }
    out
}

fn max_drawdown_pct(curve: &[(i64, f64)]) -> f64 {
    let mut peak = f64::NEG_INFINITY;
    let mut max_dd = 0.0_f64;
    for &(_, v) in curve {
        peak = peak.max(v);
        if peak > 0.0 {
            max_dd = max_dd.max((peak - v) / peak);
        }
    }
    max_dd * 100.0
}

fn sharpe_annualized(curve: &[(i64, f64)], bars_per_year: f64) -> Option<f64> {
    if curve.len() < 3 { return None; }
    let returns: Vec<f64> = curve.windows(2)
        .filter_map(|w| if w[0].1 > 0.0 { Some((w[1].1 - w[0].1) / w[0].1) } else { None })
        .collect();
    if returns.is_empty() { return None; }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / returns.len() as f64;
    let std = var.sqrt();
    if std <= 0.0 { return None; }
    Some((mean / std) * bars_per_year.sqrt())
}

/// Pearson correlation between two equity-curve return series sampled at
/// the same timestamps. Returns None if either series has zero variance.
fn pairwise_return_corr(a: &BotRun, b: &BotRun) -> Option<f64> {
    use std::collections::HashMap;
    let a_map: HashMap<i64, f64> = a.equity_at_ts.iter().copied().collect();
    let b_map: HashMap<i64, f64> = b.equity_at_ts.iter().copied().collect();
    let common: Vec<i64> = a_map.keys().filter(|k| b_map.contains_key(*k)).copied().collect();
    let mut common_sorted = common; common_sorted.sort_unstable();
    if common_sorted.len() < 3 { return None; }

    let a_seq: Vec<f64> = common_sorted.iter().map(|t| a_map[t]).collect();
    let b_seq: Vec<f64> = common_sorted.iter().map(|t| b_map[t]).collect();
    let a_ret: Vec<f64> = a_seq.windows(2).filter_map(|w| if w[0] > 0.0 { Some((w[1] - w[0]) / w[0]) } else { None }).collect();
    let b_ret: Vec<f64> = b_seq.windows(2).filter_map(|w| if w[0] > 0.0 { Some((w[1] - w[0]) / w[0]) } else { None }).collect();
    let n = a_ret.len().min(b_ret.len());
    if n < 3 { return None; }
    let a_mean = a_ret[..n].iter().sum::<f64>() / n as f64;
    let b_mean = b_ret[..n].iter().sum::<f64>() / n as f64;
    let mut cov = 0.0; let mut a_var = 0.0; let mut b_var = 0.0;
    for i in 0..n {
        let da = a_ret[i] - a_mean;
        let db = b_ret[i] - b_mean;
        cov += da * db;
        a_var += da * da;
        b_var += db * db;
    }
    let denom = (a_var * b_var).sqrt();
    if denom <= 0.0 { return None; }
    Some(cov / denom)
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() {
        return Err(anyhow!("Usage: portfolio_backtest config1.json [config2.json ...]"));
    }

    println!("=== Portfolio backtest: {} bot(s) ===\n", args.len());
    let mut bots: Vec<BotRun> = Vec::new();
    for path_str in &args {
        let path = Path::new(path_str);
        let bot = run_one(path)?;
        println!(
            "  {:<32} {:<9} initial ${:>9.2}  final ${:>9.2}  return {:>+7.2}%  dd {:>5.2}%  sharpe {:?}  trades {}",
            bot.name, bot.symbol, bot.initial_balance, bot.final_balance, bot.return_pct,
            bot.max_drawdown, bot.sharpe.map(|s| (s * 1000.0).round() / 1000.0), bot.trade_events,
        );
        bots.push(bot);
    }

    if bots.is_empty() { return Ok(()); }

    let initial: f64 = bots.iter().map(|b| b.initial_balance).sum();
    let final_balance: f64 = bots.iter().map(|b| b.final_balance).sum();
    let portfolio_curve = compute_portfolio_curve(&bots);
    let port_max_dd = max_drawdown_pct(&portfolio_curve);
    let port_sharpe = sharpe_annualized(&portfolio_curve, 8760.0);
    let port_return_pct = (final_balance / initial - 1.0) * 100.0;

    println!("\n=== Portfolio ===");
    println!("  Total initial   $ {:>10.2}", initial);
    println!("  Total final     $ {:>10.2}", final_balance);
    println!("  Portfolio return       {:>+8.2}%", port_return_pct);
    println!("  Portfolio max drawdown {:>8.2}%", port_max_dd);
    if let Some(s) = port_sharpe {
        println!("  Portfolio Sharpe       {:>8.3}", s);
    }

    // Best/worst single bot for comparison.
    let best = bots.iter().max_by(|a, b| a.return_pct.partial_cmp(&b.return_pct).unwrap()).unwrap();
    let worst_dd = bots.iter().map(|b| b.max_drawdown).fold(0.0_f64, f64::max);
    let mean_ret = bots.iter().map(|b| b.return_pct).sum::<f64>() / bots.len() as f64;
    println!("\n  Best single bot return:   {:+.2}% ({})", best.return_pct, best.name);
    println!("  Mean single bot return:   {:+.2}%", mean_ret);
    println!("  Worst single bot DD:      {:.2}%", worst_dd);
    println!("  Diversification benefit:  {:+.2}pp DD reduction (worst single → portfolio)",
             worst_dd - port_max_dd);

    // Pairwise return correlations — low correlation = diversification works.
    if bots.len() >= 2 {
        println!("\n=== Pairwise return correlations (ρ) ===");
        let mut sum_corr = 0.0; let mut count = 0;
        for i in 0..bots.len() {
            for j in (i + 1)..bots.len() {
                if let Some(c) = pairwise_return_corr(&bots[i], &bots[j]) {
                    println!("  {:<28} ↔ {:<28} ρ = {:+.3}", bots[i].name, bots[j].name, c);
                    sum_corr += c; count += 1;
                }
            }
        }
        if count > 0 {
            println!("  Mean pairwise correlation:                              ρ = {:+.3}", sum_corr / count as f64);
        }
    }

    Ok(())
}
