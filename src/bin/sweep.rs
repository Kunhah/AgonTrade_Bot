//! Parameter-sweep automation for the historical backtester.
//!
//! Usage:
//! ```text
//! cargo run --release --bin sweep -- <spec.json> [--out <dir>] [--rounds N]
//! ```
//!
//! Spec format:
//! ```json
//! {
//!   "base_config": "/abs/path/to/base.json",
//!   "symbols": ["BTCUSDT", "ETHUSDT", "DOGEUSDT"],
//!   "data_dir": "/abs/path/to/past_data",
//!   "quantity_per_symbol": { "BTCUSDT": 0.01, "ETHUSDT": 0.274, "DOGEUSDT": 2550.435 },
//!   "params": {
//!     "bot.threshold":                        [0.85, 0.80, 0.75, 0.70, 0.65],
//!     "bot.indicator_config.adx_filter_max":  [null, 30, 25, 20, 15],
//!     "bot.indicator_config.adx_filter_min":  [null, 15, 20, 25, 30],
//!     "bot.indicator_config.buying_exponent": [0.0, 1.0, 2.0, 3.0]
//!   },
//!   "top_n": 10
//! }
//! ```
//!
//! Iterates the Cartesian product of param values × symbols, runs each combo
//! through `run_strategy_backtest_from_config`, and prints a sorted report
//! (top N by net profit per symbol). Each combo is independent so the sweep
//! parallelises naturally — we use rayon to fan out across CPU cores.
//!
//! When `--out <dir>` is set, the sweep also writes:
//!   - `<dir>/round_<N>_results.csv`  — every backtest's metrics, one row each.
//!   - `<dir>/round_<N>_top_<sym>.json` — full `HistoricalRunnerConfig` JSON
//!     for the top-N (per `top_n`) configurations per symbol, ranked by net
//!     profit. These files can be passed straight back into
//!     `historical_console` for verification or live deployment.
//!
//! When `--rounds N` is set, the sweep automatically re-runs the spec N times
//! in succession. After each round, the param ranges are NARROWED around the
//! best result per param (±1 neighbor step) so the next round zooms in on a
//! finer grid. This is a brute-force "hill climb" search — naïve but
//! effective on small parameter spaces.

use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow};
use rayon::prelude::*;
use serde_json::{Map, Value};

use epochalquant::research::{HistoricalRunnerConfig, run_strategy_backtest_from_config};

/// Set a value at a dotted JSON path. Intermediate objects are created as
/// needed; intermediate non-objects abort the assignment.
fn set_at_path(root: &mut Value, path: &str, value: Value) -> Result<()> {
    let mut current = root;
    let parts: Vec<&str> = path.split('.').collect();
    for (i, part) in parts.iter().enumerate() {
        let is_last = i == parts.len() - 1;
        if is_last {
            match current {
                Value::Object(map) => {
                    map.insert((*part).to_string(), value);
                    return Ok(());
                }
                _ => return Err(anyhow!("path '{}' not in an object at '{}'", path, part)),
            }
        }
        match current {
            Value::Object(map) => {
                let entry = map
                    .entry((*part).to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
                current = entry;
            }
            _ => return Err(anyhow!("path '{}' not in an object at '{}'", path, part)),
        }
    }
    Ok(())
}

/// Cartesian product of N arrays. Returns a vec of vecs of references to
/// keep cloning to a minimum.
fn cartesian_product<'a>(axes: &'a [&'a Vec<Value>]) -> Vec<Vec<&'a Value>> {
    if axes.is_empty() {
        return vec![vec![]];
    }
    let mut acc: Vec<Vec<&'a Value>> = vec![vec![]];
    for axis in axes {
        let mut next: Vec<Vec<&'a Value>> = Vec::with_capacity(acc.len() * axis.len());
        for prefix in &acc {
            for value in axis.iter() {
                let mut row = prefix.clone();
                row.push(value);
                next.push(row);
            }
        }
        acc = next;
    }
    acc
}

#[derive(Debug, Clone)]
struct SweepRow {
    symbol: String,
    param_values: Vec<Value>,
    net_profit: f64,
    final_balance: f64,
    return_pct: f64,
    total_trades: u32,
    winning_trades: u32,
    losing_trades: u32,
    win_rate: f64,
    max_drawdown: f64,
    sharpe_ratio: f64,
    error: Option<String>,
}

fn run_one(
    base_json: &Value,
    symbol: &str,
    quantity: Option<f64>,
    data_dir: Option<&str>,
    param_names: &[String],
    combo: &[&Value],
) -> SweepRow {
    let mut config_json = base_json.clone();
    if let Some(obj) = config_json.as_object_mut() {
        obj.insert("symbol".to_string(), Value::String(symbol.to_string()));
        if let Some(dir) = data_dir {
            obj.insert("data_dir".to_string(), Value::String(dir.to_string()));
        }
        if let Some(qty) = quantity {
            if let Some(bot) = obj.get_mut("bot").and_then(|b| b.as_object_mut()) {
                bot.insert(
                    "quantity".to_string(),
                    serde_json::Number::from_f64(qty)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                );
                bot.insert(
                    "watchlist".to_string(),
                    Value::Array(vec![Value::String(symbol.to_string())]),
                );
            }
        }
    }
    for (name, value) in param_names.iter().zip(combo.iter()) {
        if let Err(err) = set_at_path(&mut config_json, name, (*value).clone()) {
            return SweepRow {
                symbol: symbol.to_string(),
                param_values: combo.iter().map(|v| (*v).clone()).collect(),
                net_profit: 0.0,
                final_balance: 0.0,
                return_pct: 0.0,
                total_trades: 0,
                winning_trades: 0,
                losing_trades: 0,
                win_rate: 0.0,
                max_drawdown: 0.0,
                sharpe_ratio: 0.0,
                error: Some(format!("path error: {err}")),
            };
        }
    }
    let config: HistoricalRunnerConfig = match serde_json::from_value(config_json) {
        Ok(c) => c,
        Err(err) => {
            return SweepRow {
                symbol: symbol.to_string(),
                param_values: combo.iter().map(|v| (*v).clone()).collect(),
                net_profit: 0.0,
                final_balance: 0.0,
                return_pct: 0.0,
                total_trades: 0,
                winning_trades: 0,
                losing_trades: 0,
                win_rate: 0.0,
                max_drawdown: 0.0,
                sharpe_ratio: 0.0,
                error: Some(format!("deserialize: {err}")),
            };
        }
    };
    match run_strategy_backtest_from_config(&config) {
        Ok(report) => SweepRow {
            symbol: symbol.to_string(),
            param_values: combo.iter().map(|v| (*v).clone()).collect(),
            net_profit: report.profit_loss,
            final_balance: report.final_balance,
            return_pct: report.return_pct,
            total_trades: report.total_trades,
            winning_trades: report.winning_trades,
            losing_trades: report.losing_trades,
            win_rate: report.win_rate,
            max_drawdown: report.max_drawdown,
            sharpe_ratio: report.sharpe_ratio.unwrap_or(0.0),
            error: None,
        },
        Err(err) => SweepRow {
            symbol: symbol.to_string(),
            param_values: combo.iter().map(|v| (*v).clone()).collect(),
            net_profit: 0.0,
            final_balance: 0.0,
            return_pct: 0.0,
            total_trades: 0,
            winning_trades: 0,
            losing_trades: 0,
            win_rate: 0.0,
            max_drawdown: 0.0,
            sharpe_ratio: 0.0,
            error: Some(format!("backtest: {err}")),
        },
    }
}

fn format_value(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

struct CliArgs {
    spec_path: String,
    out_dir: Option<PathBuf>,
    rounds: usize,
}

fn parse_args() -> Result<CliArgs> {
    let argv: Vec<String> = env::args().skip(1).collect();
    let mut spec_path: Option<String> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut rounds: usize = 1;
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "--out" => {
                i += 1;
                let v = argv
                    .get(i)
                    .ok_or_else(|| anyhow!("--out requires a directory path"))?;
                out_dir = Some(PathBuf::from(v));
            }
            "--rounds" => {
                i += 1;
                let v = argv
                    .get(i)
                    .ok_or_else(|| anyhow!("--rounds requires a positive integer"))?;
                rounds = v
                    .parse::<usize>()
                    .map_err(|_| anyhow!("--rounds must be a positive integer"))?
                    .max(1);
            }
            "-h" | "--help" => {
                eprintln!("usage: sweep <spec.json> [--out <dir>] [--rounds N]");
                std::process::exit(0);
            }
            other if !other.starts_with("--") && spec_path.is_none() => {
                spec_path = Some(other.to_string());
            }
            other => return Err(anyhow!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok(CliArgs {
        spec_path: spec_path
            .ok_or_else(|| anyhow!("usage: sweep <spec.json> [--out <dir>] [--rounds N]"))?,
        out_dir,
        rounds,
    })
}

fn write_results_csv(out_dir: &Path, round: usize, param_names: &[String], rows: &[SweepRow]) -> Result<PathBuf> {
    let path = out_dir.join(format!("round_{round}_results.csv"));
    let mut f = fs::File::create(&path)?;
    let header_params: Vec<String> = param_names
        .iter()
        .map(|p| p.replace('.', "_"))
        .collect();
    writeln!(
        f,
        "symbol,net_profit,return_pct,final_balance,total_trades,winning_trades,losing_trades,win_rate,max_drawdown,sharpe_ratio,error,{}",
        header_params.join(",")
    )?;
    for r in rows {
        let mut params_csv = String::new();
        for (idx, v) in r.param_values.iter().enumerate() {
            if idx > 0 {
                params_csv.push(',');
            }
            params_csv.push_str(&format_value(v));
        }
        let err = r.error.clone().unwrap_or_default();
        writeln!(
            f,
            "{},{},{},{},{},{},{},{},{},{},{},{}",
            r.symbol,
            r.net_profit,
            r.return_pct,
            r.final_balance,
            r.total_trades,
            r.winning_trades,
            r.losing_trades,
            r.win_rate,
            r.max_drawdown,
            r.sharpe_ratio,
            err,
            params_csv,
        )?;
    }
    Ok(path)
}

fn write_top_configs(
    out_dir: &Path,
    round: usize,
    base_json: &Value,
    symbol: &str,
    qty: Option<f64>,
    data_dir: Option<&str>,
    param_names: &[String],
    rows: &[&SweepRow],
    top_n: usize,
) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for (rank, row) in rows.iter().take(top_n).enumerate() {
        if row.error.is_some() {
            continue;
        }
        let mut config_json = base_json.clone();
        if let Some(obj) = config_json.as_object_mut() {
            obj.insert("symbol".to_string(), Value::String(symbol.to_string()));
            if let Some(dir) = data_dir {
                obj.insert("data_dir".to_string(), Value::String(dir.to_string()));
            }
            if let Some(bot) = obj.get_mut("bot").and_then(|b| b.as_object_mut()) {
                if let Some(q) = qty {
                    bot.insert(
                        "quantity".to_string(),
                        serde_json::Number::from_f64(q)
                            .map(Value::Number)
                            .unwrap_or(Value::Null),
                    );
                }
                bot.insert(
                    "watchlist".to_string(),
                    Value::Array(vec![Value::String(symbol.to_string())]),
                );
            }
        }
        for (name, value) in param_names.iter().zip(row.param_values.iter()) {
            set_at_path(&mut config_json, name, value.clone())?;
        }
        let symbol_clean = symbol.replace(['/', ':'], "_");
        let path = out_dir.join(format!(
            "round_{round}_top_{symbol_clean}_{rank:02}.json"
        ));
        fs::write(&path, serde_json::to_string_pretty(&config_json)?)?;
        paths.push(path);
    }
    Ok(paths)
}

/// Refine a param axis around the best value found in this round. Picks the
/// best value's neighbors (within the original axis) so the next round
/// re-tests with a tighter neighborhood. Numerical axes can also bisect
/// midpoints between the best and its neighbors.
fn refined_axis(original: &[Value], best: &Value) -> Vec<Value> {
    let best_idx = original.iter().position(|v| v == best).unwrap_or(0);
    let lo = best_idx.saturating_sub(1);
    let hi = (best_idx + 1).min(original.len() - 1);
    let mut refined: Vec<Value> = vec![original[lo].clone(), original[best_idx].clone(), original[hi].clone()];
    // Try midpoints if values are numeric.
    let to_f = |v: &Value| -> Option<f64> {
        match v {
            Value::Number(n) => n.as_f64(),
            Value::Null => None,
            _ => None,
        }
    };
    if let (Some(a), Some(b)) = (to_f(&refined[0]), to_f(&refined[1])) {
        if a != b {
            let mid = (a + b) / 2.0;
            if let Some(n) = serde_json::Number::from_f64(mid) {
                refined.push(Value::Number(n));
            }
        }
    }
    if let (Some(a), Some(b)) = (to_f(&refined[1]), to_f(&refined[2])) {
        if a != b {
            let mid = (a + b) / 2.0;
            if let Some(n) = serde_json::Number::from_f64(mid) {
                refined.push(Value::Number(n));
            }
        }
    }
    // Dedup while preserving order.
    let mut seen: Vec<Value> = Vec::with_capacity(refined.len());
    for v in refined.into_iter() {
        if !seen.contains(&v) {
            seen.push(v);
        }
    }
    seen
}

fn run_round(
    round: usize,
    base_json: &Value,
    data_dir: Option<&str>,
    symbols: &[String],
    qty_map: &Map<String, Value>,
    top_n: usize,
    out_dir: Option<&Path>,
    param_names: &[String],
    param_values: &[Vec<Value>],
) -> Result<Vec<SweepRow>> {
    let axes_ref: Vec<&Vec<Value>> = param_values.iter().collect();
    let combos = cartesian_product(&axes_ref);
    let n_combos = combos.len();
    eprintln!(
        "round {round}: {} symbol(s) × {} combo(s) = {} backtests",
        symbols.len(),
        n_combos,
        symbols.len() * n_combos
    );

    let mut jobs: Vec<(String, Option<f64>, Vec<&Value>)> = Vec::new();
    for symbol in symbols {
        let qty = qty_map.get(symbol).and_then(|v| v.as_f64());
        for combo in combos.iter() {
            jobs.push((symbol.clone(), qty, combo.clone()));
        }
    }

    let results: Vec<SweepRow> = jobs
        .par_iter()
        .map(|(symbol, qty, combo)| {
            run_one(base_json, symbol, *qty, data_dir, param_names, combo)
        })
        .collect();

    // Print + persist per-symbol top-N.
    println!("\n[round {round}] params: {}", param_names.join(" | "));
    for symbol in symbols {
        let mut rows: Vec<&SweepRow> = results.iter().filter(|r| r.symbol == *symbol).collect();
        rows.sort_by(|a, b| {
            b.net_profit
                .partial_cmp(&a.net_profit)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        println!("\n===== {symbol} (round {round} top {top_n}) =====");
        println!(
            "{:>4}  {:>12}  {:>8}  {:>7}  {:>10}  {:>8}  {}",
            "rank", "net_profit", "ret_pct", "wr", "trades", "dd", "params"
        );
        for (i, r) in rows.iter().take(top_n).enumerate() {
            if let Some(err) = &r.error {
                println!("{:>4}  {} [{}]", i + 1, err, format_combo(&r.param_values));
                continue;
            }
            println!(
                "{:>4}  ${:>10.2}  {:>+7.2}%  {:>6.2}%  {:>10}  {:>6.2}%  {}",
                i + 1,
                r.net_profit,
                r.return_pct,
                r.win_rate * 100.0,
                r.total_trades,
                r.max_drawdown * 100.0,
                format_combo(&r.param_values),
            );
        }
        if let Some(dir) = out_dir {
            let qty = qty_map.get(symbol).and_then(|v| v.as_f64());
            write_top_configs(
                dir, round, base_json, symbol, qty, data_dir, param_names, &rows, top_n,
            )?;
        }
    }
    if let Some(dir) = out_dir {
        let path = write_results_csv(dir, round, param_names, &results)?;
        eprintln!("[round {round}] wrote {}", path.display());
    }
    Ok(results)
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let spec: Value = serde_json::from_str(&fs::read_to_string(&args.spec_path)?)?;
    let spec_obj = spec
        .as_object()
        .ok_or_else(|| anyhow!("spec must be a JSON object"))?;

    let base_config_path = spec_obj
        .get("base_config")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("spec missing 'base_config'"))?;
    let base_json: Value = serde_json::from_str(&fs::read_to_string(base_config_path)?)?;

    let data_dir = spec_obj.get("data_dir").and_then(|v| v.as_str());
    let symbols: Vec<String> = spec_obj
        .get("symbols")
        .and_then(|v| v.as_array())
        .ok_or_else(|| anyhow!("spec missing 'symbols' array"))?
        .iter()
        .filter_map(|v| v.as_str().map(|s| s.to_string()))
        .collect();
    let qty_map = spec_obj
        .get("quantity_per_symbol")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    let top_n = spec_obj
        .get("top_n")
        .and_then(|v| v.as_u64())
        .unwrap_or(10) as usize;

    let params = spec_obj
        .get("params")
        .and_then(|v| v.as_object())
        .ok_or_else(|| anyhow!("spec missing 'params' object"))?;
    let param_names: Vec<String> = params.keys().cloned().collect();
    // Owned copies so we can mutate axes round-to-round during refine.
    let mut current_axes: Vec<Vec<Value>> = param_names
        .iter()
        .map(|k| {
            params[k]
                .as_array()
                .expect("param values must be array")
                .clone()
        })
        .collect();

    if let Some(dir) = &args.out_dir {
        fs::create_dir_all(dir)?;
    }

    let mut overall_best_per_symbol: std::collections::HashMap<String, SweepRow> =
        std::collections::HashMap::new();

    for round in 1..=args.rounds {
        let results = run_round(
            round,
            &base_json,
            data_dir,
            &symbols,
            &qty_map,
            top_n,
            args.out_dir.as_deref(),
            &param_names,
            &current_axes,
        )?;
        // Track overall best per symbol across rounds.
        for symbol in &symbols {
            let best_in_round = results
                .iter()
                .filter(|r| r.symbol == *symbol && r.error.is_none())
                .max_by(|a, b| {
                    a.net_profit
                        .partial_cmp(&b.net_profit)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            if let Some(best) = best_in_round {
                let entry = overall_best_per_symbol.entry(symbol.clone()).or_insert_with(|| best.clone());
                if best.net_profit > entry.net_profit {
                    *entry = best.clone();
                }
            }
        }

        // Refine axes around the best result across all symbols for round r+1.
        if round < args.rounds {
            let best_overall = results
                .iter()
                .filter(|r| r.error.is_none())
                .max_by(|a, b| {
                    a.net_profit
                        .partial_cmp(&b.net_profit)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            if let Some(best) = best_overall {
                let original_axes = current_axes.clone();
                for (i, value) in best.param_values.iter().enumerate() {
                    current_axes[i] = refined_axis(&original_axes[i], value);
                }
                eprintln!(
                    "[round {round}] refining around best (symbol={}, net=${:+.2}); next-round axes:",
                    best.symbol, best.net_profit
                );
                for (name, ax) in param_names.iter().zip(current_axes.iter()) {
                    let formatted: Vec<String> = ax.iter().map(format_value).collect();
                    eprintln!("    {} = [{}]", name, formatted.join(", "));
                }
            }
        }
    }

    // Final cross-round summary.
    if args.rounds > 1 {
        println!("\n===== OVERALL BEST (across all rounds) =====");
        for symbol in &symbols {
            if let Some(best) = overall_best_per_symbol.get(symbol) {
                println!(
                    "{symbol}: net ${:+.2} ({:+.2}%), wr {:.2}%, trades {}, dd {:.2}%, params [{}]",
                    best.net_profit,
                    best.return_pct,
                    best.win_rate * 100.0,
                    best.total_trades,
                    best.max_drawdown * 100.0,
                    format_combo(&best.param_values),
                );
            }
        }
    }

    Ok(())
}

fn format_combo(values: &[Value]) -> String {
    values
        .iter()
        .map(format_value)
        .collect::<Vec<_>>()
        .join(" | ")
}
