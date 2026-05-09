//! One-shot tool to re-run every stored backtest + Monte Carlo simulation with
//! the per-broker fee schedule introduced alongside this binary.
//!
//! Each historical row was originally computed with a flat (broker_fee_bps,
//! slippage_bps) pair; the new model also charges on-chain gas (per chain) and
//! perp funding (per day). Running this once re-stamps every stored row with
//! the new numbers so dashboards and downstream reports stop showing
//! optimistic legacy figures.
//!
//! Usage:
//!   cargo run --bin rerun_with_new_fees -- \
//!       [--backtests-only | --monte-carlo-only] \
//!       [--limit N]      \
//!       [--dry-run]
//!
//! Reads connection details from the same env vars the API uses
//! (CASSANDRA_NODES, CASSANDRA_KEYSPACE).

use std::env;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use rust_decimal::Decimal;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use scylla::value::CqlDecimal;
use serde_json::Value;
use uuid::Uuid;
#[allow(unused_imports)]
use std::str::FromStr;

use epochalquant::brokers::traits::{BrokerType, ContractType};
use epochalquant::brokers::{
    BrokerFactory, ExecutionCosts, baseline_schedule,
    factory::BrokerConfig,
    fee_schedules::{parse_broker_type, parse_contract_type, resolve_gas_cost_quote},
};
use epochalquant::database::cassandra::CassandraClient;
use epochalquant::database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal};
use epochalquant::research::{infer_days_per_step, run_monte_carlo_on_klines, MonteCarloConfig};

#[derive(Debug, DeserializeRow)]
struct BacktestRow {
    user_id: Uuid,
    bot_id: Uuid,
    backtest_id: Uuid,
    initial_balance: CqlDecimal,
    parameters: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct MonteCarloRow {
    user_id: Uuid,
    bot_id: Uuid,
    simulation_id: Uuid,
    iterations: i32,
    initial_balance: CqlDecimal,
    parameters: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct BotBrokerRow {
    broker: String,
    margin_type: Option<String>,
}

#[derive(Default)]
struct Options {
    backtests_only: bool,
    monte_carlo_only: bool,
    limit: Option<usize>,
    dry_run: bool,
}

fn parse_args() -> Options {
    let mut opts = Options::default();
    let mut iter = env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--backtests-only" => opts.backtests_only = true,
            "--monte-carlo-only" => opts.monte_carlo_only = true,
            "--dry-run" => opts.dry_run = true,
            "--limit" => {
                if let Some(value) = iter.next() {
                    opts.limit = value.parse().ok();
                }
            }
            "--help" | "-h" => {
                println!(
                    "Usage: rerun_with_new_fees [--backtests-only | --monte-carlo-only] [--limit N] [--dry-run]"
                );
                std::process::exit(0);
            }
            other => eprintln!("warning: ignoring unknown flag {}", other),
        }
    }
    opts
}

#[tokio::main]
async fn main() -> Result<()> {
    let opts = parse_args();
    let cassandra = connect_cassandra().await?;

    if !opts.monte_carlo_only {
        rerun_backtests(&cassandra, &opts)
            .await
            .context("re-running backtests failed")?;
    }
    if !opts.backtests_only {
        rerun_monte_carlo(&cassandra, &opts)
            .await
            .context("re-running monte carlo simulations failed")?;
    }
    Ok(())
}

async fn connect_cassandra() -> Result<Arc<CassandraClient>> {
    let nodes = env::var("CASSANDRA_NODES")
        .unwrap_or_else(|_| "127.0.0.1:9042".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    let keyspace = env::var("CASSANDRA_KEYSPACE").unwrap_or_else(|_| "epochalquant".to_string());
    let client = CassandraClient::new(nodes, &keyspace).await?;
    Ok(Arc::new(client))
}

async fn load_bot_broker(cassandra: &CassandraClient, bot_id: Uuid) -> Option<BotBrokerRow> {
    let rows: Vec<BotBrokerRow> = cassandra
        .execute_typed(
            "SELECT broker, margin_type FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::One,
        )
        .await
        .ok()?;
    rows.into_iter().next()
}

fn json_get_f64(value: &Value, key: &str) -> Option<f64> {
    value.get(key).and_then(Value::as_f64)
}
fn json_get_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// Resolve costs from a stored backtest/MC row. Order of precedence:
/// 1. Parameters JSON if it had explicit broker_fee_bps / slippage_bps / gas / funding
/// 2. Bot broker row → per-broker schedule
/// 3. Hardcoded BinanceSpot fallback
fn costs_from_parameters(
    parameters: &Value,
    bot_broker: Option<&BotBrokerRow>,
) -> ExecutionCosts {
    let broker_str = json_get_str(parameters, "broker_type")
        .or_else(|| {
            parameters
                .get("bot")
                .and_then(|b| b.get("broker"))
                .and_then(Value::as_str)
        })
        .or_else(|| bot_broker.map(|b| b.broker.as_str()))
        .unwrap_or("binance_spot");
    let broker = parse_broker_type(broker_str).unwrap_or(BrokerType::BinanceSpot);
    let contract = parse_contract_type(json_get_str(parameters, "contract_type"))
        .pipe(|c| match c {
            ContractType::Spot if matches!(
                broker,
                BrokerType::BinanceFutures | BrokerType::KrakenFutures | BrokerType::GmxV2
            ) =>
            {
                ContractType::LinearPerpetual
            }
            other => other,
        });
    let chain_hint = json_get_str(parameters, "chain");
    let mut schedule = baseline_schedule(broker, contract);
    if matches!(
        broker,
        BrokerType::PancakeSwap
            | BrokerType::SushiSwap
            | BrokerType::OnChain
            | BrokerType::GmxV2
    ) {
        schedule.gas_cost_quote = resolve_gas_cost_quote(broker, chain_hint);
    }
    ExecutionCosts::resolve(
        schedule,
        json_get_f64(parameters, "broker_fee_bps")
            .or_else(|| json_get_f64(parameters, "fee_bps")),
        json_get_f64(parameters, "slippage_bps"),
        json_get_f64(parameters, "gas_cost_quote"),
        json_get_f64(parameters, "funding_bps_per_day"),
    )
}

trait Pipe: Sized {
    fn pipe<R>(self, f: impl FnOnce(Self) -> R) -> R {
        f(self)
    }
}
impl<T> Pipe for T {}

async fn rerun_backtests(cassandra: &CassandraClient, opts: &Options) -> Result<()> {
    let rows: Vec<BacktestRow> = cassandra
        .execute_typed(
            "SELECT user_id, bot_id, backtest_id, initial_balance, parameters \
             FROM backtest_results ALLOW FILTERING",
            (),
            Consistency::One,
        )
        .await
        .context("query backtest_results")?;

    println!("backtest_results rows: {}", rows.len());
    let mut updated = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;

    for (idx, row) in rows.into_iter().enumerate() {
        if let Some(limit) = opts.limit {
            if idx >= limit {
                break;
            }
        }
        let parameters: Value = row
            .parameters
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .ok()
            .flatten()
            .unwrap_or(Value::Null);

        let bot_broker = load_bot_broker(cassandra, row.bot_id).await;
        let costs = costs_from_parameters(&parameters, bot_broker.as_ref());

        let symbol = json_get_str(&parameters, "symbol").unwrap_or("BTCUSDT").to_string();
        let interval = json_get_str(&parameters, "interval")
            .or_else(|| json_get_str(&parameters, "timeframe"))
            .unwrap_or("1h")
            .to_string();
        let limit = parameters
            .get("limit")
            .and_then(Value::as_u64)
            .or_else(|| parameters.get("max_candles").and_then(Value::as_u64))
            .map(|v| v.min(1000) as u32)
            .unwrap_or(1000);

        let initial_balance = match from_cassandra_decimal(row.initial_balance.clone())
            .ok()
            .and_then(|d| d.to_f64())
        {
            Some(v) if v > 0.0 => v,
            _ => {
                skipped += 1;
                continue;
            }
        };

        let broker_str = json_get_str(&parameters, "broker_type")
            .or_else(|| {
                parameters
                    .get("bot")
                    .and_then(|b| b.get("broker"))
                    .and_then(Value::as_str)
            })
            .or_else(|| bot_broker.as_ref().map(|b| b.broker.as_str()))
            .unwrap_or("binance_spot")
            .to_string();
        let broker_type = parse_broker_type(&broker_str).unwrap_or(BrokerType::BinanceSpot);
        let broker = match BrokerFactory::create_broker(BrokerConfig {
            broker_type,
            api_key: "public_data".to_string(),
            secret_key: "public_data".to_string(),
            passphrase: Some("public_data".to_string()),
            is_testnet: false,
            gmx_chain_id: None,
            onchain: None,
        }) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("backtest {}: broker init failed: {}", row.backtest_id, e);
                failed += 1;
                continue;
            }
        };

        let klines = match tokio::time::timeout(
            Duration::from_secs(30),
            broker.get_klines(&symbol, &interval, Some(limit)),
        )
        .await
        {
            Ok(Ok(k)) => k,
            Ok(Err(e)) => {
                eprintln!("backtest {}: kline fetch failed: {}", row.backtest_id, e);
                failed += 1;
                continue;
            }
            Err(_) => {
                eprintln!("backtest {}: kline fetch timed out", row.backtest_id);
                failed += 1;
                continue;
            }
        };

        let short_window = parameters
            .get("short_window")
            .and_then(Value::as_u64)
            .map(|v| v.max(2).min(200) as usize)
            .unwrap_or(10);
        let long_window = parameters
            .get("long_window")
            .and_then(Value::as_u64)
            .map(|v| v.max(3).min(400) as usize)
            .unwrap_or(30);
        if short_window >= long_window || klines.len() < long_window + 2 {
            skipped += 1;
            continue;
        }

        let report = match epochalquant::research::run_backtest_on_klines(
            &symbol,
            &interval,
            &klines,
            epochalquant::research::BacktestConfig {
                initial_balance,
                short_window,
                long_window,
                broker_fee_bps: costs.rate * 10_000.0,
                slippage_bps: 0.0,
                gas_cost_quote: costs.gas_cost_quote,
                funding_bps_per_day: costs.funding_bps_per_day,
            },
        ) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("backtest {}: rerun failed: {}", row.backtest_id, e);
                failed += 1;
                continue;
            }
        };

        let win_rate = if report.total_trades > 0 {
            report.winning_trades as f64 / report.total_trades as f64
        } else {
            0.0
        };

        if opts.dry_run {
            println!(
                "[dry-run] backtest {} bot={} broker={} new_final={:.2} new_pnl={:.2}",
                row.backtest_id, row.bot_id, broker_str, report.final_balance, report.profit_loss
            );
            updated += 1;
            continue;
        }

        let update = "UPDATE backtest_results SET \
                final_balance = ?, total_trades = ?, winning_trades = ?, losing_trades = ?, \
                win_rate = ?, profit_loss = ?, max_drawdown = ?, sharpe_ratio = ? \
              WHERE user_id = ? AND bot_id = ? AND backtest_id = ?";
        let final_dec = decimal_for_cassandra(report.final_balance)?;
        let win_rate_dec = decimal_for_cassandra(win_rate)?;
        let pnl_dec = decimal_for_cassandra(report.profit_loss)?;
        let dd_dec = decimal_for_cassandra(report.max_drawdown)?;
        let sharpe_dec = report.sharpe_ratio.map(decimal_for_cassandra).transpose()?;

        cassandra
            .execute_void(
                update,
                (
                    final_dec,
                    report.total_trades as i32,
                    report.winning_trades as i32,
                    report.losing_trades as i32,
                    win_rate_dec,
                    pnl_dec,
                    dd_dec,
                    sharpe_dec,
                    row.user_id,
                    row.bot_id,
                    row.backtest_id,
                ),
                Consistency::Quorum,
            )
            .await
            .with_context(|| format!("UPDATE backtest_results {}", row.backtest_id))?;
        updated += 1;
    }

    println!(
        "backtests: updated={} skipped={} failed={}",
        updated, skipped, failed
    );
    Ok(())
}

async fn rerun_monte_carlo(cassandra: &CassandraClient, opts: &Options) -> Result<()> {
    let rows: Vec<MonteCarloRow> = cassandra
        .execute_typed(
            "SELECT user_id, bot_id, simulation_id, iterations, initial_balance, parameters \
             FROM monte_carlo_simulations ALLOW FILTERING",
            (),
            Consistency::One,
        )
        .await
        .context("query monte_carlo_simulations")?;

    println!("monte_carlo_simulations rows: {}", rows.len());
    let mut updated = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;

    for (idx, row) in rows.into_iter().enumerate() {
        if let Some(limit) = opts.limit {
            if idx >= limit {
                break;
            }
        }
        let parameters: Value = row
            .parameters
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .ok()
            .flatten()
            .unwrap_or(Value::Null);
        let bot_broker = load_bot_broker(cassandra, row.bot_id).await;
        let costs = costs_from_parameters(&parameters, bot_broker.as_ref());

        let symbol = json_get_str(&parameters, "symbol").unwrap_or("BTCUSDT").to_string();
        let interval = json_get_str(&parameters, "interval")
            .or_else(|| json_get_str(&parameters, "timeframe"))
            .unwrap_or("1d")
            .to_string();
        let limit = parameters
            .get("limit")
            .and_then(Value::as_u64)
            .or_else(|| parameters.get("max_candles").and_then(Value::as_u64))
            .map(|v| v.min(1000) as u32)
            .unwrap_or(500);

        let initial_balance = match from_cassandra_decimal(row.initial_balance.clone())
            .ok()
            .and_then(|d| d.to_f64())
        {
            Some(v) if v > 0.0 => v,
            _ => {
                skipped += 1;
                continue;
            }
        };

        let broker_str = json_get_str(&parameters, "broker_type")
            .or_else(|| {
                parameters
                    .get("bot")
                    .and_then(|b| b.get("broker"))
                    .and_then(Value::as_str)
            })
            .or_else(|| bot_broker.as_ref().map(|b| b.broker.as_str()))
            .unwrap_or("binance_spot")
            .to_string();
        let broker_type = parse_broker_type(&broker_str).unwrap_or(BrokerType::BinanceSpot);
        let broker = match BrokerFactory::create_broker(BrokerConfig {
            broker_type,
            api_key: "public_data".to_string(),
            secret_key: "public_data".to_string(),
            passphrase: Some("public_data".to_string()),
            is_testnet: false,
            gmx_chain_id: None,
            onchain: None,
        }) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("monte_carlo {}: broker init failed: {}", row.simulation_id, e);
                failed += 1;
                continue;
            }
        };
        let klines = match tokio::time::timeout(
            Duration::from_secs(30),
            broker.get_klines(&symbol, &interval, Some(limit)),
        )
        .await
        {
            Ok(Ok(k)) => k,
            Ok(Err(e)) => {
                eprintln!("monte_carlo {}: klines failed: {}", row.simulation_id, e);
                failed += 1;
                continue;
            }
            Err(_) => {
                eprintln!("monte_carlo {}: klines timed out", row.simulation_id);
                failed += 1;
                continue;
            }
        };

        let horizon_steps = parameters
            .get("horizon_steps")
            .and_then(Value::as_u64)
            .map(|v| v.max(2).min(2_000) as usize)
            .unwrap_or(252);
        let trades_per_step = parameters
            .get("trades_per_step")
            .and_then(Value::as_f64)
            .unwrap_or(1.0)
            .clamp(0.0, 100.0);
        let mu = parameters.get("mu").and_then(Value::as_f64);
        let sigma = parameters.get("sigma").and_then(Value::as_f64);
        let days_per_step = parameters
            .get("days_per_step")
            .and_then(Value::as_f64)
            .unwrap_or_else(|| infer_days_per_step(&interval));

        let report = match run_monte_carlo_on_klines(
            &symbol,
            &interval,
            &klines,
            MonteCarloConfig {
                initial_balance,
                iterations: row.iterations.max(1) as usize,
                horizon_steps,
                broker_fee_bps: costs.rate * 10_000.0,
                slippage_bps: 0.0,
                trades_per_step,
                mu,
                sigma,
                gas_cost_quote: costs.gas_cost_quote,
                funding_bps_per_day: costs.funding_bps_per_day,
                days_per_step,
            },
        ) {
            Ok(r) => r,
            Err(e) => {
                eprintln!(
                    "monte_carlo {}: rerun failed: {}",
                    row.simulation_id, e
                );
                failed += 1;
                continue;
            }
        };

        if opts.dry_run {
            println!(
                "[dry-run] mc {} bot={} broker={} new_avg={:.2} new_p05={:.2} dd={:.4}",
                row.simulation_id,
                row.bot_id,
                broker_str,
                report.final_balance_avg,
                report.final_balance_p05,
                report.max_drawdown
            );
            updated += 1;
            continue;
        }

        let update = "UPDATE monte_carlo_simulations SET \
                final_balance_avg = ?, final_balance_std = ?, max_drawdown = ?, \
                win_rate = ?, sharpe_ratio = ? \
              WHERE user_id = ? AND bot_id = ? AND simulation_id = ?";
        let avg_dec = decimal_for_cassandra(report.final_balance_avg)?;
        let std_dec = decimal_for_cassandra(report.final_balance_std)?;
        let dd_dec = decimal_for_cassandra(report.max_drawdown)?;
        let win_dec = decimal_for_cassandra(report.win_rate)?;
        let sharpe_dec = report.sharpe_ratio.map(decimal_for_cassandra).transpose()?;

        cassandra
            .execute_void(
                update,
                (
                    avg_dec,
                    std_dec,
                    dd_dec,
                    win_dec,
                    sharpe_dec,
                    row.user_id,
                    row.bot_id,
                    row.simulation_id,
                ),
                Consistency::Quorum,
            )
            .await
            .with_context(|| {
                format!("UPDATE monte_carlo_simulations {}", row.simulation_id)
            })?;
        updated += 1;
    }

    println!(
        "monte_carlo: updated={} skipped={} failed={}",
        updated, skipped, failed
    );
    Ok(())
}

fn decimal_for_cassandra(value: f64) -> Result<CqlDecimal> {
    let d = Decimal::from_f64(value)
        .ok_or_else(|| anyhow!("non-finite value cannot be stored in Cassandra Decimal"))?;
    to_cassandra_decimal(&d).map_err(|e| anyhow!("decimal conversion failed: {}", e))
}

