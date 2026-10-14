//! Strategy × pair matrix worker.
//!
//! Backtests every curated catalog strategy (`strategy_library::catalog`) on
//! every tracked pair over the same trailing window, with the same fees, and
//! stores the grid as one snapshot. The result is the same for every user, so
//! it is computed once here and served by `GET /api/strategy-matrix`; the
//! "you run a bot on this cell" overlay is resolved by the client.
//!
//! Prices are fresh 1h Binance spot candles (paginated), not the `past_data`
//! CSVs, which stop months behind today. A pair whose fetch fails falls back
//! to `past_data` and is marked `stale` in the snapshot.
//!
//! Replicas: each replica runs this loop, but a replica skips the recompute
//! when the stored snapshot is still younger than the interval, so a fleet of
//! replicas does roughly one recompute per interval.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use chrono::Utc;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;
use scylla::DeserializeRow;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::RwLock;

use crate::brokers::{BrokerType, ExecutionCosts, Kline};
use crate::database::cassandra::CassandraClient;
use crate::research::{
    build_trading_bot, load_klines_from_runner_config, run_strategy_backtest_on_klines,
    HistoricalRunnerConfig,
};
use crate::workers::WorkerContext;

pub const SNAPSHOT_KEY: &str = "v1";
const DEFAULT_INTERVAL_SECS: u64 = 6 * 3600;
const DEFAULT_SYMBOLS: &str =
    "BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,BNBUSDT,DOGEUSDT,ADAUSDT,AVAXUSDT,LINKUSDT,SUIUSDT,LTCUSDT,TRXUSDT";
const WINDOW_DAYS: usize = 180;
const TIMEFRAME: &str = "1h";
const INITIAL_BALANCE: f64 = 10_000.0;
/// Same baseline the featured-leaders worker uses, so the two agree.
const FEE_BPS: f64 = 6.0;
const SLIPPAGE_BPS: f64 = 10.0;
/// In-process cache of the stored snapshot for the read endpoint.
const READ_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Serialize)]
pub struct MatrixCell {
    pub strategy_id: String,
    pub symbol: String,
    pub status: &'static str,
    pub error: Option<String>,
    pub return_pct: Option<f64>,
    pub hold_pct: Option<f64>,
    pub vs_hold_pts: Option<f64>,
    pub sharpe: Option<f64>,
    pub max_drawdown_pct: Option<f64>,
    pub trades: Option<u32>,
    pub win_rate: Option<f64>,
    pub profit_factor: Option<f64>,
}

fn interval_secs() -> u64 {
    std::env::var("STRATEGY_MATRIX_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &u64| *v >= 600)
        .unwrap_or(DEFAULT_INTERVAL_SECS)
}

fn symbols() -> Vec<String> {
    std::env::var("STRATEGY_MATRIX_SYMBOLS")
        .unwrap_or_else(|_| DEFAULT_SYMBOLS.to_string())
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect()
}

pub async fn run_strategy_matrix(context: Arc<WorkerContext>) {
    if std::env::var("STRATEGY_MATRIX_ENABLED").map(|v| v == "false").unwrap_or(false) {
        tracing::info!("strategy_matrix: disabled by STRATEGY_MATRIX_ENABLED=false");
        return;
    }
    let every = interval_secs();
    tracing::info!("strategy_matrix: worker started (interval = {every}s)");
    loop {
        let age = snapshot_age_secs(&context.cassandra).await;
        if age.map(|a| a >= every as i64).unwrap_or(true) {
            let started = Instant::now();
            match recompute(&context.cassandra).await {
                Ok(n) => tracing::info!(
                    "strategy_matrix: stored {n} cells in {:.1}s",
                    started.elapsed().as_secs_f64()
                ),
                Err(e) => tracing::error!("strategy_matrix: recompute failed: {e:?}"),
            }
        }
        tokio::time::sleep(Duration::from_secs(every.min(1800))).await;
    }
}

#[derive(Debug, DeserializeRow)]
struct SnapshotRow {
    computed_at: CqlTimestamp,
    payload: String,
}

async fn snapshot_age_secs(cassandra: &CassandraClient) -> Option<i64> {
    let rows: Vec<SnapshotRow> = cassandra
        .execute_typed(
            "SELECT computed_at, payload FROM strategy_pair_matrix WHERE snapshot = ?",
            (SNAPSHOT_KEY,),
            Consistency::One,
        )
        .await
        .ok()?;
    rows.first()
        .map(|r| (Utc::now().timestamp_millis() - r.computed_at.0) / 1000)
}

static READ_CACHE: OnceLock<RwLock<Option<(Instant, Value)>>> = OnceLock::new();

/// The stored snapshot, `None` until the worker has written one.
pub async fn load_snapshot(cassandra: &CassandraClient) -> Result<Option<Value>> {
    let cache = READ_CACHE.get_or_init(|| RwLock::new(None));
    if let Some((at, v)) = cache.read().await.as_ref() {
        if at.elapsed() < READ_CACHE_TTL {
            return Ok(Some(v.clone()));
        }
    }
    let rows: Vec<SnapshotRow> = cassandra
        .execute_typed(
            "SELECT computed_at, payload FROM strategy_pair_matrix WHERE snapshot = ?",
            (SNAPSHOT_KEY,),
            Consistency::One,
        )
        .await?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let value: Value = serde_json::from_str(&row.payload)?;
    *cache.write().await = Some((Instant::now(), value.clone()));
    Ok(Some(value))
}

/// 1h candles covering the window, fresh from Binance; `past_data` fallback.
async fn window_klines(symbol: &str) -> Result<(Vec<Kline>, bool)> {
    let bars = WINDOW_DAYS * 24;
    match crate::api::backtest::fetch_binance_klines_paginated(
        BrokerType::BinanceSpot,
        symbol,
        TIMEFRAME,
        bars,
    )
    .await
    {
        Ok(k) if k.len() >= bars / 2 => return Ok((k, false)),
        Ok(k) => tracing::warn!("strategy_matrix: {symbol}: only {} fresh bars", k.len()),
        Err(e) => tracing::warn!("strategy_matrix: {symbol}: fresh fetch failed: {e}"),
    }
    let symbol = symbol.to_string();
    let klines = tokio::task::spawn_blocking(move || {
        let config = HistoricalRunnerConfig {
            symbol: symbol.clone(),
            timeframe: TIMEFRAME.to_string(),
            data_timeframe: Some("5m".to_string()),
            max_candles: Some(WINDOW_DAYS * 24),
            data_dir: std::env::var("EPOCHALQUANT_PAST_DATA_DIR")
                .unwrap_or_else(|_| format!("{}/past_data", env!("CARGO_MANIFEST_DIR"))),
            ..Default::default()
        };
        load_klines_from_runner_config(&config)
    })
    .await??;
    if klines.is_empty() {
        return Err(anyhow!("no candles"));
    }
    let start = klines.len().saturating_sub(bars);
    Ok((klines[start..].to_vec(), true))
}

fn run_cell(template: &crate::strategy_library::StrategyTemplate, symbol: &str, klines: &[Kline]) -> MatrixCell {
    let mut cell = MatrixCell {
        strategy_id: template.id.to_string(),
        symbol: symbol.to_string(),
        status: "ok",
        error: None,
        return_pct: None,
        hold_pct: None,
        vs_hold_pts: None,
        sharpe: None,
        max_drawdown_pct: None,
        trades: None,
        win_rate: None,
        profit_factor: None,
    };
    // Same envelope the catalog revalidation uses: the template's exact
    // IndicatorConfig under a minimal bot object.
    let mut bot_map = serde_json::Map::new();
    bot_map.insert("broker".into(), Value::String("binance".into()));
    if let Ok(ic) = serde_json::to_value(&template.config) {
        bot_map.insert("indicator_config".into(), ic);
    }
    let runner = crate::api::backtest::build_runner_config_from_bot_object_pub(
        &bot_map,
        symbol.to_string(),
        TIMEFRAME.to_string(),
        INITIAL_BALANCE,
    );
    let result = build_trading_bot(&runner).and_then(|bot| {
        run_strategy_backtest_on_klines(
            symbol,
            TIMEFRAME,
            klines,
            &bot,
            INITIAL_BALANCE,
            ExecutionCosts::from_bps(FEE_BPS, SLIPPAGE_BPS),
        )
    });
    match result {
        Ok(r) => {
            cell.return_pct = Some(r.return_pct);
            cell.hold_pct = Some(r.buy_hold_return_pct);
            cell.vs_hold_pts = Some(r.alpha_vs_hold_pct);
            cell.sharpe = r.sharpe_ratio;
            cell.max_drawdown_pct = Some(-r.max_drawdown * 100.0);
            cell.trades = Some(r.round_trips);
            cell.win_rate = (r.round_trips > 0).then_some(r.win_rate);
            cell.profit_factor = r.profit_factor;
        }
        Err(e) => {
            cell.status = "error";
            cell.error = Some(e.to_string());
        }
    }
    cell
}

async fn recompute(cassandra: &CassandraClient) -> Result<usize> {
    let templates = crate::strategy_library::catalog();
    let symbols = symbols();
    let mut cells: Vec<MatrixCell> = Vec::new();
    let mut pairs: Vec<Value> = Vec::new();
    for symbol in &symbols {
        let (klines, stale) = match window_klines(symbol).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("strategy_matrix: {symbol}: no data: {e:?}");
                pairs.push(json!({ "symbol": symbol, "status": "no_data" }));
                continue;
            }
        };
        let first = klines.first().map(|k| k.open_time);
        let last = klines.last().map(|k| k.open_time);
        pairs.push(json!({
            "symbol": symbol,
            "status": if stale { "stale" } else { "ok" },
            "bars": klines.len(),
            "from_ms": first,
            "to_ms": last,
        }));
        let symbol = symbol.clone();
        let templates = templates.clone();
        // Backtests are CPU-bound: keep them off the async runtime.
        let mut done = tokio::task::spawn_blocking(move || {
            templates.iter().map(|t| run_cell(t, &symbol, &klines)).collect::<Vec<_>>()
        })
        .await?;
        cells.append(&mut done);
    }

    let strategies: Vec<Value> = templates
        .iter()
        .map(|t| json!({ "id": t.id, "name": t.name, "family": t.family }))
        .collect();
    let computed_at = Utc::now().timestamp_millis();
    let payload = json!({
        "status": "ok",
        "computed_at_ms": computed_at,
        "window_days": WINDOW_DAYS,
        "timeframe": TIMEFRAME,
        "initial_balance": INITIAL_BALANCE,
        "fee_bps": FEE_BPS,
        "slippage_bps": SLIPPAGE_BPS,
        "strategies": strategies,
        "pairs": pairs,
        "cells": cells,
        "methodology": format!(
            "Each catalog strategy is backtested on {TIMEFRAME} Binance spot candles over the last {WINDOW_DAYS} days with \
             {FEE_BPS} bps fees and {SLIPPAGE_BPS} bps slippage per fill, starting from ${INITIAL_BALANCE:.0}. Hold buys at the \
             first close and holds to the last. One window, one pair at a time: a strong cell is a lead to validate, not proof."
        ),
    });
    let n = cells.len();
    cassandra
        .execute_void(
            "INSERT INTO strategy_pair_matrix (snapshot, computed_at, payload) VALUES (?, ?, ?)",
            (SNAPSHOT_KEY, CqlTimestamp(computed_at), payload.to_string()),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("snapshot write failed: {e:?}"))?;
    if let Some(cache) = READ_CACHE.get() {
        *cache.write().await = None;
    }
    Ok(n)
}
