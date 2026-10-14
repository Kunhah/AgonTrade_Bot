//! Bot terminal: one read for the whole fleet, shaped for dense panels.
//!
//! * `GET /api/account/bot-terminal?period=30|90|180` — every bot the caller
//!   owns, each measured over the same window against simply holding its pair,
//!   plus a per-pair table and the 90-day daily return correlation of the
//!   pairs the fleet trades.
//! * `GET /api/strategy-matrix` — every catalog strategy backtested on every
//!   tracked pair (shared; see `workers::strategy_matrix`).
//!
//! Sources, so every number can be traced:
//! * Realized P&L, fills and fees: `trading_history` (~90-day TTL). Days older
//!   than that come from the `bot_daily_performance` rollup, so a 180-day
//!   window still has a complete daily series. Per-trade statistics (win rate,
//!   profit factor, expectancy, hold time) only exist for the fill history,
//!   which `trade_stats_days` reports.
//! * Prices: daily klines from the bot's venue (`market::sources`), falling
//!   back to Binance for venues the market module does not read.
//! * Equity is realized P&L on the capital base (`sizing_equity_cap_usd`, else
//!   peak capital deployed). The open position is marked at the latest close
//!   and reported separately and in `total_return_pct`.

use std::collections::{BTreeMap, HashMap, HashSet};

use axum::{
    extract::{Extension, Query},
    http::StatusCode,
    response::Json,
};
use futures::future::join_all;
use rust_decimal::prelude::ToPrimitive;
use scylla::statement::Consistency;
use scylla::value::{CqlDate, CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::analytics::fleet::{
    annualized_vol_pct, correlation, daily_returns, daily_series, day_floor, drawdown_series,
    hold_relative, hold_return_pct, hold_stats, monthly_vs_hold, open_position, relative_equity,
    series_stats, Closes, Fill, MS_PER_DAY,
};
use crate::analytics::performance::{compute_metrics, peak_deployed_capital, TradePoint};
use crate::api::AppState;
use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::market::sources::{self, Interval, Venue};
use crate::risk::service::RiskService;
use crate::security::auth::Claims;
use crate::trading::trade_recording::is_failed_status;

const HISTORY_LIMIT: i32 = 10_000;
/// `trading_history` default TTL, in days. Older days come from the rollup.
const HISTORY_DAYS: i64 = 90;
/// Daily bars fetched per pair: the longest window plus a month of slack for
/// the entry close and the correlation lookback.
const KLINE_BARS: usize = 220;
const CORRELATION_DAYS: i64 = 90;
/// Equity points emitted per bot for the fleet sparkline / detail chart.
const MAX_SERIES_POINTS: usize = 180;

#[derive(Debug, Deserialize)]
pub struct TerminalQuery {
    pub period: Option<i64>,
}

#[derive(Debug, DeserializeRow)]
struct BotIdRow {
    id: Uuid,
}

#[derive(Debug, DeserializeRow)]
struct FillRow {
    timestamp: CqlTimestamp,
    order_type: String,
    quantity: Option<CqlDecimal>,
    price: Option<CqlDecimal>,
    total_amount: Option<CqlDecimal>,
    profit_loss: Option<CqlDecimal>,
    execution_fee_cost: Option<CqlDecimal>,
    network_cost: Option<CqlDecimal>,
    status: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct RollupRow {
    date: CqlDate,
    daily_profit_loss: Option<CqlDecimal>,
}

#[derive(Debug, DeserializeRow)]
struct DecisionRow {
    timestamp: CqlTimestamp,
    action: Option<String>,
    reason: Option<String>,
}

fn dec(d: &Option<CqlDecimal>) -> Option<f64> {
    d.as_ref()
        .and_then(|d| from_cassandra_decimal(d.clone()).ok())
        .and_then(|d| d.to_f64())
}

fn cql_date_ms(d: CqlDate) -> i64 {
    (d.0 as i64 - (1i64 << 31)) * MS_PER_DAY
}

/// `BTC/USDT`, `btc-usdt`, `BTC_USDT` → `BTCUSDT`.
pub fn canonical_symbol(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_uppercase()
}

/// The market-data venue to price a bot's pair on. Venues the market module
/// does not read are priced on Binance, and the payload says so.
pub fn price_venue(broker: &str) -> (Venue, bool) {
    let b = broker.to_ascii_lowercase();
    for v in Venue::ALL {
        if b.contains(v.as_str()) {
            return (v, true);
        }
    }
    (Venue::Binance, false)
}

/// Strategy label for a bot: its catalog template when stamped, else the
/// engine mode it runs.
fn strategy_of(bot: &crate::models::trading_bot::TradingBot) -> (Option<String>, String) {
    let cfg = bot.indicator_config.as_ref();
    if let Some(id) = cfg.and_then(|c| c.strategy_template_id.clone()) {
        let name = crate::strategy_library::get(&id)
            .map(|t| t.name.to_string())
            .unwrap_or_else(|| id.clone());
        return (Some(id), name);
    }
    let mode = cfg
        .and_then(|c| c.strategy_mode.clone())
        .unwrap_or_else(|| "indicator".to_string());
    let label = match mode.as_str() {
        "mean_reversion" => "Mean reversion",
        "trend_follow" => "Trend following",
        "adaptive" => "Adaptive (ADX regime)",
        _ => "Indicator blend",
    };
    (None, label.to_string())
}

async fn load_fills(app_state: &AppState, bot_id: Uuid) -> (Vec<TradePoint>, Vec<Fill>) {
    let rows: Vec<FillRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT timestamp, order_type, quantity, price, total_amount, profit_loss, execution_fee_cost, network_cost, status FROM trading_history WHERE bot_id = ? LIMIT ?",
            (bot_id, HISTORY_LIMIT),
            Consistency::One,
        )
        .await
        .unwrap_or_default();
    let mut points = Vec::with_capacity(rows.len());
    let mut fills = Vec::with_capacity(rows.len());
    for r in rows {
        if is_failed_status(r.status.as_deref()) {
            continue;
        }
        let is_sell = r.order_type.eq_ignore_ascii_case("sell");
        let qty = dec(&r.quantity).unwrap_or(0.0);
        let price = dec(&r.price).unwrap_or(0.0);
        let notional = dec(&r.total_amount).unwrap_or(qty * price);
        points.push(TradePoint {
            timestamp_ms: r.timestamp.0,
            realized_pnl: dec(&r.profit_loss).unwrap_or(0.0),
            notional,
            fees: dec(&r.execution_fee_cost).unwrap_or(0.0) + dec(&r.network_cost).unwrap_or(0.0),
            is_sell,
        });
        fills.push(Fill {
            timestamp_ms: r.timestamp.0,
            is_sell,
            quantity: qty,
            price,
        });
    }
    (points, fills)
}

async fn load_rollup(app_state: &AppState, bot_id: Uuid) -> BTreeMap<i64, f64> {
    let rows: Vec<RollupRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT date, daily_profit_loss FROM bot_daily_performance WHERE bot_id = ? LIMIT 400",
            (bot_id,),
            Consistency::One,
        )
        .await
        .unwrap_or_default();
    rows.into_iter()
        .map(|r| (cql_date_ms(r.date), dec(&r.daily_profit_loss).unwrap_or(0.0)))
        .collect()
}

async fn load_last_decision(app_state: &AppState, bot_id: Uuid) -> Option<Value> {
    let rows: Vec<DecisionRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT timestamp, action, reason FROM bot_decision_log WHERE bot_id = ? LIMIT 1",
            (bot_id,),
            Consistency::One,
        )
        .await
        .ok()?;
    rows.into_iter().next().map(|r| {
        json!({
            "at_ms": r.timestamp.0,
            "action": r.action.unwrap_or_default(),
            "reason": r.reason.unwrap_or_default(),
        })
    })
}

/// Newest walk-forward or research-report verdict, with per-segment pass/fail.
async fn load_validation(app_state: &AppState, user_id: Uuid, bot_id: Uuid) -> Value {
    let runs = crate::api::strategies::list_validation_runs(&app_state.cassandra, user_id, "bot", bot_id)
        .await
        .unwrap_or_default();
    let Some(run) = runs
        .into_iter()
        .find(|r| r.kind == "walk_forward" || r.kind == "research_report")
    else {
        return json!({ "status": "none" });
    };
    let wf = if run.kind == "research_report" {
        run.report.get("validation").cloned().unwrap_or(Value::Null)
    } else {
        run.report.clone()
    };
    let segments: Vec<bool> = wf
        .get("segments")
        .and_then(|s| s.as_array())
        .map(|a| {
            a.iter()
                .map(|s| s.get("return_pct").and_then(|v| v.as_f64()).unwrap_or(0.0) > 0.0)
                .collect()
        })
        .unwrap_or_default();
    let status = match run.verdict.as_str() {
        "Validated" | "APPROVED" => "pass",
        "Promising" | "NEEDS_MORE_DATA" => "partial",
        _ => "fail",
    };
    json!({
        "status": status,
        "verdict": run.verdict,
        "kind": run.kind,
        "run_at": run.created_at.to_rfc3339(),
        "segments": segments,
        "positive_pct": wf.get("positive_pct"),
        "mean_alpha_pct": wf.get("mean_alpha_pct"),
        "robustness_score": wf.get("robustness_score"),
        "worst_drawdown_pct": wf.get("worst_drawdown_pct"),
        "monte_carlo_p05": run.report.pointer("/monte_carlo/final_balance_p05"),
    })
}

fn downsample(v: &[f64], max: usize) -> Vec<f64> {
    if v.len() <= max || max < 2 {
        return v.to_vec();
    }
    let step = (v.len() - 1) as f64 / (max - 1) as f64;
    (0..max).map(|i| v[((i as f64 * step).round() as usize).min(v.len() - 1)]).collect()
}

async fn load_closes(venue: Venue, symbol: &str) -> Option<Closes> {
    let candles = sources::klines(venue, symbol, Interval::OneDay, KLINE_BARS).await.ok()?;
    let closes: Closes = candles
        .into_iter()
        .filter(|c| c.close > 0.0)
        .map(|c| (day_floor(c.open_time), c.close))
        .collect();
    (!closes.is_empty()).then_some(closes)
}

/// `GET /api/account/bot-terminal`
pub async fn get_bot_terminal(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<TerminalQuery>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let period = match q.period.unwrap_or(90) {
        p if p <= 30 => 30,
        p if p <= 90 => 90,
        _ => 180,
    };

    let ids: Vec<BotIdRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT id FROM trading_bots WHERE user_id = ? ALLOW FILTERING",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, %user_id, "bot terminal: bot list query failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let bots: Vec<_> = join_all(
        ids.iter()
            .map(|r| crate::api::trading_bots::load_bot_by_id(&app_state, r.id)),
    )
    .await
    .into_iter()
    .filter_map(Result::ok)
    .filter(|b| b.user_id == user_id)
    .collect();

    // One daily kline fetch per distinct (venue, pair).
    let mut pair_keys: Vec<(Venue, String)> = Vec::new();
    for b in &bots {
        let key = (price_venue(&b.broker).0, canonical_symbol(&b.symbol));
        if !pair_keys.contains(&key) {
            pair_keys.push(key);
        }
    }
    let closes: HashMap<(Venue, String), Closes> = join_all(pair_keys.iter().map(|(v, s)| {
        let (v, s) = (*v, s.clone());
        async move { load_closes(v, &s).await.map(|c| ((v, s), c)) }
    }))
    .await
    .into_iter()
    .flatten()
    .collect();

    let now_ms = chrono::Utc::now().timestamp_millis();
    let today = day_floor(now_ms);
    let start_day = today - (period - 1) * MS_PER_DAY;
    let history_cutoff = today - (HISTORY_DAYS - 1) * MS_PER_DAY;
    let risk = RiskService::new(app_state.cassandra.clone());

    let rows = join_all(bots.iter().map(|bot| {
        let app_state = &app_state;
        let risk = &risk;
        let closes = &closes;
        async move {
            let (points, fills) = load_fills(app_state, bot.id).await;
            let (rollup, decision, validation, risk_usage) = tokio::join!(
                load_rollup(app_state, bot.id),
                load_last_decision(app_state, bot.id),
                load_validation(app_state, user_id, bot.id),
                risk.bot_risk_usage(user_id, bot.id),
            );

            let symbol = canonical_symbol(&bot.symbol);
            let (venue, venue_native) = price_venue(&bot.broker);
            let pair_closes = closes.get(&(venue, symbol.clone()));

            let allocation = bot
                .indicator_config
                .as_ref()
                .and_then(|c| c.sizing_equity_cap_usd)
                .and_then(|d| d.to_f64())
                .filter(|a| *a > 0.0);
            let capital_base = allocation.or_else(|| peak_deployed_capital(&points)).unwrap_or(0.0);

            // Realized P&L per day: fill history inside its TTL, rollup before it.
            let mut daily: BTreeMap<i64, f64> = BTreeMap::new();
            for p in points.iter().filter(|p| p.is_sell) {
                *daily.entry(day_floor(p.timestamp_ms)).or_default() += p.realized_pnl;
            }
            for (day, pnl) in rollup.range(..history_cutoff) {
                daily.insert(*day, *pnl);
            }
            let created_day = day_floor(bot.created_at.timestamp_millis());
            let daily_pnl = daily_series(&daily, start_day, period as usize);
            let stats = series_stats(&daily_pnl, capital_base);
            let equity = relative_equity(&daily_pnl, capital_base);
            let drawdown = drawdown_series(&equity);
            let realized: f64 = daily_pnl.iter().sum();

            let window_points: Vec<TradePoint> =
                points.iter().copied().filter(|p| p.timestamp_ms >= start_day).collect();
            let trade_metrics = compute_metrics(&window_points, Some(capital_base).filter(|b| *b > 0.0));
            let holding = hold_stats(&fills, start_day.max(created_day), now_ms);
            let position = open_position(&fills);
            let mark = pair_closes.and_then(|c| c.values().next_back().copied());
            let unrealized = mark.and_then(|m| position.unrealized(m));

            let hold_pct = pair_closes.and_then(|c| hold_return_pct(c, start_day.max(created_day)));
            let hold_series = pair_closes
                .map(|c| hold_relative(c, start_day, period as usize))
                .unwrap_or_default();
            let total_return_pct = (capital_base > 0.0)
                .then(|| (realized + unrealized.unwrap_or(0.0)) / capital_base * 100.0);
            let monthly = pair_closes
                .map(|c| monthly_vs_hold(&daily_pnl, start_day, capital_base, c, created_day))
                .unwrap_or_default();
            let (template_id, strategy_name) = strategy_of(bot);

            json!({
                "bot_id": bot.id,
                "name": bot.name,
                "symbol": symbol,
                "broker": bot.broker,
                "price_venue": venue.as_str(),
                "price_venue_native": venue_native,
                "timeframe": bot.timeframe,
                "leverage": bot.leverage.unwrap_or(1),
                "strategy_template_id": template_id,
                "strategy_name": strategy_name,
                "mode": if bot.simulation_mode { "paper" } else { "live" },
                "is_active": bot.is_active,
                "created_at_ms": bot.created_at.timestamp_millis(),
                "capital_base": (capital_base > 0.0).then_some(capital_base),
                "capital_base_source": if allocation.is_some() { "allocation" } else { "peak_deployed" },
                "realized_pnl": realized,
                "return_pct": stats.return_pct,
                "total_return_pct": total_return_pct,
                "hold_return_pct": hold_pct,
                "vs_hold_pts": total_return_pct.zip(hold_pct).map(|(r, h)| r - h),
                "sharpe": stats.sharpe,
                "sortino": stats.sortino,
                "max_drawdown_pct": stats.max_drawdown_pct,
                "current_drawdown_pct": stats.current_drawdown_pct,
                "trade_stats_days": period.min(HISTORY_DAYS),
                "trades": trade_metrics.closed_trades,
                "fills": trade_metrics.total_fills,
                "win_rate": (trade_metrics.closed_trades > 0).then_some(trade_metrics.win_rate),
                "profit_factor": trade_metrics.profit_factor,
                "expectancy": (trade_metrics.closed_trades > 0).then_some(trade_metrics.expectancy),
                "fees": trade_metrics.total_fees,
                "avg_hold_days": holding.avg_hold_days,
                "time_in_market_pct": holding.time_in_market_pct,
                "position": {
                    "open": position.is_open(),
                    "quantity": position.quantity,
                    "avg_entry": position.avg_entry,
                    "mark": mark,
                    "notional": mark.map(|m| position.quantity * m),
                    "unrealized_pnl": unrealized,
                },
                "equity": downsample(&equity, MAX_SERIES_POINTS),
                "hold_equity": downsample(&hold_series, MAX_SERIES_POINTS),
                "drawdown": downsample(&drawdown, MAX_SERIES_POINTS),
                "monthly": monthly,
                "validation": validation,
                "risk": risk_usage.ok(),
                "last_decision": decision,
            })
        }
    }))
    .await;

    // Pair table + correlation over the pairs the fleet trades.
    let corr_from = today - CORRELATION_DAYS * MS_PER_DAY;
    let mut seen = HashSet::new();
    let pair_list: Vec<&(Venue, String)> = pair_keys.iter().filter(|k| seen.insert(k.1.clone())).collect();
    let returns: Vec<(String, Vec<(i64, f64)>)> = pair_list
        .iter()
        .filter_map(|k| closes.get(*k).map(|c| (k.1.clone(), daily_returns(c, corr_from))))
        .collect();
    let pairs: Vec<Value> = pair_list
        .iter()
        .map(|k| {
            let c = closes.get(*k);
            let fleet: Vec<&Value> = rows.iter().filter(|r| r["symbol"] == k.1.as_str()).collect();
            let exposure: f64 = fleet.iter().filter_map(|r| r["position"]["notional"].as_f64()).sum();
            let pnl: f64 = fleet.iter().filter_map(|r| r["realized_pnl"].as_f64()).sum();
            json!({
                "symbol": k.1,
                "venue": k.0.as_str(),
                "last": c.and_then(|c| c.values().next_back().copied()),
                "change_pct": c.and_then(|c| hold_return_pct(c, start_day)),
                "vol_pct": c.and_then(|c| annualized_vol_pct(&daily_returns(c, start_day))),
                "closes": c.map(|c| c.range(start_day..).map(|(_, v)| *v).collect::<Vec<f64>>()),
                "bots_live": fleet.iter().filter(|r| r["mode"] == "live").count(),
                "bots_paper": fleet.iter().filter(|r| r["mode"] == "paper").count(),
                "exposure": exposure,
                "realized_pnl": pnl,
            })
        })
        .collect();
    let matrix: Vec<Vec<Option<f64>>> = returns
        .iter()
        .map(|(_, a)| returns.iter().map(|(_, b)| correlation(a, b)).collect())
        .collect();

    Ok(Json(json!({
        "period_days": period,
        "as_of_ms": now_ms,
        "start_day_ms": start_day,
        "bots": rows,
        "pairs": pairs,
        "correlation": {
            "days": CORRELATION_DAYS,
            "symbols": returns.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
            "matrix": matrix,
        },
        "methodology": "Bot equity is realized P&L on the capital base (the bot's allocation, else the most capital it had deployed at once). The open position is marked at the latest daily close and added in total return. Hold buys the pair at the close before the window (or the bot's first day) and holds to the latest close. Per-trade statistics cover the fill history, which is kept for 90 days; daily P&L older than that comes from the daily rollup.",
    })))
}

/// `GET /api/strategy-matrix` — the latest shared strategy × pair snapshot.
pub async fn get_strategy_matrix(
    Extension(app_state): Extension<AppState>,
) -> Result<Json<Value>, StatusCode> {
    match crate::workers::strategy_matrix::load_snapshot(&app_state.cassandra).await {
        Ok(Some(v)) => Ok(Json(v)),
        Ok(None) => Ok(Json(json!({ "status": "pending", "cells": [] }))),
        Err(e) => {
            tracing::error!(error = ?e, "strategy matrix: snapshot read failed");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_are_canonicalized() {
        assert_eq!(canonical_symbol("btc/usdt"), "BTCUSDT");
        assert_eq!(canonical_symbol("ETH-USDT"), "ETHUSDT");
        assert_eq!(canonical_symbol("SOL_USDT"), "SOLUSDT");
    }

    #[test]
    fn unknown_brokers_price_on_binance() {
        assert_eq!(price_venue("bybit_futures"), (Venue::Bybit, true));
        assert_eq!(price_venue("Kraken"), (Venue::Binance, false));
    }
}
