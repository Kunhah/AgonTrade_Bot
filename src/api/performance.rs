//! Performance / PnL analytics endpoints.
//!
//! Two read-only handlers built on the pure [`crate::analytics::performance`]
//! engine:
//!
//! * `GET /api/bots/{id}/metrics` — rich per-bot metrics (PnL, win rate,
//!   profit factor, drawdown, Sharpe/Sortino, monthly & annual returns)
//!   computed from `trading_history`, plus the all-time `lifetime` totals from
//!   `bot_performance_counters` / `bot_performance_metrics` (which outlive the
//!   90-day `trading_history` TTL).
//! * `GET /api/account/performance` — the same metrics aggregated across every
//!   bot the caller owns, with a per-bot breakdown and durable month-by-month
//!   history merged in from `user_monthly_analytics`.
//!
//! FAILED `trading_history` rows are skipped here exactly as every other
//! analytics reader does (`trade_recording::is_failed_status`): a rejected
//! attempt is not a trade and must never move PnL or win-rate.

use axum::{
    extract::{Extension, Path},
    http::StatusCode,
    response::Json,
};
use rust_decimal::prelude::ToPrimitive;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use serde_json::json;
use uuid::Uuid;

use crate::database::cassandra_helpers::from_cassandra_decimal;

use crate::analytics::performance::{
    aggregate_metrics, compute_metrics, merge_durable_history, PerformanceMetrics, PeriodReturn,
    TradePoint,
};
use crate::analytics::timeseries::{
    best_worst_dow, best_worst_hour, day_of_week, equity_curve, hour_dow_matrix, hour_of_day,
    volume_series, DowBucket, HeatBucket, HourBucket,
};
use crate::api::AppState;
use crate::security::auth::{Claims, InternalAdminAccess};
use crate::trading::trade_recording::is_failed_status;

/// Max `trading_history` rows pulled per bot for the live window. The table is
/// TTL'd to ~90 days, so this comfortably covers the live window for all but
/// the most hyperactive bots; older history comes from the durable rollups.
const HISTORY_LIMIT: i32 = 10_000;

/// One `trading_history` row. The CQL `timestamp` column decodes to
/// [`CqlTimestamp`] and the `decimal` columns to [`CqlDecimal`] — the types the
/// writer (`trade_recording`) emits; reading them as `i64`/`String` fails the
/// scylla 1.x row type-check.
#[derive(Debug, DeserializeRow)]
struct HistoryRow {
    timestamp: CqlTimestamp,
    order_type: String,
    total_amount: CqlDecimal,
    profit_loss: CqlDecimal,
    execution_fee_cost: Option<CqlDecimal>,
    network_cost: Option<CqlDecimal>,
    status: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct CountersRow {
    total_trades: i64,
    winning_trades: i64,
}

#[derive(Debug, DeserializeRow)]
struct MetricsRow {
    total_profit_loss: f64,
    max_profit: f64,
    max_loss: f64,
}

#[derive(Debug, DeserializeRow)]
struct BotInfoRow {
    user_id: Uuid,
    name: String,
    symbol: String,
    is_active: bool,
    simulation_mode: bool,
    created_at: CqlTimestamp,
}

#[derive(Debug, DeserializeRow)]
struct UserBotRow {
    id: Uuid,
    name: String,
    symbol: String,
    is_active: bool,
    simulation_mode: bool,
}

#[derive(Debug, DeserializeRow)]
struct MonthlyAnalyticsRow {
    month: CqlTimestamp,
    net_profit_loss: Option<CqlDecimal>,
    total_trades: Option<i32>,
}

/// CQL `decimal` → `f64`, defaulting to `0.0` on any decode/overflow issue.
fn dec_to_f64(d: &CqlDecimal) -> f64 {
    from_cassandra_decimal(d.clone())
        .ok()
        .and_then(|x| x.to_f64())
        .unwrap_or(0.0)
}

/// All-time totals from the never-TTL'd counter/metric tables, as a JSON blob.
async fn load_lifetime(app_state: &AppState, bot_id: Uuid) -> serde_json::Value {
    let counters: Vec<CountersRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT total_trades, winning_trades FROM bot_performance_counters WHERE bot_id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .unwrap_or_default();
    let (total_trades, winning_trades) = counters
        .first()
        .map(|c| (c.total_trades, c.winning_trades))
        .unwrap_or((0, 0));

    let metrics: Vec<MetricsRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT total_profit_loss, max_profit, max_loss FROM bot_performance_metrics WHERE bot_id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .unwrap_or_default();
    let (total_pnl, best, worst) = metrics
        .first()
        .map(|m| (m.total_profit_loss, m.max_profit, m.max_loss))
        .unwrap_or((0.0, 0.0, 0.0));

    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64 * 100.0
    } else {
        0.0
    };
    json!({
        "total_pnl": total_pnl,
        "total_trades": total_trades,
        "winning_trades": winning_trades,
        "losing_trades": (total_trades - winning_trades).max(0),
        "win_rate": win_rate,
        "best_trade": best,
        "worst_trade": worst,
    })
}

/// Sum two `lifetime` blobs (account-wide rollup of the per-bot all-time totals).
fn add_lifetime(acc: &mut LifetimeAcc, v: &serde_json::Value) {
    acc.total_pnl += v["total_pnl"].as_f64().unwrap_or(0.0);
    acc.total_trades += v["total_trades"].as_i64().unwrap_or(0);
    acc.winning_trades += v["winning_trades"].as_i64().unwrap_or(0);
    acc.best_trade = acc.best_trade.max(v["best_trade"].as_f64().unwrap_or(0.0));
    acc.worst_trade = acc
        .worst_trade
        .min(v["worst_trade"].as_f64().unwrap_or(0.0));
}

#[derive(Default)]
struct LifetimeAcc {
    total_pnl: f64,
    total_trades: i64,
    winning_trades: i64,
    best_trade: f64,
    worst_trade: f64,
}

impl LifetimeAcc {
    fn to_json(&self) -> serde_json::Value {
        let win_rate = if self.total_trades > 0 {
            self.winning_trades as f64 / self.total_trades as f64 * 100.0
        } else {
            0.0
        };
        json!({
            "total_pnl": self.total_pnl,
            "total_trades": self.total_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": (self.total_trades - self.winning_trades).max(0),
            "win_rate": win_rate,
            "best_trade": self.best_trade,
            "worst_trade": self.worst_trade,
        })
    }
}

/// Read a bot's `trading_history`, mapping FILLED rows into [`TradePoint`]s.
async fn load_trade_points(
    app_state: &AppState,
    bot_id: Uuid,
) -> Result<Vec<TradePoint>, StatusCode> {
    let query = r#"
        SELECT timestamp, order_type, total_amount, profit_loss, execution_fee_cost, network_cost, status
        FROM trading_history WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<HistoryRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id, HISTORY_LIMIT), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, %bot_id, "performance: trading_history read failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(rows
        .into_iter()
        .filter(|r| !is_failed_status(r.status.as_deref()))
        .map(|r| {
            let fees = r.execution_fee_cost.as_ref().map(dec_to_f64).unwrap_or(0.0)
                + r.network_cost.as_ref().map(dec_to_f64).unwrap_or(0.0);
            TradePoint {
                timestamp_ms: r.timestamp.0,
                realized_pnl: dec_to_f64(&r.profit_loss),
                notional: dec_to_f64(&r.total_amount),
                fees,
                is_sell: r.order_type.eq_ignore_ascii_case("SELL"),
            }
        })
        .collect())
}

/// Durable month-by-month history for a user (survives the trading_history TTL).
async fn load_durable_monthly(app_state: &AppState, user_id: Uuid) -> Vec<PeriodReturn> {
    use chrono::{TimeZone, Utc};
    let rows: Vec<MonthlyAnalyticsRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT month, net_profit_loss, total_trades FROM user_monthly_analytics WHERE user_id = ?",
            (user_id,),
            Consistency::Quorum,
        )
        .await
        .unwrap_or_default();
    rows.into_iter()
        .filter_map(|r| {
            let period = Utc
                .timestamp_millis_opt(r.month.0)
                .single()?
                .format("%Y-%m")
                .to_string();
            Some(PeriodReturn {
                period,
                realized_pnl: r.net_profit_loss.as_ref().map(dec_to_f64).unwrap_or(0.0),
                trades: r.total_trades.unwrap_or(0).max(0) as u32,
                return_pct: None, // recomputed against the capital base on merge
            })
        })
        .collect()
}

/// Capital allocation for a bot, if configured (`sizing_equity_cap_usd`).
async fn bot_allocation(app_state: &AppState, bot_id: Uuid) -> Option<f64> {
    use rust_decimal::prelude::ToPrimitive;
    let bot = crate::api::trading_bots::load_bot_by_id(app_state, bot_id)
        .await
        .ok()?;
    // `sizing_equity_cap_usd` rides on the indicator_config JSON column.
    bot.indicator_config
        .as_ref()
        .and_then(|c| c.sizing_equity_cap_usd)
        .and_then(|d| d.to_f64())
}

/// `GET /api/bots/{id}/metrics`
pub async fn get_bot_metrics(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    crate::api::trading_bots::verify_bot_reader(&app_state, bot_id, requester_id, internal_admin)
        .await?;

    let info: Vec<BotInfoRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id, name, symbol, is_active, simulation_mode, created_at FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let info = info.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let trades = load_trade_points(&app_state, bot_id).await?;
    let allocation = bot_allocation(&app_state, bot_id).await;
    let metrics = compute_metrics(&trades, allocation);
    let lifetime = load_lifetime(&app_state, bot_id).await;

    Ok(Json(json!({
        "bot_id": bot_id,
        "user_id": info.user_id,
        "name": info.name,
        "symbol": info.symbol,
        "is_active": info.is_active,
        "simulation_mode": info.simulation_mode,
        "created_at": info.created_at.0,
        "lifetime": lifetime,
        "metrics": metrics,
    })))
}

/// `GET /api/account/performance` — every bot the caller owns, aggregated.
pub async fn get_account_performance(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let bots: Vec<UserBotRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT id, name, symbol, is_active, simulation_mode FROM trading_bots WHERE user_id = ? ALLOW FILTERING",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, %user_id, "account performance: bot list query failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let active_bots = bots.iter().filter(|b| b.is_active).count();
    let mut per_bot = Vec::with_capacity(bots.len());
    let mut all_metrics: Vec<PerformanceMetrics> = Vec::with_capacity(bots.len());
    let mut lifetime = LifetimeAcc::default();

    for b in &bots {
        let trades = load_trade_points(&app_state, b.id)
            .await
            .unwrap_or_default();
        let alloc = bot_allocation(&app_state, b.id).await;
        let metrics = compute_metrics(&trades, alloc);
        let life = load_lifetime(&app_state, b.id).await;
        add_lifetime(&mut lifetime, &life);

        per_bot.push(json!({
            "bot_id": b.id,
            "name": b.name,
            "symbol": b.symbol,
            "is_active": b.is_active,
            "simulation_mode": b.simulation_mode,
            "lifetime": life,
            "metrics": metrics,
        }));
        all_metrics.push(metrics);
    }

    let mut account = aggregate_metrics(&all_metrics);
    // Fold durable month history (beyond the 90-day live window) into the
    // account-level breakdown.
    let durable = load_durable_monthly(&app_state, user_id).await;
    merge_durable_history(&mut account, durable);

    Ok(Json(json!({
        "user_id": user_id,
        "bot_count": bots.len(),
        "active_bots": active_bots,
        "lifetime": lifetime.to_json(),
        "metrics": account,
        "bots": per_bot,
    })))
}

/// One `trading_history` row shaped for the account activity summary. Unlike
/// [`HistoryRow`], `profit_loss` is `Option` here because entry legs are written
/// with a NULL P&L (realized P&L only lands on the closing leg) — that NULL is
/// exactly how we tell an open leg from a realized one, so decoding it as
/// non-optional would both mis-bucket and risk a row type-check failure.
#[derive(Debug, DeserializeRow)]
struct ActivityRow {
    timestamp: CqlTimestamp,
    order_type: String,
    quantity: CqlDecimal,
    price: CqlDecimal,
    profit_loss: Option<CqlDecimal>,
    status: Option<String>,
}

/// Number of trailing days covered by the `daily` sparkline series.
const ACTIVITY_DAYS: usize = 30;

/// Realized-trade totals for one window (a period bucket or a single day).
/// Wins/losses and gross profit/loss are tracked so the dashboard's breakdown
/// panel can show avg win, avg loss and profit factor without a second query.
#[derive(Default, Clone, Copy)]
struct PeriodAcc {
    pnl: f64,
    trades: u32,
    wins: u32,
    losses: u32,
    gross_profit: f64,
    gross_loss: f64,
}

impl PeriodAcc {
    fn add(&mut self, pnl: f64) {
        self.pnl += pnl;
        self.trades += 1;
        if pnl > 0.0 {
            self.wins += 1;
            self.gross_profit += pnl;
        } else if pnl < 0.0 {
            self.losses += 1;
            self.gross_loss += pnl.abs();
        }
    }

    fn merge(&mut self, other: &PeriodAcc) {
        self.pnl += other.pnl;
        self.trades += other.trades;
        self.wins += other.wins;
        self.losses += other.losses;
        self.gross_profit += other.gross_profit;
        self.gross_loss += other.gross_loss;
    }

    fn to_json(self) -> serde_json::Value {
        let avg_win = if self.wins > 0 {
            self.gross_profit / self.wins as f64
        } else {
            0.0
        };
        let avg_loss = if self.losses > 0 {
            self.gross_loss / self.losses as f64
        } else {
            0.0
        };
        // Profit factor is undefined with no losing trades — emit null rather
        // than a fake Infinity the UI would have to special-case anyway.
        let profit_factor = if self.gross_loss > 0.0 {
            Some(self.gross_profit / self.gross_loss)
        } else {
            None
        };
        let win_rate = if self.trades > 0 {
            self.wins as f64 / self.trades as f64 * 100.0
        } else {
            0.0
        };
        json!({
            "pnl": self.pnl,
            "trades": self.trades,
            "wins": self.wins,
            "losses": self.losses,
            "gross_profit": self.gross_profit,
            "gross_loss": self.gross_loss,
            "avg_win": avg_win,
            "avg_loss": avg_loss,
            "profit_factor": profit_factor,
            "win_rate": win_rate,
        })
    }
}

/// Per-bot slice of the account activity roll-up.
struct BotActivity {
    /// Realized totals for each window the cockpit's P&L toggle offers.
    today: PeriodAcc,
    week: PeriodAcc,
    month: PeriodAcc,
    all: PeriodAcc,
    /// Realized totals per UTC day for the trailing [`ACTIVITY_DAYS`] window,
    /// oldest first — the series behind the stat-card sparklines.
    daily: Vec<PeriodAcc>,
    /// Net signed base-asset quantity across all fills (buys +, sells −). A
    /// non-dust residual means the bot is currently holding a position.
    net_qty: f64,
    /// Price of the most recent fill — the best proxy we have for "current"
    /// price without a live quote, used to value open exposure.
    last_price: f64,
    last_ts_ms: i64,
}

impl Default for BotActivity {
    fn default() -> Self {
        Self {
            today: PeriodAcc::default(),
            week: PeriodAcc::default(),
            month: PeriodAcc::default(),
            all: PeriodAcc::default(),
            daily: vec![PeriodAcc::default(); ACTIVITY_DAYS],
            net_qty: 0.0,
            last_price: 0.0,
            last_ts_ms: 0,
        }
    }
}

/// Scan one bot's recent `trading_history` and fold it into a [`BotActivity`].
/// FAILED rows are skipped exactly as every other analytics reader does.
async fn load_bot_activity(
    app_state: &AppState,
    bot_id: Uuid,
    now_ms: i64,
    today_start_ms: i64,
) -> BotActivity {
    let query = r#"
        SELECT timestamp, order_type, quantity, price, profit_loss, status
        FROM trading_history WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<ActivityRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id, HISTORY_LIMIT), Consistency::Quorum)
        .await
        .unwrap_or_default();

    const DAY_MS: i64 = 86_400_000;
    let week_start_ms = now_ms - 7 * DAY_MS;
    let month_start_ms = now_ms - 30 * DAY_MS;
    // First day of the sparkline window: midnight, (ACTIVITY_DAYS - 1) days ago.
    let daily_start_ms = today_start_ms - (ACTIVITY_DAYS as i64 - 1) * DAY_MS;

    let mut a = BotActivity::default();
    for r in rows {
        if is_failed_status(r.status.as_deref()) {
            continue;
        }
        let ts = r.timestamp.0;
        let qty = dec_to_f64(&r.quantity);
        // Net the position: buys add base asset, sells remove it. Anything that
        // isn't an explicit SELL is treated as a buy/add (matches the frontend's
        // buy/sell split, where non-SELL legs count as entries).
        if r.order_type.eq_ignore_ascii_case("sell") {
            a.net_qty -= qty;
        } else {
            a.net_qty += qty;
        }
        if ts >= a.last_ts_ms {
            a.last_ts_ms = ts;
            a.last_price = dec_to_f64(&r.price);
        }
        // Realized P&L only exists on the closing leg (NULL on entries).
        let Some(pnl) = r.profit_loss.as_ref().map(dec_to_f64) else {
            continue;
        };
        a.all.add(pnl);
        if ts >= month_start_ms {
            a.month.add(pnl);
        }
        if ts >= week_start_ms {
            a.week.add(pnl);
        }
        if ts >= today_start_ms {
            a.today.add(pnl);
        }
        if ts >= daily_start_ms {
            let idx = ((ts - daily_start_ms) / DAY_MS) as usize;
            if let Some(day) = a.daily.get_mut(idx) {
                day.add(pnl);
            }
        }
    }
    a
}

/// `GET /api/account/activity` — a lightweight cockpit summary for the caller:
/// realized P&L over Today / 7-day / 30-day / all-time windows (each with the
/// win/loss split, avg win/loss and profit factor behind the breakdown panel), a
/// trailing 30-day daily series for the stat-card sparklines, plus the number of
/// bots currently holding a position and the dollar exposure of those positions.
///
/// Open positions are counted the honest way — a bot with a non-dust *net*
/// signed quantity (Σ buys − Σ sells) is holding one position — rather than the
/// per-leg count the analytics tab shows, so an account with hundreds of closed
/// round-trips doesn't read as "hundreds of open positions". Exposure values
/// each open bot at its most recent fill price (no live quote is fetched here).
pub async fn get_account_activity(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    use chrono::{Timelike, Utc};

    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let bots: Vec<UserBotRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT id, name, symbol, is_active, simulation_mode FROM trading_bots WHERE user_id = ? ALLOW FILTERING",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, %user_id, "account activity: bot list query failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    // Start of the current UTC calendar day.
    let today_start_ms = now
        .with_hour(0)
        .and_then(|d| d.with_minute(0))
        .and_then(|d| d.with_second(0))
        .and_then(|d| d.with_nanosecond(0))
        .unwrap_or(now)
        .timestamp_millis();

    let activities = futures::future::join_all(
        bots.iter()
            .map(|b| load_bot_activity(&app_state, b.id, now_ms, today_start_ms)),
    )
    .await;

    // Dust threshold: an open leg worth under this in notional terms is treated
    // as flat, so rounding residue from a fully-closed position isn't reported
    // as a live holding.
    const DUST_USD: f64 = 1.0;

    let mut today = PeriodAcc::default();
    let mut week = PeriodAcc::default();
    let mut month = PeriodAcc::default();
    let mut all = PeriodAcc::default();
    let mut daily = vec![PeriodAcc::default(); ACTIVITY_DAYS];
    let mut open_positions = 0u32;
    let mut exposure_usd = 0.0;

    for a in &activities {
        today.merge(&a.today);
        week.merge(&a.week);
        month.merge(&a.month);
        all.merge(&a.all);
        for (acc, day) in daily.iter_mut().zip(&a.daily) {
            acc.merge(day);
        }

        let notional = a.net_qty.abs() * a.last_price;
        if notional > DUST_USD {
            open_positions += 1;
            exposure_usd += notional;
        }
    }

    // Emit the daily series with a running cumulative so the sparkline can plot
    // either the per-day bars or the equity-style cumulative line directly.
    let mut cum = 0.0;
    let daily_json: Vec<serde_json::Value> = daily
        .iter()
        .map(|d| {
            cum += d.pnl;
            json!({ "pnl": d.pnl, "cum_pnl": cum, "trades": d.trades })
        })
        .collect();

    Ok(Json(json!({
        "user_id": user_id,
        "periods": {
            "today": today.to_json(),
            "week": week.to_json(),
            "month": month.to_json(),
            "all": all.to_json(),
        },
        "daily": daily_json,
        "daily_days": ACTIVITY_DAYS,
        "open_positions": open_positions,
        "exposure_usd": exposure_usd,
    })))
}
/// Sum a list of per-bot hour-of-day buckets into a single 24-entry vector,
/// recomputing each bucket's win-rate from the summed wins/trades.
fn sum_hour_buckets(all: &[Vec<HourBucket>]) -> Vec<HourBucket> {
    let mut out: Vec<HourBucket> = (0..24u8)
        .map(|hour| HourBucket {
            hour,
            trades: 0,
            wins: 0,
            win_rate: 0.0,
            net_pnl: 0.0,
        })
        .collect();
    for per_bot in all {
        for b in per_bot {
            let acc = &mut out[b.hour as usize];
            acc.trades += b.trades;
            acc.wins += b.wins;
            acc.net_pnl += b.net_pnl;
        }
    }
    for acc in &mut out {
        acc.win_rate = if acc.trades > 0 {
            acc.wins as f64 / acc.trades as f64 * 100.0
        } else {
            0.0
        };
    }
    out
}

/// Sum a list of per-bot day-of-week buckets into a single 7-entry vector,
/// recomputing each bucket's win-rate from the summed wins/trades.
fn sum_dow_buckets(all: &[Vec<DowBucket>]) -> Vec<DowBucket> {
    const LABELS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    let mut out: Vec<DowBucket> = (0..7u8)
        .map(|dow| DowBucket {
            dow,
            label: LABELS[dow as usize].to_string(),
            trades: 0,
            wins: 0,
            win_rate: 0.0,
            net_pnl: 0.0,
        })
        .collect();
    for per_bot in all {
        for b in per_bot {
            let acc = &mut out[b.dow as usize];
            acc.trades += b.trades;
            acc.wins += b.wins;
            acc.net_pnl += b.net_pnl;
        }
    }
    for acc in &mut out {
        acc.win_rate = if acc.trades > 0 {
            acc.wins as f64 / acc.trades as f64 * 100.0
        } else {
            0.0
        };
    }
    out
}

/// Sum a list of per-bot hour-of-week heatmaps into a single sparse vector,
/// summing trades/wins/net_pnl per (dow, hour) cell and recomputing win-rate.
/// Only non-empty cells are returned, sorted by `(dow, hour)`.
fn sum_heat_buckets(all: &[Vec<HeatBucket>]) -> Vec<HeatBucket> {
    use std::collections::BTreeMap;
    // key = dow * 24 + hour, so BTreeMap iteration is ordered by (dow, hour).
    let mut cells: BTreeMap<u16, (u32, u32, f64)> = BTreeMap::new();
    for per_bot in all {
        for b in per_bot {
            let e = cells
                .entry(b.dow as u16 * 24 + b.hour as u16)
                .or_insert((0, 0, 0.0));
            e.0 += b.trades;
            e.1 += b.wins;
            e.2 += b.net_pnl;
        }
    }
    cells
        .into_iter()
        .map(|(key, (trades, wins, net_pnl))| HeatBucket {
            hour: (key % 24) as u8,
            dow: (key / 24) as u8,
            trades,
            wins,
            win_rate: if trades > 0 {
                wins as f64 / trades as f64 * 100.0
            } else {
                0.0
            },
            net_pnl,
        })
        .collect()
}

/// `GET /api/bots/{id}/analytics` — time-based charts (equity curve, daily
/// volume, hour-of-day / day-of-week buckets) plus the same per-bot metrics as
/// [`get_bot_metrics`]. Same auth + bot-read gate, same on-the-fly compute over
/// the already-loaded [`TradePoint`]s — no new tables.
pub async fn get_bot_analytics(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    crate::api::trading_bots::verify_bot_reader(&app_state, bot_id, requester_id, internal_admin)
        .await?;

    let info: Vec<BotInfoRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id, name, symbol, is_active, simulation_mode, created_at FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let info = info.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let trades = load_trade_points(&app_state, bot_id).await?;
    let allocation = bot_allocation(&app_state, bot_id).await;
    let metrics = compute_metrics(&trades, allocation);

    let equity = equity_curve(&trades, metrics.capital_base);
    let volume = volume_series(&trades);
    let hours = hour_of_day(&trades);
    let dows = day_of_week(&trades);
    let time_heatmap = hour_dow_matrix(&trades);
    let (best_hour, worst_hour) = best_worst_hour(&hours)
        .map(|(b, w)| (Some(b), Some(w)))
        .unwrap_or((None, None));
    let (best_dow, worst_dow) = best_worst_dow(&dows)
        .map(|(b, w)| (Some(b), Some(w)))
        .unwrap_or((None, None));

    Ok(Json(json!({
        "bot_id": bot_id,
        "name": info.name,
        "symbol": info.symbol,
        "equity_curve": equity,
        "volume_series": volume,
        "hour_of_day": hours,
        "day_of_week": dows,
        "time_heatmap": time_heatmap,
        "best_hour": best_hour,
        "worst_hour": worst_hour,
        "best_dow": best_dow,
        "worst_dow": worst_dow,
        "metrics": metrics,
    })))
}

/// `GET /api/account/analytics` — time-based analytics aggregated across every
/// bot the caller owns: a per-bot summary row, a combined cumulative equity
/// curve, and hour/day buckets summed over all bots. Same auth as
/// [`get_account_performance`]; on-the-fly compute, no new tables.
pub async fn get_account_analytics(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    let bots: Vec<UserBotRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT id, name, symbol, is_active, simulation_mode FROM trading_bots WHERE user_id = ? ALLOW FILTERING",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, %user_id, "account analytics: bot list query failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let mut per_bot = Vec::with_capacity(bots.len());
    let mut all_hours: Vec<Vec<HourBucket>> = Vec::with_capacity(bots.len());
    let mut all_dows: Vec<Vec<DowBucket>> = Vec::with_capacity(bots.len());
    let mut all_heat: Vec<Vec<HeatBucket>> = Vec::with_capacity(bots.len());
    // Combined equity curve: concatenate every bot's closing trades and run a
    // single cumulative PnL over the merged, time-sorted stream.
    let mut combined_trades: Vec<TradePoint> = Vec::new();
    let mut combined_base = 0.0_f64;

    let mut best_bot: Option<(Uuid, f64)> = None;
    let mut worst_bot: Option<(Uuid, f64)> = None;

    for b in &bots {
        let trades = load_trade_points(&app_state, b.id)
            .await
            .unwrap_or_default();
        let alloc = bot_allocation(&app_state, b.id).await;
        let metrics = compute_metrics(&trades, alloc);

        let hours = hour_of_day(&trades);
        let dows = day_of_week(&trades);
        let heat = hour_dow_matrix(&trades);
        let bh = best_worst_hour(&hours).map(|(h, _)| h);
        let bd = best_worst_dow(&dows).map(|(d, _)| d);

        per_bot.push(json!({
            "bot_id": b.id,
            "name": b.name,
            "symbol": b.symbol,
            "net_pnl": metrics.total_realized_pnl,
            "return_pct": metrics.return_pct,
            "win_rate": metrics.win_rate,
            "max_drawdown_pct": metrics.max_drawdown_pct,
            "trades": metrics.closed_trades,
            "best_hour": bh,
            "best_dow": bd,
        }));

        let pnl = metrics.total_realized_pnl;
        if best_bot.map(|(_, p)| pnl > p).unwrap_or(true) {
            best_bot = Some((b.id, pnl));
        }
        if worst_bot.map(|(_, p)| pnl < p).unwrap_or(true) {
            worst_bot = Some((b.id, pnl));
        }

        // For the combined curve, only the closing trades matter; sum the bots'
        // capital bases so the merged curve starts at total deployed capital.
        if let Some(base) = metrics.capital_base {
            combined_base += base;
        }
        combined_trades.extend(trades.into_iter().filter(|t| t.is_sell));
        all_hours.push(hours);
        all_dows.push(dows);
        all_heat.push(heat);
    }

    let base_arg = if combined_base > 0.0 {
        Some(combined_base)
    } else {
        None
    };
    let equity = equity_curve(&combined_trades, base_arg);
    let hours = sum_hour_buckets(&all_hours);
    let dows = sum_dow_buckets(&all_dows);
    let time_heatmap = sum_heat_buckets(&all_heat);

    Ok(Json(json!({
        "user_id": user_id,
        "bots": per_bot,
        "equity_curve": equity,
        "hour_of_day": hours,
        "day_of_week": dows,
        "time_heatmap": time_heatmap,
        "best_bot": best_bot.map(|(id, _)| id),
        "worst_bot": worst_bot.map(|(id, _)| id),
    })))
}
