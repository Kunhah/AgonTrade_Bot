//! Durable performance-rollup worker.
//!
//! `trading_history` carries a ~90-day TTL, so without a rollup the
//! account/per-bot analytics endpoints could only ever look back a quarter.
//! This worker periodically folds the live trade rows into two never-expiring
//! (or year-TTL'd) aggregate tables so monthly/annual history accumulates
//! indefinitely:
//!
//! * `bot_daily_performance` — one row per (bot, day): trade counts, win rate,
//!   daily PnL and volume.
//! * `user_monthly_analytics` — one row per (user, month): the same rolled up
//!   across all of a user's bots, which the `/api/account/performance` endpoint
//!   reads for history older than the live window.
//!
//! It is best-effort and idempotent: every write is an upsert keyed by the
//! period, so re-running simply refreshes the same rows. Runs once shortly
//! after startup (immediate backfill from whatever history still lives in
//! `trading_history`) and then hourly to keep the in-progress month fresh.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{Datelike, NaiveDate, TimeZone, Utc};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::{CqlDate, CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;
use uuid::Uuid;

use crate::database::cassandra::CassandraClient;
use crate::database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal};
use crate::trading::trade_recording::is_failed_status;
use crate::workers::WorkerContext;

const ROLLUP_INTERVAL: Duration = Duration::from_secs(3600); // hourly
const STARTUP_DELAY: Duration = Duration::from_secs(90);
const PER_BOT_HISTORY_LIMIT: i32 = 10_000;

#[derive(Debug, DeserializeRow)]
struct BotIdRow {
    id: Uuid,
    user_id: Uuid,
}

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

/// Accumulated metrics for one period bucket (day or month).
#[derive(Default, Clone)]
struct Bucket {
    trades: i32,
    winning: i32,
    losing: i32,
    profit: f64,
    loss: f64, // positive magnitude
    net: f64,
    volume: f64,
    fees: f64,
}

impl Bucket {
    fn add_sell(&mut self, pnl: f64, notional: f64, fees: f64) {
        self.trades += 1;
        if pnl > 0.0 {
            self.winning += 1;
            self.profit += pnl;
        } else if pnl < 0.0 {
            self.losing += 1;
            self.loss += pnl.abs();
        }
        self.net += pnl;
        self.volume += notional;
        self.fees += fees;
    }
    fn add_buy(&mut self, notional: f64, fees: f64) {
        self.volume += notional;
        self.fees += fees;
    }
    fn win_rate(&self) -> f64 {
        if self.trades > 0 {
            self.winning as f64 / self.trades as f64 * 100.0
        } else {
            0.0
        }
    }
}

fn dec_to_f64(d: &CqlDecimal) -> f64 {
    from_cassandra_decimal(d.clone())
        .ok()
        .and_then(|x| x.to_f64())
        .unwrap_or(0.0)
}

fn dec(x: f64) -> Decimal {
    Decimal::from_f64_retain(x).unwrap_or_default().round_dp(8)
}

/// Days since the Unix epoch for a `NaiveDate`, as the `u32` Cassandra `date`
/// representation (epoch == 2^31).
fn cql_date(date: NaiveDate) -> CqlDate {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let days = (date - epoch).num_days();
    CqlDate((days + (1i64 << 31)) as u32)
}

/// First-of-month UTC midnight in epoch millis — the `user_monthly_analytics`
/// `month` partition value.
fn month_anchor_ms(year: i32, month: u32) -> i64 {
    Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0)
        .single()
        .map(|dt| dt.timestamp_millis())
        .unwrap_or(0)
}

pub async fn run_analytics_rollup(context: Arc<WorkerContext>) {
    tokio::time::sleep(STARTUP_DELAY).await;
    loop {
        if let Err(err) = rollup_once(context.cassandra.clone()).await {
            tracing::warn!(error = ?err, "analytics_rollup: pass failed (will retry)");
        }
        tokio::time::sleep(ROLLUP_INTERVAL).await;
    }
}

/// One full rollup pass over every bot. Returns the number of bots processed.
pub async fn rollup_once(cassandra: Arc<CassandraClient>) -> anyhow::Result<usize> {
    let bots: Vec<BotIdRow> = cassandra
        .execute_typed(
            "SELECT id, user_id FROM trading_bots",
            (),
            Consistency::One,
        )
        .await?;
    tracing::info!(bots = bots.len(), "analytics_rollup: starting pass");

    // Per-user month buckets accumulated across that user's bots.
    let mut user_months: HashMap<(Uuid, i64), Bucket> = HashMap::new();
    let mut user_active_bots: HashMap<Uuid, i32> = HashMap::new();
    let mut processed = 0usize;

    for bot in &bots {
        let rows: Vec<HistoryRow> = match cassandra
            .execute_typed(
                r#"SELECT timestamp, order_type, total_amount, profit_loss, execution_fee_cost, network_cost, status
                   FROM trading_history WHERE bot_id = ? LIMIT ?"#,
                (bot.id, PER_BOT_HISTORY_LIMIT),
                Consistency::Quorum,
            )
            .await
        {
            Ok(r) => r,
            Err(err) => {
                tracing::warn!(error = ?err, bot_id = %bot.id, "analytics_rollup: history read failed, skipping bot");
                continue;
            }
        };

        let mut day_buckets: HashMap<NaiveDate, Bucket> = HashMap::new();
        let mut had_trades = false;
        for r in rows {
            if is_failed_status(r.status.as_deref()) {
                continue;
            }
            had_trades = true;
            let ts = match Utc.timestamp_millis_opt(r.timestamp.0).single() {
                Some(t) => t,
                None => continue,
            };
            let notional = dec_to_f64(&r.total_amount);
            let fees = r.execution_fee_cost.as_ref().map(dec_to_f64).unwrap_or(0.0)
                + r.network_cost.as_ref().map(dec_to_f64).unwrap_or(0.0);
            let is_sell = r.order_type.eq_ignore_ascii_case("SELL");
            let pnl = dec_to_f64(&r.profit_loss);

            let day = ts.date_naive();
            let db = day_buckets.entry(day).or_default();
            let mb = user_months
                .entry((bot.user_id, month_anchor_ms(ts.year(), ts.month())))
                .or_default();
            if is_sell {
                db.add_sell(pnl, notional, fees);
                mb.add_sell(pnl, notional, fees);
            } else {
                db.add_buy(notional, fees);
                mb.add_buy(notional, fees);
            }
        }

        if had_trades {
            *user_active_bots.entry(bot.user_id).or_default() += 1;
        }

        // Persist this bot's daily rows.
        for (day, b) in &day_buckets {
            if let Err(err) = write_daily(&cassandra, bot.id, *day, b).await {
                tracing::warn!(error = ?err, bot_id = %bot.id, "analytics_rollup: daily write failed");
            }
        }
        processed += 1;
    }

    // Persist per-user monthly rows.
    for ((user_id, month_ms), b) in &user_months {
        let active = user_active_bots.get(user_id).copied().unwrap_or(0);
        if let Err(err) = write_monthly(&cassandra, *user_id, *month_ms, b, active).await {
            tracing::warn!(error = ?err, %user_id, "analytics_rollup: monthly write failed");
        }
    }

    tracing::info!(
        bots = processed,
        user_months = user_months.len(),
        "analytics_rollup: pass complete"
    );
    Ok(processed)
}

async fn write_daily(
    cassandra: &CassandraClient,
    bot_id: Uuid,
    day: NaiveDate,
    b: &Bucket,
) -> anyhow::Result<()> {
    cassandra
        .execute_rows(
            r#"INSERT INTO bot_daily_performance
               (bot_id, date, trades_count, winning_trades, losing_trades, win_rate,
                daily_profit_loss, daily_volume, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"#,
            (
                bot_id,
                cql_date(day),
                b.trades,
                b.winning,
                b.losing,
                to_cassandra_decimal(&dec(b.win_rate()))?,
                to_cassandra_decimal(&dec(b.net))?,
                to_cassandra_decimal(&dec(b.volume))?,
                CqlTimestamp(Utc::now().timestamp_millis()),
            ),
            Consistency::One,
        )
        .await?;
    Ok(())
}

async fn write_monthly(
    cassandra: &CassandraClient,
    user_id: Uuid,
    month_ms: i64,
    b: &Bucket,
    active_bots: i32,
) -> anyhow::Result<()> {
    cassandra
        .execute_rows(
            r#"INSERT INTO user_monthly_analytics
               (user_id, month, total_trades, winning_trades, losing_trades, win_rate,
                total_profit, total_loss, net_profit_loss, total_volume_traded,
                total_fees_paid, active_bots, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"#,
            (
                user_id,
                CqlTimestamp(month_ms),
                b.trades,
                b.winning,
                b.losing,
                to_cassandra_decimal(&dec(b.win_rate()))?,
                to_cassandra_decimal(&dec(b.profit))?,
                to_cassandra_decimal(&dec(b.loss))?,
                to_cassandra_decimal(&dec(b.net))?,
                to_cassandra_decimal(&dec(b.volume))?,
                to_cassandra_decimal(&dec(b.fees))?,
                active_bots,
                CqlTimestamp(Utc::now().timestamp_millis()),
            ),
            Consistency::One,
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cql_date_epoch_is_offset() {
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        assert_eq!(cql_date(epoch).0, 1u32 << 31);
        let next = NaiveDate::from_ymd_opt(1970, 1, 2).unwrap();
        assert_eq!(cql_date(next).0, (1u32 << 31) + 1);
    }

    #[test]
    fn bucket_accumulates_win_loss() {
        let mut b = Bucket::default();
        b.add_sell(100.0, 1000.0, 1.0);
        b.add_sell(-40.0, 1000.0, 1.0);
        b.add_buy(1000.0, 1.0);
        assert_eq!(b.trades, 2);
        assert_eq!(b.winning, 1);
        assert_eq!(b.losing, 1);
        assert!((b.net - 60.0).abs() < 1e-9);
        assert!((b.profit - 100.0).abs() < 1e-9);
        assert!((b.loss - 40.0).abs() < 1e-9);
        assert!((b.win_rate() - 50.0).abs() < 1e-9);
    }
}
