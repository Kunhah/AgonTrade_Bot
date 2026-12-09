//! Persist autonomous bot trades to the analytical store.
//!
//! Background: the manual REST handlers `buy_order` / `sell_order`
//! (`crate::api::trading`) are the *only* place that wrote a fill into
//! `trading_history` and bumped `bot_performance_counters`. The autonomous
//! execution path (`place_market_order` / grid fills) recorded only
//! order-*lifecycle* events, so a bot could trade for a week and the
//! dashboard would still show zero trades and an empty history.
//!
//! `record_bot_trade` closes that gap by reusing the same cost-basis +
//! fee helpers as the manual path so engine and worker trades show up
//! identically. It is intentionally best-effort: callers log and continue
//! on error so a persistence hiccup never fails an already-executed trade.
//!
//! Scope note: performance-fee accrual (the Postgres `users` update on the
//! manual sell path) is billing logic that needs `AppState.pg_pool`, which
//! the engine path does not hold. Realized PnL here is therefore recorded
//! *gross* of any performance fee — accurate for the dashboard's win-rate /
//! profit display; engine-path performance-fee billing is a follow-up.

use anyhow::{anyhow, Result};
use chrono::Utc;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::{Counter, CqlTimestamp};
use scylla::DeserializeRow;
use uuid::Uuid;

use crate::api::trading::{
    build_open_cost_basis_lots, consume_available_cost_basis, fee_cost_for_trade, network_cost_for_trade,
    trade_net_proceeds, CostBasisLot, HistoricalTradeCostRow,
};
use crate::brokers::traits::{BrokerType, OrderSide};
use crate::database::cassandra::CassandraClient;
use crate::database::cassandra_helpers::to_cassandra_decimal;

/// What a recorded fill realized, so the caller can roll it into the daily
/// risk metrics (`risk_daily_metrics`) that power the daily-loss / give-back
/// circuit breakers. BUYs carry `realized_pnl = 0`.
#[derive(Debug, Clone, Copy, Default)]
pub struct TradeRecordOutcome {
    pub realized_pnl: Decimal,
    pub notional: Decimal,
    pub is_sell: bool,
    /// False when the fill was skipped (zero qty/price) and nothing was written.
    pub recorded: bool,
}

/// `trading_history.status` values. A successful, confirmed fill is
/// `FILLED`; a trade that was attempted but rejected/aborted before filling is
/// `FAILED` (and carries an `error_message`). NULL (older rows) is treated as
/// `FILLED` everywhere. Only `FAILED` rows are excluded from PnL / cost-basis /
/// copy-trade mirroring — see [`is_failed_status`].
pub const TRADE_STATUS_FILLED: &str = "FILLED";
pub const TRADE_STATUS_FAILED: &str = "FAILED";

/// True when a `trading_history.status` value marks a non-filled (failed)
/// attempt. NULL / "FILLED" / anything else counts as a real fill so legacy
/// rows and confirmed fills always flow through analytics unchanged.
pub fn is_failed_status(status: Option<&str>) -> bool {
    matches!(status, Some(s) if s.eq_ignore_ascii_case(TRADE_STATUS_FAILED))
}

/// `bot_performance_metrics` stores PnL columns as CQL `double` (see the
/// CREATE TABLE in `database::cassandra`), so read/write them as `f64` — this
/// matches the detail-endpoint reader in `api::trading_bots`.
#[derive(Debug, DeserializeRow)]
struct MetricsRow {
    total_profit_loss: f64,
    max_profit: f64,
    max_loss: f64,
}

/// `bot_performance_counters` row. The columns are CQL `counter`, which the
/// driver only reads into (and writes from) [`Counter`] — a plain `i64` fails
/// the type check, which silently zeroed every reader and failed every SELL's
/// counter update. A counter never incremented reads back as NULL.
#[derive(Debug, DeserializeRow)]
struct CountersRow {
    total_trades: Option<Counter>,
    winning_trades: Option<Counter>,
}

/// `(total_trades, winning_trades)` for a bot; zeros when it has no row or the
/// lookup fails.
pub async fn load_bot_counters(cassandra: &CassandraClient, bot_id: Uuid) -> (i64, i64) {
    let rows: Vec<CountersRow> = match cassandra
        .execute_typed(
            "SELECT total_trades, winning_trades FROM bot_performance_counters WHERE bot_id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!(%bot_id, error = ?err, "load_bot_counters: counter lookup failed");
            return (0, 0);
        }
    };
    rows.first()
        .map(|r| {
            (
                r.total_trades.map(|c| c.0).unwrap_or(0),
                r.winning_trades.map(|c| c.0).unwrap_or(0),
            )
        })
        .unwrap_or((0, 0))
}

/// Cassandra-only twin of `api::trading::load_open_cost_basis_lots` (which
/// takes the full `AppState`). Reads the bot's open BUY lots from
/// `trading_history` so a SELL can be matched against its cost basis.
pub(crate) async fn load_open_cost_basis_lots(
    cassandra: &CassandraClient,
    bot_id: Uuid,
) -> Result<Vec<CostBasisLot>> {
    let query = r#"
        SELECT order_type, quantity, total_amount, execution_fee_cost, network_cost, status
        FROM trading_history
        WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<HistoricalTradeCostRow> = cassandra
        .execute_typed(query, (bot_id, 5000_i32), Consistency::Quorum)
        .await
        .map_err(|e| anyhow!("load cost basis lots: {e}"))?;
    build_open_cost_basis_lots(rows).map_err(|e| anyhow!(e))
}

/// Net open base-asset quantity the bot currently holds, derived from its
/// recorded fills (Σ BUY − Σ SELL, clamped at zero). Reads the same
/// `trading_history` rows as the cost-basis loader. Used by the spot
/// signal-execution gate in the engine so a long-only bot only ever *closes*
/// what it holds instead of placing an endless one-sided stream of market
/// SELLs (which is how a downtrending sim bot filled its history with phantom
/// sells at $0 realized PnL).
pub async fn net_open_position_quantity(
    cassandra: &CassandraClient,
    bot_id: Uuid,
) -> Result<Decimal> {
    let query = r#"
        SELECT order_type, quantity, total_amount, execution_fee_cost, network_cost, status
        FROM trading_history
        WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<HistoricalTradeCostRow> = cassandra
        .execute_typed(query, (bot_id, 5000_i32), Consistency::Quorum)
        .await
        .map_err(|e| anyhow!("load net open position: {e}"))?;
    Ok(crate::api::trading::net_open_position_from_rows(&rows))
}

/// Record a confirmed bot fill: insert it into `trading_history`, increment
/// `bot_performance_counters`, and (on sells) roll up realized PnL into
/// `bot_performance_metrics`. Mirrors the manual `buy_order`/`sell_order`
/// semantics: BUYs carry `profit_loss = 0`; SELLs compute realized PnL from
/// the FIFO cost basis and count as a win when PnL > 0.
#[allow(clippy::too_many_arguments)]
pub async fn record_bot_trade(
    cassandra: &CassandraClient,
    bot_id: Uuid,
    broker_type: &BrokerType,
    side: OrderSide,
    filled_quantity: Decimal,
    executed_price: Decimal,
    quoted_price: Option<Decimal>,
    explicit_fee_cost: Option<Decimal>,
    explicit_network_cost: Option<Decimal>,
    chain_hint: Option<&str>,
) -> Result<TradeRecordOutcome> {
    if filled_quantity <= Decimal::ZERO || executed_price <= Decimal::ZERO {
        tracing::warn!(
            %bot_id,
            side = ?side,
            %filled_quantity,
            %executed_price,
            "record_bot_trade: SKIPPED — filled_quantity or executed_price is zero/negative, no trading_history row will be written"
        );
        return Ok(TradeRecordOutcome::default());
    }
    tracing::info!(
        %bot_id,
        side = ?side,
        %filled_quantity,
        %executed_price,
        "record_bot_trade: writing fill to trading_history"
    );

    let total_amount = filled_quantity * executed_price;
    let execution_fee_cost = fee_cost_for_trade(
        broker_type,
        total_amount,
        explicit_fee_cost.unwrap_or(Decimal::ZERO),
    );
    let network_cost = network_cost_for_trade(
        broker_type,
        explicit_network_cost.unwrap_or(Decimal::ZERO),
        chain_hint,
    );

    let is_sell = matches!(side, OrderSide::Sell);
    let order_type = if is_sell { "SELL" } else { "BUY" };

    // Realized PnL only applies to the closing (SELL) side. Match against the
    // FIFO cost basis; if there isn't enough open quantity (e.g. the opening
    // BUY predates trade recording), fall back to zero rather than failing.
    let profit_loss = if is_sell {
        let mut lots = match load_open_cost_basis_lots(cassandra, bot_id).await {
            Ok(lots) => lots,
            Err(err) => {
                tracing::warn!(%bot_id, error = ?err,
                    "record_bot_trade: could not load cost basis — this SELL will realize no PnL");
                Vec::new()
            }
        };
        // Realize PnL on whatever part of the sell has a recorded entry. A sell
        // larger than the recorded position (its BUY expired from the 90-day
        // history, or predates recording) realizes only the matched part.
        let (entry_cost_basis, matched_quantity) =
            consume_available_cost_basis(&mut lots, filled_quantity);
        if matched_quantity < filled_quantity {
            tracing::warn!(
                %bot_id, %filled_quantity, %matched_quantity,
                "record_bot_trade: SELL exceeds the recorded open position — realized PnL covers only the matched part"
            );
        }
        if matched_quantity <= Decimal::ZERO {
            Decimal::ZERO
        } else {
            let net_proceeds = trade_net_proceeds(total_amount, execution_fee_cost, network_cost);
            net_proceeds * matched_quantity / filled_quantity - entry_cost_basis
        }
    } else {
        Decimal::ZERO
    };

    let insert_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    cassandra
        .execute_rows(
            insert_q,
            (
                bot_id,
                CqlTimestamp(Utc::now().timestamp_millis()),
                Uuid::new_v4(),
                order_type,
                to_cassandra_decimal(&filled_quantity)?,
                to_cassandra_decimal(&executed_price)?,
                to_cassandra_decimal(&total_amount)?,
                to_cassandra_decimal(&profit_loss)?,
                to_cassandra_decimal(&quoted_price.unwrap_or(executed_price))?,
                to_cassandra_decimal(&execution_fee_cost)?,
                to_cassandra_decimal(&network_cost)?,
                TRADE_STATUS_FILLED,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("insert trading_history: {e}"))?;

    tracing::info!(
        %bot_id,
        order_type,
        quantity = %filled_quantity,
        price = %executed_price,
        total_amount = %total_amount,
        profit_loss = %profit_loss,
        "record_bot_trade: trading_history INSERT succeeded ✅"
    );

    if is_sell {
        let win = if profit_loss > Decimal::ZERO { 1_i64 } else { 0_i64 };
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1, winning_trades = winning_trades + ? WHERE bot_id = ?"#,
                (Counter(win), bot_id),
                Consistency::Quorum,
            )
            .await
            .map_err(|e| anyhow!("update counters: {e}"))?;

        // Roll realized PnL into the metrics row. Cassandra UPDATE is an
        // upsert, so this creates the row on the first sell; we read any
        // prior values to keep the running total / max / min correct.
        let pnl = profit_loss.to_f64().unwrap_or(0.0);
        let prior: Vec<MetricsRow> = cassandra
            .execute_typed(
                r#"SELECT total_profit_loss, max_profit, max_loss FROM bot_performance_metrics WHERE bot_id = ?"#,
                (bot_id,),
                Consistency::Quorum,
            )
            .await
            .unwrap_or_default();
        let (prev_total, prev_max, prev_min) = prior
            .first()
            .map(|m| (m.total_profit_loss, m.max_profit, m.max_loss))
            .unwrap_or((0.0, 0.0, 0.0));
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_metrics SET total_profit_loss = ?, max_profit = ?, max_loss = ?, updated_at = ? WHERE bot_id = ?"#,
                (
                    prev_total + pnl,
                    prev_max.max(pnl),
                    prev_min.min(pnl),
                    CqlTimestamp(Utc::now().timestamp_millis()),
                    bot_id,
                ),
                Consistency::Quorum,
            )
            .await
            .map_err(|e| anyhow!("update metrics: {e}"))?;
    } else {
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1 WHERE bot_id = ?"#,
                (bot_id,),
                Consistency::Quorum,
            )
            .await
            .map_err(|e| anyhow!("update counters: {e}"))?;
    }

    Ok(TradeRecordOutcome {
        realized_pnl: profit_loss,
        notional: total_amount,
        is_sell,
        recorded: true,
    })
}

/// Record a strategy fill that carries its OWN realized PnL, instead of deriving
/// it from spot FIFO cost basis. Needed by strategies like funding-fade that run
/// a perp/short paper ledger — there a SELL can OPEN a short, so the spot
/// "SELL = close, compute FIFO PnL" rule is wrong. `realized`:
///   * `None`  → an OPENING fill: recorded with PnL 0, counted as a trade, no
///               metrics roll (mirrors the spot BUY leg).
///   * `Some(pnl)` → a CLOSING fill: recorded with that PnL and rolled into
///               `bot_performance_metrics` + the win-rate (mirrors spot SELL).
/// `pnl` is taken verbatim (already net of the strategy's own fees), so no
/// broker fee is re-applied here. This is what makes funding-fade activity show
/// up in "Histórico de Operações" and the perf stats (both read
/// `trading_history` / the counters); previously the ledger lived only in Valkey
/// + the decision journal, so the trade table stayed empty for those bots.
pub async fn record_strategy_fill(
    cassandra: &CassandraClient,
    bot_id: Uuid,
    side: OrderSide,
    filled_quantity: Decimal,
    executed_price: Decimal,
    realized: Option<Decimal>,
) -> Result<TradeRecordOutcome> {
    if filled_quantity <= Decimal::ZERO || executed_price <= Decimal::ZERO {
        return Ok(TradeRecordOutcome::default());
    }
    let total_amount = filled_quantity * executed_price;
    let is_sell = matches!(side, OrderSide::Sell);
    let order_type = if is_sell { "SELL" } else { "BUY" };
    let profit_loss = realized.unwrap_or(Decimal::ZERO);

    let insert_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    cassandra
        .execute_rows(
            insert_q,
            (
                bot_id,
                CqlTimestamp(Utc::now().timestamp_millis()),
                Uuid::new_v4(),
                order_type,
                to_cassandra_decimal(&filled_quantity)?,
                to_cassandra_decimal(&executed_price)?,
                to_cassandra_decimal(&total_amount)?,
                to_cassandra_decimal(&profit_loss)?,
                to_cassandra_decimal(&executed_price)?,
                to_cassandra_decimal(&Decimal::ZERO)?,
                to_cassandra_decimal(&Decimal::ZERO)?,
                TRADE_STATUS_FILLED,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("insert trading_history (strategy fill): {e}"))?;

    if let Some(pnl) = realized {
        // Closing fill: count it AND roll PnL into win-rate + metrics.
        let win = if pnl > Decimal::ZERO { 1_i64 } else { 0_i64 };
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1, winning_trades = winning_trades + ? WHERE bot_id = ?"#,
                (Counter(win), bot_id),
                Consistency::Quorum,
            )
            .await
            .map_err(|e| anyhow!("update counters: {e}"))?;
        let pnl_f = pnl.to_f64().unwrap_or(0.0);
        let prior: Vec<MetricsRow> = cassandra
            .execute_typed(
                r#"SELECT total_profit_loss, max_profit, max_loss FROM bot_performance_metrics WHERE bot_id = ?"#,
                (bot_id,),
                Consistency::Quorum,
            )
            .await
            .unwrap_or_default();
        let (prev_total, prev_max, prev_min) = prior
            .first()
            .map(|m| (m.total_profit_loss, m.max_profit, m.max_loss))
            .unwrap_or((0.0, 0.0, 0.0));
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_metrics SET total_profit_loss = ?, max_profit = ?, max_loss = ?, updated_at = ? WHERE bot_id = ?"#,
                (
                    prev_total + pnl_f,
                    prev_max.max(pnl_f),
                    prev_min.min(pnl_f),
                    CqlTimestamp(Utc::now().timestamp_millis()),
                    bot_id,
                ),
                Consistency::Quorum,
            )
            .await
            .map_err(|e| anyhow!("update metrics: {e}"))?;
    } else {
        // Opening fill: count it only.
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1 WHERE bot_id = ?"#,
                (bot_id,),
                Consistency::Quorum,
            )
            .await
            .map_err(|e| anyhow!("update counters: {e}"))?;
    }

    Ok(TradeRecordOutcome {
        realized_pnl: profit_loss,
        notional: total_amount,
        is_sell,
        recorded: true,
    })
}

/// Best-effort: roll a confirmed fill's realized PnL + notional into the daily
/// risk metrics (`risk_daily_metrics`) at both user and bot scope, so the
/// daily-loss and give-back circuit breakers see autonomous engine trades (the
/// engine path previously never called `record_daily_trade`, leaving those
/// breakers blind to engine bots). Logs and swallows errors.
pub async fn record_daily_metrics_best_effort(
    cassandra: std::sync::Arc<CassandraClient>,
    org_id: Option<Uuid>,
    user_id: Uuid,
    bot_id: Uuid,
    outcome: &TradeRecordOutcome,
) {
    if !outcome.recorded {
        return;
    }
    let service = crate::risk::RiskService::new(cassandra);
    for (scope_type, scope_id) in [("user", user_id), ("bot", bot_id)] {
        if let Err(err) = service
            .record_daily_trade(org_id, user_id, scope_type, scope_id, outcome.notional, outcome.realized_pnl)
            .await
        {
            tracing::warn!(
                %bot_id, scope_type, error = ?err,
                "record_daily_metrics_best_effort: failed to update risk_daily_metrics — daily-loss/give-back breakers may undercount this fill"
            );
        }
    }
}

/// Record a trade that was *attempted but did not fill* — e.g. the broker
/// (Binance testnet, etc.) rejected the order, a risk gate denied it, or the
/// order never settled. The user explicitly wants these visible in the
/// dashboard history with the failure reason instead of silently vanishing.
///
/// Writes a `status = 'FAILED'` row into `trading_history` carrying the
/// `error_message`, but deliberately does NOT touch `bot_performance_counters`
/// / `bot_performance_metrics`: a failed attempt is not a real trade, so it
/// must not move win-rate or PnL. Every analytical reader (cost basis, ML
/// feedback, copy-trade mirroring) filters these rows out via
/// [`is_failed_status`]; only the history/reports display surfaces them.
///
/// Best-effort like [`record_bot_trade`]: callers log and continue on error so
/// a recording hiccup never masks the original trade failure.
pub async fn record_failed_trade(
    cassandra: &CassandraClient,
    bot_id: Uuid,
    side: OrderSide,
    attempted_quantity: Decimal,
    attempted_price: Decimal,
    error_message: &str,
) -> Result<()> {
    let order_type = if matches!(side, OrderSide::Sell) {
        "SELL"
    } else {
        "BUY"
    };
    // attempted_price may be ZERO when the failure happened before we priced
    // the market (e.g. market-data fetch failed). total_amount follows it.
    let total_amount = attempted_quantity.max(Decimal::ZERO) * attempted_price.max(Decimal::ZERO);
    // Cassandra rejects an empty string less gracefully than a trimmed one;
    // also cap the reason so a giant broker payload can't bloat the row.
    let reason: String = error_message.chars().take(900).collect();

    tracing::warn!(
        %bot_id,
        side = ?side,
        %attempted_quantity,
        %attempted_price,
        reason = %reason,
        "record_failed_trade: writing FAILED attempt to trading_history so it shows in dashboard history"
    );

    cassandra
        .execute_rows(
            r#"
            INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost, status, error_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
            (
                bot_id,
                CqlTimestamp(Utc::now().timestamp_millis()),
                Uuid::new_v4(),
                order_type,
                to_cassandra_decimal(&attempted_quantity)?,
                to_cassandra_decimal(&attempted_price)?,
                to_cassandra_decimal(&total_amount)?,
                to_cassandra_decimal(&Decimal::ZERO)?,
                to_cassandra_decimal(&attempted_price)?,
                to_cassandra_decimal(&Decimal::ZERO)?,
                to_cassandra_decimal(&Decimal::ZERO)?,
                TRADE_STATUS_FAILED,
                reason.as_str(),
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("insert failed trading_history: {e:#}"))?;

    Ok(())
}

/// Real-Cassandra check that a failed attempt is written AND reported as
/// written. Skipped unless `AGON_TEST_CASSANDRA` (e.g. `127.0.0.1:19042`) is set:
/// `AGON_TEST_CASSANDRA=127.0.0.1:19042 cargo test --lib failed_trade_is_recorded -- --ignored`
#[cfg(test)]
mod cassandra_write_tests {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn failed_trade_is_recorded() {
        let Ok(node) = std::env::var("AGON_TEST_CASSANDRA") else { return };
        let client = CassandraClient::new(vec![node], "writetest").await.expect("connect");
        let bot_id = Uuid::new_v4();
        record_failed_trade(&client, bot_id, OrderSide::Buy, Decimal::new(1, 2), Decimal::new(64000, 0), "test rejection")
            .await
            .unwrap_or_else(|e| panic!("a successful INSERT must not be reported as a failure: {e:#}"));
        let rows: Vec<(Option<String>, Option<String>)> = client
            .execute_typed(
                "SELECT status, error_message FROM trading_history WHERE bot_id = ?",
                (bot_id,),
                Consistency::Quorum,
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "the failed attempt is in the history");
        assert_eq!(rows[0].1.as_deref(), Some("test rejection"));
        println!("recorded: status={:?} error={:?}", rows[0].0, rows[0].1);
    }
}
