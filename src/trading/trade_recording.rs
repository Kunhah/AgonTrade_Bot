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
use scylla::value::CqlTimestamp;
use scylla::DeserializeRow;
use uuid::Uuid;

use crate::api::trading::{
    build_open_cost_basis_lots, consume_cost_basis_lots, fee_cost_for_trade, network_cost_for_trade,
    trade_net_proceeds, CostBasisLot, HistoricalTradeCostRow,
};
use crate::brokers::traits::{BrokerType, OrderSide};
use crate::database::cassandra::CassandraClient;
use crate::database::cassandra_helpers::to_cassandra_decimal;

/// `bot_performance_metrics` stores PnL columns as CQL `double` (see the
/// CREATE TABLE in `database::cassandra`), so read/write them as `f64` — this
/// matches the detail-endpoint reader in `api::trading_bots`.
#[derive(Debug, DeserializeRow)]
struct MetricsRow {
    total_profit_loss: f64,
    max_profit: f64,
    max_loss: f64,
}

/// Cassandra-only twin of `api::trading::load_open_cost_basis_lots` (which
/// takes the full `AppState`). Reads the bot's open BUY lots from
/// `trading_history` so a SELL can be matched against its cost basis.
async fn load_open_cost_basis_lots(
    cassandra: &CassandraClient,
    bot_id: Uuid,
) -> Result<Vec<CostBasisLot>> {
    let query = r#"
        SELECT order_type, quantity, total_amount, execution_fee_cost, network_cost
        FROM trading_history
        WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<HistoricalTradeCostRow> = cassandra
        .execute_typed(query, (bot_id, 5000_i64), Consistency::Quorum)
        .await
        .map_err(|e| anyhow!("load cost basis lots: {e}"))?;
    build_open_cost_basis_lots(rows).map_err(|e| anyhow!(e))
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
) -> Result<()> {
    if filled_quantity <= Decimal::ZERO || executed_price <= Decimal::ZERO {
        return Ok(());
    }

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
        let mut lots = load_open_cost_basis_lots(cassandra, bot_id)
            .await
            .unwrap_or_default();
        match consume_cost_basis_lots(&mut lots, filled_quantity) {
            Ok(entry_cost_basis) => {
                trade_net_proceeds(total_amount, execution_fee_cost, network_cost) - entry_cost_basis
            }
            Err(_) => Decimal::ZERO,
        }
    } else {
        Decimal::ZERO
    };

    let insert_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("insert trading_history: {e}"))?;

    if is_sell {
        let win = if profit_loss > Decimal::ZERO { 1_i64 } else { 0_i64 };
        cassandra
            .execute_rows(
                r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1, winning_trades = winning_trades + ? WHERE bot_id = ?"#,
                (win, bot_id),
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

    Ok(())
}
