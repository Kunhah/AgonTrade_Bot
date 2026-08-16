//! Persist options fills and maintain net positions with realized PnL.
//!
//! Two Cassandra tables (see `database::cassandra` schema):
//!   * `option_orders`    — append-only fill log per user (time-series).
//!   * `option_positions` — net position per user+instrument, average-cost
//!     basis, with accumulated realized PnL.
//!
//! Accounting is gross of fees (matches the dashboard's PnL convention in
//! [`crate::trading::trade_recording`]). Prices are the option *premium* in the
//! underlying's units (Deribit quotes BTC options in BTC), so realized and
//! unrealized PnL are in that same unit.
//!
//! Best-effort: callers log and continue on error so a persistence hiccup never
//! fails an already-executed trade.

use anyhow::{anyhow, Result};
use chrono::Utc;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;

use crate::database::cassandra::CassandraClient;
use crate::database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal};

/// One row from `option_positions`.
#[derive(Debug, DeserializeRow)]
pub struct OptionPositionRow {
    pub instrument_name: String,
    pub underlying: String,
    pub net_quantity: CqlDecimal,
    pub avg_entry_price: CqlDecimal,
    pub realized_pnl: CqlDecimal,
}

/// One row from `option_orders`.
#[derive(Debug, DeserializeRow)]
pub struct OptionOrderRow {
    pub timestamp: CqlTimestamp,
    pub order_id: String,
    pub instrument_name: String,
    pub underlying: String,
    pub side: String,
    pub quantity: CqlDecimal,
    pub price: CqlDecimal,
    pub paper: bool,
    pub strategy: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct PosState {
    net_quantity: CqlDecimal,
    avg_entry_price: CqlDecimal,
    realized_pnl: CqlDecimal,
}

/// Average-cost position update. `fill_qty` is SIGNED (+buy / −sell). Returns
/// `(new_net, new_avg, new_realized)`.
///
/// Long convention: `net > 0` long, `net < 0` short. Realized PnL accrues only
/// when a fill reduces the open position; the average entry is the cost basis
/// of the currently-open quantity. A fill that flips the sign closes the old
/// side (realizing PnL on the closed amount) and opens the remainder at the new
/// price.
pub fn apply_fill(
    old_net: Decimal,
    old_avg: Decimal,
    old_realized: Decimal,
    fill_qty: Decimal,
    price: Decimal,
) -> (Decimal, Decimal, Decimal) {
    if fill_qty.is_zero() {
        return (old_net, old_avg, old_realized);
    }
    let same_direction =
        old_net.is_zero() || (old_net.is_sign_positive() == fill_qty.is_sign_positive());

    if same_direction {
        // Opening or adding to the position — weighted-average the entry price.
        let new_net = old_net + fill_qty;
        let old_abs = old_net.abs();
        let add_abs = fill_qty.abs();
        let denom = old_abs + add_abs;
        let new_avg = if denom.is_zero() {
            Decimal::ZERO
        } else {
            (old_avg * old_abs + price * add_abs) / denom
        };
        return (new_net, new_avg, old_realized);
    }

    // Reducing / closing / flipping — realize PnL on the closed quantity.
    let closing = old_net.abs().min(fill_qty.abs());
    let sign = if old_net.is_sign_positive() {
        Decimal::ONE
    } else {
        -Decimal::ONE
    };
    let realized_delta = closing * (price - old_avg) * sign;
    let new_realized = old_realized + realized_delta;
    let new_net = old_net + fill_qty;
    let new_avg = if new_net.is_zero() {
        Decimal::ZERO
    } else if new_net.is_sign_positive() != old_net.is_sign_positive() {
        // Flipped past flat — the leftover opens a fresh position at `price`.
        price
    } else {
        old_avg
    };
    (new_net, new_avg, new_realized)
}

/// Derive the underlying ("BTC"/"ETH") from a Deribit instrument name.
fn underlying_of(instrument_name: &str) -> String {
    instrument_name
        .split('-')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase()
}

/// Record one confirmed options fill: append to `option_orders` and fold it
/// into the net `option_positions` row. Returns the realized PnL booked by this
/// fill (in premium/coin units) — non-zero only when the fill reduces or closes
/// an open position.
#[allow(clippy::too_many_arguments)]
pub async fn record_option_fill(
    cassandra: &CassandraClient,
    user_id: &str,
    instrument_name: &str,
    side: &str,
    quantity: f64,
    price: f64,
    paper: bool,
    order_id: &str,
    strategy: Option<&str>,
) -> Result<Decimal> {
    if !(quantity.is_finite() && quantity > 0.0) {
        return Ok(Decimal::ZERO);
    }
    let qty = Decimal::from_f64(quantity).ok_or_else(|| anyhow!("bad quantity {quantity}"))?;
    let px = Decimal::from_f64(price.max(0.0)).unwrap_or(Decimal::ZERO);
    let underlying = underlying_of(instrument_name);

    cassandra
        .execute_rows(
            r#"
            INSERT INTO option_orders
                (user_id, timestamp, order_id, instrument_name, underlying, side, quantity, price, paper, strategy)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
            (
                user_id,
                CqlTimestamp(Utc::now().timestamp_millis()),
                order_id,
                instrument_name,
                underlying.as_str(),
                side,
                to_cassandra_decimal(&qty)?,
                to_cassandra_decimal(&px)?,
                paper,
                strategy.unwrap_or(""),
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("insert option_orders: {e}"))?;

    // Read-modify-write the net position. (Single-writer-per-user in practice;
    // concurrent fills on the same instrument could race — acceptable for v1,
    // same trade-off as bot_performance_metrics.)
    let prior: Vec<PosState> = cassandra
        .execute_typed(
            r#"SELECT net_quantity, avg_entry_price, realized_pnl FROM option_positions WHERE user_id = ? AND instrument_name = ?"#,
            (user_id, instrument_name),
            Consistency::Quorum,
        )
        .await
        .unwrap_or_default();
    let (old_net, old_avg, old_realized) = match prior.into_iter().next() {
        Some(p) => (
            from_cassandra_decimal(p.net_quantity)?,
            from_cassandra_decimal(p.avg_entry_price)?,
            from_cassandra_decimal(p.realized_pnl)?,
        ),
        None => (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO),
    };

    let signed = if side.eq_ignore_ascii_case("sell") {
        -qty
    } else {
        qty
    };
    let (net, avg, realized) = apply_fill(old_net, old_avg, old_realized, signed, px);

    cassandra
        .execute_rows(
            r#"
            UPDATE option_positions
               SET net_quantity = ?, avg_entry_price = ?, realized_pnl = ?, underlying = ?, updated_at = ?
             WHERE user_id = ? AND instrument_name = ?
            "#,
            (
                to_cassandra_decimal(&net)?,
                to_cassandra_decimal(&avg)?,
                to_cassandra_decimal(&realized)?,
                underlying.as_str(),
                CqlTimestamp(Utc::now().timestamp_millis()),
                user_id,
                instrument_name,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("update option_positions: {e}"))?;

    Ok(realized - old_realized)
}

/// All position rows for a user (including flat ones; callers filter).
pub async fn read_positions(
    cassandra: &CassandraClient,
    user_id: &str,
) -> Result<Vec<OptionPositionRow>> {
    cassandra
        .execute_typed(
            r#"SELECT instrument_name, underlying, net_quantity, avg_entry_price, realized_pnl FROM option_positions WHERE user_id = ?"#,
            (user_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("read option_positions: {e}"))
}

/// Recent fills for a user, newest first.
pub async fn read_orders(
    cassandra: &CassandraClient,
    user_id: &str,
    limit: i32,
) -> Result<Vec<OptionOrderRow>> {
    cassandra
        .execute_typed(
            r#"SELECT timestamp, order_id, instrument_name, underlying, side, quantity, price, paper, strategy FROM option_orders WHERE user_id = ? LIMIT ?"#,
            (user_id, limit),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| anyhow!("read option_orders: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(x: f64) -> Decimal {
        Decimal::from_f64(x).unwrap()
    }

    #[test]
    fn opens_long_and_averages_in() {
        // Buy 1 @ 0.04, then buy 1 @ 0.06 → net 2 @ avg 0.05.
        let (n, a, r) = apply_fill(Decimal::ZERO, Decimal::ZERO, Decimal::ZERO, d(1.0), d(0.04));
        assert_eq!(n, d(1.0));
        assert_eq!(a, d(0.04));
        assert_eq!(r, Decimal::ZERO);
        let (n, a, r) = apply_fill(n, a, r, d(1.0), d(0.06));
        assert_eq!(n, d(2.0));
        assert_eq!(a, d(0.05));
        assert_eq!(r, Decimal::ZERO);
    }

    #[test]
    fn closing_long_realizes_pnl() {
        // Long 2 @ 0.05, sell 1 @ 0.08 → realized +0.03, net 1, avg unchanged.
        let (n, a, r) = apply_fill(d(2.0), d(0.05), Decimal::ZERO, d(-1.0), d(0.08));
        assert_eq!(n, d(1.0));
        assert_eq!(a, d(0.05));
        assert_eq!(r, d(0.03));
    }

    #[test]
    fn closing_short_realizes_pnl() {
        // Short 1 @ 0.05 (sold premium), buy back 1 @ 0.02 → realized +0.03, flat.
        let (n, a, r) = apply_fill(d(-1.0), d(0.05), Decimal::ZERO, d(1.0), d(0.02));
        assert_eq!(n, Decimal::ZERO);
        assert_eq!(a, Decimal::ZERO);
        assert_eq!(r, d(0.03));
    }

    #[test]
    fn flipping_sign_realizes_then_reopens() {
        // Long 1 @ 0.05, sell 3 @ 0.08 → close 1 (+0.03), open short 2 @ 0.08.
        let (n, a, r) = apply_fill(d(1.0), d(0.05), Decimal::ZERO, d(-3.0), d(0.08));
        assert_eq!(n, d(-2.0));
        assert_eq!(a, d(0.08));
        assert_eq!(r, d(0.03));
    }
}
