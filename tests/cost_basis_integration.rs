//! DB-gated integration test for the fill-recording + cost-basis money path.
//!
//! This exercises the REAL path: `record_bot_trade` writes a buy and a sell to
//! Cassandra's `trading_history`, and on the sell re-reads history to compute
//! FIFO realized PnL. The pure FIFO math is unit-tested in
//! `src/api/trading.rs`; this test verifies the end-to-end DB round trip.
//!
//! It is `#[ignore]`d by default (so CI without a database stays green) and
//! additionally skips when `CASSANDRA_NODES` is unset. To run it against a live
//! Cassandra/Scylla:
//!
//! ```sh
//! CASSANDRA_NODES=127.0.0.1:9042 cargo test --test cost_basis_integration -- --ignored
//! ```
//!
//! `CassandraClient::from_env()` creates the keyspace + schema, so the test is
//! self-contained: it records trades under a fresh random `bot_id` and asserts
//! the realized PnL.

use epochalquant::brokers::traits::{BrokerType, OrderSide};
use epochalquant::database::cassandra::CassandraClient;
use epochalquant::trading::trade_recording::record_bot_trade;
use rust_decimal::Decimal;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a live Cassandra; set CASSANDRA_NODES and run with --ignored"]
async fn buy_then_sell_realizes_fifo_pnl() {
    if std::env::var("CASSANDRA_NODES").is_err() {
        eprintln!("skipping buy_then_sell_realizes_fifo_pnl: CASSANDRA_NODES not set");
        return;
    }
    let cassandra = match CassandraClient::from_env().await {
        Ok(c) => c,
        Err(err) => {
            eprintln!("skipping: cannot connect to Cassandra: {err}");
            return;
        }
    };

    let bot_id = Uuid::new_v4();
    let broker = BrokerType::BinanceSpot;
    let one = Decimal::new(1, 0);
    let zero = Some(Decimal::ZERO);

    // Buy 1 @ 100, no fees → opens a cost-basis lot of 100.
    record_bot_trade(
        &cassandra,
        bot_id,
        &broker,
        OrderSide::Buy,
        one,
        Decimal::new(100, 0),
        None,
        zero,
        zero,
        None,
    )
    .await
    .expect("record buy");

    // Sell 1 @ 150, no fees → realized PnL = 150 - 100 = 50.
    let outcome = record_bot_trade(
        &cassandra,
        bot_id,
        &broker,
        OrderSide::Sell,
        one,
        Decimal::new(150, 0),
        None,
        zero,
        zero,
        None,
    )
    .await
    .expect("record sell");

    assert!(outcome.is_sell, "the sell should be recorded as a sell");
    assert_eq!(
        outcome.realized_pnl,
        Decimal::new(50, 0),
        "FIFO realized PnL should be 150 - 100 = 50"
    );
}
