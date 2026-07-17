//! Live smoke test for the BloFin adapter against the venue's PUBLIC endpoints.
//!
//! Ignored by default (needs network, and BloFin's uptime is not our CI's
//! problem). Run explicitly when touching the adapter:
//!
//! ```sh
//! cargo test --test blofin_live_smoke -- --ignored --nocapture
//! ```
//!
//! No API key is needed: every endpoint exercised here is unauthenticated. This
//! covers what unit tests structurally cannot — that the real payload shapes
//! still parse, and that the contract→base-unit conversion lands on sane
//! numbers against live instrument metadata.

use epochalquant::brokers::blofin::BloFinBroker;
use epochalquant::brokers::traits::Broker;
use rust_decimal::Decimal;

fn public_broker() -> BloFinBroker {
    // Public endpoints ignore credentials; these are never sent anywhere signed.
    BloFinBroker::new("public".into(), "public".into(), "public".into())
}

#[tokio::test]
#[ignore = "hits the live BloFin public API"]
async fn symbols_are_linear_only_and_include_btc_usdt() {
    let symbols = public_broker().get_symbols().await.expect("get_symbols");
    assert!(symbols.contains(&"BTC-USDT".to_string()));
    // BTC-USD is an inverse contract and must never be offered: the engine
    // sizes in base units, which is meaningless for a coin-margined contract.
    assert!(
        !symbols.contains(&"BTC-USD".to_string()),
        "inverse contracts must be filtered out of the tradable universe"
    );
    println!("✅ {} linear instruments, inverse excluded", symbols.len());
}

#[tokio::test]
#[ignore = "hits the live BloFin public API"]
async fn market_data_reports_base_unit_volume() {
    let data = public_broker()
        .get_market_data("BTC-USDT")
        .await
        .expect("get_market_data");
    assert!(data.price > Decimal::ZERO);
    assert!(data.bid_price > Decimal::ZERO && data.ask_price > Decimal::ZERO);
    assert!(data.bid_price <= data.ask_price, "crossed book");

    // Volume must be in BTC, not contracts. Contract volume is 1000x larger
    // (0.001 BTC/contract), so a five-figure "BTC" 24h volume means we read the
    // wrong column.
    assert!(
        data.volume > Decimal::ZERO && data.volume < Decimal::from(1_000_000),
        "24h volume {} looks like contracts, not base units",
        data.volume
    );
    println!(
        "✅ BTC-USDT last={} bid={} ask={} vol24h={} BTC",
        data.price, data.bid_price, data.ask_price, data.volume
    );
}

#[tokio::test]
#[ignore = "hits the live BloFin public API"]
async fn klines_are_chronological_and_deep_enough_to_seed_long_mas() {
    // 900 bars > the MA-800 seed the engine needs; a venue capped at 100 would
    // strand a long-MA bot in WARMUP forever.
    let klines = public_broker()
        .get_klines("BTC-USDT", "1m", Some(900))
        .await
        .expect("get_klines");
    assert_eq!(klines.len(), 900, "venue must serve the full requested depth");

    for pair in klines.windows(2) {
        assert!(
            pair[0].open_time < pair[1].open_time,
            "klines must be oldest-first"
        );
    }
    let last = klines.last().unwrap();
    assert!(last.high >= last.low && last.close > Decimal::ZERO);
    println!(
        "✅ {} bars, {} → {}, last close={}",
        klines.len(),
        klines[0].open_time,
        last.open_time,
        last.close
    );
}

#[tokio::test]
#[ignore = "hits the live BloFin public API"]
async fn symbol_filters_are_expressed_in_base_units() {
    let filters = public_broker()
        .get_symbol_filters("BTC-USDT")
        .await
        .expect("get_symbol_filters")
        .expect("BTC-USDT publishes filters");

    // lotSize 0.1 contracts * contractValue 0.001 BTC = 0.0001 BTC.
    assert_eq!(filters.step_size, Some("0.0001".parse().unwrap()));
    assert_eq!(filters.min_qty, Some("0.0001".parse().unwrap()));
    assert_eq!(filters.tick_size, Some("0.1".parse().unwrap()));
    println!(
        "✅ step={:?} min_qty={:?} tick={:?} (base units)",
        filters.step_size, filters.min_qty, filters.tick_size
    );
}

#[tokio::test]
#[ignore = "hits the live BloFin public API"]
async fn unknown_and_inverse_instruments_fail_loudly() {
    let broker = public_broker();
    let err = broker
        .get_symbol_filters("NOTREAL-USDT")
        .await
        .expect_err("unknown instrument must error");
    assert!(err.to_string().contains("unknown instrument"));

    // Inverse instruments resolve but publish no usable base-unit filters.
    assert!(
        broker.get_symbol_filters("BTC-USD").await.unwrap().is_none(),
        "inverse contracts must not report base-unit filters"
    );
    println!("✅ unknown → error, inverse → no filters");
}
