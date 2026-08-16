//! Local reproduction for "Balanced Shield bot never calculates indicators and
//! shows nothing in history".
//!
//! Balanced Shield is a TREND-FILTER strategy: `trend_filter_ma_bars = 800`.
//! The engine drives it ENTIRELY off `calculate_sma(800)` — and the standard
//! indicator strategy does NOT run for trend-filter bots. `calculate_sma(800)`
//! needs >= 800 price points; if the seed fetch only loaded 200, the SMA is
//! `None`, the engine records a "Warming up" decision and returns WITHOUT
//! trading. Result the user sees: no indicators, empty history — for hours/days
//! until 800 live bars accumulate.
//!
//! This test hits Binance's PUBLIC klines REST endpoint (no auth, no DB) the
//! same way the engine's seed path does, then reproduces the bug (200 bars) and
//! verifies the fix (>=800 bars). Network-gated so offline CI skips it.
//!
//! ```sh
//! cargo test --test warmup_repro -- --ignored --nocapture
//! ```

use epochalquant::brokers::factory::{BrokerConfig, BrokerFactory};
use epochalquant::brokers::traits::{Broker, BrokerType};
use epochalquant::trading::indicators::TechnicalIndicatorCalculator;

const BALANCED_SHIELD_MA_BARS: usize = 800;

fn binance_spot() -> std::sync::Arc<dyn Broker> {
    BrokerFactory::create_broker(BrokerConfig {
        broker_type: BrokerType::BinanceSpot,
        api_key: "public_data".to_string(),
        secret_key: "public_data".to_string(),
        passphrase: Some("public_data".to_string()),
        is_testnet: false,
        gmx_chain_id: None,
        onchain: None,
    })
    .expect("create binance spot broker")
}

async fn seed_calculator(limit: u32) -> TechnicalIndicatorCalculator {
    let broker = binance_spot();
    let klines = broker
        .get_klines("BTCUSDT", "1m", Some(limit))
        .await
        .expect("fetch klines from Binance public API");
    eprintln!("seeded calculator with {} klines (requested {})", klines.len(), limit);
    let mut calc = TechnicalIndicatorCalculator::default();
    for k in &klines {
        calc.add_price_data(k.open, k.close, k.volume, k.high, k.low);
    }
    calc
}

/// THE BUG: seeding only 200 bars (what `initialize_calculator_for_bot` does
/// today) leaves an 800-bar trend MA uncomputable → the bot can never leave
/// WARMUP on its first bar.
#[tokio::test]
#[ignore = "hits Binance public API; run explicitly"]
async fn balanced_shield_stuck_in_warmup_with_200_bar_seed() {
    let calc = seed_calculator(200).await;
    let sma = calc.calculate_sma(BALANCED_SHIELD_MA_BARS);
    eprintln!("calculate_sma(800) after 200-bar seed = {:?}", sma);
    assert!(
        sma.is_none(),
        "reproduction failed to reproduce: SMA(800) computed from only 200 bars?"
    );
}

/// THE FIX: seeding >= the trend-MA window lets the bot evaluate the gate on its
/// very first bar — so it can trade immediately instead of waiting ~10h+ for
/// live bars to accumulate.
#[tokio::test]
#[ignore = "hits Binance public API; run explicitly"]
async fn balanced_shield_can_compute_trend_after_adequate_seed() {
    // Mirror the fix: max(200, trend_filter_ma_bars + buffer), capped at 1000.
    let limit = (BALANCED_SHIELD_MA_BARS as u32 + 5).clamp(200, 1000);
    let calc = seed_calculator(limit).await;
    let sma = calc.calculate_sma(BALANCED_SHIELD_MA_BARS);
    eprintln!("calculate_sma(800) after {}-bar seed = {:?}", limit, sma);
    assert!(
        sma.is_some(),
        "after seeding >= 800 bars, SMA(800) should compute so the bot can trade on bar 1"
    );
}
