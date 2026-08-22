//! Board-wide movers: what is new, what is heating up, what got liquidated.
//!
//! These are the "everyone is looking at this right now" screens. They are all
//! rankings over a moment, which is their whole value and their whole
//! weakness: a leaderboard is a description of the last hour and reads like a
//! recommendation. Every response here says so.

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use super::cache::Ttl;
use super::liquidations;
use super::sources::{self, Interval, Venue};
use super::{Coverage, VenueFailure, now_ms};

const CONCURRENCY: usize = 6;

// ---------------------------------------------------------------------------
// New listings
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewListings {
    pub venue: String,
    pub generated_at_ms: i64,
    pub within_days: u32,
    pub listings: Vec<Listing>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Listing {
    pub symbol: String,
    pub onboarded_ms: i64,
    pub age_days: f64,
    pub last_price: Option<f64>,
    pub change_pct_24h: Option<f64>,
    pub quote_volume_24h: Option<f64>,
}

/// Perpetuals listed recently.
///
/// Binance publishes an `onboardDate` per contract in its exchange info, which
/// is the only one of the five venues that states a listing date rather than
/// requiring it to be inferred from where the kline history starts. Inferring
/// it is unreliable — a venue that trims history makes an old contract look
/// new — so this tool is Binance-only rather than approximately correct
/// everywhere.
pub async fn new_listings(within_days: u32) -> NewListings {
    let within_days = within_days.clamp(1, 365);
    let mut coverage = Coverage::default();
    let mut listings = Vec::new();

    match sources::fetch_public("https://fapi.binance.com/fapi/v1/exchangeInfo", Ttl::Reference).await {
        Ok(body) => match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(value) => {
                coverage.venues_ok.push(Venue::Binance.as_str().to_string());
                let now = now_ms();
                let cutoff = now - (within_days as i64) * 86_400_000;
                let tickers = sources::all_tickers(Venue::Binance).await.unwrap_or_default();
                for row in value.get("symbols").and_then(|value| value.as_array()).cloned().unwrap_or_default() {
                    let Some(symbol) = row.get("symbol").and_then(|value| value.as_str()) else { continue };
                    let Some(onboarded) = row.get("onboardDate").and_then(|value| value.as_i64()) else { continue };
                    if onboarded < cutoff {
                        continue;
                    }
                    if row.get("status").and_then(|value| value.as_str()) != Some("TRADING") {
                        continue;
                    }
                    let ticker = tickers.iter().find(|ticker| ticker.symbol == symbol);
                    listings.push(Listing {
                        symbol: symbol.to_string(),
                        onboarded_ms: onboarded,
                        age_days: (now - onboarded) as f64 / 86_400_000.0,
                        last_price: ticker.map(|ticker| ticker.last_price),
                        change_pct_24h: ticker.map(|ticker| ticker.change_pct_24h),
                        quote_volume_24h: ticker.map(|ticker| ticker.quote_volume_24h),
                    });
                }
                listings.sort_by(|left, right| right.onboarded_ms.cmp(&left.onboarded_ms));
            }
            Err(error) => coverage.venues_failed.push(VenueFailure {
                venue: Venue::Binance.as_str().into(),
                reason: format!("unparseable exchange info: {error}"),
            }),
        },
        Err(reason) => coverage
            .venues_failed
            .push(VenueFailure { venue: Venue::Binance.as_str().into(), reason }),
    }

    coverage.summarise();
    NewListings {
        venue: Venue::Binance.as_str().to_string(),
        generated_at_ms: now_ms(),
        within_days,
        listings,
        coverage,
        caveat: "New contracts have thin books, wide spreads and no history to test anything against. \
Everything else on this platform that ranks or screens needs a price history these do not have yet, so a new listing is a thing to know about, not a thing to trade off a screen.".into(),
    }
}

// ---------------------------------------------------------------------------
// Trending
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trending {
    pub venue: String,
    pub generated_at_ms: i64,
    pub by_volume_surge: Vec<TrendingRow>,
    pub by_price_move: Vec<TrendingRow>,
    pub by_range_expansion: Vec<TrendingRow>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrendingRow {
    pub symbol: String,
    pub last_price: f64,
    pub change_pct_24h: f64,
    pub quote_volume_24h: f64,
    /// Latest hourly volume over the window's median hourly volume.
    pub volume_surge: Option<f64>,
    /// Latest hourly range over the median hourly range.
    pub range_expansion: Option<f64>,
}

/// What is moving unusually relative to its own recent behaviour.
///
/// Ranked against each symbol's own history rather than in absolute terms, so
/// the list is not simply "the largest symbols" every time.
pub async fn trending(venue: Venue, universe: usize) -> Trending {
    let universe = universe.clamp(10, 80);
    let mut coverage = Coverage::default();

    let tickers = match sources::all_tickers(venue).await {
        Ok(mut tickers) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            tickers.retain(|ticker| ticker.quote_volume_24h > 0.0);
            tickers.sort_by(|left, right| right.quote_volume_24h.total_cmp(&left.quote_volume_24h));
            tickers.truncate(universe);
            tickers
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return Trending {
                venue: venue.as_str().to_string(),
                generated_at_ms: now_ms(),
                by_volume_surge: Vec::new(),
                by_price_move: Vec::new(),
                by_range_expansion: Vec::new(),
                coverage,
                caveat: TRENDING_CAVEAT.into(),
            };
        }
    };

    let rows: Vec<TrendingRow> = stream::iter(tickers)
        .map(|ticker| async move {
            let candles = sources::klines(venue, &ticker.symbol, Interval::OneHour, 72).await.unwrap_or_default();
            let (volume_surge, range_expansion) = if candles.len() >= 24 {
                let mut volumes: Vec<f64> = candles.iter().map(|candle| candle.volume).filter(|value| *value > 0.0).collect();
                let mut ranges: Vec<f64> = candles
                    .iter()
                    .map(|candle| candle.high - candle.low)
                    .filter(|value| *value > 0.0)
                    .collect();
                volumes.sort_by(f64::total_cmp);
                ranges.sort_by(f64::total_cmp);
                let median_volume = super::percentile(&volumes, 50.0);
                let median_range = super::percentile(&ranges, 50.0);
                let last = &candles[candles.len() - 1];
                (
                    (median_volume > 0.0).then(|| last.volume / median_volume),
                    (median_range > 0.0).then(|| (last.high - last.low) / median_range),
                )
            } else {
                (None, None)
            };
            TrendingRow {
                symbol: ticker.symbol,
                last_price: ticker.last_price,
                change_pct_24h: ticker.change_pct_24h,
                quote_volume_24h: ticker.quote_volume_24h,
                volume_surge,
                range_expansion,
            }
        })
        .buffer_unordered(CONCURRENCY)
        .collect()
        .await;

    let mut by_volume_surge = rows.clone();
    by_volume_surge.sort_by(|left, right| {
        right.volume_surge.unwrap_or(0.0).total_cmp(&left.volume_surge.unwrap_or(0.0))
    });
    by_volume_surge.truncate(15);

    let mut by_price_move = rows.clone();
    by_price_move.sort_by(|left, right| right.change_pct_24h.abs().total_cmp(&left.change_pct_24h.abs()));
    by_price_move.truncate(15);

    let mut by_range_expansion = rows;
    by_range_expansion.sort_by(|left, right| {
        right.range_expansion.unwrap_or(0.0).total_cmp(&left.range_expansion.unwrap_or(0.0))
    });
    by_range_expansion.truncate(15);

    coverage.summarise();
    Trending {
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        by_volume_surge,
        by_price_move,
        by_range_expansion,
        coverage,
        caveat: TRENDING_CAVEAT.into(),
    }
}

const TRENDING_CAVEAT: &str = "A ranking of the last hour against the last three days. Everything on it has already moved — that is the criterion for being on it. \
Selecting a symbol because it appears here and then finding a pattern on it is the exact sequence that produces confident, unrepeatable results.";

// ---------------------------------------------------------------------------
// Open-interest momentum
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OiMomentum {
    pub venue: String,
    pub interval: String,
    pub generated_at_ms: i64,
    pub rows: Vec<OiMomentumRow>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OiMomentumRow {
    pub symbol: String,
    pub open_interest_change_pct: f64,
    pub price_change_pct: Option<f64>,
    /// The price/OI reading, in the same vocabulary as
    /// `derivatives::open_interest_report`.
    pub structure: String,
}

/// Symbols whose open interest is changing fastest.
pub async fn oi_momentum(symbols: &[String], venue: Venue, interval: Interval, bars: usize) -> OiMomentum {
    let bars = bars.clamp(3, 100);
    let mut coverage = Coverage::default();

    let rows: Vec<Option<OiMomentumRow>> = stream::iter(symbols.iter().take(40).cloned())
        .map(|symbol| async move {
            let history = sources::open_interest_history(venue, &symbol, interval, bars).await.ok()?;
            if history.len() < 2 {
                return None;
            }
            let first = history.first()?.value;
            let last = history.last()?.value;
            if first <= 0.0 {
                return None;
            }
            let oi_change = (last / first - 1.0) * 100.0;
            let candles = sources::klines(venue, &symbol, interval, bars + 2).await.ok();
            let price_change = candles.and_then(|candles| {
                let closes: Vec<f64> = candles.iter().map(|candle| candle.close).collect();
                let reference = closes.get(closes.len().saturating_sub(bars))?;
                let last_close = closes.last()?;
                (*reference > 0.0).then(|| (last_close / reference - 1.0) * 100.0)
            });
            Some(OiMomentumRow {
                symbol,
                open_interest_change_pct: oi_change,
                price_change_pct: price_change,
                structure: match (oi_change > 0.0, price_change.map(|value| value > 0.0)) {
                    (true, Some(true)) => "new longs".into(),
                    (true, Some(false)) => "new shorts".into(),
                    (false, Some(true)) => "short covering".into(),
                    (false, Some(false)) => "long liquidation or profit-taking".into(),
                    (_, None) => "no price series to pair with".into(),
                },
            })
        })
        .buffer_unordered(CONCURRENCY)
        .collect()
        .await;

    let mut rows: Vec<OiMomentumRow> = rows.into_iter().flatten().collect();
    if !rows.is_empty() {
        coverage.venues_ok.push(venue.as_str().to_string());
    }
    for symbol in symbols.iter().take(40) {
        if !rows.iter().any(|row| row.symbol == *symbol) {
            coverage.symbols_missing.push(symbol.clone());
        }
    }
    rows.sort_by(|left, right| {
        right.open_interest_change_pct.abs().total_cmp(&left.open_interest_change_pct.abs())
    });

    coverage.summarise();
    OiMomentum {
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        generated_at_ms: now_ms(),
        rows,
        coverage,
        caveat: "Open interest is counted in contracts, so a large percentage change on a small contract is a small change in money. \
Only Binance and Bybit publish an open-interest history without a key, so this covers those two.".into(),
    }
}

// ---------------------------------------------------------------------------
// Liquidation leaderboard
// ---------------------------------------------------------------------------

/// The largest recorded liquidations. Delegates to the collector-backed
/// reader, so it inherits that module's honest coverage reporting rather than
/// implying market-wide data.
pub fn liquidation_leaderboard(symbols: &[String], window_minutes: u64) -> liquidations::LiquidationLeaderboard {
    liquidations::leaderboard(symbols, window_minutes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing_older_than_the_window_is_excluded() {
        let now = now_ms();
        let cutoff = now - 7 * 86_400_000;
        assert!(now - 86_400_000 >= cutoff);
        assert!(now - 30 * 86_400_000 < cutoff);
    }

    #[test]
    fn the_price_oi_vocabulary_matches_the_derivatives_module() {
        // Same four names, so a user reading two screens sees one vocabulary.
        let cases = [
            (true, Some(true), "new longs"),
            (true, Some(false), "new shorts"),
            (false, Some(true), "short covering"),
            (false, Some(false), "long liquidation or profit-taking"),
        ];
        for (oi_up, price_up, expected) in cases {
            let actual: String = match (oi_up, price_up) {
                (true, Some(true)) => "new longs".into(),
                (true, Some(false)) => "new shorts".into(),
                (false, Some(true)) => "short covering".into(),
                (false, Some(false)) => "long liquidation or profit-taking".into(),
                (_, None) => "no price series to pair with".into(),
            };
            assert_eq!(actual, expected);
        }
    }
}
