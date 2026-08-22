//! Open interest, funding and the readings built on them.
//!
//! These are the two series that separate a derivatives market from a spot
//! one, and both are published by the venue, so almost everything here is
//! `Observed` or simple arithmetic on observed values.
//!
//! The one judgement call in the module is [`funding_prediction`], which
//! projects the *next* settlement. It is marked `Modelled` and states its
//! assumption, because a predicted rate rendered in the same colour as a
//! settled one is the kind of thing that gets quoted back as fact.

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use super::sources::{self, Interval, Venue};
use super::{Coverage, Measure, VenueFailure, now_ms, z_score};

/// Settlements per day on the venues here. All three settle every eight hours
/// for the major perpetuals; symbols on odd schedules will be annualised
/// slightly wrong, which is why the annualised figure carries a caveat rather
/// than being presented as a yield.
const SETTLEMENTS_PER_DAY: f64 = 3.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenInterestReport {
    pub symbol: String,
    pub venue: String,
    pub interval: String,
    pub generated_at_ms: i64,
    pub latest: Option<f64>,
    pub latest_usd: Option<f64>,
    /// Change over the window, in percent.
    pub change_pct: Option<f64>,
    /// Change per bar, in percent — the "OI delta" series.
    pub deltas: Vec<OpenInterestDelta>,
    /// The latest change measured against its own history.
    pub delta_zscore: Option<f64>,
    /// What OI and price did together over the window, in words. This is the
    /// only interpretation offered, and it is a definition rather than a
    /// forecast.
    pub structure: String,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct OpenInterestDelta {
    pub time_ms: i64,
    pub open_interest: f64,
    pub change_pct: f64,
    pub price: Option<f64>,
    pub price_change_pct: Option<f64>,
}

/// Open interest over a window, with the price series beside it.
///
/// The pairing is the point. Open interest rising while price rises means new
/// longs; rising while price falls means new shorts; falling in either
/// direction means positions closing. Those four readings are definitions, not
/// predictions, and they are the only interpretation this function offers.
pub async fn open_interest_report(symbol: &str, venue: Venue, interval: Interval, limit: usize) -> OpenInterestReport {
    let limit = limit.clamp(3, 500);
    let mut coverage = Coverage::default();
    let history = match sources::open_interest_history(venue, symbol, interval, limit).await {
        Ok(history) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            history
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return OpenInterestReport {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                interval: interval.as_str().to_string(),
                generated_at_ms: now_ms(),
                latest: None,
                latest_usd: None,
                change_pct: None,
                deltas: Vec::new(),
                delta_zscore: None,
                structure: "Open interest was not available for this symbol.".into(),
                measures: Vec::new(),
                coverage,
                caveat: OI_CAVEAT.into(),
            };
        }
    };

    let candles = sources::klines(venue, symbol, interval, limit + 2).await.unwrap_or_default();

    let mut deltas: Vec<OpenInterestDelta> = Vec::new();
    for pair in history.windows(2) {
        let previous = pair[0].value;
        let current = pair[1].value;
        if previous <= 0.0 {
            continue;
        }
        // Match the price bar by timestamp rather than by index: the OI series
        // and the kline series come from different endpoints with different
        // start points, and lining them up positionally compares different
        // moments while looking perfectly plausible.
        let price = nearest_close(&candles, pair[1].time_ms, interval);
        let previous_price = nearest_close(&candles, pair[0].time_ms, interval);
        deltas.push(OpenInterestDelta {
            time_ms: pair[1].time_ms,
            open_interest: current,
            change_pct: (current / previous - 1.0) * 100.0,
            price,
            price_change_pct: match (price, previous_price) {
                (Some(current_price), Some(previous_price)) if previous_price > 0.0 => {
                    Some((current_price / previous_price - 1.0) * 100.0)
                }
                _ => None,
            },
        });
    }

    let latest = history.last().map(|point| point.value);
    let first = history.first().map(|point| point.value).filter(|value| *value > 0.0);
    let change_pct = match (latest, first) {
        (Some(latest), Some(first)) => Some((latest / first - 1.0) * 100.0),
        _ => None,
    };
    let delta_values: Vec<f64> = deltas.iter().map(|delta| delta.change_pct).collect();
    let delta_zscore = (delta_values.len() >= 10).then(|| z_score(&delta_values)).flatten();

    let structure = match deltas.last() {
        Some(delta) => describe_structure(delta.change_pct, delta.price_change_pct),
        None => "Not enough open-interest history to describe a change.".to_string(),
    };

    let mut measures = Vec::new();
    if let Some(value) = latest {
        measures.push(Measure::observed("open_interest", value, "contracts"));
    }
    if let Some(value) = history.last().and_then(|point| point.value_usd) {
        measures.push(Measure::observed("open_interest_usd", value, "usd"));
    }
    if let Some(value) = change_pct {
        measures.push(Measure::derived("open_interest_change", value, "pct"));
    }
    if let Some(value) = delta_zscore {
        measures.push(Measure::derived("open_interest_delta_zscore", value, "sigma"));
    }

    if candles.is_empty() {
        coverage.window_truncated = true;
    }
    coverage.summarise();
    OpenInterestReport {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        generated_at_ms: now_ms(),
        latest,
        latest_usd: history.last().and_then(|point| point.value_usd),
        change_pct,
        deltas,
        delta_zscore,
        structure,
        measures,
        coverage,
        caveat: OI_CAVEAT.into(),
    }
}

const OI_CAVEAT: &str = "Open interest is denominated in contracts on most venues, so a rise in contracts during a price fall can leave notional flat. \
It also counts one venue's book, not the market's. The four price/OI readings are definitions of what happened, not forecasts of what follows.";

fn describe_structure(oi_change: f64, price_change: Option<f64>) -> String {
    let Some(price_change) = price_change else {
        return format!("Open interest changed {oi_change:+.2}% on the last bar; no matching price bar was available to pair it with.");
    };
    let phrase = match (oi_change > 0.0, price_change > 0.0) {
        (true, true) => "new longs: positions opening into a rising price",
        (true, false) => "new shorts: positions opening into a falling price",
        (false, true) => "short covering: positions closing while price rises",
        (false, false) => "long liquidation or profit-taking: positions closing while price falls",
    };
    format!("Open interest {oi_change:+.2}% with price {price_change:+.2}% — {phrase}.")
}

/// The close of the bar whose interval contains `time_ms`.
///
/// Containment, not nearest-open-time: a timestamp two thirds of the way
/// through a bar is numerically closer to the *next* bar's open, and pairing
/// it with that bar's close reads a price that had not happened yet when the
/// observation was taken.
fn nearest_close(candles: &[sources::Candle], time_ms: i64, interval: Interval) -> Option<f64> {
    let width = interval.millis();
    candles
        .iter()
        .filter(|candle| candle.open_time <= time_ms && time_ms < candle.open_time + width)
        .max_by_key(|candle| candle.open_time)
        .map(|candle| candle.close)
}

// ---------------------------------------------------------------------------
// Funding
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FundingReport {
    pub symbol: String,
    pub venue: String,
    pub generated_at_ms: i64,
    pub current_rate: Option<f64>,
    pub current_rate_bps: Option<f64>,
    pub annualised_pct: Option<f64>,
    pub next_settlement_ms: Option<i64>,
    /// The current rate against this symbol's own history.
    pub zscore: Option<f64>,
    /// How fast the rate is changing, per settlement.
    pub velocity_bps: Option<f64>,
    pub history: Vec<sources::FundingPoint>,
    /// Cumulative funding paid over the history window, in percent.
    pub cumulative_pct: Option<f64>,
    /// Share of settlements where longs paid.
    pub longs_paid_share_pct: Option<f64>,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

pub async fn funding_report(symbol: &str, venue: Venue, history_limit: usize) -> FundingReport {
    let history_limit = history_limit.clamp(2, 500);
    let mut coverage = Coverage::default();
    let now = sources::funding_now(venue, symbol).await;
    let history = sources::funding_history(venue, symbol, history_limit).await;

    let (current, next_settlement) = match now {
        Ok((point, next)) => (Some(point), next),
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            (None, None)
        }
    };
    let history = match history {
        Ok(history) => history,
        Err(reason) => {
            if coverage.venues_failed.is_empty() {
                coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            }
            Vec::new()
        }
    };
    if current.is_some() || !history.is_empty() {
        coverage.venues_ok.push(venue.as_str().to_string());
    }

    let rates: Vec<f64> = history.iter().map(|point| point.rate).collect();
    let zscore = (rates.len() >= 10).then(|| z_score(&rates)).flatten();
    let velocity_bps = (rates.len() >= 2).then(|| (rates[rates.len() - 1] - rates[rates.len() - 2]) * 10_000.0);
    let cumulative_pct = (!rates.is_empty()).then(|| rates.iter().sum::<f64>() * 100.0);
    let longs_paid_share_pct = (!rates.is_empty())
        .then(|| rates.iter().filter(|rate| **rate > 0.0).count() as f64 / rates.len() as f64 * 100.0);

    let current_rate = current.map(|point| point.rate);
    let mut measures = Vec::new();
    if let Some(rate) = current_rate {
        measures.push(Measure::observed("funding_rate", rate, "fraction"));
        measures.push(Measure::derived("funding_rate_bps", rate * 10_000.0, "bps"));
        measures.push(Measure::derived(
            "funding_annualised",
            rate * SETTLEMENTS_PER_DAY * 365.0 * 100.0,
            "pct_per_year",
        ));
    }
    if let Some(value) = zscore {
        measures.push(Measure::derived("funding_zscore", value, "sigma"));
    }

    coverage.summarise();
    FundingReport {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        current_rate,
        current_rate_bps: current_rate.map(|rate| rate * 10_000.0),
        annualised_pct: current_rate.map(|rate| rate * SETTLEMENTS_PER_DAY * 365.0 * 100.0),
        next_settlement_ms: next_settlement,
        zscore,
        velocity_bps,
        history,
        cumulative_pct,
        longs_paid_share_pct,
        measures,
        coverage,
        caveat: FUNDING_CAVEAT.into(),
    }
}

const FUNDING_CAVEAT: &str = "Funding is a payment between position holders, not a market forecast. \
The annualised figure assumes the current rate persists for a year, which it will not — it is a unit conversion for comparison. \
The one funding result this platform has validated is a pooled short-side fade on BTC and ETH; nothing about an arbitrary symbol's rate is an edge.";

/// A projection of the next settlement.
///
/// Marked `Modelled` throughout. Venues compute funding from a time-weighted
/// average of the premium over the whole interval, and the inputs to that
/// average are not published, so this projects from the settled series
/// instead. It is an extrapolation with a stated method, not a forecast with
/// a hidden one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FundingPrediction {
    pub symbol: String,
    pub venue: String,
    pub generated_at_ms: i64,
    pub next_settlement_ms: Option<i64>,
    pub projected_rate_bps: Option<f64>,
    pub projected_annualised_pct: Option<f64>,
    /// Spread of the last few settlements, as a rough band around the
    /// projection. Not a confidence interval — no distribution was fitted.
    pub recent_spread_bps: Option<f64>,
    pub method: String,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

pub async fn funding_prediction(symbol: &str, venue: Venue) -> FundingPrediction {
    const WINDOW: usize = 6;
    let mut coverage = Coverage::default();
    let history = sources::funding_history(venue, symbol, 24).await;
    let now = sources::funding_now(venue, symbol).await;

    let (history, next_settlement) = match (history, now) {
        (Ok(history), Ok((_, next))) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            (history, next)
        }
        (history, now) => {
            let reason = history
                .err()
                .or_else(|| now.err())
                .unwrap_or_else(|| "unknown".to_string());
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return FundingPrediction {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                generated_at_ms: now_ms(),
                next_settlement_ms: None,
                projected_rate_bps: None,
                projected_annualised_pct: None,
                recent_spread_bps: None,
                method: PREDICTION_METHOD.into(),
                measures: Vec::new(),
                coverage,
                caveat: PREDICTION_CAVEAT.into(),
            };
        }
    };

    let recent: Vec<f64> = history.iter().rev().take(WINDOW).map(|point| point.rate).collect();
    let projected = (!recent.is_empty()).then(|| recent.iter().sum::<f64>() / recent.len() as f64);
    let spread = (recent.len() >= 2).then(|| {
        let high = recent.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let low = recent.iter().copied().fold(f64::INFINITY, f64::min);
        (high - low) * 10_000.0
    });

    let mut measures = Vec::new();
    if let Some(rate) = projected {
        measures.push(Measure::modelled(
            "projected_funding_bps",
            rate * 10_000.0,
            "bps",
            "Mean of the last six settled rates. Venues compute funding from an unpublished time-weighted premium average, which this does not reproduce.",
        ));
    }

    coverage.summarise();
    FundingPrediction {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        next_settlement_ms: next_settlement,
        projected_rate_bps: projected.map(|rate| rate * 10_000.0),
        projected_annualised_pct: projected.map(|rate| rate * SETTLEMENTS_PER_DAY * 365.0 * 100.0),
        recent_spread_bps: spread,
        method: PREDICTION_METHOD.into(),
        measures,
        coverage,
        caveat: PREDICTION_CAVEAT.into(),
    }
}

const PREDICTION_METHOD: &str = "Mean of the last six settled funding rates on this venue.";
const PREDICTION_CAVEAT: &str = "This is an extrapolation from settled rates, not the venue's own calculation. \
The real rate comes from a time-weighted average of the premium index over the interval, whose inputs are not published. \
The spread of recent settlements is shown beside the projection as a sense of how much it has been moving — it is not a confidence interval, because no distribution was fitted.";

// ---------------------------------------------------------------------------
// Cross-venue funding
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FundingAcrossVenues {
    pub symbol: String,
    pub generated_at_ms: i64,
    pub rows: Vec<VenueFunding>,
    /// Widest gap between two venues, in basis points per settlement.
    pub spread_bps: Option<f64>,
    /// The venue pair that gap is between.
    pub widest_pair: Option<(String, String)>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueFunding {
    pub venue: String,
    pub rate_bps: f64,
    pub annualised_pct: f64,
    pub next_settlement_ms: Option<i64>,
}

/// The same symbol's funding on every derivatives venue we read.
pub async fn funding_across_venues(symbol: &str) -> FundingAcrossVenues {
    let mut coverage = Coverage::default();
    let results: Vec<(Venue, Result<(sources::FundingPoint, Option<i64>), String>)> =
        stream::iter(Venue::FULL_DERIVATIVES)
            .map(|venue| async move { (venue, sources::funding_now(venue, symbol).await) })
            .buffer_unordered(3)
            .collect()
            .await;

    let mut rows: Vec<VenueFunding> = Vec::new();
    for (venue, result) in results {
        match result {
            Ok((point, next)) => {
                coverage.venues_ok.push(venue.as_str().to_string());
                rows.push(VenueFunding {
                    venue: venue.as_str().to_string(),
                    rate_bps: point.rate * 10_000.0,
                    annualised_pct: point.rate * SETTLEMENTS_PER_DAY * 365.0 * 100.0,
                    next_settlement_ms: next,
                });
            }
            Err(reason) => coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason }),
        }
    }
    rows.sort_by(|left, right| right.rate_bps.total_cmp(&left.rate_bps));

    let (spread_bps, widest_pair) = match (rows.first(), rows.last()) {
        (Some(high), Some(low)) if rows.len() >= 2 => (
            Some(high.rate_bps - low.rate_bps),
            Some((high.venue.clone(), low.venue.clone())),
        ),
        _ => (None, None),
    };

    coverage.summarise();
    FundingAcrossVenues {
        symbol: symbol.to_string(),
        generated_at_ms: now_ms(),
        rows,
        spread_bps,
        widest_pair,
        coverage,
        caveat: "A gap between venues is not free money. Collecting it means holding offsetting positions on two venues, which costs two sets of fees, \
two margin balances, and exposes you to the settlement schedules being different — which they are. Venues also settle at different times, so the two legs are not paid simultaneously.".into(),
    }
}

// ---------------------------------------------------------------------------
// Taker flow
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TakerFlowReport {
    pub symbol: String,
    pub interval: String,
    pub generated_at_ms: i64,
    pub points: Vec<sources::TakerFlowPoint>,
    pub latest_ratio: Option<f64>,
    pub ratio_zscore: Option<f64>,
    /// Net taker volume over the window, in base units.
    pub net_volume: Option<f64>,
    pub reading: String,
    pub coverage: Coverage,
    pub caveat: String,
}

/// Aggressive buying versus aggressive selling, from the venue's own
/// aggregation rather than reconstructed from the trade tape.
pub async fn taker_flow_report(symbol: &str, interval: Interval, limit: usize) -> TakerFlowReport {
    let limit = limit.clamp(2, 500);
    let mut coverage = Coverage::default();
    let points = match sources::taker_flow(symbol, interval, limit).await {
        Ok(points) => {
            coverage.venues_ok.push(Venue::Binance.as_str().to_string());
            points
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: Venue::Binance.as_str().into(), reason });
            coverage.summarise();
            return TakerFlowReport {
                symbol: symbol.to_string(),
                interval: interval.as_str().to_string(),
                generated_at_ms: now_ms(),
                points: Vec::new(),
                latest_ratio: None,
                ratio_zscore: None,
                net_volume: None,
                reading: "Taker-flow data was not available for this symbol.".into(),
                coverage,
                caveat: TAKER_CAVEAT.into(),
            };
        }
    };

    let ratios: Vec<f64> = points.iter().map(|point| point.ratio).collect();
    let latest_ratio = ratios.last().copied();
    let ratio_zscore = (ratios.len() >= 10).then(|| z_score(&ratios)).flatten();
    let net_volume = (!points.is_empty())
        .then(|| points.iter().map(|point| point.buy_volume - point.sell_volume).sum::<f64>());

    let reading = match latest_ratio {
        Some(ratio) if ratio > 1.2 => format!("Aggressive buying is {ratio:.2}× aggressive selling on the last bar."),
        Some(ratio) if ratio < 0.83 => format!("Aggressive selling is {:.2}× aggressive buying on the last bar.", 1.0 / ratio),
        Some(_) => "Aggressive buying and selling are roughly balanced.".to_string(),
        None => "No taker-flow bars in the window.".to_string(),
    };

    coverage.summarise();
    TakerFlowReport {
        symbol: symbol.to_string(),
        interval: interval.as_str().to_string(),
        generated_at_ms: now_ms(),
        points,
        latest_ratio,
        ratio_zscore,
        net_volume,
        reading,
        coverage,
        caveat: TAKER_CAVEAT.into(),
    }
}

const TAKER_CAVEAT: &str = "Every trade has a buyer and a seller; this measures which side crossed the spread, not net demand. \
It is Binance's aggregation of its own futures tape and does not describe the market. Aggressive buying into a falling price is a real and common pattern.";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_four_price_oi_readings_are_named_correctly() {
        assert!(describe_structure(2.0, Some(1.0)).contains("new longs"));
        assert!(describe_structure(2.0, Some(-1.0)).contains("new shorts"));
        assert!(describe_structure(-2.0, Some(1.0)).contains("short covering"));
        assert!(describe_structure(-2.0, Some(-1.0)).contains("long liquidation"));
    }

    #[test]
    fn a_missing_price_bar_is_stated_rather_than_guessed() {
        let text = describe_structure(1.5, None);
        assert!(text.contains("no matching price bar"), "{text}");
    }

    /// Open interest and klines come from different endpoints with different
    /// start points. Pairing them by index instead of by timestamp compares
    /// different moments and looks entirely plausible while doing it.
    #[test]
    fn price_is_matched_by_timestamp_within_one_bar() {
        let candles = vec![
            sources::Candle { open_time: 1_000, open: 1.0, high: 1.0, low: 1.0, close: 10.0, volume: 1.0, quote_volume: 0.0, taker_buy_volume: None },
            sources::Candle { open_time: 61_000, open: 1.0, high: 1.0, low: 1.0, close: 20.0, volume: 1.0, quote_volume: 0.0, taker_buy_volume: None },
        ];
        assert_eq!(nearest_close(&candles, 61_000, Interval::OneMinute), Some(20.0));
        // 40s into the first bar. Numerically closer to the second bar's open,
        // which is exactly the trap: the answer is the bar that contains it.
        assert_eq!(nearest_close(&candles, 40_000, Interval::OneMinute), Some(10.0));
        assert_eq!(nearest_close(&candles, 1_000, Interval::OneMinute), Some(10.0));
        // Outside every bar: no match rather than the nearest one.
        assert_eq!(nearest_close(&candles, 900_000, Interval::OneMinute), None);
        assert_eq!(nearest_close(&candles, 500, Interval::OneMinute), None);
    }

    #[test]
    fn a_projected_funding_rate_is_marked_modelled_with_its_assumption() {
        let measure = Measure::modelled("projected_funding_bps", 1.0, "bps", "mean of six");
        assert_eq!(measure.provenance, super::super::Provenance::Modelled);
        assert!(measure.assumption.is_some());
    }
}
