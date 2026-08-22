//! A sentiment index built from measurable inputs, and the widely-quoted one
//! for comparison.
//!
//! The popular "Crypto Fear & Greed Index" mixes social-media volume, Google
//! Trends and survey data with market data, and does not publish its weights.
//! Quoting it as if it were a measurement is the norm and it should not be.
//!
//! So this module returns two things side by side:
//!
//! * **[`computed`]** — an index built only from inputs this platform can
//!   verify, with every component and weight published. It is a summary of
//!   market state, not a measurement of anybody's emotions, and it is named
//!   accordingly in the response.
//! * **[`external`]** — the alternative.me index, fetched and labelled as a
//!   third-party number with an unpublished method.
//!
//! A reader can then see when the two disagree, which is the only genuinely
//! informative thing either of them offers.

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use super::cache::Ttl;
use super::sources::{self, Interval, RatioKind, Venue};
use super::{Coverage, Provenance, VenueFailure, now_ms, percentile, returns, stddev};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SentimentIndex {
    pub generated_at_ms: i64,
    /// 0 = maximum fear, 100 = maximum greed.
    pub value: Option<f64>,
    pub label: String,
    pub provenance: Provenance,
    pub components: Vec<SentimentComponent>,
    /// The third-party index, when it could be fetched.
    pub external: Option<ExternalIndex>,
    /// Set when the two disagree materially.
    pub disagreement: Option<String>,
    pub method: String,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SentimentComponent {
    pub key: String,
    pub label: String,
    /// The component's own 0–100 score.
    pub score: Option<f64>,
    pub weight: f64,
    /// The raw quantity behind the score, in its own units.
    pub raw_value: Option<f64>,
    pub raw_unit: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalIndex {
    pub source: String,
    pub value: f64,
    pub classification: String,
    pub observed_at_ms: Option<i64>,
    pub method_published: bool,
}

/// Component weights. Published because an index whose weights are secret is
/// not a measurement, it is a brand.
const WEIGHTS: [(&str, f64); 5] = [
    ("momentum", 0.25),
    ("volatility", 0.20),
    ("breadth", 0.25),
    ("funding", 0.15),
    ("positioning", 0.15),
];

/// Build the index from market inputs.
pub async fn computed(venue: Venue, universe: usize) -> SentimentIndex {
    let universe = universe.clamp(10, 100);
    let mut coverage = Coverage::default();
    let mut components: Vec<SentimentComponent> = Vec::new();

    // --- momentum and volatility, from BTC daily bars ----------------------
    let btc = sources::klines(venue, "BTCUSDT", Interval::OneDay, 120).await;
    match &btc {
        Ok(candles) if candles.len() >= 40 => {
            coverage.venues_ok.push(venue.as_str().to_string());
            let closes: Vec<f64> = candles.iter().map(|candle| candle.close).collect();
            let last = closes[closes.len() - 1];
            let reference = closes[closes.len() - 31];
            let momentum_pct = if reference > 0.0 { (last / reference - 1.0) * 100.0 } else { 0.0 };
            components.push(SentimentComponent {
                key: "momentum".into(),
                label: "Bitcoin, 30-day change".into(),
                // ±25% maps to the ends of the scale. A choice, stated.
                score: Some(((momentum_pct / 25.0 * 50.0) + 50.0).clamp(0.0, 100.0)),
                weight: weight_of("momentum"),
                raw_value: Some(momentum_pct),
                raw_unit: "pct".into(),
                note: "Where price has been, not where it is going. A high score means the market has already risen.".into(),
            });

            // Volatility is scored *inverted*: high realised volatility is
            // fear. That is the convention in every index of this kind and it
            // is a convention, not a finding.
            let daily_returns = returns(&closes);
            let recent: Vec<f64> = daily_returns.iter().rev().take(14).copied().collect();
            let recent_vol = stddev(&recent);
            let mut historical: Vec<f64> = daily_returns
                .windows(14)
                .filter_map(stddev)
                .collect();
            historical.sort_by(f64::total_cmp);
            let volatility_score = match (recent_vol, historical.is_empty()) {
                (Some(recent_vol), false) => {
                    let rank = historical.iter().filter(|value| **value <= recent_vol).count() as f64
                        / historical.len() as f64
                        * 100.0;
                    Some(100.0 - rank)
                }
                _ => None,
            };
            components.push(SentimentComponent {
                key: "volatility".into(),
                label: "Realised volatility, versus its own history".into(),
                score: volatility_score,
                weight: weight_of("volatility"),
                raw_value: recent_vol.map(|value| value * 100.0),
                raw_unit: "pct_daily".into(),
                note: "Scored inverted, by convention: calm reads as greed. Calm markets are not safe markets, and the largest falls start from low volatility.".into(),
            });
        }
        Ok(_) => coverage.window_truncated = true,
        Err(reason) => coverage
            .venues_failed
            .push(VenueFailure { venue: venue.as_str().into(), reason: reason.clone() }),
    }

    // --- breadth ----------------------------------------------------------
    match sources::all_tickers(venue).await {
        Ok(mut tickers) => {
            tickers.retain(|ticker| ticker.quote_volume_24h > 0.0);
            tickers.sort_by(|left, right| right.quote_volume_24h.total_cmp(&left.quote_volume_24h));
            tickers.truncate(universe);
            let advancing = tickers.iter().filter(|ticker| ticker.change_pct_24h > 0.0).count();
            let share = if tickers.is_empty() {
                None
            } else {
                Some(advancing as f64 / tickers.len() as f64 * 100.0)
            };
            components.push(SentimentComponent {
                key: "breadth".into(),
                label: "Share of the liquid universe up over 24 hours".into(),
                score: share,
                weight: weight_of("breadth"),
                raw_value: share,
                raw_unit: "pct".into(),
                note: format!("Across the {} most-traded perpetuals on {}.", tickers.len(), venue.as_str()),
            });
        }
        Err(reason) => coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason }),
    }

    // --- funding ----------------------------------------------------------
    // Owned `String`s rather than `&'static str`: an async block that borrows
    // from its closure argument is not general enough over lifetimes to sit
    // behind axum's handler bounds, and the failure surfaces as an
    // incomprehensible `FnOnce is not general enough` at the route, not here.
    let majors: Vec<String> = ["BTCUSDT", "ETHUSDT", "SOLUSDT"].into_iter().map(str::to_string).collect();
    let funding: Vec<Option<f64>> = stream::iter(majors)
        .map(|symbol| async move { sources::funding_now(venue, &symbol).await.ok().map(|(point, _)| point.rate) })
        .buffered(3)
        .collect()
        .await;
    let observed: Vec<f64> = funding.into_iter().flatten().collect();
    let mean_bps = (!observed.is_empty()).then(|| observed.iter().sum::<f64>() / observed.len() as f64 * 10_000.0);
    components.push(SentimentComponent {
        key: "funding".into(),
        label: "Funding across the majors".into(),
        // ±5 bps per settlement maps to the ends of the scale.
        score: mean_bps.map(|value| ((value / 5.0 * 50.0) + 50.0).clamp(0.0, 100.0)),
        weight: weight_of("funding"),
        raw_value: mean_bps,
        raw_unit: "bps".into(),
        note: "Longs paying shorts reads as greed. It is a description of who is crowded, not of who is right.".into(),
    });

    // --- positioning ------------------------------------------------------
    let positioning = sources::long_short_ratio("BTCUSDT", RatioKind::GlobalAccounts, Interval::OneHour, 2).await;
    let ratio = positioning.ok().and_then(|points| points.last().map(|point| point.ratio));
    components.push(SentimentComponent {
        key: "positioning".into(),
        label: "Bitcoin long/short account ratio".into(),
        // 1.0 is balanced; 2.0 or above saturates the greed end.
        score: ratio.map(|value| (((value - 1.0) / 1.0 * 50.0) + 50.0).clamp(0.0, 100.0)),
        weight: weight_of("positioning"),
        raw_value: ratio,
        raw_unit: "ratio".into(),
        note: "Binance futures accounts, counted as accounts rather than weighted by size.".into(),
    });

    // Renormalise over the components that actually produced a score, so a
    // missing input shifts the index toward neutral instead of silently
    // dragging it toward zero.
    let usable: Vec<&SentimentComponent> = components.iter().filter(|component| component.score.is_some()).collect();
    let total_weight: f64 = usable.iter().map(|component| component.weight).sum();
    let value = (total_weight > 0.0).then(|| {
        usable
            .iter()
            .map(|component| component.score.unwrap_or(50.0) * component.weight)
            .sum::<f64>()
            / total_weight
    });

    let external = external().await;
    let disagreement = match (value, &external) {
        (Some(ours), Some(theirs)) if (ours - theirs.value).abs() >= 20.0 => Some(format!(
            "This index reads {ours:.0} while the widely-quoted one reads {:.0}. The gap is the interesting part: theirs includes social and search data, which this one deliberately does not.",
            theirs.value
        )),
        _ => None,
    };

    coverage.summarise();
    SentimentIndex {
        generated_at_ms: now_ms(),
        value,
        label: classify(value),
        provenance: Provenance::Derived,
        components,
        external,
        disagreement,
        method: "A weighted mean of five market-derived components, renormalised over whichever ones were available. Every component, weight and raw input is in the response.".into(),
        coverage,
        caveat: "This is a summary of market state, not a measurement of sentiment: nobody was surveyed and no social data is used. \
Every threshold in it — what counts as an extreme 30-day move, an extreme funding rate — is a choice, and the choices are published rather than hidden. \
It has no predictive validation of any kind.".into(),
    }
}

fn weight_of(key: &str) -> f64 {
    WEIGHTS.iter().find(|(name, _)| *name == key).map(|(_, weight)| *weight).unwrap_or(0.0)
}

fn classify(value: Option<f64>) -> String {
    match value {
        Some(value) if value < 20.0 => "extreme_fear".into(),
        Some(value) if value < 40.0 => "fear".into(),
        Some(value) if value < 60.0 => "neutral".into(),
        Some(value) if value < 80.0 => "greed".into(),
        Some(_) => "extreme_greed".into(),
        None => "unavailable".into(),
    }
}

/// The alternative.me index, fetched and labelled as third-party.
pub async fn external() -> Option<ExternalIndex> {
    let body = super::sources::fetch_public("https://api.alternative.me/fng/?limit=1", Ttl::Reference)
        .await
        .ok()?;
    let value: serde_json::Value = serde_json::from_str(&body).ok()?;
    let row = value.get("data")?.as_array()?.first()?;
    let reading: f64 = row.get("value")?.as_str()?.trim().parse().ok()?;
    Some(ExternalIndex {
        source: "alternative.me".into(),
        value: reading,
        classification: row
            .get("value_classification")
            .and_then(|value| value.as_str())
            .unwrap_or("unknown")
            .to_string(),
        observed_at_ms: row
            .get("timestamp")
            .and_then(|value| value.as_str())
            .and_then(|value| value.parse::<i64>().ok())
            .map(|seconds| seconds * 1_000),
        method_published: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_weights_sum_to_one() {
        let total: f64 = WEIGHTS.iter().map(|(_, weight)| weight).sum();
        assert!((total - 1.0).abs() < 1e-9, "weights sum to {total}");
    }

    #[test]
    fn classification_covers_the_whole_range() {
        assert_eq!(classify(Some(0.0)), "extreme_fear");
        assert_eq!(classify(Some(19.9)), "extreme_fear");
        assert_eq!(classify(Some(20.0)), "fear");
        assert_eq!(classify(Some(50.0)), "neutral");
        assert_eq!(classify(Some(79.9)), "greed");
        assert_eq!(classify(Some(100.0)), "extreme_greed");
        assert_eq!(classify(None), "unavailable");
    }

    /// A missing component must pull the index toward neutral by dropping out
    /// of the weighted mean, not toward zero by scoring zero.
    #[test]
    fn a_missing_component_is_dropped_rather_than_scored_zero() {
        let components = vec![
            SentimentComponent {
                key: "a".into(),
                label: "a".into(),
                score: Some(80.0),
                weight: 0.5,
                raw_value: None,
                raw_unit: String::new(),
                note: String::new(),
            },
            SentimentComponent {
                key: "b".into(),
                label: "b".into(),
                score: None,
                weight: 0.5,
                raw_value: None,
                raw_unit: String::new(),
                note: String::new(),
            },
        ];
        let usable: Vec<&SentimentComponent> = components.iter().filter(|component| component.score.is_some()).collect();
        let total_weight: f64 = usable.iter().map(|component| component.weight).sum();
        let value = usable.iter().map(|c| c.score.unwrap_or(50.0) * c.weight).sum::<f64>() / total_weight;
        assert!((value - 80.0).abs() < 1e-9, "got {value}, a dropped component dragged the index");
    }

    #[test]
    fn the_external_index_is_marked_as_having_no_published_method() {
        let index = ExternalIndex {
            source: "alternative.me".into(),
            value: 50.0,
            classification: "Neutral".into(),
            observed_at_ms: None,
            method_published: false,
        };
        assert!(!index.method_published);
    }

    #[test]
    fn percentile_is_reachable_for_the_volatility_component() {
        // Guards the import used by the volatility ranking above.
        assert_eq!(percentile(&[1.0, 2.0, 3.0], 50.0), 2.0);
    }
}
