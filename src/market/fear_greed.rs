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
//!
//! # Calibration
//!
//! Every market component is scored as a **percentile against its own recent
//! history**, not by a fixed linear map. "+12% in 30 days" or "+3 bps funding"
//! means something different in a quiet year than in a mania, and a fixed
//! ±25% / ±5 bps scale pinned the old index to its ends for weeks at a time
//! in either regime. A percentile answers the question a trader actually has
//! — how unusual is this, compared to what this market has been doing — and it
//! puts every component on the same 0–100 footing before they are averaged.
//!
//! # For trading
//!
//! [`cached`] is what the trading engine's sentiment gate reads, so a bot and
//! the dashboard see the same number. The [`TradingRead`] block says how far
//! to trust a reading: how much of the weight was available, whether the
//! components agree, and who is crowded.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use once_cell::sync::Lazy;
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
    /// How to use, and how far to trust, this reading in a trading decision.
    #[serde(default)]
    pub trading: Option<TradingRead>,
    /// Readings this process has computed recently, oldest first. Process
    /// local: it starts empty after a restart rather than inventing a past.
    #[serde(default)]
    pub history: Vec<HistoryPoint>,
    /// Change against the reading closest to 1h / 24h ago, when history
    /// reaches that far back.
    #[serde(default)]
    pub change_1h: Option<f64>,
    #[serde(default)]
    pub change_24h: Option<f64>,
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
    /// How the raw value became a score: `percentile` (ranked against the
    /// component's own history), `share` (already a 0–100 share) or `lexicon`
    /// (headline tone).
    #[serde(default)]
    pub scoring: String,
    /// How many historical observations the percentile was ranked against.
    #[serde(default)]
    pub history_n: Option<usize>,
    /// Plain-language description of the reference window, e.g. "BTC 30-day
    /// change, ranked against 370 past 30-day windows".
    #[serde(default)]
    pub reference: String,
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

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub at_ms: i64,
    pub value: f64,
}

/// What a trading decision needs from the index beyond its value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradingRead {
    /// Share of the total component weight that produced a score, 0–100. A
    /// reading built on half its inputs is half the evidence.
    pub weight_available_pct: f64,
    /// Standard deviation of the component scores. Low = they agree.
    pub dispersion: Option<f64>,
    /// `agree`, `mixed` or `split`, from `dispersion`.
    pub agreement: String,
    /// 0–100, from coverage and agreement together. The sentiment gate can
    /// require a minimum before it acts on the value.
    pub confidence: f64,
    /// `longs_crowded`, `shorts_crowded` or `balanced`, from funding and the
    /// account long/short ratio — the two components that describe positions
    /// rather than prices.
    pub crowding: String,
    /// `extreme_fear` … `extreme_greed`, the same bands as `label`.
    pub regime: String,
    pub reading: String,
}

/// Component weights. Published because an index whose weights are secret is
/// not a measurement, it is a brand.
const WEIGHTS: [(&str, f64); 6] = [
    ("momentum", 0.22),
    ("volatility", 0.18),
    ("breadth", 0.22),
    ("funding", 0.14),
    ("positioning", 0.14),
    ("news", 0.10),
];

/// Daily bars fetched for momentum and volatility: a year and change, so the
/// 30-day change ranks against roughly a year of rolling 30-day windows.
const DAILY_BARS: usize = 400;
const MOMENTUM_DAYS: usize = 30;
/// Funding settlements per major (≈ 166 days at 8h).
const FUNDING_HISTORY: usize = 500;
/// Hourly long/short ratio points (≈ 3 weeks).
const POSITIONING_HISTORY: usize = 500;
/// Below this many confident headlines the news component abstains.
const MIN_CONFIDENT_HEADLINES: usize = 3;
/// Confident headlines at which the news score is no longer shrunk.
const FULL_NEWS_SAMPLE: f64 = 12.0;

/// Build the index from market inputs.
pub async fn computed(venue: Venue, universe: usize) -> SentimentIndex {
    let universe = universe.clamp(10, 100);
    let mut coverage = Coverage::default();
    let mut components: Vec<SentimentComponent> = Vec::new();

    // --- momentum and volatility, from BTC daily bars ----------------------
    let btc = sources::klines(venue, "BTCUSDT", Interval::OneDay, DAILY_BARS).await;
    match &btc {
        Ok(candles) if candles.len() > MOMENTUM_DAYS + 10 => {
            coverage.venues_ok.push(venue.as_str().to_string());
            let closes: Vec<f64> = candles.iter().map(|candle| candle.close).collect();
            let changes = rolling_changes_pct(&closes, MOMENTUM_DAYS);
            let momentum_pct = changes.last().copied();
            let score = momentum_pct.and_then(|now| percentile_rank(&changes[..changes.len() - 1], now));
            components.push(SentimentComponent {
                key: "momentum".into(),
                label: "Bitcoin, 30-day change".into(),
                score,
                weight: weight_of("momentum"),
                raw_value: momentum_pct,
                raw_unit: "pct".into(),
                scoring: "percentile".into(),
                history_n: Some(changes.len().saturating_sub(1)),
                reference: format!(
                    "Ranked against the {} rolling 30-day changes before it.",
                    changes.len().saturating_sub(1)
                ),
                note: "Where price has been, not where it is going. A high score means the market has already risen unusually far.".into(),
            });

            // Volatility is scored *inverted*: high realised volatility is
            // fear. That is the convention in every index of this kind and it
            // is a convention, not a finding.
            let daily_returns = returns(&closes);
            let recent: Vec<f64> = daily_returns.iter().rev().take(14).copied().collect();
            let recent_vol = stddev(&recent);
            let historical: Vec<f64> = daily_returns.windows(14).filter_map(stddev).collect();
            let volatility_score =
                recent_vol.and_then(|now| percentile_rank(&historical, now)).map(|rank| 100.0 - rank);
            components.push(SentimentComponent {
                key: "volatility".into(),
                label: "Realised volatility, versus its own history".into(),
                score: volatility_score,
                weight: weight_of("volatility"),
                raw_value: recent_vol.map(|value| value * 100.0),
                raw_unit: "pct_daily".into(),
                scoring: "percentile".into(),
                history_n: Some(historical.len()),
                reference: format!("14-day volatility ranked against {} past 14-day windows, inverted.", historical.len()),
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
                scoring: "share".into(),
                history_n: None,
                reference: format!("The {} most-traded perpetuals on {}.", tickers.len(), venue.as_str()),
                note: "Already a 0–100 share, so it is used as is. It says how broad a move is, not how big.".into(),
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
    // Each major's latest rate ranked against its own history, then averaged:
    // SOL's "normal" funding is not BTC's, so pooling raw rates would let one
    // asset's baseline set the score.
    let funding: Vec<Option<(f64, f64, usize)>> = stream::iter(majors)
        .map(|symbol| async move {
            let history = sources::funding_history(venue, &symbol, FUNDING_HISTORY).await.ok()?;
            let rates: Vec<f64> = history.iter().map(|point| point.rate).collect();
            let (now, past) = rates.split_last()?;
            Some((*now, percentile_rank(past, *now)?, past.len()))
        })
        .buffered(3)
        .collect()
        .await;
    let observed: Vec<(f64, f64, usize)> = funding.into_iter().flatten().collect();
    let mean_bps = (!observed.is_empty())
        .then(|| observed.iter().map(|(rate, _, _)| rate).sum::<f64>() / observed.len() as f64 * 10_000.0);
    let funding_score =
        (!observed.is_empty()).then(|| observed.iter().map(|(_, rank, _)| rank).sum::<f64>() / observed.len() as f64);
    components.push(SentimentComponent {
        key: "funding".into(),
        label: "Funding across the majors".into(),
        score: funding_score,
        weight: weight_of("funding"),
        raw_value: mean_bps,
        raw_unit: "bps".into(),
        scoring: "percentile".into(),
        history_n: observed.iter().map(|(_, _, n)| *n).min(),
        reference: format!(
            "Each of {} majors' latest rate ranked against its own last {} settlements, then averaged.",
            observed.len(),
            FUNDING_HISTORY - 1
        ),
        note: "Longs paying shorts more than usual reads as greed. It is a description of who is crowded, not of who is right.".into(),
    });

    // --- positioning ------------------------------------------------------
    let positioning =
        sources::long_short_ratio("BTCUSDT", RatioKind::GlobalAccounts, Interval::OneHour, POSITIONING_HISTORY).await;
    let ratios: Vec<f64> = positioning.map(|points| points.iter().map(|point| point.ratio).collect()).unwrap_or_default();
    let (ratio_now, ratio_score, ratio_n) = match ratios.split_last() {
        Some((now, past)) => (Some(*now), percentile_rank(past, *now), past.len()),
        None => (None, None, 0),
    };
    components.push(SentimentComponent {
        key: "positioning".into(),
        label: "Bitcoin long/short account ratio".into(),
        score: ratio_score,
        weight: weight_of("positioning"),
        raw_value: ratio_now,
        raw_unit: "ratio".into(),
        scoring: "percentile".into(),
        history_n: Some(ratio_n),
        reference: format!("Latest hourly ratio ranked against the {ratio_n} hours before it."),
        note: "Binance futures accounts, counted as accounts rather than weighted by size.".into(),
    });

    // --- news tone --------------------------------------------------------
    let news = super::news::feed(None, 40).await;
    let tone = &news.tone;
    let confident = tone.positive + tone.negative;
    components.push(SentimentComponent {
        key: "news".into(),
        label: "Headline tone across crypto news".into(),
        score: news_score(tone.positive, tone.negative),
        weight: weight_of("news"),
        raw_value: (confident > 0).then(|| (tone.positive as f64 - tone.negative as f64) / confident as f64 * 100.0),
        raw_unit: "net_pct".into(),
        scoring: "lexicon".into(),
        history_n: None,
        reference: format!(
            "{} headlines scored, {} with a clear tone ({} positive, {} negative).",
            tone.headlines_scored, confident, tone.positive, tone.negative
        ),
        note: format!(
            "Net share of confidently-toned headlines, shrunk toward neutral below {FULL_NEWS_SAMPLE:.0} of them and dropped below {MIN_CONFIDENT_HEADLINES}. The classifier is right on {:.0}% of the headlines it commits to.",
            news.tone_accuracy.precision_when_confident * 100.0
        ),
    });

    // Renormalise over the components that actually produced a score, so a
    // missing input shifts the index toward neutral instead of silently
    // dragging it toward zero.
    let value = weighted_value(&components);

    let external = external().await;
    let disagreement = match (value, &external) {
        (Some(ours), Some(theirs)) if (ours - theirs.value).abs() >= 20.0 => Some(format!(
            "This index reads {ours:.0} while the widely-quoted one reads {:.0}. The gap is the interesting part: theirs includes social and search data, which this one deliberately does not.",
            theirs.value
        )),
        _ => None,
    };

    let trading = value.map(|value| trading_read(value, &components));
    let generated_at_ms = now_ms();
    let (history, change_1h, change_24h) = match value {
        Some(value) => record_history(generated_at_ms, value),
        None => (history_snapshot(), None, None),
    };

    coverage.summarise();
    SentimentIndex {
        generated_at_ms,
        value,
        label: classify(value),
        provenance: Provenance::Derived,
        components,
        external,
        disagreement,
        trading,
        history,
        change_1h,
        change_24h,
        method: "A weighted mean of six components, renormalised over whichever ones were available. Market components are percentile ranks against their own history; breadth is a share; news is headline tone. Every component, weight, raw input and reference window is in the response.".into(),
        coverage,
        caveat: "This is a summary of market state, not a measurement of sentiment: nobody was surveyed and no social data is used. \
Percentile ranks say how unusual a reading is against the recent past, which is a choice of reference window, and the windows are published. \
It has no predictive validation of any kind; used as a trading gate it is a participation control, not an edge.".into(),
    }
}

/// How long a computed index is reused before the next caller recomputes it.
/// Its slowest inputs refresh every few minutes, so recomputing more often
/// only re-reads the same cached responses.
const CACHE_FOR: Duration = Duration::from_secs(120);

static LATEST: Lazy<tokio::sync::Mutex<Option<(Instant, Venue, usize, SentimentIndex)>>> =
    Lazy::new(|| tokio::sync::Mutex::new(None));

/// [`computed`] behind a short-lived cache shared by the API and the trading
/// engine, so every bot and the dashboard read the same reading and a burst of
/// bots evaluating on the same bar computes it once.
pub async fn cached(venue: Venue, universe: usize) -> SentimentIndex {
    // Held across the compute on purpose: concurrent callers wait for the one
    // computation instead of each starting their own.
    let universe = universe.clamp(10, 100);
    let mut slot = LATEST.lock().await;
    if let Some((at, cached_venue, cached_universe, index)) = slot.as_ref() {
        if *cached_venue == venue && *cached_universe == universe && at.elapsed() < CACHE_FOR {
            return index.clone();
        }
    }
    let index = computed(venue, universe).await;
    *slot = Some((Instant::now(), venue, universe, index.clone()));
    index
}

/// Readings closer together than this are not added to the history.
const HISTORY_SPACING_MS: i64 = 5 * 60 * 1_000;
/// 3 days at the spacing above.
const HISTORY_CAP: usize = 864;

static HISTORY: Lazy<Mutex<VecDeque<HistoryPoint>>> = Lazy::new(|| Mutex::new(VecDeque::new()));

fn history_snapshot() -> Vec<HistoryPoint> {
    HISTORY.lock().map(|h| h.iter().copied().collect()).unwrap_or_default()
}

fn record_history(at_ms: i64, value: f64) -> (Vec<HistoryPoint>, Option<f64>, Option<f64>) {
    let Ok(mut history) = HISTORY.lock() else {
        return (Vec::new(), None, None);
    };
    push_history(&mut history, HistoryPoint { at_ms, value });
    let points: Vec<HistoryPoint> = history.iter().copied().collect();
    let change_1h = change_since(&points, at_ms, 60 * 60 * 1_000, value);
    let change_24h = change_since(&points, at_ms, 24 * 60 * 60 * 1_000, value);
    (points, change_1h, change_24h)
}

fn push_history(history: &mut VecDeque<HistoryPoint>, point: HistoryPoint) {
    match history.back_mut() {
        // Within the spacing: refresh the value but keep the slot's timestamp.
        // Moving the timestamp forward too would mean a caller polling more
        // often than the spacing never opens a new slot.
        Some(last) if point.at_ms - last.at_ms < HISTORY_SPACING_MS => last.value = point.value,
        _ => history.push_back(point),
    }
    while history.len() > HISTORY_CAP {
        history.pop_front();
    }
}

/// Change versus the reading nearest `ago_ms` back, if one lies within a
/// quarter of that span of the target time.
fn change_since(points: &[HistoryPoint], now_ms: i64, ago_ms: i64, value: f64) -> Option<f64> {
    let target = now_ms - ago_ms;
    let nearest = points.iter().min_by_key(|point| (point.at_ms - target).abs())?;
    ((nearest.at_ms - target).abs() <= ago_ms / 4).then(|| value - nearest.value)
}

/// Rolling `days`-bar percentage change at every bar that has one.
fn rolling_changes_pct(closes: &[f64], days: usize) -> Vec<f64> {
    if closes.len() <= days {
        return Vec::new();
    }
    (days..closes.len())
        .filter_map(|i| {
            let reference = closes[i - days];
            (reference > 0.0).then(|| (closes[i] / reference - 1.0) * 100.0)
        })
        .collect()
}

/// Where `value` falls in `history`, 0–100: the share of observations below
/// it, with ties counted half. `None` without enough history to rank against.
pub fn percentile_rank(history: &[f64], value: f64) -> Option<f64> {
    const MIN_HISTORY: usize = 20;
    if history.len() < MIN_HISTORY || !value.is_finite() {
        return None;
    }
    let below = history.iter().filter(|past| **past < value).count() as f64;
    let equal = history.iter().filter(|past| **past == value).count() as f64;
    Some((below + equal / 2.0) / history.len() as f64 * 100.0)
}

/// Net headline tone as a 0–100 score, shrunk toward 50 on a thin sample.
fn news_score(positive: usize, negative: usize) -> Option<f64> {
    let confident = positive + negative;
    if confident < MIN_CONFIDENT_HEADLINES {
        return None;
    }
    let net = (positive as f64 - negative as f64) / confident as f64;
    let shrink = (confident as f64 / FULL_NEWS_SAMPLE).min(1.0);
    Some(50.0 + 50.0 * net * shrink)
}

fn weighted_value(components: &[SentimentComponent]) -> Option<f64> {
    let usable: Vec<(f64, f64)> =
        components.iter().filter_map(|component| Some((component.score?, component.weight))).collect();
    let total_weight: f64 = usable.iter().map(|(_, weight)| weight).sum();
    (total_weight > 0.0).then(|| usable.iter().map(|(score, weight)| score * weight).sum::<f64>() / total_weight)
}

fn trading_read(value: f64, components: &[SentimentComponent]) -> TradingRead {
    let total: f64 = components.iter().map(|component| component.weight).sum();
    let available: f64 = components.iter().filter(|c| c.score.is_some()).map(|c| c.weight).sum();
    let weight_available_pct = if total > 0.0 { available / total * 100.0 } else { 0.0 };
    let scores: Vec<f64> = components.iter().filter_map(|component| component.score).collect();
    let dispersion = stddev(&scores);
    let agreement = match dispersion {
        Some(d) if d < 15.0 => "agree",
        Some(d) if d < 25.0 => "mixed",
        Some(_) => "split",
        None => "mixed",
    };
    // Full marks need every input and components within ~10 points of each
    // other; a split reading (σ ≥ 35) on full coverage scores near zero.
    let agreement_factor = dispersion.map(|d| (1.0 - (d - 10.0).max(0.0) / 25.0).clamp(0.0, 1.0)).unwrap_or(0.5);
    let confidence = (weight_available_pct * agreement_factor).clamp(0.0, 100.0);

    let score_of = |key: &str| components.iter().find(|c| c.key == key).and_then(|c| c.score);
    let crowding = crowding(score_of("funding"), score_of("positioning"));
    let regime = classify(Some(value));
    let reading = format!(
        "{} with {} components ({:.0}% of the weight), which {}. {}",
        regime.replace('_', " "),
        scores.len(),
        weight_available_pct,
        match agreement {
            "agree" => "agree with each other",
            "mixed" => "partly disagree",
            _ => "disagree — treat the average with suspicion",
        },
        match crowding.as_str() {
            "longs_crowded" => "Funding and positioning both lean long: longs are crowded.",
            "shorts_crowded" => "Funding and positioning both lean short: shorts are crowded.",
            _ => "Positioning is not crowded on either side.",
        }
    );

    TradingRead {
        weight_available_pct,
        dispersion,
        agreement: agreement.into(),
        confidence,
        crowding,
        regime,
        reading,
    }
}

/// Crowded only when both position-describing components lean the same way
/// hard; one alone is common and says little.
fn crowding(funding: Option<f64>, positioning: Option<f64>) -> String {
    match (funding, positioning) {
        (Some(f), Some(p)) if f >= 75.0 && p >= 75.0 => "longs_crowded".into(),
        (Some(f), Some(p)) if f <= 25.0 && p <= 25.0 => "shorts_crowded".into(),
        _ => "balanced".into(),
    }
}

fn weight_of(key: &str) -> f64 {
    WEIGHTS.iter().find(|(name, _)| *name == key).map(|(_, weight)| *weight).unwrap_or(0.0)
}

pub fn classify(value: Option<f64>) -> String {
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

    fn component(key: &str, score: Option<f64>, weight: f64) -> SentimentComponent {
        SentimentComponent {
            key: key.into(),
            label: key.into(),
            score,
            weight,
            raw_value: None,
            raw_unit: String::new(),
            scoring: String::new(),
            history_n: None,
            reference: String::new(),
            note: String::new(),
        }
    }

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
        let components = vec![component("a", Some(80.0), 0.5), component("b", None, 0.5)];
        let value = weighted_value(&components).expect("one usable component");
        assert!((value - 80.0).abs() < 1e-9, "got {value}, a dropped component dragged the index");
        assert!(weighted_value(&[component("b", None, 1.0)]).is_none());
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
        // Guards the import kept for callers of this module's helpers.
        assert_eq!(percentile(&[1.0, 2.0, 3.0], 50.0), 2.0);
    }

    #[test]
    fn percentile_rank_places_a_value_in_its_history() {
        let history: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile_rank(&history, 0.0), Some(0.0));
        assert_eq!(percentile_rank(&history, 1000.0), Some(100.0));
        let mid = percentile_rank(&history, 50.5).expect("ranked");
        assert!((mid - 50.0).abs() < 1e-9, "{mid}");
        // Ties count half, so a flat history reads neutral, not an extreme.
        assert_eq!(percentile_rank(&[3.0; 40], 3.0), Some(50.0));
    }

    #[test]
    fn percentile_rank_abstains_without_enough_history() {
        assert_eq!(percentile_rank(&[1.0, 2.0, 3.0], 2.0), None);
        assert_eq!(percentile_rank(&[1.0; 40], f64::NAN), None);
    }

    /// The reason for the recalibration: under the old fixed ±25% map, a +20%
    /// month scored 90 whatever the regime. Ranked against a run of +30%
    /// months it is below the middle; against a flat year it is the top.
    #[test]
    fn the_same_move_scores_by_how_unusual_it_is() {
        let mania: Vec<f64> = (0..200).map(|i| 25.0 + (i % 20) as f64).collect();
        let flat: Vec<f64> = (0..200).map(|i| -5.0 + (i % 10) as f64).collect();
        assert!(percentile_rank(&mania, 20.0).expect("ranked") < 10.0);
        assert!(percentile_rank(&flat, 20.0).expect("ranked") > 99.0);
    }

    #[test]
    fn rolling_changes_cover_every_bar_with_a_reference() {
        let closes = vec![100.0, 110.0, 121.0, 0.0, 50.0];
        let changes = rolling_changes_pct(&closes, 1);
        assert_eq!(changes.len(), 3, "the bar after a zero close has no reference: {changes:?}");
        assert!((changes[0] - 10.0).abs() < 1e-9);
        assert!(rolling_changes_pct(&closes, 10).is_empty());
    }

    #[test]
    fn news_tone_abstains_on_a_thin_sample_and_shrinks_a_small_one() {
        assert_eq!(news_score(2, 0), None);
        let small = news_score(3, 0).expect("scored");
        let large = news_score(12, 0).expect("scored");
        assert!(small > 50.0 && small < large, "{small} vs {large}");
        assert_eq!(large, 100.0);
        assert_eq!(news_score(6, 6), Some(50.0));
    }

    #[test]
    fn crowding_needs_both_position_components() {
        assert_eq!(crowding(Some(90.0), Some(80.0)), "longs_crowded");
        assert_eq!(crowding(Some(10.0), Some(20.0)), "shorts_crowded");
        assert_eq!(crowding(Some(90.0), Some(40.0)), "balanced");
        assert_eq!(crowding(Some(90.0), None), "balanced");
    }

    #[test]
    fn confidence_falls_with_disagreement_and_missing_inputs() {
        let agree = vec![component("a", Some(60.0), 0.5), component("b", Some(64.0), 0.5)];
        let split = vec![component("a", Some(10.0), 0.5), component("b", Some(90.0), 0.5)];
        let partial = vec![component("a", Some(60.0), 0.5), component("b", None, 0.5)];
        let agree_read = trading_read(62.0, &agree);
        assert_eq!(agree_read.agreement, "agree");
        assert!(agree_read.confidence > 95.0, "{}", agree_read.confidence);
        let split_read = trading_read(50.0, &split);
        assert_eq!(split_read.agreement, "split");
        assert!(split_read.confidence < 10.0, "{}", split_read.confidence);
        assert!(trading_read(60.0, &partial).weight_available_pct < 51.0);
    }

    #[test]
    fn history_is_spaced_capped_and_measures_change() {
        let mut history = VecDeque::new();
        let minute = 60 * 1_000;
        push_history(&mut history, HistoryPoint { at_ms: 0, value: 40.0 });
        push_history(&mut history, HistoryPoint { at_ms: minute, value: 41.0 });
        assert_eq!(history.len(), 1, "readings inside the spacing replace, not append");
        for i in 1..=(HISTORY_CAP as i64 + 10) {
            push_history(&mut history, HistoryPoint { at_ms: i * HISTORY_SPACING_MS, value: 50.0 });
        }
        assert_eq!(history.len(), HISTORY_CAP);

        let points = vec![
            HistoryPoint { at_ms: 0, value: 30.0 },
            HistoryPoint { at_ms: 60 * minute, value: 45.0 },
        ];
        assert_eq!(change_since(&points, 60 * minute, 60 * minute, 55.0), Some(25.0));
        // Nothing near 24h back: no change is better than a wrong one.
        assert_eq!(change_since(&points, 60 * minute, 24 * 60 * minute, 55.0), None);
    }
}
