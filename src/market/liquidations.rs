//! Liquidation maps, analytics and the cascade model.
//!
//! # Read this before rendering anything from this module
//!
//! **No venue publishes where positions will be liquidated.** Not one. The
//! "liquidation heatmap" every crypto terminal sells is a model: an assumed
//! distribution of entry prices, an assumed distribution of leverage, applied
//! to reported open interest. It is a genuinely useful model. It is not data,
//! and the terminals that render it in the same style as the order book are
//! making a claim they cannot support.
//!
//! So this module splits the category in two and never mixes them:
//!
//! * [`modelled_levels`] and [`cascade_simulation`] are `Modelled`. Every
//!   assumption is a named constant, published in the response, and changeable
//!   by the caller.
//! * [`observed_liquidations`] is `Observed` — actual force-orders this
//!   deployment's collector recorded — and reports its coverage window
//!   honestly, because liquidation history cannot be backfilled and a
//!   deployment that started collecting last week has one week of it.
//!
//! A UI is free to show both. It is not free to imply the first is the second.

use serde::{Deserialize, Serialize};

use super::collector::{self, LiquidatedSide};
use super::sources::{self, Interval, Venue};
use super::{Coverage, Measure, VenueFailure, now_ms, percentile};

/// Leverage buckets and the share of open interest assumed to sit in each.
///
/// These are the model. They are a plausible retail-heavy profile and they are
/// **not measured** — no venue publishes the leverage distribution of its
/// book. They are a public constant so that a reader can disagree with them
/// concretely rather than being told a number and not where it came from.
pub const LEVERAGE_PROFILE: &[(f64, f64)] = &[
    (5.0, 0.10),
    (10.0, 0.22),
    (20.0, 0.26),
    (25.0, 0.18),
    (50.0, 0.16),
    (100.0, 0.08),
];

/// Maintenance-margin rate assumed across buckets. Real schedules are tiered
/// by notional and differ per venue and per symbol; a single rate is the
/// simplification this model makes, and it moves the projected level by a
/// fraction of a percent rather than changing its shape.
pub const MAINTENANCE_MARGIN_RATE: f64 = 0.005;

/// Price bins either side of spot.
const PRICE_BINS: usize = 60;

/// How far either side of spot the map extends.
const MAP_SPAN_PCT: f64 = 25.0;

// ---------------------------------------------------------------------------
// Modelled levels
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidationMap {
    pub symbol: String,
    pub venue: String,
    pub generated_at_ms: i64,
    pub spot: Option<f64>,
    pub open_interest: Option<f64>,
    pub open_interest_usd: Option<f64>,
    /// Price bins with the modelled notional that would be liquidated there.
    pub bins: Vec<LiquidationBin>,
    /// The heaviest clusters, above and below spot.
    pub clusters_above: Vec<LiquidationCluster>,
    pub clusters_below: Vec<LiquidationCluster>,
    /// Modelled notional liquidated by a move of ±2%, ±5% and ±10%.
    pub exposure_at_move: Vec<MoveExposure>,
    /// The assumptions, published with the output.
    pub model: ModelDescription,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LiquidationBin {
    pub price_from: f64,
    pub price_to: f64,
    /// Modelled notional of long positions liquidated in this band.
    pub long_notional: f64,
    /// Modelled notional of short positions liquidated in this band.
    pub short_notional: f64,
    /// Distance of the band's centre from spot, in percent.
    pub distance_pct: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidationCluster {
    pub price: f64,
    pub notional: f64,
    pub distance_pct: f64,
    /// `long` or `short` — the side that would be liquidated there.
    pub side: String,
    /// How many times the median bin's notional this cluster holds.
    pub times_median: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MoveExposure {
    pub move_pct: f64,
    /// Modelled long notional liquidated by a fall of `move_pct`.
    pub longs_liquidated: f64,
    /// Modelled short notional liquidated by a rise of `move_pct`.
    pub shorts_liquidated: f64,
    /// Each as a share of total open interest notional.
    pub longs_share_pct: f64,
    pub shorts_share_pct: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelDescription {
    pub leverage_buckets: Vec<(f64, f64)>,
    pub maintenance_margin_rate: f64,
    pub entry_distribution: String,
    pub method: String,
    pub not_measured: Vec<String>,
}

fn model_description() -> ModelDescription {
    ModelDescription {
        leverage_buckets: LEVERAGE_PROFILE.to_vec(),
        maintenance_margin_rate: MAINTENANCE_MARGIN_RATE,
        entry_distribution:
            "Entry prices are assumed to follow the traded volume-by-price profile of the recent window — positions are assumed to have been opened where volume actually traded, rather than uniformly."
                .into(),
        method:
            "For each price level in the volume profile and each leverage bucket, the long liquidation price is entry x (1 - 1/leverage + maintenance rate) and the short liquidation price is entry x (1 + 1/leverage - maintenance rate). Open-interest notional is split across levels by their volume share and across buckets by the bucket weights, then accumulated into price bins."
                .into(),
        not_measured: vec![
            "The leverage distribution of the book. No venue publishes it.".into(),
            "Where positions were actually opened. The volume profile is a proxy.".into(),
            "Isolated versus cross margin. Cross-margined positions liquidate at prices that depend on the rest of the account, which is unknowable from outside.".into(),
            "Tiered maintenance margin. A single rate is used across all sizes.".into(),
            "Positions on other venues, which is most of them.".into(),
        ],
    }
}

/// Build the modelled liquidation map for one symbol.
pub async fn modelled_levels(symbol: &str, venue: Venue, interval: Interval, bars: usize) -> LiquidationMap {
    let bars = bars.clamp(30, 500);
    let mut coverage = Coverage::default();

    let candles = sources::klines(venue, symbol, interval, bars).await;
    let open_interest = sources::open_interest(venue, symbol).await;

    let candles = match candles {
        Ok(candles) if candles.len() >= 10 => candles,
        Ok(_) => {
            coverage.window_truncated = true;
            coverage.summarise();
            return empty_map(symbol, venue, coverage);
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return empty_map(symbol, venue, coverage);
        }
    };
    let open_interest = match open_interest {
        Ok(point) => point,
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return empty_map(symbol, venue, coverage);
        }
    };
    coverage.venues_ok.push(venue.as_str().to_string());

    let spot = candles[candles.len() - 1].close;
    if spot <= 0.0 {
        coverage.summarise();
        return empty_map(symbol, venue, coverage);
    }
    // Open interest is in contracts on these venues; multiplying by spot is
    // the standard conversion for linear USDT perpetuals and is wrong for
    // inverse contracts, which this module does not cover.
    let open_interest_usd = open_interest.value_usd.unwrap_or(open_interest.value * spot);

    // Entry-price proxy: the volume profile of the window. A position is
    // assumed to have been opened where volume traded, which is a much better
    // assumption than "uniformly across the range" and still only a proxy.
    let profile = volume_by_price(&candles, 80);
    let total_weight: f64 = profile.iter().map(|(_, weight)| weight).sum();
    if total_weight <= 0.0 {
        coverage.summarise();
        return empty_map(symbol, venue, coverage);
    }

    let low = spot * (1.0 - MAP_SPAN_PCT / 100.0);
    let high = spot * (1.0 + MAP_SPAN_PCT / 100.0);
    let step = (high - low) / PRICE_BINS as f64;
    let mut bins: Vec<LiquidationBin> = (0..PRICE_BINS)
        .map(|index| {
            let from = low + step * index as f64;
            let to = from + step;
            LiquidationBin {
                price_from: from,
                price_to: to,
                long_notional: 0.0,
                short_notional: 0.0,
                distance_pct: ((from + to) / 2.0 / spot - 1.0) * 100.0,
            }
        })
        .collect();

    // Half the open interest is long and half is short, necessarily — every
    // contract has both sides. That is the one part of this model that is not
    // an assumption.
    let side_notional = open_interest_usd / 2.0;
    for (entry, weight) in &profile {
        let share = weight / total_weight;
        for (leverage, bucket_share) in LEVERAGE_PROFILE {
            let notional = side_notional * share * bucket_share;
            let long_price = entry * (1.0 - 1.0 / leverage + MAINTENANCE_MARGIN_RATE);
            let short_price = entry * (1.0 + 1.0 / leverage - MAINTENANCE_MARGIN_RATE);
            if let Some(index) = bin_index(long_price, low, step) {
                bins[index].long_notional += notional;
            }
            if let Some(index) = bin_index(short_price, low, step) {
                bins[index].short_notional += notional;
            }
        }
    }

    let mut sizes: Vec<f64> = bins
        .iter()
        .map(|bin| bin.long_notional + bin.short_notional)
        .filter(|value| *value > 0.0)
        .collect();
    sizes.sort_by(f64::total_cmp);
    let median = percentile(&sizes, 50.0).max(f64::MIN_POSITIVE);

    let mut clusters_below: Vec<LiquidationCluster> = bins
        .iter()
        .filter(|bin| bin.price_to <= spot && bin.long_notional > median * 1.5)
        .map(|bin| LiquidationCluster {
            price: (bin.price_from + bin.price_to) / 2.0,
            notional: bin.long_notional,
            distance_pct: bin.distance_pct,
            side: "long".to_string(),
            times_median: bin.long_notional / median,
        })
        .collect();
    clusters_below.sort_by(|left, right| right.notional.total_cmp(&left.notional));
    clusters_below.truncate(6);

    let mut clusters_above: Vec<LiquidationCluster> = bins
        .iter()
        .filter(|bin| bin.price_from >= spot && bin.short_notional > median * 1.5)
        .map(|bin| LiquidationCluster {
            price: (bin.price_from + bin.price_to) / 2.0,
            notional: bin.short_notional,
            distance_pct: bin.distance_pct,
            side: "short".to_string(),
            times_median: bin.short_notional / median,
        })
        .collect();
    clusters_above.sort_by(|left, right| right.notional.total_cmp(&left.notional));
    clusters_above.truncate(6);

    let exposure_at_move = [2.0, 5.0, 10.0]
        .into_iter()
        .map(|move_pct| {
            let down = spot * (1.0 - move_pct / 100.0);
            let up = spot * (1.0 + move_pct / 100.0);
            let longs: f64 = bins
                .iter()
                .filter(|bin| bin.price_to >= down && bin.price_from <= spot)
                .map(|bin| bin.long_notional)
                .sum();
            let shorts: f64 = bins
                .iter()
                .filter(|bin| bin.price_from <= up && bin.price_to >= spot)
                .map(|bin| bin.short_notional)
                .sum();
            MoveExposure {
                move_pct,
                longs_liquidated: longs,
                shorts_liquidated: shorts,
                longs_share_pct: if open_interest_usd > 0.0 { longs / open_interest_usd * 100.0 } else { 0.0 },
                shorts_share_pct: if open_interest_usd > 0.0 { shorts / open_interest_usd * 100.0 } else { 0.0 },
            }
        })
        .collect();

    let measures = vec![
        Measure::observed("open_interest_usd", open_interest_usd, "usd"),
        Measure::modelled(
            "largest_long_cluster_usd",
            clusters_below.first().map(|cluster| cluster.notional).unwrap_or(0.0),
            "usd",
            "Assumed leverage profile applied to reported open interest; entry prices proxied by the traded volume profile.",
        ),
        Measure::modelled(
            "largest_short_cluster_usd",
            clusters_above.first().map(|cluster| cluster.notional).unwrap_or(0.0),
            "usd",
            "Assumed leverage profile applied to reported open interest; entry prices proxied by the traded volume profile.",
        ),
    ];

    coverage.summarise();
    LiquidationMap {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        spot: Some(spot),
        open_interest: Some(open_interest.value),
        open_interest_usd: Some(open_interest_usd),
        bins,
        clusters_above,
        clusters_below,
        exposure_at_move,
        model: model_description(),
        measures,
        coverage,
        caveat: MODEL_CAVEAT.into(),
    }
}

const MODEL_CAVEAT: &str = "Modelled, not observed. No venue publishes where positions liquidate, so this applies an assumed leverage profile to reported open interest, with entry prices proxied by the traded volume profile. \
The assumptions are in the `model` block and every one of them is wrong in some detail. It covers one venue's linear USDT perpetual only. \
Treat a cluster as 'where a model says leverage is concentrated', which is a real and useful thing to know, and not as a price level that exists in anybody's order book.";

fn empty_map(symbol: &str, venue: Venue, coverage: Coverage) -> LiquidationMap {
    LiquidationMap {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        spot: None,
        open_interest: None,
        open_interest_usd: None,
        bins: Vec::new(),
        clusters_above: Vec::new(),
        clusters_below: Vec::new(),
        exposure_at_move: Vec::new(),
        model: model_description(),
        measures: Vec::new(),
        coverage,
        caveat: MODEL_CAVEAT.into(),
    }
}

fn bin_index(price: f64, low: f64, step: f64) -> Option<usize> {
    if !price.is_finite() || step <= 0.0 {
        return None;
    }
    let index = ((price - low) / step).floor();
    (index >= 0.0 && index < PRICE_BINS as f64).then_some(index as usize)
}

/// Volume by price over the window: `(price, volume)` pairs.
fn volume_by_price(candles: &[sources::Candle], levels: usize) -> Vec<(f64, f64)> {
    let high = candles.iter().map(|candle| candle.high).fold(f64::NEG_INFINITY, f64::max);
    let low = candles.iter().map(|candle| candle.low).fold(f64::INFINITY, f64::min);
    if !(high.is_finite() && low.is_finite()) || high <= low {
        return Vec::new();
    }
    let step = (high - low) / levels as f64;
    let mut buckets = vec![0.0_f64; levels];
    for candle in candles {
        let first = (((candle.low - low) / step) as usize).min(levels - 1);
        let last = (((candle.high - low) / step) as usize).min(levels - 1);
        let touched = (last - first + 1) as f64;
        let share = candle.volume / touched;
        for bucket in buckets.iter_mut().take(last + 1).skip(first) {
            *bucket += share;
        }
    }
    buckets
        .into_iter()
        .enumerate()
        .filter(|(_, volume)| *volume > 0.0)
        .map(|(index, volume)| (low + step * (index as f64 + 0.5), volume))
        .collect()
}

// ---------------------------------------------------------------------------
// Cascade
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CascadeSimulation {
    pub symbol: String,
    pub venue: String,
    pub generated_at_ms: i64,
    pub spot: Option<f64>,
    /// `down` or `up`.
    pub direction: String,
    /// The move that starts the cascade, in percent.
    pub shock_pct: f64,
    pub steps: Vec<CascadeStep>,
    /// Where the cascade stopped, and why.
    pub terminal_price: Option<f64>,
    pub terminal_move_pct: Option<f64>,
    pub stopped_because: String,
    pub total_liquidated_usd: f64,
    pub model: ModelDescription,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CascadeStep {
    pub round: usize,
    pub price: f64,
    pub move_pct: f64,
    /// Modelled notional liquidated in this round.
    pub liquidated_usd: f64,
    /// Additional price move that forced selling is modelled to cause.
    pub induced_move_pct: f64,
    /// Visible book notional available to absorb it, from one snapshot.
    pub absorbing_notional: f64,
}

/// Walk a shock through the modelled liquidation ladder, using the visible
/// order book to decide how much extra price movement forced selling causes.
///
/// This is the most speculative thing in the module and it is labelled as
/// such. It answers "if price fell 3%, how much leverage does the model say
/// sits in the way, and could the visible book absorb it" — a structural
/// question — and not "how far will price fall", which nothing here can
/// answer.
pub async fn cascade_simulation(symbol: &str, venue: Venue, shock_pct: f64, downward: bool) -> CascadeSimulation {
    const MAX_ROUNDS: usize = 8;
    let shock_pct = shock_pct.clamp(0.1, 20.0);

    let map = modelled_levels(symbol, venue, Interval::OneHour, 200).await;
    let mut coverage = map.coverage.clone();
    let Some(spot) = map.spot else {
        return CascadeSimulation {
            symbol: symbol.to_string(),
            venue: venue.as_str().to_string(),
            generated_at_ms: now_ms(),
            spot: None,
            direction: if downward { "down".into() } else { "up".into() },
            shock_pct,
            steps: Vec::new(),
            terminal_price: None,
            terminal_move_pct: None,
            stopped_because: "The liquidation map could not be built for this symbol.".into(),
            total_liquidated_usd: 0.0,
            model: model_description(),
            coverage,
            caveat: CASCADE_CAVEAT.into(),
        };
    };

    // Depth is a snapshot, and a deep one is what makes the absorption term
    // meaningful at all. A failure here is not fatal — the ladder still tells
    // you what is in the way — so it is recorded and the walk continues with
    // no absorption.
    let depth = sources::depth(venue, symbol, 500).await;
    let absorbing = match &depth {
        Ok(snapshot) => {
            let side = if downward { &snapshot.bids } else { &snapshot.asks };
            side.iter().map(|level| level.price * level.quantity).sum::<f64>()
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason: reason.clone() });
            0.0
        }
    };

    let mut price = spot * if downward { 1.0 - shock_pct / 100.0 } else { 1.0 + shock_pct / 100.0 };
    let mut previous_price = spot;
    let mut steps: Vec<CascadeStep> = Vec::new();
    let mut total = 0.0;
    let mut stopped_because = "No further leverage sits in the way within the mapped range.".to_string();

    for round in 1..=MAX_ROUNDS {
        // Everything the model puts between the last price and this one.
        let liquidated: f64 = map
            .bins
            .iter()
            .filter(|bin| {
                if downward {
                    bin.price_to <= previous_price && bin.price_from >= price
                } else {
                    bin.price_from >= previous_price && bin.price_to <= price
                }
            })
            .map(|bin| if downward { bin.long_notional } else { bin.short_notional })
            .sum();

        // Forced closing has to cross the spread. With no visible book to
        // absorb it the induced move is undefined rather than infinite, so the
        // walk stops instead of producing a number.
        let induced_move_pct = if absorbing > 0.0 {
            (liquidated / absorbing * shock_pct).min(shock_pct * 3.0)
        } else {
            0.0
        };

        steps.push(CascadeStep {
            round,
            price,
            move_pct: (price / spot - 1.0) * 100.0,
            liquidated_usd: liquidated,
            induced_move_pct,
            absorbing_notional: absorbing,
        });
        total += liquidated;

        if liquidated <= 0.0 {
            break;
        }
        if induced_move_pct <= 0.01 {
            stopped_because = if absorbing > 0.0 {
                "The visible book absorbs the forced flow without moving price materially further.".to_string()
            } else {
                "No order book snapshot was available, so no induced move could be estimated.".to_string()
            };
            break;
        }
        previous_price = price;
        price *= if downward { 1.0 - induced_move_pct / 100.0 } else { 1.0 + induced_move_pct / 100.0 };
        if round == MAX_ROUNDS {
            stopped_because = format!("Stopped after {MAX_ROUNDS} rounds; the model does not converge here, which is itself a finding.");
        }
    }

    coverage.summarise();
    CascadeSimulation {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        spot: Some(spot),
        direction: if downward { "down".into() } else { "up".into() },
        shock_pct,
        steps,
        terminal_price: Some(price),
        terminal_move_pct: Some((price / spot - 1.0) * 100.0),
        stopped_because,
        total_liquidated_usd: total,
        model: model_description(),
        coverage,
        caveat: CASCADE_CAVEAT.into(),
    }
}

const CASCADE_CAVEAT: &str = "A structural question, not a price forecast: it asks how much modelled leverage sits inside a given move and whether the visible book could absorb it. \
It inherits every assumption of the liquidation model, adds the assumption that forced flow moves price in proportion to the visible book it consumes, and ignores the market makers, arbitrageurs and dip buyers who arrive precisely during cascades. \
Real cascades also propagate across venues, which a single-venue book cannot see.";

// ---------------------------------------------------------------------------
// Observed liquidations
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservedLiquidations {
    pub symbols: Vec<String>,
    pub window_minutes: u64,
    pub generated_at_ms: i64,
    pub totals: LiquidationTotals,
    pub per_symbol: Vec<SymbolLiquidations>,
    /// Notional per minute across the window — the "velocity" read.
    pub velocity: Vec<VelocityPoint>,
    /// Totals by hour of day over the whole recorded file, not just the
    /// window: timing needs more than an hour of history to say anything.
    pub timing_by_hour_utc: Vec<HourlyLiquidation>,
    /// Largest single events in the window.
    pub largest: Vec<LargestLiquidation>,
    pub source: String,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct LiquidationTotals {
    pub long_usd: f64,
    pub short_usd: f64,
    pub events: usize,
    /// Long minus short, over the total. −1 = all longs, +1 = all shorts.
    pub imbalance: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SymbolLiquidations {
    pub symbol: String,
    pub long_usd: f64,
    pub short_usd: f64,
    pub events: usize,
    pub largest_usd: f64,
    /// True when the collector has never written a file for this symbol here.
    pub no_data: bool,
    /// True when older rows were skipped to bound the read.
    pub truncated: bool,
    pub first_recorded_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct VelocityPoint {
    pub minute_ms: i64,
    pub long_usd: f64,
    pub short_usd: f64,
    pub events: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HourlyLiquidation {
    pub hour_utc: u32,
    pub long_usd: f64,
    pub short_usd: f64,
    pub events: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LargestLiquidation {
    pub symbol: String,
    pub time_ms: i64,
    pub side: String,
    pub price: f64,
    pub notional: f64,
}

/// Force-orders this deployment actually recorded.
pub fn observed_liquidations(symbols: &[String], window_minutes: u64) -> ObservedLiquidations {
    let window_minutes = window_minutes.clamp(1, 60 * 24 * 7);
    let now = now_ms();
    let since = now.saturating_sub((window_minutes * 60 * 1_000) as i64);
    let dir = collector::data_dir();

    let mut totals = LiquidationTotals::default();
    let mut per_symbol = Vec::new();
    let mut velocity: Vec<VelocityPoint> = Vec::new();
    let mut hourly = vec![HourlyLiquidation { hour_utc: 0, long_usd: 0.0, short_usd: 0.0, events: 0 }; 24];
    for (hour, entry) in hourly.iter_mut().enumerate() {
        entry.hour_utc = hour as u32;
    }
    let mut largest: Vec<LargestLiquidation> = Vec::new();
    let mut coverage = Coverage::default();
    let mut any_data = false;

    for symbol in symbols {
        // Read the whole retained tail, not just the window: the hour-of-day
        // profile needs more than the window to mean anything, and the window
        // filter is applied per row below.
        let read = collector::read_liquidations(&dir, symbol, 0);
        if read.no_data {
            coverage.symbols_missing.push(symbol.clone());
            per_symbol.push(SymbolLiquidations {
                symbol: symbol.clone(),
                long_usd: 0.0,
                short_usd: 0.0,
                events: 0,
                largest_usd: 0.0,
                no_data: true,
                truncated: false,
                first_recorded_ms: None,
            });
            continue;
        }
        any_data = true;
        if read.truncated {
            coverage.window_truncated = true;
        }

        let mut entry = SymbolLiquidations {
            symbol: symbol.clone(),
            long_usd: 0.0,
            short_usd: 0.0,
            events: 0,
            largest_usd: 0.0,
            no_data: false,
            truncated: read.truncated,
            first_recorded_ms: read.first_time_ms,
        };

        for event in &read.rows {
            let hour = ((event.time_ms / 3_600_000) % 24) as usize;
            match event.liquidated_side() {
                LiquidatedSide::Long => hourly[hour].long_usd += event.notional,
                LiquidatedSide::Short => hourly[hour].short_usd += event.notional,
            }
            hourly[hour].events += 1;

            if event.time_ms < since {
                continue;
            }
            let side = match event.liquidated_side() {
                LiquidatedSide::Long => {
                    entry.long_usd += event.notional;
                    totals.long_usd += event.notional;
                    "long"
                }
                LiquidatedSide::Short => {
                    entry.short_usd += event.notional;
                    totals.short_usd += event.notional;
                    "short"
                }
            };
            entry.events += 1;
            totals.events += 1;
            entry.largest_usd = entry.largest_usd.max(event.notional);
            largest.push(LargestLiquidation {
                symbol: symbol.clone(),
                time_ms: event.time_ms,
                side: side.to_string(),
                price: event.price,
                notional: event.notional,
            });

            let minute = event.time_ms / 60_000 * 60_000;
            match velocity.iter_mut().find(|point| point.minute_ms == minute) {
                Some(point) => {
                    if side == "long" {
                        point.long_usd += event.notional;
                    } else {
                        point.short_usd += event.notional;
                    }
                    point.events += 1;
                }
                None => velocity.push(VelocityPoint {
                    minute_ms: minute,
                    long_usd: if side == "long" { event.notional } else { 0.0 },
                    short_usd: if side == "short" { event.notional } else { 0.0 },
                    events: 1,
                }),
            }
        }
        per_symbol.push(entry);
    }

    let total = totals.long_usd + totals.short_usd;
    totals.imbalance = (total > 0.0).then(|| (totals.short_usd - totals.long_usd) / total);

    velocity.sort_by_key(|point| point.minute_ms);
    largest.sort_by(|left, right| right.notional.total_cmp(&left.notional));
    largest.truncate(20);

    if any_data {
        coverage.venues_ok.push("deployment collector (Binance force-order feed)".to_string());
    }
    coverage.summarise();

    ObservedLiquidations {
        symbols: symbols.to_vec(),
        window_minutes,
        generated_at_ms: now,
        totals,
        per_symbol,
        velocity,
        timing_by_hour_utc: hourly,
        largest,
        source: "This deployment's own recording of the Binance futures force-order stream.".into(),
        coverage,
        caveat: OBSERVED_CAVEAT.into(),
    }
}

const OBSERVED_CAVEAT: &str = "Real events, with a real limit: coverage starts when this deployment's collector started, and liquidation history cannot be backfilled — the data does not exist to buy. \
A symbol marked `no_data` has never been collected here; that is not the same as 'no liquidations happened'. \
Binance also throttles its force-order feed to one message per second per symbol, so during a genuine cascade the recorded total is a floor, not a count.";

// ---------------------------------------------------------------------------
// Analytics
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidationLeaderboard {
    pub window_minutes: u64,
    pub generated_at_ms: i64,
    pub rows: Vec<LargestLiquidation>,
    pub coverage: Coverage,
    pub caveat: String,
}

/// The largest recorded single liquidations across the collected symbols.
pub fn leaderboard(symbols: &[String], window_minutes: u64) -> LiquidationLeaderboard {
    let observed = observed_liquidations(symbols, window_minutes);
    LiquidationLeaderboard {
        window_minutes: observed.window_minutes,
        generated_at_ms: observed.generated_at_ms,
        rows: observed.largest,
        coverage: observed.coverage,
        caveat: "One venue, and only the symbols this deployment collects. A leaderboard over three symbols is a leaderboard over three symbols.".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_leverage_profile_is_a_probability_distribution() {
        let total: f64 = LEVERAGE_PROFILE.iter().map(|(_, share)| share).sum();
        assert!((total - 1.0).abs() < 1e-9, "bucket shares sum to {total}");
        assert!(LEVERAGE_PROFILE.iter().all(|(leverage, share)| *leverage > 1.0 && *share > 0.0));
    }

    /// The model's arithmetic, checked directly: a 10x long liquidates about
    /// 10% below entry, less the maintenance margin.
    #[test]
    fn liquidation_prices_sit_where_the_leverage_says_they_do() {
        let entry = 100.0;
        let long_10x = entry * (1.0 - 1.0 / 10.0 + MAINTENANCE_MARGIN_RATE);
        let short_10x = entry * (1.0 + 1.0 / 10.0 - MAINTENANCE_MARGIN_RATE);
        assert!((long_10x - 90.5).abs() < 1e-9, "{long_10x}");
        assert!((short_10x - 109.5).abs() < 1e-9, "{short_10x}");
        // Higher leverage liquidates closer to entry, on both sides.
        let long_100x = entry * (1.0 - 1.0 / 100.0 + MAINTENANCE_MARGIN_RATE);
        assert!(long_100x > long_10x);
    }

    #[test]
    fn bin_indexing_rejects_prices_outside_the_map() {
        let low = 90.0;
        let step = 1.0;
        assert_eq!(bin_index(90.0, low, step), Some(0));
        assert_eq!(bin_index(89.9, low, step), None);
        assert_eq!(bin_index(90.0 + PRICE_BINS as f64, low, step), None);
        assert_eq!(bin_index(f64::NAN, low, step), None);
    }

    #[test]
    fn volume_by_price_spreads_a_bar_across_the_levels_it_touched() {
        let candles = vec![sources::Candle {
            open_time: 0,
            open: 100.0,
            high: 110.0,
            low: 100.0,
            close: 105.0,
            volume: 10.0,
            quote_volume: 0.0,
            taker_buy_volume: None,
        }];
        let profile = volume_by_price(&candles, 10);
        let total: f64 = profile.iter().map(|(_, volume)| volume).sum();
        assert!((total - 10.0).abs() < 1e-9, "volume was not conserved: {total}");
        assert!(profile.len() > 1, "a ten-point bar collapsed into one level");
    }

    #[test]
    fn a_flat_series_has_no_volume_profile_rather_than_a_degenerate_one() {
        let candles = vec![sources::Candle {
            open_time: 0,
            open: 100.0,
            high: 100.0,
            low: 100.0,
            close: 100.0,
            volume: 10.0,
            quote_volume: 0.0,
            taker_buy_volume: None,
        }];
        assert!(volume_by_price(&candles, 10).is_empty());
    }

    /// Every assumption the map makes must be published with it. This is the
    /// difference between a model and a claim.
    #[test]
    fn the_model_publishes_what_it_did_not_measure() {
        let model = model_description();
        assert!(!model.not_measured.is_empty());
        assert!(model.not_measured.iter().any(|line| line.contains("leverage distribution")));
        assert!(model.method.contains("liquidation price"));
        assert_eq!(model.leverage_buckets.len(), LEVERAGE_PROFILE.len());
    }

    #[test]
    fn observed_totals_report_an_imbalance_only_when_something_happened() {
        let mut totals = LiquidationTotals::default();
        assert!(totals.imbalance.is_none());
        totals.long_usd = 300.0;
        totals.short_usd = 100.0;
        let total = totals.long_usd + totals.short_usd;
        totals.imbalance = Some((totals.short_usd - totals.long_usd) / total);
        assert!((totals.imbalance.expect("imbalance") + 0.5).abs() < 1e-9);
    }

    #[test]
    fn a_symbol_with_no_recording_is_marked_no_data_not_zero() {
        // The collector directory almost certainly does not exist in a test
        // environment, which is exactly the case being asserted.
        let observed = observed_liquidations(&["ZZZTESTUSDT".to_string()], 60);
        assert_eq!(observed.per_symbol.len(), 1);
        assert!(observed.per_symbol[0].no_data);
        assert!(observed.coverage.symbols_missing.contains(&"ZZZTESTUSDT".to_string()));
    }
}
