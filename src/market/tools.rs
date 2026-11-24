//! Calculators and detectors that take a position or a level as their subject.
//!
//! Everything here answers a question a trader actually asks — where does the
//! stop go, how big is the position, is this level being run, which venue
//! moves first — and answers it with arithmetic that is shown rather than
//! asserted.
//!
//! The one that matters most is [`quant_signals`], because it is where this
//! platform's answer differs from every terminal's. A "quant signals" tab is
//! normally a list of indicator readings labelled BUY and SELL. This one
//! returns the same readings with their **research status attached** — and on
//! this platform most of those statuses are "rejected" or "never tested",
//! because that is what the research found.

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use super::sources::{self, Interval, Venue};
use super::{Coverage, VenueFailure, correlation, now_ms, percentile, returns};
use crate::trading::patterns::{self, Bar};
use crate::trading::playbook::{self, PlanInputs};
use crate::trading::scanner::{SERIES_SUMMARY_METRICS, summarize_series};

// ---------------------------------------------------------------------------
// Stop and target finder
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopTargetPlan {
    pub symbol: String,
    pub venue: String,
    pub interval: String,
    pub side: String,
    pub generated_at_ms: i64,
    pub last_price: Option<f64>,
    /// Median bar range — the unit everything below is measured in.
    pub noise_unit: Option<f64>,
    pub candidates: Vec<StopCandidate>,
    pub targets: Vec<TargetCandidate>,
    /// The full rules-based plan for this market, from the same engine the
    /// chart reader uses, so the two never disagree.
    pub plan_bias: String,
    pub plan_summary: Vec<String>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopCandidate {
    pub price: f64,
    /// `structure`, `level`, `volatility`.
    pub basis: String,
    pub distance_pct: f64,
    /// Distance in median bar ranges. Under about 1 the stop is inside the
    /// market's ordinary noise.
    pub noise_multiple: f64,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetCandidate {
    pub price: f64,
    pub basis: String,
    pub distance_pct: f64,
    /// Against the tightest stop that still clears the noise floor.
    pub reward_risk: Option<f64>,
    pub note: String,
}

/// Where a stop and targets could go on live market data.
///
/// Levels come from the same pivot-clustering the chart reader uses, so a user
/// who reads a photo and then opens the live chart gets consistent answers
/// rather than two tools disagreeing about where support is.
pub async fn stop_target_finder(symbol: &str, venue: Venue, interval: Interval, long: bool) -> StopTargetPlan {
    let mut coverage = Coverage::default();
    let candles = match sources::klines(venue, symbol, interval, 300).await {
        Ok(candles) if candles.len() >= patterns::MIN_PATTERN_BARS => {
            coverage.venues_ok.push(venue.as_str().to_string());
            candles
        }
        Ok(_) => {
            coverage.window_truncated = true;
            coverage.summarise();
            return empty_plan(symbol, venue, interval, long, coverage);
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return empty_plan(symbol, venue, interval, long, coverage);
        }
    };

    let bars: Vec<Bar> = candles
        .iter()
        .enumerate()
        .map(|(index, candle)| Bar {
            index,
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
            volume: candle.volume,
        })
        .collect();
    let report = patterns::analyze(&bars, true);
    let last_price = bars[bars.len() - 1].close;

    let mut ranges: Vec<f64> = bars.iter().map(|bar| bar.range()).filter(|value| *value > 0.0).collect();
    ranges.sort_by(f64::total_cmp);
    let noise = percentile(&ranges, 50.0);

    let mut candidates: Vec<StopCandidate> = Vec::new();

    // 1. The last confirmed swing beyond price — the structural stop.
    let swing = report
        .pivots
        .iter()
        .rev()
        .find(|pivot| {
            if long {
                pivot.kind == patterns::PivotKind::Low && pivot.price < last_price
            } else {
                pivot.kind == patterns::PivotKind::High && pivot.price > last_price
            }
        })
        .map(|pivot| pivot.price);
    if let Some(price) = swing {
        candidates.push(make_stop(price, last_price, noise, "structure",
            "Beyond the last confirmed swing. The most common structural stop, and the one the most stops cluster at."));
    }

    // 2. Just beyond the nearest strong level.
    let level = report
        .levels
        .iter()
        .filter(|level| if long { level.price < last_price } else { level.price > last_price })
        .max_by(|left, right| left.strength.total_cmp(&right.strength))
        .map(|level| if long { level.price - level.half_width } else { level.price + level.half_width });
    if let Some(price) = level {
        candidates.push(make_stop(price, last_price, noise, "level",
            "Just outside the strongest nearby level, so the stop survives a wick into it."));
    }

    // 3. A pure volatility stop, for when structure gives nothing usable.
    if noise > 0.0 {
        let price = if long { last_price - noise * 2.0 } else { last_price + noise * 2.0 };
        candidates.push(make_stop(price, last_price, noise, "volatility",
            "Two median bar ranges away. Uses no structure at all, which makes it the honest fallback when there is none."));
    }

    candidates.sort_by(|left, right| left.noise_multiple.total_cmp(&right.noise_multiple));
    // The tightest stop that is still outside the noise is the reference for
    // every reward-to-risk figure below. Using the tightest stop outright
    // would flatter every ratio.
    let reference_stop = candidates
        .iter()
        .find(|candidate| candidate.noise_multiple >= 1.0)
        .or_else(|| candidates.last())
        .map(|candidate| candidate.price);

    let risk = reference_stop.map(|stop| (last_price - stop).abs()).filter(|value| *value > 0.0);
    let mut targets: Vec<TargetCandidate> = report
        .levels
        .iter()
        .filter(|level| if long { level.price > last_price } else { level.price < last_price })
        .take(4)
        .map(|level| TargetCandidate {
            price: level.price,
            basis: "level".into(),
            distance_pct: (level.price - last_price) / last_price * 100.0,
            reward_risk: risk.map(|risk| (level.price - last_price).abs() / risk),
            note: format!("A level with {} touches. Price stalls at levels more reliably than it reaches projections.", level.touches),
        })
        .collect();
    for pattern in report.chart_patterns.iter().take(3) {
        if let Some(target) = pattern.measured_target {
            let correct_side = if long { target > last_price } else { target < last_price };
            if correct_side {
                targets.push(TargetCandidate {
                    price: target,
                    basis: "measured_move".into(),
                    distance_pct: (target - last_price) / last_price * 100.0,
                    reward_risk: risk.map(|risk| (target - last_price).abs() / risk),
                    note: format!("{}'s measured move — a convention, not a forecast.", pattern.label),
                });
            }
        }
    }
    targets.sort_by(|left, right| {
        (left.price - last_price).abs().total_cmp(&(right.price - last_price).abs())
    });
    targets.truncate(5);

    let klines = sources::to_klines(&candles, interval);
    let metrics = summarize_series(&klines, &SERIES_SUMMARY_METRICS, true);
    let plan = playbook::build_plan(&bars, &report, &metrics, PlanInputs::default());

    coverage.summarise();
    StopTargetPlan {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        side: if long { "long".into() } else { "short".into() },
        generated_at_ms: now_ms(),
        last_price: Some(last_price),
        noise_unit: (noise > 0.0).then_some(noise),
        candidates,
        targets,
        plan_bias: plan.bias.as_str().to_string(),
        plan_summary: plan.reasoning,
        coverage,
        caveat: "These are candidate levels, not a recommendation, and the side was your input rather than the tool's conclusion — \
the `plan_bias` field is what the rules-based reading of this chart actually says, which may be the opposite or 'stand aside'. \
A stop closer than one median bar range will be hit by bars that mean nothing.".into(),
    }
}

fn make_stop(price: f64, last_price: f64, noise: f64, basis: &str, note: &str) -> StopCandidate {
    StopCandidate {
        price,
        basis: basis.to_string(),
        distance_pct: if last_price > 0.0 { (price - last_price) / last_price * 100.0 } else { 0.0 },
        noise_multiple: if noise > 0.0 { (price - last_price).abs() / noise } else { 0.0 },
        note: note.to_string(),
    }
}

fn empty_plan(symbol: &str, venue: Venue, interval: Interval, long: bool, coverage: Coverage) -> StopTargetPlan {
    StopTargetPlan {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        side: if long { "long".into() } else { "short".into() },
        generated_at_ms: now_ms(),
        last_price: None,
        noise_unit: None,
        candidates: Vec::new(),
        targets: Vec::new(),
        plan_bias: "stand_aside".into(),
        plan_summary: vec!["Not enough market data to place a level.".into()],
        coverage,
        caveat: "Not enough history for this symbol and interval.".into(),
    }
}

// ---------------------------------------------------------------------------
// Position sizing
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PositionSizing {
    pub entry: f64,
    pub stop: f64,
    pub side: String,
    pub account_equity: f64,
    pub risk_fraction: f64,
    /// Currency at risk if the stop fills exactly.
    pub risk_amount: f64,
    pub risk_per_unit: f64,
    pub quantity: Option<f64>,
    pub notional: Option<f64>,
    /// Leverage implied by that notional against the account.
    pub implied_leverage: Option<f64>,
    /// Where an isolated position at the requested leverage would be
    /// liquidated, and whether the stop sits inside it.
    pub liquidation_price: Option<f64>,
    pub stop_is_beyond_liquidation: Option<bool>,
    /// Round-trip fees at the given rate, and what they cost in R.
    pub fee_cost: Option<f64>,
    pub fee_cost_in_r: Option<f64>,
    pub warnings: Vec<String>,
    pub formula: String,
    pub caveat: String,
}

/// Size a position from the stop, and check the arithmetic that usually gets
/// skipped: whether the stop is even reachable before liquidation, and what
/// the fees cost as a fraction of the risk.
pub fn position_sizing(
    entry: f64,
    stop: f64,
    long: bool,
    account_equity: f64,
    risk_fraction: f64,
    leverage: Option<f64>,
    fee_rate: f64,
) -> Result<PositionSizing, String> {
    if !(entry.is_finite() && stop.is_finite()) || entry <= 0.0 || stop <= 0.0 {
        return Err("Entry and stop must be positive numbers.".to_string());
    }
    if (long && stop >= entry) || (!long && stop <= entry) {
        return Err(format!(
            "A {} stop must be {} the entry.",
            if long { "long" } else { "short" },
            if long { "below" } else { "above" }
        ));
    }
    if !account_equity.is_finite() || account_equity <= 0.0 {
        return Err("Account equity must be a positive number.".to_string());
    }
    let risk_fraction = risk_fraction.clamp(0.0001, 0.5);
    let fee_rate = fee_rate.clamp(0.0, 0.01);

    let risk_per_unit = (entry - stop).abs();
    let risk_amount = account_equity * risk_fraction;
    let quantity = (risk_per_unit > 0.0).then(|| risk_amount / risk_per_unit);
    let notional = quantity.map(|quantity| quantity * entry);
    let implied_leverage = notional.map(|notional| notional / account_equity);

    let mut warnings = Vec::new();
    // Liquidation on an isolated position at the requested leverage, using the
    // same maintenance-margin assumption as the liquidation model so the two
    // screens agree.
    let liquidation_price = leverage.filter(|value| *value > 1.0).map(|leverage| {
        let margin = 1.0 / leverage - super::liquidations::MAINTENANCE_MARGIN_RATE;
        if long { entry * (1.0 - margin) } else { entry * (1.0 + margin) }
    });
    let stop_is_beyond_liquidation = liquidation_price.map(|liquidation| {
        let beyond = if long { stop <= liquidation } else { stop >= liquidation };
        if beyond {
            warnings.push(
                "The stop sits at or beyond the liquidation price: the position would be closed by the exchange before the stop was reached. Reduce leverage or widen the stop."
                    .to_string(),
            );
        }
        beyond
    });
    if let Some(leverage) = implied_leverage {
        if leverage > 20.0 {
            warnings.push(format!(
                "This size implies {leverage:.1}x leverage against the account. The stop distance, not the leverage number, is what sets the risk — but a position this size leaves no room for a second one."
            ));
        }
    }

    let fee_cost = notional.map(|notional| notional * fee_rate * 2.0);
    let fee_cost_in_r = fee_cost.map(|cost| cost / risk_amount);
    if let Some(ratio) = fee_cost_in_r {
        if ratio > 0.15 {
            warnings.push(format!(
                "Round-trip fees are {:.0}% of the amount at risk. A stop this tight is being paid for twice.",
                ratio * 100.0
            ));
        }
    }

    Ok(PositionSizing {
        entry,
        stop,
        side: if long { "long".into() } else { "short".into() },
        account_equity,
        risk_fraction,
        risk_amount,
        risk_per_unit,
        quantity,
        notional,
        implied_leverage,
        liquidation_price,
        stop_is_beyond_liquidation,
        fee_cost,
        fee_cost_in_r,
        warnings,
        formula: "quantity = account_equity x risk_fraction / |entry - stop|".into(),
        caveat: "Sizing from the stop keeps the loss fixed when the stop moves, which is the point. It assumes the stop fills at its price — in a fast market it will not, and a gap through the level costs more than the number above.".into(),
    })
}

// ---------------------------------------------------------------------------
// Stop-hunt detector
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopHuntReport {
    pub symbol: String,
    pub venue: String,
    pub interval: String,
    pub generated_at_ms: i64,
    pub bars_examined: usize,
    pub events: Vec<StopHuntEvent>,
    /// Share of level tests that reversed rather than held through.
    pub sweep_rate_pct: Option<f64>,
    pub level_tests: usize,
    pub reading: String,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopHuntEvent {
    pub bar_index: usize,
    pub time_ms: i64,
    pub level: f64,
    /// `above` when a high was taken out, `below` when a low was.
    pub direction: String,
    /// How far past the level the wick reached, in median bar ranges.
    pub overshoot_noise_multiple: f64,
    /// True when the bar closed back on the original side within one bar.
    pub reversed: bool,
    pub note: String,
}

/// Find bars that pierced a level and closed back inside it.
///
/// The name of this pattern implies intent that cannot be observed. What is
/// observable is the sequence — level taken, close back inside — and that is
/// what this reports, along with how often it happens on this symbol, which
/// is the number that decides whether any individual instance is notable.
pub async fn stop_hunt_detector(symbol: &str, venue: Venue, interval: Interval, bars: usize) -> StopHuntReport {
    let bars = bars.clamp(60, 600);
    let mut coverage = Coverage::default();
    let candles = match sources::klines(venue, symbol, interval, bars).await {
        Ok(candles) if candles.len() >= patterns::MIN_PATTERN_BARS => {
            coverage.venues_ok.push(venue.as_str().to_string());
            candles
        }
        Ok(_) | Err(_) => {
            coverage.window_truncated = true;
            coverage.summarise();
            return StopHuntReport {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                interval: interval.as_str().to_string(),
                generated_at_ms: now_ms(),
                bars_examined: 0,
                events: Vec::new(),
                sweep_rate_pct: None,
                level_tests: 0,
                reading: "Not enough history to look for level sweeps.".into(),
                coverage,
                caveat: SWEEP_CAVEAT.into(),
            };
        }
    };

    let series: Vec<Bar> = candles
        .iter()
        .enumerate()
        .map(|(index, candle)| Bar {
            index,
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
            volume: candle.volume,
        })
        .collect();
    let strength = patterns::adaptive_pivot_strength(series.len());
    let pivots = patterns::find_pivots(&series, strength);
    let mut ranges: Vec<f64> = series.iter().map(|bar| bar.range()).filter(|value| *value > 0.0).collect();
    ranges.sort_by(f64::total_cmp);
    let noise = percentile(&ranges, 50.0).max(f64::MIN_POSITIVE);

    let mut events = Vec::new();
    let mut level_tests = 0usize;
    for pivot in &pivots {
        // Only bars after the pivot was confirmed can test it — using earlier
        // bars would be looking at the swing that created the level.
        let from = pivot.index + strength + 1;
        for bar in series.iter().skip(from) {
            let taken = match pivot.kind {
                patterns::PivotKind::High => bar.high > pivot.price,
                patterns::PivotKind::Low => bar.low < pivot.price,
            };
            if !taken {
                continue;
            }
            level_tests += 1;
            let reversed = match pivot.kind {
                patterns::PivotKind::High => bar.close < pivot.price,
                patterns::PivotKind::Low => bar.close > pivot.price,
            };
            let overshoot = match pivot.kind {
                patterns::PivotKind::High => bar.high - pivot.price,
                patterns::PivotKind::Low => pivot.price - bar.low,
            };
            if reversed && overshoot > noise * 0.15 {
                events.push(StopHuntEvent {
                    bar_index: bar.index,
                    time_ms: candles[bar.index].open_time,
                    level: pivot.price,
                    direction: if pivot.kind == patterns::PivotKind::High { "above".to_string() } else { "below".to_string() },
                    overshoot_noise_multiple: overshoot / noise,
                    reversed: true,
                    note: "The level was taken intrabar and the bar closed back inside it.".into(),
                });
            }
            // Only the first test of each level is interesting; after that the
            // level has been through and is no longer the same object.
            break;
        }
    }
    events.sort_by(|left, right| right.bar_index.cmp(&left.bar_index));
    events.truncate(20);

    let sweep_rate_pct = (level_tests > 0).then(|| events.len() as f64 / level_tests as f64 * 100.0);
    let reading = match sweep_rate_pct {
        Some(rate) if rate > 50.0 => format!(
            "{rate:.0}% of level tests on this symbol closed back inside. Sweeps are the norm here, so an individual one is not evidence of anything."
        ),
        Some(rate) => format!("{rate:.0}% of level tests closed back inside."),
        None => "No confirmed levels were tested in this window.".to_string(),
    };

    coverage.summarise();
    StopHuntReport {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        generated_at_ms: now_ms(),
        bars_examined: series.len(),
        events,
        sweep_rate_pct,
        level_tests,
        reading,
        coverage,
        caveat: SWEEP_CAVEAT.into(),
    }
}

const SWEEP_CAVEAT: &str = "The name of this pattern asserts intent that cannot be observed from outside. What is measured is a sequence: a level was taken intrabar and the bar closed back inside it. \
The base rate matters more than any instance — on most symbols half of all level tests do this, which makes an individual one unremarkable. \
Intrabar order is also unknown from klines: a bar that pierced and recovered and a bar that recovered and pierced look identical.";

// ---------------------------------------------------------------------------
// Cross-venue
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExchangeRace {
    pub symbol: String,
    pub generated_at_ms: i64,
    pub rows: Vec<VenueRow>,
    /// Widest price gap between venues, in basis points.
    pub price_spread_bps: Option<f64>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueRow {
    pub venue: String,
    pub last_price: Option<f64>,
    pub change_pct_24h: Option<f64>,
    pub quote_volume_24h: Option<f64>,
    pub spread_bps: Option<f64>,
    pub funding_bps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

/// The same symbol on every venue, side by side.
pub async fn exchange_race(symbol: &str) -> ExchangeRace {
    let mut coverage = Coverage::default();
    let rows: Vec<VenueRow> = stream::iter(Venue::ALL)
        .map(|venue| async move {
            let ticker = sources::ticker(venue, symbol).await;
            let depth = sources::depth(venue, symbol, 20).await.ok();
            let funding = if venue.serves_derivatives() {
                sources::funding_now(venue, symbol).await.ok().map(|(point, _)| point.rate * 10_000.0)
            } else {
                None
            };
            match ticker {
                Ok(ticker) => VenueRow {
                    venue: venue.as_str().to_string(),
                    last_price: Some(ticker.last_price),
                    change_pct_24h: Some(ticker.change_pct_24h),
                    quote_volume_24h: Some(ticker.quote_volume_24h),
                    spread_bps: depth.and_then(|snapshot| snapshot.spread_bps()),
                    funding_bps: funding,
                    unavailable_reason: None,
                },
                Err(reason) => VenueRow {
                    venue: venue.as_str().to_string(),
                    last_price: None,
                    change_pct_24h: None,
                    quote_volume_24h: None,
                    spread_bps: None,
                    funding_bps: None,
                    unavailable_reason: Some(reason),
                },
            }
        })
        .buffer_unordered(5)
        .collect()
        .await;

    for row in &rows {
        match &row.unavailable_reason {
            Some(reason) => coverage
                .venues_failed
                .push(VenueFailure { venue: row.venue.clone(), reason: reason.clone() }),
            None => coverage.venues_ok.push(row.venue.clone()),
        }
    }

    let prices: Vec<f64> = rows.iter().filter_map(|row| row.last_price).collect();
    let price_spread_bps = if prices.len() >= 2 {
        let high = prices.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let low = prices.iter().copied().fold(f64::INFINITY, f64::min);
        let mid = (high + low) / 2.0;
        (mid > 0.0).then(|| (high - low) / mid * 10_000.0)
    } else {
        None
    };

    let mut rows = rows;
    rows.sort_by(|left, right| {
        right.quote_volume_24h.unwrap_or(0.0).total_cmp(&left.quote_volume_24h.unwrap_or(0.0))
    });

    coverage.summarise();
    ExchangeRace {
        symbol: symbol.to_string(),
        generated_at_ms: now_ms(),
        rows,
        price_spread_bps,
        coverage,
        caveat: "The rows are not simultaneous — each is a separate request, taken up to a couple of seconds apart — so a small price gap between venues is as likely to be latency as dislocation. \
Two of the five venues here are read for price and volume only and have no funding column. A gap that survives fees, transfer time and both venues' spreads is a much smaller number than the one shown.".into(),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeadLagReport {
    pub symbol: String,
    pub interval: String,
    pub bars: usize,
    pub generated_at_ms: i64,
    pub pairs: Vec<LeadLagPair>,
    pub reading: String,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeadLagPair {
    pub leader_candidate: String,
    pub follower_candidate: String,
    /// Correlation at zero lag.
    pub contemporaneous: Option<f64>,
    /// Correlation with the leader's returns shifted one bar earlier.
    pub lead_one_bar: Option<f64>,
    /// The reverse, so the asymmetry is visible rather than asserted.
    pub lag_one_bar: Option<f64>,
    pub verdict: String,
}

/// Whether one venue's returns lead another's.
///
/// Almost always the answer is "no, at this resolution" — venues arbitrage
/// each other in milliseconds and the smallest bar available here is a minute.
/// The tool exists to show that clearly rather than to be omitted, because the
/// claim that one exchange "leads" is made constantly and is testable.
pub async fn lead_lag(symbol: &str, interval: Interval, bars: usize) -> LeadLagReport {
    let bars = bars.clamp(60, 1_000);
    let mut coverage = Coverage::default();

    let series: Vec<(Venue, Option<Vec<f64>>)> = stream::iter(Venue::FULL_DERIVATIVES)
        .map(|venue| async move {
            let closes = sources::klines(venue, symbol, interval, bars)
                .await
                .ok()
                .map(|candles| candles.iter().map(|candle| candle.close).collect::<Vec<f64>>());
            (venue, closes)
        })
        .buffer_unordered(3)
        .collect()
        .await;

    let usable: Vec<(Venue, Vec<f64>)> = series
        .into_iter()
        .filter_map(|(venue, closes)| {
            let closes = closes?;
            (closes.len() >= 30).then(|| {
                coverage.venues_ok.push(venue.as_str().to_string());
                (venue, returns(&closes))
            })
        })
        .collect();

    let mut pairs = Vec::new();
    for left_index in 0..usable.len() {
        for right_index in left_index + 1..usable.len() {
            let (left_venue, left_returns) = &usable[left_index];
            let (right_venue, right_returns) = &usable[right_index];
            let overlap = left_returns.len().min(right_returns.len());
            if overlap < 30 {
                continue;
            }
            let left_tail = &left_returns[left_returns.len() - overlap..];
            let right_tail = &right_returns[right_returns.len() - overlap..];
            let contemporaneous = correlation(left_tail, right_tail);
            // "Left leads": left's returns at t-1 against right's at t.
            let lead = correlation(&left_tail[..overlap - 1], &right_tail[1..]);
            let lag = correlation(&left_tail[1..], &right_tail[..overlap - 1]);

            let verdict = match (contemporaneous, lead, lag) {
                (Some(now), Some(lead), Some(lag)) => {
                    if lead.abs() < 0.05 && lag.abs() < 0.05 {
                        format!(
                            "No lead either way: contemporaneous correlation is {now:.2} and both one-bar correlations are inside noise. The venues move together, as arbitrage requires."
                        )
                    } else if lead > lag + 0.05 {
                        format!("{} leads by about one bar at this resolution ({lead:.2} against {lag:.2}).", left_venue.as_str())
                    } else if lag > lead + 0.05 {
                        format!("{} leads by about one bar at this resolution ({lag:.2} against {lead:.2}).", right_venue.as_str())
                    } else {
                        format!("No measurable lead: {lead:.2} versus {lag:.2}.")
                    }
                }
                _ => "Not enough overlapping history to compare.".to_string(),
            };

            pairs.push(LeadLagPair {
                leader_candidate: left_venue.as_str().to_string(),
                follower_candidate: right_venue.as_str().to_string(),
                contemporaneous,
                lead_one_bar: lead,
                lag_one_bar: lag,
                verdict,
            });
        }
    }

    let reading = if pairs.iter().all(|pair| pair.verdict.contains("No lead") || pair.verdict.contains("No measurable")) {
        "No venue leads any other at this bar size — which is the expected result, and worth seeing rather than assuming.".to_string()
    } else {
        "At least one pair shows an asymmetry. Check the sample size before treating it as real.".to_string()
    };

    coverage.summarise();
    LeadLagReport {
        symbol: symbol.to_string(),
        interval: interval.as_str().to_string(),
        bars,
        generated_at_ms: now_ms(),
        pairs,
        reading,
        coverage,
        caveat: "Cross-venue price discovery happens in milliseconds; the smallest bar available here is a minute, so a genuine lead would have to be enormous to survive aggregation. \
A correlation of 0.05 on a few hundred bars is inside the noise, and testing several pairs at once makes finding one by chance more likely, not less.".into(),
    }
}

// ---------------------------------------------------------------------------
// Quant signals
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuantSignals {
    pub symbol: String,
    pub venue: String,
    pub interval: String,
    pub generated_at_ms: i64,
    pub signals: Vec<QuantSignal>,
    /// Count by research status, so the shape of the list is visible before
    /// any individual row is read.
    pub validated_count: usize,
    pub rejected_count: usize,
    pub untested_count: usize,
    pub coverage: Coverage,
    pub caveat: String,
}

/// One reading, with what the platform's own research found about it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuantSignal {
    pub key: String,
    pub label: String,
    pub value: Option<f64>,
    pub unit: String,
    /// What the reading says right now, in words.
    pub state: String,
    /// `validated`, `rejected`, `untested` or `descriptive`.
    pub research_status: String,
    /// What was actually found, including when the answer was "nothing".
    pub research_note: String,
}

/// The platform's readings for one symbol, each carrying its research status.
///
/// This is deliberately the opposite of a signals tab. Most rows say
/// `rejected` or `untested`, because that is what this platform's research
/// found, and a list where everything is a signal is a list where nothing has
/// been tested.
pub async fn quant_signals(symbol: &str, venue: Venue, interval: Interval) -> QuantSignals {
    let mut coverage = Coverage::default();
    let mut signals: Vec<QuantSignal> = Vec::new();

    // --- funding z-score: the one validated result ------------------------
    match sources::funding_history(venue, symbol, 200).await {
        Ok(history) if history.len() >= 20 => {
            coverage.venues_ok.push(venue.as_str().to_string());
            let rates: Vec<f64> = history.iter().map(|point| point.rate).collect();
            let score = super::z_score(&rates);
            signals.push(QuantSignal {
                key: "funding_zscore".into(),
                label: "Funding z-score".into(),
                value: score,
                unit: "sigma".into(),
                state: match score {
                    Some(value) if value > 2.0 => "Funding is unusually positive: longs are paying well above this symbol's own norm.".into(),
                    Some(value) if value < -2.0 => "Funding is unusually negative: shorts are paying well above this symbol's own norm.".into(),
                    Some(value) => format!("Funding is {value:+.2} standard deviations from its own mean — inside the normal range."),
                    None => "Funding has been constant, so it has no z-score.".into(),
                },
                research_status: "rejected".into(),
                research_note: "Not confirmed as an edge. An earlier pooled test of fading extreme funding on BTC and ETH looked strong (t = 3.36), \
but a 2026-11-22 replay of the live bot's exact rules (2022-2026, 10 bps round trip plus funding payments) was not statistically significant \
(p = 0.20) and lost money at double fees. This row is the reading, not a trading signal.".into(),
            });
        }
        Ok(_) => coverage.window_truncated = true,
        Err(reason) => coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason }),
    }

    // --- indicator panel: descriptive, and labelled as such ---------------
    match sources::klines(venue, symbol, interval, 300).await {
        Ok(candles) if candles.len() >= 60 => {
            if !coverage.venues_ok.contains(&venue.as_str().to_string()) {
                coverage.venues_ok.push(venue.as_str().to_string());
            }
            let klines = sources::to_klines(&candles, interval);
            let metrics = summarize_series(&klines, &SERIES_SUMMARY_METRICS, true);
            for metric in metrics.iter().filter(|metric| metric.value.is_some()) {
                let (status, note) = research_status_for(&metric.key);
                signals.push(QuantSignal {
                    key: metric.key.clone(),
                    label: metric.key.replace('_', " "),
                    value: metric.value,
                    unit: unit_for(&metric.key).into(),
                    state: describe_metric(&metric.key, metric.value.unwrap_or_default()),
                    research_status: status.into(),
                    research_note: note.into(),
                });
            }
        }
        Ok(_) => coverage.window_truncated = true,
        Err(reason) => {
            if coverage.venues_failed.is_empty() {
                coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            }
        }
    }

    let validated_count = signals.iter().filter(|signal| signal.research_status == "validated").count();
    let rejected_count = signals.iter().filter(|signal| signal.research_status == "rejected").count();
    let untested_count = signals.iter().filter(|signal| signal.research_status == "untested").count();

    coverage.summarise();
    QuantSignals {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        generated_at_ms: now_ms(),
        signals,
        validated_count,
        rejected_count,
        untested_count,
        coverage,
        caveat: "Every row carries what this platform's own research found about it, including the rows where the finding was 'no edge'. \
A list in which everything is a signal is a list in which nothing has been tested.".into(),
    }
}

fn research_status_for(key: &str) -> (&'static str, &'static str) {
    if key.starts_with("rsi") || key.starts_with("macd") || key.starts_with("bollinger") {
        (
            "rejected",
            "Price-indicator configurations of this family were searched exhaustively on this platform and none survived rolling multi-fold walk-forward validation. The reading is descriptive.",
        )
    } else if key.starts_with("adx") || key.starts_with("atr") || key.starts_with("range_position") {
        (
            "descriptive",
            "A description of trend strength or volatility, used here as a regime filter rather than as an entry rule. It has no directional claim to validate.",
        )
    } else if key.starts_with("volume_ratio") {
        (
            "descriptive",
            "Volume relative to its own recent average. Confirms whatever is happening; it has no direction of its own.",
        )
    } else {
        (
            "untested",
            "No walk-forward result exists for this reading on this platform. Treat it as a description of the current state.",
        )
    }
}

fn unit_for(key: &str) -> &'static str {
    if key.starts_with("rsi") || key.starts_with("adx") || key.starts_with("bollinger") || key.starts_with("range_position") {
        "index"
    } else if key.starts_with("volume_ratio") {
        "ratio"
    } else if key.starts_with("price") {
        "price"
    } else {
        "pct"
    }
}

fn describe_metric(key: &str, value: f64) -> String {
    if key.starts_with("rsi") {
        match value {
            value if value >= 70.0 => format!("RSI {value:.0} — in the band conventionally called overbought, which in a trend it can occupy for the whole move."),
            value if value <= 30.0 => format!("RSI {value:.0} — in the band conventionally called oversold."),
            value => format!("RSI {value:.0} — mid-range."),
        }
    } else if key.starts_with("adx") {
        if value >= 25.0 {
            format!("ADX {value:.0} — there is trend strength, in whichever direction price is going.")
        } else {
            format!("ADX {value:.0} — no trend strength; breakout structures fail more often than they hold here.")
        }
    } else if key.starts_with("volume_ratio") {
        format!("The latest bar traded {value:.2}x its recent average volume.")
    } else {
        format!("{value:.4}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stop_on_the_wrong_side_of_the_entry_is_rejected() {
        assert!(position_sizing(100.0, 110.0, true, 10_000.0, 0.01, None, 0.0005).is_err());
        assert!(position_sizing(100.0, 90.0, false, 10_000.0, 0.01, None, 0.0005).is_err());
        assert!(position_sizing(100.0, 90.0, true, 10_000.0, 0.01, None, 0.0005).is_ok());
    }

    #[test]
    fn sizing_risks_exactly_the_requested_fraction() {
        let plan = position_sizing(100.0, 95.0, true, 10_000.0, 0.01, None, 0.0).expect("plan");
        assert!((plan.risk_amount - 100.0).abs() < 1e-9);
        // 100 at risk over 5 per unit = 20 units.
        assert!((plan.quantity.expect("quantity") - 20.0).abs() < 1e-9);
        assert!((plan.notional.expect("notional") - 2_000.0).abs() < 1e-9);
    }

    /// A stop beyond the liquidation price is a stop that can never fill, and
    /// the sizing screen is the last place that gets checked.
    #[test]
    fn a_stop_beyond_liquidation_is_warned_about() {
        // 10x long from 100 liquidates near 90.5; a stop at 88 is unreachable.
        let plan = position_sizing(100.0, 88.0, true, 10_000.0, 0.01, Some(10.0), 0.0).expect("plan");
        assert_eq!(plan.stop_is_beyond_liquidation, Some(true));
        assert!(plan.warnings.iter().any(|warning| warning.contains("liquidation price")));

        let safe = position_sizing(100.0, 95.0, true, 10_000.0, 0.01, Some(10.0), 0.0).expect("plan");
        assert_eq!(safe.stop_is_beyond_liquidation, Some(false));
    }

    #[test]
    fn fees_are_reported_as_a_fraction_of_the_risk() {
        let plan = position_sizing(100.0, 99.9, true, 10_000.0, 0.01, None, 0.0005).expect("plan");
        // A very tight stop means a very large position, so fees dominate.
        let ratio = plan.fee_cost_in_r.expect("fee ratio");
        assert!(ratio > 0.5, "fee ratio was {ratio}");
        assert!(plan.warnings.iter().any(|warning| warning.contains("fees")));
    }

    #[test]
    fn sizing_rejects_nonsense_inputs_rather_than_returning_infinity() {
        assert!(position_sizing(0.0, -1.0, true, 10_000.0, 0.01, None, 0.0).is_err());
        assert!(position_sizing(100.0, 90.0, true, 0.0, 0.01, None, 0.0).is_err());
        assert!(position_sizing(100.0, 90.0, true, f64::NAN, 0.01, None, 0.0).is_err());
    }

    #[test]
    fn the_risk_fraction_is_clamped_to_something_survivable() {
        let plan = position_sizing(100.0, 90.0, true, 10_000.0, 5.0, None, 0.0).expect("plan");
        assert!(plan.risk_fraction <= 0.5);
    }

    /// The point of the signals list: the validated set is small and the
    /// rejected set is not, and both must be labelled.
    #[test]
    fn indicator_families_carry_their_research_verdict() {
        assert_eq!(research_status_for("rsi_14").0, "rejected");
        assert_eq!(research_status_for("macd_histogram_pct_12_26_9").0, "rejected");
        assert_eq!(research_status_for("adx_14").0, "descriptive");
        assert_eq!(research_status_for("volume_ratio_20").0, "descriptive");
        assert_eq!(research_status_for("something_new").0, "untested");
        for key in ["rsi_14", "adx_14", "volume_ratio_20", "something_new"] {
            assert!(!research_status_for(key).1.is_empty());
        }
    }
}
