//! Classical chart-pattern, candlestick, level and trendline detection.
//!
//! This is the module that answers the question the app-store chart readers
//! answer with a label and a made-up percentage: *what shape is this, and what
//! would it mean if it held*. It answers it with geometry that can be
//! reproduced, replayed and argued with.
//!
//! # Two design rules, both load-bearing
//!
//! **Every tolerance is a fraction of the series' own high–low range, never a
//! fraction of price.** That is not a style choice. A reading taken from an
//! uncalibrated photo lives in *panel units*: the true series under an unknown
//! affine map `p → a + b·p` with `b > 0` (see `vision::PriceBasis` and
//! `scanner::ScanMetric::is_affine_invariant`). Differences of prices scale by
//! `b`; ratios of differences do not scale at all. So a rule written as
//! "the two shoulders agree to within 8% of the pattern's own height"
//! survives the unknown transform, while "within 2% of price" does not — the
//! latter would silently detect different patterns depending on whether the
//! user happened to type the chart's high and low. Detection here is therefore
//! identical calibrated and uncalibrated, and `patterns_are_affine_invariant`
//! in the test module holds it to that.
//!
//! The *prices* a pattern reports — trigger, invalidation, target — are of
//! course in whatever units the series is in, and the caller is expected to
//! label them accordingly. That is a presentation fact, not a detection one.
//!
//! **No pattern carries a probability.** A detection reports how well the
//! geometry fits (residuals, symmetry, how many touches a level actually has)
//! and what would falsify it. It does not report "87% confidence", because
//! nothing here has been walk-forward validated as an edge and a percentage
//! printed next to a shape gets read as one.

use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::brokers::traits::Kline;

/// Fewest bars any detector will look at. Below this the pivot structure is
/// too sparse for a shape to mean anything.
pub const MIN_PATTERN_BARS: usize = 24;

/// Largest series this module will process in one call. Pivot clustering and
/// trendline fitting are super-linear; this bounds the work a request can ask
/// for. Well above what a chart photo can produce.
pub const MAX_PATTERN_BARS: usize = 4_000;

// ---------------------------------------------------------------------------
// Bars
// ---------------------------------------------------------------------------

/// One bar in plain floating point.
///
/// The rest of the platform carries `Decimal` because it settles orders. This
/// module measures shapes, where the input is already an approximation (pixel
/// rows, or an exchange's own rounding) and exact decimal arithmetic buys
/// nothing but conversions.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Bar {
    pub index: usize,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

impl Bar {
    pub fn range(&self) -> f64 {
        (self.high - self.low).max(0.0)
    }

    pub fn body(&self) -> f64 {
        (self.close - self.open).abs()
    }

    pub fn upper_wick(&self) -> f64 {
        (self.high - self.open.max(self.close)).max(0.0)
    }

    pub fn lower_wick(&self) -> f64 {
        (self.open.min(self.close) - self.low).max(0.0)
    }

    pub fn is_up(&self) -> bool {
        self.close > self.open
    }

    pub fn is_down(&self) -> bool {
        self.close < self.open
    }

    /// Body as a fraction of the bar's own range. Affine-invariant, and the
    /// quantity every candlestick rule below is actually written in terms of.
    /// A zero-range bar is treated as all body, which is what a flat print is.
    pub fn body_fraction(&self) -> f64 {
        let range = self.range();
        if range <= 0.0 { 1.0 } else { self.body() / range }
    }

    pub fn midpoint(&self) -> f64 {
        (self.high + self.low) / 2.0
    }
}

/// Convert exchange klines into the local bar type, dropping any bar whose
/// numbers will not survive the conversion rather than substituting zero.
///
/// `index` is the bar's position in the **returned** vector, not in the input.
/// Every detector below reports positions in the vector it was handed — pivots,
/// pattern anchors, candlestick spans — so an index that skipped a dropped bar
/// would point at the wrong bar for every consumer that looks one up.
pub fn bars_from_klines(klines: &[Kline]) -> Vec<Bar> {
    klines
        .iter()
        .filter_map(|kline| {
            Some(Bar {
                index: 0,
                open: finite(kline.open)?,
                high: finite(kline.high)?,
                low: finite(kline.low)?,
                close: finite(kline.close)?,
                volume: finite(kline.volume).unwrap_or(0.0),
            })
        })
        .enumerate()
        .map(|(index, bar)| Bar { index, ..bar })
        .collect()
}

fn finite(value: Decimal) -> Option<f64> {
    let value = value.to_f64()?;
    value.is_finite().then_some(value)
}

/// The high–low span of the whole series. Every tolerance in this module is
/// expressed as a fraction of it, which is what makes detection invariant to
/// an unknown price scale.
pub fn series_range(bars: &[Bar]) -> f64 {
    let high = bars.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max);
    let low = bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
    if high.is_finite() && low.is_finite() { (high - low).max(0.0) } else { 0.0 }
}

// ---------------------------------------------------------------------------
// Pivots
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PivotKind {
    High,
    Low,
}

/// A local extreme confirmed by `strength` bars on each side.
///
/// Confirmation matters: a pivot that is only a pivot because it is the last
/// bar in the window is not a pivot, it is the present. Detectors that anchor
/// on unconfirmed extremes redraw their patterns every time a bar closes,
/// which is exactly the behaviour that makes screenshot detectors look
/// prescient in hindsight.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Pivot {
    pub index: usize,
    pub price: f64,
    pub kind: PivotKind,
}

/// Fractal pivots: a high is a pivot when no bar within `strength` on either
/// side printed a higher high (and symmetrically for lows).
///
/// Ties are resolved in favour of the earlier bar, so a flat top yields one
/// pivot rather than a cluster of identical ones.
pub fn find_pivots(bars: &[Bar], strength: usize) -> Vec<Pivot> {
    let strength = strength.max(1);
    if bars.len() < strength * 2 + 1 {
        return Vec::new();
    }
    let mut pivots = Vec::new();
    for position in strength..bars.len() - strength {
        let bar = &bars[position];
        let window = &bars[position - strength..=position + strength];

        let is_high = window.iter().enumerate().all(|(offset, other)| {
            let other_position = position - strength + offset;
            other_position == position
                || other.high < bar.high
                || (other.high == bar.high && other_position > position)
        });
        if is_high {
            pivots.push(Pivot { index: position, price: bar.high, kind: PivotKind::High });
        }

        let is_low = window.iter().enumerate().all(|(offset, other)| {
            let other_position = position - strength + offset;
            other_position == position
                || other.low > bar.low
                || (other.low == bar.low && other_position > position)
        });
        if is_low {
            pivots.push(Pivot { index: position, price: bar.low, kind: PivotKind::Low });
        }
    }
    pivots.sort_by_key(|pivot| pivot.index);
    pivots
}

/// Pivot strength scaled to the series length, so a 40-bar photo and a
/// 1 000-bar backtest window both produce a workable number of swings instead
/// of one producing none and the other producing hundreds.
pub fn adaptive_pivot_strength(bar_count: usize) -> usize {
    match bar_count {
        0..=59 => 2,
        60..=149 => 3,
        150..=399 => 4,
        400..=999 => 6,
        _ => 8,
    }
}

fn pivots_of(pivots: &[Pivot], kind: PivotKind) -> Vec<Pivot> {
    pivots.iter().copied().filter(|pivot| pivot.kind == kind).collect()
}

// ---------------------------------------------------------------------------
// Output types
// ---------------------------------------------------------------------------

/// A named anchor of a pattern — "left shoulder", "neckline break".
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PatternPoint {
    pub label: String,
    pub index: usize,
    pub price: f64,
}

/// A straight line in (bar index, price) space.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Line {
    /// Price at bar index 0.
    pub intercept: f64,
    /// Price change per bar.
    pub slope: f64,
}

impl Line {
    pub fn at(&self, index: usize) -> f64 {
        self.intercept + self.slope * index as f64
    }

    /// Through two points. `None` when they share a bar index, which would be
    /// a vertical line and is never a trendline.
    pub fn through(first: (usize, f64), second: (usize, f64)) -> Option<Line> {
        if first.0 == second.0 {
            return None;
        }
        let run = second.0 as f64 - first.0 as f64;
        let slope = (second.1 - first.1) / run;
        if !slope.is_finite() {
            return None;
        }
        Some(Line { intercept: first.1 - slope * first.0 as f64, slope })
    }
}

/// Whether a shape has completed, is still building, or has been broken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PatternStatus {
    /// All anchors are present but price has not crossed the trigger.
    Forming,
    /// Price has crossed the trigger on the latest bars.
    Confirmed,
    /// Price went through the invalidation level instead.
    Invalidated,
}

impl PatternStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            PatternStatus::Forming => "forming",
            PatternStatus::Confirmed => "confirmed",
            PatternStatus::Invalidated => "invalidated",
        }
    }
}

/// How volume behaved across a shape, as data rather than as a sentence.
///
/// The English `note` is kept for API consumers and CSV exports; `kind` and
/// `change_pct` are what a localised client renders from. A detector that
/// returns only prose forces every client into one language.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VolumeBehaviour {
    /// `declining`, `rising`, `flat`, `bowl`, `no_bowl`, `flag_quiet` or
    /// `flag_loud`.
    pub kind: String,
    /// Percentage change between the two halves of the shape, where the
    /// measurement is a comparison of halves.
    pub change_pct: Option<f64>,
    /// True when this is the behaviour the classical description asks for.
    pub matches_textbook: bool,
    pub note: String,
}

/// One detected chart pattern.
///
/// There is no `confidence` field, deliberately. `fit_error_pct` and
/// `symmetry_pct` are measurements of the shape against its own ideal, in
/// units of the pattern's own height; `bars_span` says how much evidence it
/// rests on. Those are checkable. A probability is not.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChartPattern {
    /// Stable machine key, e.g. `head_and_shoulders`.
    pub kind: String,
    /// Human label in English. Clients localise from `kind`, not from this.
    pub label: String,
    /// `bullish`, `bearish` or `neutral` — what a completion would imply,
    /// not a forecast that it will complete.
    pub direction: String,
    pub status: PatternStatus,
    /// Family: `reversal`, `continuation` or `bilateral`.
    pub family: String,
    pub start_index: usize,
    pub end_index: usize,
    pub bars_span: usize,
    /// Worst anchor deviation from the ideal shape, as a percentage of the
    /// pattern's own height. Lower is a cleaner fit. Affine-invariant.
    pub fit_error_pct: f64,
    /// How evenly the two halves are balanced, 0–100. Affine-invariant.
    pub symmetry_pct: f64,
    /// Volume behaviour across the shape, when volume was available.
    pub volume: Option<VolumeBehaviour>,
    pub points: Vec<PatternPoint>,
    /// The line whose break completes the pattern, where one exists.
    pub boundary: Option<Line>,
    /// Second boundary for two-sided shapes (triangles, wedges, channels).
    pub boundary_secondary: Option<Line>,
    /// How the trigger is meant to be used: `breakout` when the pattern
    /// completes on a close *through* `trigger_price`, `pullback` when the
    /// trigger is a boundary price is expected to return to. Without this a
    /// caller cannot tell "price broke out" from "price has not come back
    /// yet", and would quote an entry the market has already left.
    pub entry_style: String,
    /// Price at which the pattern completes.
    pub trigger_price: f64,
    /// Price at which the reading is wrong.
    pub invalidation_price: f64,
    /// Classical measured move, where the pattern defines one.
    pub measured_target: Option<f64>,
    /// Reward-to-risk of the measured move from the trigger, when both exist.
    pub target_reward_risk: Option<f64>,
    /// True when detection did not depend on knowing the price scale — which
    /// is every pattern here. Carried explicitly so the client can say so.
    pub scale_invariant: bool,
    pub explanation: String,
    pub what_would_invalidate: String,
}

/// One detected candlestick formation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandlePattern {
    pub kind: String,
    pub label: String,
    pub direction: String,
    /// Bars the formation occupies, ending at `end_index`.
    pub bars: usize,
    pub start_index: usize,
    pub end_index: usize,
    /// How far back from the last bar this sits. 0 = the most recent bar.
    pub bars_ago: usize,
    /// Whether the preceding swing gives the formation its stated meaning —
    /// a hammer in an uptrend is just a bar with a long lower wick.
    pub context_confirms: bool,
    pub context_note: String,
    pub explanation: String,
}

/// A horizontal price level supported by repeated touches.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Level {
    pub price: f64,
    /// `support`, `resistance` or `pivot` (touched from both sides).
    pub role: String,
    /// Number of distinct swings that touched the zone.
    pub touches: usize,
    /// Zone half-width, in price units.
    pub half_width: f64,
    /// Bar index of the most recent touch.
    pub last_touch_index: usize,
    /// Bars between first and last touch — how long the level has mattered.
    pub age_bars: usize,
    /// Distance from the latest close, as a percentage of the series range.
    /// Affine-invariant, unlike a percentage of price.
    pub distance_range_pct: f64,
    /// 0–100, from touch count, span and how tight the touches are. A ranking
    /// aid, not a probability of holding.
    pub strength: f64,
}

/// A fitted sloping boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trendline {
    /// `resistance` (fitted on highs) or `support` (fitted on lows).
    pub role: String,
    pub line: Line,
    pub touches: usize,
    pub start_index: usize,
    pub end_index: usize,
    /// Slope per bar as a percentage of the series range. Affine-invariant.
    pub slope_range_pct: f64,
    /// Fit quality of the touches against the line, 0–100.
    pub fit_pct: f64,
    /// Where the line sits at the last bar.
    pub value_at_last_bar: f64,
    /// True when the latest close has already crossed the line.
    pub broken: bool,
}

/// Swing-structure read: the higher-high / lower-low sequence, plus the
/// invariant descriptive statistics that go with it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarketStructure {
    /// `uptrend`, `downtrend`, `range` or `undetermined`.
    pub trend: String,
    /// Plain-language sequence, e.g. "HH · HL · HH".
    pub swing_sequence: String,
    pub higher_highs: usize,
    pub higher_lows: usize,
    pub lower_highs: usize,
    pub lower_lows: usize,
    /// Where the last close sits in the window's range, 0–100.
    pub range_position_pct: f64,
    /// Share of bars that closed above the window midpoint, 0–100.
    pub time_above_midpoint_pct: f64,
    /// Latest bar range ÷ median bar range. Affine-invariant volatility.
    pub volatility_ratio: f64,
    /// Percentile of the latest 5-bar realised range within the window.
    pub volatility_percentile: f64,
    /// Latest volume ÷ median volume, when volume was read.
    pub volume_ratio: Option<f64>,
    /// Share of the last 20 bars that closed up, 0–100.
    pub participation_pct: f64,
    /// A composite of the invariant components above, −100..100. Explicitly a
    /// summary of the picture, not a forecast.
    pub balance_score: f64,
    pub summary: String,
}

/// Everything this module found on one series.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PatternReport {
    pub bars_used: usize,
    /// `absolute` or `panel_relative`, echoed from the caller so a client
    /// never has to guess what the prices below mean.
    pub price_basis: String,
    pub pivot_strength: usize,
    pub pivots: Vec<Pivot>,
    pub chart_patterns: Vec<ChartPattern>,
    pub candlesticks: Vec<CandlePattern>,
    pub levels: Vec<Level>,
    pub trendlines: Vec<Trendline>,
    pub structure: MarketStructure,
    /// Everything the caller should know before quoting any of the above.
    pub caveats: Vec<String>,
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Detect everything on one series.
///
/// `absolute_prices` only affects the caveats and the echoed `price_basis`;
/// no detection rule consults it, which is the invariance claim made in the
/// module docs and enforced by test.
pub fn analyze(bars: &[Bar], absolute_prices: bool) -> PatternReport {
    let bars: Vec<Bar> = bars.iter().take(MAX_PATTERN_BARS).copied().collect();
    let mut caveats = Vec::new();

    if bars.len() < MIN_PATTERN_BARS {
        caveats.push(format!(
            "Only {} bars — pattern detection needs at least {MIN_PATTERN_BARS} before a shape means anything.",
            bars.len()
        ));
        return PatternReport {
            bars_used: bars.len(),
            price_basis: basis_str(absolute_prices).to_string(),
            pivot_strength: 0,
            pivots: Vec::new(),
            chart_patterns: Vec::new(),
            candlesticks: detect_candlesticks(&bars),
            levels: Vec::new(),
            trendlines: Vec::new(),
            structure: describe_structure(&bars, &[]),
            caveats,
        };
    }

    let range = series_range(&bars);
    if range <= 0.0 {
        caveats.push("Every bar in this series prints the same price; there is no shape to measure.".to_string());
        return PatternReport {
            bars_used: bars.len(),
            price_basis: basis_str(absolute_prices).to_string(),
            pivot_strength: 0,
            pivots: Vec::new(),
            chart_patterns: Vec::new(),
            candlesticks: Vec::new(),
            levels: Vec::new(),
            trendlines: Vec::new(),
            structure: describe_structure(&bars, &[]),
            caveats,
        };
    }

    let strength = adaptive_pivot_strength(bars.len());
    let pivots = find_pivots(&bars, strength);

    let mut chart_patterns = Vec::new();
    chart_patterns.extend(detect_head_and_shoulders(&bars, &pivots, range));
    chart_patterns.extend(detect_double_and_triple(&bars, &pivots, range));
    chart_patterns.extend(detect_triangles_and_wedges(&bars, &pivots, range));
    chart_patterns.extend(detect_flags_and_pennants(&bars, range));
    chart_patterns.extend(detect_rectangle(&bars, &pivots, range));
    chart_patterns.extend(detect_channels(&bars, &pivots, range));
    chart_patterns.extend(detect_rounding(&bars, range));
    chart_patterns.extend(detect_cup_and_handle(&bars, range));
    chart_patterns.extend(detect_broadening(&bars, &pivots, range));

    // Most recent first, then cleanest fit. A user looking at a chart cares
    // about the shape that is live now, not the tidiest one from 200 bars ago.
    chart_patterns.sort_by(|left, right| {
        right
            .end_index
            .cmp(&left.end_index)
            .then(left.fit_error_pct.total_cmp(&right.fit_error_pct))
    });
    chart_patterns.truncate(12);

    let levels = detect_levels(&bars, &pivots, range);
    let trendlines = detect_trendlines(&bars, &pivots, range);
    let structure = describe_structure(&bars, &pivots);
    let candlesticks = detect_candlesticks(&bars);

    if pivots.len() < 4 {
        caveats.push(
            "Few confirmed swings in this window: shapes that need several turning points cannot be ruled in or out here."
                .to_string(),
        );
    }
    if !absolute_prices {
        caveats.push(
            "Prices below are in panel units, not currency. Every shape was detected from proportions, so the detections themselves are unaffected — but a target of 118.4 means 118.4 units up the panel, not 118.4 dollars."
                .to_string(),
        );
    }
    if bars.iter().all(|bar| bar.volume <= 0.0) {
        caveats.push("No volume was read, so volume confirmation is absent from every pattern below.".to_string());
    }
    caveats.push(
        "A chart pattern is a description of what already printed. None of these has been walk-forward validated as an edge, and shape-based selection is exactly the kind of in-sample search that manufactures false positives."
            .to_string(),
    );

    PatternReport {
        bars_used: bars.len(),
        price_basis: basis_str(absolute_prices).to_string(),
        pivot_strength: strength,
        pivots,
        chart_patterns,
        candlesticks,
        levels,
        trendlines,
        structure,
        caveats,
    }
}

/// Convenience wrapper for callers holding exchange klines.
pub fn analyze_klines(klines: &[Kline], absolute_prices: bool) -> PatternReport {
    analyze(&bars_from_klines(klines), absolute_prices)
}

fn basis_str(absolute_prices: bool) -> &'static str {
    if absolute_prices { "absolute" } else { "panel_relative" }
}

// ---------------------------------------------------------------------------
// Head and shoulders
// ---------------------------------------------------------------------------

/// Head and shoulders and its inverse.
///
/// Five anchors: shoulder, trough, head, trough, shoulder. The head must clear
/// both shoulders by at least `MIN_HEAD_PROMINENCE` of the pattern height, and
/// the shoulders must agree with each other to within `MAX_SHOULDER_GAP` of it.
/// Both thresholds are fractions of the pattern's own height, so the rule is
/// the same whatever the price scale is.
fn detect_head_and_shoulders(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<ChartPattern> {
    const MIN_HEAD_PROMINENCE: f64 = 0.12;
    const MAX_SHOULDER_GAP: f64 = 0.28;
    const MIN_HEIGHT_OF_RANGE: f64 = 0.18;

    let mut found = Vec::new();
    for inverse in [false, true] {
        let (outer_kind, inner_kind) = if inverse {
            (PivotKind::Low, PivotKind::High)
        } else {
            (PivotKind::High, PivotKind::Low)
        };
        let outer = pivots_of(pivots, outer_kind);
        if outer.len() < 3 {
            continue;
        }
        // Walk every consecutive triple of same-kind pivots. Consecutive
        // rather than all combinations: a head and shoulders with another
        // swing high between the shoulder and the head is a different shape,
        // and allowing it would let the detector find one almost anywhere.
        for window in outer.windows(3) {
            let (left, head, right) = (window[0], window[1], window[2]);
            let sign = if inverse { -1.0 } else { 1.0 };

            let head_above_left = (head.price - left.price) * sign;
            let head_above_right = (head.price - right.price) * sign;
            let shoulder_span = (left.price - right.price).abs();
            let height = head_above_left.max(head_above_right);
            if height <= 0.0 || height < range * MIN_HEIGHT_OF_RANGE {
                continue;
            }
            if head_above_left < height * MIN_HEAD_PROMINENCE
                || head_above_right < height * MIN_HEAD_PROMINENCE
            {
                continue;
            }
            if shoulder_span > height * MAX_SHOULDER_GAP {
                continue;
            }

            let Some(left_trough) = extreme_between(pivots, inner_kind, left.index, head.index) else { continue };
            let Some(right_trough) = extreme_between(pivots, inner_kind, head.index, right.index) else { continue };

            let Some(neckline) = Line::through(
                (left_trough.index, left_trough.price),
                (right_trough.index, right_trough.price),
            ) else {
                continue;
            };

            // A neckline steeper than the pattern is tall over its own span is
            // not a neckline, it is a trend. Rejecting it removes the most
            // common false positive in this family.
            let neckline_drift = (neckline.at(right.index) - neckline.at(left.index)).abs();
            if neckline_drift > height * 1.2 {
                continue;
            }

            let trigger = neckline.at(bars.len().saturating_sub(1));
            let head_height = (head.price - neckline.at(head.index)).abs();
            let target = if inverse { trigger + head_height } else { trigger - head_height };
            let invalidation = head.price;

            let symmetry = symmetry_pct(
                (head.index - left.index) as f64,
                (right.index - head.index) as f64,
            );
            let fit_error = (shoulder_span / height * 100.0).min(100.0);

            let last_close = bars.last().map(|bar| bar.close).unwrap_or(trigger);
            let status = if (inverse && last_close > trigger) || (!inverse && last_close < trigger) {
                PatternStatus::Confirmed
            } else if (inverse && last_close < invalidation) || (!inverse && last_close > invalidation) {
                PatternStatus::Invalidated
            } else {
                PatternStatus::Forming
            };

            let (kind, label, direction) = if inverse {
                ("inverse_head_and_shoulders", "Inverse Head and Shoulders", "bullish")
            } else {
                ("head_and_shoulders", "Head and Shoulders", "bearish")
            };

            found.push(ChartPattern {
                kind: kind.to_string(),
                label: label.to_string(),
                direction: direction.to_string(),
                status,
                family: "reversal".to_string(),
                start_index: left.index,
                end_index: right.index,
                bars_span: right.index - left.index,
                fit_error_pct: fit_error,
                symmetry_pct: symmetry,
                volume: volume_note_declining(bars, left.index, right.index),
                points: vec![
                    point("left_shoulder", left),
                    point(if inverse { "left_peak" } else { "left_trough" }, left_trough),
                    point("head", head),
                    point(if inverse { "right_peak" } else { "right_trough" }, right_trough),
                    point("right_shoulder", right),
                ],
                boundary: Some(neckline),
                boundary_secondary: None,
                entry_style: "breakout".to_string(),
        trigger_price: trigger,
                invalidation_price: invalidation,
                measured_target: Some(target),
                target_reward_risk: reward_risk(trigger, invalidation, target),
                scale_invariant: true,
                explanation: format!(
                    "Three swings where the middle one ({}) is the most extreme and the two outer ones ({} and {}) sit within {:.0}% of the pattern's height of each other. The line joining the two counter-swings is the neckline; the shape completes when price closes through it.",
                    head.index, left.index, right.index, fit_error
                ),
                what_would_invalidate: format!(
                    "A close beyond the {} at {:.4} — the pattern's own extreme — means the shape is not holding.",
                    if inverse { "head low" } else { "head high" },
                    invalidation
                ),
            });
        }
    }
    found
}

fn extreme_between(pivots: &[Pivot], kind: PivotKind, from: usize, to: usize) -> Option<Pivot> {
    pivots
        .iter()
        .filter(|pivot| pivot.kind == kind && pivot.index > from && pivot.index < to)
        .copied()
        .reduce(|best, candidate| match kind {
            PivotKind::Low => if candidate.price < best.price { candidate } else { best },
            PivotKind::High => if candidate.price > best.price { candidate } else { best },
        })
}

// ---------------------------------------------------------------------------
// Double and triple tops / bottoms
// ---------------------------------------------------------------------------

/// Double and triple tops and bottoms.
///
/// Two (or three) extremes agreeing to within a fraction of the pattern's own
/// depth, separated by a counter-swing deep enough to make them distinct
/// events rather than one wide turn.
fn detect_double_and_triple(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<ChartPattern> {
    const MAX_PEAK_GAP: f64 = 0.22;
    const MIN_TROUGH_DEPTH_OF_RANGE: f64 = 0.12;
    const MIN_SEPARATION_BARS: usize = 5;

    let mut found = Vec::new();
    for is_top in [true, false] {
        let (outer_kind, inner_kind) = if is_top {
            (PivotKind::High, PivotKind::Low)
        } else {
            (PivotKind::Low, PivotKind::High)
        };
        let outer = pivots_of(pivots, outer_kind);
        if outer.len() < 2 {
            continue;
        }

        for count in [3usize, 2usize] {
            if outer.len() < count {
                continue;
            }
            for window in outer.windows(count) {
                let first = window[0];
                let last = window[count - 1];
                if last.index - first.index < MIN_SEPARATION_BARS {
                    continue;
                }
                let spread = window
                    .iter()
                    .map(|pivot| pivot.price)
                    .fold(f64::NEG_INFINITY, f64::max)
                    - window.iter().map(|pivot| pivot.price).fold(f64::INFINITY, f64::min);

                // The counter-swings between the peaks set the pattern's depth.
                let mut troughs = Vec::new();
                for pair in window.windows(2) {
                    match extreme_between(pivots, inner_kind, pair[0].index, pair[1].index) {
                        Some(trough) => troughs.push(trough),
                        None => break,
                    }
                }
                if troughs.len() != count - 1 {
                    continue;
                }
                let peak_level = window.iter().map(|pivot| pivot.price).sum::<f64>() / count as f64;
                let trough_level = if is_top {
                    troughs.iter().map(|pivot| pivot.price).fold(f64::INFINITY, f64::min)
                } else {
                    troughs.iter().map(|pivot| pivot.price).fold(f64::NEG_INFINITY, f64::max)
                };
                let depth = (peak_level - trough_level).abs();
                if depth < range * MIN_TROUGH_DEPTH_OF_RANGE || depth <= 0.0 {
                    continue;
                }
                if spread > depth * MAX_PEAK_GAP {
                    continue;
                }

                // A triple supersedes the double inside it: emit the wider
                // shape only, or every triple would also report as a double.
                if count == 2
                    && found.iter().any(|pattern: &ChartPattern| {
                        pattern.start_index <= first.index && pattern.end_index >= last.index
                    })
                {
                    continue;
                }

                let trigger = trough_level;
                let invalidation = if is_top {
                    window.iter().map(|pivot| pivot.price).fold(f64::NEG_INFINITY, f64::max)
                } else {
                    window.iter().map(|pivot| pivot.price).fold(f64::INFINITY, f64::min)
                };
                let target = if is_top { trigger - depth } else { trigger + depth };
                let last_close = bars.last().map(|bar| bar.close).unwrap_or(trigger);
                let status = if (is_top && last_close < trigger) || (!is_top && last_close > trigger) {
                    PatternStatus::Confirmed
                } else if (is_top && last_close > invalidation) || (!is_top && last_close < invalidation) {
                    PatternStatus::Invalidated
                } else {
                    PatternStatus::Forming
                };

                let (kind, label) = match (count, is_top) {
                    (3, true) => ("triple_top", "Triple Top"),
                    (3, false) => ("triple_bottom", "Triple Bottom"),
                    (_, true) => ("double_top", "Double Top"),
                    (_, false) => ("double_bottom", "Double Bottom"),
                };

                let mut points: Vec<PatternPoint> = Vec::new();
                for (position, pivot) in window.iter().enumerate() {
                    points.push(point(
                        &format!("{}_{}", if is_top { "peak" } else { "trough" }, position + 1),
                        *pivot,
                    ));
                }
                for trough in &troughs {
                    points.push(point(if is_top { "neckline_low" } else { "neckline_high" }, *trough));
                }
                points.sort_by_key(|anchor| anchor.index);

                found.push(ChartPattern {
                    kind: kind.to_string(),
                    label: label.to_string(),
                    direction: if is_top { "bearish".to_string() } else { "bullish".to_string() },
                    status,
                    family: "reversal".to_string(),
                    start_index: first.index,
                    end_index: last.index,
                    bars_span: last.index - first.index,
                    fit_error_pct: (spread / depth * 100.0).min(100.0),
                    symmetry_pct: if count == 2 {
                        symmetry_pct(
                            (troughs[0].index - first.index) as f64,
                            (last.index - troughs[0].index) as f64,
                        )
                    } else {
                        symmetry_pct(
                            (window[1].index - first.index) as f64,
                            (last.index - window[1].index) as f64,
                        )
                    },
                    volume: volume_note_declining(bars, first.index, last.index),
                    points,
                    boundary: Some(Line { intercept: trigger, slope: 0.0 }),
                    boundary_secondary: Some(Line { intercept: peak_level, slope: 0.0 }),
                    entry_style: "breakout".to_string(),
        trigger_price: trigger,
                    invalidation_price: invalidation,
                    measured_target: Some(target),
                    target_reward_risk: reward_risk(trigger, invalidation, target),
                    scale_invariant: true,
                    explanation: format!(
                        "{count} swing {}s within {:.0}% of the pattern's depth of each other, separated by a counter-swing of {:.0}% of the window's range. Completion is a close through {:.4}.",
                        if is_top { "high" } else { "low" },
                        spread / depth * 100.0,
                        depth / range * 100.0,
                        trigger
                    ),
                    what_would_invalidate: format!(
                        "A close beyond {:.4} puts price outside the pattern entirely.",
                        invalidation
                    ),
                });
            }
        }
    }
    found
}

// ---------------------------------------------------------------------------
// Triangles, wedges
// ---------------------------------------------------------------------------

/// Ascending / descending / symmetrical triangles and rising / falling wedges.
///
/// All five are the same measurement — fit a line through the recent swing
/// highs and another through the swing lows — and differ only in the sign of
/// the two slopes and whether the boundaries converge.
fn detect_triangles_and_wedges(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<ChartPattern> {
    const MIN_TOUCHES: usize = 2;
    const FLAT_SLOPE_OF_RANGE: f64 = 0.0035;
    const MIN_CONVERGENCE: f64 = 0.25;

    if bars.len() < MIN_PATTERN_BARS || range <= 0.0 {
        return Vec::new();
    }
    let highs = pivots_of(pivots, PivotKind::High);
    let lows = pivots_of(pivots, PivotKind::Low);
    if highs.len() < MIN_TOUCHES || lows.len() < MIN_TOUCHES {
        return Vec::new();
    }

    let upper_source: Vec<Pivot> = highs.iter().rev().take(4).rev().copied().collect();
    let lower_source: Vec<Pivot> = lows.iter().rev().take(4).rev().copied().collect();
    let Some(upper) = fit_line(&upper_source) else { return Vec::new() };
    let Some(lower) = fit_line(&lower_source) else { return Vec::new() };

    let start = upper_source[0].index.min(lower_source[0].index);
    let end = bars.len() - 1;
    if end <= start + 6 {
        return Vec::new();
    }

    let width_start = upper.at(start) - lower.at(start);
    let width_end = upper.at(end) - lower.at(end);
    if width_start <= 0.0 || width_end <= 0.0 {
        return Vec::new();
    }
    let convergence = 1.0 - width_end / width_start;

    // Slopes normalised by the window's range, which is what makes "flat"
    // mean the same thing on a $0.02 altcoin and a $70 000 index.
    let upper_slope_norm = upper.slope / range;
    let lower_slope_norm = lower.slope / range;
    let upper_flat = upper_slope_norm.abs() < FLAT_SLOPE_OF_RANGE;
    let lower_flat = lower_slope_norm.abs() < FLAT_SLOPE_OF_RANGE;

    let (kind, label, direction, family) = match () {
        _ if upper_flat && lower_slope_norm > FLAT_SLOPE_OF_RANGE => (
            "ascending_triangle", "Ascending Triangle", "bullish", "continuation",
        ),
        _ if lower_flat && upper_slope_norm < -FLAT_SLOPE_OF_RANGE => (
            "descending_triangle", "Descending Triangle", "bearish", "continuation",
        ),
        _ if upper_slope_norm < -FLAT_SLOPE_OF_RANGE && lower_slope_norm > FLAT_SLOPE_OF_RANGE => (
            "symmetrical_triangle", "Symmetrical Triangle", "neutral", "bilateral",
        ),
        // A wedge slopes the same way on both sides while still narrowing.
        _ if upper_slope_norm > FLAT_SLOPE_OF_RANGE
            && lower_slope_norm > FLAT_SLOPE_OF_RANGE
            && convergence >= MIN_CONVERGENCE =>
        {
            ("rising_wedge", "Rising Wedge", "bearish", "reversal")
        }
        _ if upper_slope_norm < -FLAT_SLOPE_OF_RANGE
            && lower_slope_norm < -FLAT_SLOPE_OF_RANGE
            && convergence >= MIN_CONVERGENCE =>
        {
            ("falling_wedge", "Falling Wedge", "bullish", "reversal")
        }
        _ => return Vec::new(),
    };

    if !kind.contains("wedge") && convergence < MIN_CONVERGENCE {
        return Vec::new();
    }

    let last_close = bars[end].close;
    let upper_now = upper.at(end);
    let lower_now = lower.at(end);
    let (trigger, invalidation) = match direction {
        "bullish" => (upper_now, lower_now),
        "bearish" => (lower_now, upper_now),
        // A symmetrical triangle has no directional bias, so the trigger is
        // whichever side price is nearer. Naming one arbitrarily would be
        // inventing a call the shape does not make.
        _ => {
            if (upper_now - last_close).abs() <= (last_close - lower_now).abs() {
                (upper_now, lower_now)
            } else {
                (lower_now, upper_now)
            }
        }
    };
    let target = if trigger >= invalidation { trigger + width_start } else { trigger - width_start };

    let status = if (trigger >= invalidation && last_close > trigger)
        || (trigger < invalidation && last_close < trigger)
    {
        PatternStatus::Confirmed
    } else if (trigger >= invalidation && last_close < invalidation)
        || (trigger < invalidation && last_close > invalidation)
    {
        PatternStatus::Invalidated
    } else {
        PatternStatus::Forming
    };

    let touches = upper_source.len() + lower_source.len();
    let fit_error = (line_residual_pct(&upper, &upper_source, width_start)
        .max(line_residual_pct(&lower, &lower_source, width_start)))
    .min(100.0);

    let mut points: Vec<PatternPoint> = Vec::new();
    for (position, pivot) in upper_source.iter().enumerate() {
        points.push(point(&format!("upper_touch_{}", position + 1), *pivot));
    }
    for (position, pivot) in lower_source.iter().enumerate() {
        points.push(point(&format!("lower_touch_{}", position + 1), *pivot));
    }
    points.sort_by_key(|anchor| anchor.index);

    vec![ChartPattern {
        kind: kind.to_string(),
        label: label.to_string(),
        direction: direction.to_string(),
        status,
        family: family.to_string(),
        start_index: start,
        end_index: end,
        bars_span: end - start,
        fit_error_pct: fit_error,
        symmetry_pct: symmetry_pct(upper_slope_norm.abs(), lower_slope_norm.abs()),
        volume: volume_note_declining(bars, start, end),
        points,
        boundary: Some(upper),
        boundary_secondary: Some(lower),
        entry_style: "breakout".to_string(),
        trigger_price: trigger,
        invalidation_price: invalidation,
        measured_target: Some(target),
        target_reward_risk: reward_risk(trigger, invalidation, target),
        scale_invariant: true,
        explanation: format!(
            "{touches} swing points fit two boundaries that have narrowed by {:.0}% across the shape. The widest part of the pattern is {:.0}% of the window's range, which is the classical measured move from the break.",
            convergence * 100.0,
            width_start / range * 100.0
        ),
        what_would_invalidate: format!(
            "A close through the opposite boundary at {:.4}, or price leaving the apex without a break, which turns the shape into noise rather than a signal.",
            invalidation
        ),
    }]
}

// ---------------------------------------------------------------------------
// Flags and pennants
// ---------------------------------------------------------------------------

/// A sharp directional move (the pole) followed by a shallow counter-drift
/// (the flag) that retraces only part of it.
fn detect_flags_and_pennants(bars: &[Bar], range: f64) -> Vec<ChartPattern> {
    const POLE_MIN_OF_RANGE: f64 = 0.30;
    const MAX_RETRACE: f64 = 0.62;
    const FLAG_MAX_OF_POLE: f64 = 0.55;

    if bars.len() < 20 || range <= 0.0 {
        return Vec::new();
    }
    let mut found = Vec::new();

    // Try several splits between pole and flag rather than one fixed shape;
    // a flag is defined by its proportions, not by a bar count.
    for flag_bars in [5usize, 7, 9, 12, 15] {
        for pole_bars in [6usize, 9, 12, 16] {
            if bars.len() < flag_bars + pole_bars + 2 {
                continue;
            }
            let flag_start = bars.len() - flag_bars;
            let pole_start = flag_start - pole_bars;
            let pole = &bars[pole_start..flag_start];
            let flag = &bars[flag_start..];

            let pole_open = pole[0].open;
            let pole_close = pole[pole.len() - 1].close;
            let pole_move = pole_close - pole_open;
            if pole_move.abs() < range * POLE_MIN_OF_RANGE {
                continue;
            }
            let bullish = pole_move > 0.0;

            let flag_high = flag.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max);
            let flag_low = flag.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
            let flag_height = flag_high - flag_low;
            if flag_height > pole_move.abs() * FLAG_MAX_OF_POLE {
                continue;
            }
            let retrace = if bullish {
                (pole_close - flag_low) / pole_move
            } else {
                (flag_high - pole_close) / -pole_move
            };
            if !(0.0..=MAX_RETRACE).contains(&retrace) {
                continue;
            }

            // Flag vs pennant: a flag drifts against the pole between roughly
            // parallel bounds; a pennant converges.
            let first_half = &flag[..flag.len() / 2];
            let second_half = &flag[flag.len() / 2..];
            let width_first = span(first_half);
            let width_second = span(second_half);
            let converging = width_second < width_first * 0.7;

            let (kind, label) = match (bullish, converging) {
                (true, false) => ("bull_flag", "Bull Flag"),
                (false, false) => ("bear_flag", "Bear Flag"),
                (true, true) => ("bull_pennant", "Bull Pennant"),
                (false, true) => ("bear_pennant", "Bear Pennant"),
            };

            let trigger = if bullish { flag_high } else { flag_low };
            let invalidation = if bullish { flag_low } else { flag_high };
            let target = if bullish { trigger + pole_move.abs() } else { trigger - pole_move.abs() };
            let last_close = bars[bars.len() - 1].close;
            let status = if (bullish && last_close > trigger) || (!bullish && last_close < trigger) {
                PatternStatus::Confirmed
            } else if (bullish && last_close < invalidation) || (!bullish && last_close > invalidation) {
                PatternStatus::Invalidated
            } else {
                PatternStatus::Forming
            };

            found.push(ChartPattern {
                kind: kind.to_string(),
                label: label.to_string(),
                direction: if bullish { "bullish".to_string() } else { "bearish".to_string() },
                status,
                family: "continuation".to_string(),
                start_index: pole_start,
                end_index: bars.len() - 1,
                bars_span: pole_bars + flag_bars,
                fit_error_pct: (retrace * 100.0).min(100.0),
                symmetry_pct: symmetry_pct(pole_bars as f64, flag_bars as f64),
                volume: volume_note_pole_flag(bars, pole_start, flag_start),
                points: vec![
                    PatternPoint { label: "pole_start".into(), index: pole_start, price: pole_open },
                    PatternPoint { label: "pole_end".into(), index: flag_start - 1, price: pole_close },
                    PatternPoint { label: "flag_high".into(), index: flag_start, price: flag_high },
                    PatternPoint { label: "flag_low".into(), index: bars.len() - 1, price: flag_low },
                ],
                boundary: Some(Line { intercept: trigger, slope: 0.0 }),
                boundary_secondary: Some(Line { intercept: invalidation, slope: 0.0 }),
                entry_style: "breakout".to_string(),
        trigger_price: trigger,
                invalidation_price: invalidation,
                measured_target: Some(target),
                target_reward_risk: reward_risk(trigger, invalidation, target),
                scale_invariant: true,
                explanation: format!(
                    "A {pole_bars}-bar move covering {:.0}% of the window's range, then {flag_bars} bars that gave back only {:.0}% of it inside a {} zone. The measured move projects the pole from the break.",
                    pole_move.abs() / range * 100.0,
                    retrace * 100.0,
                    if converging { "narrowing" } else { "parallel" }
                ),
                what_would_invalidate: format!(
                    "A close at {:.4} or beyond retraces more of the pole than a continuation shape allows.",
                    invalidation
                ),
            });
            // One flag per direction is enough — the variants overlap heavily.
            break;
        }
    }

    // Group by kind before deduplicating: `dedup_by` only removes *consecutive*
    // duplicates, so sorting by fit error alone would leave two bull flags in
    // the list whenever a third shape sorted between them.
    found.sort_by(|left, right| {
        left.kind.cmp(&right.kind).then(left.fit_error_pct.total_cmp(&right.fit_error_pct))
    });
    found.dedup_by(|left, right| left.kind == right.kind);
    found.sort_by(|left, right| left.fit_error_pct.total_cmp(&right.fit_error_pct));
    found.truncate(2);
    found
}

fn span(bars: &[Bar]) -> f64 {
    let high = bars.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max);
    let low = bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
    if high.is_finite() && low.is_finite() { high - low } else { 0.0 }
}

// ---------------------------------------------------------------------------
// Rectangle / range
// ---------------------------------------------------------------------------

/// A horizontal range: repeated highs and repeated lows that both sit flat.
fn detect_rectangle(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<ChartPattern> {
    const MAX_EDGE_SPREAD: f64 = 0.22;
    const MIN_HEIGHT_OF_RANGE: f64 = 0.10;

    let highs: Vec<Pivot> = pivots_of(pivots, PivotKind::High).into_iter().rev().take(3).collect();
    let lows: Vec<Pivot> = pivots_of(pivots, PivotKind::Low).into_iter().rev().take(3).collect();
    if highs.len() < 2 || lows.len() < 2 || range <= 0.0 {
        return Vec::new();
    }

    let top = highs.iter().map(|pivot| pivot.price).sum::<f64>() / highs.len() as f64;
    let bottom = lows.iter().map(|pivot| pivot.price).sum::<f64>() / lows.len() as f64;
    let height = top - bottom;
    if height < range * MIN_HEIGHT_OF_RANGE {
        return Vec::new();
    }
    let top_spread = spread_of(&highs);
    let bottom_spread = spread_of(&lows);
    if top_spread > height * MAX_EDGE_SPREAD || bottom_spread > height * MAX_EDGE_SPREAD {
        return Vec::new();
    }

    let start = highs
        .iter()
        .chain(lows.iter())
        .map(|pivot| pivot.index)
        .min()
        .unwrap_or(0);
    let end = bars.len() - 1;
    let last_close = bars[end].close;
    let status = if last_close > top {
        PatternStatus::Confirmed
    } else if last_close < bottom {
        PatternStatus::Confirmed
    } else {
        PatternStatus::Forming
    };
    // Nearest edge is the live decision point; the far edge is the invalidation.
    let (trigger, invalidation) = if (top - last_close).abs() <= (last_close - bottom).abs() {
        (top, bottom)
    } else {
        (bottom, top)
    };
    let target = if trigger > invalidation { trigger + height } else { trigger - height };

    let mut points: Vec<PatternPoint> = highs.iter().map(|pivot| point("range_high", *pivot)).collect();
    points.extend(lows.iter().map(|pivot| point("range_low", *pivot)));
    points.sort_by_key(|anchor| anchor.index);

    vec![ChartPattern {
        kind: "rectangle".to_string(),
        label: "Rectangle / Range".to_string(),
        direction: "neutral".to_string(),
        status,
        family: "bilateral".to_string(),
        start_index: start,
        end_index: end,
        bars_span: end.saturating_sub(start),
        fit_error_pct: ((top_spread.max(bottom_spread)) / height * 100.0).min(100.0),
        symmetry_pct: symmetry_pct(top_spread, bottom_spread),
        volume: volume_note_declining(bars, start, end),
        points,
        boundary: Some(Line { intercept: top, slope: 0.0 }),
        boundary_secondary: Some(Line { intercept: bottom, slope: 0.0 }),
        entry_style: "breakout".to_string(),
        trigger_price: trigger,
        invalidation_price: invalidation,
        measured_target: Some(target),
        target_reward_risk: reward_risk(trigger, invalidation, target),
        scale_invariant: true,
        explanation: format!(
            "Price has turned repeatedly at {:.4} and {:.4}, a band {:.0}% of the window's range tall. The range itself carries no directional call — it is a statement about where the decision will be made.",
            top, bottom, height / range * 100.0
        ),
        what_would_invalidate: "A close outside either edge ends the range; until then neither side of it is a signal.".to_string(),
    }]
}

fn spread_of(pivots: &[Pivot]) -> f64 {
    let high = pivots.iter().map(|pivot| pivot.price).fold(f64::NEG_INFINITY, f64::max);
    let low = pivots.iter().map(|pivot| pivot.price).fold(f64::INFINITY, f64::min);
    if high.is_finite() && low.is_finite() { high - low } else { 0.0 }
}

// ---------------------------------------------------------------------------
// Channels
// ---------------------------------------------------------------------------

/// Parallel rising or falling boundaries — the shape a trend actually makes,
/// as opposed to a triangle, which narrows.
fn detect_channels(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<ChartPattern> {
    const MIN_SLOPE_OF_RANGE: f64 = 0.004;
    const MAX_SLOPE_DISAGREEMENT: f64 = 0.55;

    let highs: Vec<Pivot> = pivots_of(pivots, PivotKind::High).into_iter().rev().take(4).rev().collect();
    let lows: Vec<Pivot> = pivots_of(pivots, PivotKind::Low).into_iter().rev().take(4).rev().collect();
    if highs.len() < 2 || lows.len() < 2 || range <= 0.0 {
        return Vec::new();
    }
    let (Some(upper), Some(lower)) = (fit_line(&highs), fit_line(&lows)) else {
        return Vec::new();
    };
    let upper_norm = upper.slope / range;
    let lower_norm = lower.slope / range;
    if upper_norm.signum() != lower_norm.signum() {
        return Vec::new();
    }
    if upper_norm.abs() < MIN_SLOPE_OF_RANGE || lower_norm.abs() < MIN_SLOPE_OF_RANGE {
        return Vec::new();
    }
    // Parallel enough to be a channel rather than a wedge.
    let disagreement = (upper_norm - lower_norm).abs() / upper_norm.abs().max(lower_norm.abs());
    if disagreement > MAX_SLOPE_DISAGREEMENT {
        return Vec::new();
    }

    let rising = upper_norm > 0.0;
    let start = highs[0].index.min(lows[0].index);
    let end = bars.len() - 1;
    let width = (upper.at(end) - lower.at(end)).abs();
    let last_close = bars[end].close;
    let (trigger, invalidation) = if rising { (lower.at(end), upper.at(end)) } else { (upper.at(end), lower.at(end)) };
    let target = if rising { trigger + width } else { trigger - width };

    let mut points: Vec<PatternPoint> = highs.iter().map(|pivot| point("upper_touch", *pivot)).collect();
    points.extend(lows.iter().map(|pivot| point("lower_touch", *pivot)));
    points.sort_by_key(|anchor| anchor.index);

    vec![ChartPattern {
        kind: if rising { "channel_up".to_string() } else { "channel_down".to_string() },
        label: if rising { "Rising Channel".to_string() } else { "Falling Channel".to_string() },
        direction: if rising { "bullish".to_string() } else { "bearish".to_string() },
        status: if (rising && last_close < lower.at(end)) || (!rising && last_close > upper.at(end)) {
            PatternStatus::Invalidated
        } else {
            PatternStatus::Forming
        },
        family: "continuation".to_string(),
        start_index: start,
        end_index: end,
        bars_span: end.saturating_sub(start),
        fit_error_pct: (disagreement * 100.0).min(100.0),
        symmetry_pct: (100.0 - disagreement * 100.0).clamp(0.0, 100.0),
        volume: None,
        points,
        boundary: Some(upper),
        boundary_secondary: Some(lower),
        entry_style: "pullback".to_string(),
        trigger_price: trigger,
        invalidation_price: invalidation,
        measured_target: Some(target),
        target_reward_risk: reward_risk(trigger, invalidation, target),
        scale_invariant: true,
        explanation: format!(
            "Swing highs and swing lows are advancing at within {:.0}% of the same rate, so the boundaries are effectively parallel. The channel is currently {:.4} wide and its lower edge sits at {:.4}.",
            disagreement * 100.0,
            width,
            lower.at(end)
        ),
        what_would_invalidate: format!(
            "A close outside the channel at {:.4} ends it; a channel is only a channel while both edges keep working.",
            invalidation
        ),
    }]
}

// ---------------------------------------------------------------------------
// Rounding top / bottom
// ---------------------------------------------------------------------------

/// A saucer: closes that follow a curve rather than turning at a point.
///
/// Detected by fitting a quadratic to the closes and requiring both that the
/// curvature is real and that the quadratic explains the series materially
/// better than a straight line does — otherwise every trend fits a very wide
/// parabola.
fn detect_rounding(bars: &[Bar], range: f64) -> Vec<ChartPattern> {
    const MIN_BARS: usize = 30;
    const MIN_CURVE_GAIN: f64 = 0.12;
    const MIN_DEPTH_OF_RANGE: f64 = 0.20;

    if bars.len() < MIN_BARS || range <= 0.0 {
        return Vec::new();
    }
    let window = &bars[bars.len().saturating_sub(90)..];
    let closes: Vec<f64> = window.iter().map(|bar| bar.close).collect();
    let Some((quadratic, r2_quadratic)) = fit_quadratic(&closes) else { return Vec::new() };
    let r2_linear = fit_linear_r2(&closes);
    if r2_quadratic - r2_linear < MIN_CURVE_GAIN {
        return Vec::new();
    }

    let curvature = quadratic.0;
    let bottom_up = curvature > 0.0;
    let vertex = -quadratic.1 / (2.0 * curvature);
    // The turn has to be inside the window, or this is a trend, not a saucer.
    if !(0.0..closes.len() as f64).contains(&vertex) {
        return Vec::new();
    }
    let depth = span(window);
    if depth < range * MIN_DEPTH_OF_RANGE {
        return Vec::new();
    }

    let offset = bars.len() - window.len();
    let extreme_index = offset + vertex.round().clamp(0.0, (closes.len() - 1) as f64) as usize;
    let rim = if bottom_up {
        window.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max)
    } else {
        window.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min)
    };
    let extreme = if bottom_up {
        window.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min)
    } else {
        window.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max)
    };
    let height = (rim - extreme).abs();
    let target = if bottom_up { rim + height } else { rim - height };
    let last_close = bars[bars.len() - 1].close;

    vec![ChartPattern {
        kind: if bottom_up { "rounding_bottom".to_string() } else { "rounding_top".to_string() },
        label: if bottom_up { "Rounding Bottom (Saucer)".to_string() } else { "Rounding Top".to_string() },
        direction: if bottom_up { "bullish".to_string() } else { "bearish".to_string() },
        status: if (bottom_up && last_close > rim) || (!bottom_up && last_close < rim) {
            PatternStatus::Confirmed
        } else {
            PatternStatus::Forming
        },
        family: "reversal".to_string(),
        start_index: offset,
        end_index: bars.len() - 1,
        bars_span: window.len(),
        fit_error_pct: ((1.0 - r2_quadratic) * 100.0).clamp(0.0, 100.0),
        symmetry_pct: symmetry_pct(vertex, closes.len() as f64 - vertex),
        volume: volume_note_bowl(window),
        points: vec![
            PatternPoint { label: "rim".into(), index: offset, price: rim },
            PatternPoint { label: "base".into(), index: extreme_index, price: extreme },
            PatternPoint { label: "rim_return".into(), index: bars.len() - 1, price: rim },
        ],
        boundary: Some(Line { intercept: rim, slope: 0.0 }),
        boundary_secondary: None,
        entry_style: "breakout".to_string(),
        trigger_price: rim,
        invalidation_price: extreme,
        measured_target: Some(target),
        target_reward_risk: reward_risk(rim, extreme, target),
        scale_invariant: true,
        explanation: format!(
            "Closes over the last {} bars follow a curve that explains {:.0}% of their variation, {:.0} points better than a straight line — a gradual turn rather than a sharp one. The rim sits at {:.4}.",
            window.len(),
            r2_quadratic * 100.0,
            (r2_quadratic - r2_linear) * 100.0,
            rim
        ),
        what_would_invalidate: format!(
            "A close back through {:.4} means the curve did not hold and the shape is just a range.",
            extreme
        ),
    }]
}

/// Rounding bottom plus a shallow drift off the rim.
fn detect_cup_and_handle(bars: &[Bar], range: f64) -> Vec<ChartPattern> {
    const MIN_BARS: usize = 40;
    const MAX_HANDLE_BARS: usize = 20;
    const MAX_HANDLE_RETRACE: f64 = 0.45;

    if bars.len() < MIN_BARS || range <= 0.0 {
        return Vec::new();
    }
    for handle_bars in (6..=MAX_HANDLE_BARS).rev() {
        if bars.len() < handle_bars + 30 {
            continue;
        }
        let split = bars.len() - handle_bars;
        let cup = &bars[bars.len().saturating_sub(handle_bars + 70)..split];
        let handle = &bars[split..];
        if cup.len() < 24 {
            continue;
        }

        let cup_patterns = detect_rounding(cup, range);
        let Some(cup_pattern) = cup_patterns.into_iter().find(|pattern| pattern.kind == "rounding_bottom") else {
            continue;
        };
        let rim = cup_pattern.trigger_price;
        let cup_depth = (rim - cup_pattern.invalidation_price).abs();
        if cup_depth <= 0.0 {
            continue;
        }

        let handle_low = handle.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
        let handle_high = handle.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max);
        let retrace = (rim - handle_low) / cup_depth;
        if !(0.0..=MAX_HANDLE_RETRACE).contains(&retrace) {
            continue;
        }

        let offset = bars.len() - handle_bars - cup.len();
        let trigger = handle_high.max(rim);
        let target = trigger + cup_depth;
        let last_close = bars[bars.len() - 1].close;

        return vec![ChartPattern {
            kind: "cup_and_handle".to_string(),
            label: "Cup and Handle".to_string(),
            direction: "bullish".to_string(),
            status: if last_close > trigger {
                PatternStatus::Confirmed
            } else if last_close < handle_low {
                PatternStatus::Invalidated
            } else {
                PatternStatus::Forming
            },
            family: "continuation".to_string(),
            start_index: offset,
            end_index: bars.len() - 1,
            bars_span: bars.len() - offset,
            fit_error_pct: cup_pattern.fit_error_pct,
            symmetry_pct: cup_pattern.symmetry_pct,
            volume: volume_note_bowl(cup),
            points: vec![
                PatternPoint { label: "left_rim".into(), index: offset, price: rim },
                PatternPoint {
                    label: "cup_base".into(),
                    index: offset + cup.len() / 2,
                    price: cup_pattern.invalidation_price,
                },
                PatternPoint { label: "right_rim".into(), index: split, price: rim },
                PatternPoint { label: "handle_low".into(), index: bars.len() - 1, price: handle_low },
            ],
            boundary: Some(Line { intercept: trigger, slope: 0.0 }),
            boundary_secondary: None,
            entry_style: "breakout".to_string(),
        trigger_price: trigger,
            invalidation_price: handle_low,
            measured_target: Some(target),
            target_reward_risk: reward_risk(trigger, handle_low, target),
            scale_invariant: true,
            explanation: format!(
                "A rounded base spanning {} bars, then a {handle_bars}-bar drift that gave back {:.0}% of the cup's depth. The measured move adds the cup's depth to the rim.",
                cup.len(),
                retrace * 100.0
            ),
            what_would_invalidate: format!(
                "A handle that retraces more than about half the cup, or a close below {:.4}, breaks the shape.",
                handle_low
            ),
        }];
    }
    Vec::new()
}

/// Broadening formation / megaphone — the mirror of a triangle.
fn detect_broadening(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<ChartPattern> {
    const MIN_EXPANSION: f64 = 0.35;

    let highs: Vec<Pivot> = pivots_of(pivots, PivotKind::High).into_iter().rev().take(3).rev().collect();
    let lows: Vec<Pivot> = pivots_of(pivots, PivotKind::Low).into_iter().rev().take(3).rev().collect();
    if highs.len() < 2 || lows.len() < 2 || range <= 0.0 {
        return Vec::new();
    }
    let (Some(upper), Some(lower)) = (fit_line(&highs), fit_line(&lows)) else {
        return Vec::new();
    };
    if upper.slope <= 0.0 || lower.slope >= 0.0 {
        return Vec::new();
    }
    let start = highs[0].index.min(lows[0].index);
    let end = bars.len() - 1;
    let width_start = upper.at(start) - lower.at(start);
    let width_end = upper.at(end) - lower.at(end);
    if width_start <= 0.0 || width_end / width_start - 1.0 < MIN_EXPANSION {
        return Vec::new();
    }

    let last_close = bars[end].close;
    let mut points: Vec<PatternPoint> = highs.iter().map(|pivot| point("expanding_high", *pivot)).collect();
    points.extend(lows.iter().map(|pivot| point("expanding_low", *pivot)));
    points.sort_by_key(|anchor| anchor.index);

    vec![ChartPattern {
        kind: "broadening_formation".to_string(),
        label: "Broadening Formation (Megaphone)".to_string(),
        direction: "neutral".to_string(),
        status: PatternStatus::Forming,
        family: "bilateral".to_string(),
        start_index: start,
        end_index: end,
        bars_span: end.saturating_sub(start),
        fit_error_pct: line_residual_pct(&upper, &highs, width_end)
            .max(line_residual_pct(&lower, &lows, width_end))
            .min(100.0),
        symmetry_pct: symmetry_pct(upper.slope.abs(), lower.slope.abs()),
        volume: None,
        points,
        boundary: Some(upper),
        boundary_secondary: Some(lower),
        entry_style: "breakout".to_string(),
        trigger_price: if (upper.at(end) - last_close).abs() <= (last_close - lower.at(end)).abs() {
            upper.at(end)
        } else {
            lower.at(end)
        },
        invalidation_price: bars[end].midpoint(),
        measured_target: None,
        target_reward_risk: None,
        scale_invariant: true,
        explanation: format!(
            "Each swing is wider than the last: the boundaries have expanded by {:.0}% across the shape. This is volatility expansion, not a directional pattern, and it is where stop placement inside the structure fails most often.",
            (width_end / width_start - 1.0) * 100.0
        ),
        what_would_invalidate: "There is no measured move here to be wrong about — the shape says only that the range is widening.".to_string(),
    }]
}

// ---------------------------------------------------------------------------
// Support / resistance levels
// ---------------------------------------------------------------------------

/// Cluster confirmed pivots into horizontal zones.
///
/// The zone half-width is a fraction of the series range, so what counts as
/// "the same level" does not change with the price scale.
pub fn detect_levels(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<Level> {
    const ZONE_OF_RANGE: f64 = 0.012;
    const MAX_LEVELS: usize = 12;

    if bars.is_empty() || range <= 0.0 || pivots.is_empty() {
        return Vec::new();
    }
    let tolerance = range * ZONE_OF_RANGE;
    let last_close = bars[bars.len() - 1].close;

    let mut sorted = pivots.to_vec();
    sorted.sort_by(|left, right| left.price.total_cmp(&right.price));

    let mut clusters: Vec<Vec<Pivot>> = Vec::new();
    for pivot in sorted {
        match clusters.last_mut() {
            Some(cluster) if (pivot.price - cluster[0].price).abs() <= tolerance * 2.0 => cluster.push(pivot),
            _ => clusters.push(vec![pivot]),
        }
    }

    let mut levels: Vec<Level> = clusters
        .into_iter()
        .filter(|cluster| cluster.len() >= 2)
        .map(|cluster| {
            let price = cluster.iter().map(|pivot| pivot.price).sum::<f64>() / cluster.len() as f64;
            let half_width = cluster
                .iter()
                .map(|pivot| (pivot.price - price).abs())
                .fold(0.0_f64, f64::max)
                .max(tolerance / 2.0);
            let first = cluster.iter().map(|pivot| pivot.index).min().unwrap_or(0);
            let last = cluster.iter().map(|pivot| pivot.index).max().unwrap_or(0);
            let highs = cluster.iter().filter(|pivot| pivot.kind == PivotKind::High).count();
            let lows = cluster.len() - highs;
            let role = if highs > 0 && lows > 0 {
                "pivot"
            } else if price > last_close {
                "resistance"
            } else {
                "support"
            };
            // Touch count dominates, span adds, and a loose cluster is
            // penalised — a level "touched" across a wide band is one band,
            // not four touches.
            let tightness = (1.0 - (half_width / (tolerance * 2.0)).min(1.0)).max(0.0);
            let strength = ((cluster.len() as f64 - 1.0) * 26.0
                + (last - first) as f64 / bars.len() as f64 * 25.0
                + tightness * 22.0)
                .clamp(0.0, 100.0);
            Level {
                price,
                role: role.to_string(),
                touches: cluster.len(),
                half_width,
                last_touch_index: last,
                age_bars: last - first,
                distance_range_pct: (price - last_close) / range * 100.0,
                strength,
            }
        })
        .collect();

    levels.sort_by(|left, right| {
        right
            .strength
            .total_cmp(&left.strength)
            .then(left.distance_range_pct.abs().total_cmp(&right.distance_range_pct.abs()))
    });
    levels.truncate(MAX_LEVELS);
    levels.sort_by(|left, right| right.price.total_cmp(&left.price));
    levels
}

// ---------------------------------------------------------------------------
// Trendlines
// ---------------------------------------------------------------------------

/// Fit sloping support and resistance through the recent pivots and count how
/// many of them the line actually touches.
pub fn detect_trendlines(bars: &[Bar], pivots: &[Pivot], range: f64) -> Vec<Trendline> {
    const TOUCH_OF_RANGE: f64 = 0.02;

    if bars.len() < MIN_PATTERN_BARS || range <= 0.0 {
        return Vec::new();
    }
    let tolerance = range * TOUCH_OF_RANGE;
    let last = bars.len() - 1;
    let mut lines = Vec::new();

    for (kind, role) in [(PivotKind::High, "resistance"), (PivotKind::Low, "support")] {
        let candidates: Vec<Pivot> = pivots_of(pivots, kind).into_iter().rev().take(5).rev().collect();
        if candidates.len() < 2 {
            continue;
        }
        let Some(line) = fit_line(&candidates) else { continue };
        let touches = candidates
            .iter()
            .filter(|pivot| (pivot.price - line.at(pivot.index)).abs() <= tolerance)
            .count();
        if touches < 2 {
            continue;
        }
        let residual = candidates
            .iter()
            .map(|pivot| (pivot.price - line.at(pivot.index)).abs())
            .sum::<f64>()
            / candidates.len() as f64;
        let value_at_last = line.at(last);
        let broken = match kind {
            PivotKind::High => bars[last].close > value_at_last + tolerance,
            PivotKind::Low => bars[last].close < value_at_last - tolerance,
        };
        lines.push(Trendline {
            role: role.to_string(),
            line,
            touches,
            start_index: candidates[0].index,
            end_index: last,
            slope_range_pct: line.slope / range * 100.0,
            fit_pct: ((1.0 - residual / range.max(f64::EPSILON) * 8.0) * 100.0).clamp(0.0, 100.0),
            value_at_last_bar: value_at_last,
            broken,
        });
    }
    lines
}

// ---------------------------------------------------------------------------
// Candlestick formations
// ---------------------------------------------------------------------------

/// Every candlestick rule here is written in ratios of a bar's own range or of
/// a neighbouring bar's body, so all of them survive an unknown price scale.
///
/// Formations are reported with their *context*: a hammer in an uptrend and a
/// hammer at the end of a five-bar decline are the same three numbers and
/// mean different things, and a detector that does not say which one it found
/// is not telling the user anything.
pub fn detect_candlesticks(bars: &[Bar]) -> Vec<CandlePattern> {
    const LOOKBACK: usize = 12;
    const DOJI_BODY: f64 = 0.08;
    const LONG_WICK: f64 = 0.60;
    const SHORT_WICK: f64 = 0.12;
    const MARUBOZU_BODY: f64 = 0.92;
    const SPINNING_BODY: f64 = 0.30;

    if bars.len() < 3 {
        return Vec::new();
    }
    let mut found: Vec<CandlePattern> = Vec::new();
    let last = bars.len() - 1;
    let first_scanned = bars.len().saturating_sub(LOOKBACK).max(2);

    for index in first_scanned..bars.len() {
        let bar = bars[index];
        let previous = bars[index - 1];
        let before = bars[index - 2];
        let trend = short_trend(bars, index);
        let bars_ago = last - index;

        let mut push = |kind: &str, label: &str, direction: &str, span: usize, explanation: String| {
            let context_confirms = match direction {
                "bullish" => trend <= -1,
                "bearish" => trend >= 1,
                _ => true,
            };
            let context_note = match (direction, trend) {
                ("bullish", t) if t <= -1 => "Follows a decline, which is the context this formation is named for.".to_string(),
                ("bullish", _) => "Appears without a preceding decline, so there is nothing for it to reverse.".to_string(),
                ("bearish", t) if t >= 1 => "Follows an advance, which is the context this formation is named for.".to_string(),
                ("bearish", _) => "Appears without a preceding advance, so there is nothing for it to reverse.".to_string(),
                _ => "This formation is about indecision, so the preceding swing matters less.".to_string(),
            };
            found.push(CandlePattern {
                kind: kind.to_string(),
                label: label.to_string(),
                direction: direction.to_string(),
                bars: span,
                start_index: index + 1 - span,
                end_index: index,
                bars_ago,
                context_confirms,
                context_note,
                explanation,
            });
        };

        let body_fraction = bar.body_fraction();
        let upper = if bar.range() > 0.0 { bar.upper_wick() / bar.range() } else { 0.0 };
        let lower = if bar.range() > 0.0 { bar.lower_wick() / bar.range() } else { 0.0 };

        // --- single bar -------------------------------------------------
        if body_fraction <= DOJI_BODY {
            if lower >= LONG_WICK {
                push("dragonfly_doji", "Dragonfly Doji", "bullish", 1,
                    format!("Open and close within {:.0}% of the bar's range, with {:.0}% of it below them.", body_fraction * 100.0, lower * 100.0));
            } else if upper >= LONG_WICK {
                push("gravestone_doji", "Gravestone Doji", "bearish", 1,
                    format!("Open and close within {:.0}% of the bar's range, with {:.0}% of it above them.", body_fraction * 100.0, upper * 100.0));
            } else if upper > 0.3 && lower > 0.3 {
                push("long_legged_doji", "Long-Legged Doji", "neutral", 1,
                    "Price travelled a long way in both directions and closed where it opened.".to_string());
            } else {
                push("doji", "Doji", "neutral", 1,
                    format!("The body is {:.0}% of the bar's range — buyers and sellers finished level.", body_fraction * 100.0));
            }
        } else if body_fraction >= MARUBOZU_BODY {
            if bar.is_up() {
                push("marubozu_bullish", "Bullish Marubozu", "bullish", 1,
                    "The bar is essentially all body: it opened at its low and closed at its high.".to_string());
            } else {
                push("marubozu_bearish", "Bearish Marubozu", "bearish", 1,
                    "The bar is essentially all body: it opened at its high and closed at its low.".to_string());
            }
        } else if lower >= LONG_WICK && upper <= SHORT_WICK {
            if trend <= -1 {
                push("hammer", "Hammer", "bullish", 1,
                    format!("{:.0}% of the bar's range sits below the body, after a decline.", lower * 100.0));
            } else {
                push("hanging_man", "Hanging Man", "bearish", 1,
                    format!("The same shape as a hammer — {:.0}% of the range below the body — but printed after an advance.", lower * 100.0));
            }
        } else if upper >= LONG_WICK && lower <= SHORT_WICK {
            if trend >= 1 {
                push("shooting_star", "Shooting Star", "bearish", 1,
                    format!("{:.0}% of the bar's range sits above the body, after an advance.", upper * 100.0));
            } else {
                push("inverted_hammer", "Inverted Hammer", "bullish", 1,
                    format!("The same shape as a shooting star — {:.0}% of the range above the body — but printed after a decline.", upper * 100.0));
            }
        } else if body_fraction <= SPINNING_BODY && upper > 0.25 && lower > 0.25 {
            push("spinning_top", "Spinning Top", "neutral", 1,
                "A small body between two comparable wicks: movement without resolution.".to_string());
        }

        // --- two bars ---------------------------------------------------
        let engulfs = bar.body() > previous.body() * 1.05
            && bar.open.min(bar.close) <= previous.open.min(previous.close)
            && bar.open.max(bar.close) >= previous.open.max(previous.close);
        if engulfs && bar.is_up() && previous.is_down() {
            push("bullish_engulfing", "Bullish Engulfing", "bullish", 2,
                "An up bar whose body completely covers the previous down bar's body.".to_string());
        }
        if engulfs && bar.is_down() && previous.is_up() {
            push("bearish_engulfing", "Bearish Engulfing", "bearish", 2,
                "A down bar whose body completely covers the previous up bar's body.".to_string());
        }

        let inside_body = bar.open.max(bar.close) <= previous.open.max(previous.close)
            && bar.open.min(bar.close) >= previous.open.min(previous.close)
            && previous.body() > bar.body() * 1.5;
        if inside_body && previous.is_down() && bar.is_up() {
            if body_fraction <= DOJI_BODY {
                push("harami_cross_bullish", "Bullish Harami Cross", "bullish", 2,
                    "A doji entirely inside the previous, much larger, down bar.".to_string());
            } else {
                push("bullish_harami", "Bullish Harami", "bullish", 2,
                    "A small up bar entirely inside the previous down bar's body.".to_string());
            }
        }
        if inside_body && previous.is_up() && bar.is_down() {
            if body_fraction <= DOJI_BODY {
                push("harami_cross_bearish", "Bearish Harami Cross", "bearish", 2,
                    "A doji entirely inside the previous, much larger, up bar.".to_string());
            } else {
                push("bearish_harami", "Bearish Harami", "bearish", 2,
                    "A small down bar entirely inside the previous up bar's body.".to_string());
            }
        }

        if previous.is_down() && bar.is_up() && bar.open < previous.close {
            let midpoint = (previous.open + previous.close) / 2.0;
            if bar.close > midpoint && bar.close < previous.open {
                push("piercing_line", "Piercing Line", "bullish", 2,
                    "Opened below the previous close and recovered past the midpoint of that bar's body.".to_string());
            }
        }
        if previous.is_up() && bar.is_down() && bar.open > previous.close {
            let midpoint = (previous.open + previous.close) / 2.0;
            if bar.close < midpoint && bar.close > previous.open {
                push("dark_cloud_cover", "Dark Cloud Cover", "bearish", 2,
                    "Opened above the previous close and gave back more than half of that bar's body.".to_string());
            }
        }

        let tweezer_tolerance = (bar.range() + previous.range()) * 0.06;
        if (bar.high - previous.high).abs() <= tweezer_tolerance && trend >= 1 {
            push("tweezer_top", "Tweezer Top", "bearish", 2,
                "Two consecutive bars rejected from the same high.".to_string());
        }
        if (bar.low - previous.low).abs() <= tweezer_tolerance && trend <= -1 {
            push("tweezer_bottom", "Tweezer Bottom", "bullish", 2,
                "Two consecutive bars held the same low.".to_string());
        }

        if bar.high <= previous.high && bar.low >= previous.low {
            push("inside_bar", "Inside Bar", "neutral", 2,
                "The whole bar sits inside the previous one: range contraction, and the pattern most often traded as a breakout setup.".to_string());
        }
        if bar.high > previous.high && bar.low < previous.low {
            push("outside_bar", "Outside Bar", "neutral", 2,
                "The bar took out both sides of the previous one — both stops ran.".to_string());
        }

        // --- three bars -------------------------------------------------
        let star_body = previous.body_fraction() <= 0.35;
        if before.is_down() && star_body && bar.is_up() && bar.close > (before.open + before.close) / 2.0 {
            push("morning_star", "Morning Star", "bullish", 3,
                "A down bar, a small-bodied pause, then an up bar closing back above the midpoint of the first.".to_string());
        }
        if before.is_up() && star_body && bar.is_down() && bar.close < (before.open + before.close) / 2.0 {
            push("evening_star", "Evening Star", "bearish", 3,
                "An up bar, a small-bodied pause, then a down bar closing back below the midpoint of the first.".to_string());
        }
        if before.is_up() && previous.is_up() && bar.is_up()
            && previous.close > before.close
            && bar.close > previous.close
            && before.body_fraction() > 0.5
            && previous.body_fraction() > 0.5
            && bar.body_fraction() > 0.5
        {
            push("three_white_soldiers", "Three White Soldiers", "bullish", 3,
                "Three consecutive strong up bars, each closing above the last.".to_string());
        }
        if before.is_down() && previous.is_down() && bar.is_down()
            && previous.close < before.close
            && bar.close < previous.close
            && before.body_fraction() > 0.5
            && previous.body_fraction() > 0.5
            && bar.body_fraction() > 0.5
        {
            push("three_black_crows", "Three Black Crows", "bearish", 3,
                "Three consecutive strong down bars, each closing below the last.".to_string());
        }
    }

    // Newest first — the formation on the last bar is the one that matters.
    found.sort_by_key(|pattern| pattern.bars_ago);
    found.truncate(20);
    found
}

/// −2..2: what the five bars before `index` did, in units of their own range.
/// Used only to decide whether a formation is in the context it is named for.
fn short_trend(bars: &[Bar], index: usize) -> i8 {
    const WINDOW: usize = 5;
    if index < WINDOW {
        return 0;
    }
    let window = &bars[index - WINDOW..index];
    let move_size = window[window.len() - 1].close - window[0].open;
    let extent = span(window);
    if extent <= 0.0 {
        return 0;
    }
    let normalised = move_size / extent;
    match normalised {
        value if value > 0.6 => 2,
        value if value > 0.25 => 1,
        value if value < -0.6 => -2,
        value if value < -0.25 => -1,
        _ => 0,
    }
}

// ---------------------------------------------------------------------------
// Market structure
// ---------------------------------------------------------------------------

/// Describe the window in quantities that all survive an unknown price scale.
pub fn describe_structure(bars: &[Bar], pivots: &[Pivot]) -> MarketStructure {
    if bars.is_empty() {
        return MarketStructure {
            trend: "undetermined".into(),
            swing_sequence: String::new(),
            higher_highs: 0,
            higher_lows: 0,
            lower_highs: 0,
            lower_lows: 0,
            range_position_pct: 0.0,
            time_above_midpoint_pct: 0.0,
            volatility_ratio: 0.0,
            volatility_percentile: 0.0,
            volume_ratio: None,
            participation_pct: 0.0,
            balance_score: 0.0,
            summary: "No bars to describe.".into(),
        };
    }

    let highs = pivots_of(pivots, PivotKind::High);
    let lows = pivots_of(pivots, PivotKind::Low);
    let (mut higher_highs, mut lower_highs) = (0usize, 0usize);
    let (mut higher_lows, mut lower_lows) = (0usize, 0usize);
    let mut sequence: Vec<(usize, &'static str)> = Vec::new();
    for pair in highs.windows(2) {
        if pair[1].price > pair[0].price {
            higher_highs += 1;
            sequence.push((pair[1].index, "HH"));
        } else {
            lower_highs += 1;
            sequence.push((pair[1].index, "LH"));
        }
    }
    for pair in lows.windows(2) {
        if pair[1].price > pair[0].price {
            higher_lows += 1;
            sequence.push((pair[1].index, "HL"));
        } else {
            lower_lows += 1;
            sequence.push((pair[1].index, "LL"));
        }
    }
    sequence.sort_by_key(|(index, _)| *index);
    let swing_sequence = sequence
        .iter()
        .rev()
        .take(6)
        .rev()
        .map(|(_, label)| *label)
        .collect::<Vec<_>>()
        .join(" · ");

    let up_votes = (higher_highs + higher_lows) as i64;
    let down_votes = (lower_highs + lower_lows) as i64;
    let total_votes = up_votes + down_votes;

    // Net drift across the window, in units of the window's own range. This is
    // the fallback when there are too few confirmed swings to read a structure
    // from — a series that only ever went up has no swing sequence at all, and
    // reporting "undetermined" for it would be pedantry rather than honesty.
    // Normalising by the range keeps the fallback affine-invariant like
    // everything else here.
    let window_extent = span(bars);
    let net_drift = if window_extent > 0.0 {
        (bars[bars.len() - 1].close - bars[0].open) / window_extent
    } else {
        0.0
    };
    let trend = match () {
        _ if total_votes >= 2 && up_votes >= down_votes * 2 && up_votes >= 2 => "uptrend",
        _ if total_votes >= 2 && down_votes >= up_votes * 2 && down_votes >= 2 => "downtrend",
        _ if total_votes >= 2 => "range",
        _ if net_drift > 0.6 => "uptrend",
        _ if net_drift < -0.6 => "downtrend",
        _ => "undetermined",
    };

    let high = bars.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max);
    let low = bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
    let range = (high - low).max(0.0);
    let last_close = bars[bars.len() - 1].close;
    let range_position = if range > 0.0 { (last_close - low) / range * 100.0 } else { 50.0 };
    let midpoint = (high + low) / 2.0;
    let time_above = bars.iter().filter(|bar| bar.close > midpoint).count() as f64 / bars.len() as f64 * 100.0;

    let mut ranges: Vec<f64> = bars.iter().map(|bar| bar.range()).filter(|value| value.is_finite()).collect();
    ranges.sort_by(f64::total_cmp);
    let median_range = percentile(&ranges, 50.0);
    let volatility_ratio = if median_range > 0.0 { bars[bars.len() - 1].range() / median_range } else { 0.0 };

    let recent_extent = if bars.len() >= 5 { span(&bars[bars.len() - 5..]) } else { span(bars) };
    let mut rolling: Vec<f64> = Vec::new();
    if bars.len() >= 5 {
        for window in bars.windows(5) {
            rolling.push(span(window));
        }
        rolling.sort_by(f64::total_cmp);
    }
    let volatility_percentile = if rolling.is_empty() {
        50.0
    } else {
        rolling.iter().filter(|value| **value <= recent_extent).count() as f64 / rolling.len() as f64 * 100.0
    };

    let mut volumes: Vec<f64> = bars.iter().map(|bar| bar.volume).filter(|value| *value > 0.0).collect();
    volumes.sort_by(f64::total_cmp);
    let volume_ratio = if volumes.len() >= bars.len() / 2 && !volumes.is_empty() {
        let median = percentile(&volumes, 50.0);
        (median > 0.0).then(|| bars[bars.len() - 1].volume / median)
    } else {
        None
    };

    let recent = &bars[bars.len().saturating_sub(20)..];
    let participation = recent.iter().filter(|bar| bar.is_up()).count() as f64 / recent.len() as f64 * 100.0;

    // A weighted sum of four invariant readings. It is a summary of the
    // picture — where price sits, how the swings ran, how much of the window
    // was spent above the middle, how many recent bars closed up — and not a
    // forecast. Named `balance` rather than `sentiment` for that reason.
    let structure_vote = if total_votes > 0 {
        (up_votes - down_votes) as f64 / total_votes as f64 * 100.0
    } else {
        (net_drift * 100.0).clamp(-100.0, 100.0)
    };
    let balance_score = (structure_vote * 0.4
        + (range_position - 50.0) * 2.0 * 0.3
        + (time_above - 50.0) * 2.0 * 0.15
        + (participation - 50.0) * 2.0 * 0.15)
        .clamp(-100.0, 100.0);

    let summary = format!(
        "{} · price {:.0}% up the window's range · last bar {:.1}× the median bar · {} recent bars closed up",
        match trend {
            "uptrend" => "Higher highs and higher lows",
            "downtrend" => "Lower highs and lower lows",
            "range" => "Swings alternating without a net direction",
            _ => "Too few confirmed swings to call a direction",
        },
        range_position,
        volatility_ratio,
        format_args!("{:.0}%", participation)
    );

    MarketStructure {
        trend: trend.to_string(),
        swing_sequence,
        higher_highs,
        higher_lows,
        lower_highs,
        lower_lows,
        range_position_pct: range_position,
        time_above_midpoint_pct: time_above,
        volatility_ratio,
        volatility_percentile,
        volume_ratio,
        participation_pct: participation,
        balance_score,
        summary,
    }
}

pub fn percentile(sorted: &[f64], percent: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let position = (percent / 100.0 * (sorted.len() - 1) as f64).clamp(0.0, (sorted.len() - 1) as f64);
    let lower = position.floor() as usize;
    let upper = position.ceil() as usize;
    if lower == upper {
        sorted[lower]
    } else {
        sorted[lower] + (sorted[upper] - sorted[lower]) * (position - lower as f64)
    }
}

// ---------------------------------------------------------------------------
// Shared numeric helpers
// ---------------------------------------------------------------------------

fn point(label: &str, pivot: Pivot) -> PatternPoint {
    PatternPoint { label: label.to_string(), index: pivot.index, price: pivot.price }
}

/// Ordinary least squares through pivot (index, price) points.
fn fit_line(pivots: &[Pivot]) -> Option<Line> {
    if pivots.len() < 2 {
        return None;
    }
    let count = pivots.len() as f64;
    let mean_x = pivots.iter().map(|pivot| pivot.index as f64).sum::<f64>() / count;
    let mean_y = pivots.iter().map(|pivot| pivot.price).sum::<f64>() / count;
    let mut covariance = 0.0;
    let mut variance = 0.0;
    for pivot in pivots {
        let dx = pivot.index as f64 - mean_x;
        covariance += dx * (pivot.price - mean_y);
        variance += dx * dx;
    }
    if variance <= 0.0 {
        return None;
    }
    let slope = covariance / variance;
    if !slope.is_finite() {
        return None;
    }
    Some(Line { intercept: mean_y - slope * mean_x, slope })
}

/// Worst residual against a line, as a percentage of `scale`. `scale` is
/// always a distance drawn from the same series, which keeps the result
/// affine-invariant.
fn line_residual_pct(line: &Line, pivots: &[Pivot], scale: f64) -> f64 {
    if scale <= 0.0 {
        return 100.0;
    }
    pivots
        .iter()
        .map(|pivot| (pivot.price - line.at(pivot.index)).abs() / scale * 100.0)
        .fold(0.0_f64, f64::max)
}

/// Quadratic least squares on an evenly spaced series. Returns
/// `((a, b, c), r_squared)` for `a·x² + b·x + c`.
fn fit_quadratic(values: &[f64]) -> Option<((f64, f64, f64), f64)> {
    let count = values.len();
    if count < 6 {
        return None;
    }
    // Normal equations for a degree-2 fit. Powers of x are accumulated in f64;
    // x is the bar offset, bounded by MAX_PATTERN_BARS, so x⁴ stays far inside
    // the exactly representable integer range.
    let (mut s0, mut s1, mut s2, mut s3, mut s4) = (0.0, 0.0, 0.0, 0.0, 0.0);
    let (mut t0, mut t1, mut t2) = (0.0, 0.0, 0.0);
    for (position, value) in values.iter().enumerate() {
        let x = position as f64;
        let (x2, x3, x4) = (x * x, x * x * x, x * x * x * x);
        s0 += 1.0;
        s1 += x;
        s2 += x2;
        s3 += x3;
        s4 += x4;
        t0 += value;
        t1 += x * value;
        t2 += x2 * value;
    }
    let matrix = [[s4, s3, s2], [s3, s2, s1], [s2, s1, s0]];
    let rhs = [t2, t1, t0];
    let solution = solve3(matrix, rhs)?;
    let (a, b, c) = (solution[0], solution[1], solution[2]);
    if !(a.is_finite() && b.is_finite() && c.is_finite()) {
        return None;
    }

    let mean = values.iter().sum::<f64>() / count as f64;
    let total: f64 = values.iter().map(|value| (value - mean).powi(2)).sum();
    if total <= 0.0 {
        return None;
    }
    let residual: f64 = values
        .iter()
        .enumerate()
        .map(|(position, value)| {
            let x = position as f64;
            (value - (a * x * x + b * x + c)).powi(2)
        })
        .sum();
    Some(((a, b, c), (1.0 - residual / total).clamp(0.0, 1.0)))
}

fn fit_linear_r2(values: &[f64]) -> f64 {
    let count = values.len();
    if count < 2 {
        return 0.0;
    }
    let mean_x = (count - 1) as f64 / 2.0;
    let mean_y = values.iter().sum::<f64>() / count as f64;
    let mut covariance = 0.0;
    let mut variance = 0.0;
    for (position, value) in values.iter().enumerate() {
        let dx = position as f64 - mean_x;
        covariance += dx * (value - mean_y);
        variance += dx * dx;
    }
    if variance <= 0.0 {
        return 0.0;
    }
    let slope = covariance / variance;
    let intercept = mean_y - slope * mean_x;
    let total: f64 = values.iter().map(|value| (value - mean_y).powi(2)).sum();
    if total <= 0.0 {
        return 0.0;
    }
    let residual: f64 = values
        .iter()
        .enumerate()
        .map(|(position, value)| (value - (intercept + slope * position as f64)).powi(2))
        .sum();
    (1.0 - residual / total).clamp(0.0, 1.0)
}

/// Gaussian elimination with partial pivoting on a 3×3 system.
fn solve3(mut matrix: [[f64; 3]; 3], mut rhs: [f64; 3]) -> Option<[f64; 3]> {
    for column in 0..3 {
        let pivot_row = (column..3).max_by(|left, right| {
            matrix[*left][column].abs().total_cmp(&matrix[*right][column].abs())
        })?;
        if matrix[pivot_row][column].abs() < 1e-12 {
            return None;
        }
        matrix.swap(column, pivot_row);
        rhs.swap(column, pivot_row);
        for row in column + 1..3 {
            let factor = matrix[row][column] / matrix[column][column];
            for inner in column..3 {
                matrix[row][inner] -= factor * matrix[column][inner];
            }
            rhs[row] -= factor * rhs[column];
        }
    }
    let mut solution = [0.0; 3];
    for row in (0..3).rev() {
        let mut value = rhs[row];
        for column in row + 1..3 {
            value -= matrix[row][column] * solution[column];
        }
        solution[row] = value / matrix[row][row];
    }
    solution.iter().all(|value| value.is_finite()).then_some(solution)
}

/// 100 = the two quantities are equal, 0 = one of them is zero.
fn symmetry_pct(left: f64, right: f64) -> f64 {
    let total = left.abs() + right.abs();
    if total <= 0.0 {
        return 100.0;
    }
    (100.0 - (left.abs() - right.abs()).abs() / total * 100.0).clamp(0.0, 100.0)
}

/// Reward-to-risk from the trigger, given the invalidation and target.
fn reward_risk(trigger: f64, invalidation: f64, target: f64) -> Option<f64> {
    let risk = (trigger - invalidation).abs();
    if risk <= 0.0 {
        return None;
    }
    let reward = (target - trigger).abs();
    let ratio = reward / risk;
    ratio.is_finite().then_some(ratio)
}

fn volume_note_declining(bars: &[Bar], start: usize, end: usize) -> Option<VolumeBehaviour> {
    if end <= start + 4 || end >= bars.len() {
        return None;
    }
    let slice = &bars[start..=end];
    if slice.iter().all(|bar| bar.volume <= 0.0) {
        return None;
    }
    let half = slice.len() / 2;
    let first: f64 = slice[..half].iter().map(|bar| bar.volume).sum::<f64>() / half.max(1) as f64;
    let second: f64 = slice[half..].iter().map(|bar| bar.volume).sum::<f64>() / (slice.len() - half).max(1) as f64;
    if first <= 0.0 {
        return None;
    }
    let change = (second / first - 1.0) * 100.0;
    Some(if change < -12.0 {
        VolumeBehaviour {
            kind: "declining".into(),
            change_pct: Some(change),
            matches_textbook: true,
            note: format!("Volume fell {:.0}% across the shape, which is the behaviour the textbook describes.", -change),
        }
    } else if change > 12.0 {
        VolumeBehaviour {
            kind: "rising".into(),
            change_pct: Some(change),
            matches_textbook: false,
            note: format!("Volume rose {change:.0}% across the shape rather than drying up, which the textbook does not describe."),
        }
    } else {
        VolumeBehaviour {
            kind: "flat".into(),
            change_pct: Some(change),
            matches_textbook: false,
            note: "Volume was broadly flat across the shape.".to_string(),
        }
    })
}

fn volume_note_pole_flag(bars: &[Bar], pole_start: usize, flag_start: usize) -> Option<VolumeBehaviour> {
    if flag_start <= pole_start || flag_start >= bars.len() {
        return None;
    }
    let pole = &bars[pole_start..flag_start];
    let flag = &bars[flag_start..];
    if pole.iter().chain(flag.iter()).all(|bar| bar.volume <= 0.0) {
        return None;
    }
    let pole_volume = pole.iter().map(|bar| bar.volume).sum::<f64>() / pole.len() as f64;
    let flag_volume = flag.iter().map(|bar| bar.volume).sum::<f64>() / flag.len().max(1) as f64;
    if pole_volume <= 0.0 {
        return None;
    }
    let share = flag_volume / pole_volume * 100.0;
    Some(if flag_volume < pole_volume * 0.8 {
        VolumeBehaviour {
            kind: "flag_quiet".into(),
            change_pct: Some(share - 100.0),
            matches_textbook: true,
            note: format!("Volume in the flag averaged {share:.0}% of the pole's, which is the classical confirmation."),
        }
    } else {
        VolumeBehaviour {
            kind: "flag_loud".into(),
            change_pct: Some(share - 100.0),
            matches_textbook: false,
            note: format!("Volume in the flag averaged {share:.0}% of the pole's — it did not dry up, so the consolidation is not quiet."),
        }
    })
}

fn volume_note_bowl(bars: &[Bar]) -> Option<VolumeBehaviour> {
    if bars.len() < 9 || bars.iter().all(|bar| bar.volume <= 0.0) {
        return None;
    }
    let third = bars.len() / 3;
    let left = bars[..third].iter().map(|bar| bar.volume).sum::<f64>() / third as f64;
    let middle = bars[third..third * 2].iter().map(|bar| bar.volume).sum::<f64>() / third as f64;
    let right = bars[third * 2..].iter().map(|bar| bar.volume).sum::<f64>() / (bars.len() - third * 2) as f64;
    if left <= 0.0 || middle <= 0.0 {
        return None;
    }
    Some(if middle < left * 0.85 && right > middle * 1.1 {
        VolumeBehaviour {
            kind: "bowl".into(),
            change_pct: Some((right / left - 1.0) * 100.0),
            matches_textbook: true,
            note: "Volume thinned through the base and picked up on the right side — the bowl shape the textbook asks for.".to_string(),
        }
    } else {
        VolumeBehaviour {
            kind: "no_bowl".into(),
            change_pct: Some((right / left - 1.0) * 100.0),
            matches_textbook: false,
            note: "Volume did not form the bowl shape the textbook associates with this pattern.".to_string(),
        }
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(index: usize, open: f64, high: f64, low: f64, close: f64, volume: f64) -> Bar {
        Bar { index, open, high, low, close, volume }
    }

    /// Build bars from a close path, giving each bar a small symmetric range.
    fn series(closes: &[f64]) -> Vec<Bar> {
        let mut bars = Vec::new();
        let mut previous = closes[0];
        for (index, close) in closes.iter().copied().enumerate() {
            let high = previous.max(close) + 0.35;
            let low = previous.min(close) - 0.35;
            bars.push(bar(index, previous, high, low, close, 100.0));
            previous = close;
        }
        bars
    }

    /// The invariance claim from the module docs, checked directly: run the
    /// detector on a series and on the same series pushed through
    /// `p → a + b·p`, and require identical structural output.
    ///
    /// If this ever fails, uncalibrated readings stop being coarse and start
    /// being *different*, which is the failure the whole design exists to
    /// prevent.
    #[test]
    fn patterns_are_affine_invariant() {
        let closes: Vec<f64> = (0..160)
            .map(|step| {
                let x = step as f64;
                100.0 + (x / 9.0).sin() * 12.0 + (x / 31.0).cos() * 7.0 + x * 0.05
            })
            .collect();
        let original = series(&closes);
        let transformed: Vec<Bar> = original
            .iter()
            .map(|bar| Bar {
                index: bar.index,
                open: 5_000.0 + bar.open * 37.5,
                high: 5_000.0 + bar.high * 37.5,
                low: 5_000.0 + bar.low * 37.5,
                close: 5_000.0 + bar.close * 37.5,
                volume: bar.volume,
            })
            .collect();

        let left = analyze(&original, false);
        let right = analyze(&transformed, true);

        assert_eq!(left.pivots.len(), right.pivots.len(), "pivot count changed under an affine map");
        let left_kinds: Vec<&str> = left.chart_patterns.iter().map(|p| p.kind.as_str()).collect();
        let right_kinds: Vec<&str> = right.chart_patterns.iter().map(|p| p.kind.as_str()).collect();
        assert_eq!(left_kinds, right_kinds, "chart-pattern set changed under an affine map");
        let left_candles: Vec<&str> = left.candlesticks.iter().map(|p| p.kind.as_str()).collect();
        let right_candles: Vec<&str> = right.candlesticks.iter().map(|p| p.kind.as_str()).collect();
        assert_eq!(left_candles, right_candles, "candlestick set changed under an affine map");
        assert_eq!(left.structure.trend, right.structure.trend);
        assert_eq!(left.levels.len(), right.levels.len());
        for (a, b) in left.chart_patterns.iter().zip(right.chart_patterns.iter()) {
            assert!((a.fit_error_pct - b.fit_error_pct).abs() < 1e-6, "{} fit error moved", a.kind);
            assert!((a.symmetry_pct - b.symmetry_pct).abs() < 1e-6, "{} symmetry moved", a.kind);
            assert_eq!(a.status, b.status);
        }
    }

    #[test]
    fn pivots_need_confirmation_on_both_sides() {
        let bars = series(&[1.0, 2.0, 3.0, 4.0, 5.0, 4.0, 3.0, 2.0, 1.0]);
        let pivots = find_pivots(&bars, 2);
        assert!(pivots.iter().any(|pivot| pivot.kind == PivotKind::High && pivot.index == 4));
        // The final bar cannot be a pivot: nothing has confirmed it yet.
        assert!(!pivots.iter().any(|pivot| pivot.index == bars.len() - 1));
    }

    #[test]
    fn head_and_shoulders_is_found_and_measured() {
        // Left shoulder 118, head 130, right shoulder 119, neckline near 100.
        let mut closes = vec![100.0];
        let leg = |from: f64, to: f64, steps: usize| -> Vec<f64> {
            (1..=steps).map(|step| from + (to - from) * step as f64 / steps as f64).collect()
        };
        closes.extend(leg(100.0, 118.0, 8));
        closes.extend(leg(118.0, 100.0, 8));
        closes.extend(leg(100.0, 130.0, 10));
        closes.extend(leg(130.0, 101.0, 10));
        closes.extend(leg(101.0, 119.0, 8));
        closes.extend(leg(119.0, 96.0, 10));
        let bars = series(&closes);
        let report = analyze(&bars, true);
        let found = report
            .chart_patterns
            .iter()
            .find(|pattern| pattern.kind == "head_and_shoulders")
            .expect("head and shoulders");
        assert_eq!(found.direction, "bearish");
        assert!(found.measured_target.expect("target") < found.trigger_price);
        assert!(found.invalidation_price > found.trigger_price);
        assert!(found.scale_invariant);
    }

    #[test]
    fn double_bottom_is_found_and_points_up() {
        let leg = |from: f64, to: f64, steps: usize| -> Vec<f64> {
            (1..=steps).map(|step| from + (to - from) * step as f64 / steps as f64).collect()
        };
        let mut closes = vec![120.0];
        closes.extend(leg(120.0, 90.0, 10));
        closes.extend(leg(90.0, 108.0, 8));
        closes.extend(leg(108.0, 90.5, 8));
        closes.extend(leg(90.5, 112.0, 10));
        let bars = series(&closes);
        let report = analyze(&bars, true);
        let found = report
            .chart_patterns
            .iter()
            .find(|pattern| pattern.kind == "double_bottom")
            .expect("double bottom");
        assert_eq!(found.direction, "bullish");
        assert!(found.measured_target.expect("target") > found.trigger_price);
    }

    #[test]
    fn a_straight_line_produces_no_reversal_pattern() {
        // A straight line has no swings, so nothing reversal-shaped can be
        // read out of it. This is the false-positive floor.
        let closes: Vec<f64> = (0..120).map(|step| 100.0 + step as f64 * 0.4).collect();
        let bars = series(&closes);
        let report = analyze(&bars, true);
        assert!(
            !report.chart_patterns.iter().any(|pattern| pattern.family == "reversal"),
            "found {:?} on a straight line",
            report.chart_patterns.iter().map(|p| p.kind.clone()).collect::<Vec<_>>()
        );
        assert_eq!(report.structure.trend, "uptrend");
    }

    #[test]
    fn candlestick_context_is_reported_not_assumed() {
        // A long lower wick after an advance is a hanging man, not a hammer.
        let mut bars = series(&[100.0, 103.0, 106.0, 109.0, 112.0, 115.0]);
        bars.push(bar(6, 115.0, 115.6, 108.0, 114.0, 100.0));
        let found = detect_candlesticks(&bars);
        assert!(found.iter().any(|pattern| pattern.kind == "hanging_man"));
        assert!(!found.iter().any(|pattern| pattern.kind == "hammer"));

        // The same shape with almost no body at all is a doji first: the body
        // test runs before the wick test, because "open and close are equal"
        // is the stronger statement about the bar.
        let mut bars = series(&[100.0, 103.0, 106.0, 109.0, 112.0, 115.0]);
        bars.push(bar(6, 115.0, 115.5, 108.0, 115.2, 100.0));
        let found = detect_candlesticks(&bars);
        assert!(found.iter().any(|pattern| pattern.kind == "dragonfly_doji"));
    }

    #[test]
    fn engulfing_needs_the_body_to_actually_engulf() {
        let bars = vec![
            bar(0, 100.0, 101.0, 99.0, 100.5, 10.0),
            bar(1, 105.0, 106.0, 100.0, 101.0, 10.0),
            // Up bar whose body covers the previous down bar's body.
            bar(2, 100.5, 106.5, 100.0, 105.5, 10.0),
        ];
        let found = detect_candlesticks(&bars);
        assert!(found.iter().any(|pattern| pattern.kind == "bullish_engulfing"));

        let bars = vec![
            bar(0, 100.0, 101.0, 99.0, 100.5, 10.0),
            bar(1, 105.0, 106.0, 100.0, 101.0, 10.0),
            // Same direction, but the body does not reach the previous open.
            bar(2, 101.2, 103.0, 101.0, 102.5, 10.0),
        ];
        let found = detect_candlesticks(&bars);
        assert!(!found.iter().any(|pattern| pattern.kind == "bullish_engulfing"));
    }

    #[test]
    fn levels_rank_repeated_touches_above_single_ones() {
        let leg = |from: f64, to: f64, steps: usize| -> Vec<f64> {
            (1..=steps).map(|step| from + (to - from) * step as f64 / steps as f64).collect()
        };
        let mut closes = vec![100.0];
        for _ in 0..4 {
            closes.extend(leg(100.0, 120.0, 6));
            closes.extend(leg(120.0, 100.0, 6));
        }
        let bars = series(&closes);
        let report = analyze(&bars, true);
        assert!(!report.levels.is_empty());
        let strongest = report.levels.iter().max_by(|a, b| a.strength.total_cmp(&b.strength)).expect("level");
        assert!(strongest.touches >= 3, "expected a repeatedly-touched level, got {strongest:?}");
    }

    #[test]
    fn short_series_are_refused_rather_than_guessed_at() {
        let bars = series(&[1.0, 2.0, 3.0, 2.0, 1.0]);
        let report = analyze(&bars, true);
        assert!(report.chart_patterns.is_empty());
        assert!(report.caveats.iter().any(|caveat| caveat.contains("at least")));
    }

    #[test]
    fn uncalibrated_readings_say_so_in_the_caveats() {
        let closes: Vec<f64> = (0..60).map(|step| 100.0 + (step as f64 / 7.0).sin() * 5.0).collect();
        let report = analyze(&series(&closes), false);
        assert_eq!(report.price_basis, "panel_relative");
        assert!(report.caveats.iter().any(|caveat| caveat.contains("panel units")));
    }

    #[test]
    fn a_flat_series_is_reported_as_shapeless() {
        let bars: Vec<Bar> = (0..40).map(|index| bar(index, 50.0, 50.0, 50.0, 50.0, 1.0)).collect();
        let report = analyze(&bars, true);
        assert!(report.caveats.iter().any(|caveat| caveat.contains("same price")));
        assert!(report.chart_patterns.is_empty());
    }

    #[test]
    fn quadratic_fit_recovers_a_known_parabola() {
        let values: Vec<f64> = (0..40).map(|x| 0.5 * (x as f64).powi(2) - 3.0 * x as f64 + 7.0).collect();
        let ((a, b, c), r2) = fit_quadratic(&values).expect("fit");
        assert!((a - 0.5).abs() < 1e-6, "a = {a}");
        assert!((b + 3.0).abs() < 1e-5, "b = {b}");
        assert!((c - 7.0).abs() < 1e-4, "c = {c}");
        assert!(r2 > 0.999);
    }

    #[test]
    fn reward_risk_refuses_a_zero_risk_plan() {
        assert_eq!(reward_risk(100.0, 100.0, 120.0), None);
        assert_eq!(reward_risk(100.0, 90.0, 130.0), Some(3.0));
    }


    /// Detector output indexes the vector it was handed. A bar dropped for a
    /// non-finite value must not shift every later index by one, or an anchor
    /// points at the wrong bar for anyone who looks it up.
    #[test]
    fn bar_indices_are_positions_in_the_returned_vector() {
        use rust_decimal::Decimal;
        use rust_decimal::prelude::FromPrimitive;
        let kline = |value: f64| Kline {
            open_time: 0,
            open: Decimal::from_f64(value).expect("decimal"),
            high: Decimal::from_f64(value + 1.0).expect("decimal"),
            low: Decimal::from_f64(value - 1.0).expect("decimal"),
            close: Decimal::from_f64(value).expect("decimal"),
            volume: Decimal::ONE,
            close_time: 1,
        };
        let bars = bars_from_klines(&[kline(10.0), kline(11.0), kline(12.0)]);
        assert_eq!(bars.len(), 3);
        for (position, bar) in bars.iter().enumerate() {
            assert_eq!(bar.index, position);
        }
    }

    /// `dedup_by` removes consecutive duplicates only, so the sort has to group
    /// by kind before it runs.
    #[test]
    fn only_one_flag_of_each_kind_is_reported() {
        let leg = |from: f64, to: f64, steps: usize| -> Vec<f64> {
            (1..=steps).map(|step| from + (to - from) * step as f64 / steps as f64).collect()
        };
        let mut closes = vec![100.0];
        closes.extend(leg(100.0, 160.0, 12));
        closes.extend(leg(160.0, 152.0, 14));
        let bars = series(&closes);
        let report = analyze(&bars, true);
        let mut kinds: Vec<&str> = report
            .chart_patterns
            .iter()
            .filter(|pattern| pattern.family == "continuation" && pattern.kind.contains("flag"))
            .map(|pattern| pattern.kind.as_str())
            .collect();
        let before = kinds.len();
        kinds.sort_unstable();
        kinds.dedup();
        assert_eq!(before, kinds.len(), "duplicate flag kinds: {kinds:?}");
    }

    #[test]
    fn pivot_strength_scales_with_the_window() {
        assert!(adaptive_pivot_strength(40) < adaptive_pivot_strength(500));
        assert!(adaptive_pivot_strength(5_000) >= adaptive_pivot_strength(1_000));
    }
}
