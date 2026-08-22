//! Turn a pattern report into an explicit, arguable trade plan.
//!
//! This is the honest counterpart to the "AI trading strategy" the photo
//! readers generate. It produces the same *artefact* — a direction, an entry,
//! a stop, targets, a reward-to-risk figure and a written rationale — by
//! rules the user can read, disagree with, and replay on other data.
//!
//! # Three things it does that a generated paragraph does not
//!
//! **It stands aside.** `Bias::StandAside` is a first-class outcome, produced
//! whenever the observations disagree, the reward-to-risk of the only
//! available structure is worse than 1:1, or the stop implied by the pattern
//! is inside the noise of the last few bars. A generator that always has an
//! opinion is not analysing, it is filling a field.
//!
//! **It publishes the case against.** `against` is populated on every plan,
//! including the confident ones, from the observations that voted the other
//! way. Selection is the failure mode of chart reading, and the cheapest
//! defence is to keep the disconfirming evidence on the same screen.
//!
//! **It counts agreement instead of asserting a probability.** `conviction`
//! is derived from how many independent observations point the same way and
//! how cleanly they do it. It is bounded, ordinal and explained — not a
//! percentage that reads as a hit rate nobody measured.
//!
//! Everything here is computed from quantities that survive an unknown price
//! scale (see `patterns`), so a plan can be produced from an uncalibrated
//! photo. What *cannot* be produced without a scale is position size in
//! currency, and the plan says so rather than quoting a number of units.

use serde::{Deserialize, Serialize};

use crate::trading::patterns::{
    Bar, ChartPattern, Level, MarketStructure, PatternReport, PatternStatus, Pivot, PivotKind,
    Trendline, percentile,
};
use crate::trading::scanner::MetricReading;

/// What the plan says to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bias {
    Long,
    Short,
    StandAside,
}

impl Bias {
    pub fn as_str(self) -> &'static str {
        match self {
            Bias::Long => "long",
            Bias::Short => "short",
            Bias::StandAside => "stand_aside",
        }
    }
}

/// How much the observations agree. Ordinal, not probabilistic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Conviction {
    /// One or two weak observations; the plan is a note, not a setup.
    Thin,
    Moderate,
    /// Several independent observations, all pointing the same way, with a
    /// structure that defines a stop.
    Aligned,
}

impl Conviction {
    pub fn as_str(self) -> &'static str {
        match self {
            Conviction::Thin => "thin",
            Conviction::Moderate => "moderate",
            Conviction::Aligned => "aligned",
        }
    }
}

/// One piece of directional evidence, with the weight it carried.
///
/// Every observation that moved the score appears here, including the ones
/// that moved it against the final bias. That is what makes the arithmetic
/// checkable rather than asserted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    /// Stable key, e.g. `chart_pattern`, `structure`, `rsi`, `level_proximity`.
    pub source: String,
    /// What was observed, e.g. `double_bottom` or `uptrend`.
    pub detail: String,
    /// `bullish`, `bearish` or `neutral`.
    pub direction: String,
    /// Signed contribution to the net score. Positive is bullish.
    pub weight: f64,
    pub note: String,
}

/// How to get in.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EntryPlan {
    /// `breakout` (trade the trigger), `pullback` (wait for the retest) or
    /// `at_market` (the level has already been taken and price is beyond it).
    pub style: String,
    /// The structural level the plan is built around.
    pub trigger_price: f64,
    /// The price the position would actually be opened at, and the price
    /// every risk figure below is computed from: the trigger for a plan that
    /// waits, the latest close for one that does not.
    ///
    /// These are the same number often enough that conflating them looks
    /// harmless, and then a chased market quotes a reward-to-risk built on a
    /// price nobody can get. Keeping them separate is the fix.
    pub reference_price: f64,
    /// Acceptable band around the trigger, half-width, in price units. Derived
    /// from the median bar range, so it is proportional to the chart's own
    /// noise rather than to a fixed percentage.
    pub tolerance: f64,
    pub note: String,
}

/// One profit objective.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Target {
    pub price: f64,
    /// `measured_move`, `opposing_level` or `range_extreme`.
    pub basis: String,
    /// Reward-to-risk from the entry, given the stop.
    pub reward_risk: Option<f64>,
    pub note: String,
}

/// Where the plan is wrong.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopPlan {
    pub price: f64,
    /// `pattern_invalidation`, `structure_low`, `structure_high` or
    /// `noise_floor`.
    pub basis: String,
    /// Distance from entry as a multiple of the median bar range. Below about
    /// 1.0 a stop sits inside the chart's ordinary noise; this is the number
    /// that says so, and it is affine-invariant.
    pub noise_multiple: f64,
    pub note: String,
}

/// Risk-first sizing. Deliberately a formula plus its inputs rather than a
/// number of units: the platform does not know the reader's account, and a
/// quantity quoted without one is a guess dressed as advice.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SizingGuide {
    /// Distance between entry and stop, in the series' price units.
    pub risk_per_unit: f64,
    /// True when that distance is in currency; false when it is in panel
    /// units and therefore cannot be turned into a position size at all.
    pub risk_per_unit_is_currency: bool,
    /// `units = account_equity × risk_fraction ÷ risk_per_unit`
    pub formula: String,
    /// Worked example at 1% of a 10 000-unit account, when the scale allows.
    pub example: Option<String>,
    pub note: String,
}

/// A named pass/fail check, so the reasons a plan was downgraded are legible.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanCheck {
    pub key: String,
    pub passed: bool,
    pub detail: String,
}

/// The finished plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradePlan {
    pub bias: Bias,
    pub conviction: Conviction,
    /// Net of the signed observation weights. Positive is bullish. Reported so
    /// the arithmetic behind the bias is visible, not because the magnitude
    /// means anything on its own.
    pub score: f64,
    /// How many distinct observation sources contributed.
    pub sources_agreeing: usize,
    pub sources_disagreeing: usize,
    pub observations: Vec<Observation>,
    pub entry: Option<EntryPlan>,
    pub stop: Option<StopPlan>,
    pub targets: Vec<Target>,
    /// Reward-to-risk to the nearest target — the one price has to clear
    /// first, which is usually the pessimistic number.
    pub reward_risk: Option<f64>,
    /// Reward-to-risk to the furthest target the structure defines. The risk
    /// gate is applied to this one, because a minor level three ticks above
    /// the entry is an obstacle to note, not a reason to refuse the trade.
    /// Both numbers are published so neither can be quoted alone.
    pub best_reward_risk: Option<f64>,
    pub sizing: Option<SizingGuide>,
    pub checks: Vec<PlanCheck>,
    /// The case for, in plain sentences.
    pub reasoning: Vec<String>,
    /// The case against. Never empty.
    pub against: Vec<String>,
    /// What would have to happen for the plan to be abandoned.
    pub invalidation_summary: String,
    pub caveats: Vec<String>,
}

/// Extra inputs a caller can supply so the plan is arithmetically complete.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PlanInputs {
    /// Account equity in the same currency as the chart, when known.
    pub account_equity: Option<f64>,
    /// Fraction of equity to risk on one position, e.g. 0.01.
    pub risk_fraction: f64,
}

impl Default for PlanInputs {
    fn default() -> Self {
        // One percent is the convention, not a recommendation; the field is
        // here so the caller can state their own.
        Self { account_equity: None, risk_fraction: 0.01 }
    }
}

/// Below this many net points the observations are treated as disagreeing.
const MIN_ABSOLUTE_SCORE: f64 = 2.0;
/// A stop closer than this many median bar ranges is inside the noise.
const MIN_NOISE_MULTIPLE: f64 = 0.9;
/// Below this, the structure is not worth the risk it demands.
const MIN_REWARD_RISK: f64 = 1.0;

/// Build a plan from a pattern report, the scanner's metric readings and the
/// bars they were computed from.
pub fn build_plan(
    bars: &[Bar],
    report: &PatternReport,
    metrics: &[MetricReading],
    inputs: PlanInputs,
) -> TradePlan {
    let absolute_prices = report.price_basis == "absolute";
    let mut observations: Vec<Observation> = Vec::new();
    let mut checks: Vec<PlanCheck> = Vec::new();

    if bars.is_empty() {
        return stand_aside(
            observations,
            vec![PlanCheck {
                key: "bars_present".into(),
                passed: false,
                detail: "No bars were recovered, so there is nothing to plan against.".into(),
            }],
            vec!["No series was available.".into()],
            absolute_prices,
        );
    }

    let last_close = bars[bars.len() - 1].close;
    let noise = median_bar_range(bars);

    observe_chart_patterns(&report.chart_patterns, &mut observations);
    observe_structure(&report.structure, &mut observations);
    observe_candles(report, &mut observations);
    observe_levels(&report.levels, last_close, noise, &mut observations);
    observe_trendlines(&report.trendlines, &mut observations);
    observe_metrics(metrics, &mut observations);

    let score: f64 = observations.iter().map(|observation| observation.weight).sum();
    let agreeing = observations
        .iter()
        .filter(|observation| observation.weight.signum() == score.signum() && observation.weight != 0.0)
        .count();
    let disagreeing = observations
        .iter()
        .filter(|observation| observation.weight != 0.0 && observation.weight.signum() != score.signum())
        .count();

    checks.push(PlanCheck {
        key: "observations_agree".into(),
        passed: score.abs() >= MIN_ABSOLUTE_SCORE,
        detail: format!(
            "Net score {score:+.1} from {} observations ({agreeing} for, {disagreeing} against). A plan needs at least {MIN_ABSOLUTE_SCORE:.0} points of net agreement.",
            observations.len()
        ),
    });

    let bias = if score.abs() < MIN_ABSOLUTE_SCORE {
        Bias::StandAside
    } else if score > 0.0 {
        Bias::Long
    } else {
        Bias::Short
    };

    if bias == Bias::StandAside {
        let mut caveats = base_caveats(absolute_prices);
        caveats.push(
            "Standing aside is the output here, not a failure to produce one: the observations do not agree enough to define a level worth risking money at."
                .to_string(),
        );
        return TradePlan {
            bias,
            conviction: Conviction::Thin,
            score,
            sources_agreeing: agreeing,
            sources_disagreeing: disagreeing,
            reasoning: vec![
                "The evidence is mixed. What follows is the full list of what was observed and which way each item pointed.".to_string(),
            ],
            against: against_from(&observations, 0.0),
            observations,
            entry: None,
            stop: None,
            targets: Vec::new(),
            reward_risk: None,
            best_reward_risk: None,
            sizing: None,
            checks,
            invalidation_summary: "There is no position to invalidate.".to_string(),
            caveats,
        };
    }

    // --- structure to trade -------------------------------------------------
    let anchor = pick_anchor(&report.chart_patterns, bias);
    let (entry, stop) = build_entry_and_stop(report, bias, anchor.as_ref(), noise, last_close);

    let Some(entry) = entry else {
        checks.push(PlanCheck {
            key: "entry_defined".into(),
            passed: false,
            detail: "Nothing in the window defines a level to act at — no pattern trigger, no level within reach, no broken trendline.".into(),
        });
        let mut caveats = base_caveats(absolute_prices);
        caveats.push(
            "The direction reading is not the problem here; the absence of a defined level is. Trading a bias without one is trading without a stop."
                .to_string(),
        );
        return TradePlan {
            bias: Bias::StandAside,
            conviction: Conviction::Thin,
            score,
            sources_agreeing: agreeing,
            sources_disagreeing: disagreeing,
            reasoning: vec![format!(
                "Observations lean {} on a net score of {score:+.1}, but no level in the window defines where to act or where to be wrong.",
                if score > 0.0 { "bullish" } else { "bearish" }
            )],
            against: against_from(&observations, score),
            observations,
            entry: None,
            stop: None,
            targets: Vec::new(),
            reward_risk: None,
            best_reward_risk: None,
            sizing: None,
            checks,
            invalidation_summary: "There is no position to invalidate.".to_string(),
            caveats,
        };
    };

    let Some(stop) = stop else {
        checks.push(PlanCheck {
            key: "stop_defined".into(),
            passed: false,
            detail: "No level below the entry survives as a stop.".into(),
        });
        let mut caveats = base_caveats(absolute_prices);
        caveats.push("A plan without a stop is not a plan.".to_string());
        return TradePlan {
            bias: Bias::StandAside,
            conviction: Conviction::Thin,
            score,
            sources_agreeing: agreeing,
            sources_disagreeing: disagreeing,
            reasoning: vec!["The bias is readable but the chart does not define where it would be wrong.".to_string()],
            against: against_from(&observations, score),
            observations,
            entry: Some(entry),
            stop: None,
            targets: Vec::new(),
            reward_risk: None,
            best_reward_risk: None,
            sizing: None,
            checks,
            invalidation_summary: "There is no position to invalidate.".to_string(),
            caveats,
        };
    };

    checks.push(PlanCheck {
        key: "stop_outside_noise".into(),
        passed: stop.noise_multiple >= MIN_NOISE_MULTIPLE,
        detail: format!(
            "The stop sits {:.2}× the median bar range from the entry. Below {MIN_NOISE_MULTIPLE:.1}× it is inside the chart's ordinary noise and will be hit by bars that mean nothing.",
            stop.noise_multiple
        ),
    });

    let targets = build_targets(report, bias, entry.reference_price, stop.price, anchor.as_ref());
    let reward_risk = targets.first().and_then(|target| target.reward_risk);
    let best_reward_risk = targets
        .iter()
        .filter_map(|target| target.reward_risk)
        .fold(None::<f64>, |best, value| Some(best.map_or(value, |best| best.max(value))));

    checks.push(PlanCheck {
        key: "reward_risk".into(),
        passed: best_reward_risk.is_some_and(|value| value >= MIN_REWARD_RISK),
        detail: match (reward_risk, best_reward_risk) {
            (Some(first), Some(best)) if (first - best).abs() > 1e-9 => format!(
                "The furthest target is {best:.2}:1 against the stop, but the nearest obstacle is only {first:.2}:1 away. The gate is {MIN_REWARD_RISK:.1}:1 on the furthest; the nearer number is the one that decides whether a partial exit makes sense."
            ),
            (_, Some(best)) => format!(
                "Target is {best:.2}:1 against the stop. Below {MIN_REWARD_RISK:.1}:1 the structure asks for more risk than it offers."
            ),
            _ => "No target could be measured from this structure, so reward-to-risk is unknown.".into(),
        },
    });

    let structure_is_tradeable = stop.noise_multiple >= MIN_NOISE_MULTIPLE
        && best_reward_risk.is_some_and(|value| value >= MIN_REWARD_RISK);

    let conviction = if !structure_is_tradeable {
        Conviction::Thin
    } else if agreeing >= 4 && disagreeing <= 1 && score.abs() >= 5.0 {
        Conviction::Aligned
    } else if agreeing >= 3 && score.abs() >= 3.0 {
        Conviction::Moderate
    } else {
        Conviction::Thin
    };

    let final_bias = if structure_is_tradeable { bias } else { Bias::StandAside };

    let sizing = build_sizing(&entry, &stop, absolute_prices, inputs);
    let mut reasoning = Vec::new();
    reasoning.push(format!(
        "{} of {} observations point {}, on a net score of {score:+.1}.",
        agreeing,
        observations.len(),
        if bias == Bias::Long { "up" } else { "down" }
    ));
    if let Some(pattern) = &anchor {
        reasoning.push(format!(
            "The structure being traded is a {} ({}), spanning {} bars, with a worst anchor deviation of {:.0}% of its own height.",
            pattern.label,
            pattern.status.as_str(),
            pattern.bars_span,
            pattern.fit_error_pct
        ));
        if let Some(volume) = &pattern.volume {
            reasoning.push(volume.note.clone());
        }
    }
    reasoning.push(entry.note.clone());
    reasoning.push(stop.note.clone());
    if let Some(target) = targets.first() {
        reasoning.push(target.note.clone());
    }
    if final_bias == Bias::StandAside {
        reasoning.push(
            "The direction reads cleanly enough, but the structure fails its own risk checks — see the checks list — so the plan is to wait for a better level rather than to take this one.".to_string(),
        );
    }

    let mut caveats = base_caveats(absolute_prices);
    if !absolute_prices {
        caveats.push(
            "Entry, stop and targets below are panel units. The reward-to-risk ratio between them is real, because it is a ratio of distances; the prices themselves are not."
                .to_string(),
        );
    }

    let invalidation_summary = format!(
        "A {} through {:.4} ends the plan. That level was chosen as {}, not as a round number or a fixed percentage.",
        if bias == Bias::Long { "close below" } else { "close above" },
        stop.price,
        stop.basis
    );

    let mut against = against_from(&observations, score);
    if let (Some(first), Some(best)) = (reward_risk, best_reward_risk) {
        if first < MIN_REWARD_RISK && best >= MIN_REWARD_RISK {
            against.push(format!(
                "The first obstacle above the entry is only {first:.2}:1 away. The plan clears its risk gate on the {best:.2}:1 target beyond it, which means the trade depends on getting through that level rather than merely reaching it."
            ));
        }
    }

    TradePlan {
        bias: final_bias,
        conviction,
        score,
        sources_agreeing: agreeing,
        sources_disagreeing: disagreeing,
        reasoning,
        against,
        observations,
        entry: Some(entry),
        stop: Some(stop),
        targets,
        reward_risk,
        best_reward_risk,
        sizing: Some(sizing),
        checks,
        invalidation_summary,
        caveats,
    }
}

// ---------------------------------------------------------------------------
// Observations
// ---------------------------------------------------------------------------

fn observe_chart_patterns(patterns: &[ChartPattern], into: &mut Vec<Observation>) {
    for pattern in patterns.iter().take(5) {
        let direction_weight = match pattern.direction.as_str() {
            "bullish" => 1.0,
            "bearish" => -1.0,
            _ => 0.0,
        };
        if direction_weight == 0.0 {
            into.push(Observation {
                source: "chart_pattern".into(),
                detail: pattern.kind.clone(),
                direction: "neutral".into(),
                weight: 0.0,
                note: format!(
                    "{} is a two-sided shape: it says where the decision will happen, not which way.",
                    pattern.label
                ),
            });
            continue;
        }
        // A confirmed shape has already done the thing it predicted, so it
        // counts for more than one that has not; an invalidated one counts
        // against its own direction rather than being silently dropped.
        let status_weight = match pattern.status {
            PatternStatus::Confirmed => 2.4,
            PatternStatus::Forming => 1.4,
            PatternStatus::Invalidated => -1.2,
        };
        // A cleaner fit earns more. `fit_error_pct` is already relative to the
        // pattern's own height, so this comparison is scale-free.
        let quality = (1.0 - (pattern.fit_error_pct / 100.0).clamp(0.0, 1.0)).max(0.25);
        let weight = direction_weight * status_weight * quality;
        into.push(Observation {
            source: "chart_pattern".into(),
            detail: pattern.kind.clone(),
            direction: pattern.direction.clone(),
            weight,
            note: format!(
                "{} ({}), fit error {:.0}% of its own height.",
                pattern.label,
                pattern.status.as_str(),
                pattern.fit_error_pct
            ),
        });
    }
}

fn observe_structure(structure: &MarketStructure, into: &mut Vec<Observation>) {
    let weight = match structure.trend.as_str() {
        "uptrend" => 1.8,
        "downtrend" => -1.8,
        _ => 0.0,
    };
    into.push(Observation {
        source: "structure".into(),
        detail: structure.trend.clone(),
        direction: direction_of(weight),
        weight,
        note: if structure.swing_sequence.is_empty() {
            structure.summary.clone()
        } else {
            format!("Swing sequence {} — {}", structure.swing_sequence, structure.summary)
        },
    });

    // Where price sits in the window is a fact about position, not direction,
    // so it carries much less weight than the swing structure does.
    let position_weight = (structure.range_position_pct - 50.0) / 50.0 * 0.7;
    into.push(Observation {
        source: "range_position".into(),
        detail: format!("{:.0}%", structure.range_position_pct),
        direction: direction_of(position_weight),
        weight: position_weight,
        note: format!(
            "The last close sits {:.0}% up the window's range.",
            structure.range_position_pct
        ),
    });
}

fn observe_candles(report: &PatternReport, into: &mut Vec<Observation>) {
    for candle in report.candlesticks.iter().filter(|candle| candle.bars_ago <= 2).take(4) {
        let direction_weight = match candle.direction.as_str() {
            "bullish" => 1.0,
            "bearish" => -1.0,
            _ => 0.0,
        };
        if direction_weight == 0.0 {
            continue;
        }
        // Recency and context both matter, and a formation without its context
        // is worth a fraction of one with it — that is the whole difference
        // between a hammer and a bar with a long lower wick.
        let recency = 1.0 - candle.bars_ago as f64 * 0.25;
        let context = if candle.context_confirms { 1.0 } else { 0.3 };
        into.push(Observation {
            source: "candlestick".into(),
            detail: candle.kind.clone(),
            direction: candle.direction.clone(),
            weight: direction_weight * 0.9 * recency * context,
            note: format!("{} {} bar(s) ago. {}", candle.label, candle.bars_ago, candle.context_note),
        });
    }
}

fn observe_levels(levels: &[Level], last_close: f64, noise: f64, into: &mut Vec<Observation>) {
    if noise <= 0.0 {
        return;
    }
    // Only levels within a few bars' worth of movement are live; the rest are
    // context, and counting them would let a distant level outvote the tape.
    let reach = noise * 3.0;
    for level in levels.iter().filter(|level| (level.price - last_close).abs() <= reach) {
        let above = level.price > last_close;
        let strength = (level.strength / 100.0).clamp(0.0, 1.0);
        // Approaching resistance is a headwind; sitting on support is a floor.
        let weight = if above { -0.8 * strength } else { 0.8 * strength };
        into.push(Observation {
            source: "level_proximity".into(),
            detail: level.role.clone(),
            direction: direction_of(weight),
            weight,
            note: format!(
                "{} at {:.4} with {} touches sits within {:.1} bar-ranges of price.",
                level.role,
                level.price,
                level.touches,
                (level.price - last_close).abs() / noise
            ),
        });
    }
}

fn observe_trendlines(trendlines: &[Trendline], into: &mut Vec<Observation>) {
    for line in trendlines {
        let weight = match (line.role.as_str(), line.broken) {
            ("resistance", true) => 1.3,
            ("support", true) => -1.3,
            ("resistance", false) => -0.4,
            ("support", false) => 0.4,
            _ => 0.0,
        };
        into.push(Observation {
            source: "trendline".into(),
            detail: format!("{}{}", line.role, if line.broken { "_broken" } else { "_intact" }),
            direction: direction_of(weight),
            weight,
            note: format!(
                "A {} line fitted through {} swings sits at {:.4}; price has {} it.",
                line.role,
                line.touches,
                line.value_at_last_bar,
                if line.broken { "closed through" } else { "not broken" }
            ),
        });
    }
}

/// Read the scanner's metrics, using **only** those it marked as valid.
///
/// `MetricReading::unavailable_reason` is set for every scale-dependent metric
/// on an uncalibrated series. Consulting one anyway would smuggle a price
/// assumption into the plan through the back door, which is the exact failure
/// the calibration rule exists to prevent.
fn observe_metrics(metrics: &[MetricReading], into: &mut Vec<Observation>) {
    for metric in metrics {
        let Some(value) = metric.value else { continue };
        if metric.unavailable_reason.is_some() {
            continue;
        }
        let key = metric.key.as_str();
        if key.starts_with("rsi") {
            // Extremes only. An RSI of 55 is not evidence of anything.
            let weight = match value {
                v if v <= 30.0 => 1.1,
                v if v <= 40.0 => 0.5,
                v if v >= 70.0 => -1.1,
                v if v >= 60.0 => -0.5,
                _ => 0.0,
            };
            if weight != 0.0 {
                into.push(Observation {
                    source: "rsi".into(),
                    detail: format!("{value:.0}"),
                    direction: direction_of(weight),
                    weight,
                    note: format!(
                        "RSI is {value:.0}. This is a mean-reversion reading, and in a trending market it points the wrong way for long stretches."
                    ),
                });
            }
        } else if key.starts_with("bollinger_position") {
            let weight = match value {
                v if v <= 0.0 => 0.8,
                v if v >= 100.0 => -0.8,
                _ => 0.0,
            };
            if weight != 0.0 {
                into.push(Observation {
                    source: "bollinger".into(),
                    detail: format!("{value:.0}"),
                    direction: direction_of(weight),
                    weight,
                    note: format!("Price is outside the Bollinger channel at position {value:.0}."),
                });
            }
        } else if key.starts_with("adx") {
            // ADX has no direction. It is used only to say whether the
            // trend-following observations deserve their weight.
            into.push(Observation {
                source: "adx".into(),
                detail: format!("{value:.0}"),
                direction: "neutral".into(),
                weight: 0.0,
                note: if value >= 25.0 {
                    format!("ADX is {value:.0}: there is a trend to follow, whichever way it runs.")
                } else {
                    format!("ADX is {value:.0}: no trend strength, so breakout structures fail more often here than they hold.")
                },
            });
        } else if key.starts_with("volume_ratio") {
            let weight = if value >= 1.5 { 0.5 } else if value <= 0.6 { -0.3 } else { 0.0 };
            if weight != 0.0 {
                into.push(Observation {
                    source: "volume".into(),
                    detail: format!("{value:.2}×"),
                    direction: "neutral".into(),
                    // Volume confirms whatever is happening; it does not have
                    // a direction of its own, so it is recorded with zero
                    // weight and a note rather than a vote.
                    weight: 0.0,
                    note: format!(
                        "The latest bar traded {value:.2}× its recent average volume, which {} whatever move is in progress.",
                        if value >= 1.5 { "supports" } else { "undercuts" }
                    ),
                });
            }
        }
    }
}

fn direction_of(weight: f64) -> String {
    if weight > 0.0 {
        "bullish".into()
    } else if weight < 0.0 {
        "bearish".into()
    } else {
        "neutral".into()
    }
}

// ---------------------------------------------------------------------------
// Structure selection
// ---------------------------------------------------------------------------

/// The pattern the plan will actually be built on: the one that agrees with
/// the bias, is not already invalidated, defines a stop, and ends latest.
fn pick_anchor(patterns: &[ChartPattern], bias: Bias) -> Option<ChartPattern> {
    let wanted = match bias {
        Bias::Long => "bullish",
        Bias::Short => "bearish",
        Bias::StandAside => return None,
    };
    patterns
        .iter()
        .filter(|pattern| pattern.status != PatternStatus::Invalidated)
        .filter(|pattern| pattern.direction == wanted || pattern.direction == "neutral")
        .filter(|pattern| (pattern.trigger_price - pattern.invalidation_price).abs() > 0.0)
        // Directional shapes before two-sided ones, then the most recent, then
        // the cleanest.
        .max_by(|left, right| {
            (left.direction == wanted)
                .cmp(&(right.direction == wanted))
                .then(left.end_index.cmp(&right.end_index))
                .then(right.fit_error_pct.total_cmp(&left.fit_error_pct))
        })
        .cloned()
}

fn build_entry_and_stop(
    report: &PatternReport,
    bias: Bias,
    anchor: Option<&ChartPattern>,
    noise: f64,
    last_close: f64,
) -> (Option<EntryPlan>, Option<StopPlan>) {
    let long = bias == Bias::Long;

    // Preference order: the anchor pattern's own trigger, then the nearest
    // level in the direction of travel. Both are levels the chart actually
    // produced; neither is a round number.
    let (trigger, source) = match anchor {
        Some(pattern) => (pattern.trigger_price, format!("the {} trigger", pattern.label)),
        None => {
            let candidate = report
                .levels
                .iter()
                .filter(|level| if long { level.price > last_close } else { level.price < last_close })
                .min_by(|left, right| {
                    (left.price - last_close)
                        .abs()
                        .total_cmp(&(right.price - last_close).abs())
                })
                .map(|level| (level.price, format!("the nearest {} at {:.4}", level.role, level.price)));
            match candidate {
                Some(found) => found,
                None => return (None, None),
            }
        }
    };

    // What the trigger means depends on the shape. A triangle's trigger is a
    // level to break; a channel's is a boundary price is expected to come
    // back to. Reading both as breakouts turns "has not pulled back yet" into
    // "already broke out", which is how a plan ends up quoting an entry eight
    // points behind the market.
    let wants_breakout = anchor.map(|pattern| pattern.entry_style != "pullback").unwrap_or(true);
    let level_taken = if wants_breakout {
        if long { last_close > trigger } else { last_close < trigger }
    } else if long {
        last_close <= trigger
    } else {
        last_close >= trigger
    };

    let style = if level_taken {
        "at_market"
    } else if wants_breakout && (trigger - last_close).abs() <= noise * 1.5 {
        "breakout"
    } else {
        "pullback"
    };
    // An at-market entry is taken here and now, so every risk figure below is
    // computed from the last close rather than from the level that was passed.
    let reference_price = if style == "at_market" { last_close } else { trigger };

    let entry = EntryPlan {
        style: style.to_string(),
        trigger_price: trigger,
        reference_price,
        tolerance: noise * 0.5,
        note: match style {
            "at_market" if wants_breakout => format!(
                "Price has already closed through {trigger:.4} ({source}), so this is a continuation entry at {reference_price:.4} — a worse price and a wider stop than the break itself would have been."
            ),
            "at_market" => format!(
                "Price is already at or through {trigger:.4} ({source}); entry is {reference_price:.4}, the last close."
            ),
            "breakout" => format!(
                "Entry is a close through {trigger:.4} ({source}), currently within half a bar's range of price."
            ),
            _ => format!(
                "Price is {:.1} bar-ranges away from {trigger:.4} ({source}). This is a plan to act if it gets there, not a reason to act now.",
                (trigger - last_close).abs() / noise.max(f64::EPSILON)
            ),
        },
    };

    // The stop: the anchor's own invalidation if it is on the correct side,
    // otherwise the most recent swing beyond the entry, otherwise a noise
    // multiple. Each fallback is named in `basis` so the user knows which one
    // they got.
    let anchor_stop = anchor
        .map(|pattern| pattern.invalidation_price)
        .filter(|price| if long { *price < reference_price } else { *price > reference_price });

    let swing_stop = recent_swing_extreme(&report.pivots, long, reference_price);

    let (stop_price, basis) = match (anchor_stop, swing_stop) {
        (Some(pattern_stop), Some(swing)) => {
            // Take the wider of the two: a stop that is inside the structure
            // it is protecting gets hit by the structure working.
            if long {
                if pattern_stop <= swing {
                    (pattern_stop, "pattern_invalidation")
                } else {
                    (swing, "structure_low")
                }
            } else if pattern_stop >= swing {
                (pattern_stop, "pattern_invalidation")
            } else {
                (swing, "structure_high")
            }
        }
        (Some(pattern_stop), None) => (pattern_stop, "pattern_invalidation"),
        (None, Some(swing)) => (swing, if long { "structure_low" } else { "structure_high" }),
        (None, None) => {
            if noise <= 0.0 {
                return (Some(entry), None);
            }
            (
                if long { reference_price - noise * 1.5 } else { reference_price + noise * 1.5 },
                "noise_floor",
            )
        }
    };

    let distance = (reference_price - stop_price).abs();
    if distance <= 0.0 {
        return (Some(entry), None);
    }
    let noise_multiple = if noise > 0.0 { distance / noise } else { 0.0 };

    let stop = StopPlan {
        price: stop_price,
        basis: basis.to_string(),
        noise_multiple,
        note: format!(
            "Stop at {stop_price:.4}, chosen as {basis}. That is {noise_multiple:.2}× the median bar range from the entry{}.",
            if noise_multiple < MIN_NOISE_MULTIPLE {
                " — inside the chart's ordinary noise, which is why this plan does not pass its risk checks"
            } else {
                ""
            }
        ),
    };

    (Some(entry), Some(stop))
}

/// The most recent confirmed swing beyond the entry — "below the last swing
/// low" for a long, and the mirror for a short.
///
/// It is deliberately the *last* qualifying pivot rather than the extreme of a
/// slice of bars. In a staircase trend the low of the last third of the window
/// is several legs back, and a stop placed there turns a 2:1 structure into a
/// 0.5:1 one for no reason anybody would recognise as risk management.
fn recent_swing_extreme(pivots: &[Pivot], long: bool, reference_price: f64) -> Option<f64> {
    let wanted = if long { PivotKind::Low } else { PivotKind::High };
    pivots
        .iter()
        .rev()
        .find(|pivot| {
            pivot.kind == wanted
                && pivot.price.is_finite()
                && if long { pivot.price < reference_price } else { pivot.price > reference_price }
        })
        .map(|pivot| pivot.price)
}

fn build_targets(
    report: &PatternReport,
    bias: Bias,
    entry: f64,
    stop: f64,
    anchor: Option<&ChartPattern>,
) -> Vec<Target> {
    let long = bias == Bias::Long;
    let risk = (entry - stop).abs();
    let mut targets: Vec<Target> = Vec::new();

    if let Some(pattern) = anchor {
        if let Some(measured) = pattern.measured_target {
            let correct_side = if long { measured > entry } else { measured < entry };
            if correct_side {
                targets.push(Target {
                    price: measured,
                    basis: "measured_move".into(),
                    reward_risk: (risk > 0.0).then(|| (measured - entry).abs() / risk),
                    note: format!(
                        "The {}'s measured move projects {:.4}, which is the pattern's own height applied from the trigger — a convention, not a forecast.",
                        pattern.label, measured
                    ),
                });
            }
        }
    }

    // The next level in the way is where a move actually tends to stall, so it
    // is a target in its own right even when a measured move exists.
    let opposing = report
        .levels
        .iter()
        .filter(|level| if long { level.price > entry } else { level.price < entry })
        .min_by(|left, right| (left.price - entry).abs().total_cmp(&(right.price - entry).abs()));
    if let Some(level) = opposing {
        targets.push(Target {
            price: level.price,
            basis: "opposing_level".into(),
            reward_risk: (risk > 0.0).then(|| (level.price - entry).abs() / risk),
            note: format!(
                "The next level in the way is {:.4}, touched {} times. Price stalls at levels more reliably than it reaches projections.",
                level.price, level.touches
            ),
        });
    }

    targets.sort_by(|left, right| {
        (left.price - entry).abs().total_cmp(&(right.price - entry).abs())
    });
    targets.dedup_by(|left, right| (left.price - right.price).abs() < f64::EPSILON);
    targets.truncate(3);
    targets
}

fn build_sizing(entry: &EntryPlan, stop: &StopPlan, absolute_prices: bool, inputs: PlanInputs) -> SizingGuide {
    let risk_per_unit = (entry.reference_price - stop.price).abs();
    let fraction = inputs.risk_fraction.clamp(0.0001, 0.25);
    let example = if absolute_prices && risk_per_unit > 0.0 {
        let equity = inputs.account_equity.unwrap_or(10_000.0);
        Some(format!(
            "At {:.0}% of {:.0}, that is {:.0} at risk, so {:.6} units.",
            fraction * 100.0,
            equity,
            equity * fraction,
            equity * fraction / risk_per_unit
        ))
    } else {
        None
    };

    SizingGuide {
        risk_per_unit,
        risk_per_unit_is_currency: absolute_prices,
        formula: "units = account_equity × risk_fraction ÷ |entry − stop|".to_string(),
        example,
        note: if absolute_prices {
            "Size from the stop distance, not from a fixed notional: the position that risks a fixed fraction of the account is the one whose size changes when the stop does.".to_string()
        } else {
            "This reading has no price scale, so the distance between entry and stop is in panel units and cannot be turned into a position size. Enter the chart's high and low to make this computable.".to_string()
        },
    }
}

// ---------------------------------------------------------------------------
// The case against
// ---------------------------------------------------------------------------

/// Assemble the disconfirming case: every observation that voted against the
/// net direction, plus the standing objections that apply to all chart
/// reading.
fn against_from(observations: &[Observation], score: f64) -> Vec<String> {
    let mut against: Vec<String> = observations
        .iter()
        .filter(|observation| observation.weight != 0.0)
        .filter(|observation| score == 0.0 || observation.weight.signum() != score.signum())
        .map(|observation| observation.note.clone())
        .collect();

    for observation in observations.iter().filter(|observation| observation.weight == 0.0) {
        // Zero-weight observations are the ones that qualify rather than vote —
        // ADX, volume, two-sided shapes. They belong in the counter-case
        // because that is where a reader is least likely to skip them.
        against.push(observation.note.clone());
    }

    against.push(
        "Every pattern above was selected because it fits, on the same data it was selected from. That is in-sample selection, and it is the mechanism by which chart reading produces confident, wrong answers.".to_string(),
    );
    against.push(
        "None of these shapes has been walk-forward validated on this instrument. The platform's own research has rejected more indicator configurations than it has accepted.".to_string(),
    );
    against.dedup();
    against
}

fn base_caveats(absolute_prices: bool) -> Vec<String> {
    let mut caveats = vec![
        "This is a reading of one chart, not a signal, a recommendation or a forecast.".to_string(),
        "The plan is deterministic: the same bars always produce the same plan, and every weight behind it is listed in `observations`.".to_string(),
    ];
    if !absolute_prices {
        caveats.push("No price scale was established, so all prices below are panel units.".to_string());
    }
    caveats
}

fn median_bar_range(bars: &[Bar]) -> f64 {
    let mut ranges: Vec<f64> = bars
        .iter()
        .map(|bar| bar.range())
        .filter(|value| value.is_finite() && *value > 0.0)
        .collect();
    if ranges.is_empty() {
        return 0.0;
    }
    ranges.sort_by(f64::total_cmp);
    percentile(&ranges, 50.0)
}

fn stand_aside(
    observations: Vec<Observation>,
    checks: Vec<PlanCheck>,
    reasoning: Vec<String>,
    absolute_prices: bool,
) -> TradePlan {
    TradePlan {
        bias: Bias::StandAside,
        conviction: Conviction::Thin,
        score: 0.0,
        sources_agreeing: 0,
        sources_disagreeing: 0,
        observations,
        entry: None,
        stop: None,
        targets: Vec::new(),
        reward_risk: None,
        best_reward_risk: None,
        sizing: None,
        checks,
        reasoning,
        against: vec!["There is nothing to argue against — no plan was produced.".to_string()],
        invalidation_summary: "There is no position to invalidate.".to_string(),
        caveats: base_caveats(absolute_prices),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trading::patterns::{self, Bar};

    fn series(closes: &[f64]) -> Vec<Bar> {
        let mut bars = Vec::new();
        let mut previous = closes[0];
        for (index, close) in closes.iter().copied().enumerate() {
            bars.push(Bar {
                index,
                open: previous,
                high: previous.max(close) + 0.35,
                low: previous.min(close) - 0.35,
                close,
                volume: 100.0,
            });
            previous = close;
        }
        bars
    }

    fn leg(from: f64, to: f64, steps: usize) -> Vec<f64> {
        (1..=steps).map(|step| from + (to - from) * step as f64 / steps as f64).collect()
    }

    /// A staircase uptrend that finishes on an advance rather than mid-pullback,
    /// which is the state in which a long plan is actually actionable.
    fn staircase_uptrend() -> Vec<f64> {
        let mut closes = vec![100.0];
        for step in 0..6 {
            let base = 100.0 + step as f64 * 8.0;
            closes.extend(leg(base, base + 12.0, 6));
            closes.extend(leg(base + 12.0, base + 8.0, 4));
        }
        closes.extend(leg(148.0, 162.0, 7));
        closes
    }

    #[test]
    fn a_clean_uptrend_produces_a_long_plan_with_a_stop_and_a_target() {
        let bars = series(&staircase_uptrend());
        let report = patterns::analyze(&bars, true);
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        assert_eq!(plan.bias, Bias::Long, "score {} checks {:?}", plan.score, plan.checks);
        let stop = plan.stop.as_ref().expect("stop");
        let entry = plan.entry.as_ref().expect("entry");
        assert!(stop.price < entry.trigger_price);
        assert!(!plan.targets.is_empty());
        assert!(plan.sizing.as_ref().expect("sizing").risk_per_unit_is_currency);
    }


    /// A market that has run well past a breakout level must be priced at the
    /// market, not at the level it left behind. Quoting the stale trigger
    /// makes the reward-to-risk arithmetic describe a fill nobody can get.
    #[test]
    fn an_at_market_entry_is_priced_at_the_last_close_not_the_stale_trigger() {
        let mut closes = leg(100.0, 118.0, 20);
        closes.extend(leg(118.0, 101.0, 12));
        closes.extend(leg(101.0, 119.0, 12));
        // Run hard through the double-top neckline and keep going.
        closes.extend(leg(119.0, 96.0, 10));
        closes.extend(leg(96.0, 70.0, 14));
        let bars = series(&closes);
        let report = patterns::analyze(&bars, true);
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        if let Some(entry) = plan.entry.as_ref().filter(|entry| entry.style == "at_market") {
            let last_close = bars[bars.len() - 1].close;
            assert!(
                (entry.reference_price - last_close).abs() < 1e-9,
                "at-market entry priced at {} while the last close is {last_close}",
                entry.reference_price
            );
        }
    }

    /// The stop belongs below the *last* swing, not below the lowest bar in a
    /// third of the window — in a staircase trend those are legs apart.
    #[test]
    fn the_stop_uses_the_most_recent_swing_not_the_window_extreme() {
        let bars = series(&staircase_uptrend());
        let report = patterns::analyze(&bars, true);
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        let stop = plan.stop.as_ref().expect("stop");
        let window_low = bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
        assert!(
            stop.price > window_low,
            "stop {} fell all the way back to the window low {window_low}",
            stop.price
        );
        assert!(stop.noise_multiple >= MIN_NOISE_MULTIPLE);
    }

    /// A channel's trigger is a level to buy back at, not a level to break.
    /// Reading it as a breakout reports a position that was never opened.
    #[test]
    fn a_pullback_trigger_is_not_reported_as_a_completed_breakout() {
        let bars = series(&staircase_uptrend());
        let report = patterns::analyze(&bars, true);
        let channel = report
            .chart_patterns
            .iter()
            .find(|pattern| pattern.kind == "channel_up")
            .expect("rising channel");
        assert_eq!(channel.entry_style, "pullback");
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        let entry = plan.entry.as_ref().expect("entry");
        assert_eq!(entry.style, "pullback");
        assert!(entry.reference_price < bars[bars.len() - 1].close);
    }

    #[test]
    fn the_case_against_is_never_empty_even_on_a_confident_plan() {
        let bars = series(&staircase_uptrend());
        let report = patterns::analyze(&bars, true);
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        assert!(!plan.against.is_empty());
        assert!(plan.against.iter().any(|line| line.contains("in-sample")));
    }

    #[test]
    fn a_directionless_chop_stands_aside() {
        let closes: Vec<f64> = (0..90)
            .map(|step| 100.0 + ((step % 6) as f64 - 2.5) * 0.4)
            .collect();
        let bars = series(&closes);
        let report = patterns::analyze(&bars, true);
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        assert_eq!(plan.bias, Bias::StandAside);
        assert!(plan.entry.is_none() || plan.targets.is_empty());
    }

    #[test]
    fn an_uncalibrated_plan_refuses_to_quote_a_position_size() {
        let bars = series(&staircase_uptrend());
        let report = patterns::analyze(&bars, false);
        let plan = build_plan(&bars, &report, &[], PlanInputs::default());
        let sizing = plan.sizing.expect("sizing is still described");
        assert!(!sizing.risk_per_unit_is_currency);
        assert!(sizing.example.is_none());
        assert!(sizing.note.contains("panel units"));
    }

    /// The plan must not change when the price scale does — the same
    /// invariance the pattern layer guarantees, carried through the layer
    /// above it. Weights and ratios are unitless; only the quoted prices move.
    #[test]
    fn the_plan_is_the_same_plan_under_an_affine_map() {
        let original = series(&staircase_uptrend());
        let transformed: Vec<Bar> = original
            .iter()
            .map(|bar| Bar {
                index: bar.index,
                open: 2_000.0 + bar.open * 19.0,
                high: 2_000.0 + bar.high * 19.0,
                low: 2_000.0 + bar.low * 19.0,
                close: 2_000.0 + bar.close * 19.0,
                volume: bar.volume,
            })
            .collect();

        let left = build_plan(&original, &patterns::analyze(&original, true), &[], PlanInputs::default());
        let right = build_plan(&transformed, &patterns::analyze(&transformed, true), &[], PlanInputs::default());

        assert_eq!(left.bias, right.bias);
        assert_eq!(left.conviction, right.conviction);
        assert!((left.score - right.score).abs() < 1e-6, "{} vs {}", left.score, right.score);
        for (a, b) in [
            (left.reward_risk, right.reward_risk),
            (left.best_reward_risk, right.best_reward_risk),
        ] {
            match (a, b) {
                (Some(a), Some(b)) => assert!((a - b).abs() < 1e-6, "reward/risk moved: {a} vs {b}"),
                (None, None) => {}
                other => panic!("reward/risk availability changed: {other:?}"),
            }
        }
        assert_eq!(
            left.stop.as_ref().map(|stop| stop.basis.clone()),
            right.stop.as_ref().map(|stop| stop.basis.clone())
        );
    }

    #[test]
    fn scale_dependent_metrics_are_ignored_when_the_scanner_marked_them_unavailable() {
        let bars = series(&leg(100.0, 140.0, 60));
        let report = patterns::analyze(&bars, false);
        let metrics = vec![MetricReading {
            key: "rsi_14".into(),
            value: Some(12.0),
            affine_invariant: false,
            unavailable_reason: Some("no price scale".into()),
        }];
        let plan = build_plan(&bars, &report, &metrics, PlanInputs::default());
        assert!(
            !plan.observations.iter().any(|observation| observation.source == "rsi"),
            "an unavailable metric was voted on anyway"
        );
    }

    #[test]
    fn an_empty_series_produces_a_stand_aside_rather_than_a_panic() {
        let report = patterns::analyze(&[], true);
        let plan = build_plan(&[], &report, &[], PlanInputs::default());
        assert_eq!(plan.bias, Bias::StandAside);
        assert!(plan.checks.iter().any(|check| check.key == "bars_present"));
    }
}
