//! The glossary behind every label the reader can print.
//!
//! Competing chart readers ship an "educational mode" that explains what a
//! pattern is supposed to mean. This one explains three more things, because
//! they are the ones that decide whether a reader is helped or misled:
//!
//! * **How this platform measures it.** A "double top" is a name until you say
//!   what tolerance made two highs count as the same high. Ours is stated, and
//!   it is the same sentence in the docs, the API and the app.
//! * **What it does not mean.** Every entry carries the claim it is most often
//!   mistaken for.
//! * **How it usually fails.** The failure mode is the part a beginner cannot
//!   supply for themselves and the part that costs money.
//!
//! The table is static and exhaustive over the keys the detectors can emit,
//! which is enforced by `every_emitted_key_has_an_entry` — a label with no
//! explanation is a worse outcome than no label.

use serde::{Deserialize, Serialize};

/// One glossary entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// The key the detectors emit, e.g. `head_and_shoulders`.
    pub key: &'static str,
    /// `chart_pattern`, `candlestick`, `metric`, `level`, `plan`.
    pub category: &'static str,
    pub title: &'static str,
    /// One sentence: what the shape or number is.
    pub what_it_is: &'static str,
    /// How this platform measures it, in the terms actually used in code.
    pub how_measured: &'static str,
    /// The claim it is most often mistaken for.
    pub what_it_is_not: &'static str,
    /// The way it usually goes wrong in practice.
    pub failure_mode: &'static str,
}

/// Everything the reader can label, with its explanation.
pub const GLOSSARY: &[Entry] = &[
    // -- chart patterns ----------------------------------------------------
    Entry {
        key: "head_and_shoulders",
        category: "chart_pattern",
        title: "Head and Shoulders",
        what_it_is: "Three swing highs where the middle one is the highest and the two outer ones are roughly level, with a 'neckline' drawn through the two intervening lows.",
        how_measured: "The head must clear both shoulders by at least 12% of the pattern's height, the shoulders must agree with each other to within 28% of it, and the neckline may not drift by more than 1.2 times the height across the shape. Every threshold is a fraction of the pattern's own height, so the detection does not depend on the price scale.",
        what_it_is_not: "It is not a probability that price will fall. It is a description of three swings that have already printed.",
        failure_mode: "The neckline break fails and price returns into the pattern. Because the classical stop is above the head, that failure is expensive relative to the measured move it was chasing.",
    },
    Entry {
        key: "inverse_head_and_shoulders",
        category: "chart_pattern",
        title: "Inverse Head and Shoulders",
        what_it_is: "The mirror image: three swing lows with the middle one lowest, and a neckline through the two intervening highs.",
        how_measured: "Identical thresholds to the upright version, applied to lows instead of highs.",
        what_it_is_not: "Not a bottom. It is a shape that has completed, in a market that may go on making lower shapes.",
        failure_mode: "In a downtrend the right shoulder keeps extending, and what looked like a base becomes a continuation.",
    },
    Entry {
        key: "double_top",
        category: "chart_pattern",
        title: "Double Top",
        what_it_is: "Two swing highs at roughly the same price, separated by a meaningful pullback.",
        how_measured: "The two highs must agree to within 22% of the pattern's depth, the intervening low must be at least 12% of the window's range below them, and they must be at least five bars apart.",
        what_it_is_not: "Not a ceiling. Levels are broken routinely; a double top says two attempts failed, not that a third will.",
        failure_mode: "The third attempt succeeds. Double tops that fail tend to fail hard, because the stops sitting above them are the fuel.",
    },
    Entry {
        key: "double_bottom",
        category: "chart_pattern",
        title: "Double Bottom",
        what_it_is: "Two swing lows at roughly the same price, separated by a meaningful bounce.",
        how_measured: "The mirror of the double top, with the same tolerances.",
        what_it_is_not: "Not proof that buyers are present. It is proof that selling stopped twice at a similar price.",
        failure_mode: "A third leg down through both lows, which is the most common single failure in this family.",
    },
    Entry {
        key: "triple_top",
        category: "chart_pattern",
        title: "Triple Top",
        what_it_is: "Three swing highs at roughly the same price.",
        how_measured: "As the double top, over three consecutive same-kind pivots. A triple supersedes the double contained inside it, so only the wider shape is reported.",
        what_it_is_not: "Not three times the evidence of a double top. It is one shape with more anchors, and more anchors also means more ways to have selected it after the fact.",
        failure_mode: "Long ranges produce triple tops constantly; most of them are simply the top of a range that later breaks upward.",
    },
    Entry {
        key: "triple_bottom",
        category: "chart_pattern",
        title: "Triple Bottom",
        what_it_is: "Three swing lows at roughly the same price.",
        how_measured: "The mirror of the triple top.",
        what_it_is_not: "Not a floor.",
        failure_mode: "The same as the triple top: it is usually a range edge, and range edges break.",
    },
    Entry {
        key: "ascending_triangle",
        category: "chart_pattern",
        title: "Ascending Triangle",
        what_it_is: "A flat upper boundary with rising lows underneath it.",
        how_measured: "A line fitted through the recent swing highs must be flat — slope under 0.35% of the window's range per bar — while the line through the lows rises, and the two must have narrowed by at least 25% across the shape.",
        what_it_is_not: "Not inherently bullish because it 'looks' bullish. The bias comes from the break, and the break can go either way.",
        failure_mode: "Price leaves the apex without a decisive break, and the boundaries stop meaning anything.",
    },
    Entry {
        key: "descending_triangle",
        category: "chart_pattern",
        title: "Descending Triangle",
        what_it_is: "A flat lower boundary with falling highs above it.",
        how_measured: "The mirror of the ascending triangle.",
        what_it_is_not: "Not a guarantee the floor gives way.",
        failure_mode: "A false break below the flat edge that reverses immediately — the classic stop-run.",
    },
    Entry {
        key: "symmetrical_triangle",
        category: "chart_pattern",
        title: "Symmetrical Triangle",
        what_it_is: "Falling highs and rising lows converging on an apex.",
        how_measured: "Both fitted boundaries must slope towards each other and the shape must have narrowed by at least 25%.",
        what_it_is_not: "Not a directional pattern. It is reported with a neutral bias, and the trigger shown is simply the nearer boundary.",
        failure_mode: "Two false breaks in opposite directions before the real one, which is why entering inside the shape is expensive.",
    },
    Entry {
        key: "rising_wedge",
        category: "chart_pattern",
        title: "Rising Wedge",
        what_it_is: "Both boundaries rising, but converging — each advance is smaller than the last.",
        how_measured: "Both fitted lines must slope up and the shape must have narrowed by at least 25%. The narrowing is what separates a wedge from a channel.",
        what_it_is_not: "Not a downtrend. Price is still rising throughout; the shape is about the loss of momentum, not the direction.",
        failure_mode: "Wedges can rise for a very long time. Fading one early is a slow, expensive way to be right eventually.",
    },
    Entry {
        key: "falling_wedge",
        category: "chart_pattern",
        title: "Falling Wedge",
        what_it_is: "Both boundaries falling and converging.",
        how_measured: "The mirror of the rising wedge.",
        what_it_is_not: "Not a bottom signal on its own.",
        failure_mode: "In a strong downtrend the wedge simply resolves lower and the convergence turns out to have been a pause.",
    },
    Entry {
        key: "bull_flag",
        category: "chart_pattern",
        title: "Bull Flag",
        what_it_is: "A sharp advance (the pole) followed by a shallow, orderly pullback (the flag).",
        how_measured: "The pole must cover at least 30% of the window's range; the flag must retrace no more than 62% of it and stay inside a band no taller than 55% of the pole.",
        what_it_is_not: "Not a continuation guarantee. It is a description of a pause.",
        failure_mode: "The 'flag' keeps going and becomes a reversal. The 62% retracement limit is the line between the two, and it is a convention, not a law.",
    },
    Entry {
        key: "bear_flag",
        category: "chart_pattern",
        title: "Bear Flag",
        what_it_is: "A sharp decline followed by a shallow drift upward.",
        how_measured: "The mirror of the bull flag.",
        what_it_is_not: "Not a reason to short into a bounce without a level.",
        failure_mode: "Bear flags in oversold conditions resolve upward more often than the shape suggests.",
    },
    Entry {
        key: "bull_pennant",
        category: "chart_pattern",
        title: "Bull Pennant",
        what_it_is: "A bull flag whose consolidation converges rather than drifting between parallel bounds.",
        how_measured: "Same as the bull flag, plus the second half of the consolidation must be under 70% as tall as the first.",
        what_it_is_not: "Not materially different from a flag in outcome; the distinction is descriptive.",
        failure_mode: "The same as the flag's, with the added problem that a converging consolidation gives a very tight stop that is easy to hit.",
    },
    Entry {
        key: "bear_pennant",
        category: "chart_pattern",
        title: "Bear Pennant",
        what_it_is: "A bear flag whose consolidation converges.",
        how_measured: "The mirror of the bull pennant.",
        what_it_is_not: "Not a distinct edge from a bear flag.",
        failure_mode: "As the bear flag.",
    },
    Entry {
        key: "rectangle",
        category: "chart_pattern",
        title: "Rectangle / Range",
        what_it_is: "Repeated turns at a flat top and a flat bottom.",
        how_measured: "The recent swing highs must agree to within 22% of the range's height, and likewise the lows; the band must be at least 10% of the window's range tall.",
        what_it_is_not: "Not a directional call at all. It says where the decision will be made.",
        failure_mode: "Trading the edges works until the range breaks, and the break is usually the largest single move in the whole structure.",
    },
    Entry {
        key: "channel_up",
        category: "chart_pattern",
        title: "Rising Channel",
        what_it_is: "Swing highs and swing lows advancing at roughly the same rate, between parallel boundaries.",
        how_measured: "The two fitted slopes must share a sign, each exceed 0.4% of the window's range per bar, and differ from each other by no more than 55%. The trigger is the lower edge — this is a pullback shape, not a breakout one.",
        what_it_is_not: "Not a promise that the next touch of the lower edge holds.",
        failure_mode: "Channels break at the point they look most reliable, because that is when the most stops are resting just outside them.",
    },
    Entry {
        key: "channel_down",
        category: "chart_pattern",
        title: "Falling Channel",
        what_it_is: "The mirror of the rising channel.",
        how_measured: "The same slope agreement test, applied to a falling structure. The trigger is the upper edge.",
        what_it_is_not: "Not a short signal at every touch.",
        failure_mode: "As the rising channel.",
    },
    Entry {
        key: "rounding_bottom",
        category: "chart_pattern",
        title: "Rounding Bottom (Saucer)",
        what_it_is: "A gradual turn, where closes follow a curve rather than reversing at a point.",
        how_measured: "A quadratic fitted to the closes must explain at least 12 percentage points more of their variation than a straight line does, the turn must fall inside the window, and the shape must span at least 20% of the window's range.",
        what_it_is_not: "Not simply 'a curved-looking chart'. Every trend fits a wide parabola, which is why the comparison against the straight-line fit is the actual test.",
        failure_mode: "Saucers take a long time and are easy to see only after they have finished.",
    },
    Entry {
        key: "rounding_top",
        category: "chart_pattern",
        title: "Rounding Top",
        what_it_is: "The mirror of the rounding bottom.",
        how_measured: "The same quadratic test with the opposite curvature.",
        what_it_is_not: "Not a distribution signal on its own.",
        failure_mode: "As the rounding bottom.",
    },
    Entry {
        key: "cup_and_handle",
        category: "chart_pattern",
        title: "Cup and Handle",
        what_it_is: "A rounded base, then a short shallow drift down from the rim before the break.",
        how_measured: "A rounding bottom of at least 24 bars, followed by a 6-to-20 bar handle that retraces no more than 45% of the cup's depth.",
        what_it_is_not: "Not a pattern with a fixed timescale; the handle length is a range here rather than a rule.",
        failure_mode: "A handle that retraces more than about half the cup is not a handle — it is the start of a second leg down.",
    },
    Entry {
        key: "broadening_formation",
        category: "chart_pattern",
        title: "Broadening Formation (Megaphone)",
        what_it_is: "Each swing wider than the last: the boundaries diverge.",
        how_measured: "The upper fitted line must rise, the lower must fall, and the shape must have widened by at least 35%.",
        what_it_is_not: "Not directional, and it carries no measured move — the reader reports none rather than inventing one.",
        failure_mode: "This is the structure in which stops placed inside the pattern fail most reliably, because expanding range is precisely what the shape describes.",
    },
    // -- candlesticks ------------------------------------------------------
    Entry {
        key: "doji",
        category: "candlestick",
        title: "Doji",
        what_it_is: "A bar that closed essentially where it opened.",
        how_measured: "Body at most 8% of the bar's own range — a ratio, so it holds at any price scale.",
        what_it_is_not: "Not a reversal. It is an absence of resolution over one bar.",
        failure_mode: "Doji appear constantly in quiet markets, where they mean nothing at all.",
    },
    Entry {
        key: "dragonfly_doji",
        category: "candlestick",
        title: "Dragonfly Doji",
        what_it_is: "A doji whose entire range sits below the open and close.",
        how_measured: "Body at most 8% of range, lower wick at least 60% of it.",
        what_it_is_not: "Not a bottom.",
        failure_mode: "Without a preceding decline there is nothing for it to reverse, which the reader states on every detection.",
    },
    Entry {
        key: "gravestone_doji",
        category: "candlestick",
        title: "Gravestone Doji",
        what_it_is: "A doji whose entire range sits above the open and close.",
        how_measured: "Body at most 8% of range, upper wick at least 60% of it.",
        what_it_is_not: "Not a top.",
        failure_mode: "As the dragonfly, in reverse.",
    },
    Entry {
        key: "long_legged_doji",
        category: "candlestick",
        title: "Long-Legged Doji",
        what_it_is: "A doji with substantial wicks on both sides.",
        how_measured: "Body at most 8% of range with both wicks above 30% of it.",
        what_it_is_not: "Not a directional bar in any sense.",
        failure_mode: "Read as a reversal when it is a volatility event.",
    },
    Entry {
        key: "spinning_top",
        category: "candlestick",
        title: "Spinning Top",
        what_it_is: "A small body between two comparable wicks.",
        how_measured: "Body at most 30% of range with both wicks above 25% of it.",
        what_it_is_not: "Not a signal.",
        failure_mode: "Over-read. It is the most common bar shape in a chopping market.",
    },
    Entry {
        key: "marubozu_bullish",
        category: "candlestick",
        title: "Bullish Marubozu",
        what_it_is: "A bar that is essentially all body: opened at the low, closed at the high.",
        how_measured: "Body at least 92% of the bar's range, closing up.",
        what_it_is_not: "Not a continuation guarantee.",
        failure_mode: "The bar after a marubozu often gives most of it back, because the move already happened.",
    },
    Entry {
        key: "marubozu_bearish",
        category: "candlestick",
        title: "Bearish Marubozu",
        what_it_is: "The mirror: opened at the high, closed at the low.",
        how_measured: "Body at least 92% of range, closing down.",
        what_it_is_not: "Not a continuation guarantee.",
        failure_mode: "As above.",
    },
    Entry {
        key: "hammer",
        category: "candlestick",
        title: "Hammer",
        what_it_is: "A long lower wick with a small body near the high, after a decline.",
        how_measured: "Lower wick at least 60% of the bar's range, upper wick at most 12%, and the five bars before it must have fallen by at least a quarter of their own extent.",
        what_it_is_not: "Not the same bar as a hanging man. The shape is identical; the preceding swing is what distinguishes them, and the reader reports which one it found.",
        failure_mode: "A hammer inside a downtrend that continues is simply one bar where price bounced intraday.",
    },
    Entry {
        key: "hanging_man",
        category: "candlestick",
        title: "Hanging Man",
        what_it_is: "The hammer's shape, printed after an advance instead of a decline.",
        how_measured: "Same wick ratios; the preceding five bars must have risen.",
        what_it_is_not: "Not a reversal by itself.",
        failure_mode: "Extremely common in strong uptrends, where it means nothing.",
    },
    Entry {
        key: "inverted_hammer",
        category: "candlestick",
        title: "Inverted Hammer",
        what_it_is: "A long upper wick with a small body near the low, after a decline.",
        how_measured: "Upper wick at least 60% of range, lower at most 12%, following a decline.",
        what_it_is_not: "Not a shooting star — the difference is again the preceding swing.",
        failure_mode: "Needs the next bar to confirm; taken alone it is a failed rally within a downtrend.",
    },
    Entry {
        key: "shooting_star",
        category: "candlestick",
        title: "Shooting Star",
        what_it_is: "The inverted hammer's shape, after an advance.",
        how_measured: "Same wick ratios, following a rise.",
        what_it_is_not: "Not a top.",
        failure_mode: "In a strong trend, rejection wicks appear repeatedly on the way up.",
    },
    Entry {
        key: "bullish_engulfing",
        category: "candlestick",
        title: "Bullish Engulfing",
        what_it_is: "An up bar whose body completely covers the previous down bar's body.",
        how_measured: "The body must be at least 5% larger and must span the previous body on both sides. Bodies, not wicks — the wick version detects almost every bar.",
        what_it_is_not: "Not proportional to the size of the bar; a large engulfing bar in a wide range is ordinary.",
        failure_mode: "Engulfing bars at the end of an extended move are exhaustion as often as reversal.",
    },
    Entry {
        key: "bearish_engulfing",
        category: "candlestick",
        title: "Bearish Engulfing",
        what_it_is: "A down bar whose body covers the previous up bar's body.",
        how_measured: "The mirror.",
        what_it_is_not: "Not a top signal on its own.",
        failure_mode: "As above.",
    },
    Entry {
        key: "bullish_harami",
        category: "candlestick",
        title: "Bullish Harami",
        what_it_is: "A small up bar entirely inside the previous, much larger, down bar's body.",
        how_measured: "The previous body must be at least 1.5 times the current one, and the current body must sit inside it.",
        what_it_is_not: "Not a reversal — it is a pause.",
        failure_mode: "Most haramis resolve in the direction of the larger bar.",
    },
    Entry {
        key: "bearish_harami",
        category: "candlestick",
        title: "Bearish Harami",
        what_it_is: "The mirror.",
        how_measured: "The mirror.",
        what_it_is_not: "Not a reversal.",
        failure_mode: "As above.",
    },
    Entry {
        key: "harami_cross_bullish",
        category: "candlestick",
        title: "Bullish Harami Cross",
        what_it_is: "A harami where the inside bar is a doji.",
        how_measured: "Harami conditions, plus a body at most 8% of the inside bar's range.",
        what_it_is_not: "Not stronger than a harami in any measured sense.",
        failure_mode: "As the harami.",
    },
    Entry {
        key: "harami_cross_bearish",
        category: "candlestick",
        title: "Bearish Harami Cross",
        what_it_is: "The mirror.",
        how_measured: "The mirror.",
        what_it_is_not: "Not stronger than a harami.",
        failure_mode: "As the harami.",
    },
    Entry {
        key: "piercing_line",
        category: "candlestick",
        title: "Piercing Line",
        what_it_is: "An up bar that opened below the previous close and recovered past the midpoint of that bar's body.",
        how_measured: "Open below the previous close, close above the previous body's midpoint but below its open.",
        what_it_is_not: "Not an engulfing bar; it explicitly does not reclaim the whole body.",
        failure_mode: "Requires a gap down to be meaningful, and crypto markets trade continuously, so it fires on ordinary weakness instead.",
    },
    Entry {
        key: "dark_cloud_cover",
        category: "candlestick",
        title: "Dark Cloud Cover",
        what_it_is: "The mirror of the piercing line.",
        how_measured: "The mirror.",
        what_it_is_not: "Not an engulfing bar.",
        failure_mode: "As the piercing line.",
    },
    Entry {
        key: "morning_star",
        category: "candlestick",
        title: "Morning Star",
        what_it_is: "A down bar, a small-bodied pause, then an up bar closing back above the first bar's midpoint.",
        how_measured: "The middle bar's body must be at most 35% of its range; the third must close above the first's body midpoint.",
        what_it_is_not: "Not a bottom.",
        failure_mode: "Fires often in ranges, where the 'reversal' is just the other side of the range.",
    },
    Entry {
        key: "evening_star",
        category: "candlestick",
        title: "Evening Star",
        what_it_is: "The mirror.",
        how_measured: "The mirror.",
        what_it_is_not: "Not a top.",
        failure_mode: "As above.",
    },
    Entry {
        key: "three_white_soldiers",
        category: "candlestick",
        title: "Three White Soldiers",
        what_it_is: "Three consecutive strong up bars, each closing above the last.",
        how_measured: "All three must close up with bodies over half their own range and progressively higher closes.",
        what_it_is_not: "Not an entry. By the time it is complete, three bars of the move are gone.",
        failure_mode: "Buying the third soldier is buying the top of a short-term extension.",
    },
    Entry {
        key: "three_black_crows",
        category: "candlestick",
        title: "Three Black Crows",
        what_it_is: "The mirror.",
        how_measured: "The mirror.",
        what_it_is_not: "Not an entry.",
        failure_mode: "As above.",
    },
    Entry {
        key: "tweezer_top",
        category: "candlestick",
        title: "Tweezer Top",
        what_it_is: "Two consecutive bars rejected from the same high.",
        how_measured: "The two highs must agree to within 6% of their combined range, after an advance.",
        what_it_is_not: "Not a level; it is two bars.",
        failure_mode: "Fires on any pause at a round number.",
    },
    Entry {
        key: "tweezer_bottom",
        category: "candlestick",
        title: "Tweezer Bottom",
        what_it_is: "Two consecutive bars holding the same low.",
        how_measured: "The mirror, after a decline.",
        what_it_is_not: "Not a level.",
        failure_mode: "As above.",
    },
    Entry {
        key: "inside_bar",
        category: "candlestick",
        title: "Inside Bar",
        what_it_is: "A bar whose whole range sits inside the previous bar's.",
        how_measured: "High at or below the previous high and low at or above the previous low.",
        what_it_is_not: "Not directional.",
        failure_mode: "Traded as a breakout setup, it produces a very tight stop that ordinary noise clears.",
    },
    Entry {
        key: "outside_bar",
        category: "candlestick",
        title: "Outside Bar",
        what_it_is: "A bar that exceeded the previous bar on both sides.",
        how_measured: "High above the previous high and low below the previous low.",
        what_it_is_not: "Not directional on its own.",
        failure_mode: "It means both sides' stops ran, which makes the close unusually uninformative about the next bar.",
    },
    // -- metrics -----------------------------------------------------------
    Entry {
        key: "rsi",
        category: "metric",
        title: "Relative Strength Index",
        what_it_is: "A 0–100 oscillator comparing the size of recent gains to recent losses.",
        how_measured: "Wilder's smoothing over the requested period. RSI is a ratio of price *differences*, so it is unchanged by an unknown price scale and is computed even on an uncalibrated photo.",
        what_it_is_not: "Not an overbought/oversold verdict. In a trend, RSI can sit above 70 for the entire move.",
        failure_mode: "Used as a mean-reversion trigger in a trending market, it is wrong in the same direction for a long time.",
    },
    Entry {
        key: "adx",
        category: "metric",
        title: "Average Directional Index",
        what_it_is: "Trend *strength*, with no direction attached.",
        how_measured: "Wilder's ADX over the requested period, from directional movement — again a function of differences only, so it survives an unknown price scale.",
        what_it_is_not: "Not a direction. A high ADX in a downtrend looks identical to a high ADX in an uptrend.",
        failure_mode: "Read as bullish because it is rising.",
    },
    Entry {
        key: "bollinger_position",
        category: "metric",
        title: "Bollinger Position",
        what_it_is: "Where price sits inside its own volatility channel: 0 at the lower band, 100 at the upper.",
        how_measured: "Position within a standard-deviation channel around the moving average. Both the offset and the width scale with price, so the ratio does not — it is valid without a price scale.",
        what_it_is_not: "Not a boundary. Values outside 0–100 are ordinary in a strong move.",
        failure_mode: "Fading band touches in a trend.",
    },
    Entry {
        key: "range_position",
        category: "metric",
        title: "Range Position",
        what_it_is: "Where the last close sits within the recent high-low range, 0–100.",
        how_measured: "A ratio of distances within the window, and therefore scale-free.",
        what_it_is_not: "Not momentum.",
        failure_mode: "A high value is read as strength when it is simply position.",
    },
    Entry {
        key: "volume_ratio",
        category: "metric",
        title: "Volume Ratio",
        what_it_is: "The latest bar's volume divided by its recent average.",
        how_measured: "Latest volume over the mean of the lookback window. Volume from a photo is measured from the height of the volume panel's bars, so it is *relative* volume only — never a traded quantity.",
        what_it_is_not: "Not a direction, and from a photo not a real quantity either.",
        failure_mode: "Treated as confirmation of whatever the reader already believed.",
    },
    Entry {
        key: "price",
        category: "metric",
        title: "Price",
        what_it_is: "The latest close.",
        how_measured: "Read directly from the series. From a photo this exists only when a price scale was established, either from the axis labels or from the high and low the user supplied.",
        what_it_is_not: "Not a live quote. A reading of a chart is a reading of whatever moment that chart was captured at.",
        failure_mode: "Withheld on an uncalibrated reading rather than quoted in panel units — a panel number printed next to a currency symbol is the single most misleading thing this tool could do.",
    },
    Entry {
        key: "change_pct",
        category: "metric",
        title: "Change",
        what_it_is: "Percentage change over the lookback period.",
        how_measured: "Latest close over the close `period` bars ago. The division by an absolute price is what makes it scale-dependent, so it is withheld on an uncalibrated reading.",
        what_it_is_not: "Not momentum, and not comparable across timeframes.",
        failure_mode: "Quoted from a chart whose axis could not be read, where the ratio is between two panel offsets and means nothing.",
    },
    Entry {
        key: "sma_distance_pct",
        category: "metric",
        title: "Distance from the Simple Moving Average",
        what_it_is: "How far the last close sits above or below its simple moving average, in percent.",
        how_measured: "Signed difference from the SMA, divided by price. Scale-dependent through that division, so it is withheld without a price scale.",
        what_it_is_not: "Not a signal. Price is above its average roughly half the time by construction.",
        failure_mode: "Used as a mean-reversion trigger without any measurement of how far the distance usually goes.",
    },
    Entry {
        key: "ema_distance_pct",
        category: "metric",
        title: "Distance from the Exponential Moving Average",
        what_it_is: "The same measurement against an exponentially weighted average.",
        how_measured: "Signed difference from the EMA over price. Scale-dependent, and withheld without a price scale.",
        what_it_is_not: "Not meaningfully different from the SMA version for most purposes.",
        failure_mode: "As the SMA distance.",
    },
    Entry {
        key: "atr_pct",
        category: "metric",
        title: "ATR as a Percentage of Price",
        what_it_is: "Average true range expressed against price, so it is comparable across instruments.",
        how_measured: "Wilder ATR over the period, divided by the latest close. **This needs a real price scale** and is withheld on an uncalibrated reading rather than quoted in panel units.",
        what_it_is_not: "Not a risk measure by itself.",
        failure_mode: "Quoted from a photo without a price axis, where the denominator is meaningless.",
    },
    Entry {
        key: "macd_histogram_pct",
        category: "metric",
        title: "MACD Histogram",
        what_it_is: "The gap between the MACD line and its signal line, as a percentage of price.",
        how_measured: "Fast and slow EMA difference, minus its own signal EMA, divided by price. The division by price is what makes it scale-dependent, so it is withheld on an uncalibrated reading.",
        what_it_is_not: "Not a leading indicator.",
        failure_mode: "Histogram crossings fire constantly in a range.",
    },
    // -- levels and plan ---------------------------------------------------
    Entry {
        key: "support",
        category: "level",
        title: "Support",
        what_it_is: "A price where declines have repeatedly stopped.",
        how_measured: "Confirmed swing pivots are clustered with a tolerance of 1.2% of the window's range; a zone needs at least two touches to be reported, and its strength score combines touch count, how long the level has mattered, and how tightly the touches agree.",
        what_it_is_not: "Not a floor, and not a single price — the reported zone has a half-width for a reason.",
        failure_mode: "Support that has held many times is where the largest cluster of stops sits, which is exactly what makes the eventual break violent.",
    },
    Entry {
        key: "resistance",
        category: "level",
        title: "Resistance",
        what_it_is: "A price where advances have repeatedly stopped.",
        how_measured: "The same clustering, above the last close.",
        what_it_is_not: "Not a ceiling.",
        failure_mode: "As support, in reverse.",
    },
    Entry {
        key: "trendline",
        category: "level",
        title: "Trendline",
        what_it_is: "A sloping boundary fitted through recent swing points.",
        how_measured: "Least squares through the last five same-kind pivots, counting only those within 2% of the window's range of the line as genuine touches. Slope is reported as a percentage of the range per bar so it can be compared across instruments.",
        what_it_is_not: "Not unique. Slightly different pivot choices give materially different lines, which is the main reason trendline analysis is hard to reproduce.",
        failure_mode: "Redrawn after the fact so that it fits, which converts a measurement into a rationalisation.",
    },
    Entry {
        key: "measured_move",
        category: "plan",
        title: "Measured Move",
        what_it_is: "A conventional target: the height of a pattern projected from its break.",
        how_measured: "Pattern height added to (or subtracted from) the trigger. Every pattern that defines one reports it, and the ones that do not — the broadening formation — report none.",
        what_it_is_not: "Not a forecast, and not derived from anything statistical. It is a convention with a long history and no validation attached.",
        failure_mode: "Used as a hold-until target, which converts a winner into a round trip.",
    },
    Entry {
        key: "reward_risk",
        category: "plan",
        title: "Reward-to-Risk",
        what_it_is: "The distance to the target divided by the distance to the stop.",
        how_measured: "From the *entry price the plan would actually be filled at* — the last close for an at-market plan, the level itself for one that waits — to the target, over the distance to the stop. Both the nearest and the furthest target's ratios are published.",
        what_it_is_not: "Not an expected value. It says nothing about how often the target is reached rather than the stop.",
        failure_mode: "Improved by moving the stop closer until it sits inside the chart's ordinary noise, which is why the plan also reports the stop distance as a multiple of the median bar range.",
    },
    Entry {
        key: "stand_aside",
        category: "plan",
        title: "Stand Aside",
        what_it_is: "The plan's third outcome, alongside long and short.",
        how_measured: "Produced when the observations do not reach two points of net agreement, when no level defines an entry or a stop, when the stop would sit inside the noise, or when the best available target is worse than 1:1.",
        what_it_is_not: "Not a failure to analyse. It is the analysis.",
        failure_mode: "Ignored, because a tool that returns no trade feels broken. Most of the time it is the correct output.",
    },
    Entry {
        key: "panel_units",
        category: "plan",
        title: "Panel Units",
        what_it_is: "The unit a reading is published in when no price scale could be established from the image.",
        how_measured: "Pixel rows mapped linearly onto an arbitrary interval. The true series is this one under an unknown transform `price = a + b × panel`, with `a` and `b` unknown.",
        what_it_is_not: "Not a price, and not a price with an unknown error bar — a panel value has no currency interpretation whatsoever.",
        failure_mode: "Read as a price because it is a number next to a chart. Supplying the chart's highest and lowest price converts every panel figure into a real one without re-uploading the photo.",
    },
];

/// Look one key up.
pub fn lookup(key: &str) -> Option<&'static Entry> {
    GLOSSARY.iter().find(|entry| entry.key == key)
}

/// Every entry in one category.
pub fn by_category(category: &str) -> Vec<&'static Entry> {
    GLOSSARY.iter().filter(|entry| entry.category == category).collect()
}

/// Resolve the glossary entry for a metric key such as `rsi_14`.
///
/// Metric keys carry their period, so an exact match never succeeds; the
/// prefix before the first underscore group is what the glossary is keyed on.
pub fn lookup_metric(metric_key: &str) -> Option<&'static Entry> {
    if let Some(entry) = lookup(metric_key) {
        return Some(entry);
    }
    // Longest prefix wins, so `bollinger_position_20` finds
    // `bollinger_position` rather than nothing.
    GLOSSARY
        .iter()
        .filter(|entry| entry.category == "metric" && metric_key.starts_with(entry.key))
        .max_by_key(|entry| entry.key.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trading::patterns;
    use crate::trading::scanner::{SERIES_SUMMARY_METRICS, ScanMetric};

    #[test]
    fn keys_are_unique() {
        let mut keys: Vec<&str> = GLOSSARY.iter().map(|entry| entry.key).collect();
        keys.sort_unstable();
        let before = keys.len();
        keys.dedup();
        assert_eq!(before, keys.len(), "duplicate glossary key");
    }

    /// The point of the module: a label the reader can print but cannot
    /// explain is worse than no label. This walks the detectors over a series
    /// rich enough to fire most of them and requires an entry for everything
    /// that came back.
    #[test]
    fn every_emitted_key_has_an_entry() {
        let mut closes: Vec<f64> = Vec::new();
        let mut value: f64 = 100.0;
        for step in 0..400 {
            let x = step as f64;
            value = 100.0 + (x / 7.0).sin() * 9.0 + (x / 23.0).cos() * 14.0 + (x / 61.0).sin() * 20.0;
            closes.push(value);
        }
        let _ = value;
        let mut bars = Vec::new();
        let mut previous = closes[0];
        for (index, close) in closes.iter().copied().enumerate() {
            bars.push(patterns::Bar {
                index,
                open: previous,
                high: previous.max(close) + 0.6,
                low: previous.min(close) - 0.6,
                close,
                volume: 100.0 + (index % 17) as f64,
            });
            previous = close;
        }
        let report = patterns::analyze(&bars, true);
        for pattern in &report.chart_patterns {
            assert!(lookup(&pattern.kind).is_some(), "no glossary entry for chart pattern {}", pattern.kind);
        }
        for candle in &report.candlesticks {
            assert!(lookup(&candle.kind).is_some(), "no glossary entry for candlestick {}", candle.kind);
        }
    }

    /// Same guarantee for the scanner's metric panel, which uses keys that
    /// carry their period.
    #[test]
    fn every_summary_metric_resolves() {
        for metric in SERIES_SUMMARY_METRICS.iter() {
            let key = metric.key();
            assert!(lookup_metric(&key).is_some(), "no glossary entry for metric {key}");
        }
    }

    #[test]
    fn metric_lookup_prefers_the_longest_matching_prefix() {
        let entry = lookup_metric(&ScanMetric::BollingerPosition { period: 20 }.key()).expect("entry");
        assert_eq!(entry.key, "bollinger_position");
    }

    #[test]
    fn every_entry_states_what_it_is_not() {
        for entry in GLOSSARY {
            assert!(!entry.what_it_is_not.trim().is_empty(), "{} has no counter-claim", entry.key);
            assert!(!entry.failure_mode.trim().is_empty(), "{} has no failure mode", entry.key);
            assert!(!entry.how_measured.trim().is_empty(), "{} does not say how it is measured", entry.key);
        }
    }
}
