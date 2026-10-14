//! Volatility / volume trading filters — "only trade when the market looks
//! like this".
//!
//! A user-settable, bot-type-agnostic **entry gate**. It answers one question
//! per bar: *is the market currently volatile enough (and liquid enough) for
//! this strategy to be worth running?* If not, the bot stops opening new
//! positions until conditions come back into the configured band.
//!
//! Design notes:
//!
//! * **It gates ENTRIES, not EXITS, by default.** A filter that silently
//!   suppressed exits would trap a position in exactly the condition the user
//!   was trying to avoid (thin, gappy tape). `block_exits` is opt-in and
//!   documented as such. Protective exits (`crate::trading::protective_exit`)
//!   run *before* this gate in the live engine and are never affected.
//! * **Fail-closed on warm-up.** If there aren't enough bars to measure the
//!   metric, we can't confirm the market is inside the band, so entries are
//!   held. This mirrors the trend gate's warm-up behaviour and is journalled as
//!   `WARMUP` so the bot isn't silently idle.
//! * **No forecast.** These are descriptive, reactive measurements of the bars
//!   that already closed — a "when to participate" control, not alpha.
//!   Turning it on will not manufacture an edge; it can only concentrate an
//!   existing one into the conditions the user selected.
//!
//! The same evaluator is used by the live engine and the backtest so a
//! filtered backtest reproduces what the live bot will actually do.

use serde::{Deserialize, Serialize};

/// How "volatility" is measured for the filter band.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum VolatilityMetric {
    /// Realized volatility of log returns over `volatility_lookback_bars`,
    /// annualized with the bot's timeframe. Expressed as a decimal fraction:
    /// `0.60` = 60% annualized. Same estimator that drives vol-targeted
    /// sizing ([`crate::trading::vol_targeting::realized_annualized_vol`]), so
    /// the two features speak the same units.
    #[default]
    AnnualizedRealized,
    /// ATR over `volatility_lookback_bars` divided by the current close, as a
    /// decimal fraction of price: `0.015` = the average bar spans 1.5% of
    /// price. Timeframe-relative rather than annualized — the reading traders
    /// usually have in mind when they say "the candles are too small".
    AtrPercent,
}

impl VolatilityMetric {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AnnualizedRealized => "annualized realized vol",
            Self::AtrPercent => "ATR % of price",
        }
    }
}

/// How "volume" is measured for the filter band.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum VolumeMetric {
    /// Current bar volume divided by the average volume of the previous
    /// `volume_lookback_bars` bars. `1.0` = an average bar, `2.0` = twice
    /// normal participation. Unit-free, so the same threshold is meaningful on
    /// BTC and on a micro-cap — this is the default for that reason.
    #[default]
    Relative,
    /// Current bar volume × close, i.e. traded notional in the quote currency
    /// (USDT for a USDT pair). Absolute, so thresholds are venue- and
    /// symbol-specific.
    QuoteNotional,
    /// Current bar volume in base-asset units, exactly as the venue reports it.
    /// Absolute and symbol-specific.
    BaseVolume,
}

impl VolumeMetric {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Relative => "relative volume (× average)",
            Self::QuoteNotional => "quote volume",
            Self::BaseVolume => "base volume",
        }
    }

    /// Whether readings of this metric are a unit-free ratio (formatting hint
    /// for journal messages).
    fn is_ratio(self) -> bool {
        matches!(self, Self::Relative)
    }
}

/// User-settable "only trade when …" market-condition gate. Rides on
/// `IndicatorConfig::market_filter` (the `indicator_config` JSON column), so
/// adding it needs no Cassandra schema change.
///
/// All bounds are optional and independent: setting only `min_volatility`
/// means "trade unless the market is too quiet"; setting only `max_volume`
/// means "sit out volume spikes". With `enabled: false` (the default) nothing
/// in this module runs and behaviour is exactly as before.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MarketFilterConfig {
    /// Master switch. False → no gating at all (legacy behaviour).
    pub enabled: bool,

    /// Which volatility reading the band applies to.
    pub volatility_metric: VolatilityMetric,
    /// Bars used to measure volatility. Clamped to at least 3 at evaluation
    /// time (2 log returns is the minimum for a sample stdev).
    pub volatility_lookback_bars: usize,
    /// Lower bound, inclusive. `None` = no floor. Units follow
    /// `volatility_metric` (decimal fraction in both cases: 0.40 = 40%).
    pub min_volatility: Option<f64>,
    /// Upper bound, inclusive. `None` = no ceiling.
    pub max_volatility: Option<f64>,

    /// Which volume reading the band applies to.
    pub volume_metric: VolumeMetric,
    /// Bars in the trailing average used by [`VolumeMetric::Relative`]. Ignored
    /// by the absolute metrics (they read the current bar only), but still
    /// counted toward warm-up so the two can be swapped without a surprise.
    pub volume_lookback_bars: usize,
    /// Lower bound, inclusive. `None` = no floor.
    pub min_volume: Option<f64>,
    /// Upper bound, inclusive. `None` = no ceiling.
    pub max_volume: Option<f64>,

    /// Require the current bar to satisfy the deterministic
    /// range-compression-breakout setup before allowing a new entry.
    /// This is deliberately an entry-only confirmation; it never blocks risk
    /// exits. It reuses the exact rule shown by the market setup scanner.
    #[serde(default)]
    pub require_range_compression_breakout: bool,

    /// Also suppress EXITS while the market is outside the band, not just
    /// entries. Default `false`, deliberately: blocking exits can strand a
    /// position in a regime the user explicitly asked not to trade in. Only
    /// turn this on for a strategy whose exits are pure signal (no risk
    /// management riding on them).
    pub block_exits: bool,
}

impl Default for MarketFilterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            volatility_metric: VolatilityMetric::default(),
            volatility_lookback_bars: 30,
            min_volatility: None,
            max_volatility: None,
            volume_metric: VolumeMetric::default(),
            volume_lookback_bars: 20,
            min_volume: None,
            max_volume: None,
            require_range_compression_breakout: false,
            block_exits: false,
        }
    }
}

impl MarketFilterConfig {
    /// Whether this config would actually gate anything. An `enabled` filter
    /// with every bound unset is a no-op, and we treat it as one so a
    /// half-filled form never silently halts a bot.
    pub fn is_active(&self) -> bool {
        self.enabled
            && (self.min_volatility.is_some()
                || self.max_volatility.is_some()
                || self.min_volume.is_some()
                || self.max_volume.is_some()
                || self.require_range_compression_breakout)
    }

    fn wants_volatility(&self) -> bool {
        self.min_volatility.is_some() || self.max_volatility.is_some()
    }

    fn wants_volume(&self) -> bool {
        self.min_volume.is_some() || self.max_volume.is_some()
    }

    /// Effective volatility lookback (floored at 3 bars).
    pub fn volatility_bars(&self) -> usize {
        self.volatility_lookback_bars.max(3)
    }

    /// Effective volume lookback (floored at 2 bars).
    pub fn volume_bars(&self) -> usize {
        self.volume_lookback_bars.max(2)
    }

    /// Bars of history the filter needs before it can produce a verdict. Used
    /// by the engine's warm-up seeder so a filtered bot doesn't sit in WARMUP
    /// waiting for live bars to trickle in.
    pub fn required_bars(&self) -> usize {
        if !self.is_active() {
            return 0;
        }
        let mut need = 0;
        if self.wants_volatility() {
            // +1 close to turn N bars into N log returns; ATR needs a previous
            // close for the first true range.
            need = need.max(self.volatility_bars() + 1);
        }
        if self.wants_volume() {
            need = need.max(self.volume_bars() + 1);
        }
        if self.require_range_compression_breakout {
            // 20 prior bars plus the current completed bar, and the scanner's
            // global 30-bar noise floor.
            need = need.max(30);
        }
        need
    }
}

/// The measured market condition for one bar. `None` fields mean "not enough
/// history to measure yet" (or "this bound wasn't requested").
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct MarketSnapshot {
    pub volatility: Option<f64>,
    pub volume: Option<f64>,
}

/// What the gate decided this bar.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterVerdict {
    /// Market is inside every configured band (or the filter is off).
    Pass,
    /// Not enough history to measure yet — entries held, fail-closed.
    Warmup(String),
    /// Measured and outside a band — entries held.
    Block(String),
    /// Held by the sentiment gate ([`crate::trading::sentiment_gate`]).
    /// Entries only: unlike `Block`, `block_exits` never applies, because the
    /// sentiment gate is a participation control and must not trap a position.
    Sentiment(String),
}

impl FilterVerdict {
    /// Whether the bot may OPEN a new position this bar.
    pub fn allows_entry(&self) -> bool {
        matches!(self, Self::Pass)
    }

    /// Whether the bot may CLOSE / reduce this bar. Only `block_exits` makes
    /// this false; warm-up never blocks an exit, because refusing to let a
    /// position out while we're still measuring is the worst of both worlds.
    pub fn allows_exit(&self, cfg: &MarketFilterConfig) -> bool {
        match self {
            Self::Pass => true,
            Self::Warmup(_) | Self::Sentiment(_) => true,
            Self::Block(_) => !cfg.block_exits,
        }
    }

    /// Human-readable explanation for the decision journal, or `None` when the
    /// verdict is `Pass`.
    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Pass => None,
            Self::Warmup(r) | Self::Block(r) | Self::Sentiment(r) => Some(r),
        }
    }
}

/// Format a metric reading for the journal: ratios as `1.35×`, fractions of
/// price as a percentage.
fn fmt_reading(value: f64, as_ratio: bool) -> String {
    if as_ratio {
        format!("{value:.2}×")
    } else if value.abs() < 10.0 {
        // Volatility metrics and relative readings live in [0, ~3]; showing
        // them as a percentage is what the user typed into the form.
        format!("{:.1}%", value * 100.0)
    } else {
        // Absolute volume (quote notional / base units) — thousands separator
        // is overkill here, plain rounding reads fine.
        format!("{value:.0}")
    }
}

/// Measure the current bar's volatility + volume for `cfg`.
///
/// Slices are oldest → newest and **must end with the bar being evaluated**.
/// Only closed bars should be passed: the live engine calls this after the
/// kline closes and the backtest after the bar is appended, so neither peeks
/// ahead.
///
/// * `closes` / `highs` / `lows` / `volumes` — aligned OHLCV history.
/// * `bars_per_year` — annualization factor for the bot's timeframe, from
///   [`crate::trading::vol_targeting::bars_per_year`]. Only used by
///   [`VolatilityMetric::AnnualizedRealized`].
pub fn snapshot(
    cfg: &MarketFilterConfig,
    closes: &[f64],
    highs: &[f64],
    lows: &[f64],
    volumes: &[f64],
    bars_per_year: f64,
) -> MarketSnapshot {
    let mut snap = MarketSnapshot::default();

    if cfg.wants_volatility() {
        let n = cfg.volatility_bars();
        snap.volatility = match cfg.volatility_metric {
            VolatilityMetric::AnnualizedRealized => {
                // N bars of returns needs N+1 closes.
                if closes.len() >= n + 1 {
                    let window = &closes[closes.len() - (n + 1)..];
                    crate::trading::vol_targeting::realized_annualized_vol(window, bars_per_year)
                } else {
                    None
                }
            }
            VolatilityMetric::AtrPercent => atr_percent(closes, highs, lows, n),
        };
    }

    if cfg.wants_volume() {
        snap.volume = match cfg.volume_metric {
            VolumeMetric::Relative => relative_volume(volumes, cfg.volume_bars()),
            VolumeMetric::QuoteNotional => match (volumes.last(), closes.last()) {
                (Some(&v), Some(&c)) if v >= 0.0 && c > 0.0 && v.is_finite() && c.is_finite() => {
                    Some(v * c)
                }
                _ => None,
            },
            VolumeMetric::BaseVolume => volumes
                .last()
                .copied()
                .filter(|v| v.is_finite() && *v >= 0.0),
        };
    }

    snap
}

/// ATR(`period`) over the most recent bars, as a fraction of the last close.
/// Wilder's true range, simple-averaged (the same convention as
/// [`crate::trading::indicators::TechnicalIndicatorCalculator::calculate_atr`]).
fn atr_percent(closes: &[f64], highs: &[f64], lows: &[f64], period: usize) -> Option<f64> {
    let n = closes.len();
    if n < period + 1 || highs.len() < n || lows.len() < n || period == 0 {
        return None;
    }
    let mut sum = 0.0;
    for i in (n - period)..n {
        let h = highs[i];
        let l = lows[i];
        let pc = closes[i - 1];
        if !(h.is_finite() && l.is_finite() && pc.is_finite()) {
            return None;
        }
        sum += (h - l).max((h - pc).abs()).max((l - pc).abs());
    }
    let atr = sum / period as f64;
    let last = *closes.last()?;
    if last > 0.0 && atr.is_finite() {
        Some(atr / last)
    } else {
        None
    }
}

/// Current bar volume ÷ mean volume of the `period` bars BEFORE it. Excluding
/// the current bar from its own baseline is what makes a spike read as a spike
/// (otherwise a 10× bar drags its own average up and reads ~1.0 on short
/// lookbacks).
fn relative_volume(volumes: &[f64], period: usize) -> Option<f64> {
    if volumes.len() < period + 1 || period == 0 {
        return None;
    }
    let current = *volumes.last()?;
    let base = &volumes[volumes.len() - (period + 1)..volumes.len() - 1];
    let sum: f64 = base.iter().sum();
    if !sum.is_finite() || sum <= 0.0 || !current.is_finite() || current < 0.0 {
        return None;
    }
    let mean = sum / base.len() as f64;
    if mean <= 0.0 {
        return None;
    }
    Some(current / mean)
}

/// Apply the configured bands to a measured snapshot.
///
/// Returns [`FilterVerdict::Pass`] when the filter is off/inactive, so callers
/// can evaluate unconditionally and let the config decide.
pub fn evaluate(cfg: &MarketFilterConfig, snap: &MarketSnapshot) -> FilterVerdict {
    if !cfg.is_active() {
        return FilterVerdict::Pass;
    }

    if cfg.wants_volatility() {
        let Some(vol) = snap.volatility else {
            return FilterVerdict::Warmup(format!(
                "Warming up — need {} bars of history to measure {} before this bot can trade",
                cfg.volatility_bars() + 1,
                cfg.volatility_metric.as_str()
            ));
        };
        if let Some(min) = cfg.min_volatility {
            if vol < min {
                return FilterVerdict::Block(format!(
                    "Market too quiet — {} is {}, below the {} floor you set; waiting for volatility to pick up",
                    cfg.volatility_metric.as_str(),
                    fmt_reading(vol, false),
                    fmt_reading(min, false),
                ));
            }
        }
        if let Some(max) = cfg.max_volatility {
            if vol > max {
                return FilterVerdict::Block(format!(
                    "Market too volatile — {} is {}, above the {} ceiling you set; sitting this out",
                    cfg.volatility_metric.as_str(),
                    fmt_reading(vol, false),
                    fmt_reading(max, false),
                ));
            }
        }
    }

    if cfg.wants_volume() {
        let as_ratio = cfg.volume_metric.is_ratio();
        let Some(vol) = snap.volume else {
            return FilterVerdict::Warmup(format!(
                "Warming up — need {} bars of history to measure {} before this bot can trade",
                cfg.volume_bars() + 1,
                cfg.volume_metric.as_str()
            ));
        };
        if let Some(min) = cfg.min_volume {
            if vol < min {
                return FilterVerdict::Block(format!(
                    "Volume too thin — {} is {}, below the {} floor you set; waiting for participation to return",
                    cfg.volume_metric.as_str(),
                    fmt_reading(vol, as_ratio),
                    fmt_reading(min, as_ratio),
                ));
            }
        }
        if let Some(max) = cfg.max_volume {
            if vol > max {
                return FilterVerdict::Block(format!(
                    "Volume spike — {} is {}, above the {} ceiling you set; sitting this out",
                    cfg.volume_metric.as_str(),
                    fmt_reading(vol, as_ratio),
                    fmt_reading(max, as_ratio),
                ));
            }
        }
    }

    FilterVerdict::Pass
}

/// Convenience: measure + evaluate in one call.
pub fn check(
    cfg: &MarketFilterConfig,
    closes: &[f64],
    highs: &[f64],
    lows: &[f64],
    volumes: &[f64],
    bars_per_year: f64,
) -> FilterVerdict {
    if !cfg.is_active() {
        return FilterVerdict::Pass;
    }
    let snap = snapshot(cfg, closes, highs, lows, volumes, bars_per_year);
    let verdict = evaluate(cfg, &snap);
    if !verdict.allows_entry() || !cfg.require_range_compression_breakout {
        return verdict;
    }
    match has_range_compression_breakout(closes, highs, lows, volumes) {
        Some(true) => FilterVerdict::Pass,
        Some(false) => FilterVerdict::Block(
            "No confirmed range-compression breakout on the latest closed bar; holding new entries"
                .to_string(),
        ),
        None => FilterVerdict::Warmup(
            "Warming up — need 30 completed bars to confirm the range-compression breakout filter"
                .to_string(),
        ),
    }
}

/// Pure f64 implementation of the scanner's range-compression-breakout rule.
/// Arrays are oldest → newest and must contain completed bars only.
fn has_range_compression_breakout(
    closes: &[f64], highs: &[f64], lows: &[f64], volumes: &[f64],
) -> Option<bool> {
    const LOOKBACK: usize = 20;
    const COMPRESSION_BARS: usize = 5;
    const MAX_COMPRESSION_RATIO: f64 = 0.65;
    const MIN_VOLUME_RATIO: f64 = 1.2;
    let n = closes.len();
    if n < 30 || highs.len() != n || lows.len() != n || volumes.len() != n {
        return None;
    }
    let prior = n - LOOKBACK - 1..n - 1;
    let compressed = n - COMPRESSION_BARS - 1..n - 1;
    let prior_high = highs[prior.clone()].iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let prior_low = lows[prior.clone()].iter().copied().fold(f64::INFINITY, f64::min);
    let compact_high = highs[compressed.clone()].iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let compact_low = lows[compressed].iter().copied().fold(f64::INFINITY, f64::min);
    let prior_range = prior_high - prior_low;
    if !prior_range.is_finite() || prior_range <= 0.0 {
        return None;
    }
    let compression_ratio = (compact_high - compact_low) / prior_range;
    let average_volume = volumes[prior].iter().sum::<f64>() / LOOKBACK as f64;
    let volume_ratio = *volumes.last()? / average_volume;
    Some(
        compression_ratio.is_finite()
            && compression_ratio <= MAX_COMPRESSION_RATIO
            && closes.last().is_some_and(|close| *close > prior_high)
            && volume_ratio.is_finite()
            && volume_ratio >= MIN_VOLUME_RATIO,
    )
}

/// Measure + evaluate directly off a live [`TechnicalIndicatorCalculator`]
/// buffer. The engine keeps one shared calculator per `(broker, symbol,
/// timeframe)` stream that is already updated with the closed bar, so this
/// avoids copying the whole history for every bot on the stream.
pub fn check_calculator(
    cfg: &MarketFilterConfig,
    calc: &crate::trading::indicators::TechnicalIndicatorCalculator,
    bars_per_year: f64,
) -> FilterVerdict {
    use rust_decimal::prelude::ToPrimitive;
    if !cfg.is_active() {
        return FilterVerdict::Pass;
    }
    // Only copy the tail we actually need.
    let need = cfg.required_bars().max(2);
    let take_tail = |q: &std::collections::VecDeque<rust_decimal::Decimal>| -> Vec<f64> {
        let skip = q.len().saturating_sub(need);
        q.iter().skip(skip).map(|d| d.to_f64().unwrap_or(0.0)).collect()
    };
    let closes = take_tail(&calc.prices);
    let highs = take_tail(&calc.highs);
    let lows = take_tail(&calc.lows);
    let volumes = take_tail(&calc.volumes);
    check(cfg, &closes, &highs, &lows, &volumes, bars_per_year)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_vol(min: Option<f64>, max: Option<f64>) -> MarketFilterConfig {
        MarketFilterConfig {
            enabled: true,
            volatility_lookback_bars: 10,
            min_volatility: min,
            max_volatility: max,
            ..Default::default()
        }
    }

    #[test]
    fn setup_confirmation_blocks_entries_until_the_same_scanner_rule_is_present() {
        let mut closes = Vec::new();
        let mut highs = Vec::new();
        let mut lows = Vec::new();
        let mut volumes = Vec::new();
        for i in 0..30 {
            let price = 100.0 + i as f64;
            closes.push(price);
            highs.push(price + 1.0);
            lows.push(price - 1.0);
            volumes.push(1_000.0);
        }
        for i in 24..29 {
            closes[i] = 110.0;
            highs[i] = 110.5;
            lows[i] = 109.5;
        }
        closes[29] = 131.5;
        highs[29] = 132.0;
        lows[29] = 130.5;
        volumes[29] = 2_000.0;

        let cfg = MarketFilterConfig {
            enabled: true,
            require_range_compression_breakout: true,
            ..Default::default()
        };
        assert!(check(&cfg, &closes, &highs, &lows, &volumes, 365.0).allows_entry());

        volumes[29] = 1_000.0;
        assert!(!check(&cfg, &closes, &highs, &lows, &volumes, 365.0).allows_entry());
    }

    /// Closes with a constant per-bar move of `pct` (alternating up/down) →
    /// a controllable realized-vol level.
    fn zigzag(n: usize, pct: f64) -> Vec<f64> {
        let mut out = vec![100.0];
        for i in 0..n {
            let f = if i % 2 == 0 { 1.0 + pct } else { 1.0 / (1.0 + pct) };
            out.push(out.last().unwrap() * f);
        }
        out
    }

    #[test]
    fn disabled_filter_never_blocks() {
        let cfg = MarketFilterConfig::default();
        assert!(!cfg.is_active());
        assert_eq!(check(&cfg, &[], &[], &[], &[], 8760.0), FilterVerdict::Pass);
    }

    #[test]
    fn enabled_but_unbounded_is_a_no_op() {
        // A half-filled form (switch on, no thresholds) must not halt the bot.
        let cfg = MarketFilterConfig { enabled: true, ..Default::default() };
        assert!(!cfg.is_active());
        assert_eq!(cfg.required_bars(), 0);
        assert_eq!(check(&cfg, &[], &[], &[], &[], 8760.0), FilterVerdict::Pass);
    }

    #[test]
    fn quiet_market_blocked_by_min_volatility() {
        let cfg = cfg_vol(Some(1.0), None); // require ≥100% annualized
        let closes = zigzag(40, 0.0005); // ~very quiet
        let v = check(&cfg, &closes, &[], &[], &[], 8760.0);
        assert!(matches!(v, FilterVerdict::Block(_)), "{v:?}");
        assert!(!v.allows_entry());
        // Exits still allowed by default.
        assert!(v.allows_exit(&cfg));
    }

    #[test]
    fn wild_market_blocked_by_max_volatility() {
        let cfg = cfg_vol(None, Some(1.0)); // cap at 100% annualized
        let closes = zigzag(40, 0.03);
        let v = check(&cfg, &closes, &[], &[], &[], 8760.0);
        assert!(matches!(v, FilterVerdict::Block(_)), "{v:?}");
    }

    #[test]
    fn in_band_volatility_passes() {
        // Band wide enough to contain a moderate zigzag.
        let cfg = cfg_vol(Some(0.05), Some(50.0));
        let closes = zigzag(40, 0.005);
        assert_eq!(check(&cfg, &closes, &[], &[], &[], 8760.0), FilterVerdict::Pass);
    }

    #[test]
    fn warmup_fails_closed_for_entries_but_not_exits() {
        let cfg = cfg_vol(Some(0.1), None);
        let closes = zigzag(3, 0.01); // fewer than lookback+1
        let v = check(&cfg, &closes, &[], &[], &[], 8760.0);
        assert!(matches!(v, FilterVerdict::Warmup(_)), "{v:?}");
        assert!(!v.allows_entry());
        assert!(v.allows_exit(&cfg));
    }

    #[test]
    fn block_exits_opt_in_suppresses_exits_too() {
        let cfg = MarketFilterConfig {
            block_exits: true,
            ..cfg_vol(Some(1.0), None)
        };
        let closes = zigzag(40, 0.0005);
        let v = check(&cfg, &closes, &[], &[], &[], 8760.0);
        assert!(matches!(v, FilterVerdict::Block(_)));
        assert!(!v.allows_exit(&cfg));
        // …but a warm-up still lets positions out.
        let warm = FilterVerdict::Warmup("x".into());
        assert!(warm.allows_exit(&cfg));
    }

    #[test]
    fn relative_volume_excludes_current_bar_from_its_baseline() {
        // 10 bars of 100, then a 500 bar → 5× relative volume.
        let mut volumes = vec![100.0; 10];
        volumes.push(500.0);
        assert_eq!(relative_volume(&volumes, 10), Some(5.0));
    }

    #[test]
    fn thin_volume_blocked_by_min_relative_volume() {
        let cfg = MarketFilterConfig {
            enabled: true,
            volume_lookback_bars: 10,
            min_volume: Some(1.5),
            ..Default::default()
        };
        let mut volumes = vec![100.0; 10];
        volumes.push(50.0); // 0.5× — thin
        let closes = vec![100.0; 11];
        let v = check(&cfg, &closes, &[], &[], &volumes, 8760.0);
        assert!(matches!(v, FilterVerdict::Block(_)), "{v:?}");

        // A 2× bar clears the same floor.
        let mut volumes = vec![100.0; 10];
        volumes.push(200.0);
        assert_eq!(
            check(&cfg, &closes, &[], &[], &volumes, 8760.0),
            FilterVerdict::Pass
        );
    }

    #[test]
    fn quote_notional_volume_uses_price_times_volume() {
        let cfg = MarketFilterConfig {
            enabled: true,
            volume_metric: VolumeMetric::QuoteNotional,
            volume_lookback_bars: 5,
            min_volume: Some(1_000_000.0),
            ..Default::default()
        };
        let closes = vec![50_000.0; 8];
        let mut volumes = vec![10.0; 7];
        volumes.push(10.0); // 10 BTC × $50k = $500k → below the $1M floor
        let v = check(&cfg, &closes, &[], &[], &volumes, 8760.0);
        assert!(matches!(v, FilterVerdict::Block(_)), "{v:?}");

        let mut volumes = vec![10.0; 7];
        volumes.push(40.0); // $2M → clears
        assert_eq!(
            check(&cfg, &closes, &[], &[], &volumes, 8760.0),
            FilterVerdict::Pass
        );
    }

    #[test]
    fn atr_percent_metric_measures_bar_range_against_price() {
        let cfg = MarketFilterConfig {
            enabled: true,
            volatility_metric: VolatilityMetric::AtrPercent,
            volatility_lookback_bars: 5,
            min_volatility: Some(0.02), // require ≥2% average bar range
            ..Default::default()
        };
        // Every bar spans exactly 1% of a flat $100 price → 1% ATR, blocked.
        let closes = vec![100.0; 10];
        let highs = vec![100.5; 10];
        let lows = vec![99.5; 10];
        let v = check(&cfg, &closes, &highs, &lows, &[], 8760.0);
        assert!(matches!(v, FilterVerdict::Block(_)), "{v:?}");

        // 4%-range bars clear the floor.
        let highs = vec![102.0; 10];
        let lows = vec![98.0; 10];
        assert_eq!(
            check(&cfg, &closes, &highs, &lows, &[], 8760.0),
            FilterVerdict::Pass
        );
    }

    #[test]
    fn both_bands_must_hold() {
        let cfg = MarketFilterConfig {
            enabled: true,
            volatility_lookback_bars: 10,
            min_volatility: Some(0.05),
            volume_lookback_bars: 10,
            min_volume: Some(1.5),
            ..Default::default()
        };
        let closes = zigzag(40, 0.005); // vol fine
        let mut volumes = vec![100.0; closes.len() - 1];
        volumes.push(50.0); // volume thin → blocked on the volume leg
        let v = check(&cfg, &closes, &[], &[], &volumes, 8760.0);
        match v {
            FilterVerdict::Block(r) => assert!(r.contains("Volume too thin"), "{r}"),
            other => panic!("expected volume block, got {other:?}"),
        }
    }

    #[test]
    fn required_bars_covers_the_longer_leg() {
        let cfg = MarketFilterConfig {
            enabled: true,
            volatility_lookback_bars: 50,
            min_volatility: Some(0.1),
            volume_lookback_bars: 200,
            min_volume: Some(1.0),
            ..Default::default()
        };
        assert_eq!(cfg.required_bars(), 201);
    }

    #[test]
    fn serde_round_trip_defaults_to_off() {
        let json = "{}";
        let cfg: MarketFilterConfig = serde_json::from_str(json).unwrap();
        assert!(!cfg.enabled);
        assert_eq!(cfg.volatility_lookback_bars, 30);
        assert_eq!(cfg.volume_lookback_bars, 20);

        let cfg = MarketFilterConfig {
            enabled: true,
            volatility_metric: VolatilityMetric::AtrPercent,
            volume_metric: VolumeMetric::QuoteNotional,
            min_volatility: Some(0.01),
            ..Default::default()
        };
        let s = serde_json::to_string(&cfg).unwrap();
        assert_eq!(serde_json::from_str::<MarketFilterConfig>(&s).unwrap(), cfg);
        assert!(s.contains("atr_percent"), "{s}");
        assert!(s.contains("quote_notional"), "{s}");
    }
}
