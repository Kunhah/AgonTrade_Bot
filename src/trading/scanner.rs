//! Market scanner / screener.
//!
//! Ranks a universe of symbols against indicator criteria — the "which markets
//! are worth looking at right now" question that both major competitors sell as
//! a metered feature (Cryptohopper prices it literally, as "market scanning
//! power of N bots").
//!
//! This module is deliberately **pure**: it takes already-fetched klines and
//! returns metrics and verdicts, with no network, database or clock access. All
//! I/O lives in `api::scanner`. That split is what makes the filter semantics
//! testable, which matters more here than usual — a screener that silently
//! computes the wrong RSI produces plausible-looking rankings that nobody can
//! spot by eye.
//!
//! # What this is not
//!
//! A scan result is a *shortlist*, not a signal and not an edge. Nothing here
//! has been walk-forward validated, and screening on an indicator is exactly
//! the kind of in-sample selection that manufactures false positives. The API
//! layer attaches that caveat to every response for the same reason the
//! research report ships a verdict: a number rendered without its epistemic
//! status gets read as a recommendation.

use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::brokers::traits::Kline;
use crate::trading::indicators::TechnicalIndicatorCalculator;

/// Upper bound on any user-supplied indicator period.
///
/// Two reasons, both load-bearing: a period longer than the kline window can
/// never produce a value (so it is a silent always-empty scan), and unbounded
/// periods let a caller drive allocation from the request body.
pub const MAX_PERIOD: usize = 500;

/// Minimum bars we require before computing anything. Below this, indicators
/// return noise that looks like data.
pub const MIN_BARS: usize = 30;

/// A quantity that can be screened on. Each variant carries its own period(s)
/// so a single scan can mix, say, RSI(14) and RSI(50).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "metric", rename_all = "snake_case")]
pub enum ScanMetric {
    /// Latest close.
    Price,
    /// Percent change over the last `period` bars.
    ChangePct { period: usize },
    /// Wilder RSI.
    Rsi { period: usize },
    /// Latest volume ÷ mean volume over `period`. The volume-spike screen.
    VolumeRatio { period: usize },
    /// ATR as a percentage of price — comparable across symbols, unlike raw
    /// ATR, which is why this is the volatility screen rather than `Atr`.
    AtrPct { period: usize },
    /// Trend strength (not direction).
    Adx { period: usize },
    /// Signed distance from SMA, in percent. Negative = below.
    SmaDistancePct { period: usize },
    /// Signed distance from EMA, in percent.
    EmaDistancePct { period: usize },
    /// Position within the Bollinger channel: 0 = lower band, 100 = upper.
    /// Values outside [0,100] mean price has broken out of the channel.
    BollingerPosition { period: usize },
    /// MACD histogram (macd − signal), as a percentage of price so it is
    /// comparable across symbols of wildly different notional.
    MacdHistogramPct { fast: usize, slow: usize, signal: usize },
    /// Position within the `period`-bar high/low range: 0 = at the low,
    /// 100 = at the high. The Donchian/breakout screen.
    RangePositionPct { period: usize },
}

impl ScanMetric {
    /// Longest lookback this metric needs. Used to reject a scan whose window
    /// is too short *before* fetching anything.
    pub fn required_bars(&self) -> usize {
        match self {
            ScanMetric::Price => 1,
            ScanMetric::ChangePct { period } => period + 1,
            ScanMetric::Rsi { period } => period + 1,
            ScanMetric::VolumeRatio { period } => *period,
            ScanMetric::AtrPct { period } => period + 1,
            // ADX consumes two smoothing passes.
            ScanMetric::Adx { period } => period * 2 + 1,
            ScanMetric::SmaDistancePct { period } => *period,
            ScanMetric::EmaDistancePct { period } => *period,
            ScanMetric::BollingerPosition { period } => *period,
            ScanMetric::MacdHistogramPct { slow, signal, .. } => slow + signal,
            ScanMetric::RangePositionPct { period } => *period,
        }
    }

    /// Reject nonsensical periods up front.
    ///
    /// `period == 0` is not merely useless — several indicator routines divide
    /// by the period, and `Decimal / 0` panics rather than returning inf. A
    /// panic in a scan worker would take down the request thread, so this is a
    /// safety check, not just input hygiene.
    pub fn validate(&self) -> Result<(), String> {
        let periods: Vec<(&str, usize)> = match self {
            ScanMetric::Price => vec![],
            ScanMetric::ChangePct { period }
            | ScanMetric::Rsi { period }
            | ScanMetric::VolumeRatio { period }
            | ScanMetric::AtrPct { period }
            | ScanMetric::Adx { period }
            | ScanMetric::SmaDistancePct { period }
            | ScanMetric::EmaDistancePct { period }
            | ScanMetric::BollingerPosition { period }
            | ScanMetric::RangePositionPct { period } => vec![("period", *period)],
            ScanMetric::MacdHistogramPct { fast, slow, signal } => {
                vec![("fast", *fast), ("slow", *slow), ("signal", *signal)]
            }
        };
        for (name, value) in periods {
            if value == 0 {
                return Err(format!("{name} must be greater than zero"));
            }
            if value > MAX_PERIOD {
                return Err(format!("{name} must be at most {MAX_PERIOD}"));
            }
        }
        if let ScanMetric::MacdHistogramPct { fast, slow, .. } = self {
            if fast >= slow {
                return Err("macd fast period must be shorter than slow".to_string());
            }
        }
        Ok(())
    }

    /// Stable key used in the response payload so clients can address a
    /// computed value without re-deriving the metric shape.
    pub fn key(&self) -> String {
        match self {
            ScanMetric::Price => "price".to_string(),
            ScanMetric::ChangePct { period } => format!("change_pct_{period}"),
            ScanMetric::Rsi { period } => format!("rsi_{period}"),
            ScanMetric::VolumeRatio { period } => format!("volume_ratio_{period}"),
            ScanMetric::AtrPct { period } => format!("atr_pct_{period}"),
            ScanMetric::Adx { period } => format!("adx_{period}"),
            ScanMetric::SmaDistancePct { period } => format!("sma_distance_pct_{period}"),
            ScanMetric::EmaDistancePct { period } => format!("ema_distance_pct_{period}"),
            ScanMetric::BollingerPosition { period } => format!("bollinger_position_{period}"),
            ScanMetric::MacdHistogramPct { fast, slow, signal } => {
                format!("macd_histogram_pct_{fast}_{slow}_{signal}")
            }
            ScanMetric::RangePositionPct { period } => format!("range_position_pct_{period}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanOp {
    Gt,
    Gte,
    Lt,
    Lte,
    Between,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ScanFilter {
    #[serde(flatten)]
    pub metric: ScanMetric,
    pub op: ScanOp,
    pub value: f64,
    /// Upper bound, required only for `Between`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value2: Option<f64>,
}

impl ScanFilter {
    pub fn validate(&self) -> Result<(), String> {
        self.metric.validate()?;
        if !self.value.is_finite() {
            return Err("filter value must be a finite number".to_string());
        }
        if self.op == ScanOp::Between {
            let upper = self
                .value2
                .ok_or_else(|| "'between' requires value2".to_string())?;
            if !upper.is_finite() {
                return Err("value2 must be a finite number".to_string());
            }
            if upper < self.value {
                return Err("value2 must be greater than or equal to value".to_string());
            }
        }
        Ok(())
    }

    /// `between` is inclusive at both ends — the reading a user expects from
    /// "RSI between 30 and 70".
    pub fn matches(&self, observed: f64) -> bool {
        match self.op {
            ScanOp::Gt => observed > self.value,
            ScanOp::Gte => observed >= self.value,
            ScanOp::Lt => observed < self.value,
            ScanOp::Lte => observed <= self.value,
            ScanOp::Between => match self.value2 {
                Some(upper) => observed >= self.value && observed <= upper,
                // Unreachable after `validate`, but a missing bound must never
                // silently degrade to "matches everything".
                None => false,
            },
        }
    }
}

/// Compute one metric from a kline window. `None` means "not enough data" and
/// is distinct from a computed zero — callers must not conflate them, so a
/// symbol with insufficient history is excluded rather than ranked at 0.
pub fn compute_metric(metric: &ScanMetric, klines: &[Kline]) -> Option<f64> {
    if klines.len() < MIN_BARS || klines.len() < metric.required_bars() {
        return None;
    }

    let mut calc = TechnicalIndicatorCalculator::default();
    for kline in klines {
        calc.add_price_data(kline.open, kline.close, kline.volume, kline.high, kline.low);
    }

    let last_close = klines.last()?.close;
    let price = to_f64(last_close)?;
    if price <= 0.0 {
        return None;
    }

    match *metric {
        ScanMetric::Price => Some(price),

        ScanMetric::ChangePct { period } => {
            let past = klines.get(klines.len().checked_sub(period + 1)?)?.close;
            let past = to_f64(past)?;
            if past == 0.0 {
                return None;
            }
            Some((price - past) / past * 100.0)
        }

        ScanMetric::Rsi { period } => calc.calculate_rsi_wilder(period).and_then(to_f64),

        ScanMetric::VolumeRatio { period } => {
            let start = klines.len().checked_sub(period)?;
            let window = &klines[start..];
            let total: f64 = window.iter().filter_map(|k| to_f64(k.volume)).sum();
            let mean = total / window.len() as f64;
            if mean <= 0.0 {
                // A dead market has no meaningful volume ratio. Returning 0
                // would rank it as "quietest", which is a claim we cannot make.
                return None;
            }
            let latest = to_f64(klines.last()?.volume)?;
            Some(latest / mean)
        }

        ScanMetric::AtrPct { period } => {
            let atr = to_f64(calc.calculate_atr(period)?)?;
            Some(atr / price * 100.0)
        }

        ScanMetric::Adx { period } => calc.calculate_adx(period).and_then(to_f64),

        ScanMetric::SmaDistancePct { period } => {
            let sma = to_f64(calc.calculate_sma(period)?)?;
            if sma == 0.0 {
                return None;
            }
            Some((price - sma) / sma * 100.0)
        }

        ScanMetric::EmaDistancePct { period } => {
            let ema = to_f64(calc.calculate_ema_with_period(period)?)?;
            if ema == 0.0 {
                return None;
            }
            Some((price - ema) / ema * 100.0)
        }

        ScanMetric::BollingerPosition { period } => {
            let (upper, _middle, lower) = calc.calculate_bollinger_bands(period, 2.0)?;
            let upper = to_f64(upper)?;
            let lower = to_f64(lower)?;
            let width = upper - lower;
            if width <= 0.0 {
                // Zero-width channel = a flat window. Position is undefined,
                // not "at the bottom".
                return None;
            }
            Some((price - lower) / width * 100.0)
        }

        ScanMetric::MacdHistogramPct { fast, slow, signal } => {
            let (macd, signal_line, _hist) = calc.calculate_macd(fast, slow, signal)?;
            let histogram = to_f64(macd - signal_line)?;
            Some(histogram / price * 100.0)
        }

        ScanMetric::RangePositionPct { period } => {
            let start = klines.len().checked_sub(period)?;
            let window = &klines[start..];
            let high = window
                .iter()
                .filter_map(|k| to_f64(k.high))
                .fold(f64::NEG_INFINITY, f64::max);
            let low = window
                .iter()
                .filter_map(|k| to_f64(k.low))
                .fold(f64::INFINITY, f64::min);
            let range = high - low;
            if !range.is_finite() || range <= 0.0 {
                return None;
            }
            Some((price - low) / range * 100.0)
        }
    }
}

/// One symbol's scan outcome.
#[derive(Debug, Clone, Serialize)]
pub struct ScanRow {
    pub symbol: String,
    /// Every metric referenced by the scan, keyed by `ScanMetric::key()`.
    pub metrics: std::collections::BTreeMap<String, f64>,
    pub bars_used: usize,
}

/// Evaluate one symbol against all filters.
///
/// Returns `None` when any referenced metric is uncomputable. That is a
/// deliberate all-or-nothing rule: partially-evaluated rows would silently pass
/// filters they were never actually tested against.
pub fn evaluate_symbol(
    symbol: &str,
    klines: &[Kline],
    filters: &[ScanFilter],
    extra_metrics: &[ScanMetric],
) -> Option<ScanRow> {
    let mut metrics = std::collections::BTreeMap::new();

    for filter in filters {
        let observed = compute_metric(&filter.metric, klines)?;
        if !filter.matches(observed) {
            return None;
        }
        metrics.insert(filter.metric.key(), observed);
    }

    // Extras are reported but never gate inclusion — they exist so a caller can
    // sort or display on something it did not filter by.
    for metric in extra_metrics {
        if let Some(value) = compute_metric(metric, klines) {
            metrics.insert(metric.key(), value);
        }
    }

    Some(ScanRow {
        symbol: symbol.to_string(),
        metrics,
        bars_used: klines.len(),
    })
}

/// Rank rows by a metric key. Rows missing the key sort last regardless of
/// direction — "no value" is never better than a value.
pub fn rank_rows(rows: &mut [ScanRow], sort_key: &str, descending: bool) {
    rows.sort_by(|a, b| {
        let left = a.metrics.get(sort_key);
        let right = b.metrics.get(sort_key);
        match (left, right) {
            (Some(l), Some(r)) => {
                let ordering = l.partial_cmp(r).unwrap_or(std::cmp::Ordering::Equal);
                if descending { ordering.reverse() } else { ordering }
            }
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            // Stable tiebreak so repeated scans of the same data return the
            // same order — a screener that reshuffles between refreshes reads
            // as broken even when the numbers are right.
            (None, None) => a.symbol.cmp(&b.symbol),
        }
    });
}

fn to_f64(value: Decimal) -> Option<f64> {
    let value = value.to_f64()?;
    value.is_finite().then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kline(open: f64, high: f64, low: f64, close: f64, volume: f64) -> Kline {
        Kline {
            open_time: 0,
            open: Decimal::try_from(open).unwrap(),
            high: Decimal::try_from(high).unwrap(),
            low: Decimal::try_from(low).unwrap(),
            close: Decimal::try_from(close).unwrap(),
            volume: Decimal::try_from(volume).unwrap(),
            close_time: 0,
        }
    }

    /// A rising series with enough bars for every indicator under test.
    fn rising_series(len: usize) -> Vec<Kline> {
        (0..len)
            .map(|i| {
                let base = 100.0 + i as f64;
                kline(base, base + 1.0, base - 1.0, base + 0.5, 1_000.0)
            })
            .collect()
    }

    fn flat_series(len: usize) -> Vec<Kline> {
        (0..len)
            .map(|_| kline(100.0, 100.0, 100.0, 100.0, 1_000.0))
            .collect()
    }

    #[test]
    fn zero_period_is_rejected() {
        // Not cosmetic: several indicator routines divide by the period and
        // `Decimal / 0` panics.
        assert!(ScanMetric::Rsi { period: 0 }.validate().is_err());
        assert!(ScanMetric::BollingerPosition { period: 0 }.validate().is_err());
        assert!(ScanMetric::Adx { period: 0 }.validate().is_err());
    }

    #[test]
    fn oversized_period_is_rejected() {
        assert!(
            ScanMetric::Rsi {
                period: MAX_PERIOD + 1
            }
            .validate()
            .is_err()
        );
        assert!(ScanMetric::Rsi { period: MAX_PERIOD }.validate().is_ok());
    }

    #[test]
    fn macd_requires_fast_shorter_than_slow() {
        assert!(
            ScanMetric::MacdHistogramPct {
                fast: 26,
                slow: 12,
                signal: 9
            }
            .validate()
            .is_err()
        );
        assert!(
            ScanMetric::MacdHistogramPct {
                fast: 12,
                slow: 26,
                signal: 9
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn between_requires_an_upper_bound() {
        let filter = ScanFilter {
            metric: ScanMetric::Rsi { period: 14 },
            op: ScanOp::Between,
            value: 30.0,
            value2: None,
        };
        assert!(filter.validate().is_err());
    }

    #[test]
    fn between_rejects_inverted_bounds() {
        let filter = ScanFilter {
            metric: ScanMetric::Rsi { period: 14 },
            op: ScanOp::Between,
            value: 70.0,
            value2: Some(30.0),
        };
        assert!(filter.validate().is_err());
    }

    #[test]
    fn between_is_inclusive() {
        let filter = ScanFilter {
            metric: ScanMetric::Rsi { period: 14 },
            op: ScanOp::Between,
            value: 30.0,
            value2: Some(70.0),
        };
        assert!(filter.matches(30.0), "lower bound is inclusive");
        assert!(filter.matches(70.0), "upper bound is inclusive");
        assert!(filter.matches(50.0));
        assert!(!filter.matches(29.9));
        assert!(!filter.matches(70.1));
    }

    #[test]
    fn a_between_filter_missing_its_bound_matches_nothing() {
        // Fail closed. Matching everything would quietly widen a scan the user
        // believes is narrow.
        let filter = ScanFilter {
            metric: ScanMetric::Rsi { period: 14 },
            op: ScanOp::Between,
            value: 30.0,
            value2: None,
        };
        assert!(!filter.matches(50.0));
    }

    #[test]
    fn comparison_operators_are_strict_where_advertised() {
        let base = ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Gt,
            value: 100.0,
            value2: None,
        };
        assert!(!base.matches(100.0), "gt must exclude equality");
        assert!(base.matches(100.1));

        let gte = ScanFilter { op: ScanOp::Gte, ..base };
        assert!(gte.matches(100.0), "gte must include equality");

        let lt = ScanFilter { op: ScanOp::Lt, ..base };
        assert!(!lt.matches(100.0));
        assert!(lt.matches(99.9));

        let lte = ScanFilter { op: ScanOp::Lte, ..base };
        assert!(lte.matches(100.0));
    }

    #[test]
    fn too_few_bars_yields_no_metric() {
        let klines = rising_series(MIN_BARS - 1);
        assert!(compute_metric(&ScanMetric::Price, &klines).is_none());
    }

    #[test]
    fn metric_needing_more_bars_than_supplied_yields_none() {
        let klines = rising_series(40);
        // 40 bars cannot support ADX(30), which needs 2*30+1.
        assert!(compute_metric(&ScanMetric::Adx { period: 30 }, &klines).is_none());
    }

    #[test]
    fn change_pct_measures_the_right_window() {
        let klines = rising_series(60);
        // Closes rise by exactly 1.0 per bar, so over 10 bars the move is
        // 10 / close[n-11] * 100.
        let value = compute_metric(&ScanMetric::ChangePct { period: 10 }, &klines).unwrap();
        let last = 100.0 + 59.0 + 0.5;
        let past = 100.0 + 49.0 + 0.5;
        let expected = (last - past) / past * 100.0;
        assert!(
            (value - expected).abs() < 1e-9,
            "got {value}, expected {expected}"
        );
    }

    #[test]
    fn range_position_is_100_at_the_high_and_0_at_the_low() {
        // Monotonic rise ⇒ the last close sits at the top of the window.
        let rising = rising_series(60);
        let top = compute_metric(&ScanMetric::RangePositionPct { period: 20 }, &rising).unwrap();
        assert!(top > 90.0, "expected near the range high, got {top}");

        let falling: Vec<Kline> = rising.iter().rev().cloned().collect();
        let bottom =
            compute_metric(&ScanMetric::RangePositionPct { period: 20 }, &falling).unwrap();
        assert!(bottom < 10.0, "expected near the range low, got {bottom}");
    }

    #[test]
    fn volume_ratio_is_one_for_constant_volume() {
        let klines = flat_series(60);
        let value = compute_metric(&ScanMetric::VolumeRatio { period: 20 }, &klines).unwrap();
        assert!((value - 1.0).abs() < 1e-9, "got {value}");
    }

    #[test]
    fn degenerate_inputs_yield_none_rather_than_a_misleading_zero() {
        // A flat series has zero Bollinger width and zero range. Reporting 0
        // would rank these symbols as "at the bottom of the channel", which is
        // a claim the data does not support.
        let flat = flat_series(60);
        assert!(compute_metric(&ScanMetric::BollingerPosition { period: 20 }, &flat).is_none());
        assert!(compute_metric(&ScanMetric::RangePositionPct { period: 20 }, &flat).is_none());
    }

    #[test]
    fn evaluate_symbol_excludes_when_any_filter_fails() {
        let klines = rising_series(60);
        let filters = vec![ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Lt,
            value: 1.0,
            value2: None,
        }];
        assert!(evaluate_symbol("BTCUSDT", &klines, &filters, &[]).is_none());
    }

    #[test]
    fn evaluate_symbol_excludes_when_a_metric_is_uncomputable() {
        // All-or-nothing: a row must never pass a filter it was not tested
        // against.
        let klines = rising_series(40);
        let filters = vec![ScanFilter {
            metric: ScanMetric::Adx { period: 30 },
            op: ScanOp::Gt,
            value: 0.0,
            value2: None,
        }];
        assert!(evaluate_symbol("BTCUSDT", &klines, &filters, &[]).is_none());
    }

    #[test]
    fn evaluate_symbol_reports_every_referenced_metric() {
        let klines = rising_series(60);
        let filters = vec![ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Gt,
            value: 1.0,
            value2: None,
        }];
        let extras = vec![ScanMetric::ChangePct { period: 5 }];
        let row = evaluate_symbol("BTCUSDT", &klines, &filters, &extras).unwrap();
        assert!(row.metrics.contains_key("price"));
        assert!(row.metrics.contains_key("change_pct_5"));
        assert_eq!(row.bars_used, 60);
    }

    #[test]
    fn extra_metrics_never_gate_inclusion() {
        // An uncomputable extra must not drop a row that passed its filters.
        let klines = rising_series(40);
        let filters = vec![ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Gt,
            value: 1.0,
            value2: None,
        }];
        let extras = vec![ScanMetric::Adx { period: 30 }];
        let row = evaluate_symbol("BTCUSDT", &klines, &filters, &extras).unwrap();
        assert!(row.metrics.contains_key("price"));
        assert!(!row.metrics.contains_key("adx_30"));
    }

    fn row(symbol: &str, key: &str, value: Option<f64>) -> ScanRow {
        let mut metrics = std::collections::BTreeMap::new();
        if let Some(value) = value {
            metrics.insert(key.to_string(), value);
        }
        ScanRow {
            symbol: symbol.to_string(),
            metrics,
            bars_used: 60,
        }
    }

    #[test]
    fn ranking_sorts_descending_and_ascending() {
        let mut rows = vec![
            row("A", "price", Some(1.0)),
            row("B", "price", Some(3.0)),
            row("C", "price", Some(2.0)),
        ];
        rank_rows(&mut rows, "price", true);
        assert_eq!(
            rows.iter().map(|r| r.symbol.as_str()).collect::<Vec<_>>(),
            vec!["B", "C", "A"]
        );
        rank_rows(&mut rows, "price", false);
        assert_eq!(
            rows.iter().map(|r| r.symbol.as_str()).collect::<Vec<_>>(),
            vec!["A", "C", "B"]
        );
    }

    #[test]
    fn rows_missing_the_sort_key_go_last_in_both_directions() {
        let mut rows = vec![
            row("missing", "price", None),
            row("has", "price", Some(1.0)),
        ];
        rank_rows(&mut rows, "price", true);
        assert_eq!(rows[0].symbol, "has");
        rank_rows(&mut rows, "price", false);
        assert_eq!(rows[0].symbol, "has", "missing must stay last ascending too");
    }

    #[test]
    fn ranking_is_stable_for_rows_without_the_key() {
        let mut rows = vec![
            row("Z", "price", None),
            row("A", "price", None),
            row("M", "price", None),
        ];
        rank_rows(&mut rows, "price", true);
        assert_eq!(
            rows.iter().map(|r| r.symbol.as_str()).collect::<Vec<_>>(),
            vec!["A", "M", "Z"],
            "repeated scans must not reshuffle"
        );
    }

    #[test]
    fn metric_keys_are_distinct_per_period() {
        assert_ne!(
            ScanMetric::Rsi { period: 14 }.key(),
            ScanMetric::Rsi { period: 50 }.key(),
            "a scan must be able to mix two periods of one indicator"
        );
    }

    #[test]
    fn filter_deserializes_from_the_flat_wire_shape() {
        let filter: ScanFilter =
            serde_json::from_str(r#"{"metric":"rsi","period":14,"op":"lt","value":30}"#).unwrap();
        assert_eq!(filter.metric, ScanMetric::Rsi { period: 14 });
        assert_eq!(filter.op, ScanOp::Lt);
        assert_eq!(filter.value, 30.0);
    }

    #[test]
    fn non_finite_filter_values_are_rejected() {
        let filter = ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Gt,
            value: f64::NAN,
            value2: None,
        };
        assert!(filter.validate().is_err());
    }
}
