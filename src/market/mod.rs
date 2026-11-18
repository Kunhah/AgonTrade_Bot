//! Live derivatives, order-flow and on-chain analytics.
//!
//! This is the module tree behind the market-analytics surface — the
//! heatmaps, liquidation maps, order-flow reads and cross-venue comparisons
//! that the crypto-analytics terminals sell as their product. It is separate
//! from `trading::` because nothing here places an order or manages a
//! position: every function reads public venue data and returns a
//! measurement.
//!
//! # The rule this module is built around
//!
//! **Every number says where it came from.** A terminal that renders an
//! estimate and an observation in the same colour is not showing you data, it
//! is showing you a picture. So every response carries a [`Provenance`], and
//! the three kinds are kept apart on purpose:
//!
//! * `Observed` — the venue reported this. Trades, depth, open interest,
//!   funding, long/short ratios.
//! * `Derived` — arithmetic on observed values. CVD, volume profile, an RSI
//!   heatmap, a correlation matrix.
//! * `Modelled` — an assumption was required. Liquidation *levels* are the
//!   central case: no venue publishes where positions get liquidated, so a
//!   "liquidation heatmap" is a leverage assumption applied to open interest.
//!   It is a useful model and it is not data, and this module will not let a
//!   client render it as if it were.
//!
//! # Coverage is reported, never faked
//!
//! When a venue is missing an endpoint, rate-limits us, or has no history for
//! a symbol, the response says so in [`Coverage`] rather than quietly
//! returning a shorter series that looks complete.

pub mod ai_news;
pub mod cache;
pub mod collector;
pub mod community;
pub mod derivatives;
pub mod fear_greed;
pub mod heatmaps;
pub mod liquidations;
pub mod news;
pub mod orderflow;
pub mod reports;
pub mod sentiment;
pub mod sources;
pub mod tools;
pub mod whales;

use serde::{Deserialize, Serialize};

/// The standing caveat on everything this module returns.
pub const DISCLAIMER: &str = "Measurements of public market data, not signals, recommendations or forecasts. \
Derived figures are arithmetic on observed values; modelled figures required an assumption, which is stated with them. \
Nothing here has been walk-forward validated as an edge.";

/// Where a number came from. See the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Provenance {
    /// Reported by the venue.
    Observed,
    /// Computed from observed values, with no assumption beyond arithmetic.
    Derived,
    /// Required an assumption that the market does not publish.
    Modelled,
}

impl Provenance {
    pub fn as_str(self) -> &'static str {
        match self {
            Provenance::Observed => "observed",
            Provenance::Derived => "derived",
            Provenance::Modelled => "modelled",
        }
    }
}

/// What a response actually managed to cover.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Coverage {
    /// Venues that answered.
    pub venues_ok: Vec<String>,
    /// Venues that were asked and did not answer, with the reason.
    pub venues_failed: Vec<VenueFailure>,
    /// Symbols asked for that no venue could serve.
    pub symbols_missing: Vec<String>,
    /// True when the window requested reaches further back than the data
    /// available, so the result describes a shorter period than was asked for.
    pub window_truncated: bool,
    /// Human sentence summarising the two lists above, for a UI that has room
    /// for one line rather than a table.
    pub statement: String,
}

impl Coverage {
    pub fn complete(venues: &[&str]) -> Self {
        Coverage {
            venues_ok: venues.iter().map(|venue| venue.to_string()).collect(),
            venues_failed: Vec::new(),
            symbols_missing: Vec::new(),
            window_truncated: false,
            statement: format!("Complete: {}.", venues.join(", ")),
        }
    }

    /// Recompute `statement` from the lists. Call after mutating them.
    pub fn summarise(&mut self) {
        let mut parts = Vec::new();
        if !self.venues_ok.is_empty() {
            parts.push(format!("{} answered", self.venues_ok.join(", ")));
        }
        if !self.venues_failed.is_empty() {
            parts.push(format!(
                "{} did not ({})",
                self.venues_failed.iter().map(|failure| failure.venue.as_str()).collect::<Vec<_>>().join(", "),
                self.venues_failed
                    .first()
                    .map(|failure| failure.reason.as_str())
                    .unwrap_or("unknown")
            ));
        }
        if !self.symbols_missing.is_empty() {
            parts.push(format!("no data for {}", self.symbols_missing.join(", ")));
        }
        if self.window_truncated {
            parts.push("the window was shortened to the history available".to_string());
        }
        self.statement = if parts.is_empty() {
            "Complete.".to_string()
        } else {
            format!("{}.", parts.join("; "))
        };
    }

    pub fn is_empty_result(&self) -> bool {
        self.venues_ok.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueFailure {
    pub venue: String,
    pub reason: String,
}

/// A single scalar with its provenance and units attached.
///
/// Verbose compared with a bare `f64`, and that is the point: the places this
/// module has been wrong in review have all been places where a modelled
/// number was rendered next to an observed one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Measure {
    pub key: String,
    pub value: Option<f64>,
    /// e.g. `usd`, `pct`, `ratio`, `contracts`, `bps`.
    pub unit: String,
    pub provenance: Provenance,
    /// Present when `value` is `None`, explaining why.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    /// The assumption behind a `Modelled` value. Required for that variant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assumption: Option<String>,
}

impl Measure {
    pub fn observed(key: &str, value: f64, unit: &str) -> Self {
        Measure {
            key: key.to_string(),
            value: value.is_finite().then_some(value),
            unit: unit.to_string(),
            provenance: Provenance::Observed,
            unavailable_reason: (!value.is_finite()).then(|| "The venue returned a non-finite value.".to_string()),
            assumption: None,
        }
    }

    pub fn derived(key: &str, value: f64, unit: &str) -> Self {
        Measure {
            key: key.to_string(),
            value: value.is_finite().then_some(value),
            unit: unit.to_string(),
            provenance: Provenance::Derived,
            unavailable_reason: (!value.is_finite()).then(|| "The inputs did not produce a finite value.".to_string()),
            assumption: None,
        }
    }

    pub fn modelled(key: &str, value: f64, unit: &str, assumption: &str) -> Self {
        Measure {
            key: key.to_string(),
            value: value.is_finite().then_some(value),
            unit: unit.to_string(),
            provenance: Provenance::Modelled,
            unavailable_reason: (!value.is_finite()).then(|| "The model did not produce a finite value.".to_string()),
            assumption: Some(assumption.to_string()),
        }
    }

    pub fn unavailable(key: &str, unit: &str, reason: &str) -> Self {
        Measure {
            key: key.to_string(),
            value: None,
            unit: unit.to_string(),
            provenance: Provenance::Observed,
            unavailable_reason: Some(reason.to_string()),
            assumption: None,
        }
    }
}

/// Reject anything that is not a plain exchange symbol.
///
/// These strings are interpolated into upstream URLs and, in the
/// collector-backed paths, into filesystem paths. One validator, applied at
/// every entry point.
pub fn validate_symbol(symbol: &str) -> Result<String, String> {
    let upper = symbol.trim().to_uppercase();
    if upper.is_empty() || upper.len() > 24 {
        return Err(format!("`{symbol}` is not a usable symbol."));
    }
    if !upper.chars().all(|character| character.is_ascii_alphanumeric() || character == '-') {
        return Err(format!("`{symbol}` contains characters that are not valid in a symbol."));
    }
    Ok(upper)
}

/// Parse and bound a comma-separated symbol list.
pub fn parse_symbols(raw: Option<&str>, default: &[&str], max: usize) -> Result<Vec<String>, String> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(default.iter().map(|symbol| symbol.to_string()).collect());
    };
    let mut symbols = Vec::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let symbol = validate_symbol(part)?;
        if !symbols.contains(&symbol) {
            symbols.push(symbol);
        }
    }
    if symbols.is_empty() {
        return Err("No usable symbols in that list.".to_string());
    }
    if symbols.len() > max {
        return Err(format!("At most {max} symbols per request; {} were given.", symbols.len()));
    }
    Ok(symbols)
}

/// Wall-clock milliseconds.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Sorted-slice percentile with linear interpolation.
pub fn percentile(sorted: &[f64], percent: f64) -> f64 {
    crate::trading::patterns::percentile(sorted, percent)
}

/// Population standard deviation, or `None` for fewer than two points.
pub fn stddev(values: &[f64]) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let variance = values.iter().map(|value| (value - mean).powi(2)).sum::<f64>() / values.len() as f64;
    variance.is_finite().then(|| variance.sqrt())
}

/// Z-score of the last value against the series it belongs to.
///
/// Returns `None` for a constant series rather than dividing by zero, which
/// would otherwise surface as an infinite "extreme reading" every time a
/// market went quiet.
pub fn z_score(values: &[f64]) -> Option<f64> {
    let last = *values.last()?;
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let deviation = stddev(values)?;
    (deviation > 0.0).then(|| (last - mean) / deviation)
}

/// Pearson correlation. `None` when either series is constant or the lengths
/// disagree.
pub fn correlation(left: &[f64], right: &[f64]) -> Option<f64> {
    if left.len() != right.len() || left.len() < 3 {
        return None;
    }
    let count = left.len() as f64;
    let mean_left = left.iter().sum::<f64>() / count;
    let mean_right = right.iter().sum::<f64>() / count;
    let mut covariance = 0.0;
    let mut variance_left = 0.0;
    let mut variance_right = 0.0;
    for (a, b) in left.iter().zip(right.iter()) {
        let da = a - mean_left;
        let db = b - mean_right;
        covariance += da * db;
        variance_left += da * da;
        variance_right += db * db;
    }
    if variance_left <= 0.0 || variance_right <= 0.0 {
        return None;
    }
    let value = covariance / (variance_left.sqrt() * variance_right.sqrt());
    value.is_finite().then_some(value)
}

/// Simple returns from a price series.
pub fn returns(prices: &[f64]) -> Vec<f64> {
    prices
        .windows(2)
        .filter_map(|pair| {
            if pair[0] > 0.0 {
                let value = pair[1] / pair[0] - 1.0;
                value.is_finite().then_some(value)
            } else {
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_are_normalised_and_bounded() {
        assert_eq!(validate_symbol(" btcusdt ").expect("ok"), "BTCUSDT");
        assert!(validate_symbol("../../etc/passwd").is_err());
        assert!(validate_symbol("BTC/USDT").is_err());
        assert!(validate_symbol("").is_err());
        assert!(validate_symbol(&"A".repeat(40)).is_err());
    }

    #[test]
    fn symbol_lists_deduplicate_and_respect_the_cap() {
        let parsed = parse_symbols(Some("btcusdt, ETHUSDT ,btcusdt"), &["X"], 10).expect("ok");
        assert_eq!(parsed, vec!["BTCUSDT", "ETHUSDT"]);
        assert_eq!(parse_symbols(None, &["BTCUSDT"], 10).expect("ok"), vec!["BTCUSDT"]);
        assert!(parse_symbols(Some("A,B,C"), &[], 2).is_err());
    }

    #[test]
    fn a_constant_series_has_no_z_score_rather_than_an_infinite_one() {
        assert_eq!(z_score(&[5.0, 5.0, 5.0, 5.0]), None);
        assert!(z_score(&[1.0, 2.0, 3.0, 10.0]).expect("z") > 1.0);
    }

    #[test]
    fn correlation_refuses_mismatched_or_constant_inputs() {
        assert_eq!(correlation(&[1.0, 2.0, 3.0], &[1.0, 2.0]), None);
        assert_eq!(correlation(&[1.0, 1.0, 1.0], &[1.0, 2.0, 3.0]), None);
        let perfect = correlation(&[1.0, 2.0, 3.0, 4.0], &[2.0, 4.0, 6.0, 8.0]).expect("r");
        assert!((perfect - 1.0).abs() < 1e-9);
        let inverse = correlation(&[1.0, 2.0, 3.0, 4.0], &[8.0, 6.0, 4.0, 2.0]).expect("r");
        assert!((inverse + 1.0).abs() < 1e-9);
    }

    #[test]
    fn a_modelled_measure_must_carry_its_assumption() {
        let measure = Measure::modelled("liq_level", 100.0, "usd", "25x leverage bucket");
        assert_eq!(measure.provenance, Provenance::Modelled);
        assert!(measure.assumption.is_some());
        assert!(Measure::observed("oi", 1.0, "usd").assumption.is_none());
    }

    #[test]
    fn a_non_finite_value_becomes_unavailable_rather_than_nan() {
        let measure = Measure::derived("ratio", f64::INFINITY, "ratio");
        assert!(measure.value.is_none());
        assert!(measure.unavailable_reason.is_some());
    }

    #[test]
    fn coverage_summarises_what_was_missed() {
        let mut coverage = Coverage::complete(&["binance"]);
        coverage.venues_failed.push(VenueFailure { venue: "bybit".into(), reason: "timeout".into() });
        coverage.window_truncated = true;
        coverage.summarise();
        assert!(coverage.statement.contains("bybit"));
        assert!(coverage.statement.contains("shortened"));
    }
}
