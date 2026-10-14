//! Sentiment entry gate — "only open new positions while the market's
//! sentiment index is inside this band".
//!
//! Reads the platform's computed index ([`crate::market::fear_greed`]), the
//! same cached reading the dashboard shows, so what a user sees on the panel
//! is what their bot acted on.
//!
//! Design notes, matching [`crate::trading::market_filter`]:
//!
//! * **Entries only.** Exits, and protective exits in particular, are never
//!   held by this gate. A sentiment reading is a reason not to *add* risk; it
//!   is never a reason to refuse to take risk off.
//! * **Fail-closed by default.** When the index can't be computed, or its
//!   confidence is below the user's floor, entries are held and the journal
//!   says why. `when_unavailable: allow` opts out.
//! * **No forecast.** The index has no predictive validation. Gating on it
//!   concentrates a strategy into the conditions the user chose; it does not
//!   create an edge. A typical use is contrarian hygiene: don't open new
//!   longs into extreme greed with longs crowded.
//! * **Not backtestable.** Breadth, positioning and news have no stored
//!   history at the resolution a backtest needs, so a backtest cannot replay
//!   this gate. Backtests run without it and say so in their notes, rather
//!   than replaying a price-only imitation of an index the live bot never
//!   reads.

use serde::{Deserialize, Serialize};

use crate::market::fear_greed::{self, SentimentIndex};
use crate::market::sources::Venue;

/// What to do when there is no usable reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WhenUnavailable {
    /// Hold entries until a reading is available (fail-closed).
    #[default]
    Hold,
    /// Trade as if the gate were off.
    Allow,
}

/// User-settable sentiment gate. Rides on `indicator_config.sentiment_filter`.
/// Every bound is optional; an enabled gate with no bound set does nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct SentimentFilterConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Hold entries while the index is below this (0–100). E.g. 25 to stay
    /// out of capitulation.
    #[serde(default)]
    pub min_index: Option<f64>,
    /// Hold entries while the index is above this (0–100). E.g. 80 to stop
    /// chasing euphoria.
    #[serde(default)]
    pub max_index: Option<f64>,
    /// Treat a reading below this confidence (0–100, see
    /// [`fear_greed::TradingRead::confidence`]) as unavailable.
    #[serde(default)]
    pub min_confidence: Option<f64>,
    /// Hold entries while funding and positioning both say longs are crowded,
    /// whatever the index value.
    #[serde(default)]
    pub avoid_crowded_longs: bool,
    #[serde(default)]
    pub when_unavailable: WhenUnavailable,
}

impl SentimentFilterConfig {
    pub fn is_active(&self) -> bool {
        self.enabled && (self.min_index.is_some() || self.max_index.is_some() || self.avoid_crowded_longs)
    }

    /// Reject nonsense before it is persisted: a band that excludes
    /// everything would silently stop a bot from ever trading.
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("min_index", self.min_index),
            ("max_index", self.max_index),
            ("min_confidence", self.min_confidence),
        ] {
            if let Some(value) = value {
                if !(0.0..=100.0).contains(&value) {
                    return Err(format!("sentiment_filter.{name} must be between 0 and 100, got {value}"));
                }
            }
        }
        if let (Some(min), Some(max)) = (self.min_index, self.max_index) {
            if min >= max {
                return Err(format!(
                    "sentiment_filter.min_index ({min}) must be below max_index ({max}), or the bot could never enter"
                ));
            }
        }
        Ok(())
    }
}

/// Decide whether `index` lets the bot open a position. `None` = allowed.
/// Pure, so every branch is unit-tested without the network.
pub fn evaluate(cfg: &SentimentFilterConfig, index: &SentimentIndex) -> Option<String> {
    if !cfg.is_active() {
        return None;
    }
    let unavailable = |why: String| match cfg.when_unavailable {
        WhenUnavailable::Hold => Some(format!("{why} — holding entries until it is (fail-closed)")),
        WhenUnavailable::Allow => None,
    };
    let Some(value) = index.value else {
        return unavailable("Sentiment index unavailable: none of its inputs could be fetched".into());
    };
    let confidence = index.trading.as_ref().map(|t| t.confidence);
    if let (Some(floor), Some(confidence)) = (cfg.min_confidence, confidence) {
        if confidence < floor {
            return unavailable(format!(
                "Sentiment index {value:.0} has confidence {confidence:.0}, below your floor of {floor:.0}"
            ));
        }
    }
    if let Some(min) = cfg.min_index {
        if value < min {
            return Some(format!(
                "Sentiment index {value:.0} ({}) is below your minimum of {min:.0}",
                index.label.replace('_', " ")
            ));
        }
    }
    if let Some(max) = cfg.max_index {
        if value > max {
            return Some(format!(
                "Sentiment index {value:.0} ({}) is above your maximum of {max:.0}",
                index.label.replace('_', " ")
            ));
        }
    }
    if cfg.avoid_crowded_longs && index.trading.as_ref().is_some_and(|t| t.crowding == "longs_crowded") {
        return Some(format!(
            "Longs are crowded (funding and positioning both unusually long) with the index at {value:.0}"
        ));
    }
    None
}

/// The live check: today's cached index, evaluated against `cfg`.
pub async fn check(cfg: &SentimentFilterConfig) -> Option<String> {
    if !cfg.is_active() {
        return None;
    }
    let index = fear_greed::cached(Venue::Binance, 50).await;
    evaluate(cfg, &index)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::fear_greed::TradingRead;
    use crate::market::{Coverage, Provenance};

    fn index(value: Option<f64>, confidence: f64, crowding: &str) -> SentimentIndex {
        SentimentIndex {
            generated_at_ms: 0,
            value,
            label: fear_greed::classify(value),
            provenance: Provenance::Derived,
            components: Vec::new(),
            external: None,
            disagreement: None,
            trading: value.map(|_| TradingRead {
                weight_available_pct: 100.0,
                dispersion: Some(10.0),
                agreement: "agree".into(),
                confidence,
                crowding: crowding.into(),
                regime: String::new(),
                reading: String::new(),
            }),
            history: Vec::new(),
            change_1h: None,
            change_24h: None,
            method: String::new(),
            coverage: Coverage::default(),
            caveat: String::new(),
        }
    }

    fn band(min: Option<f64>, max: Option<f64>) -> SentimentFilterConfig {
        SentimentFilterConfig { enabled: true, min_index: min, max_index: max, ..Default::default() }
    }

    #[test]
    fn a_disabled_or_empty_gate_never_holds() {
        let off = SentimentFilterConfig { enabled: false, max_index: Some(10.0), ..Default::default() };
        assert!(!off.is_active());
        assert_eq!(evaluate(&off, &index(Some(90.0), 100.0, "balanced")), None);
        let empty = SentimentFilterConfig { enabled: true, ..Default::default() };
        assert!(!empty.is_active());
    }

    #[test]
    fn the_band_holds_entries_outside_it() {
        let cfg = band(Some(25.0), Some(80.0));
        assert_eq!(evaluate(&cfg, &index(Some(50.0), 100.0, "balanced")), None);
        let high = evaluate(&cfg, &index(Some(85.0), 100.0, "balanced")).expect("held");
        assert!(high.contains("above your maximum of 80"), "{high}");
        assert!(high.contains("extreme greed"), "{high}");
        assert!(evaluate(&cfg, &index(Some(20.0), 100.0, "balanced")).is_some());
    }

    #[test]
    fn crowded_longs_hold_entries_inside_the_band() {
        let cfg = SentimentFilterConfig { enabled: true, avoid_crowded_longs: true, ..Default::default() };
        assert!(evaluate(&cfg, &index(Some(60.0), 100.0, "longs_crowded")).is_some());
        assert_eq!(evaluate(&cfg, &index(Some(60.0), 100.0, "shorts_crowded")), None);
    }

    #[test]
    fn no_reading_fails_closed_unless_the_user_opted_out() {
        let mut cfg = band(None, Some(80.0));
        let held = evaluate(&cfg, &index(None, 0.0, "balanced")).expect("fail-closed");
        assert!(held.contains("fail-closed"), "{held}");
        cfg.when_unavailable = WhenUnavailable::Allow;
        assert_eq!(evaluate(&cfg, &index(None, 0.0, "balanced")), None);
    }

    #[test]
    fn a_low_confidence_reading_counts_as_unavailable() {
        let mut cfg = band(None, Some(80.0));
        cfg.min_confidence = Some(60.0);
        assert!(evaluate(&cfg, &index(Some(50.0), 40.0, "balanced")).is_some());
        cfg.when_unavailable = WhenUnavailable::Allow;
        // Unavailable + allow: the low-confidence reading is ignored entirely,
        // so even an out-of-band value doesn't hold.
        assert_eq!(evaluate(&cfg, &index(Some(95.0), 40.0, "balanced")), None);
    }

    #[test]
    fn validation_rejects_a_band_that_excludes_everything() {
        assert!(band(Some(70.0), Some(30.0)).validate().is_err());
        assert!(band(Some(-1.0), None).validate().is_err());
        assert!(band(Some(20.0), Some(80.0)).validate().is_ok());
    }

    #[test]
    fn missing_fields_default_to_off_and_fail_closed() {
        let parsed: SentimentFilterConfig = serde_json::from_str(r#"{"enabled":true,"max_index":75}"#).expect("parse");
        assert_eq!(parsed.max_index, Some(75.0));
        assert_eq!(parsed.when_unavailable, WhenUnavailable::Hold);
        assert!(!parsed.avoid_crowded_longs);
    }
}
