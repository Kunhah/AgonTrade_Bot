//! Indicator-confluence risk overlay.
//!
//! This is deliberately a *risk* control, not a directional strategy.  It
//! exits a spot long and holds new entries when a strong downtrend is confirmed
//! by several independent views of the same market: trend (EMA), momentum
//! (MACD), fair-value position (VWAP), and the Ichimoku cloud.  It does not
//! attempt to short, forecast a bottom, or manufacture alpha.

use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::trading::indicators::TechnicalIndicatorCalculator;

fn default_ema_period() -> usize { 200 }
fn default_adx_period() -> usize { 14 }
fn default_adx_min() -> f64 { 25.0 }
fn default_min_confirmations() -> usize { 3 }

/// Persisted under `indicator_config.confluence_risk`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConfluenceRiskConfig {
    /// Master switch. Disabled by default so existing bots are unchanged.
    pub enabled: bool,
    /// Slow EMA used to establish the broad trend.
    pub ema_period: usize,
    /// Wilder ADX lookback and minimum strength required before acting.
    pub adx_period: usize,
    pub adx_min: f64,
    /// Bearish confirmations required out of EMA, MACD, VWAP, and Ichimoku.
    /// Requiring three avoids treating one noisy reading as a risk event.
    pub min_bearish_confirmations: usize,
}

impl Default for ConfluenceRiskConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ema_period: default_ema_period(),
            adx_period: default_adx_period(),
            adx_min: default_adx_min(),
            min_bearish_confirmations: default_min_confirmations(),
        }
    }
}

impl ConfluenceRiskConfig {
    pub fn is_active(&self) -> bool { self.enabled }

    pub fn required_bars(&self, kijun_period: usize, senkou_span_b_period: usize) -> usize {
        let cloud = senkou_span_b_period.max(kijun_period).saturating_add(kijun_period);
        self.ema_period.max(cloud).max(self.adx_period.saturating_mul(2).saturating_add(5))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfluenceVerdict {
    /// At least one required indicator is still warming up. The overlay must
    /// not block the underlying bot on a missing read.
    Unavailable,
    RiskOn { bearish_confirmations: usize },
    RiskOff { bearish_confirmations: usize },
}

impl ConfluenceVerdict {
    pub fn is_risk_off(&self) -> bool {
        matches!(self, Self::RiskOff { .. })
    }

    pub fn summary(&self) -> String {
        match self {
            Self::Unavailable => "Confluence overlay warming up; leaving the underlying strategy unchanged".to_string(),
            Self::RiskOn { bearish_confirmations } => format!(
                "Confluence risk-on: {bearish_confirmations}/4 bearish confirmations below the risk threshold"
            ),
            Self::RiskOff { bearish_confirmations } => format!(
                "Confluence risk-off: strong downtrend with {bearish_confirmations}/4 bearish confirmations"
            ),
        }
    }
}

/// Evaluate using closed-bar indicator values held by the shared calculator.
pub fn check(
    cfg: &ConfluenceRiskConfig,
    calculator: &mut TechnicalIndicatorCalculator,
    close: rust_decimal::Decimal,
    macd_fast: usize,
    macd_slow: usize,
    macd_signal: usize,
    tenkan_period: usize,
    kijun_period: usize,
    senkou_span_b_period: usize,
) -> ConfluenceVerdict {
    let ema = match calculator.calculate_ema_with_period(cfg.ema_period.max(2)) {
        Some(v) => v,
        None => return ConfluenceVerdict::Unavailable,
    };
    let adx = match calculator.calculate_adx(cfg.adx_period.max(2)) {
        Some(v) => v.to_f64().unwrap_or(0.0),
        None => return ConfluenceVerdict::Unavailable,
    };
    let (macd, signal, _) = match calculator.calculate_macd(macd_fast.max(2), macd_slow.max(3), macd_signal.max(2)) {
        Some(v) => v,
        None => return ConfluenceVerdict::Unavailable,
    };
    let vwap = match calculator.calculate_vwap() {
        Some(v) => v,
        None => return ConfluenceVerdict::Unavailable,
    };
    let cloud = match calculator.calculate_ichimoku_cloud(tenkan_period.max(2), kijun_period.max(2), senkou_span_b_period.max(2)) {
        Some(v) => v,
        None => return ConfluenceVerdict::Unavailable,
    };

    let bearish = [
        close < ema,
        macd < signal,
        close < vwap,
        close < cloud.cloud_bottom(),
    ].into_iter().filter(|v| *v).count();
    let required = cfg.min_bearish_confirmations.clamp(1, 4);
    if adx >= cfg.adx_min.max(0.0) && bearish >= required {
        ConfluenceVerdict::RiskOff { bearish_confirmations: bearish }
    } else {
        ConfluenceVerdict::RiskOn { bearish_confirmations: bearish }
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;

    use super::{ConfluenceRiskConfig, ConfluenceVerdict, check};
    use crate::trading::indicators::TechnicalIndicatorCalculator;

    #[test]
    fn persistent_downtrend_triggers_risk_off() {
        let mut c = TechnicalIndicatorCalculator::default();
        // Enough bars for EMA(50), ADX(14), MACD and the displaced cloud.
        for i in 0..180i64 {
            let close = Decimal::from(500 - i);
            c.add_price_data(close + Decimal::ONE, close, Decimal::from(10), close + Decimal::from(2), close - Decimal::ONE);
        }
        let cfg = ConfluenceRiskConfig {
            enabled: true,
            ema_period: 50,
            ..Default::default()
        };
        let verdict = check(&cfg, &mut c, Decimal::from(321), 12, 26, 9, 9, 26, 52);
        assert!(matches!(verdict, ConfluenceVerdict::RiskOff { bearish_confirmations: 3..=4 }));
    }

    #[test]
    fn missing_history_does_not_block_the_underlying_bot() {
        let mut c = TechnicalIndicatorCalculator::default();
        let verdict = check(&ConfluenceRiskConfig { enabled: true, ..Default::default() }, &mut c, Decimal::ONE, 12, 26, 9, 9, 26, 52);
        assert_eq!(verdict, ConfluenceVerdict::Unavailable);
    }
}
