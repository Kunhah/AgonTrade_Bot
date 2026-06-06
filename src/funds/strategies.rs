//! Validated defensive strategy templates for fund deployment.
//!
//! These are the ONLY strategies a fund may deploy — the ones that survived
//! honest multi-fold walk-forward + the multiple-testing guard (see
//! saved_results/STRATEGY_REGISTRY.md). Each builder returns the exact
//! `IndicatorConfig` whose LIVE behaviour matches what was validated:
//!   * vol-gated mean-reversion → mean_reversion mode + ADX vol-gate
//!     (engine honours adx_filter_* in strategies.rs::analyze) + inverse-vol sizing.
//!   * holder-overlay / regime defensive → regime_filter that the LIVE engine
//!     enforces (engine.rs process_signal_for_bot suppresses non-trading regimes).
//!
//! Deploying anything NOT in this list would be shipping unvalidated behaviour
//! to client money — the exact mistake the pulled catalog represented. Keep the
//! allow-list closed.

use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;

use crate::models::trading_bot::IndicatorConfig;
use crate::regime::RegimeFilterConfig;

/// The closed set of fund-deployable strategy kinds. Reject anything else.
pub const DEPLOYABLE_STRATEGY_KINDS: &[&str] =
    &["vol_gated_mean_reversion", "regime_defensive"];

pub fn is_deployable(kind: &str) -> bool {
    DEPLOYABLE_STRATEGY_KINDS.contains(&kind)
}

/// Build the validated IndicatorConfig for a strategy kind.
/// `params` carries the per-asset knobs from the validated sweep
/// (e.g. vol-gate window / threshold); we apply sane validated defaults when absent.
pub fn build_indicator_config(
    kind: &str,
    params: &serde_json::Value,
) -> Result<IndicatorConfig, String> {
    match kind {
        "vol_gated_mean_reversion" => Ok(vol_gated_mean_reversion(params)),
        "regime_defensive" => Ok(regime_defensive(params)),
        other => Err(format!(
            "strategy '{other}' is not in the validated deployable set {:?}",
            DEPLOYABLE_STRATEGY_KINDS
        )),
    }
}

/// Vol-gated mean-reversion: buy dips, but the ADX vol-gate suppresses signals
/// outside the high-vol regime where the edge lives (validated: 28/35 alts
/// profitable >=4/5 folds). Inverse-vol position sizing for risk parity.
fn vol_gated_mean_reversion(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("mean_reversion".to_string());
    // ADX gate — the live engine's soft adx_filter is the vol-gate proxy.
    // Default to the validated band; allow override.
    cfg.adx_filter_min = params
        .get("adx_filter_min")
        .and_then(|v| v.as_f64())
        .or(Some(0.0));
    cfg.adx_filter_max = params
        .get("adx_filter_max")
        .and_then(|v| v.as_f64())
        .or(Some(22.0));
    // Inverse-vol sizing so each client account targets the same risk.
    cfg.target_annualized_vol =
        params
            .get("target_annualized_vol")
            .and_then(|v| v.as_f64())
            .and_then(Decimal::from_f64)
            .or_else(|| Decimal::from_f64(0.20));
    cfg.vol_lookback_bars = params
        .get("vol_lookback_bars")
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .or(Some(30));
    cfg
}

/// Regime-defensive (holder overlay): trade only in non-bear regimes; sit in
/// cash during bear/high-vol-chop. The LIVE engine enforces this via
/// RegimeFilterConfig (engine.rs suppresses trades in non_trading_regimes).
fn regime_defensive(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    let getf = |k: &str, d: f64| params.get(k).and_then(|v| v.as_f64()).unwrap_or(d);
    let getu = |k: &str, d: u32| params.get(k).and_then(|v| v.as_u64()).unwrap_or(d as u64) as u32;
    let getb = |k: &str, d: bool| params.get(k).and_then(|v| v.as_bool()).unwrap_or(d);
    cfg.regime_filter = Some(RegimeFilterConfig {
        enabled: true,
        hysteresis_days: getu("hysteresis_days", 2),
        adx_trending_threshold: getf("adx_trending_threshold", 24.0),
        vol_high_threshold: getf("vol_high_threshold", 0.85),
        classification_window_bars: getu("classification_window_bars", 84),
        // Defensive default: participate in bull, sit out bear + volatile chop.
        trade_bull_trending: getb("trade_bull_trending", true),
        trade_bear_trending: getb("trade_bear_trending", false),
        trade_choppy_low_vol: getb("trade_choppy_low_vol", true),
        trade_choppy_high_vol: getb("trade_choppy_high_vol", false),
    });
    cfg
}
