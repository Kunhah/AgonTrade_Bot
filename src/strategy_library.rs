//! Curated, market-regime-tagged strategy library — the single source of truth
//! for the named strategy "choices" shown in the frontend (bot-creation form and
//! fund deployment).
//!
//! Every template here maps to LIVE behaviour that survived honest validation
//! (rolling multi-fold walk-forward + the multiple-testing guard — see
//! saved_results/STRATEGY_REGISTRY.md), OR is honestly flagged as a not-fully-
//! guarded middle ground. We deliberately do NOT surface directional indicator
//! timing (EMA/MACD/RSI/Bollinger/Ichimoku) as a curated choice: 160k configs
//! across 8 symbols proved it has no durable edge. Users can still hand-build
//! anything in the raw bot form — this library is the *honest recommended set*.
//!
//! The two validated mechanisms underneath every template:
//!   * vol-gated mean-reversion — buy dips only in the high-vol regime where the
//!     edge lives (engine honours `adx_filter_*`), inverse-vol sizing.
//!   * the regime filter — the LIVE engine sits in cash during the regimes a
//!     template opts out of (engine.rs suppresses non-trading regimes).
//!
//! Honest framing baked into the copy: NOTHING here beats buy-and-hold in a
//! sustained bull market. The "Trend participation" template rides uptrends and
//! steps aside when the trend breaks — that is risk management, not a bull edge.

use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::models::trading_bot::IndicatorConfig;
use crate::regime::RegimeFilterConfig;

/// Metadata for one curated strategy, plus the concrete validated config the
/// frontend pre-fills / the deployer builds. `config` is the exact
/// `IndicatorConfig` whose live behaviour matches what was validated.
#[derive(Debug, Clone, Serialize)]
pub struct StrategyTemplate {
    /// Stable id used by the API + bot/fund config (e.g. "vol_gated_mean_reversion").
    pub id: &'static str,
    /// Human label shown in the picker.
    pub name: &'static str,
    /// Market-regime grouping header, e.g. "Bull / trending up".
    pub category: &'static str,
    /// One-line "what it does + when it wins".
    pub summary: &'static str,
    /// The honest downside / when it lags. Always shown next to the choice.
    pub honest_caveat: &'static str,
    /// Validation status string for the badge.
    pub validation: &'static str,
    /// Whether a fund may deploy this onto client money (closed to the
    /// walk-forward-validated set; not-fully-guarded templates are bot-only).
    pub fund_deployable: bool,
    /// The resolved validated config (defaults applied). Lets the frontend
    /// pre-fill the form and the fund deployer build the bot from one source.
    pub config: IndicatorConfig,
}

/// The curated catalog. Order = display order within each category.
pub fn catalog() -> Vec<StrategyTemplate> {
    let empty = serde_json::Value::Null;
    vec![
        StrategyTemplate {
            id: "vol_gated_mean_reversion",
            name: "Volatility-Gated Dip Buyer",
            category: "Choppy / high-volatility",
            summary: "What it does: waits for the market to get choppy and volatile, then \
                      buys the dips and sells back into the bounces — but ONLY while \
                      volatility is high, which is the one regime where buying fear \
                      historically paid. In calm or trending markets it does nothing and \
                      holds cash. What it's trying to do: harvest the panic-and-rebound \
                      swings of a sideways, scary market while staying flat the rest of \
                      the time. It made money through drawdowns where simply holding lost \
                      50–80%.",
            honest_caveat: "Lags in a strong bull run and is not \"safe\" — individual \
                            periods still draw down. It's a downside-managed strategy, \
                            not a beat-the-market one.",
            validation: "Validated — 28/35 alts profitable in ≥4/5 unseen walk-forward folds (Tier-1)",
            fund_deployable: true,
            config: vol_gated_mean_reversion(&empty),
        },
        StrategyTemplate {
            id: "trend_participation",
            name: "Trend Rider (exits when the trend breaks)",
            category: "Bull / trending up",
            summary: "What it does: stays invested while the asset is in a confirmed \
                      uptrend, then moves to cash the moment the trend rolls over, \
                      stepping back in when a new uptrend confirms. What it's trying to \
                      do: capture most of the upside of a bull run while sidestepping the \
                      deep give-back when the trend ends — a holder-overlay that reduced \
                      drawdown across nearly all alts. It's risk management on top of a \
                      long, not a way to out-gain a clean bull market.",
            honest_caveat: "In a sustained bull market plain buy-and-hold still wins — \
                            no strategy we tested beats holding when the asset only goes \
                            up. This earns its keep by exiting before the trend rolls over.",
            validation: "Validated mechanism — holder trend-overlay beat hold on return & DD on 18/35 (Tier-1)",
            fund_deployable: true,
            config: trend_participation(&empty),
        },
        StrategyTemplate {
            id: "regime_defensive",
            name: "All-Weather Capital Preserver",
            category: "Bear & downturns (capital preservation)",
            summary: "What it does: classifies the market into four regimes and only \
                      trades the two safe ones — confirmed bull trends and calm ranges — \
                      while sitting 100% in cash during bear trends and volatile chop. \
                      What it's trying to do: keep capital intact across a full market \
                      cycle by being absent for the worst conditions, accepting smaller \
                      gains in exchange for far shallower drawdowns. Capital preservation \
                      first, growth second.",
            honest_caveat: "Gives up upside by staying out of volatile pushes; will \
                            under-perform a pure long in a fast, volatile rally.",
            validation: "Validated defensive profile, confirmed 3 independent ways (Tier-1)",
            fund_deployable: true,
            config: regime_defensive(&empty),
        },
        StrategyTemplate {
            id: "balanced_growth",
            name: "Active Balanced Growth",
            category: "Balanced / all-weather",
            summary: "What it does: trades in every regime except confirmed bear trends — \
                      bull trends, calm ranges AND volatile chop — only going to cash when \
                      the market is clearly falling. What it's trying to do: stay active \
                      and capture more upside than the defensive templates by also working \
                      the volatile-chop swings, accepting more risk and more trades in \
                      return. The most aggressive of the four.",
            honest_caveat: "NOT yet run through the full multiple-testing guard — offered \
                            as a tunable middle ground, not a walk-forward-proven edge. \
                            Trading volatile chop adds risk. Bot-only (not fund-deployable).",
            validation: "Promising in spot-checks; not fully guarded",
            fund_deployable: false,
            config: balanced_growth(&empty),
        },
    ]
}

/// Look up a single template by id.
pub fn get(id: &str) -> Option<StrategyTemplate> {
    catalog().into_iter().find(|t| t.id == id)
}

/// Build the validated `IndicatorConfig` for a template id, applying any
/// per-asset overrides from `params`. Errors if the id isn't in the catalog.
pub fn build_config(id: &str, params: &serde_json::Value) -> Result<IndicatorConfig, String> {
    match id {
        "vol_gated_mean_reversion" => Ok(vol_gated_mean_reversion(params)),
        "regime_defensive" => Ok(regime_defensive(params)),
        "trend_participation" => Ok(trend_participation(params)),
        "balanced_growth" => Ok(balanced_growth(params)),
        other => Err(format!("strategy template '{other}' is not in the curated library")),
    }
}

/// True if a fund may deploy this template onto client money.
pub fn is_fund_deployable(id: &str) -> bool {
    catalog().iter().any(|t| t.id == id && t.fund_deployable)
}

// ── Config builders (one per template) ───────────────────────────────────────

/// Vol-gated mean-reversion: buy dips, ADX vol-gate suppresses signals outside
/// the high-vol regime; inverse-vol sizing for risk parity.
fn vol_gated_mean_reversion(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("mean_reversion".to_string());
    cfg.adx_filter_min = params.get("adx_filter_min").and_then(|v| v.as_f64()).or(Some(0.0));
    cfg.adx_filter_max = params.get("adx_filter_max").and_then(|v| v.as_f64()).or(Some(22.0));
    cfg.target_annualized_vol = params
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

/// Trend participation (holder overlay): in during confirmed uptrends, cash
/// otherwise. Regime filter trades ONLY the bull-trending regime.
fn trend_participation(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    cfg.regime_filter = Some(regime_filter(
        params,
        RegimeToggles { bull: true, bear: false, calm_chop: false, volatile_chop: false },
    ));
    cfg
}

/// All-weather defensive: participate in bull + calm chop, sit out bear + volatile
/// chop. (Backwards-compatible default used by existing fund deployments.)
fn regime_defensive(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    cfg.regime_filter = Some(regime_filter(
        params,
        RegimeToggles { bull: true, bear: false, calm_chop: true, volatile_chop: false },
    ));
    cfg
}

/// Balanced growth: more active — bull + both chop types on, only bear off.
fn balanced_growth(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    cfg.regime_filter = Some(regime_filter(
        params,
        RegimeToggles { bull: true, bear: false, calm_chop: true, volatile_chop: true },
    ));
    cfg
}

struct RegimeToggles {
    bull: bool,
    bear: bool,
    calm_chop: bool,
    volatile_chop: bool,
}

/// Build a RegimeFilterConfig with validated classification defaults + the given
/// per-regime trade toggles; allow per-asset overrides via `params`.
fn regime_filter(params: &serde_json::Value, t: RegimeToggles) -> RegimeFilterConfig {
    let getf = |k: &str, d: f64| params.get(k).and_then(|v| v.as_f64()).unwrap_or(d);
    let getu = |k: &str, d: u32| params.get(k).and_then(|v| v.as_u64()).unwrap_or(d as u64) as u32;
    let getb = |k: &str, d: bool| params.get(k).and_then(|v| v.as_bool()).unwrap_or(d);
    RegimeFilterConfig {
        enabled: true,
        hysteresis_days: getu("hysteresis_days", 2),
        adx_trending_threshold: getf("adx_trending_threshold", 24.0),
        vol_high_threshold: getf("vol_high_threshold", 0.85),
        classification_window_bars: getu("classification_window_bars", 84),
        trade_bull_trending: getb("trade_bull_trending", t.bull),
        trade_bear_trending: getb("trade_bear_trending", t.bear),
        trade_choppy_low_vol: getb("trade_choppy_low_vol", t.calm_chop),
        trade_choppy_high_vol: getb("trade_choppy_high_vol", t.volatile_chop),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_ids_unique_and_buildable() {
        let cat = catalog();
        let mut ids: Vec<&str> = cat.iter().map(|t| t.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), cat.len(), "template ids must be unique");
        for t in &cat {
            assert!(build_config(t.id, &serde_json::Value::Null).is_ok(), "{} must build", t.id);
        }
    }

    #[test]
    fn fund_deployable_set_is_the_validated_three() {
        let deployable: Vec<&str> =
            catalog().iter().filter(|t| t.fund_deployable).map(|t| t.id).collect();
        assert!(deployable.contains(&"vol_gated_mean_reversion"));
        assert!(deployable.contains(&"trend_participation"));
        assert!(deployable.contains(&"regime_defensive"));
        // balanced_growth is NOT fund-deployable (not fully guarded).
        assert!(!is_fund_deployable("balanced_growth"));
    }

    #[test]
    fn trend_participation_trades_only_bull() {
        let cfg = trend_participation(&serde_json::Value::Null);
        let rf = cfg.regime_filter.unwrap();
        assert!(rf.trade_bull_trending);
        assert!(!rf.trade_bear_trending);
        assert!(!rf.trade_choppy_low_vol);
        assert!(!rf.trade_choppy_high_vol);
    }

    #[test]
    fn vol_gated_uses_mean_reversion_and_vol_gate() {
        let cfg = vol_gated_mean_reversion(&serde_json::Value::Null);
        assert_eq!(cfg.strategy_mode.as_deref(), Some("mean_reversion"));
        assert_eq!(cfg.adx_filter_max, Some(22.0));
        assert!(cfg.target_annualized_vol.is_some());
    }
}
