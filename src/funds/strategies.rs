//! Fund-deployable strategy gating — a thin policy wrapper over the curated
//! [`crate::strategy_library`] (the single source of truth for named strategies).
//!
//! A fund may deploy ONLY templates marked `fund_deployable` in the library —
//! the ones that survived honest multi-fold walk-forward + the multiple-testing
//! guard (see saved_results/STRATEGY_REGISTRY.md). Deploying anything else would
//! ship unvalidated behaviour to client money — the exact mistake the pulled
//! catalog represented. Keep the allow-list closed; it's derived from the
//! library so bot-only (not-fully-guarded) templates can never reach a fund.

use crate::models::trading_bot::IndicatorConfig;

/// The closed set of fund-deployable strategy kinds, derived from the curated
/// library's `fund_deployable` flag.
pub fn deployable_kinds() -> Vec<&'static str> {
    crate::strategy_library::catalog()
        .into_iter()
        .filter(|t| t.fund_deployable)
        .map(|t| t.id)
        .collect()
}

pub fn is_deployable(kind: &str) -> bool {
    crate::strategy_library::is_fund_deployable(kind)
}

/// Build the validated IndicatorConfig for a fund-deployable strategy kind.
/// Refuses any kind that isn't fund-deployable, then delegates to the library.
/// `params` carries per-asset knobs from the validated sweep (defaults applied
/// inside the library when absent).
pub fn build_indicator_config(
    kind: &str,
    params: &serde_json::Value,
) -> Result<IndicatorConfig, String> {
    if !is_deployable(kind) {
        return Err(format!(
            "strategy '{kind}' is not in the validated deployable set {:?}",
            deployable_kinds()
        ));
    }
    if !params.is_null() && params.as_object().is_none_or(|p| !p.is_empty()) {
        return Err("validated fund presets require their exact catalog parameters".into());
    }
    crate::strategy_library::build_config(kind, params)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_unverified_preset_can_be_deployed_to_a_fund() {
        assert!(deployable_kinds().is_empty());
        for id in [
            "vol_gated_mean_reversion",
            "trend_participation",
            "regime_defensive",
            "drawdown_shield",
        ] {
            assert!(build_indicator_config(id, &serde_json::Value::Null).is_err(), "{id}");
        }
    }
}
