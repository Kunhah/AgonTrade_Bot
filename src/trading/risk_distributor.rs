//! Automatic risk distributor for multi-pair bots.
//!
//! A bot with a `watchlist` of several symbols and the distributor enabled
//! spreads its allocated capital across the active pairs instead of putting the
//! full allocation behind every individual order. Each pair is assigned a
//! **weight** in `(0, 1]`; the weights sum to 1.0 and scale the equity base the
//! position sizer (`compute_bot_order_quantity`) uses for that symbol. So with a
//! \$10k allocation and weights `{BTC: 0.6, DOGE: 0.4}` a BTC order sizes off
//! \$6k and a DOGE order off \$4k — no schema change, every dynamic sizing mode
//! (`percent_of_equity`, `risk_per_trade`, `vol_targeted`) inherits the split.
//!
//! Three schemes, selectable per bot:
//!
//! * **EqualWeight** — `1/N` each. Ignores volatility and correlation.
//! * **InverseVolatility** — `w_i ∝ 1/σ_i` (naive risk parity): low-vol pairs get
//!   more capital so each contributes roughly equal standalone risk. Reuses
//!   [`crate::trading::vol_targeting::realized_annualized_vol`].
//! * **InverseVolCorrelationAdjusted** — inverse-vol *and* a diversification
//!   penalty: a pair that is highly correlated with the rest of the book is
//!   down-weighted, so two near-identical pairs (BTC + ETH) share one risk
//!   budget instead of doubling exposure. Uses the same on-the-fly correlation
//!   estimate as [`crate::risk::correlation`].
//!
//! Optional clamps — `per_pair_cap_pct` (no single pair exceeds this share) and
//! `min_weight_pct` (every active pair keeps at least this share) — are applied
//! after the base scheme and the result is renormalized.
//!
//! The computation is **pure** (closes in, weights out) so it is unit-testable
//! and free of any broker / DB dependency. The caller fetches the closes.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::risk::correlation::{compute_correlation_matrix, CorrelationMatrix};
use crate::trading::vol_targeting::{bars_per_year, realized_annualized_vol, DEFAULT_LOOKBACK_BARS};

/// How a multi-pair bot splits its allocated capital across the watchlist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RiskDistributionScheme {
    /// `1/N` to every active pair.
    Equal,
    /// `w_i ∝ 1/σ_i` — naive risk parity (the default).
    #[default]
    InverseVol,
    /// Inverse-vol with a correlation-cluster penalty.
    InverseVolCorr,
}

/// Per-bot risk-distributor configuration. Rides on the `indicator_config` JSON
/// column ([`crate::models::trading_bot::IndicatorConfig::risk_distribution`]) so
/// it ships without a Cassandra schema change. `None`/`enabled = false` keeps the
/// legacy single-allocation-per-order behavior.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RiskDistributionConfig {
    /// Master switch. When false the distributor is a no-op (legacy behavior).
    pub enabled: bool,
    /// Capital-splitting scheme.
    pub scheme: RiskDistributionScheme,
    /// Hard cap on how many watchlist pairs may hold a position at once. The
    /// engine stops opening *new* pairs once this many are already held; `None`
    /// means no cap (every pair may be open). Closing positions is never gated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_pairs: Option<usize>,
    /// Bars used to estimate realized vol / correlation. Defaults to
    /// [`DEFAULT_LOOKBACK_BARS`] when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vol_lookback_bars: Option<usize>,
    /// Upper bound on any single pair's share, in `(0, 1]`. `Some(0.5)` means no
    /// pair gets more than half the allocation. `None` = no cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_pair_cap_pct: Option<f64>,
    /// Lower bound on an active pair's share, in `[0, 1)`. Guarantees a minimum
    /// slice so a high-vol pair is never sized to dust. `None` = no floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_weight_pct: Option<f64>,
}

impl Default for RiskDistributionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            scheme: RiskDistributionScheme::default(),
            max_concurrent_pairs: None,
            vol_lookback_bars: None,
            per_pair_cap_pct: None,
            min_weight_pct: None,
        }
    }
}

impl RiskDistributionConfig {
    /// Effective lookback for vol/correlation estimation.
    pub fn lookback_bars(&self) -> usize {
        self.vol_lookback_bars
            .filter(|n| *n >= 3)
            .unwrap_or(DEFAULT_LOOKBACK_BARS)
    }
}

/// Normalized capital weights for a set of pairs. Keys are the bot's symbols
/// (verbatim, as passed in); values are in `(0, 1]` and sum to ~1.0.
#[derive(Debug, Clone, Default)]
pub struct RiskWeights {
    weights: BTreeMap<String, f64>,
}

impl RiskWeights {
    /// The capital share for `symbol`. Returns 1.0 for an unknown symbol so a
    /// single-pair or mis-keyed lookup degrades to "use the full allocation"
    /// rather than zeroing the order out.
    pub fn weight_for(&self, symbol: &str) -> f64 {
        self.weights.get(symbol).copied().unwrap_or(1.0)
    }

    /// Iterate `(symbol, weight)` pairs (sorted by symbol).
    pub fn iter(&self) -> impl Iterator<Item = (&str, f64)> {
        self.weights.iter().map(|(s, w)| (s.as_str(), *w))
    }

    pub fn is_empty(&self) -> bool {
        self.weights.is_empty()
    }
}

/// Compute capital weights for `symbols` from their recent `closes_by_symbol`
/// (oldest → newest), using `timeframe` to annualize vol. The returned weights
/// sum to ~1.0. Falls back gracefully: a symbol with too few closes to estimate
/// vol is assigned the mean of the estimable vols (so it still trades); if *no*
/// vol is estimable the scheme degrades to equal weight.
///
/// `symbols` should be de-duplicated by the caller; duplicates collapse to one
/// key. An empty `symbols` yields empty weights.
pub fn compute_weights(
    symbols: &[String],
    closes_by_symbol: &HashMap<String, Vec<f64>>,
    timeframe: &str,
    cfg: &RiskDistributionConfig,
) -> RiskWeights {
    // De-dup while preserving a stable set.
    let mut uniq: Vec<String> = Vec::new();
    for s in symbols {
        if !uniq.iter().any(|u| u == s) {
            uniq.push(s.clone());
        }
    }
    let n = uniq.len();
    if n == 0 {
        return RiskWeights::default();
    }
    if n == 1 {
        let mut weights = BTreeMap::new();
        weights.insert(uniq[0].clone(), 1.0);
        return RiskWeights { weights };
    }

    let raw = match cfg.scheme {
        RiskDistributionScheme::Equal => equal_weights(&uniq),
        RiskDistributionScheme::InverseVol => {
            inverse_vol_weights(&uniq, closes_by_symbol, timeframe)
        }
        RiskDistributionScheme::InverseVolCorr => {
            inverse_vol_corr_weights(&uniq, closes_by_symbol, timeframe)
        }
    };

    // apply_clamps returns an already-normalized, cap/floor-respecting map — do
    // NOT renormalize afterwards or the caps would be undone.
    RiskWeights {
        weights: apply_clamps(raw, cfg.per_pair_cap_pct, cfg.min_weight_pct),
    }
}

fn equal_weights(symbols: &[String]) -> BTreeMap<String, f64> {
    let w = 1.0 / symbols.len() as f64;
    symbols.iter().map(|s| (s.clone(), w)).collect()
}

/// Realized annualized vol per symbol; `None` for symbols with too few closes.
fn vols_by_symbol(
    symbols: &[String],
    closes_by_symbol: &HashMap<String, Vec<f64>>,
    timeframe: &str,
) -> BTreeMap<String, Option<f64>> {
    let bpy = bars_per_year(timeframe);
    symbols
        .iter()
        .map(|s| {
            let vol = closes_by_symbol
                .get(s)
                .and_then(|closes| realized_annualized_vol(closes, bpy))
                .filter(|v| v.is_finite() && *v > 0.0);
            (s.clone(), vol)
        })
        .collect()
}

/// Fill missing vols with the mean of the known vols so every pair gets a
/// sensible inverse-vol weight. Returns `None` if *no* vol is known (caller
/// should fall back to equal weight).
fn filled_vols(vols: &BTreeMap<String, Option<f64>>) -> Option<BTreeMap<String, f64>> {
    let known: Vec<f64> = vols.values().filter_map(|v| *v).collect();
    if known.is_empty() {
        return None;
    }
    let mean = known.iter().sum::<f64>() / known.len() as f64;
    Some(
        vols.iter()
            .map(|(s, v)| (s.clone(), v.unwrap_or(mean)))
            .collect(),
    )
}

fn inverse_vol_weights(
    symbols: &[String],
    closes_by_symbol: &HashMap<String, Vec<f64>>,
    timeframe: &str,
) -> BTreeMap<String, f64> {
    let vols = vols_by_symbol(symbols, closes_by_symbol, timeframe);
    let Some(filled) = filled_vols(&vols) else {
        return equal_weights(symbols);
    };
    let inv: BTreeMap<String, f64> = filled
        .iter()
        .map(|(s, v)| (s.clone(), 1.0 / v.max(f64::EPSILON)))
        .collect();
    normalize(inv)
}

fn inverse_vol_corr_weights(
    symbols: &[String],
    closes_by_symbol: &HashMap<String, Vec<f64>>,
    timeframe: &str,
) -> BTreeMap<String, f64> {
    let vols = vols_by_symbol(symbols, closes_by_symbol, timeframe);
    let Some(filled) = filled_vols(&vols) else {
        return equal_weights(symbols);
    };

    // On-the-fly correlation from the same closes the caller already fetched.
    // Restrict to the active symbols so missing pairs fall back to ρ = 1.0
    // (the conservative "treat-as-correlated" default).
    let subset: HashMap<String, Vec<f64>> = symbols
        .iter()
        .filter_map(|s| closes_by_symbol.get(s).map(|c| (s.clone(), c.clone())))
        .collect();
    let corr: CorrelationMatrix = compute_correlation_matrix(&subset);

    // base_i = 1/σ_i ; penalty_i = Σ_j |ρ_ij| (incl. the 1.0 diagonal) — the
    // average correlation to the whole book. A pair correlated with everything
    // carries a larger penalty and is down-weighted; with ρ ≡ 0 off-diagonal
    // the penalty is 1.0 for all and this collapses to plain inverse-vol.
    let adjusted: BTreeMap<String, f64> = filled
        .iter()
        .map(|(s_i, v_i)| {
            let base = 1.0 / v_i.max(f64::EPSILON);
            let penalty: f64 = symbols.iter().map(|s_j| corr.get(s_i, s_j).abs()).sum();
            (s_i.clone(), base / penalty.max(f64::EPSILON))
        })
        .collect();
    normalize(adjusted)
}

/// Enforce a per-pair cap and/or floor while keeping the weights summed to 1.0,
/// via iterative water-filling: weights that breach a bound are pinned to it and
/// the surplus/deficit is redistributed (proportional to headroom/slack) among
/// the others, repeated until no bound is breached. The result is already
/// normalized — the caller must NOT renormalize, which would undo the caps.
fn apply_clamps(
    weights: BTreeMap<String, f64>,
    cap: Option<f64>,
    floor: Option<f64>,
) -> BTreeMap<String, f64> {
    // Normalize first so caps/floors are interpreted as shares of the total.
    let mut weights = normalize(weights);
    if let Some(cap) = cap.filter(|c| *c > 0.0 && *c < 1.0) {
        water_fill_cap(&mut weights, cap);
    }
    if let Some(floor) = floor.filter(|f| *f > 0.0 && *f < 1.0) {
        water_fill_floor(&mut weights, floor);
    }
    weights
}

const EPS: f64 = 1e-12;

/// Pin every weight above `cap` down to `cap` and spread the freed mass over the
/// pairs with headroom (proportional to remaining headroom). Infeasible caps
/// (`cap·n ≤ 1`, so even equal weight breaches it) collapse to `cap` for all —
/// best effort, accepting a sub-unity sum (the bot simply under-deploys).
fn water_fill_cap(weights: &mut BTreeMap<String, f64>, cap: f64) {
    let n = weights.len();
    if n == 0 {
        return;
    }
    if cap * n as f64 <= 1.0 + EPS {
        for v in weights.values_mut() {
            *v = cap;
        }
        return;
    }
    for _ in 0..n {
        let mut excess = 0.0;
        let mut headroom_total = 0.0;
        for v in weights.values() {
            if *v > cap + EPS {
                excess += *v - cap;
            } else {
                headroom_total += cap - *v;
            }
        }
        if excess <= EPS {
            break;
        }
        if headroom_total <= EPS {
            for v in weights.values_mut() {
                if *v > cap {
                    *v = cap;
                }
            }
            break;
        }
        for v in weights.values_mut() {
            if *v > cap + EPS {
                *v = cap;
            } else {
                *v += excess * ((cap - *v) / headroom_total);
            }
        }
    }
}

/// Symmetric to [`water_fill_cap`]: raise every weight below `floor` up to
/// `floor` and draw the deficit from the pairs with slack above the floor.
/// Infeasible floors (`floor·n ≥ 1`) collapse to EQUAL weight — you can't give
/// every pair `floor` without the shares summing past 1.0 (the old code set all
/// to `floor`, yielding e.g. 1.2 for floor=0.4·3 pairs → the bot deployed ~120%
/// of its allocation, since `apply_clamps` does not renormalize afterward).
fn water_fill_floor(weights: &mut BTreeMap<String, f64>, floor: f64) {
    let n = weights.len();
    if n == 0 {
        return;
    }
    if floor * n as f64 >= 1.0 - EPS {
        let equal = 1.0 / n as f64;
        for v in weights.values_mut() {
            *v = equal;
        }
        return;
    }
    for _ in 0..n {
        let mut deficit = 0.0;
        let mut slack_total = 0.0;
        for v in weights.values() {
            if *v < floor - EPS {
                deficit += floor - *v;
            } else {
                slack_total += *v - floor;
            }
        }
        if deficit <= EPS {
            break;
        }
        if slack_total <= EPS {
            for v in weights.values_mut() {
                if *v < floor {
                    *v = floor;
                }
            }
            break;
        }
        for v in weights.values_mut() {
            if *v < floor - EPS {
                *v = floor;
            } else {
                *v -= deficit * ((*v - floor) / slack_total);
            }
        }
    }
}

/// Scale a weight map so the values sum to 1.0. A zero/degenerate total falls
/// back to equal weight so the caller never gets all-zero shares.
fn normalize(weights: BTreeMap<String, f64>) -> BTreeMap<String, f64> {
    let total: f64 = weights.values().filter(|w| w.is_finite()).sum();
    if !total.is_finite() || total <= 0.0 {
        let n = weights.len().max(1) as f64;
        return weights.into_keys().map(|k| (k, 1.0 / n)).collect();
    }
    weights
        .into_iter()
        .map(|(k, w)| (k, if w.is_finite() { w / total } else { 0.0 }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Synthesize a close series with a target per-bar standard deviation of log
    /// returns by alternating up/down moves of size `step` around a drift-free
    /// level. The realized vol scales with `step`.
    fn series(step: f64, len: usize) -> Vec<f64> {
        let mut closes = Vec::with_capacity(len);
        let mut price = 100.0;
        for i in 0..len {
            price *= if i % 2 == 0 { 1.0 + step } else { 1.0 / (1.0 + step) };
            closes.push(price);
        }
        closes
    }

    fn cfg(scheme: RiskDistributionScheme) -> RiskDistributionConfig {
        RiskDistributionConfig {
            enabled: true,
            scheme,
            ..Default::default()
        }
    }

    fn sum(w: &RiskWeights) -> f64 {
        w.iter().map(|(_, v)| v).sum()
    }

    #[test]
    fn empty_symbols_yields_empty() {
        let w = compute_weights(&[], &HashMap::new(), "1h", &cfg(RiskDistributionScheme::InverseVol));
        assert!(w.is_empty());
    }

    #[test]
    fn single_symbol_gets_full_allocation() {
        let syms = vec!["BTCUSDT".to_string()];
        let w = compute_weights(&syms, &HashMap::new(), "1h", &cfg(RiskDistributionScheme::InverseVol));
        assert!((w.weight_for("BTCUSDT") - 1.0).abs() < 1e-9);
    }

    #[test]
    fn infeasible_floor_collapses_to_equal_weight_not_overallocation() {
        // min_weight_pct = 0.4 with 3 pairs is infeasible (0.4·3 = 1.2). The
        // old code set every weight to 0.4 → total 1.2 → the bot deployed ~120%
        // of its allocation. It must collapse to equal weight, summing to 1.0.
        let syms = vec!["A".to_string(), "B".to_string(), "C".to_string()];
        let mut c = cfg(RiskDistributionScheme::Equal);
        c.min_weight_pct = Some(0.4);
        let w = compute_weights(&syms, &HashMap::new(), "1h", &c);
        assert!((sum(&w) - 1.0).abs() < 1e-9, "weights must sum to 1.0, got {}", sum(&w));
        for s in &syms {
            assert!((w.weight_for(s) - 1.0 / 3.0).abs() < 1e-9);
        }
    }

    #[test]
    fn equal_scheme_splits_evenly() {
        let syms = vec!["A".to_string(), "B".to_string(), "C".to_string()];
        let w = compute_weights(&syms, &HashMap::new(), "1h", &cfg(RiskDistributionScheme::Equal));
        for s in &syms {
            assert!((w.weight_for(s) - 1.0 / 3.0).abs() < 1e-9);
        }
        assert!((sum(&w) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn inverse_vol_favors_the_calmer_pair() {
        let mut closes = HashMap::new();
        closes.insert("CALM".to_string(), series(0.005, 60)); // low vol
        closes.insert("WILD".to_string(), series(0.05, 60)); // 10x larger moves
        let syms = vec!["CALM".to_string(), "WILD".to_string()];
        let w = compute_weights(&syms, &closes, "1h", &cfg(RiskDistributionScheme::InverseVol));
        assert!(
            w.weight_for("CALM") > w.weight_for("WILD"),
            "calm {} should outweigh wild {}",
            w.weight_for("CALM"),
            w.weight_for("WILD")
        );
        assert!((sum(&w) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn missing_vol_falls_back_to_equal() {
        // No closes at all → no estimable vol → equal weight.
        let syms = vec!["A".to_string(), "B".to_string()];
        let w = compute_weights(&syms, &HashMap::new(), "1h", &cfg(RiskDistributionScheme::InverseVol));
        assert!((w.weight_for("A") - 0.5).abs() < 1e-9);
        assert!((w.weight_for("B") - 0.5).abs() < 1e-9);
    }

    #[test]
    fn corr_scheme_penalizes_a_correlated_cluster() {
        // Two perfectly-correlated calm pairs + one independent pair, all same
        // vol. The lone diversifier should out-weight either cluster member.
        let base = series(0.01, 80);
        let mut closes = HashMap::new();
        closes.insert("TWINA".to_string(), base.clone());
        closes.insert("TWINB".to_string(), base.clone()); // ρ ≈ 1 with TWINA
        // Independent series: same step size, shifted phase.
        let mut indep = vec![100.0];
        for i in 1..80 {
            let f = if i % 3 == 0 { 1.0 + 0.01 } else { 1.0 / (1.0 + 0.01) };
            indep.push(indep[i - 1] * f);
        }
        closes.insert("SOLO".to_string(), indep);
        let syms = vec!["TWINA".to_string(), "TWINB".to_string(), "SOLO".to_string()];
        let w = compute_weights(&syms, &closes, "1h", &cfg(RiskDistributionScheme::InverseVolCorr));
        assert!(
            w.weight_for("SOLO") > w.weight_for("TWINA"),
            "diversifier SOLO {} should beat clustered TWINA {}",
            w.weight_for("SOLO"),
            w.weight_for("TWINA")
        );
        assert!((sum(&w) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn per_pair_cap_limits_the_dominant_pair() {
        let mut closes = HashMap::new();
        closes.insert("CALM".to_string(), series(0.002, 60));
        closes.insert("WILD".to_string(), series(0.08, 60));
        let syms = vec!["CALM".to_string(), "WILD".to_string()];
        let mut c = cfg(RiskDistributionScheme::InverseVol);
        c.per_pair_cap_pct = Some(0.6);
        let w = compute_weights(&syms, &closes, "1h", &c);
        assert!(
            w.weight_for("CALM") <= 0.6 + 1e-9,
            "cap breached: {}",
            w.weight_for("CALM")
        );
        assert!((sum(&w) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn weights_always_normalize_to_one() {
        let mut closes = HashMap::new();
        closes.insert("A".to_string(), series(0.01, 50));
        closes.insert("B".to_string(), series(0.03, 50));
        closes.insert("C".to_string(), series(0.06, 50));
        let syms = vec!["A".to_string(), "B".to_string(), "C".to_string()];
        for scheme in [
            RiskDistributionScheme::Equal,
            RiskDistributionScheme::InverseVol,
            RiskDistributionScheme::InverseVolCorr,
        ] {
            let w = compute_weights(&syms, &closes, "1h", &cfg(scheme));
            assert!((sum(&w) - 1.0).abs() < 1e-9, "scheme {scheme:?} did not normalize");
        }
    }
}
