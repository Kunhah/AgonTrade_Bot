//! Inverse-volatility position sizing.
//!
//! Given recent prices and a target annualized vol, returns the quantity
//! whose dollar exposure makes that single position contribute (under the
//! one-asset approximation) exactly the target vol to the portfolio.
//!
//! Math:
//!   r_i           = ln(close_i / close_{i-1})            (per-bar log return)
//!   var           = (1 / (N-1)) * sum_i (r_i - mean_r)^2 (sample variance)
//!   per_bar_vol   = sqrt(var)
//!   annual_vol    = per_bar_vol * sqrt(bars_per_year)
//!   weight        = target_annual_vol / annual_vol
//!   notional      = weight * equity
//!   quantity      = notional / price
//!
//! Bessel-corrected variance is used because the lookback (~30 bars) is
//! small and we'd materially under-estimate vol without it.
//!
//! Weight is clamped to [`MIN_WEIGHT`, `MAX_WEIGHT`] so that:
//!   * a degenerate annualised-vol estimate (e.g. price stuck on stair-step
//!     ticks during a quiet period) cannot blow position size to infinity, and
//!   * we never silently turn a vol-targeted bot into a no-op when realised
//!     vol spikes far past the target — `MIN_WEIGHT` guarantees a tradeable
//!     order is still emitted.
//!
//! Single-asset note: this is *not* a portfolio vol target. Cross-bot
//! correlation is ignored. With multiple uncorrelated bots each targeting
//! `σ_t`, portfolio vol grows by √n; with perfectly correlated bots, by n.
//! The aggregate-notional exposure cap (see [`crate::risk`]) is the
//! orthogonal control for that — vol-targeting handles *per-position* sizing,
//! the cap handles *cross-position* concentration.

use anyhow::{anyhow, Result};

/// Hard lower bound on the inverse-vol weight. Without this floor an
/// extreme vol regime (e.g. a 200% annualised reading during a flash event)
/// would size positions below dust thresholds and the bot would stop trading
/// entirely until vol re-normalised.
pub const MIN_WEIGHT: f64 = 0.01;

/// Hard upper bound on the inverse-vol weight. Beyond 5× equity per position
/// you're effectively running synthetic leverage and the vol-target
/// approximation (which ignores fat tails) gets dangerous.
pub const MAX_WEIGHT: f64 = 5.0;

/// Default lookback when `IndicatorConfig::vol_lookback_bars` is None.
pub const DEFAULT_LOOKBACK_BARS: usize = 30;

/// Annualisation factor for a given bot timeframe string. Falls back to the
/// 1h convention used by [`crate::regime`] for unknown values.
pub fn bars_per_year(timeframe: &str) -> f64 {
    match timeframe.trim().to_ascii_lowercase().as_str() {
        "1m" => 525_600.0,
        "3m" => 175_200.0,
        "5m" => 105_120.0,
        "15m" => 35_040.0,
        "30m" => 17_520.0,
        "1h" => 8_760.0,
        "2h" => 4_380.0,
        "4h" => 2_190.0,
        "6h" => 1_460.0,
        "8h" => 1_095.0,
        "12h" => 730.0,
        "1d" => 365.0,
        "3d" => 121.67,
        "1w" => 52.0,
        _ => 8_760.0,
    }
}

/// Realized annualized volatility from a slice of recent closes (oldest →
/// newest). Returns `None` when there aren't at least 2 valid returns.
pub fn realized_annualized_vol(closes: &[f64], bars_per_year: f64) -> Option<f64> {
    if closes.len() < 3 {
        return None;
    }
    let mut returns: Vec<f64> = Vec::with_capacity(closes.len() - 1);
    for w in closes.windows(2) {
        let p0 = w[0];
        let p1 = w[1];
        if p0 > 0.0 && p1 > 0.0 && p1.is_finite() && p0.is_finite() {
            returns.push((p1 / p0).ln());
        }
    }
    if returns.len() < 2 {
        return None;
    }
    let n = returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / n;
    // Sample variance with Bessel correction — the lookback is small and the
    // population estimator would bias vol downward.
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
    let per_bar = var.sqrt();
    let annual = per_bar * bars_per_year.sqrt();
    if !annual.is_finite() || annual <= 0.0 {
        None
    } else {
        Some(annual)
    }
}

/// Compute the inverse-vol position size in *base* units.
///
/// * `equity` — account equity in quote currency.
/// * `price` — current mark price in quote currency per base unit.
/// * `target_annual_vol` — desired annualised vol contribution (0.20 = 20%).
/// * `realized_annual_vol` — measured annualised vol from `realized_annualized_vol`.
///
/// Returns an error on non-positive inputs; clamps the inverse-vol weight to
/// [`MIN_WEIGHT`, `MAX_WEIGHT`].
pub fn vol_targeted_quantity(
    equity: f64,
    price: f64,
    target_annual_vol: f64,
    realized_annual_vol: f64,
) -> Result<f64> {
    if !(equity > 0.0 && equity.is_finite()) {
        return Err(anyhow!("vol_targeted_quantity: equity must be positive"));
    }
    if !(price > 0.0 && price.is_finite()) {
        return Err(anyhow!("vol_targeted_quantity: price must be positive"));
    }
    if !(target_annual_vol > 0.0 && target_annual_vol.is_finite()) {
        return Err(anyhow!(
            "vol_targeted_quantity: target_annual_vol must be positive"
        ));
    }
    if !(realized_annual_vol > 0.0 && realized_annual_vol.is_finite()) {
        return Err(anyhow!(
            "vol_targeted_quantity: realized_annual_vol must be positive"
        ));
    }
    let raw_weight = target_annual_vol / realized_annual_vol;
    let weight = raw_weight.clamp(MIN_WEIGHT, MAX_WEIGHT);
    Ok((weight * equity) / price)
}

/// Floor-protect an ML forward-vol *forecast* with the trailing realized
/// estimate, returning the larger of the two annualized vols.
///
/// Walk-forward validation (rolling folds across 2022–2026, all regimes) showed
/// the forward-vol forecaster beats trailing vol in the large majority of folds
/// — but during abrupt vol *expansions* (e.g. a parabolic +400% leg) a model
/// trained on calmer data badly UNDER-predicts. For inverse-vol sizing
/// (`weight = target / vol`) under-predicting vol means *over*-sizing straight
/// into a storm — the one failure you can't tolerate.
///
/// Taking the max with trailing vol keeps the forecaster's upside (it routinely
/// sees expansion a few bars before trailing does, so it de-risks earlier) while
/// making it impossible to size *more* aggressively than the realized-vol
/// baseline. The floor-protected estimate is positive-R² in every validation
/// fold, whereas the raw forecast occasionally collapses to R²≈-7. Always use
/// this — never the raw forecast — to drive [`vol_targeted_quantity`].
///
/// Non-finite / non-positive inputs are treated as 0, so a degenerate forecast
/// transparently falls back to the trailing estimate (and vice-versa).
pub fn floor_protected_vol(forecast_annual_vol: f64, trailing_annual_vol: f64) -> f64 {
    let f = if forecast_annual_vol.is_finite() && forecast_annual_vol > 0.0 {
        forecast_annual_vol
    } else {
        0.0
    };
    let t = if trailing_annual_vol.is_finite() && trailing_annual_vol > 0.0 {
        trailing_annual_vol
    } else {
        0.0
    };
    f.max(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floor_protected_vol_never_below_trailing() {
        // Forecast under-predicts (the dangerous case) → fall back to trailing,
        // so sizing can't become more aggressive than the realized baseline.
        assert_eq!(floor_protected_vol(0.20, 0.50), 0.50);
        // Forecast sees expansion early (higher than trailing) → use forecast,
        // de-risking sooner.
        assert_eq!(floor_protected_vol(0.60, 0.40), 0.60);
        // Degenerate forecast transparently falls back to trailing.
        assert_eq!(floor_protected_vol(f64::NAN, 0.30), 0.30);
        assert_eq!(floor_protected_vol(-1.0, 0.30), 0.30);
        // Degenerate trailing falls back to forecast.
        assert_eq!(floor_protected_vol(0.30, 0.0), 0.30);
    }

    #[test]
    fn realized_vol_doubles_when_returns_double() {
        let mut closes = vec![100.0];
        for i in 0..50 {
            let pct = if i % 2 == 0 { 1.01 } else { 1.0 / 1.01 };
            closes.push(closes.last().unwrap() * pct);
        }
        let v1 = realized_annualized_vol(&closes, 8760.0).unwrap();

        let mut closes2 = vec![100.0];
        for i in 0..50 {
            let pct = if i % 2 == 0 { 1.02 } else { 1.0 / 1.02 };
            closes2.push(closes2.last().unwrap() * pct);
        }
        let v2 = realized_annualized_vol(&closes2, 8760.0).unwrap();

        // Doubling per-bar magnitude should roughly double annualized vol.
        assert!(v2 / v1 > 1.9 && v2 / v1 < 2.1, "ratio={}", v2 / v1);
    }

    #[test]
    fn vol_target_halves_size_when_vol_doubles() {
        let equity = 10_000.0;
        let price = 100.0;
        let target = 0.20;
        let q1 = vol_targeted_quantity(equity, price, target, 0.40).unwrap();
        let q2 = vol_targeted_quantity(equity, price, target, 0.80).unwrap();
        let ratio = q1 / q2;
        assert!((ratio - 2.0).abs() < 1e-9, "ratio={}", ratio);
    }

    #[test]
    fn vol_target_weight_is_clamped() {
        // realized_vol >> target_vol → weight clamped to MIN_WEIGHT, not 0.
        let q = vol_targeted_quantity(10_000.0, 100.0, 0.01, 100.0).unwrap();
        let expected = (MIN_WEIGHT * 10_000.0) / 100.0;
        assert!((q - expected).abs() < 1e-9);

        // realized_vol << target_vol → weight clamped to MAX_WEIGHT.
        let q = vol_targeted_quantity(10_000.0, 100.0, 100.0, 0.01).unwrap();
        let expected = (MAX_WEIGHT * 10_000.0) / 100.0;
        assert!((q - expected).abs() < 1e-9);
    }

    #[test]
    fn realized_vol_rejects_degenerate_input() {
        assert!(realized_annualized_vol(&[100.0; 30], 8760.0).is_none());
        assert!(realized_annualized_vol(&[], 8760.0).is_none());
        assert!(realized_annualized_vol(&[100.0, 101.0], 8760.0).is_none());
    }
}
