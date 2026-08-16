//! Cross-symbol correlation matrix and correlation-adjusted exposure.
//!
//! `check_aggregate_exposure` (sibling module) caps the *raw* sum of notional
//! across symbols. But two highly-correlated longs (BTC + ETH) are closer to
//! one big position than two independent ones: the raw sum *understates* the
//! real, beta-like risk. This module models that with a correlation matrix and
//! a variance-based "effective exposure":
//!
//!   effective = sqrt( Σ_i Σ_j  w_i · w_j · ρ_ij )
//!
//! where `w_i` is the **signed** notional of symbol i (long +, short −, so a
//! genuine hedge reduces the figure) and `ρ_ij` is the return correlation. With
//! ρ ≡ 1 this collapses to `|Σ w_i|` (perfectly correlated → one position);
//! with ρ ≡ 0 it collapses to the independent `sqrt(Σ w_i²)`. Capping the
//! effective exposure therefore prices in concentration that per-symbol caps
//! miss.
//!
//! Correlations are produced offline by [`compute_correlation_matrix`] from
//! trailing close-to-close log returns and persisted to `symbol_correlations`
//! by a refresh worker; the live check loads them via the DB helper in
//! `risk::service`. A **missing** pair falls back to ρ = 1.0 — the conservative
//! choice, since assuming independence would *under*-count risk.

use std::collections::HashMap;

/// Symmetric correlation lookup. The diagonal is 1.0; unknown pairs fall back
/// to 1.0 (treat-as-perfectly-correlated) so missing data never *loosens* the
/// effective-exposure cap.
#[derive(Debug, Clone, Default)]
pub struct CorrelationMatrix {
    /// Keyed by an order-independent (lo, hi) uppercased symbol pair.
    pairs: HashMap<(String, String), f64>,
}

impl CorrelationMatrix {
    pub fn new() -> Self {
        Self { pairs: HashMap::new() }
    }

    fn key(a: &str, b: &str) -> (String, String) {
        let (a, b) = (a.trim().to_ascii_uppercase(), b.trim().to_ascii_uppercase());
        if a <= b { (a, b) } else { (b, a) }
    }

    /// Insert a pairwise correlation, clamped to [-1, 1].
    pub fn set(&mut self, a: &str, b: &str, rho: f64) {
        self.pairs.insert(Self::key(a, b), rho.clamp(-1.0, 1.0));
    }

    /// Correlation between two symbols: 1.0 on the diagonal, the stored value
    /// if known, else the conservative 1.0 fallback.
    pub fn get(&self, a: &str, b: &str) -> f64 {
        if a.trim().eq_ignore_ascii_case(b.trim()) {
            return 1.0;
        }
        self.pairs.get(&Self::key(a, b)).copied().unwrap_or(1.0)
    }

    pub fn len(&self) -> usize {
        self.pairs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    /// Iterate the explicitly-stored pairs (NOT the 1.0 diagonal/fallback) as
    /// `(symbol_a, symbol_b, correlation)`. Used to persist a freshly-computed
    /// matrix without writing back the conservative fallbacks.
    pub fn entries(&self) -> impl Iterator<Item = (&str, &str, f64)> {
        self.pairs.iter().map(|((a, b), r)| (a.as_str(), b.as_str(), *r))
    }
}

/// Close-to-close log returns. Returns `n-1` values for `n` closes; non-positive
/// closes terminate the series early (can't take a log) — callers align by
/// symbol, not by index, so a short series just contributes fewer points.
pub fn log_returns(closes: &[f64]) -> Vec<f64> {
    let mut out = Vec::with_capacity(closes.len().saturating_sub(1));
    for w in closes.windows(2) {
        if w[0] > 0.0 && w[1] > 0.0 {
            out.push((w[1] / w[0]).ln());
        }
    }
    out
}

/// Pearson correlation of two equal-length series. `None` if shorter than 2 or
/// either series has zero variance (correlation undefined).
pub fn pearson(a: &[f64], b: &[f64]) -> Option<f64> {
    let n = a.len().min(b.len());
    if n < 2 {
        return None;
    }
    let (a, b) = (&a[..n], &b[..n]);
    let nf = n as f64;
    let mean_a = a.iter().sum::<f64>() / nf;
    let mean_b = b.iter().sum::<f64>() / nf;
    let mut cov = 0.0;
    let mut var_a = 0.0;
    let mut var_b = 0.0;
    for i in 0..n {
        let da = a[i] - mean_a;
        let db = b[i] - mean_b;
        cov += da * db;
        var_a += da * da;
        var_b += db * db;
    }
    if var_a <= f64::EPSILON || var_b <= f64::EPSILON {
        return None;
    }
    Some((cov / (var_a.sqrt() * var_b.sqrt())).clamp(-1.0, 1.0))
}

/// Build a correlation matrix from per-symbol close series. Aligns each pair on
/// its overlapping tail (the shorter of the two return series) and stores the
/// Pearson correlation of their log returns. Pairs with insufficient overlap or
/// zero variance are simply omitted (→ the matrix's 1.0 fallback applies).
pub fn compute_correlation_matrix(closes_by_symbol: &HashMap<String, Vec<f64>>) -> CorrelationMatrix {
    let returns: HashMap<&String, Vec<f64>> = closes_by_symbol
        .iter()
        .map(|(sym, closes)| (sym, log_returns(closes)))
        .collect();
    let symbols: Vec<&String> = returns.keys().copied().collect();
    let mut matrix = CorrelationMatrix::new();
    for i in 0..symbols.len() {
        for j in (i + 1)..symbols.len() {
            let (ra, rb) = (&returns[symbols[i]], &returns[symbols[j]]);
            // Align on the most-recent overlapping window (tails).
            let n = ra.len().min(rb.len());
            if n < 2 {
                continue;
            }
            let a_tail = &ra[ra.len() - n..];
            let b_tail = &rb[rb.len() - n..];
            if let Some(rho) = pearson(a_tail, b_tail) {
                matrix.set(symbols[i], symbols[j], rho);
            }
        }
    }
    matrix
}

/// Variance-based effective exposure: `sqrt(Σ_i Σ_j w_i w_j ρ_ij)`. `signed` is
/// (symbol, signed_notional) — longs positive, shorts negative. The double sum
/// is always ≥ 0 for a valid (PSD) correlation matrix; we clamp to 0 before the
/// sqrt to be robust to tiny negative values from an inconsistent stored matrix.
pub fn effective_exposure(signed: &[(String, f64)], corr: &CorrelationMatrix) -> f64 {
    let mut acc = 0.0;
    for (sym_i, w_i) in signed {
        for (sym_j, w_j) in signed {
            acc += w_i * w_j * corr.get(sym_i, sym_j);
        }
    }
    acc.max(0.0).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matrix_is_symmetric_with_diagonal_one_and_conservative_fallback() {
        let mut m = CorrelationMatrix::new();
        m.set("BTCUSDT", "ethusdt", 0.8);
        assert_eq!(m.get("BTCUSDT", "BTCUSDT"), 1.0);
        assert_eq!(m.get("ETHUSDT", "BTCUSDT"), 0.8); // order-independent + case
        assert_eq!(m.get("BTCUSDT", "SOLUSDT"), 1.0); // unknown → conservative 1.0
    }

    #[test]
    fn pearson_perfect_and_anti() {
        let a = [1.0, 2.0, 3.0, 4.0];
        let up = [2.0, 4.0, 6.0, 8.0];
        let down = [4.0, 3.0, 2.0, 1.0];
        assert!((pearson(&a, &up).unwrap() - 1.0).abs() < 1e-9);
        assert!((pearson(&a, &down).unwrap() + 1.0).abs() < 1e-9);
        assert!(pearson(&[1.0, 1.0, 1.0], &[1.0, 2.0, 3.0]).is_none()); // zero variance
    }

    #[test]
    fn effective_exposure_collapses_to_sum_when_perfectly_correlated() {
        // Default matrix → all ρ = 1.0 → effective == |sum of signed notionals|.
        let corr = CorrelationMatrix::new();
        let positions = vec![("BTCUSDT".to_string(), 10_000.0), ("ETHUSDT".to_string(), 10_000.0)];
        let eff = effective_exposure(&positions, &corr);
        assert!((eff - 20_000.0).abs() < 1e-6, "perfectly-correlated longs add up: {eff}");
    }

    #[test]
    fn effective_exposure_hedge_reduces_when_correlated() {
        let mut corr = CorrelationMatrix::new();
        corr.set("BTCUSDT", "ETHUSDT", 1.0);
        // Long BTC, short ETH of equal size, ρ=1 → near-perfect hedge → ~0.
        let positions = vec![("BTCUSDT".to_string(), 10_000.0), ("ETHUSDT".to_string(), -10_000.0)];
        let eff = effective_exposure(&positions, &corr);
        assert!(eff < 1e-6, "perfectly-correlated offsetting positions hedge to ~0: {eff}");
    }

    #[test]
    fn effective_exposure_independent_is_root_sum_squares() {
        let mut corr = CorrelationMatrix::new();
        corr.set("AAA", "BBB", 0.0);
        let positions = vec![("AAA".to_string(), 3_000.0), ("BBB".to_string(), 4_000.0)];
        let eff = effective_exposure(&positions, &corr);
        // sqrt(3000^2 + 4000^2) = 5000.
        assert!((eff - 5_000.0).abs() < 1e-6, "independent → RSS: {eff}");
    }

    #[test]
    fn compute_matrix_from_closes() {
        let mut closes = HashMap::new();
        closes.insert("AAA".to_string(), vec![100.0, 101.0, 102.0, 103.0, 104.0]);
        closes.insert("BBB".to_string(), vec![50.0, 50.5, 51.0, 51.5, 52.0]); // moves together
        let m = compute_correlation_matrix(&closes);
        assert!(m.get("AAA", "BBB") > 0.9, "co-moving series → high correlation");
    }
}
