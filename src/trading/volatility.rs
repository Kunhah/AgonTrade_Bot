//! Realized-volatility estimators from OHLC bars.
//!
//! Close-to-close stdev (see [`crate::trading::vol_targeting::realized_annualized_vol`])
//! is the simplest realized-vol estimator but it discards intra-bar information.
//! For the same lookback, range-based estimators are statistically more efficient
//! (lower estimator variance) because each bar's high-low range carries a richer
//! signal than just its close.
//!
//! Efficiency vs. close-to-close (under the GBM-with-zero-drift assumption the
//! estimators are derived from):
//!   * Parkinson           — ~5×
//!   * Garman-Klass        — ~7.4×
//!
//! Both estimators assume zero drift over the bar. For short crypto bars
//! (≤ 1d) the drift term is negligible vs. the diffusion term, so this is safe.
//! For weekly/monthly bars the bias becomes material — prefer close-to-close
//! or a drift-corrected estimator (Rogers-Satchell, Yang-Zhang) at that scale.
//!
//! Crypto note: Yang-Zhang's overnight-gap correction is unnecessary here —
//! crypto trades 24/7, so the open of bar i equals the close of bar i-1 and
//! the gap term is structurally zero.

/// Parkinson (1980) high-low range estimator.
///
/// Per-bar variance contribution: `(1 / (4 ln 2)) * (ln(H/L))²`.
/// Averaged over N bars and scaled by `bars_per_year`.
///
/// Returns `None` when fewer than 2 valid bars are available, slice lengths
/// disagree, or all bars have H == L.
pub fn parkinson_vol(highs: &[f64], lows: &[f64], bars_per_year: f64) -> Option<f64> {
    if highs.len() != lows.len() || highs.len() < 2 {
        return None;
    }
    if !(bars_per_year > 0.0 && bars_per_year.is_finite()) {
        return None;
    }

    const FOUR_LN_2: f64 = 4.0 * std::f64::consts::LN_2;

    let mut sum_sq = 0.0;
    let mut n = 0usize;
    for (&h, &l) in highs.iter().zip(lows.iter()) {
        if !(h.is_finite() && l.is_finite() && h > 0.0 && l > 0.0 && h >= l) {
            continue;
        }
        let log_range = (h / l).ln();
        sum_sq += log_range * log_range;
        n += 1;
    }

    if n < 2 {
        return None;
    }
    let per_bar_var = sum_sq / (n as f64 * FOUR_LN_2);
    let annual = (per_bar_var * bars_per_year).sqrt();
    if !annual.is_finite() || annual <= 0.0 {
        None
    } else {
        Some(annual)
    }
}

/// Garman-Klass (1980) OHLC estimator.
///
/// Per-bar variance contribution:
/// `0.5 * (ln(H/L))² - (2 ln 2 - 1) * (ln(C/O))²`.
/// Averaged over N bars and scaled by `bars_per_year`.
///
/// The per-bar term can go negative on individual bars (when the open-to-close
/// move dominates the high-low range); this is expected — the estimator is
/// only unbiased in expectation, not bar-by-bar. We do not clip negatives.
///
/// Returns `None` when fewer than 2 valid bars are available, slice lengths
/// disagree, or the averaged variance is non-positive.
pub fn garman_klass_vol(
    opens: &[f64],
    highs: &[f64],
    lows: &[f64],
    closes: &[f64],
    bars_per_year: f64,
) -> Option<f64> {
    let n_bars = opens.len();
    if highs.len() != n_bars || lows.len() != n_bars || closes.len() != n_bars || n_bars < 2 {
        return None;
    }
    if !(bars_per_year > 0.0 && bars_per_year.is_finite()) {
        return None;
    }

    const C: f64 = 2.0 * std::f64::consts::LN_2 - 1.0;

    let mut sum = 0.0;
    let mut n = 0usize;
    for i in 0..n_bars {
        let (o, h, l, c) = (opens[i], highs[i], lows[i], closes[i]);
        if !(o.is_finite()
            && h.is_finite()
            && l.is_finite()
            && c.is_finite()
            && o > 0.0
            && h > 0.0
            && l > 0.0
            && c > 0.0
            && h >= l
            && h >= o
            && h >= c
            && l <= o
            && l <= c)
        {
            continue;
        }
        let hl = (h / l).ln();
        let co = (c / o).ln();
        sum += 0.5 * hl * hl - C * co * co;
        n += 1;
    }

    if n < 2 {
        return None;
    }
    let per_bar_var = sum / n as f64;
    if per_bar_var <= 0.0 {
        return None;
    }
    let annual = (per_bar_var * bars_per_year).sqrt();
    if !annual.is_finite() || annual <= 0.0 {
        None
    } else {
        Some(annual)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trading::vol_targeting::realized_annualized_vol;

    /// Generate OHLC bars from a deterministic alternating ±pct return,
    /// where the bar's high/low straddle the open by `intrabar_pct`.
    fn synth_bars(n: usize, ret_pct: f64, intrabar_pct: f64) -> (Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>) {
        let mut o = Vec::with_capacity(n);
        let mut h = Vec::with_capacity(n);
        let mut l = Vec::with_capacity(n);
        let mut c = Vec::with_capacity(n);
        let mut price = 100.0;
        for i in 0..n {
            let next = if i % 2 == 0 { price * (1.0 + ret_pct) } else { price * (1.0 - ret_pct) };
            let bar_open = price;
            let bar_close = next;
            let mid = (bar_open + bar_close) / 2.0;
            o.push(bar_open);
            c.push(bar_close);
            h.push(mid * (1.0 + intrabar_pct));
            l.push(mid * (1.0 - intrabar_pct));
            price = next;
        }
        (o, h, l, c)
    }

    #[test]
    fn parkinson_doubles_when_range_doubles() {
        let n = 200;
        let (_, h1, l1, _) = synth_bars(n, 0.01, 0.01);
        let (_, h2, l2, _) = synth_bars(n, 0.02, 0.02);
        let v1 = parkinson_vol(&h1, &l1, 8760.0).unwrap();
        let v2 = parkinson_vol(&h2, &l2, 8760.0).unwrap();
        let ratio = v2 / v1;
        assert!((ratio - 2.0).abs() < 0.05, "ratio={}", ratio);
    }

    #[test]
    fn garman_klass_doubles_when_vol_doubles() {
        // Scale BOTH the open-to-close return and the intra-bar range, so the
        // total per-bar variance scales by 4× → σ by 2×. Scaling only one term
        // gives a non-2× ratio because GK weights the two terms separately.
        let n = 200;
        let (o1, h1, l1, c1) = synth_bars(n, 0.01, 0.01);
        let (o2, h2, l2, c2) = synth_bars(n, 0.02, 0.02);
        let v1 = garman_klass_vol(&o1, &h1, &l1, &c1, 8760.0).unwrap();
        let v2 = garman_klass_vol(&o2, &h2, &l2, &c2, 8760.0).unwrap();
        let ratio = v2 / v1;
        assert!((ratio - 2.0).abs() < 0.05, "ratio={}", ratio);
    }

    #[test]
    fn parkinson_more_efficient_than_close_to_close() {
        // For the same bar process, Parkinson should be in the same ballpark
        // as close-to-close vol but exhibit lower variance across runs. We
        // can't easily test variance in a unit test, so just confirm both
        // estimators agree on the right order of magnitude for the same data.
        let (_, h, l, c) = synth_bars(200, 0.01, 0.01);
        let pk = parkinson_vol(&h, &l, 8760.0).unwrap();
        let cc = realized_annualized_vol(&c, 8760.0).unwrap();
        let ratio = pk / cc;
        assert!(ratio > 0.3 && ratio < 3.0, "pk={} cc={}", pk, cc);
    }

    #[test]
    fn rejects_length_mismatch() {
        assert!(parkinson_vol(&[100.0, 101.0], &[99.0], 8760.0).is_none());
        assert!(garman_klass_vol(&[100.0], &[101.0, 102.0], &[99.0], &[100.5], 8760.0).is_none());
    }

    #[test]
    fn rejects_too_few_bars() {
        assert!(parkinson_vol(&[100.0], &[99.0], 8760.0).is_none());
        assert!(parkinson_vol(&[], &[], 8760.0).is_none());
        assert!(garman_klass_vol(&[100.0], &[101.0], &[99.0], &[100.5], 8760.0).is_none());
    }

    #[test]
    fn rejects_invalid_ohlc_shape() {
        // H < L is invalid.
        assert!(parkinson_vol(&[99.0, 99.0], &[100.0, 100.0], 8760.0).is_none());
        // GK requires H >= max(O,C) and L <= min(O,C).
        assert!(garman_klass_vol(
            &[100.0, 100.0],
            &[100.5, 100.5],
            &[99.5, 99.5],
            &[101.0, 101.0], // close above high — invalid
            8760.0,
        )
        .is_none());
    }

    #[test]
    fn flat_bars_return_none() {
        let flat = vec![100.0; 50];
        assert!(parkinson_vol(&flat, &flat, 8760.0).is_none());
        assert!(garman_klass_vol(&flat, &flat, &flat, &flat, 8760.0).is_none());
    }
}
