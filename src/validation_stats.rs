//! Honest validation statistics for parameter search.
//!
//! When you sample tens of thousands of configurations and keep the best, the
//! winner's in-sample score is inflated by luck: the maximum of many noisy
//! estimates is biased high even when none of the configs has real skill. These
//! helpers quantify that so an overfit "winner" can be rejected cheaply, before
//! it is ever deployed.
//!
//! Two tools:
//!   * [`deflated_sharpe`] — the López de Prado multiple-testing haircut. Given
//!     the Sharpe-like scores of ALL trials and the trial count N, it estimates
//!     the Sharpe you'd expect from the luckiest of N skill-less trials
//!     (`expected_max_under_null`) and deflates the best observed score by it.
//!     A `probabilistic_sharpe` (PSR/DSR) gives the probability the best config
//!     beats that null benchmark.
//!   * [`bootstrap_mean_gt_zero_pvalue`] — a one-sided bootstrap p-value for
//!     "is the mean of this sample > 0?". Used on per-segment alpha (strategy −
//!     buy-and-hold) returns.
//!
//! DATA CAVEAT: the kernel search exposes only per-segment returns (3–12 values
//! per trial), not per-bar or per-trade series. So the per-trial Sharpe is a
//! coarse segment-level statistic and the bootstrap has LOW POWER with few
//! segments. The cross-trial deflation (which uses N = thousands of trials) is
//! the statistically strong lever here; the per-config bootstrap is a coarse
//! "is this obviously noise" filter, not proof of edge. Treat it accordingly.

/// Euler–Mascheroni constant (used in the expected-maximum-of-N approximation).
const EULER_MASCHERONI: f64 = 0.577_215_664_901_532_9;

/// Sample mean and (Bessel-corrected) standard deviation. Returns (0,0) for
/// fewer than two samples.
pub fn mean_std(xs: &[f64]) -> (f64, f64) {
    let n = xs.len();
    if n < 2 {
        return (xs.first().copied().unwrap_or(0.0), 0.0);
    }
    let mean = xs.iter().sum::<f64>() / n as f64;
    let var = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n as f64 - 1.0);
    (mean, var.sqrt())
}

/// Sample skewness and excess kurtosis (population estimators). Returns (0,0)
/// when the series is too short or has zero variance.
fn skew_kurtosis(xs: &[f64]) -> (f64, f64) {
    let n = xs.len();
    if n < 3 {
        return (0.0, 0.0);
    }
    let nf = n as f64;
    let mean = xs.iter().sum::<f64>() / nf;
    let m2 = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / nf;
    if m2 <= f64::EPSILON {
        return (0.0, 0.0);
    }
    let m3 = xs.iter().map(|x| (x - mean).powi(3)).sum::<f64>() / nf;
    let m4 = xs.iter().map(|x| (x - mean).powi(4)).sum::<f64>() / nf;
    let skew = m3 / m2.powf(1.5);
    let excess_kurt = m4 / (m2 * m2) - 3.0;
    (skew, excess_kurt)
}

/// Standard normal CDF via the error function (Abramowitz & Stegun 7.1.26).
pub fn normal_cdf(x: f64) -> f64 {
    0.5 * (1.0 + erf(x / std::f64::consts::SQRT_2))
}

fn erf(x: f64) -> f64 {
    // Max abs error ~1.5e-7.
    let t = 1.0 / (1.0 + 0.327_591_1 * x.abs());
    let y = 1.0
        - (((((1.061_405_429 * t - 1.453_152_027) * t) + 1.421_413_741) * t - 0.284_496_736) * t
            + 0.254_829_592)
            * t
            * (-x * x).exp();
    if x >= 0.0 { y } else { -y }
}

/// Inverse standard normal CDF (Acklam's rational approximation, |err| < 1e-9).
pub fn inv_normal_cdf(p: f64) -> f64 {
    if p <= 0.0 {
        return f64::NEG_INFINITY;
    }
    if p >= 1.0 {
        return f64::INFINITY;
    }
    // Coefficients.
    const A: [f64; 6] = [
        -3.969_683_028_665_376e1, 2.209_460_984_245_205e2, -2.759_285_104_469_687e2,
        1.383_577_518_672_690e2, -3.066_479_806_614_716e1, 2.506_628_277_459_239e0,
    ];
    const B: [f64; 5] = [
        -5.447_609_879_822_406e1, 1.615_858_368_580_409e2, -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1, -1.328_068_155_288_572e1,
    ];
    const C: [f64; 6] = [
        -7.784_894_002_430_293e-3, -3.223_964_580_411_365e-1, -2.400_758_277_161_838e0,
        -2.549_732_539_343_734e0, 4.374_664_141_464_968e0, 2.938_163_982_698_783e0,
    ];
    const D: [f64; 4] = [
        7.784_695_709_041_462e-3, 3.224_671_290_700_398e-1, 2.445_134_137_142_996e0,
        3.754_408_661_907_416e0,
    ];
    let p_low = 0.024_25;
    let p_high = 1.0 - p_low;
    if p < p_low {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p <= p_high {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    }
}

/// A per-trial score: the Sharpe of a return series (mean / stddev). Not
/// annualized — segments are arbitrary-length chunks, so this is a relative
/// score comparable across trials evaluated on the same segmentation. Returns
/// 0 when the series has no dispersion.
pub fn series_sharpe(returns: &[f64]) -> f64 {
    let (mean, std) = mean_std(returns);
    if std <= f64::EPSILON {
        0.0
    } else {
        mean / std
    }
}

/// Result of the multiple-testing (deflated Sharpe) analysis.
#[derive(Debug, Clone, Copy)]
pub struct DeflatedSharpe {
    /// The best config's own (segment-level) Sharpe.
    pub observed_sharpe: f64,
    /// Expected Sharpe of the luckiest of `n_trials` skill-less trials.
    pub expected_max_under_null: f64,
    /// observed − expected_max_under_null. > 0 means the winner beats what pure
    /// luck-over-N-trials would produce.
    pub deflated_sharpe: f64,
    /// Probability (0..1) the observed Sharpe exceeds the null benchmark, given
    /// the number of observations and the return distribution's skew/kurtosis
    /// (López de Prado's Deflated Sharpe Ratio). LOW `n_obs` ⇒ treat as soft.
    pub probabilistic_sharpe: f64,
    /// N trials and observations that fed the estimate (for honest reporting).
    pub n_trials: usize,
    pub n_obs: usize,
    /// Cross-trial dispersion of Sharpe estimates (σ_SR).
    pub trial_sharpe_std: f64,
}

impl DeflatedSharpe {
    /// True when the winner is statistically distinguishable from the
    /// best-of-N-noise benchmark at the given confidence (e.g. 0.95).
    pub fn passes(&self, confidence: f64) -> bool {
        self.deflated_sharpe > 0.0 && self.probabilistic_sharpe >= confidence
    }
}

/// Deflated Sharpe / multiple-testing haircut.
///
/// * `best_returns` — the winning config's return series (per-segment here).
/// * `all_trial_sharpes` — `series_sharpe` of EVERY trial (the search width).
/// * `n_trials` — number of independent trials run (== all_trial_sharpes.len()).
///
/// The expected maximum Sharpe under the null (no skill) is approximated by
///   σ_SR · [(1−γ)·Z⁻¹(1 − 1/N) + γ·Z⁻¹(1 − 1/(N·e))]
/// (Bailey & López de Prod, "The Deflated Sharpe Ratio"). The PSR then asks
/// whether the observed Sharpe clears that benchmark given the sample size and
/// non-normality of returns.
pub fn deflated_sharpe(
    best_returns: &[f64],
    all_trial_sharpes: &[f64],
    n_trials: usize,
) -> DeflatedSharpe {
    let observed = series_sharpe(best_returns);
    let n_obs = best_returns.len();
    let (_, sigma_sr) = mean_std(all_trial_sharpes);
    let n = n_trials.max(2) as f64;

    // E[max of N standard-normal draws] ≈ (1−γ)·Φ⁻¹(1−1/N) + γ·Φ⁻¹(1−1/(N·e)).
    let z1 = inv_normal_cdf(1.0 - 1.0 / n);
    let z2 = inv_normal_cdf(1.0 - 1.0 / (n * std::f64::consts::E));
    let expected_max_under_null = sigma_sr * ((1.0 - EULER_MASCHERONI) * z1 + EULER_MASCHERONI * z2);

    let deflated = observed - expected_max_under_null;

    // Probabilistic Sharpe Ratio against the inflated benchmark.
    let psr = if n_obs >= 3 {
        let (skew, ex_kurt) = skew_kurtosis(best_returns);
        // Variance of the Sharpe estimator (Mertens): 1 − skew·SR + ((kurt−1)/4)·SR².
        // ex_kurt is EXCESS kurtosis, so kurtosis = ex_kurt + 3 ⇒ (kurt−1)/4 = (ex_kurt+2)/4.
        let denom = (1.0 - skew * observed + ((ex_kurt + 2.0) / 4.0) * observed * observed).max(1e-9);
        let stat = (observed - expected_max_under_null) * ((n_obs as f64 - 1.0).max(1.0)).sqrt() / denom.sqrt();
        normal_cdf(stat)
    } else {
        // Not enough observations to estimate a distribution; report neutral.
        0.5
    };

    DeflatedSharpe {
        observed_sharpe: observed,
        expected_max_under_null,
        deflated_sharpe: deflated,
        probabilistic_sharpe: psr,
        n_trials,
        n_obs,
        trial_sharpe_std: sigma_sr,
    }
}

/// One-sided bootstrap p-value for H0: mean(samples) ≤ 0 vs H1: mean > 0.
/// Returns the fraction of bootstrap-resampled means that are ≤ 0 — small p
/// means the positive mean is unlikely to be a resampling artifact. With few
/// samples this has LOW POWER (see module docs). Deterministic given `rng`.
pub fn bootstrap_mean_gt_zero_pvalue(
    samples: &[f64],
    n_resamples: usize,
    rng: &mut impl rand::Rng,
) -> f64 {
    use rand::RngExt;
    let n = samples.len();
    if n == 0 || n_resamples == 0 {
        return 1.0;
    }
    let mut le_zero = 0usize;
    for _ in 0..n_resamples {
        let mut acc = 0.0;
        for _ in 0..n {
            acc += samples[rng.random_range(0..n)];
        }
        if acc / n as f64 <= 0.0 {
            le_zero += 1;
        }
    }
    le_zero as f64 / n_resamples as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, SeedableRng};

    #[test]
    fn inv_normal_cdf_known_points() {
        assert!((inv_normal_cdf(0.5)).abs() < 1e-6);
        assert!((inv_normal_cdf(0.975) - 1.959_963_98).abs() < 1e-4);
        assert!((inv_normal_cdf(0.025) + 1.959_963_98).abs() < 1e-4);
    }

    #[test]
    fn normal_cdf_known_points() {
        assert!((normal_cdf(0.0) - 0.5).abs() < 1e-6);
        assert!((normal_cdf(1.96) - 0.975).abs() < 1e-3);
    }

    #[test]
    fn deflation_grows_with_trial_count() {
        // Same observed best, but more trials ⇒ higher null benchmark ⇒ smaller deflated.
        let best = vec![1.0, 0.5, 1.5, 0.8, 1.2];
        let sharpes: Vec<f64> = (0..100).map(|i| (i as f64 % 7.0 - 3.0) / 3.0).collect();
        let few = deflated_sharpe(&best, &sharpes[..10], 10);
        let many = deflated_sharpe(&best, &sharpes, 100);
        assert!(many.expected_max_under_null >= few.expected_max_under_null);
        assert!(many.deflated_sharpe <= few.deflated_sharpe);
    }

    #[test]
    fn bootstrap_pvalue_low_for_clearly_positive() {
        let mut rng = StdRng::seed_from_u64(42);
        let pos = vec![5.0, 6.0, 4.5, 5.5, 6.2, 4.8, 5.1, 5.9];
        let p = bootstrap_mean_gt_zero_pvalue(&pos, 2000, &mut rng);
        assert!(p < 0.01, "expected tiny p for clearly-positive sample, got {p}");
    }

    #[test]
    fn bootstrap_pvalue_high_for_zero_centered() {
        let mut rng = StdRng::seed_from_u64(7);
        let mixed = vec![-2.0, 2.0, -1.5, 1.5, -1.0, 1.0, -0.5, 0.5];
        let p = bootstrap_mean_gt_zero_pvalue(&mixed, 2000, &mut rng);
        assert!(p > 0.2, "expected large p for zero-centered sample, got {p}");
    }
}
