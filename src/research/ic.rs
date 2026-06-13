//! Information Coefficient (IC) tooling — the "does this feature contain any
//! predictive information at all?" gate that belongs *before* any model fit.
//!
//! The IC of a feature is the rank correlation between the feature value at bar
//! `t` and the realized forward return over the next horizon. We use **Spearman**
//! (rank) correlation rather than Pearson so a single fat-tailed crypto candle
//! can't manufacture a spurious linear relationship — only the monotonic ordering
//! matters.
//!
//! A single full-sample IC is almost worthless: a feature can look predictive
//! over 2021 and invert over 2022. So everything here is reported **per
//! walk-forward fold**, and the headline numbers are stability measures across
//! folds (sign stability, information ratio, t-stat), not the pooled IC. This is
//! the same discipline the vol-forecast walk-forward uses: a feature only earns
//! attention if its IC keeps the *same sign with usable magnitude across unseen
//! time*, not if it scored well once.
//!
//! Honest expectations for crypto: a price-derived indicator with a stable
//! out-of-sample |IC| above ~0.02 is already notable; anything claiming |IC| >
//! 0.1 on real forward returns is almost certainly a bug or a look-ahead leak.

use crate::data_sources::binance_funding::FundingPoint;

/// Average ranks (1-based), assigning the mean rank to tied values.
fn average_ranks(v: &[f64]) -> Vec<f64> {
    let n = v.len();
    let mut idx: Vec<usize> = (0..n).collect();
    idx.sort_by(|&a, &b| v[a].partial_cmp(&v[b]).unwrap_or(std::cmp::Ordering::Equal));
    let mut ranks = vec![0.0_f64; n];
    let mut i = 0;
    while i < n {
        let mut j = i + 1;
        while j < n && v[idx[j]] == v[idx[i]] {
            j += 1;
        }
        // Average rank for the tie group [i, j): ranks (i+1 .. j) → mean.
        let avg = ((i + 1 + j) as f64) / 2.0;
        for &k in &idx[i..j] {
            ranks[k] = avg;
        }
        i = j;
    }
    ranks
}

/// Pearson correlation of two equal-length, finite series. Returns 0 when either
/// has zero variance or fewer than 3 points.
pub fn pearson(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len().min(y.len());
    if n < 3 {
        return 0.0;
    }
    let nf = n as f64;
    let mx = x[..n].iter().sum::<f64>() / nf;
    let my = y[..n].iter().sum::<f64>() / nf;
    let (mut cov, mut vx, mut vy) = (0.0, 0.0, 0.0);
    for i in 0..n {
        let dx = x[i] - mx;
        let dy = y[i] - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    if vx <= 0.0 || vy <= 0.0 {
        return 0.0;
    }
    cov / (vx.sqrt() * vy.sqrt())
}

/// Spearman rank correlation = Pearson of the average ranks. Inputs must already
/// be the finite, paired samples (filter NaNs before calling).
pub fn spearman(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len().min(y.len());
    if n < 3 {
        return 0.0;
    }
    let rx = average_ranks(&x[..n]);
    let ry = average_ranks(&y[..n]);
    pearson(&rx, &ry)
}

/// Aggregate IC statistics for one feature across walk-forward folds.
#[derive(Debug, Clone)]
pub struct IcSummary {
    /// Mean of the per-fold ICs.
    pub mean_ic: f64,
    /// Standard deviation of the per-fold ICs (fold-to-fold instability).
    pub std_ic: f64,
    /// Information ratio of the IC series: `mean_ic / std_ic`. How large the
    /// edge is relative to how much it wobbles between regimes.
    pub ir: f64,
    /// t-statistic of the mean IC across folds: `mean / (std / sqrt(n_folds))`.
    pub t_stat: f64,
    /// Fraction of folds whose IC has the same sign as `mean_ic`. 1.0 = the
    /// feature never flipped direction on unseen data.
    pub sign_stability: f64,
    /// Number of folds that contributed an IC (had enough finite pairs).
    pub n_folds: usize,
    /// Total finite (feature, target) pairs used across all folds.
    pub n_samples: usize,
    /// The per-fold ICs, in chronological fold order.
    pub per_fold: Vec<f64>,
}

impl IcSummary {
    fn empty() -> Self {
        IcSummary {
            mean_ic: 0.0,
            std_ic: 0.0,
            ir: 0.0,
            t_stat: 0.0,
            sign_stability: 0.0,
            n_folds: 0,
            n_samples: 0,
            per_fold: Vec::new(),
        }
    }
}

/// Contiguous, equal-width folds spanning `0..n`. The last fold absorbs the
/// remainder. Folds with width 0 are omitted.
pub fn equal_folds(n: usize, k: usize) -> Vec<(usize, usize)> {
    if n == 0 || k == 0 {
        return Vec::new();
    }
    let k = k.min(n);
    let width = n / k;
    let mut out = Vec::with_capacity(k);
    let mut lo = 0;
    for f in 0..k {
        let hi = if f + 1 == k { n } else { lo + width };
        if hi > lo {
            out.push((lo, hi));
        }
        lo = hi;
    }
    out
}

/// Per-fold Spearman IC of `feature` against `target`, then aggregated. Pairs
/// where either value is non-finite are skipped (so funding columns that are
/// undefined before the first settlement simply don't contribute). A fold with
/// fewer than `min_per_fold` finite pairs is dropped entirely.
pub fn rolling_ic(
    feature: &[f64],
    target: &[f64],
    folds: &[(usize, usize)],
    min_per_fold: usize,
) -> IcSummary {
    let n = feature.len().min(target.len());
    let mut per_fold = Vec::new();
    let mut total = 0usize;
    for &(lo, hi) in folds {
        let hi = hi.min(n);
        if lo >= hi {
            continue;
        }
        let mut fx = Vec::new();
        let mut fy = Vec::new();
        for i in lo..hi {
            let (a, b) = (feature[i], target[i]);
            if a.is_finite() && b.is_finite() {
                fx.push(a);
                fy.push(b);
            }
        }
        if fx.len() < min_per_fold {
            continue;
        }
        total += fx.len();
        per_fold.push(spearman(&fx, &fy));
    }

    let k = per_fold.len();
    if k == 0 {
        return IcSummary::empty();
    }
    let mean = per_fold.iter().sum::<f64>() / k as f64;
    let var = if k > 1 {
        per_fold.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>() / (k as f64 - 1.0)
    } else {
        0.0
    };
    let std = var.sqrt();
    let ir = if std > 0.0 { mean / std } else { 0.0 };
    let t_stat = if std > 0.0 {
        mean / (std / (k as f64).sqrt())
    } else {
        0.0
    };
    let same_sign = per_fold
        .iter()
        .filter(|x| x.signum() == mean.signum() && **x != 0.0)
        .count();
    let sign_stability = same_sign as f64 / k as f64;

    IcSummary {
        mean_ic: mean,
        std_ic: std,
        ir,
        t_stat,
        sign_stability,
        n_folds: k,
        n_samples: total,
        per_fold,
    }
}

/// Deterministic 64-bit PRNG (SplitMix64). Seeded explicitly so a permutation
/// p-value is *reproducible* across runs — a research tool that prints a
/// different significance every invocation is worse than useless.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Outcome of a circular-shift permutation test on a feature's walk-forward IC.
///
/// The question it answers is the one that comes *after* "the IC is 0.03": could
/// a feature with no real relationship to forward returns have produced an IC
/// this large by chance? We build the null distribution empirically.
#[derive(Debug, Clone)]
pub struct PermIc {
    /// The real (un-permuted) mean IC across folds — same number `rolling_ic`
    /// reports, copied here so the caller has the matched pair.
    pub observed_ic: f64,
    /// Mean of `|mean_IC|` over the permuted samples — the typical IC magnitude
    /// pure noise manufactures on this data. ChatGPT's "Shuffled IC".
    pub null_mean_abs: f64,
    /// 95th percentile of `|mean_IC|` over the permuted samples — the noise
    /// *ceiling*. An observed |IC| below this bar is indistinguishable from luck.
    pub null_p95_abs: f64,
    /// Two-sided permutation p-value: the fraction of permutations whose |mean_IC|
    /// equalled or beat the observed |mean_IC|, with the standard +1 correction
    /// (Phipson–Smyth) so a genuine signal never reports an impossible p=0.
    pub p_value: f64,
    /// Number of permutations that actually contributed (folds were usable).
    pub n_perms: usize,
}

impl PermIc {
    fn null_signal(observed_ic: f64) -> Self {
        PermIc {
            observed_ic,
            null_mean_abs: 0.0,
            null_p95_abs: 0.0,
            p_value: 1.0,
            n_perms: 0,
        }
    }
}

/// Permutation test for a single feature's walk-forward IC, using **circular
/// shifts** of the target rather than an i.i.d. shuffle.
///
/// Why circular shift and not `shuffle`: the IC target is an *overlapping*
/// forward return, so adjacent targets are heavily autocorrelated. A plain
/// shuffle destroys that serial structure, shrinking the null distribution and
/// making almost any feature look "significant" — the exact false-positive trap
/// the test is meant to catch. Rotating the target by a random offset
/// `target[(i + k) % n]` preserves its autocorrelation *exactly* while breaking
/// its alignment with the feature, which is the correct null for serially
/// correlated series. The feature (with its own NaN pattern) is held fixed.
pub fn permutation_ic(
    feature: &[f64],
    target: &[f64],
    folds: &[(usize, usize)],
    min_per_fold: usize,
    n_perms: usize,
    seed: u64,
) -> PermIc {
    let n = feature.len().min(target.len());
    let observed = rolling_ic(feature, target, folds, min_per_fold);
    if observed.n_folds == 0 || n < 4 || n_perms == 0 {
        return PermIc::null_signal(observed.mean_ic);
    }
    let observed_abs = observed.mean_ic.abs();

    // Avoid near-identity rotations (offsets a few bars from 0 or n leave most of
    // the series aligned), which would bias the null toward the observed value.
    let guard = (n / 50).max(1);
    let span = n.saturating_sub(2 * guard);
    if span == 0 {
        return PermIc::null_signal(observed.mean_ic);
    }

    let mut state = seed ^ 0xD1B5_4A32_D192_ED03;
    let mut shifted = vec![0.0_f64; n];
    let mut null_abs: Vec<f64> = Vec::with_capacity(n_perms);
    for _ in 0..n_perms {
        let k = guard + (splitmix64(&mut state) as usize) % span;
        for i in 0..n {
            shifted[i] = target[(i + k) % n];
        }
        let s = rolling_ic(&feature[..n], &shifted, folds, min_per_fold);
        if s.n_folds > 0 {
            null_abs.push(s.mean_ic.abs());
        }
    }

    let m = null_abs.len();
    if m == 0 {
        return PermIc::null_signal(observed.mean_ic);
    }
    let at_least = null_abs.iter().filter(|x| **x >= observed_abs).count();
    let p_value = (at_least as f64 + 1.0) / (m as f64 + 1.0);
    let null_mean_abs = null_abs.iter().sum::<f64>() / m as f64;
    let mut sorted = null_abs;
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let idx = (((m as f64) * 0.95).ceil() as usize).saturating_sub(1).min(m - 1);
    let null_p95_abs = sorted[idx];

    PermIc {
        observed_ic: observed.mean_ic,
        null_mean_abs,
        null_p95_abs,
        p_value,
        n_perms: m,
    }
}

/// Funding-rate features aligned to a set of candle timestamps. Each vector is
/// the same length as the `times_ms` passed to [`align_funding`]; entries before
/// the first settled funding event are `f64::NAN`.
#[derive(Debug, Clone)]
pub struct FundingFeatures {
    /// Last *already-settled* per-period funding rate, forward-filled.
    pub rate: Vec<f64>,
    /// Z-score of the last settled rate over the trailing window of settlement
    /// events. The relative, regime-normalised form — a crowded-positioning
    /// proxy that ChatGPT-style funding-contrarian logic actually keys on.
    pub zscore: Vec<f64>,
    /// Sum of the last `cum_window` settled rates — recent cumulative funding
    /// pressure (how much one side has been paying to hold the position).
    pub cumulative: Vec<f64>,
}

/// Attach causal funding features to ascending candle timestamps.
///
/// For each `t` in `times_ms` we take the most recent funding event that had
/// **already settled** (`event.time_ms <= t`) and read off its rate, the z-score
/// of that rate over the trailing `z_window` events, and the sum over the
/// trailing `cum_window` events. Because only settled funding is ever used,
/// there is no look-ahead. `times_ms` must be sorted ascending; `funding` is
/// sorted internally.
pub fn align_funding(
    times_ms: &[i64],
    funding: &[FundingPoint],
    z_window: usize,
    cum_window: usize,
) -> FundingFeatures {
    let n = times_ms.len();
    let mut out = FundingFeatures {
        rate: vec![f64::NAN; n],
        zscore: vec![f64::NAN; n],
        cumulative: vec![f64::NAN; n],
    };
    if funding.is_empty() {
        return out;
    }
    let mut events = funding.to_vec();
    events.sort_by_key(|p| p.time_ms);

    // Precompute per-event z-score and cumulative sum once; many candles map to
    // the same settlement, so we don't want to recompute these per timestamp.
    let m = events.len();
    let z_window = z_window.max(2);
    let cum_window = cum_window.max(1);
    let mut ev_rate = vec![0.0_f64; m];
    let mut ev_z = vec![f64::NAN; m];
    let mut ev_cum = vec![0.0_f64; m];
    for j in 0..m {
        ev_rate[j] = events[j].rate;
        let zlo = (j + 1).saturating_sub(z_window);
        let window = &events[zlo..=j];
        if window.len() >= 2 {
            let mean = window.iter().map(|p| p.rate).sum::<f64>() / window.len() as f64;
            let var = window
                .iter()
                .map(|p| (p.rate - mean) * (p.rate - mean))
                .sum::<f64>()
                / (window.len() as f64 - 1.0);
            let sd = var.sqrt();
            if sd > 0.0 {
                ev_z[j] = (events[j].rate - mean) / sd;
            } else {
                ev_z[j] = 0.0;
            }
        }
        let clo = (j + 1).saturating_sub(cum_window);
        ev_cum[j] = events[clo..=j].iter().map(|p| p.rate).sum();
    }

    // Two-pointer sweep: for each ascending timestamp, advance to the latest
    // settled event.
    let mut last = -1i64; // index into events of the last settled event
    let mut j = 0usize;
    for (ti, &t) in times_ms.iter().enumerate() {
        while j < m && events[j].time_ms <= t {
            last = j as i64;
            j += 1;
        }
        if last >= 0 {
            let l = last as usize;
            out.rate[ti] = ev_rate[l];
            out.zscore[ti] = ev_z[l];
            out.cumulative[ti] = ev_cum[l];
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spearman_perfect_monotonic_is_one() {
        let x = [1.0, 2.0, 3.0, 4.0, 5.0];
        let y = [10.0, 20.0, 30.0, 40.0, 50.0];
        assert!((spearman(&x, &y) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn spearman_monotonic_but_nonlinear_still_one() {
        // Pearson would be < 1 here; Spearman keys only on ordering.
        let x = [1.0, 2.0, 3.0, 4.0, 5.0];
        let y = [1.0, 4.0, 9.0, 16.0, 25.0];
        assert!((spearman(&x, &y) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn spearman_reversed_is_minus_one() {
        let x = [1.0, 2.0, 3.0, 4.0, 5.0];
        let y = [5.0, 4.0, 3.0, 2.0, 1.0];
        assert!((spearman(&x, &y) + 1.0).abs() < 1e-9);
    }

    #[test]
    fn equal_folds_partition_covers_range() {
        let folds = equal_folds(103, 4);
        assert_eq!(folds.first().unwrap().0, 0);
        assert_eq!(folds.last().unwrap().1, 103);
        for w in folds.windows(2) {
            assert_eq!(w[0].1, w[1].0); // contiguous, no gaps/overlaps
        }
    }

    #[test]
    fn rolling_ic_skips_nan_pairs_and_aggregates() {
        // Feature equals target everywhere it's defined → IC = 1 per fold.
        let feat = [1.0, 2.0, 3.0, 4.0, f64::NAN, 6.0, 7.0, 8.0];
        let tgt = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let folds = [(0usize, 4usize), (4usize, 8usize)];
        let s = rolling_ic(&feat, &tgt, &folds, 3);
        assert_eq!(s.n_folds, 2);
        assert!((s.mean_ic - 1.0).abs() < 1e-9);
        assert!((s.sign_stability - 1.0).abs() < 1e-9);
        assert_eq!(s.n_samples, 7); // one NaN pair dropped
    }

    #[test]
    fn permutation_flags_pure_noise_as_insignificant() {
        // A feature unrelated to the target: deterministic but with no monotonic
        // tie to `tgt`. The permutation null should swallow the observed IC, i.e.
        // a non-tiny p-value. (We assert it's clearly not "significant".)
        let n = 600;
        let feat: Vec<f64> = (0..n).map(|i| ((i * 7919) % 101) as f64).collect();
        let tgt: Vec<f64> = (0..n).map(|i| ((i * 104_729) % 97) as f64 - 48.0).collect();
        let folds = equal_folds(n, 8);
        let p = permutation_ic(&feat, &tgt, &folds, 30, 200, 12345);
        assert!(p.n_perms > 100, "expected a populated null distribution");
        assert!(
            p.p_value > 0.10,
            "pure noise should not be significant, got p={}",
            p.p_value
        );
    }

    #[test]
    fn permutation_flags_real_signal_as_significant() {
        // Feature == target everywhere: a perfect, stable IC of 1.0 per fold. No
        // circular shift of the target can reproduce that alignment, so the null
        // |IC| stays well below 1 and the p-value hits the floor 1/(m+1).
        let n = 600;
        let feat: Vec<f64> = (0..n).map(|i| (i as f64).sin()).collect();
        let tgt = feat.clone();
        let folds = equal_folds(n, 8);
        let p = permutation_ic(&feat, &tgt, &folds, 30, 200, 999);
        assert!((p.observed_ic - 1.0).abs() < 1e-9);
        assert!(p.null_p95_abs < 0.9, "null ceiling should be far below 1.0");
        assert!(
            p.p_value < 0.02,
            "a perfect signal should be significant, got p={}",
            p.p_value
        );
    }

    #[test]
    fn permutation_is_deterministic_for_a_fixed_seed() {
        let n = 400;
        let feat: Vec<f64> = (0..n).map(|i| ((i * 31) % 67) as f64).collect();
        let tgt: Vec<f64> = (0..n).map(|i| ((i * 53) % 71) as f64).collect();
        let folds = equal_folds(n, 6);
        let a = permutation_ic(&feat, &tgt, &folds, 20, 150, 7);
        let b = permutation_ic(&feat, &tgt, &folds, 20, 150, 7);
        assert_eq!(a.p_value, b.p_value);
        assert_eq!(a.null_p95_abs, b.null_p95_abs);
    }

    #[test]
    fn align_funding_is_causal_and_forward_filled() {
        let funding = vec![
            FundingPoint { time_ms: 100, rate: 0.001 },
            FundingPoint { time_ms: 200, rate: 0.003 },
        ];
        // t=50 is before any settlement → NaN; t=150 sees only the first; t=250
        // sees both (latest = second).
        let times = [50, 150, 250];
        let f = align_funding(&times, &funding, 8, 8);
        assert!(f.rate[0].is_nan());
        assert!((f.rate[1] - 0.001).abs() < 1e-12);
        assert!((f.rate[2] - 0.003).abs() < 1e-12);
        // Cumulative at t=250 sums both settled rates.
        assert!((f.cumulative[2] - 0.004).abs() < 1e-12);
    }
}
