//! Bandit-style capital allocator across multiple strategy "arms".
//!
//! The idea (the 2026 "monitor what's working instead of predicting the regime"
//! approach): rather than build a regime classifier that switches strategies on,
//! run several strategies at once and let their REALIZED performance steer the
//! capital. The market "votes" with P&L on which logic is currently valid.
//!
//! This module is the pure allocation policy — given each arm's recent net-return
//! history it returns a weight vector that sums to ~1. It is deliberately:
//!   * **decayed** — recent observations weigh more (exponential half-life), so a
//!     strategy that stops working loses capital without us hand-tuning a regime;
//!   * **floored** — every arm keeps at least `floor` of the book, so a strategy
//!     that has been cold can't be starved to zero and then miss the regime turn
//!     ("premature exploitation" — the classic bandit failure). This is the
//!     "never let a strategy die" rule made concrete;
//!   * **soft** — capital is spread by relative strength, never a hard 100/0
//!     switch, which smooths the allocator's own mistakes.
//!
//! Two policies are provided: a deterministic `SoftmaxSharpe` (softmax over
//! decayed rolling Sharpe — the user-recommended `softmax(recent_sharpe)`), and a
//! `ThompsonGaussian` sampler (each arm's mean reward drawn from its posterior,
//! capital ∝ the positive samples) which explores naturally. The risk layer
//! (caps, max-DD, sizing) lives ABOVE this — the allocator only decides shares.
//!
//! Honest scope: this is a meta-layer. It can only help if the underlying arms
//! are individually sane and genuinely rotate leadership by regime; over a basket
//! of near-identical or uniformly-losing arms it cannot manufacture an edge, and
//! a static equal-weight ensemble is a famously hard baseline to beat. The
//! `--bandit` research mode exists precisely to check that honestly before any
//! live wiring.

/// Allocation policy. All policies return weights that sum to ~1 and respect the
/// per-arm floor.
#[derive(Debug, Clone, Copy)]
pub enum AllocPolicy {
    /// Static 1/N. The "ensemble, never switch off" baseline — and the bar the
    /// adaptive policies must clear to justify their complexity.
    EqualWeight,
    /// Softmax over each arm's decayed rolling Sharpe:
    /// `w_i ∝ exp(temperature · sharpe_i)`, then floored + renormalised. Higher
    /// `temperature` = more decisive (concentrates on the leader); 0 = equal
    /// weight. Deterministic.
    SoftmaxSharpe {
        temperature: f64,
        /// Half-life in observations for the exponential decay of returns.
        half_life: f64,
        /// Minimum share per arm in [0, 1/n).
        floor: f64,
    },
    /// Thompson sampling with a Gaussian reward model: draw each arm's mean
    /// reward from `Normal(decayed_mean, decayed_se)` and allocate proportional
    /// to the positive samples (floored). Explores naturally — a cold arm with
    /// wide posterior still occasionally samples high and gets probed.
    ThompsonGaussian {
        half_life: f64,
        floor: f64,
        /// Base RNG seed; the caller varies it per rebalance for independent draws.
        seed: u64,
    },
}

/// Exponentially-weighted moments of a return series, most-recent-weighted.
/// `eff_n` is Kish's effective sample size of the decay weights — used as the
/// denominator for the standard error so a short, heavily-decayed history yields
/// an honestly wide posterior.
#[derive(Debug, Clone, Copy)]
pub struct DecayedMoments {
    pub mean: f64,
    pub std: f64,
    pub eff_n: f64,
}

/// Exponentially-weighted mean/std of `returns` (chronological; last = newest).
/// Weight of the observation `k` steps before the end is `0.5^(k / half_life)`.
/// Returns `None` if there are fewer than 2 observations.
pub fn decayed_moments(returns: &[f64], half_life: f64) -> Option<DecayedMoments> {
    let n = returns.len();
    if n < 2 {
        return None;
    }
    let hl = half_life.max(1e-6);
    let last = n - 1;
    let mut sw = 0.0_f64; // Σ w
    let mut swx = 0.0_f64; // Σ w·x
    let mut sww = 0.0_f64; // Σ w² (for effective n)
    for (i, &x) in returns.iter().enumerate() {
        if !x.is_finite() {
            continue;
        }
        let age = (last - i) as f64;
        let w = 0.5_f64.powf(age / hl);
        sw += w;
        swx += w * x;
        sww += w * w;
    }
    if sw <= 0.0 {
        return None;
    }
    let mean = swx / sw;
    // Weighted (biased) variance, then convert to a sample-like std.
    let mut swd2 = 0.0_f64;
    for (i, &x) in returns.iter().enumerate() {
        if !x.is_finite() {
            continue;
        }
        let age = (last - i) as f64;
        let w = 0.5_f64.powf(age / hl);
        swd2 += w * (x - mean) * (x - mean);
    }
    let var = swd2 / sw;
    let eff_n = (sw * sw) / sww.max(1e-300);
    Some(DecayedMoments {
        mean,
        std: var.max(0.0).sqrt(),
        eff_n: eff_n.max(1.0),
    })
}

/// Raise every weight below `floor` up to it and pull the surplus from the arms
/// above the floor (proportional to their slack above it), iterating until the
/// floor holds, then renormalise to sum 1. Infeasible floors (`floor·n ≥ 1`)
/// collapse to equal weight. Mirrors `risk_distributor`'s water-filling.
pub fn apply_floor(weights: &mut [f64], floor: f64) {
    let n = weights.len();
    if n == 0 {
        return;
    }
    // Normalise first so `floor` is a share of the total.
    let sum: f64 = weights.iter().sum();
    if sum > 0.0 {
        for w in weights.iter_mut() {
            *w /= sum;
        }
    } else {
        for w in weights.iter_mut() {
            *w = 1.0 / n as f64;
        }
    }
    let floor = floor.clamp(0.0, 1.0);
    if floor <= 0.0 {
        return;
    }
    if floor * n as f64 >= 1.0 - 1e-12 {
        for w in weights.iter_mut() {
            *w = 1.0 / n as f64;
        }
        return;
    }
    for _ in 0..n {
        let mut deficit = 0.0;
        let mut slack_total = 0.0;
        for &w in weights.iter() {
            if w < floor {
                deficit += floor - w;
            } else {
                slack_total += w - floor;
            }
        }
        if deficit <= 1e-12 {
            break;
        }
        if slack_total <= 1e-12 {
            for w in weights.iter_mut() {
                if *w < floor {
                    *w = floor;
                }
            }
            break;
        }
        for w in weights.iter_mut() {
            if *w < floor - 1e-12 {
                *w = floor;
            } else {
                *w -= deficit * ((*w - floor) / slack_total);
            }
        }
    }
}

/// Deterministic SplitMix64 → uniform(0,1) → standard-normal (Box-Muller). Kept
/// local so a Thompson draw is reproducible for a fixed seed (a research tool
/// that prints a different allocation every run is untrustworthy).
fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}
fn next_unit(state: &mut u64) -> f64 {
    // 53-bit mantissa → (0,1).
    ((next_u64(state) >> 11) as f64 + 0.5) / (1u64 << 53) as f64
}
fn next_normal(state: &mut u64) -> f64 {
    let u1 = next_unit(state).max(1e-12);
    let u2 = next_unit(state);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

/// Compute the weight vector for the given policy from each arm's return history
/// up to (and including) the current rebalance bar. `histories[i]` is arm `i`'s
/// chronological net-return series; only the trailing window that the decay makes
/// material is used. `bars_per_year` annualises the Sharpe for an interpretable
/// `temperature` scale. Output sums to ~1 and respects the policy's floor.
///
/// Arms with too little history to estimate moments fall back to the average
/// weight, so the allocator starts ~equal-weight and differentiates as evidence
/// accrues — it never bets the book on one noisy early observation.
pub fn allocate(
    policy: AllocPolicy,
    histories: &[&[f64]],
    bars_per_year: f64,
    rebalance_index: u64,
) -> Vec<f64> {
    let n = histories.len();
    if n == 0 {
        return Vec::new();
    }
    let ann = bars_per_year.max(1.0).sqrt();
    match policy {
        AllocPolicy::EqualWeight => vec![1.0 / n as f64; n],
        AllocPolicy::SoftmaxSharpe {
            temperature,
            half_life,
            floor,
        } => {
            let sharpes: Vec<f64> = histories
                .iter()
                .map(|h| {
                    decayed_moments(h, half_life)
                        .filter(|m| m.std > 0.0)
                        .map(|m| (m.mean / m.std) * ann)
                        // Unknown arm → neutral score (becomes equal share).
                        .unwrap_or(0.0)
                })
                .collect();
            // Softmax, shifted by the max for numerical stability.
            let max_s = sharpes.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            let mut w: Vec<f64> = sharpes
                .iter()
                .map(|s| ((s - max_s) * temperature).exp())
                .collect();
            apply_floor(&mut w, floor);
            w
        }
        AllocPolicy::ThompsonGaussian {
            half_life,
            floor,
            seed,
        } => {
            let mut state = seed ^ rebalance_index.wrapping_mul(0x1000_0000_1B3);
            let mut w: Vec<f64> = histories
                .iter()
                .map(|h| {
                    match decayed_moments(h, half_life) {
                        Some(m) => {
                            // Posterior over the mean reward: Normal(mean, se).
                            let se = (m.std / m.eff_n.sqrt()).max(1e-12);
                            let sample = m.mean + se * next_normal(&mut state);
                            // Allocate to positive expected reward only; the floor
                            // re-injects exploration into the rest.
                            sample.max(0.0)
                        }
                        None => 0.0,
                    }
                })
                .collect();
            // If every sample is ≤0 (all arms look bad), fall back to equal weight
            // before flooring so we don't divide by zero.
            if w.iter().sum::<f64>() <= 0.0 {
                w = vec![1.0 / n as f64; n];
            }
            apply_floor(&mut w, floor);
            w
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn equal_weight_sums_to_one() {
        let h: Vec<f64> = vec![0.01, -0.02, 0.03];
        let hs = [h.as_slice(), h.as_slice(), h.as_slice(), h.as_slice()];
        let w = allocate(AllocPolicy::EqualWeight, &hs, 365.0, 0);
        assert_eq!(w.len(), 4);
        assert!(approx(w.iter().sum::<f64>(), 1.0));
        assert!(w.iter().all(|x| approx(*x, 0.25)));
    }

    #[test]
    fn decay_weights_recent_more() {
        // Early returns negative, recent positive → decayed mean should be > the
        // simple mean (recency lifts it).
        let r: Vec<f64> = vec![-0.1, -0.1, -0.1, 0.1, 0.1, 0.1];
        let simple = r.iter().sum::<f64>() / r.len() as f64; // 0.0
        let m = decayed_moments(&r, 2.0).unwrap();
        assert!(m.mean > simple, "decayed mean {} should beat simple {}", m.mean, simple);
    }

    #[test]
    fn softmax_favours_the_stronger_arm_but_respects_floor() {
        // Arm 0 steadily up, arm 1 steadily down, arms 2/3 flat-ish.
        let up: Vec<f64> = vec![0.02; 40];
        let down: Vec<f64> = vec![-0.02; 40];
        let flat: Vec<f64> = (0..40).map(|i| if i % 2 == 0 { 0.001 } else { -0.001 }).collect();
        let hs = [up.as_slice(), down.as_slice(), flat.as_slice(), flat.as_slice()];
        let w = allocate(
            AllocPolicy::SoftmaxSharpe { temperature: 1.0, half_life: 20.0, floor: 0.1 },
            &hs,
            365.0,
            0,
        );
        assert!(approx(w.iter().sum::<f64>(), 1.0));
        // Winner gets the most, loser is pinned near the floor, nobody below floor.
        assert!(w[0] > w[1] && w[0] > w[2]);
        assert!(w.iter().all(|x| *x >= 0.1 - 1e-9), "floor violated: {w:?}");
        assert!(w[1] <= 0.1 + 1e-6, "cold arm should sit at the floor");
    }

    #[test]
    fn floor_is_feasible_and_normalised() {
        let mut w = vec![0.9, 0.05, 0.03, 0.02];
        apply_floor(&mut w, 0.1);
        assert!(approx(w.iter().sum::<f64>(), 1.0));
        assert!(w.iter().all(|x| *x >= 0.1 - 1e-9));
    }

    #[test]
    fn infeasible_floor_collapses_to_equal_weight() {
        let mut w = vec![0.7, 0.2, 0.1];
        apply_floor(&mut w, 0.5); // 0.5*3 > 1 → infeasible
        assert!(w.iter().all(|x| approx(*x, 1.0 / 3.0)));
    }

    #[test]
    fn thompson_is_deterministic_for_a_fixed_seed_and_floored() {
        let up: Vec<f64> = vec![0.02; 50];
        let down: Vec<f64> = vec![-0.02; 50];
        let hs = [up.as_slice(), down.as_slice()];
        let p = AllocPolicy::ThompsonGaussian { half_life: 25.0, floor: 0.1, seed: 42 };
        let a = allocate(p, &hs, 365.0, 7);
        let b = allocate(p, &hs, 365.0, 7);
        assert_eq!(a, b, "same seed+index must reproduce");
        assert!(approx(a.iter().sum::<f64>(), 1.0));
        assert!(a.iter().all(|x| *x >= 0.1 - 1e-9));
    }
}
