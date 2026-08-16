//! Black-Scholes pricer for European options.
//!
//! Minimal surface used by [`crate::trading::options_backtest`] to value an
//! ATM straddle at entry. Risk-free rate is a parameter — for crypto the
//! convention is `r = 0` because the natural carry is the perp funding rate,
//! which is itself volatile and would distort BS comparisons.
//!
//! Crypto note: Deribit options on BTC/ETH are inverse-quoted (premiums in
//! the underlying coin, not USD). This pricer returns premiums in the same
//! unit as the input prices — i.e. if you pass spot in USD, you get USD
//! premium. Stick to one unit per call.

/// Standard normal CDF via Abramowitz & Stegun 7.1.26.
/// Accuracy ≈ 7.5e-8 — more than enough for backtest-grade pricing.
pub fn norm_cdf(x: f64) -> f64 {
    const A1: f64 = 0.254829592;
    const A2: f64 = -0.284496736;
    const A3: f64 = 1.421413741;
    const A4: f64 = -1.453152027;
    const A5: f64 = 1.061405429;
    const P: f64 = 0.3275911;

    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let x_abs = x.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + P * x_abs);
    let y = 1.0
        - (((((A5 * t + A4) * t) + A3) * t + A2) * t + A1) * t * (-x_abs * x_abs).exp();
    0.5 * (1.0 + sign * y)
}

/// Black-Scholes call price. `t` in years, `sigma` annualized decimal.
/// Returns intrinsic value (`max(S - K, 0)`) at `t = 0` or `sigma = 0`.
pub fn bs_call(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> f64 {
    if t <= 0.0 || sigma <= 0.0 {
        return (s - k).max(0.0);
    }
    let sqrt_t = t.sqrt();
    let d1 = ((s / k).ln() + (r + 0.5 * sigma * sigma) * t) / (sigma * sqrt_t);
    let d2 = d1 - sigma * sqrt_t;
    s * norm_cdf(d1) - k * (-r * t).exp() * norm_cdf(d2)
}

/// Black-Scholes put price. Derived via put-call parity: `P = C - S + K·e^(-rT)`.
/// At `t = 0` or `sigma = 0` returns intrinsic `max(K - S, 0)`.
pub fn bs_put(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> f64 {
    if t <= 0.0 || sigma <= 0.0 {
        return (k - s).max(0.0);
    }
    bs_call(s, k, t, r, sigma) - s + k * (-r * t).exp()
}

/// ATM straddle premium: `bs_call(s,s,..) + bs_put(s,s,..)`.
/// For `r = 0` this simplifies to `2 * bs_call(s, s, t, 0, sigma)`.
pub fn atm_straddle(s: f64, t: f64, r: f64, sigma: f64) -> f64 {
    bs_call(s, s, t, r, sigma) + bs_put(s, s, t, r, sigma)
}

/// Straddle value at an arbitrary strike: `bs_call(s,k,..) + bs_put(s,k,..)`.
/// Used by the backtester to mark a fixed-strike position to market mid-life
/// (the strike was locked in at entry; spot may have drifted away from it).
pub fn straddle_value(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> f64 {
    bs_call(s, k, t, r, sigma) + bs_put(s, k, t, r, sigma)
}

/// Black-Scholes call delta: `N(d1)`. Returns `1.0` if deep ITM at expiry,
/// `0.5` for the degenerate `S == K` at expiry, `0.0` otherwise at expiry.
pub fn call_delta(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> f64 {
    if t <= 0.0 || sigma <= 0.0 {
        return if s > k {
            1.0
        } else if s < k {
            0.0
        } else {
            0.5
        };
    }
    let sqrt_t = t.sqrt();
    let d1 = ((s / k).ln() + (r + 0.5 * sigma * sigma) * t) / (sigma * sqrt_t);
    norm_cdf(d1)
}

/// Put delta via parity: `delta_P = delta_C - 1` (zero-dividend).
pub fn put_delta(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> f64 {
    call_delta(s, k, t, r, sigma) - 1.0
}

/// Long straddle delta: `delta_C + delta_P = 2·N(d1) − 1`.
/// At ATM with `r = 0` this is `0`. Above `K` it goes positive (you gain
/// when spot rises further), below `K` it goes negative.
pub fn straddle_delta(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> f64 {
    call_delta(s, k, t, r, sigma) + put_delta(s, k, t, r, sigma)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn norm_cdf_known_values() {
        // Standard reference points.
        assert!((norm_cdf(0.0) - 0.5).abs() < 1e-6);
        assert!((norm_cdf(1.0) - 0.8413447).abs() < 1e-6);
        assert!((norm_cdf(-1.0) - 0.1586552).abs() < 1e-6);
        assert!((norm_cdf(1.96) - 0.9750021).abs() < 1e-5);
    }

    #[test]
    fn put_call_parity_holds() {
        // C - P = S - K * e^(-rT)
        let (s, k, t, r, sigma) = (100.0, 105.0, 0.5, 0.03, 0.30);
        let c = bs_call(s, k, t, r, sigma);
        let p = bs_put(s, k, t, r, sigma);
        let expected = s - k * (-r * t).exp();
        assert!((c - p - expected).abs() < 1e-8, "C-P={} expected={}", c - p, expected);
    }

    #[test]
    fn atm_call_equals_atm_put_at_zero_rate() {
        let (s, t, sigma) = (50_000.0, 30.0 / 365.0, 0.65);
        let c = bs_call(s, s, t, 0.0, sigma);
        let p = bs_put(s, s, t, 0.0, sigma);
        assert!((c - p).abs() < 1e-8);
    }

    #[test]
    fn premium_grows_with_vol() {
        let (s, k, t, r) = (100.0, 100.0, 0.25, 0.0);
        let low = atm_straddle(s, t, r, 0.20);
        let mid = atm_straddle(s, t, r, 0.50);
        let high = atm_straddle(s, t, r, 1.00);
        assert!(low < mid && mid < high, "low={} mid={} high={}", low, mid, high);
    }

    #[test]
    fn premium_grows_with_time() {
        let (s, k, sigma, r) = (100.0, 100.0, 0.50, 0.0);
        let short = atm_straddle(s, 1.0 / 365.0, r, sigma);
        let long = atm_straddle(s, 365.0 / 365.0, r, sigma);
        assert!(short < long);
    }

    #[test]
    fn zero_vol_returns_intrinsic() {
        assert!((bs_call(110.0, 100.0, 0.5, 0.0, 0.0) - 10.0).abs() < 1e-12);
        assert!((bs_put(90.0, 100.0, 0.5, 0.0, 0.0) - 10.0).abs() < 1e-12);
        assert!(bs_call(90.0, 100.0, 0.5, 0.0, 0.0) < 1e-12);
    }

    #[test]
    fn deltas_match_known_bounds() {
        // Deep ITM call: delta ≈ 1.
        assert!((call_delta(200.0, 100.0, 0.5, 0.0, 0.30) - 1.0).abs() < 1e-3);
        // Deep OTM call: delta ≈ 0.
        assert!(call_delta(50.0, 100.0, 0.5, 0.0, 0.30) < 1e-3);
        // ATM at r=0: delta ≈ 0.5 (for small σ√T).
        let d = call_delta(100.0, 100.0, 0.001, 0.0, 0.30);
        assert!((d - 0.5).abs() < 0.05, "d={}", d);
    }

    #[test]
    fn put_call_delta_parity() {
        // delta_C - delta_P = 1 (zero dividend).
        let (s, k, t, r, sigma) = (100.0, 110.0, 0.5, 0.03, 0.30);
        let dc = call_delta(s, k, t, r, sigma);
        let dp = put_delta(s, k, t, r, sigma);
        assert!((dc - dp - 1.0).abs() < 1e-9);
    }

    #[test]
    fn atm_straddle_delta_near_zero_for_short_dt() {
        // ATM straddle has delta = 2·N(σ²T/2 ÷ σ√T) − 1 ≈ 0 only when σ²T → 0.
        // For long-dated or high-σ options, the σ²T/2 term in d1 pushes
        // delta positive — that's correct BS behaviour, not a bug.
        let tiny = straddle_delta(100.0, 100.0, 1.0 / 365.0, 0.0, 0.50);
        assert!(tiny.abs() < 0.02, "tiny T: d={}", tiny);

        // Confirm the long-dated case is materially > 0.
        let long = straddle_delta(100.0, 100.0, 30.0 / 365.0, 0.0, 0.50);
        assert!(long > 0.02 && long < 0.20, "long T: d={}", long);
    }

    #[test]
    fn straddle_delta_positive_above_strike_negative_below() {
        let above = straddle_delta(110.0, 100.0, 30.0 / 365.0, 0.0, 0.50);
        let below = straddle_delta(90.0, 100.0, 30.0 / 365.0, 0.0, 0.50);
        assert!(above > 0.0, "above={}", above);
        assert!(below < 0.0, "below={}", below);
    }

    #[test]
    fn straddle_value_off_strike_dominated_by_intrinsic() {
        // Far ITM with tiny time → call dominates put, value ≈ S - K.
        let v = straddle_value(150.0, 100.0, 0.001, 0.0, 0.10);
        assert!((v - 50.0).abs() < 1.0, "v={}", v);
    }

    #[test]
    fn atm_straddle_approximation_holds() {
        // For ATM with r=0, the BS straddle ≈ 0.7979 * S * σ * √T
        // (from the small-σ√T expansion). Verify within 5% for typical inputs.
        let (s, t, sigma) = (100.0, 30.0 / 365.0, 0.50);
        let exact = atm_straddle(s, t, 0.0, sigma);
        let approx = 0.7979 * s * sigma * t.sqrt();
        let rel_err = (exact - approx).abs() / exact;
        assert!(rel_err < 0.05, "rel_err={} exact={} approx={}", rel_err, exact, approx);
    }
}
