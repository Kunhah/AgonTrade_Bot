//! Variance Risk Premium (VRP) — the IV vs RV spread signal.
//!
//! Combines:
//!   * realized vol from [`crate::trading::volatility`] / [`crate::trading::vol_targeting`]
//!     (computed from OHLC bars, decimal scale e.g. `0.65` = 65%)
//!   * implied vol from any [`crate::brokers::options::OptionsMarketData`] impl
//!     (e.g. [`crate::brokers::deribit::DeribitBroker`]). Deribit reports
//!     `mark_iv` in *percent* — normalize via [`iv_from_deribit_mark_iv`].
//!
//! Signal semantics:
//!   spread = IV - RV
//!     > 0 → options are pricing in more vol than has been realized
//!           ("rich" — premium-selling regime)
//!     < 0 → options are cheaper than realized vol
//!           ("cheap" — premium-buying regime)
//!
//! Historically `spread > 0` is the dominant regime (variance risk premium ≈
//! insurance markup), so most edge comes from short-vol positions filtered by
//! how rich the spread is *relative to its own history* — that's what the
//! z-score in [`VrpTracker`] measures.
//!
//! Caller responsibilities (this module does not enforce):
//!   * Match the IV horizon to the RV window. ATM 30-day IV should be
//!     compared to RV measured from ≈30 days of bars at the same timeframe.
//!     Mismatched horizons produce spurious spread.
//!   * Pick which IV to feed in. ATM IV (via [`crate::brokers::options::atm_mark_iv`])
//!     is the standard choice. DVOL (via the broker's `fetch_dvol`) is a 30-day
//!     forward-looking aggregate and is the easiest single number for a
//!     BTC/ETH-level signal.
//!   * Be aware of skew: 25-delta put IV ≠ ATM IV. This module only handles
//!     the level signal, not the skew.

use std::collections::VecDeque;

/// One observation of the IV-RV relationship.
#[derive(Debug, Clone, Copy)]
pub struct VrpSnapshot {
    /// Annualized implied vol in decimal (e.g. 0.65 = 65%).
    pub iv: f64,
    /// Annualized realized vol in decimal.
    pub rv: f64,
    /// IV - RV.
    pub spread: f64,
    /// Spread expressed as a z-score against the tracker's history.
    /// `None` until the history has ≥2 samples AND non-zero stdev.
    pub zscore: Option<f64>,
}

/// Convert Deribit's `mark_iv` (in percent, e.g. `65.2`) to decimal (e.g.
/// `0.652`) so it matches the convention used by all RV estimators in this crate.
#[inline]
pub fn iv_from_deribit_mark_iv(mark_iv_percent: f64) -> f64 {
    mark_iv_percent / 100.0
}

/// Raw VRP: `iv - rv`. Both inputs MUST be in the same scale (decimal).
#[inline]
pub fn raw_vrp(iv: f64, rv: f64) -> f64 {
    iv - rv
}

/// Rolling tracker that turns a stream of (IV, RV) observations into a
/// z-scored spread signal.
///
/// Uses sample variance (Bessel-corrected) on the spread series. Returns
/// `None` for `zscore` until the buffer holds ≥2 observations and stdev is
/// strictly positive — a degenerate (constant-spread) window produces no
/// z-score rather than infinity.
#[derive(Debug, Clone)]
pub struct VrpTracker {
    capacity: usize,
    spreads: VecDeque<f64>,
}

impl VrpTracker {
    /// `capacity` is the rolling window length. Typical values: 20-60
    /// observations on the same cadence as the strategy (e.g. 30 daily
    /// samples ≈ one month of history).
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(2);
        Self {
            capacity: cap,
            spreads: VecDeque::with_capacity(cap),
        }
    }

    /// Record one (iv, rv) observation, update the rolling window, and return
    /// a snapshot including the z-score against the *updated* window.
    pub fn observe(&mut self, iv: f64, rv: f64) -> VrpSnapshot {
        let spread = raw_vrp(iv, rv);
        if self.spreads.len() == self.capacity {
            self.spreads.pop_front();
        }
        self.spreads.push_back(spread);
        VrpSnapshot {
            iv,
            rv,
            spread,
            zscore: self.zscore_of(spread),
        }
    }

    /// Z-score of `value` against the current rolling window. Public so
    /// callers can probe e.g. the running spread without pushing it.
    pub fn zscore_of(&self, value: f64) -> Option<f64> {
        let n = self.spreads.len();
        if n < 2 {
            return None;
        }
        let nf = n as f64;
        let mean = self.spreads.iter().sum::<f64>() / nf;
        let var = self
            .spreads
            .iter()
            .map(|s| (s - mean).powi(2))
            .sum::<f64>()
            / (nf - 1.0);
        let stdev = var.sqrt();
        if !stdev.is_finite() || stdev <= 0.0 {
            None
        } else {
            Some((value - mean) / stdev)
        }
    }

    pub fn len(&self) -> usize {
        self.spreads.len()
    }

    pub fn is_full(&self) -> bool {
        self.spreads.len() == self.capacity
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deribit_iv_normalizes_to_decimal() {
        assert!((iv_from_deribit_mark_iv(65.2) - 0.652).abs() < 1e-12);
        assert!((iv_from_deribit_mark_iv(100.0) - 1.0).abs() < 1e-12);
        assert!((iv_from_deribit_mark_iv(0.0)).abs() < 1e-12);
    }

    #[test]
    fn raw_vrp_signs() {
        // IV richer than RV → positive spread (sell-vol regime).
        assert!(raw_vrp(0.60, 0.40) > 0.0);
        // IV cheaper than RV → negative spread (buy-vol regime).
        assert!(raw_vrp(0.40, 0.60) < 0.0);
    }

    #[test]
    fn tracker_zscore_none_below_two_samples() {
        let mut t = VrpTracker::new(10);
        let s = t.observe(0.60, 0.50);
        assert!(s.zscore.is_none(), "one sample shouldn't have z-score");
    }

    #[test]
    fn tracker_zscore_none_when_constant_spread() {
        let mut t = VrpTracker::new(10);
        for _ in 0..5 {
            t.observe(0.60, 0.50); // identical spread = 0.10 each time
        }
        let s = t.observe(0.60, 0.50);
        assert!(s.zscore.is_none(), "zero stdev should not produce a z-score");
    }

    #[test]
    fn tracker_zscore_sign_matches_spread_direction() {
        let mut t = VrpTracker::new(20);
        // Seed with low spreads (~0.05).
        for _ in 0..10 {
            t.observe(0.55, 0.50);
        }
        // Now push a high spread (0.20) — should z-score positive vs history.
        let high = t.observe(0.70, 0.50);
        assert!(high.zscore.unwrap() > 1.0, "z={:?}", high.zscore);

        // And a low spread (-0.05) should z-score negative.
        let low = t.observe(0.45, 0.50);
        assert!(low.zscore.unwrap() < 0.0, "z={:?}", low.zscore);
    }

    #[test]
    fn tracker_window_evicts_oldest() {
        let mut t = VrpTracker::new(3);
        t.observe(0.55, 0.50); // spread 0.05
        t.observe(0.60, 0.50); // spread 0.10
        t.observe(0.65, 0.50); // spread 0.15
        assert!(t.is_full());
        t.observe(0.70, 0.50); // spread 0.20 — evicts the 0.05
        assert_eq!(t.len(), 3);
        // Mean of {0.10, 0.15, 0.20} = 0.15 — verify by probing z of the mean.
        let z_of_mean = t.zscore_of(0.15).unwrap();
        assert!(z_of_mean.abs() < 1e-12, "z={}", z_of_mean);
    }

    #[test]
    fn tracker_capacity_floor_is_two() {
        // Even if caller passes 0 or 1, tracker should still function.
        let mut t = VrpTracker::new(0);
        t.observe(0.60, 0.50);
        let s = t.observe(0.70, 0.50);
        // Two samples in a 2-capacity buffer with different spreads → z-score exists.
        assert!(s.zscore.is_some());
    }

    /// End-to-end sanity check: simulate one tick of the real pipeline ─
    /// take a Deribit-style percent IV, an RV estimate, plug both into the
    /// tracker, and confirm the spread and snapshot come out coherent.
    #[test]
    fn end_to_end_pipeline_smoke() {
        let mut t = VrpTracker::new(30);

        // Seed history: 20 days where IV runs 5 vol points over RV.
        for i in 0..20 {
            let rv = 0.50 + (i as f64) * 0.001;
            let iv_percent = (rv + 0.05) * 100.0;
            let iv = iv_from_deribit_mark_iv(iv_percent);
            t.observe(iv, rv);
        }

        // Today: IV spikes to 25 vol points over RV — a clear rich signal.
        let rv_today = 0.52;
        let iv_today = iv_from_deribit_mark_iv(77.0); // 0.77 decimal
        let snap = t.observe(iv_today, rv_today);

        assert!((snap.spread - 0.25).abs() < 1e-9);
        assert!(snap.zscore.unwrap() > 3.0, "expected very rich z, got {:?}", snap.zscore);
    }
}
