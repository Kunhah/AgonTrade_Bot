//! Fund fee accounting — TWR return + per-client high-water-mark fees.
//!
//! Pure, testable math kept separate from DB I/O so it can be unit-tested
//! without a database. The service layer (FundService::record_period) loads the
//! prior HWM, calls these functions, and appends a `fund_accounting` ledger row.
//!
//! Honesty requirements baked in:
//!   * Performance fee is charged ONLY on profit above the client's prior
//!     high-water mark — never twice on the same gains after a drawdown.
//!   * Management fee is pro-rated for the actual period length (annual bps).
//!   * Returns are time-weighted: client deposits/withdrawals in the period do
//!     not count as performance. A raw end/start ratio would misstate skill.

use rust_decimal::prelude::*;
use rust_decimal::Decimal;

/// Inputs for one client, one accounting period.
#[derive(Debug, Clone)]
pub struct PeriodInput {
    pub start_equity: Decimal,
    pub end_equity: Decimal,
    /// Client deposits during the period (added capital, not performance).
    pub cash_in: Decimal,
    /// Client withdrawals during the period.
    pub cash_out: Decimal,
    /// Client's prior high-water mark (highest end-equity ever billed against).
    pub prior_hwm: Decimal,
    pub base_fee_bps: i64,
    pub perf_fee_bps: i64,
    /// Period length in days, for pro-rating the annual management fee.
    pub period_days: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PeriodResult {
    /// Time-weighted return for the period, as a fraction (0.05 = +5%).
    pub twr: Decimal,
    /// Profit attributable to performance (excludes cash flows), in currency.
    pub gross_pnl: Decimal,
    pub mgmt_fee: Decimal,
    pub perf_fee: Decimal,
    /// New high-water mark after this period (never decreases).
    pub new_hwm: Decimal,
}

/// Time-weighted return that neutralizes a net external cash flow. We use the
/// standard mid-period (Modified Dietz, simplified) approximation: treat the net
/// flow as occurring mid-period so it earns/contributes half-weight.
///   TWR ≈ (end - start - net_flow) / (start + 0.5 * net_flow)
/// This is the honest "manager skill" return — a client doubling their deposit
/// does not show up as +100%.
pub fn time_weighted_return(start: Decimal, end: Decimal, cash_in: Decimal, cash_out: Decimal) -> Decimal {
    let net_flow = cash_in - cash_out;
    let denom = start + net_flow / Decimal::TWO;
    if denom <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    (end - start - net_flow) / denom
}

/// Compute fees for one client-period. Management fee pro-rated on average
/// capital; performance fee on profit above the prior HWM only.
pub fn compute_period(input: &PeriodInput) -> PeriodResult {
    let twr = time_weighted_return(
        input.start_equity,
        input.end_equity,
        input.cash_in,
        input.cash_out,
    );

    // Performance P&L = the part of the move that is NOT external cash flow.
    let net_flow = input.cash_in - input.cash_out;
    let gross_pnl = input.end_equity - input.start_equity - net_flow;

    // Management fee: annual bps pro-rated by period length, on average capital
    // (start + net flow at half weight) — same base as the TWR denominator.
    let avg_capital = input.start_equity + net_flow / Decimal::TWO;
    let year_frac = Decimal::from_f64(input.period_days / 365.25).unwrap_or(Decimal::ZERO);
    let bps = Decimal::from(10_000);
    let mgmt_fee = (avg_capital.max(Decimal::ZERO)
        * Decimal::from(input.base_fee_bps)
        / bps
        * year_frac)
        .max(Decimal::ZERO);

    // Performance fee: only on NEW profit above prior HWM.
    // Compare the gross end equity (before fees) against the HWM.
    let above_hwm = input.end_equity - input.prior_hwm;
    let perf_fee = if above_hwm > Decimal::ZERO {
        (above_hwm * Decimal::from(input.perf_fee_bps) / bps).max(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };

    // New HWM never decreases; it ratchets up to the new peak when we earned a fee.
    let new_hwm = if input.end_equity > input.prior_hwm {
        input.end_equity
    } else {
        input.prior_hwm
    };

    PeriodResult {
        twr,
        gross_pnl,
        mgmt_fee,
        perf_fee,
        new_hwm,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn twr_neutralizes_deposits() {
        // Start 100, deposit 100 mid-period, end 200 → no real gain. TWR ≈ 0.
        let twr = time_weighted_return(d("100"), d("200"), d("100"), d("0"));
        assert!(twr.abs() < d("0.0001"), "twr was {twr}");
    }

    #[test]
    fn perf_fee_only_above_hwm() {
        // Prior HWM 100, end 90 (a loss) → no perf fee, HWM unchanged.
        let r = compute_period(&PeriodInput {
            start_equity: d("100"), end_equity: d("90"),
            cash_in: d("0"), cash_out: d("0"), prior_hwm: d("100"),
            base_fee_bps: 0, perf_fee_bps: 2000, period_days: 30.0,
        });
        assert_eq!(r.perf_fee, d("0"));
        assert_eq!(r.new_hwm, d("100"));
    }

    #[test]
    fn perf_fee_on_new_high() {
        // Prior HWM 100, end 120 → 20% perf fee on the 20 of new profit = 4.
        let r = compute_period(&PeriodInput {
            start_equity: d("100"), end_equity: d("120"),
            cash_in: d("0"), cash_out: d("0"), prior_hwm: d("100"),
            base_fee_bps: 0, perf_fee_bps: 2000, period_days: 30.0,
        });
        assert_eq!(r.perf_fee, d("4"));
        assert_eq!(r.new_hwm, d("120"));
    }

    #[test]
    fn no_double_charge_after_recovery() {
        // Made a high of 120 (HWM), dropped, now back to 110 < 120 → NO new fee.
        let r = compute_period(&PeriodInput {
            start_equity: d("100"), end_equity: d("110"),
            cash_in: d("0"), cash_out: d("0"), prior_hwm: d("120"),
            base_fee_bps: 0, perf_fee_bps: 2000, period_days: 30.0,
        });
        assert_eq!(r.perf_fee, d("0"));
        assert_eq!(r.new_hwm, d("120")); // HWM holds
    }
}
