//! Fund fee settlement — turning accrued fees into billed, settled fees.
//!
//! `accounting.rs` answers "what fee did this client-period earn the manager?".
//! This module answers the next two questions: "what has been billed?" and
//! "what is still owed?".
//!
//! Pure math, no DB I/O, same as `accounting.rs` — the service layer loads rows
//! and calls these.
//!
//! Honesty requirements baked in:
//!   * The platform is a SYSTEM OF RECORD, not a payment rail. Nothing here
//!     moves money. Client credentials are withdrawal-disabled by hard gate,
//!     and the platform deliberately never custodies or remits client funds —
//!     that would make it a money transmitter. A payment is a record that a
//!     settlement happened between client and manager, off this platform.
//!   * The platform's fee is a slice OF THE MANAGER'S FEE. It is never added to
//!     what the client owes; the client's relationship is with the manager. So
//!     `total_fee_usd` (client owes manager) is computed independently of, and
//!     is never increased by, `platform_fee_usd`.
//!   * An accrual is billable at most once. Enforced in the DB by
//!     `UNIQUE(fund_fee_invoice_lines.entry_id)`; the draft builder here just
//!     sums whatever uninvoiced set the service hands it.

use rust_decimal::Decimal;

use super::service::FundAccountingEntry;

/// Rounding used for every money amount that reaches the DB. The columns are
/// `NUMERIC(20,2)`, so rounding here rather than letting Postgres do it keeps
/// the Rust-side total and the stored total identical — otherwise an invoice
/// total can drift a cent from the sum of its own lines.
const MONEY_DP: u32 = 2;

fn money(value: Decimal) -> Decimal {
    value.round_dp(MONEY_DP)
}

/// What an invoice would bill, computed from a set of uninvoiced accruals.
#[derive(Debug, Clone, PartialEq)]
pub struct InvoiceDraft {
    /// Earliest period start across the covered accruals.
    pub period_start: chrono::DateTime<chrono::Utc>,
    /// Latest period end across the covered accruals.
    pub period_end: chrono::DateTime<chrono::Utc>,
    pub mgmt_fee_usd: Decimal,
    pub perf_fee_usd: Decimal,
    /// What the CLIENT owes the MANAGER: mgmt + perf.
    pub total_fee_usd: Decimal,
    /// Snapshot of the platform's rate at issue time, so a later rate change
    /// never rewrites an issued invoice.
    pub platform_fee_bps: i32,
    /// The platform's slice OF THE MANAGER'S FEE. Informational on the client's
    /// invoice; it does not change `total_fee_usd`.
    pub platform_fee_usd: Decimal,
    /// The accrual rows this invoice bills.
    pub entry_ids: Vec<uuid::Uuid>,
}

/// The platform's cut of a manager's fee. Never charged to the client.
pub fn platform_slice(manager_fee_usd: Decimal, platform_fee_bps: i32) -> Decimal {
    if platform_fee_bps <= 0 || manager_fee_usd <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    money(manager_fee_usd * Decimal::from(platform_fee_bps) / Decimal::from(10_000))
}

/// Build an invoice from uninvoiced accruals. Returns `None` when there is
/// nothing billable — either no entries at all, or entries that all accrued
/// zero fees (a flat or losing period under a high-water mark accrues nothing,
/// which is normal and must not produce a $0 invoice).
pub fn build_invoice_draft(
    entries: &[FundAccountingEntry],
    platform_fee_bps: i32,
) -> Option<InvoiceDraft> {
    if entries.is_empty() {
        return None;
    }

    let mgmt_fee_usd = money(entries.iter().map(|e| e.mgmt_fee_usd).sum());
    let perf_fee_usd = money(entries.iter().map(|e| e.perf_fee_usd).sum());
    let total_fee_usd = mgmt_fee_usd + perf_fee_usd;

    if total_fee_usd <= Decimal::ZERO {
        return None;
    }

    let period_start = entries.iter().map(|e| e.period_start).min()?;
    let period_end = entries.iter().map(|e| e.period_end).max()?;

    Some(InvoiceDraft {
        period_start,
        period_end,
        mgmt_fee_usd,
        perf_fee_usd,
        total_fee_usd,
        platform_fee_bps: platform_fee_bps.max(0),
        platform_fee_usd: platform_slice(total_fee_usd, platform_fee_bps),
        entry_ids: entries.iter().map(|e| e.entry_id).collect(),
    })
}

/// Where an invoice stands after its recorded payments.
#[derive(Debug, Clone, PartialEq)]
pub struct SettlementState {
    pub invoiced_usd: Decimal,
    pub paid_usd: Decimal,
    /// Never negative: an overpayment shows as `overpaid_usd`, so that summing
    /// `outstanding_usd` across invoices cannot be silently offset by one
    /// client having overpaid.
    pub outstanding_usd: Decimal,
    pub overpaid_usd: Decimal,
    pub is_fully_paid: bool,
}

/// Net an invoice against its payments. `payments` may contain negative
/// `adjustment` amounts (a manager-recorded correction), which is why the sum
/// is clamped rather than assumed positive.
pub fn settlement_state(invoiced_usd: Decimal, payments: &[Decimal]) -> SettlementState {
    let invoiced = money(invoiced_usd.max(Decimal::ZERO));
    let paid = money(payments.iter().copied().sum::<Decimal>());
    let delta = invoiced - paid;

    SettlementState {
        invoiced_usd: invoiced,
        paid_usd: paid,
        outstanding_usd: delta.max(Decimal::ZERO),
        overpaid_usd: (-delta).max(Decimal::ZERO),
        // Pay-to-the-cent: the columns are 2dp so an exact compare is safe here
        // (both sides are already rounded), and a client who has paid more than
        // billed is certainly settled.
        is_fully_paid: paid >= invoiced,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use rust_decimal::prelude::FromStr;
    use uuid::Uuid;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn entry(day: u32, mgmt: &str, perf: &str) -> FundAccountingEntry {
        let start = Utc.with_ymd_and_hms(2026, 1, day, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 1, day + 1, 0, 0, 0).unwrap();
        FundAccountingEntry {
            entry_id: Uuid::new_v4(),
            fund_id: Uuid::nil(),
            managed_account_id: Uuid::nil(),
            period_start: start,
            period_end: end,
            start_equity_usd: d("1000"),
            end_equity_usd: d("1000"),
            pnl_usd: Decimal::ZERO,
            hwm_usd: d("1000"),
            cash_in_usd: Decimal::ZERO,
            cash_out_usd: Decimal::ZERO,
            mgmt_fee_usd: d(mgmt),
            perf_fee_usd: d(perf),
            created_at: start,
        }
    }

    #[test]
    fn draft_sums_fees_and_spans_the_full_period_range() {
        let entries = vec![entry(1, "10", "5"), entry(3, "10", "0"), entry(2, "10", "20")];
        let draft = build_invoice_draft(&entries, 0).expect("billable");

        assert_eq!(draft.mgmt_fee_usd, d("30"));
        assert_eq!(draft.perf_fee_usd, d("25"));
        assert_eq!(draft.total_fee_usd, d("55"));
        // Range spans the earliest start to the latest end, regardless of the
        // order the entries arrive in.
        assert_eq!(draft.period_start, Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap());
        assert_eq!(draft.period_end, Utc.with_ymd_and_hms(2026, 1, 4, 0, 0, 0).unwrap());
        assert_eq!(draft.entry_ids.len(), 3);
    }

    #[test]
    fn nothing_billable_produces_no_invoice() {
        // No entries at all.
        assert!(build_invoice_draft(&[], 0).is_none());
        // A flat/losing period under the high-water mark accrues zero fees.
        // That must not raise a $0 invoice at the client.
        assert!(build_invoice_draft(&[entry(1, "0", "0"), entry(2, "0", "0")], 250).is_none());
    }

    #[test]
    fn platform_fee_is_a_slice_of_the_manager_fee_not_a_client_surcharge() {
        let entries = vec![entry(1, "100", "100")];
        let draft = build_invoice_draft(&entries, 290).expect("billable");

        // The client owes the manager exactly mgmt + perf...
        assert_eq!(draft.total_fee_usd, d("200"));
        // ...and the platform's 2.9% comes OUT of that, not on top of it.
        assert_eq!(draft.platform_fee_usd, d("5.80"));
        assert!(draft.platform_fee_usd < draft.total_fee_usd);
    }

    #[test]
    fn platform_fee_is_zero_when_disabled() {
        let entries = vec![entry(1, "100", "100")];
        let draft = build_invoice_draft(&entries, 0).expect("billable");
        assert_eq!(draft.platform_fee_usd, Decimal::ZERO);
        assert_eq!(draft.platform_fee_bps, 0);
        // A negative rate is nonsense input, not a rebate to the manager.
        assert_eq!(platform_slice(d("100"), -500), Decimal::ZERO);
    }

    #[test]
    fn partial_payment_leaves_the_remainder_outstanding() {
        let s = settlement_state(d("100"), &[d("40")]);
        assert_eq!(s.paid_usd, d("40"));
        assert_eq!(s.outstanding_usd, d("60"));
        assert_eq!(s.overpaid_usd, Decimal::ZERO);
        assert!(!s.is_fully_paid);
    }

    #[test]
    fn payments_summing_to_the_invoice_settle_it() {
        let s = settlement_state(d("100"), &[d("60"), d("40")]);
        assert_eq!(s.outstanding_usd, Decimal::ZERO);
        assert!(s.is_fully_paid);
    }

    #[test]
    fn negative_adjustment_reopens_the_balance() {
        // Manager records a correction reversing part of a payment.
        let s = settlement_state(d("100"), &[d("100"), d("-25")]);
        assert_eq!(s.paid_usd, d("75"));
        assert_eq!(s.outstanding_usd, d("25"));
        assert!(!s.is_fully_paid);
    }

    #[test]
    fn overpayment_does_not_show_as_negative_outstanding() {
        // Otherwise summing outstanding across clients would let one client's
        // overpayment silently cancel another's arrears.
        let s = settlement_state(d("100"), &[d("130")]);
        assert_eq!(s.outstanding_usd, Decimal::ZERO);
        assert_eq!(s.overpaid_usd, d("30"));
        assert!(s.is_fully_paid);
    }

    #[test]
    fn unpaid_invoice_is_fully_outstanding() {
        let s = settlement_state(d("100"), &[]);
        assert_eq!(s.paid_usd, Decimal::ZERO);
        assert_eq!(s.outstanding_usd, d("100"));
        assert!(!s.is_fully_paid);
    }
}
