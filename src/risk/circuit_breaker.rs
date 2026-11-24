//! Tiered equity-drawdown circuit breakers ("Risk Management Layer" §2).
//!
//! Pure, deterministic evaluation: given a mark-to-market equity snapshot and a
//! set of drawdown thresholds, decide which breaker tier (if any) is active and
//! what it means for new orders. There is NO I/O here — the [`RiskService`]
//! wraps this with equity high-water-mark persistence and the pre-trade gate
//! reads the resulting state.
//!
//! The breakers fire on *actual* account equity, independent of any strategy
//! signal: even if the strategy stops trading during a crash, the periodic risk
//! monitor still feeds equity in and can trip a halt. Defense in depth.
//!
//! Drawdown references (all fractions, `0.03` = 3%):
//!   * **daily**  — drawdown from the equity at the start of the UTC day
//!   * **weekly** — drawdown from the equity at the start of the ISO week
//!   * **peak**   — drawdown from the all-time high-water equity
//!
//! [`RiskService`]: crate::risk::service::RiskService

use rust_decimal::Decimal;

/// A mark-to-market equity snapshot with the three drawdown reference points.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EquitySnapshot {
    /// Latest total account equity (cash + open-position mark value).
    pub current: Decimal,
    /// Equity anchored at the start of the current day.
    pub day_start: Decimal,
    /// Equity anchored at the start of the current week.
    pub week_start: Decimal,
    /// All-time high-water equity.
    pub peak: Decimal,
}

/// Configured drawdown thresholds. Every field is optional — a `None` tier is
/// simply never evaluated, so operators can enable exactly the breakers they
/// want. All values are fractions of the relevant equity reference.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BreakerThresholds {
    pub daily_reduce: Option<Decimal>,
    pub daily_halt: Option<Decimal>,
    pub weekly_reduce: Option<Decimal>,
    pub weekly_halt: Option<Decimal>,
    pub peak_halt: Option<Decimal>,
    /// Size multiplier applied while only a *reduce* tier is active. Defaults to
    /// [`DEFAULT_REDUCE_MULT`] when unset.
    pub reduce_size_mult: Option<Decimal>,
}

impl BreakerThresholds {
    /// True when no tier is configured — lets callers skip evaluation (and the
    /// equity fetch it implies) entirely.
    pub fn is_empty(&self) -> bool {
        self.daily_reduce.is_none()
            && self.daily_halt.is_none()
            && self.weekly_reduce.is_none()
            && self.weekly_halt.is_none()
            && self.peak_halt.is_none()
    }
}

/// Default new-order size multiplier for the reduce tier (halve size).
pub fn default_reduce_mult() -> Decimal {
    Decimal::new(5, 1) // 0.5
}

/// The active breaker tier, ordered by severity (a later variant dominates an
/// earlier one when several trigger at once).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum BreakerLevel {
    /// Nothing tripped — trade normally.
    None,
    /// A soft tier tripped — keep trading but shrink new orders.
    Reduce,
    /// Halt new entries for the rest of the day.
    HaltRestOfDay,
    /// Halt new entries for the rest of the week.
    HaltRestOfWeek,
    /// Hard halt until an explicit manual reset (peak-drawdown breaker).
    HardHalt,
}

impl BreakerLevel {
    /// True when this tier forbids opening new positions.
    pub fn is_halt(self) -> bool {
        matches!(
            self,
            BreakerLevel::HaltRestOfDay | BreakerLevel::HaltRestOfWeek | BreakerLevel::HardHalt
        )
    }
}

/// The outcome of evaluating the breakers against a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BreakerOutcome {
    pub level: BreakerLevel,
    /// New-order size multiplier: `1.0` normally, the reduce multiplier while a
    /// reduce tier is active, and `0` under any halt (no new size).
    pub size_mult: Decimal,
    /// Human-readable reason, present whenever `level != None`.
    pub reason: Option<String>,
    pub daily_dd: Decimal,
    pub weekly_dd: Decimal,
    pub peak_dd: Decimal,
}

/// Drawdown fraction of `current` below `reference`, clamped at 0 (an equity
/// *above* its reference is not a drawdown). Returns 0 when the reference is
/// non-positive (no basis to measure against yet).
fn drawdown(reference: Decimal, current: Decimal) -> Decimal {
    if reference <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let dd = (reference - current) / reference;
    if dd < Decimal::ZERO {
        Decimal::ZERO
    } else {
        dd
    }
}

/// Evaluate the breakers. Pure and total: it never panics and never does I/O.
pub fn evaluate(snapshot: &EquitySnapshot, thr: &BreakerThresholds) -> BreakerOutcome {
    let daily_dd = drawdown(snapshot.day_start, snapshot.current);
    let weekly_dd = drawdown(snapshot.week_start, snapshot.current);
    let peak_dd = drawdown(snapshot.peak, snapshot.current);

    // Collect every triggered tier, then take the most severe.
    let mut level = BreakerLevel::None;
    let mut reason: Option<String> = None;
    let mut escalate = |lvl: BreakerLevel, msg: String| {
        if lvl > level {
            level = lvl;
            reason = Some(msg);
        }
    };

    if let Some(t) = thr.daily_reduce {
        if daily_dd >= t {
            escalate(
                BreakerLevel::Reduce,
                format!("daily drawdown {} ≥ reduce threshold {}", pct(daily_dd), pct(t)),
            );
        }
    }
    if let Some(t) = thr.weekly_reduce {
        if weekly_dd >= t {
            escalate(
                BreakerLevel::Reduce,
                format!("weekly drawdown {} ≥ reduce threshold {}", pct(weekly_dd), pct(t)),
            );
        }
    }
    if let Some(t) = thr.daily_halt {
        if daily_dd >= t {
            escalate(
                BreakerLevel::HaltRestOfDay,
                format!("daily drawdown {} ≥ halt threshold {} — halting rest of day", pct(daily_dd), pct(t)),
            );
        }
    }
    if let Some(t) = thr.weekly_halt {
        if weekly_dd >= t {
            escalate(
                BreakerLevel::HaltRestOfWeek,
                format!("weekly drawdown {} ≥ halt threshold {} — halting rest of week", pct(weekly_dd), pct(t)),
            );
        }
    }
    if let Some(t) = thr.peak_halt {
        if peak_dd >= t {
            escalate(
                BreakerLevel::HardHalt,
                format!("peak drawdown {} ≥ hard-halt threshold {} — manual reset required", pct(peak_dd), pct(t)),
            );
        }
    }

    let size_mult = match level {
        BreakerLevel::None => Decimal::ONE,
        BreakerLevel::Reduce => thr.reduce_size_mult.unwrap_or_else(default_reduce_mult),
        _ => Decimal::ZERO,
    };

    BreakerOutcome {
        level,
        size_mult,
        reason,
        daily_dd,
        weekly_dd,
        peak_dd,
    }
}

/// Drawdown reference points persisted from the previous observation of a scope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoredAnchors {
    pub peak: Option<Decimal>,
    pub day_date: Option<chrono::NaiveDate>,
    pub day_start: Option<Decimal>,
    pub week_start_date: Option<chrono::NaiveDate>,
    pub week_start: Option<Decimal>,
}

/// Roll a scope's drawdown references forward to a new equity observation.
///
/// * A first-ever observation anchors everything to `current`.
/// * A new day / ISO week re-anchors that reference to `current`.
/// * The peak is a high-water mark: `max(previous peak, current)`.
/// * `net_flow` is the net *external* cash flow since the previous observation
///   (deposits positive, withdrawals negative). It shifts every carried-over
///   reference by the same amount, so moving money in or out of the account is
///   neither a gain nor a drawdown: withdrawing half the account doesn't read as
///   a 50% loss, and a deposit doesn't lift the peak and mask later losses.
///   References are clamped at zero.
///
/// Pure — the service persists the result.
pub fn roll_anchors(
    stored: Option<&StoredAnchors>,
    current: Decimal,
    today: chrono::NaiveDate,
    week_start_date: chrono::NaiveDate,
    net_flow: Decimal,
) -> EquitySnapshot {
    let Some(s) = stored else {
        return EquitySnapshot { current, day_start: current, week_start: current, peak: current };
    };
    let shift = |v: Decimal| (v + net_flow).max(Decimal::ZERO);
    let peak = s.peak.map(shift).map(|p| p.max(current)).unwrap_or(current);
    let day_start = match (s.day_date, s.day_start) {
        (Some(d), Some(v)) if d == today => shift(v),
        _ => current,
    };
    let week_start = match (s.week_start_date, s.week_start) {
        (Some(w), Some(v)) if w == week_start_date => shift(v),
        _ => current,
    };
    EquitySnapshot { current, day_start, week_start, peak }
}

/// Format a fraction as a percentage string for reasons (e.g. `0.031` → `3.10%`).
fn pct(fraction: Decimal) -> String {
    format!("{:.2}%", fraction * Decimal::from(100))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(v: &str) -> Decimal {
        v.parse().unwrap()
    }

    /// Standard video-spec thresholds: daily 2%/3%, weekly 5%/7%, peak 10%.
    fn spec() -> BreakerThresholds {
        BreakerThresholds {
            daily_reduce: Some(dec("0.02")),
            daily_halt: Some(dec("0.03")),
            weekly_reduce: Some(dec("0.05")),
            weekly_halt: Some(dec("0.07")),
            peak_halt: Some(dec("0.10")),
            reduce_size_mult: Some(dec("0.5")),
        }
    }

    fn flat(equity: &str) -> EquitySnapshot {
        let e = dec(equity);
        EquitySnapshot { current: e, day_start: e, week_start: e, peak: e }
    }

    #[test]
    fn no_drawdown_trades_normally() {
        let out = evaluate(&flat("10000"), &spec());
        assert_eq!(out.level, BreakerLevel::None);
        assert_eq!(out.size_mult, Decimal::ONE);
        assert!(out.reason.is_none());
    }

    #[test]
    fn equity_above_reference_is_not_a_drawdown() {
        let mut snap = flat("10000");
        snap.current = dec("11000"); // up on the day
        let out = evaluate(&snap, &spec());
        assert_eq!(out.level, BreakerLevel::None);
        assert_eq!(out.daily_dd, Decimal::ZERO);
    }

    #[test]
    fn daily_2pct_reduces_size_by_half() {
        let mut snap = flat("10000");
        snap.current = dec("9800"); // -2.0% on the day
        let out = evaluate(&snap, &spec());
        assert_eq!(out.level, BreakerLevel::Reduce);
        assert_eq!(out.size_mult, dec("0.5"));
    }

    #[test]
    fn daily_3pct_halts_rest_of_day_and_zeroes_size() {
        let mut snap = flat("10000");
        snap.current = dec("9700"); // -3.0% on the day
        let out = evaluate(&snap, &spec());
        assert_eq!(out.level, BreakerLevel::HaltRestOfDay);
        assert_eq!(out.size_mult, Decimal::ZERO);
        assert!(out.level.is_halt());
    }

    #[test]
    fn weekly_7pct_halts_rest_of_week_dominates_daily_reduce() {
        // Down 7% on the week but the day only just opened at this level, so
        // daily dd is small — the weekly halt must still win.
        let snap = EquitySnapshot {
            current: dec("9300"),
            day_start: dec("9350"),   // ~0.5% daily
            week_start: dec("10000"), // 7% weekly
            peak: dec("10000"),
        };
        let out = evaluate(&snap, &spec());
        assert_eq!(out.level, BreakerLevel::HaltRestOfWeek);
    }

    #[test]
    fn peak_10pct_hard_halts_over_everything() {
        let snap = EquitySnapshot {
            current: dec("9000"),
            day_start: dec("9050"),
            week_start: dec("9100"),
            peak: dec("10000"), // 10% peak drawdown
        };
        let out = evaluate(&snap, &spec());
        assert_eq!(out.level, BreakerLevel::HardHalt);
        assert_eq!(out.size_mult, Decimal::ZERO);
    }

    #[test]
    fn unset_tiers_are_never_evaluated() {
        // Only a peak halt configured; a big daily drop does nothing.
        let thr = BreakerThresholds { peak_halt: Some(dec("0.10")), ..Default::default() };
        let mut snap = flat("10000");
        snap.current = dec("9500"); // -5% day, but no daily tier set
        let out = evaluate(&snap, &thr);
        assert_eq!(out.level, BreakerLevel::None);
    }

    #[test]
    fn is_empty_detects_no_configured_tiers() {
        assert!(BreakerThresholds::default().is_empty());
        assert!(!spec().is_empty());
    }

    #[test]
    fn reduce_uses_default_mult_when_unset() {
        let thr = BreakerThresholds { daily_reduce: Some(dec("0.02")), ..Default::default() };
        let mut snap = flat("10000");
        snap.current = dec("9750"); // -2.5%
        let out = evaluate(&snap, &thr);
        assert_eq!(out.level, BreakerLevel::Reduce);
        assert_eq!(out.size_mult, default_reduce_mult());
    }

    fn day(d: u32) -> chrono::NaiveDate {
        chrono::NaiveDate::from_ymd_opt(2026, 11, d).unwrap()
    }

    fn anchors(peak: &str, day_start: &str, week_start: &str) -> StoredAnchors {
        StoredAnchors {
            peak: Some(dec(peak)),
            day_date: Some(day(23)),
            day_start: Some(dec(day_start)),
            week_start_date: Some(day(23)),
            week_start: Some(dec(week_start)),
        }
    }

    #[test]
    fn roll_first_observation_anchors_to_current() {
        let s = roll_anchors(None, dec("5000"), day(23), day(23), Decimal::ZERO);
        assert_eq!(s, flat("5000"));
    }

    #[test]
    fn roll_peak_is_high_water_and_new_day_reanchors() {
        let st = anchors("10000", "9800", "9900");
        let s = roll_anchors(Some(&st), dec("10500"), day(23), day(23), Decimal::ZERO);
        assert_eq!(s.peak, dec("10500"));
        assert_eq!(s.day_start, dec("9800"));
        let next = roll_anchors(Some(&st), dec("9500"), day(24), day(23), Decimal::ZERO);
        assert_eq!(next.day_start, dec("9500"), "a new day re-anchors");
        assert_eq!(next.week_start, dec("9900"), "same week keeps its anchor");
    }

    #[test]
    fn withdrawal_is_not_a_drawdown() {
        // Peak 10k; the user withdraws 5k → equity 5k. Without the flow this is
        // a 50% peak drawdown and a latched hard halt.
        let st = anchors("10000", "10000", "10000");
        let naive = roll_anchors(Some(&st), dec("5000"), day(23), day(23), Decimal::ZERO);
        assert_eq!(evaluate(&naive, &spec()).level, BreakerLevel::HardHalt);
        let adjusted = roll_anchors(Some(&st), dec("5000"), day(23), day(23), dec("-5000"));
        assert_eq!(adjusted, flat("5000"));
        assert_eq!(evaluate(&adjusted, &spec()).level, BreakerLevel::None);
    }

    #[test]
    fn deposit_does_not_mask_a_real_loss() {
        // Peak 10k, lost 1.5k (−15%), then deposited 5k → equity 13.5k. Without
        // the flow the deposit lifts the peak and hides the loss entirely.
        let st = anchors("10000", "10000", "10000");
        let naive = roll_anchors(Some(&st), dec("13500"), day(23), day(23), Decimal::ZERO);
        assert_eq!(evaluate(&naive, &spec()).level, BreakerLevel::None);
        let adjusted = roll_anchors(Some(&st), dec("13500"), day(23), day(23), dec("5000"));
        assert_eq!(adjusted.peak, dec("15000"));
        assert_eq!(evaluate(&adjusted, &spec()).level, BreakerLevel::HardHalt);
    }

    #[test]
    fn huge_withdrawal_clamps_references_at_zero() {
        let st = anchors("1000", "1000", "1000");
        let s = roll_anchors(Some(&st), Decimal::ZERO, day(23), day(23), dec("-5000"));
        assert_eq!(s.day_start, Decimal::ZERO);
        assert_eq!(evaluate(&s, &spec()).level, BreakerLevel::None);
    }

    #[test]
    fn zero_reference_equity_never_trips() {
        let snap = EquitySnapshot {
            current: dec("0"),
            day_start: Decimal::ZERO,
            week_start: Decimal::ZERO,
            peak: Decimal::ZERO,
        };
        let out = evaluate(&snap, &spec());
        assert_eq!(out.level, BreakerLevel::None);
    }
}
