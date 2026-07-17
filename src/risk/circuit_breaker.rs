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
