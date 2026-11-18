//! Scoring a past ruling against doing nothing.
//!
//! This is how Agon earns (or loses) the right to act. Every ruling, shadow or
//! live, is settled at fixed horizons after it was made. The benchmark is the
//! user's unchanged exposure: the platform's buy-and-hold rule applied to risk
//! actions. TradingAgents' `memory/settlement.py` does the same for its
//! ratings, scoring from the first price after the decision and leaving a
//! decision pending, not empty, until its window has fully traded. Both rules
//! are kept here.
//!
//! The arithmetic, for a ruling that took fraction `f` of an exposure off:
//!
//! ```text
//! r       = p(t + h) / p(t) − 1        (price move over the horizon)
//! effect  = −sign · r · f − cost        (sign = +1 long, −1 short)
//! ```
//!
//! A positive effect means acting beat doing nothing. `cost` is the
//! round-trip fee and slippage of the reduction, so a ruling that moved
//! nothing does not count as a win.

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Helped,
    Hurt,
    /// The effect was smaller than the cost of acting in either direction.
    NoDifference,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Settlement {
    pub horizon: Duration,
    /// First price at or after the decision.
    pub entry_price: Decimal,
    /// Last price at or before the horizon's end.
    pub exit_price: Decimal,
    pub price_return: Decimal,
    /// Worst move against the exposure inside the window, as a fraction.
    pub worst_adverse: Decimal,
    pub effect: Decimal,
    pub verdict: Verdict,
}

/// Input for one settlement.
pub struct SettleInput<'a> {
    pub decided_at: DateTime<Utc>,
    pub horizon: Duration,
    /// Price path for the scope's market, any order. Gaps are fine.
    pub prices: &'a [(DateTime<Utc>, Decimal)],
    /// Fraction of exposure the ruling took off (or would have, in shadow).
    pub fraction: Decimal,
    /// +1 for long exposure, −1 for short.
    pub sign: i8,
    /// Round-trip cost of the reduction as a fraction of the reduced notional.
    pub cost: Decimal,
}

/// `None` while the window has not fully traded (no price at or past the
/// horizon), or when no price follows the decision: pending, never "nothing
/// happened".
pub fn settle(input: &SettleInput) -> Option<Settlement> {
    let end = input.decided_at + input.horizon;
    let mut path: Vec<_> = input
        .prices
        .iter()
        .filter(|(t, p)| *t >= input.decided_at && *p > Decimal::ZERO)
        .copied()
        .collect();
    path.sort_by_key(|(t, _)| *t);

    // The window must be observed through its end before it can be scored.
    if !path.iter().any(|(t, _)| *t >= end) {
        return None;
    }
    let window: Vec<_> = path.iter().filter(|(t, _)| *t <= end).copied().collect();
    let &(_, entry_price) = window.first()?;
    let &(_, exit_price) = window.last()?;

    let sign = Decimal::from(input.sign.signum());
    let price_return = exit_price / entry_price - Decimal::ONE;
    let worst_adverse = window
        .iter()
        .map(|(_, p)| sign * (*p / entry_price - Decimal::ONE))
        .min()
        .unwrap_or(Decimal::ZERO)
        .min(Decimal::ZERO);

    let gross = -sign * price_return * input.fraction;
    let cost = input.cost * input.fraction;
    let effect = gross - cost;
    let verdict = if gross.abs() <= cost {
        Verdict::NoDifference
    } else if effect > Decimal::ZERO {
        Verdict::Helped
    } else {
        Verdict::Hurt
    };

    Some(Settlement {
        horizon: input.horizon,
        entry_price,
        exit_price,
        price_return,
        worst_adverse,
        effect,
        verdict,
    })
}

/// Horizons every ruling is settled at.
pub fn standard_horizons() -> [Duration; 3] {
    [Duration::hours(1), Duration::hours(24), Duration::days(7)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn t(mins: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-10T12:00:00Z").unwrap().with_timezone(&Utc)
            + Duration::minutes(mins)
    }

    fn input(prices: &[(DateTime<Utc>, Decimal)]) -> SettleInput<'_> {
        SettleInput {
            decided_at: t(0),
            horizon: Duration::hours(1),
            prices,
            fraction: dec!(0.5),
            sign: 1,
            cost: dec!(0.002),
        }
    }

    #[test]
    fn reducing_a_long_before_a_drop_helped() {
        let prices = [(t(1), dec!(100)), (t(30), dec!(85)), (t(60), dec!(90))];
        let s = settle(&input(&prices)).unwrap();
        assert_eq!(s.price_return, dec!(-0.1));
        assert_eq!(s.worst_adverse, dec!(-0.15));
        assert_eq!(s.effect, dec!(0.049));
        assert_eq!(s.verdict, Verdict::Helped);
    }

    #[test]
    fn reducing_before_a_rally_hurt() {
        let prices = [(t(0), dec!(100)), (t(60), dec!(110))];
        assert_eq!(settle(&input(&prices)).unwrap().verdict, Verdict::Hurt);
    }

    #[test]
    fn a_move_inside_the_cost_is_no_difference() {
        let prices = [(t(0), dec!(100)), (t(60), dec!(100.1))];
        assert_eq!(settle(&input(&prices)).unwrap().verdict, Verdict::NoDifference);
    }

    #[test]
    fn short_exposure_flips_the_sign() {
        let prices = [(t(0), dec!(100)), (t(60), dec!(110))];
        let mut i = input(&prices);
        i.sign = -1;
        assert_eq!(settle(&i).unwrap().verdict, Verdict::Helped);
    }

    #[test]
    fn pending_until_the_window_has_traded() {
        let prices = [(t(0), dec!(100)), (t(59), dec!(90))];
        assert!(settle(&input(&prices)).is_none());
    }

    #[test]
    fn prices_before_the_decision_are_ignored() {
        let prices = [(t(-10), dec!(50)), (t(5), dec!(100)), (t(61), dec!(100))];
        let s = settle(&input(&prices)).unwrap();
        assert_eq!(s.entry_price, dec!(100));
        assert_eq!(s.exit_price, dec!(100), "the bar after the horizon only proves the window traded");
    }
}
