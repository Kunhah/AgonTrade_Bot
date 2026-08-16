//! Event-based triggers — the pure decision core.
//!
//! An event trigger watches one symbol/timeframe and fires an action (notify or
//! trade) when an indicator condition becomes true. It is the "when RSI(14)
//! crosses below 30, buy" feature both competitors sell as "event-based
//! triggers". Conditions reuse the scanner's `ScanFilter`, so the whole metric
//! vocabulary and its tested semantics come for free.
//!
//! # Edge-triggered, not level-triggered
//!
//! This is the entire reason this module exists as its own thing rather than
//! being folded into the limit-order evaluator. A naive "fire whenever the
//! condition is true" trigger fires on *every* bar the condition holds — a
//! trigger for "RSI < 30" would buy every hour for as long as the market stays
//! oversold, which is precisely the runaway a user does not want.
//!
//! The fix is a two-state machine per trigger:
//!
//! ```text
//!            condition true
//!   ARMED  ───────────────►  FIRED (action dispatched, now disarmed)
//!     ▲                          │
//!     └──────────────────────────┘
//!            condition false
//! ```
//!
//! A trigger fires once on the *transition* into the condition, then must see
//! the condition go false before it can fire again. A cooldown is layered on
//! top as a secondary guard against thrash at the boundary. This module is the
//! state machine; the worker owns the I/O and persistence.

use serde::{Deserialize, Serialize};

use crate::brokers::traits::Kline;
use crate::trading::scanner::{ScanFilter, compute_metric};

/// What a fired trigger does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TriggerAction {
    /// Record a notification only. No order. The safe default.
    Notify { message: Option<String> },
    /// Place a market order on a bot, through the normal execution bus. The bot
    /// still governs simulation-vs-live, sizing, risk and org policy — a
    /// trigger cannot bypass any of that, exactly like an inbound webhook.
    Trade {
        bot_id: uuid::Uuid,
        /// buy | sell | close
        side: String,
        /// Absent = let the bot size the order itself.
        quantity: Option<String>,
    },
}

impl TriggerAction {
    pub fn validate(&self) -> Result<(), String> {
        match self {
            TriggerAction::Notify { .. } => Ok(()),
            TriggerAction::Trade { side, quantity, .. } => {
                let side = side.to_lowercase();
                match side.as_str() {
                    "buy" | "sell" | "close" => {}
                    other => return Err(format!("unknown trade side '{other}'")),
                }
                if let Some(raw) = quantity {
                    let parsed: rust_decimal::Decimal = raw
                        .parse()
                        .map_err(|_| format!("quantity '{raw}' is not a number"))?;
                    if parsed <= rust_decimal::Decimal::ZERO {
                        return Err("quantity must be greater than zero".to_string());
                    }
                } else if side != "close" {
                    // `close` sizes itself from the held position; an open must
                    // say how much. The executor has no self-sizing path for a
                    // trigger source, so a quantity-less open would only fail
                    // later in the worker — reject it up front instead.
                    return Err("buy/sell triggers require an explicit quantity".to_string());
                }
                Ok(())
            }
        }
    }
}

/// The armed/disarmed state, persisted so it survives worker restarts. A
/// trigger that lost its state on every deploy would re-fire on the next bar.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerState {
    /// Ready to fire when the condition next becomes true.
    Armed,
    /// Condition is (or was) true; waiting for it to go false before re-arming.
    Fired,
}

/// The outcome of evaluating one trigger against a fresh kline window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerDecision {
    /// Condition crossed true while armed → dispatch the action and disarm.
    Fire,
    /// Condition went false while fired → re-arm, no action.
    Rearm,
    /// No state change.
    Hold,
}

/// The pure transition. Given the current persisted state, whether the
/// condition holds on this bar, returns what to do. The worker is responsible
/// for turning `Fire`/`Rearm` into a persisted state change and (for `Fire`)
/// an action dispatch.
///
/// Cooldown is deliberately *not* modelled here — it depends on wall-clock time,
/// which this pure core does not touch. The worker applies it as an extra gate
/// on top of a `Fire`.
pub fn decide(state: TriggerState, condition_holds: bool) -> TriggerDecision {
    match (state, condition_holds) {
        (TriggerState::Armed, true) => TriggerDecision::Fire,
        (TriggerState::Fired, false) => TriggerDecision::Rearm,
        _ => TriggerDecision::Hold,
    }
}

/// Evaluate a trigger's condition against a kline window.
///
/// `None` means the condition is uncomputable (too little history), which the
/// caller must treat as "not true" — an uncomputable condition must never fire
/// an order, and must never re-arm a fired trigger on missing data either.
pub fn condition_holds(filter: &ScanFilter, klines: &[Kline]) -> Option<bool> {
    let observed = compute_metric(&filter.metric, klines)?;
    Some(filter.matches(observed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trading::scanner::{ScanMetric, ScanOp};

    #[test]
    fn armed_and_true_fires() {
        assert_eq!(decide(TriggerState::Armed, true), TriggerDecision::Fire);
    }

    #[test]
    fn armed_and_false_holds() {
        // The whole point: staying out of the condition does nothing.
        assert_eq!(decide(TriggerState::Armed, false), TriggerDecision::Hold);
    }

    #[test]
    fn fired_and_still_true_holds() {
        // The anti-runaway invariant: a condition that stays true after firing
        // must NOT fire again.
        assert_eq!(decide(TriggerState::Fired, true), TriggerDecision::Hold);
    }

    #[test]
    fn fired_and_false_rearms() {
        assert_eq!(decide(TriggerState::Fired, false), TriggerDecision::Rearm);
    }

    #[test]
    fn full_cycle_fires_exactly_once_per_crossing() {
        // Simulate a condition going true, staying true, then false, then true
        // again. The trigger must fire on each *rising edge* and never in
        // between.
        let mut state = TriggerState::Armed;
        let mut fires = 0;
        // condition timeline: F, T, T, T, F, F, T
        for holds in [false, true, true, true, false, false, true] {
            match decide(state, holds) {
                TriggerDecision::Fire => {
                    fires += 1;
                    state = TriggerState::Fired;
                }
                TriggerDecision::Rearm => state = TriggerState::Armed,
                TriggerDecision::Hold => {}
            }
        }
        assert_eq!(fires, 2, "one fire per rising edge, not per true bar");
    }

    #[test]
    fn notify_action_always_validates() {
        assert!(TriggerAction::Notify { message: None }.validate().is_ok());
    }

    #[test]
    fn trade_action_rejects_bad_side_and_quantity() {
        let bad_side = TriggerAction::Trade {
            bot_id: uuid::Uuid::nil(),
            side: "hodl".into(),
            quantity: None,
        };
        assert!(bad_side.validate().is_err());

        let bad_qty = TriggerAction::Trade {
            bot_id: uuid::Uuid::nil(),
            side: "buy".into(),
            quantity: Some("-1".into()),
        };
        assert!(bad_qty.validate().is_err());

        let ok = TriggerAction::Trade {
            bot_id: uuid::Uuid::nil(),
            side: "close".into(),
            quantity: Some("0.5".into()),
        };
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn open_without_quantity_is_rejected_but_close_is_allowed() {
        // A buy/sell needs a size; a close sizes itself from the position.
        let open_no_qty = TriggerAction::Trade {
            bot_id: uuid::Uuid::nil(),
            side: "buy".into(),
            quantity: None,
        };
        assert!(open_no_qty.validate().is_err());

        let close_no_qty = TriggerAction::Trade {
            bot_id: uuid::Uuid::nil(),
            side: "close".into(),
            quantity: None,
        };
        assert!(close_no_qty.validate().is_ok());
    }

    #[test]
    fn condition_holds_reflects_the_filter() {
        let klines: Vec<Kline> = (0..60)
            .map(|i| {
                let base = rust_decimal::Decimal::from(100 + i);
                Kline {
                    open_time: 0,
                    open: base,
                    high: base,
                    low: base,
                    close: base,
                    volume: rust_decimal::Decimal::from(1000),
                    close_time: 0,
                }
            })
            .collect();
        let filter = ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Gt,
            value: 150.0,
            value2: None,
        };
        assert_eq!(condition_holds(&filter, &klines), Some(true));

        let filter_low = ScanFilter {
            metric: ScanMetric::Price,
            op: ScanOp::Lt,
            value: 10.0,
            value2: None,
        };
        assert_eq!(condition_holds(&filter_low, &klines), Some(false));
    }

    #[test]
    fn uncomputable_condition_is_none_not_false() {
        // Distinct outcomes: the worker must treat None as "do nothing", not as
        // "condition false" (which would re-arm a fired trigger on missing data
        // and then fire on the next real bar).
        let klines: Vec<Kline> = Vec::new();
        let filter = ScanFilter {
            metric: ScanMetric::Rsi { period: 14 },
            op: ScanOp::Lt,
            value: 30.0,
            value2: None,
        };
        assert_eq!(condition_holds(&filter, &klines), None);
    }
}
