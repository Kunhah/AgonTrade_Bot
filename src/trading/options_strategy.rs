//! Options strategy decisions driven by the VRP signal.
//!
//! Pure decision functions only — they consume:
//!   * a [`crate::trading::vrp::VrpSnapshot`] (Phase 3) for the signal
//!   * venue-agnostic chain types from [`crate::brokers::options`]
//!     (the broker abstraction; Deribit is one impl, but strategies don't care which)
//!   * the current underlying spot price
//!
//! …and emit a structured [`OptionTradeIntent`] describing the multi-leg
//! position to open. They do NOT touch the broker, the engine, or any
//! stateful position management — exiting/rolling is the engine's job
//! once the Deribit broker (execution module) lands.
//!
//! Strategies in v1:
//!   * **Short straddle** when VRP z-score is rich (`>= enter_short_zscore`).
//!     Sell ATM call + ATM put at the same expiry. Collects two premiums;
//:     max profit if spot lands on the strike at expiry; *unlimited* loss if
//!     spot moves big in either direction. In practice you delta-hedge the
//!     residual exposure — not modeled here yet.
//!   * **Long straddle** when VRP z-score is cheap (`<= enter_long_zscore`).
//!     Buy ATM call + put. Limited risk (premium paid), unlimited upside on
//!     a big move either way.
//!
//! Not in this slice:
//!   * Strangles (require delta-targeted strike selection)
//!   * Exit / roll logic (engine-side, stateful)
//!   * Sizing by Greeks (currently fixed contract count)

use crate::brokers::options::{nearest_strike, OptionInstrument, OptionKind};
use crate::trading::vrp::VrpSnapshot;

/// Direction of a single option leg.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionAction {
    Buy,
    Sell,
}

/// One leg of a multi-leg option position.
#[derive(Debug, Clone)]
pub struct OptionLeg {
    pub instrument_name: String,
    pub action: OptionAction,
    /// Number of contracts. Deribit BTC option contract size = 1 BTC of
    /// notional (1 contract ≈ 0.0001 BTC for the micro contract — caller
    /// chooses the venue contract unit). This module is unit-agnostic.
    pub quantity: f64,
}

/// What direction the overall position takes on volatility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VolDirection {
    /// Net short vol — profit if realized vol < implied at entry.
    Short,
    /// Net long vol — profit if realized vol > implied at entry.
    Long,
}

/// A complete multi-leg option trade ready to be routed.
#[derive(Debug, Clone)]
pub struct OptionTradeIntent {
    pub legs: Vec<OptionLeg>,
    pub direction: VolDirection,
    /// Why the strategy fired (z-score etc.) — useful for logs and post-hoc.
    pub reason: String,
}

/// Tunable thresholds for the VRP straddle strategy.
#[derive(Debug, Clone, Copy)]
pub struct VrpStraddleParams {
    /// Open a SHORT straddle when `zscore >= enter_short_zscore`.
    pub enter_short_zscore: f64,
    /// Open a LONG straddle when `zscore <= enter_long_zscore`.
    pub enter_long_zscore: f64,
    /// Close an open SHORT straddle when `zscore <= exit_short_zscore`.
    /// `None` = no z-driven early exit (hold to expiry). Only consulted by
    /// the backtester; not by [`evaluate_vrp_straddle`].
    pub exit_short_zscore: Option<f64>,
    /// Close an open LONG straddle when `zscore >= exit_long_zscore`.
    /// `None` = hold to expiry. See [`exit_short_zscore`](Self::exit_short_zscore).
    pub exit_long_zscore: Option<f64>,
    /// Contracts per leg (same size on call and put).
    pub contracts_per_leg: f64,
    /// Pick the option expiry closest (in days) to this target.
    pub target_expiry_days: u32,
}

impl Default for VrpStraddleParams {
    fn default() -> Self {
        Self {
            enter_short_zscore: 1.5,
            enter_long_zscore: -1.0,
            exit_short_zscore: None,
            exit_long_zscore: None,
            contracts_per_leg: 1.0,
            target_expiry_days: 30,
        }
    }
}

/// Pick the expiry timestamp (ms) on the chain that is closest to
/// `target_days` from `now_ms`, ignoring expiries already in the past.
/// Returns `None` if no future expiry exists.
pub fn pick_expiry(
    instruments: &[OptionInstrument],
    now_ms: i64,
    target_days: u32,
) -> Option<i64> {
    const MS_PER_DAY: i64 = 86_400_000;
    let target_ms = now_ms + (target_days as i64) * MS_PER_DAY;
    let mut unique_future: Vec<i64> = instruments
        .iter()
        .map(|i| i.expiration_ms)
        .filter(|&t| t > now_ms)
        .collect();
    unique_future.sort_unstable();
    unique_future.dedup();
    unique_future
        .into_iter()
        .min_by_key(|t| (t - target_ms).abs())
}

/// Decide whether the current VRP snapshot warrants opening a straddle, and
/// if so, build the concrete two-leg intent against the live chain.
///
/// Returns `None` when:
///   * the tracker has not yet produced a z-score (warm-up), or
///   * the z-score is between the two thresholds (no signal), or
///   * no future expiry exists on the chain matching the target window, or
///   * the chain has no ATM call OR no ATM put at the chosen expiry.
pub fn evaluate_vrp_straddle(
    snapshot: &VrpSnapshot,
    params: &VrpStraddleParams,
    instruments: &[OptionInstrument],
    underlying_price: f64,
    now_ms: i64,
) -> Option<OptionTradeIntent> {
    let z = snapshot.zscore?;
    let direction = if z >= params.enter_short_zscore {
        VolDirection::Short
    } else if z <= params.enter_long_zscore {
        VolDirection::Long
    } else {
        return None;
    };

    let expiry = pick_expiry(instruments, now_ms, params.target_expiry_days)?;

    let calls: Vec<OptionInstrument> = instruments
        .iter()
        .filter(|i| i.expiration_ms == expiry && i.kind == OptionKind::Call)
        .cloned()
        .collect();
    let puts: Vec<OptionInstrument> = instruments
        .iter()
        .filter(|i| i.expiration_ms == expiry && i.kind == OptionKind::Put)
        .cloned()
        .collect();
    let atm_call = nearest_strike(&calls, underlying_price)?;
    let atm_put = nearest_strike(&puts, underlying_price)?;

    let action = match direction {
        VolDirection::Short => OptionAction::Sell,
        VolDirection::Long => OptionAction::Buy,
    };

    let reason = format!(
        "VRP z={:.2} (iv={:.4} rv={:.4} spread={:.4}) → {:?} straddle @ strike≈{} expiry_ms={}",
        z, snapshot.iv, snapshot.rv, snapshot.spread, direction, atm_call.strike, expiry,
    );

    Some(OptionTradeIntent {
        legs: vec![
            OptionLeg {
                instrument_name: atm_call.instrument_name.clone(),
                action,
                quantity: params.contracts_per_leg,
            },
            OptionLeg {
                instrument_name: atm_put.instrument_name.clone(),
                action,
                quantity: params.contracts_per_leg,
            },
        ],
        direction,
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS_PER_DAY: i64 = 86_400_000;

    fn inst(name: &str, strike: f64, expiry_ms: i64, kind: OptionKind) -> OptionInstrument {
        OptionInstrument {
            instrument_name: name.to_string(),
            underlying: "BTC".into(),
            strike,
            expiration_ms: expiry_ms,
            kind,
        }
    }

    fn chain(now_ms: i64) -> Vec<OptionInstrument> {
        let exp_30d = now_ms + 30 * MS_PER_DAY;
        let exp_60d = now_ms + 60 * MS_PER_DAY;
        vec![
            // 30-day expiry
            inst("BTC-30D-90000-C", 90_000.0, exp_30d, OptionKind::Call),
            inst("BTC-30D-100000-C", 100_000.0, exp_30d, OptionKind::Call),
            inst("BTC-30D-110000-C", 110_000.0, exp_30d, OptionKind::Call),
            inst("BTC-30D-90000-P", 90_000.0, exp_30d, OptionKind::Put),
            inst("BTC-30D-100000-P", 100_000.0, exp_30d, OptionKind::Put),
            inst("BTC-30D-110000-P", 110_000.0, exp_30d, OptionKind::Put),
            // 60-day expiry
            inst("BTC-60D-100000-C", 100_000.0, exp_60d, OptionKind::Call),
            inst("BTC-60D-100000-P", 100_000.0, exp_60d, OptionKind::Put),
        ]
    }

    fn snap(z: Option<f64>) -> VrpSnapshot {
        VrpSnapshot {
            iv: 0.70,
            rv: 0.50,
            spread: 0.20,
            zscore: z,
        }
    }

    #[test]
    fn pick_expiry_picks_closest_future() {
        let now = 1_000_000_000_000;
        let insts = chain(now);
        let picked = pick_expiry(&insts, now, 30).unwrap();
        assert_eq!(picked, now + 30 * MS_PER_DAY);
        let picked = pick_expiry(&insts, now, 50).unwrap();
        // 50d is closer to 60d than 30d.
        assert_eq!(picked, now + 60 * MS_PER_DAY);
    }

    #[test]
    fn pick_expiry_ignores_past() {
        let now = 1_000_000_000_000;
        let past = vec![inst("OLD", 100.0, now - MS_PER_DAY, OptionKind::Call)];
        assert!(pick_expiry(&past, now, 30).is_none());
    }

    #[test]
    fn rich_zscore_emits_short_straddle() {
        let now = 1_000_000_000_000;
        let intent = evaluate_vrp_straddle(
            &snap(Some(2.0)),
            &VrpStraddleParams::default(),
            &chain(now),
            101_000.0,
            now,
        )
        .unwrap();
        assert_eq!(intent.direction, VolDirection::Short);
        assert_eq!(intent.legs.len(), 2);
        assert!(intent.legs.iter().all(|l| l.action == OptionAction::Sell));
        assert_eq!(intent.legs[0].instrument_name, "BTC-30D-100000-C");
        assert_eq!(intent.legs[1].instrument_name, "BTC-30D-100000-P");
    }

    #[test]
    fn cheap_zscore_emits_long_straddle() {
        let now = 1_000_000_000_000;
        let intent = evaluate_vrp_straddle(
            &snap(Some(-1.5)),
            &VrpStraddleParams::default(),
            &chain(now),
            101_000.0,
            now,
        )
        .unwrap();
        assert_eq!(intent.direction, VolDirection::Long);
        assert!(intent.legs.iter().all(|l| l.action == OptionAction::Buy));
    }

    #[test]
    fn between_thresholds_emits_nothing() {
        let now = 1_000_000_000_000;
        assert!(evaluate_vrp_straddle(
            &snap(Some(0.5)),
            &VrpStraddleParams::default(),
            &chain(now),
            101_000.0,
            now,
        )
        .is_none());
    }

    #[test]
    fn warming_up_emits_nothing() {
        let now = 1_000_000_000_000;
        assert!(evaluate_vrp_straddle(
            &snap(None),
            &VrpStraddleParams::default(),
            &chain(now),
            101_000.0,
            now,
        )
        .is_none());
    }

    #[test]
    fn missing_chain_emits_nothing() {
        let now = 1_000_000_000_000;
        // Rich signal but no options at all.
        assert!(evaluate_vrp_straddle(
            &snap(Some(2.0)),
            &VrpStraddleParams::default(),
            &[],
            101_000.0,
            now,
        )
        .is_none());
    }

    #[test]
    fn chain_with_only_calls_emits_nothing() {
        let now = 1_000_000_000_000;
        let exp = now + 30 * MS_PER_DAY;
        let calls_only = vec![inst("BTC-30D-100000-C", 100_000.0, exp, OptionKind::Call)];
        assert!(evaluate_vrp_straddle(
            &snap(Some(2.0)),
            &VrpStraddleParams::default(),
            &calls_only,
            101_000.0,
            now,
        )
        .is_none());
    }

    #[test]
    fn legs_use_atm_strike() {
        let now = 1_000_000_000_000;
        let intent = evaluate_vrp_straddle(
            &snap(Some(2.0)),
            &VrpStraddleParams::default(),
            &chain(now),
            108_000.0, // closer to 110000 than 100000
            now,
        )
        .unwrap();
        assert_eq!(intent.legs[0].instrument_name, "BTC-30D-110000-C");
        assert_eq!(intent.legs[1].instrument_name, "BTC-30D-110000-P");
    }
}
