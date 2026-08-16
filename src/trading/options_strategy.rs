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
//!   * **25Δ short strangle** ([`evaluate_vrp_strangle`]) — the live edge: when
//!     VRP z is rich, sell a delta-targeted OTM call + OTM put (default 25Δ) at
//!     the ~30d expiry; delta-hedged to neutral downstream. Buys the same when
//!     IV is cheap. Strike selection uses each strike's own mark IV (tracks skew).
//!
//! Not in this slice:
//!   * Exit / roll logic (engine-side, stateful)
//!   * Sizing by Greeks (currently fixed contract count)

use crate::brokers::options::{nearest_strike, OptionInstrument, OptionKind, OptionQuote};
use crate::trading::options_pricer::{call_delta, put_delta};
use crate::trading::vrp::{iv_from_deribit_mark_iv, VrpSnapshot};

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

/// Default strangle leg delta — 25Δ (the Volatility-Vibes-style width).
pub const DEFAULT_STRANGLE_DELTA: f64 = 0.25;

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

const MS_PER_YEAR: f64 = 365.0 * 86_400_000.0;

/// Per-instrument mark IV (decimal) from the book summary, if present.
fn quote_iv_decimal(quotes: &[OptionQuote], instrument_name: &str) -> Option<f64> {
    quotes
        .iter()
        .find(|q| q.instrument_name == instrument_name)
        .and_then(|q| q.mark_iv)
        .map(iv_from_deribit_mark_iv)
        .filter(|iv| *iv > 0.0)
}

/// From `candidates` (all calls OR all puts at one expiry), pick the instrument
/// whose Black-Scholes delta is closest to `target` (signed: +0.25 for the
/// call, −0.25 for the put). Uses each strike's own mark IV so the selected
/// strike tracks the live skew, not a single ATM vol.
fn nearest_delta<'a>(
    candidates: &'a [OptionInstrument],
    quotes: &[OptionQuote],
    spot: f64,
    t_years: f64,
    target: f64,
    is_call: bool,
) -> Option<&'a OptionInstrument> {
    candidates
        .iter()
        .filter_map(|inst| {
            let iv = quote_iv_decimal(quotes, &inst.instrument_name)?;
            let delta = if is_call {
                call_delta(spot, inst.strike, t_years, 0.0, iv)
            } else {
                put_delta(spot, inst.strike, t_years, 0.0, iv)
            };
            Some((inst, (delta - target).abs()))
        })
        .min_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(inst, _)| inst)
}

/// VRP strangle — the Volatility-Vibes-style edge: when implied vol is rich
/// relative to realized (z-score `>= enter_short_zscore`), SELL a delta-targeted
/// strangle (short an OTM call at `+target_delta` and an OTM put at
/// `−target_delta`) at the expiry nearest `target_expiry_days`. When IV is cheap
/// (`<= enter_long_zscore`) it BUYS the same structure. The position is near
/// delta-neutral at entry by construction (the two legs' deltas cancel); the
/// engine/dashboard then delta-hedges the residual to isolate the vol bet.
///
/// Differs from [`evaluate_vrp_straddle`] only in strike selection (delta-
/// targeted OTM legs vs ATM) and in needing `quotes` for the per-strike IV.
///
/// Returns `None` when warming up, between thresholds, with no future expiry,
/// or when a delta-matching call/put with a quoted IV cannot be found.
pub fn evaluate_vrp_strangle(
    snapshot: &VrpSnapshot,
    params: &VrpStraddleParams,
    instruments: &[OptionInstrument],
    quotes: &[OptionQuote],
    underlying_price: f64,
    now_ms: i64,
    target_delta: f64,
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
    let t_years = ((expiry - now_ms) as f64 / MS_PER_YEAR).max(0.0);
    if t_years <= 0.0 {
        return None;
    }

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

    let target = target_delta.abs();
    let otm_call = nearest_delta(&calls, quotes, underlying_price, t_years, target, true)?;
    let otm_put = nearest_delta(&puts, quotes, underlying_price, t_years, -target, false)?;

    let action = match direction {
        VolDirection::Short => OptionAction::Sell,
        VolDirection::Long => OptionAction::Buy,
    };

    let reason = format!(
        "VRP z={:.2} (iv={:.4} rv={:.4} spread={:.4}) → {:?} {:.0}Δ strangle: call@{} put@{} expiry_ms={}",
        z,
        snapshot.iv,
        snapshot.rv,
        snapshot.spread,
        direction,
        target * 100.0,
        otm_call.strike,
        otm_put.strike,
        expiry,
    );

    Some(OptionTradeIntent {
        legs: vec![
            OptionLeg {
                instrument_name: otm_call.instrument_name.clone(),
                action,
                quantity: params.contracts_per_leg,
            },
            OptionLeg {
                instrument_name: otm_put.instrument_name.clone(),
                action,
                quantity: params.contracts_per_leg,
            },
        ],
        direction,
        reason,
    })
}

/// Default protective-wing delta for the iron condor (10Δ long wings).
pub const DEFAULT_CONDOR_WING_DELTA: f64 = 0.10;
/// Default body deltas — PUT-SKEWED: sell the 30Δ put (richer in crypto) and the
/// further 20Δ call. Walk-forward showed this asymmetry lifts the weaker leg
/// (ETH) without hurting BTC, by leaning into the persistent crypto put skew.
pub const DEFAULT_BODY_PUT_DELTA: f64 = 0.30;
pub const DEFAULT_BODY_CALL_DELTA: f64 = 0.20;

/// VRP iron condor — the DEFINED-RISK, put-skewed structure that survived
/// walk-forward on BTC and ETH (short body + take-profit). Sells the body
/// (`body_call_delta` call + `body_put_delta` put) and BUYS protective
/// `wing_delta` wings, capping the tail a naked strangle carries. Short when IV
/// is rich, long (reverse) when cheap. Four legs.
///
/// Returns `None` on the same conditions as [`evaluate_vrp_strangle`], or if a
/// delta-matching wing with a quoted IV can't be found.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_vrp_condor(
    snapshot: &VrpSnapshot,
    params: &VrpStraddleParams,
    instruments: &[OptionInstrument],
    quotes: &[OptionQuote],
    underlying_price: f64,
    now_ms: i64,
    body_call_delta: f64,
    body_put_delta: f64,
    wing_delta: f64,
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
    let t_years = ((expiry - now_ms) as f64 / MS_PER_YEAR).max(0.0);
    if t_years <= 0.0 {
        return None;
    }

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

    let bcd = body_call_delta.abs();
    let bpd = body_put_delta.abs();
    let wing = wing_delta.abs();
    let body_call = nearest_delta(&calls, quotes, underlying_price, t_years, bcd, true)?;
    let body_put = nearest_delta(&puts, quotes, underlying_price, t_years, -bpd, false)?;
    let wing_call = nearest_delta(&calls, quotes, underlying_price, t_years, wing, true)?;
    let wing_put = nearest_delta(&puts, quotes, underlying_price, t_years, -wing, false)?;

    // Short condor: sell the body, buy the wings. Long condor: the reverse.
    let (body_action, wing_action) = match direction {
        VolDirection::Short => (OptionAction::Sell, OptionAction::Buy),
        VolDirection::Long => (OptionAction::Buy, OptionAction::Sell),
    };

    let reason = format!(
        "VRP z={:.2} (iv={:.4} rv={:.4} spread={:.4}) → {:?} put-skewed iron condor \
         (body {:.0}Δc/{:.0}Δp, wings {:.0}Δ): call@{} put@{}, wings call@{} put@{} expiry_ms={}",
        z, snapshot.iv, snapshot.rv, snapshot.spread, direction,
        bcd * 100.0, bpd * 100.0, wing * 100.0,
        body_call.strike, body_put.strike, wing_call.strike, wing_put.strike, expiry,
    );

    let qty = params.contracts_per_leg;
    Some(OptionTradeIntent {
        legs: vec![
            OptionLeg { instrument_name: body_call.instrument_name.clone(), action: body_action, quantity: qty },
            OptionLeg { instrument_name: body_put.instrument_name.clone(), action: body_action, quantity: qty },
            OptionLeg { instrument_name: wing_call.instrument_name.clone(), action: wing_action, quantity: qty },
            OptionLeg { instrument_name: wing_put.instrument_name.clone(), action: wing_action, quantity: qty },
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

    fn quote(name: &str, mark_iv_pct: f64) -> OptionQuote {
        OptionQuote {
            instrument_name: name.to_string(),
            bid_price: None,
            ask_price: None,
            mark_price: None,
            mark_iv: Some(mark_iv_pct),
            underlying_price: None,
        }
    }

    /// A fine strike grid (70k..130k step 2.5k) at a 30-day expiry, both kinds,
    /// each quoted at a flat 60% IV — enough to resolve a 25-delta strangle.
    fn strangle_chain(now_ms: i64) -> (Vec<OptionInstrument>, Vec<OptionQuote>) {
        let exp = now_ms + 30 * MS_PER_DAY;
        let mut insts = Vec::new();
        let mut quotes = Vec::new();
        let mut k = 70_000.0;
        while k <= 130_000.0 {
            let c = format!("BTC-30D-{:.0}-C", k);
            let p = format!("BTC-30D-{:.0}-P", k);
            insts.push(inst(&c, k, exp, OptionKind::Call));
            insts.push(inst(&p, k, exp, OptionKind::Put));
            quotes.push(quote(&c, 60.0));
            quotes.push(quote(&p, 60.0));
            k += 2_500.0;
        }
        (insts, quotes)
    }

    #[test]
    fn rich_zscore_emits_short_25_delta_strangle() {
        let now = 1_000_000_000_000;
        let (insts, quotes) = strangle_chain(now);
        let spot = 100_000.0;
        let intent =
            evaluate_vrp_strangle(&snap(Some(2.0)), &VrpStraddleParams::default(), &insts, &quotes, spot, now, 0.25)
                .unwrap();

        assert_eq!(intent.direction, VolDirection::Short);
        assert_eq!(intent.legs.len(), 2);
        assert!(intent.legs.iter().all(|l| l.action == OptionAction::Sell));

        // Leg 0 = OTM call (strike above spot), leg 1 = OTM put (strike below).
        let call_strike: f64 = intent.legs[0].instrument_name.split('-').nth(2).unwrap().parse().unwrap();
        let put_strike: f64 = intent.legs[1].instrument_name.split('-').nth(2).unwrap().parse().unwrap();
        assert!(call_strike > spot, "call {call_strike} should be OTM (> {spot})");
        assert!(put_strike < spot, "put {put_strike} should be OTM (< {spot})");

        // The chosen strikes should actually be ~25-delta.
        let t = 30.0 / 365.0;
        let cd = call_delta(spot, call_strike, t, 0.0, 0.60);
        let pd = put_delta(spot, put_strike, t, 0.0, 0.60);
        assert!((cd - 0.25).abs() < 0.05, "call delta {cd} not ~0.25");
        assert!((pd + 0.25).abs() < 0.05, "put delta {pd} not ~-0.25");
    }

    #[test]
    fn cheap_zscore_buys_strangle() {
        let now = 1_000_000_000_000;
        let (insts, quotes) = strangle_chain(now);
        let intent =
            evaluate_vrp_strangle(&snap(Some(-1.5)), &VrpStraddleParams::default(), &insts, &quotes, 100_000.0, now, 0.25)
                .unwrap();
        assert_eq!(intent.direction, VolDirection::Long);
        assert!(intent.legs.iter().all(|l| l.action == OptionAction::Buy));
    }

    #[test]
    fn strangle_none_without_quotes() {
        let now = 1_000_000_000_000;
        let (insts, _) = strangle_chain(now);
        // No quotes → no IV → can't resolve deltas → no trade.
        assert!(evaluate_vrp_strangle(
            &snap(Some(2.0)),
            &VrpStraddleParams::default(),
            &insts,
            &[],
            100_000.0,
            now,
            0.25,
        )
        .is_none());
    }

    #[test]
    fn strangle_between_thresholds_none() {
        let now = 1_000_000_000_000;
        let (insts, quotes) = strangle_chain(now);
        assert!(evaluate_vrp_strangle(
            &snap(Some(0.5)),
            &VrpStraddleParams::default(),
            &insts,
            &quotes,
            100_000.0,
            now,
            0.25,
        )
        .is_none());
    }

    #[test]
    fn rich_zscore_emits_short_iron_condor() {
        let now = 1_000_000_000_000;
        let (insts, quotes) = strangle_chain(now);
        let spot = 100_000.0;
        let intent = evaluate_vrp_condor(
            &snap(Some(2.0)),
            &VrpStraddleParams::default(),
            &insts,
            &quotes,
            spot,
            now,
            0.20, // body call delta
            0.30, // body put delta (put-skewed)
            0.10, // wings
        )
        .unwrap();

        assert_eq!(intent.direction, VolDirection::Short);
        assert_eq!(intent.legs.len(), 4);
        // Body (legs 0,1) sold; wings (legs 2,3) bought = defined risk.
        assert_eq!(intent.legs[0].action, OptionAction::Sell);
        assert_eq!(intent.legs[1].action, OptionAction::Sell);
        assert_eq!(intent.legs[2].action, OptionAction::Buy);
        assert_eq!(intent.legs[3].action, OptionAction::Buy);

        let strike = |name: &str| -> f64 { name.split('-').nth(2).unwrap().parse().unwrap() };
        let body_call = strike(&intent.legs[0].instrument_name);
        let wing_call = strike(&intent.legs[2].instrument_name);
        // The protective call wing is farther OTM than the sold body call.
        assert!(wing_call > body_call, "wing {wing_call} should be > body {body_call}");
    }
}
