// Cash-and-carry funding-yield strategy (a.k.a. basis trade).
//
// The position is delta-neutral: long spot + short the perpetual of equal base
// size. Price moves on the two legs cancel, and the short-perp leg COLLECTS the
// funding the longs pay (when funding is positive). The product is a steady,
// market-neutral yield — NOT a directional bet — so it's judged on yield/Sharpe,
// not against buy-and-hold. Research validation lives in `bin/ml_test --carry`.
//
// Like `grid.rs`, the logic here is pure and side-effect-free: "given the config,
// the live funding rates, and the positions we currently hold, what legs should
// we be in and what adjustment orders bring us there?" The async runner that
// turns these decisions into broker calls lives in `engine.rs`.
//
// SAFETY: coin selection is everything — roughly half of liquid alts have had
// NEGATIVE average funding (you'd PAY to hold the hedge), and a coin can flip
// (SOL in 2022). So the selection gate only ever holds symbols whose *current*
// funding clears `min_funding_rate`, and the live runner must default to
// simulation until the basis-risk validation gate (see engine/docs) is cleared.

use rust_decimal::{prelude::FromPrimitive, prelude::ToPrimitive, Decimal};
use serde::{Deserialize, Serialize};

/// User-facing configuration for a cash-and-carry funding-yield bot. Rides on the
/// `indicator_config` JSON column (like `GridConfig`) so it needs no schema change.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CashCarryConfig {
    /// Candidate symbols to harvest carry on (curated majors recommended — see
    /// SAFETY note). The strategy only actually holds the subset whose current
    /// funding clears `min_funding_rate`.
    pub symbols: Vec<String>,
    /// Total quote currency (e.g. USDT) to deploy as *spot notional* across all
    /// active legs. Each active symbol gets an equal share. The short-perp hedge
    /// of equal notional needs additional margin (see `perp_leverage`).
    pub total_quote: Decimal,
    /// Only hold a symbol while its current per-period funding rate is at or above
    /// this (decimal, e.g. 0.0001 = 1bp/settlement). Default 0 → collect only
    /// non-negative funding. The single most important risk control: it keeps the
    /// book out of negative-funding regimes where carry bleeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_funding_rate: Option<Decimal>,
    /// Cap on how many symbols to hold at once (the top funders by rate). `None` →
    /// no cap (all symbols clearing the gate).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_symbols: Option<u32>,
    /// Leverage on the short-perp leg. 1.0 (default) = fully collateralized hedge
    /// (safest, lowest liquidation risk). Higher frees capital but raises the risk
    /// the perp leg is liquidated in a basis blowout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_leverage: Option<Decimal>,
    /// Re-hedge a leg when the |spot_base − perp_base| delta drifts beyond this
    /// fraction of the target base size (e.g. 0.02 = 2%). `None` → 0.05 default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebalance_threshold: Option<Decimal>,
    /// Decimal places to round leg base quantities to (venue LOT_SIZE). `None` →
    /// quantities passed through unrounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_scale: Option<u32>,
}

impl CashCarryConfig {
    pub fn min_funding(&self) -> Decimal {
        self.min_funding_rate.unwrap_or(Decimal::ZERO)
    }
    pub fn leverage(&self) -> Decimal {
        self.perp_leverage
            .filter(|l| *l > Decimal::ZERO)
            .unwrap_or(Decimal::ONE)
    }
    pub fn rebalance_band(&self) -> Decimal {
        self.rebalance_threshold
            .filter(|t| *t > Decimal::ZERO)
            .unwrap_or_else(|| Decimal::from_f64(0.05).unwrap())
    }
}

/// Live per-symbol market inputs the selector needs.
#[derive(Debug, Clone)]
pub struct SymbolFunding {
    pub symbol: String,
    /// Current per-period funding rate (decimal). Positive = longs pay shorts =
    /// the short-perp leg collects.
    pub funding_rate: Decimal,
    /// Current mark/spot price (assumed equal for majors; basis is small).
    pub price: Decimal,
}

/// The target delta-neutral position for one symbol.
#[derive(Debug, Clone, PartialEq)]
pub struct CarryLegTarget {
    pub symbol: String,
    /// Base units to hold LONG on spot and SHORT on perp (equal → delta-neutral).
    pub base_qty: Decimal,
    /// Spot notional allocated to this leg (quote currency).
    pub notional: Decimal,
}

fn round_to_scale(q: Decimal, scale: Option<u32>) -> Decimal {
    match scale {
        Some(s) => q.round_dp(s),
        None => q,
    }
}

/// Choose which symbols to hold and size each leg equally. Only symbols whose
/// current funding clears `min_funding_rate` are eligible; if `max_symbols` is
/// set, the highest funders win. Sizing splits `total_quote` equally across the
/// chosen symbols and converts to base units at the current price. Symbols with
/// a non-positive price are skipped defensively.
pub fn select_and_size(config: &CashCarryConfig, funding: &[SymbolFunding]) -> Vec<CarryLegTarget> {
    let min_f = config.min_funding();
    let mut eligible: Vec<&SymbolFunding> = funding
        .iter()
        .filter(|f| f.funding_rate >= min_f && f.price > Decimal::ZERO)
        .collect();
    // Highest funders first (best carry), so max_symbols keeps the best.
    eligible.sort_by(|a, b| b.funding_rate.cmp(&a.funding_rate));
    if let Some(cap) = config.max_symbols {
        eligible.truncate(cap as usize);
    }
    let n = eligible.len();
    if n == 0 || config.total_quote <= Decimal::ZERO {
        return Vec::new();
    }
    let per = config.total_quote / Decimal::from(n as u64);
    eligible
        .into_iter()
        .map(|f| {
            let qty = round_to_scale(per / f.price, config.quantity_scale);
            CarryLegTarget { symbol: f.symbol.clone(), base_qty: qty, notional: per }
        })
        .filter(|t| t.base_qty > Decimal::ZERO)
        .collect()
}

/// One leg of the delta-neutral pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leg {
    Spot,
    Perp,
}

/// Side of an adjustment order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

/// An order the runner should place to move toward (or out of) the target book.
#[derive(Debug, Clone, PartialEq)]
pub struct CarryOrder {
    pub symbol: String,
    pub leg: Leg,
    pub side: Side,
    pub base_qty: Decimal,
}

/// Current holdings for one symbol: signed base sizes. `spot_base` ≥ 0 (long
/// spot); `perp_base` ≥ 0 means the *short* size we hold on the perp.
#[derive(Debug, Clone, Default)]
pub struct CarryPosition {
    pub spot_base: Decimal,
    pub perp_base: Decimal,
}

/// Compute the adjustment orders to move current holdings to `targets`:
///   - open/grow legs up to target base size (buy spot, sell/short perp),
///   - close legs of symbols no longer in the target set,
///   - re-hedge when the two legs drift apart beyond the rebalance band.
/// A symbol present in `targets` with matching legs (within the band) yields no
/// orders. This is pure; the runner applies LOT_SIZE/notional minimums.
pub fn rebalance_orders(
    config: &CashCarryConfig,
    targets: &[CarryLegTarget],
    current: &[(String, CarryPosition)],
) -> Vec<CarryOrder> {
    use std::collections::BTreeMap;
    let mut orders = Vec::new();
    let cur: BTreeMap<&str, &CarryPosition> =
        current.iter().map(|(s, p)| (s.as_str(), p)).collect();
    let tgt: BTreeMap<&str, &CarryLegTarget> =
        targets.iter().map(|t| (t.symbol.as_str(), t)).collect();
    let band = config.rebalance_band();

    // Symbols we should be in: open or re-hedge each leg toward target.
    for t in targets {
        let pos = cur.get(t.symbol.as_str());
        let (spot_have, perp_have) = pos
            .map(|p| (p.spot_base, p.perp_base))
            .unwrap_or((Decimal::ZERO, Decimal::ZERO));
        let tol = t.base_qty * band;
        // Spot leg → long to target.
        let spot_diff = t.base_qty - spot_have;
        if spot_diff.abs() > tol {
            orders.push(CarryOrder {
                symbol: t.symbol.clone(),
                leg: Leg::Spot,
                side: if spot_diff > Decimal::ZERO { Side::Buy } else { Side::Sell },
                base_qty: spot_diff.abs(),
            });
        }
        // Perp leg → short to target (perp_have is the short size held).
        let perp_diff = t.base_qty - perp_have;
        if perp_diff.abs() > tol {
            orders.push(CarryOrder {
                symbol: t.symbol.clone(),
                leg: Leg::Perp,
                // Growing the short = Sell more perp; shrinking = Buy to cover.
                side: if perp_diff > Decimal::ZERO { Side::Sell } else { Side::Buy },
                base_qty: perp_diff.abs(),
            });
        }
    }

    // Symbols we hold but are no longer targets: fully unwind both legs.
    for (sym, pos) in current {
        if tgt.contains_key(sym.as_str()) {
            continue;
        }
        if pos.spot_base > Decimal::ZERO {
            orders.push(CarryOrder {
                symbol: sym.clone(),
                leg: Leg::Spot,
                side: Side::Sell,
                base_qty: pos.spot_base,
            });
        }
        if pos.perp_base > Decimal::ZERO {
            orders.push(CarryOrder {
                symbol: sym.clone(),
                leg: Leg::Perp,
                side: Side::Buy, // buy to cover the short
                base_qty: pos.perp_base,
            });
        }
    }
    orders
}

/// Funding collected this settlement by holding `notional` short-perp at `rate`
/// (quote currency; negative when funding is negative = you paid). Used by the
/// simulation runner to accrue yield and by reporting.
pub fn funding_pnl(rate: Decimal, notional: Decimal) -> Decimal {
    rate * notional
}

/// Annualize a realized per-settlement carry return fraction (8h funding → 3/day).
pub fn annualize_8h(per_settlement_return: f64) -> f64 {
    per_settlement_return * 3.0 * 365.0
}

const MS_PER_8H: i64 = 8 * 3600 * 1000;

/// One held leg in the simulated carry book.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CarryLeg {
    pub symbol: String,
    /// Spot notional allocated to this leg (quote currency).
    pub notional: Decimal,
    /// Last known per-8h funding rate for this symbol (decimal).
    pub funding_rate: Decimal,
}

/// Persisted per-bot simulated carry state (valkey, mirroring `GridState`). Holds
/// the legs we're "in", the cumulative simulated funding collected, and the
/// clocks used to accrue pro-rata and to throttle rate refreshes.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CarryState {
    pub legs: Vec<CarryLeg>,
    /// Cumulative simulated funding collected (quote currency).
    pub accrued_pnl: Decimal,
    /// Last time funding was accrued (ms epoch).
    pub last_accrual_ms: i64,
    /// Last time funding rates / leg selection were refreshed (ms epoch).
    pub last_fetch_ms: i64,
    pub initialized: bool,
}

/// Select held legs from current funding rates (price-free; sized by notional).
/// Mirrors `select_and_size`'s gate/cap but returns notional legs for the sim
/// ledger — the sim accrual only needs notional and rate, not base quantities.
pub fn select_notional_legs(config: &CashCarryConfig, rates: &[(String, Decimal)]) -> Vec<CarryLeg> {
    let min_f = config.min_funding();
    let mut elig: Vec<&(String, Decimal)> = rates.iter().filter(|(_, r)| *r >= min_f).collect();
    elig.sort_by(|a, b| b.1.cmp(&a.1)); // highest funders first
    if let Some(cap) = config.max_symbols {
        elig.truncate(cap as usize);
    }
    let n = elig.len();
    if n == 0 || config.total_quote <= Decimal::ZERO {
        return Vec::new();
    }
    let per = config.total_quote / Decimal::from(n as u64);
    elig.into_iter()
        .map(|(s, r)| CarryLeg { symbol: s.clone(), notional: per, funding_rate: *r })
        .collect()
}

/// Accrue funding P&L pro-rata over the time since the last accrual, using each
/// leg's last-known per-8h rate. Funding settles every 8h; accruing continuously
/// keeps the simulated yield curve smooth. The first call only stamps the clock
/// (no elapsed time yet). Returns the increment added this call.
pub fn accrue(state: &mut CarryState, now_ms: i64) -> Decimal {
    if state.last_accrual_ms == 0 {
        state.last_accrual_ms = now_ms;
        return Decimal::ZERO;
    }
    let elapsed = (now_ms - state.last_accrual_ms).max(0);
    if elapsed == 0 {
        return Decimal::ZERO;
    }
    let frac = Decimal::from(elapsed) / Decimal::from(MS_PER_8H);
    let mut inc = Decimal::ZERO;
    for leg in &state.legs {
        inc += funding_pnl(leg.funding_rate, leg.notional) * frac;
    }
    state.accrued_pnl += inc;
    state.last_accrual_ms = now_ms;
    inc
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(x: f64) -> Decimal {
        Decimal::from_f64(x).unwrap()
    }
    fn cfg(min_f: f64, max: Option<u32>) -> CashCarryConfig {
        CashCarryConfig {
            symbols: vec![],
            total_quote: d(1000.0),
            min_funding_rate: Some(d(min_f)),
            max_symbols: max,
            perp_leverage: None,
            rebalance_threshold: None,
            quantity_scale: Some(4),
        }
    }

    #[test]
    fn selects_only_positive_funding_and_sizes_equally() {
        let f = vec![
            SymbolFunding { symbol: "BTCUSDT".into(), funding_rate: d(0.0002), price: d(100.0) },
            SymbolFunding { symbol: "ETHUSDT".into(), funding_rate: d(0.0001), price: d(50.0) },
            // Negative funding → excluded (would PAY to hold the hedge).
            SymbolFunding { symbol: "BNBUSDT".into(), funding_rate: d(-0.0003), price: d(20.0) },
        ];
        let t = select_and_size(&cfg(0.0, None), &f);
        assert_eq!(t.len(), 2); // BNB excluded
        // $1000 / 2 = $500 each. BTC: 5 base, ETH: 10 base.
        let btc = t.iter().find(|x| x.symbol == "BTCUSDT").unwrap();
        let eth = t.iter().find(|x| x.symbol == "ETHUSDT").unwrap();
        assert_eq!(btc.base_qty, d(5.0));
        assert_eq!(eth.base_qty, d(10.0));
    }

    #[test]
    fn min_funding_gate_excludes_low_funders() {
        let f = vec![
            SymbolFunding { symbol: "A".into(), funding_rate: d(0.00005), price: d(1.0) },
            SymbolFunding { symbol: "B".into(), funding_rate: d(0.0002), price: d(1.0) },
        ];
        // Gate at 1bp: only B clears.
        let t = select_and_size(&cfg(0.0001, None), &f);
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].symbol, "B");
    }

    #[test]
    fn max_symbols_keeps_highest_funders() {
        let f = vec![
            SymbolFunding { symbol: "LOW".into(), funding_rate: d(0.0001), price: d(1.0) },
            SymbolFunding { symbol: "HIGH".into(), funding_rate: d(0.0009), price: d(1.0) },
            SymbolFunding { symbol: "MID".into(), funding_rate: d(0.0005), price: d(1.0) },
        ];
        let t = select_and_size(&cfg(0.0, Some(2)), &f);
        assert_eq!(t.len(), 2);
        let syms: Vec<&str> = t.iter().map(|x| x.symbol.as_str()).collect();
        assert!(syms.contains(&"HIGH") && syms.contains(&"MID") && !syms.contains(&"LOW"));
    }

    #[test]
    fn rebalance_opens_both_legs_from_flat() {
        let cfg = cfg(0.0, None);
        let targets = vec![CarryLegTarget { symbol: "BTCUSDT".into(), base_qty: d(5.0), notional: d(500.0) }];
        let orders = rebalance_orders(&cfg, &targets, &[]);
        assert_eq!(orders.len(), 2);
        let spot = orders.iter().find(|o| o.leg == Leg::Spot).unwrap();
        let perp = orders.iter().find(|o| o.leg == Leg::Perp).unwrap();
        assert_eq!(spot.side, Side::Buy);
        assert_eq!(perp.side, Side::Sell); // open the short hedge
        assert_eq!(spot.base_qty, d(5.0));
        assert_eq!(perp.base_qty, d(5.0));
    }

    #[test]
    fn rebalance_noop_when_within_band() {
        let cfg = cfg(0.0, None);
        let targets = vec![CarryLegTarget { symbol: "BTCUSDT".into(), base_qty: d(5.0), notional: d(500.0) }];
        // Holding 4.95 / 5.02 vs target 5.0, band 5% (tol 0.25) → no orders.
        let current = vec![(
            "BTCUSDT".to_string(),
            CarryPosition { spot_base: d(4.95), perp_base: d(5.02) },
        )];
        assert!(rebalance_orders(&cfg, &targets, &current).is_empty());
    }

    #[test]
    fn rebalance_unwinds_dropped_symbol() {
        let cfg = cfg(0.0, None);
        // No targets, but we still hold ETH → close both legs.
        let current = vec![(
            "ETHUSDT".to_string(),
            CarryPosition { spot_base: d(10.0), perp_base: d(10.0) },
        )];
        let orders = rebalance_orders(&cfg, &[], &current);
        assert_eq!(orders.len(), 2);
        let spot = orders.iter().find(|o| o.leg == Leg::Spot).unwrap();
        let perp = orders.iter().find(|o| o.leg == Leg::Perp).unwrap();
        assert_eq!(spot.side, Side::Sell); // sell spot
        assert_eq!(perp.side, Side::Buy); // buy to cover short
    }

    #[test]
    fn funding_pnl_signs() {
        assert_eq!(funding_pnl(d(0.0001), d(1000.0)), d(0.1)); // collect
        assert_eq!(funding_pnl(d(-0.0002), d(1000.0)), d(-0.2)); // pay
    }

    #[test]
    fn select_notional_legs_gates_and_sizes() {
        let rates = vec![
            ("BTCUSDT".to_string(), d(0.0002)),
            ("ETHUSDT".to_string(), d(0.0001)),
            ("BNBUSDT".to_string(), d(-0.0001)), // negative → excluded
        ];
        let legs = select_notional_legs(&cfg(0.0, None), &rates);
        assert_eq!(legs.len(), 2);
        // $1000 / 2 = $500 notional each.
        assert!(legs.iter().all(|l| l.notional == d(500.0)));
    }

    #[test]
    fn accrue_is_prorata_over_8h_and_first_call_stamps() {
        let mut s = CarryState::default();
        s.legs = vec![CarryLeg { symbol: "BTCUSDT".into(), notional: d(1000.0), funding_rate: d(0.0001) }];
        // First call: just stamps the clock, no accrual.
        let t0 = 1_000_000_000_000i64;
        assert_eq!(accrue(&mut s, t0), Decimal::ZERO);
        assert_eq!(s.accrued_pnl, Decimal::ZERO);
        // +8h later: full settlement → rate*notional = 0.0001*1000 = 0.1.
        let inc = accrue(&mut s, t0 + MS_PER_8H);
        assert_eq!(inc, d(0.1));
        assert_eq!(s.accrued_pnl, d(0.1));
        // +4h more: half a settlement → 0.05.
        let inc2 = accrue(&mut s, t0 + MS_PER_8H + MS_PER_8H / 2);
        assert_eq!(inc2, d(0.05));
        assert_eq!(s.accrued_pnl, d(0.15));
    }

    #[test]
    fn accrue_can_go_negative_when_funding_flips() {
        let mut s = CarryState::default();
        s.legs = vec![CarryLeg { symbol: "X".into(), notional: d(1000.0), funding_rate: d(-0.0002) }];
        let t0 = 2_000_000_000_000i64;
        accrue(&mut s, t0); // stamp
        let inc = accrue(&mut s, t0 + MS_PER_8H); // -0.0002 * 1000 = -0.2
        assert_eq!(inc, d(-0.2));
        assert_eq!(s.accrued_pnl, d(-0.2));
    }
}
