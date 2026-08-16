// Bar-driven market making.
//
// Like `grid.rs`, the pure logic in this module is deterministic and
// side-effect-free — it answers "given a config, a reference (mid) price, and
// the current inventory, what quotes should be resting?" so it can be
// unit-tested without a broker. The async runner (`process_market_making_for_bot`)
// lives in `engine.rs` and translates these decisions into broker calls,
// reusing the same resting-limit-order execution path grid uses
// (`place_limit_order_for_bot` / `get_order_status_for_bot` / `cancel_order_for_bot`).
//
// Strategy: symmetric layered quoting around a skewed mid.
//   - Each bar we take the just-closed price as the reference mid.
//   - We place `levels` BUY limits below and `levels` SELL limits above the mid,
//     the innermost quote `half_spread_bps` from mid and each successive layer a
//     further `level_spacing_bps` out.
//   - Inventory skew: as the net position grows long, the effective mid is
//     shifted DOWN so asks get more aggressive (likelier to fill) and bids less
//     so — pushing inventory back toward flat. Symmetric when short.
//   - Inventory cap: once net long inventory reaches `max_inventory_base` we stop
//     quoting bids; once net short reaches it we stop quoting asks. This bounds
//     accumulation the way grid's ladder does.
//   - Re-quote (cancel-replace) only when the mid has drifted more than
//     `refresh_bps` since the last quote, or a side has no live orders left, or
//     we've never quoted. Between re-quotes the runner just polls for fills.
//   - If the mid breaches `stop_lower`/`stop_upper`: cancel all and halt.
//
// This is a *bar-driven* maker: it refreshes on each closed kline, not on every
// book/trade tick, matching the engine's kline-close cadence. It is not a
// low-latency HFT maker and does not model queue position — the honest framing
// is "provide two-sided liquidity around the last close, managing inventory."

use rust_decimal::{prelude::FromPrimitive, prelude::ToPrimitive, Decimal};
use serde::{Deserialize, Serialize};

/// Basis-points denominator (1 bp = 1/10_000).
fn bps(v: Decimal) -> Decimal {
    v / Decimal::from(10_000)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketMakingConfig {
    /// Distance from the (skewed) mid to the innermost quote on each side, in
    /// basis points. The round-trip capture between a filled bid and the paired
    /// ask is ~`2 * half_spread_bps` minus fees, so this must clear the venue's
    /// maker fee twice to be profitable.
    pub half_spread_bps: Decimal,
    /// Number of quote layers per side (>= 1).
    pub levels: u32,
    /// Additional distance between consecutive layers, in basis points. Layer
    /// `k` (0-indexed) sits at `half_spread_bps + k * level_spacing_bps` from mid.
    #[serde(default)]
    pub level_spacing_bps: Decimal,
    /// Base-asset quantity per quote order.
    pub order_size_base: Decimal,
    /// Hard cap on |net inventory| in base units. At `+cap` we stop quoting bids;
    /// at `-cap` we stop quoting asks. Must be > 0.
    pub max_inventory_base: Decimal,
    /// Inventory skew: how many basis points to shift the mid per unit of base
    /// inventory, as a fraction of `max_inventory_base`. At full long inventory
    /// (`+max_inventory_base`) the mid is shifted down by
    /// `inventory_skew_bps` bps; at full short, up by the same. `0` disables skew.
    #[serde(default)]
    pub inventory_skew_bps: Decimal,
    /// Re-quote (cancel-replace the ladder) once the mid has moved more than this
    /// many basis points since the quotes were last placed. Smaller = tighter
    /// tracking but more churn/fees. Must be > 0.
    pub refresh_bps: Decimal,
    /// Halt and cancel all if the mid falls strictly below this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_lower: Option<Decimal>,
    /// Halt and cancel all if the mid rises strictly above this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_upper: Option<Decimal>,
    /// Decimal places of the venue's price tick (PRICE_FILTER). See grid's
    /// `price_scale` — quote prices are snapped to this before placing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_scale: Option<u32>,
    /// Decimal places of the venue's quantity step (LOT_SIZE). See grid's
    /// `quantity_scale` — order quantities are rounded down to this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_scale: Option<u32>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MmSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MmOrderStatus {
    Pending,
    Open,
    Filled,
    Canceled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmQuote {
    pub side: MmSide,
    /// 0-indexed layer, innermost = 0.
    pub level: u32,
    pub price: Decimal,
    pub quantity: Decimal,
    pub broker_order_id: Option<String>,
    pub status: MmOrderStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketMakingState {
    pub initialized: bool,
    pub halted: bool,
    /// Signed net base inventory (long > 0, short < 0).
    pub inventory_base: Decimal,
    /// Weighted-average entry price of the current open inventory (undefined /
    /// zero when flat).
    pub avg_entry_price: Decimal,
    /// Realized quote-currency PnL from round-trips, GROSS of fees (fees are
    /// captured per-fill in `fees_quote_paid` and on the trading_history rows).
    /// Surface [`MarketMakingState::net_realized_quote_pnl`], not this, to users:
    /// a bar-driven maker's spread capture is small and easily erased by fees +
    /// adverse selection, so the gross figure reads misleadingly positive.
    pub realized_quote_pnl: Decimal,
    /// Cumulative quote-currency fees (execution + network) paid across all
    /// fills. Subtracted from `realized_quote_pnl` to get the honest net.
    #[serde(default)]
    pub fees_quote_paid: Decimal,
    /// The mid used the last time quotes were (re)placed. Drift past
    /// `refresh_bps` from this triggers a re-quote.
    pub last_quote_mid: Decimal,
    /// Currently tracked quotes (across their lifecycle).
    pub quotes: Vec<MmQuote>,
}

impl MarketMakingState {
    /// Realized quote-currency PnL NET of the fees paid so far — the honest
    /// number to surface. A bar-driven maker captures only a thin spread, which
    /// fees and adverse selection erode, so this is often below the gross
    /// `realized_quote_pnl` (and frequently negative in trending regimes).
    pub fn net_realized_quote_pnl(&self) -> Decimal {
        self.realized_quote_pnl - self.fees_quote_paid
    }
}

/// A single desired resting quote produced by [`desired_quotes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesiredQuote {
    pub side: MmSide,
    pub level: u32,
    pub price: Decimal,
    pub quantity: Decimal,
}

/// Action the runner should act on. Pure types — no broker calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MmAction {
    PlaceLimit {
        side: MmSide,
        level: u32,
        price: Decimal,
        quantity: Decimal,
    },
    /// Cancel a specific resting order by its broker id.
    Cancel { broker_order_id: String },
    CancelAll,
}

/// Compute the skewed mid: shift the reference price against the inventory so the
/// side that reduces inventory quotes more aggressively. Long inventory shifts
/// the mid down (asks closer, bids further); short shifts it up.
pub fn skewed_mid(cfg: &MarketMakingConfig, mid: Decimal, inventory: Decimal) -> Decimal {
    if cfg.inventory_skew_bps <= Decimal::ZERO || cfg.max_inventory_base <= Decimal::ZERO {
        return mid;
    }
    // Fraction of the cap currently held, clamped to [-1, 1].
    let frac = (inventory / cfg.max_inventory_base)
        .max(Decimal::from(-1))
        .min(Decimal::ONE);
    let shift = bps(cfg.inventory_skew_bps) * frac;
    mid - mid * shift
}

/// The ladder of quotes we want resting right now, given the reference mid and
/// current inventory. Bids are suppressed at/above the long cap; asks at/below
/// the short cap.
pub fn desired_quotes(
    cfg: &MarketMakingConfig,
    mid: Decimal,
    inventory: Decimal,
) -> Vec<DesiredQuote> {
    if mid <= Decimal::ZERO || cfg.levels == 0 || cfg.order_size_base <= Decimal::ZERO {
        return Vec::new();
    }
    let ref_mid = skewed_mid(cfg, mid, inventory);
    let quote_bids = inventory < cfg.max_inventory_base;
    let quote_asks = inventory > -cfg.max_inventory_base;

    let mut out = Vec::with_capacity(cfg.levels as usize * 2);
    for k in 0..cfg.levels {
        let offset_bps = cfg.half_spread_bps + Decimal::from(k) * cfg.level_spacing_bps;
        let offset = bps(offset_bps);
        if quote_bids {
            let price = ref_mid - ref_mid * offset;
            if price > Decimal::ZERO {
                out.push(DesiredQuote {
                    side: MmSide::Buy,
                    level: k,
                    price,
                    quantity: cfg.order_size_base,
                });
            }
        }
        if quote_asks {
            let price = ref_mid + ref_mid * offset;
            out.push(DesiredQuote {
                side: MmSide::Sell,
                level: k,
                price,
                quantity: cfg.order_size_base,
            });
        }
    }
    out
}

/// Whether the ladder should be re-placed this bar: never quoted before, mid
/// drifted past `refresh_bps`, or there are no live (Open/Pending) orders left
/// (e.g. everything filled or was canceled).
pub fn needs_requote(state: &MarketMakingState, cfg: &MarketMakingConfig, mid: Decimal) -> bool {
    if !state.initialized {
        return true;
    }
    let live = state
        .quotes
        .iter()
        .any(|q| matches!(q.status, MmOrderStatus::Open | MmOrderStatus::Pending));
    if !live {
        return true;
    }
    if state.last_quote_mid <= Decimal::ZERO {
        return true;
    }
    let drift = ((mid - state.last_quote_mid) / state.last_quote_mid).abs();
    drift > bps(cfg.refresh_bps)
}

/// Returns `Some(CancelAll)` if the mid has breached a configured stop bound.
pub fn check_stops(
    state: &MarketMakingState,
    cfg: &MarketMakingConfig,
    mid: Decimal,
) -> Option<MmAction> {
    if state.halted {
        return None;
    }
    if let Some(lo) = cfg.stop_lower {
        if mid < lo {
            return Some(MmAction::CancelAll);
        }
    }
    if let Some(hi) = cfg.stop_upper {
        if mid > hi {
            return Some(MmAction::CancelAll);
        }
    }
    None
}

/// Produce the cancel/place actions that move the currently-tracked live orders
/// to the desired ladder. Marks superseded live orders `Canceled` and pushes the
/// new desired quotes as `Pending` onto `state.quotes`, so the caller can persist
/// state before hitting the broker (mirroring grid's `bootstrap`).
///
/// This is a full cancel-replace: every live order is canceled and the fresh
/// ladder placed. Bar cadence makes that cheap enough and keeps the reconcile
/// logic trivially correct (no partial-diff edge cases).
pub fn requote(
    state: &mut MarketMakingState,
    cfg: &MarketMakingConfig,
    mid: Decimal,
) -> Vec<MmAction> {
    let desired = desired_quotes(cfg, mid, state.inventory_base);
    let mut actions = Vec::new();

    // Cancel every live order.
    for q in state.quotes.iter_mut() {
        if matches!(q.status, MmOrderStatus::Open | MmOrderStatus::Pending) {
            if let Some(id) = q.broker_order_id.clone() {
                actions.push(MmAction::Cancel { broker_order_id: id });
            }
            q.status = MmOrderStatus::Canceled;
        }
    }

    // Every prior quote is now terminal: live ones were just canceled above, and
    // any fills were already folded into inventory/PnL by the runner's poll
    // before requote runs. Drop them all so the tracked vec holds only the fresh
    // ladder placed below.
    state.quotes.clear();

    for d in desired {
        state.quotes.push(MmQuote {
            side: d.side,
            level: d.level,
            price: d.price,
            quantity: d.quantity,
            broker_order_id: None,
            status: MmOrderStatus::Pending,
        });
        actions.push(MmAction::PlaceLimit {
            side: d.side,
            level: d.level,
            price: d.price,
            quantity: d.quantity,
        });
    }

    state.initialized = true;
    state.last_quote_mid = mid;
    actions
}

/// Fold a fill into inventory and realized PnL using weighted-average-cost
/// accounting. `side`/`quantity`/`price` describe the executed order.
///
/// - A buy that extends a long (or opens from flat) updates the average cost.
/// - A buy that reduces a short realizes `(avg - price) * closed` and, if it
///   overshoots, flips the remainder to long at `price`.
/// - Sells are symmetric.
pub fn apply_fill(
    state: &mut MarketMakingState,
    side: MmSide,
    quantity: Decimal,
    price: Decimal,
) {
    if quantity <= Decimal::ZERO {
        return;
    }
    let inv = state.inventory_base;
    let signed = match side {
        MmSide::Buy => quantity,
        MmSide::Sell => -quantity,
    };

    // Same direction as (or from flat) current inventory → grow position,
    // update weighted-average cost.
    let extends = inv == Decimal::ZERO
        || (inv > Decimal::ZERO && signed > Decimal::ZERO)
        || (inv < Decimal::ZERO && signed < Decimal::ZERO);

    if extends {
        let new_inv = inv + signed;
        let prev_abs = inv.abs();
        let add_abs = quantity;
        let denom = prev_abs + add_abs;
        if denom > Decimal::ZERO {
            state.avg_entry_price =
                (state.avg_entry_price * prev_abs + price * add_abs) / denom;
        } else {
            state.avg_entry_price = price;
        }
        state.inventory_base = new_inv;
        return;
    }

    // Opposite direction → close against the average, realizing PnL on the
    // portion that reduces the existing position.
    let closing = quantity.min(inv.abs());
    let realized = match side {
        // Buying to cover a short: profit when we bought back cheaper than sold.
        MmSide::Buy => (state.avg_entry_price - price) * closing,
        // Selling to reduce a long: profit when we sold above cost.
        MmSide::Sell => (price - state.avg_entry_price) * closing,
    };
    state.realized_quote_pnl += realized;

    let new_inv = inv + signed;
    state.inventory_base = new_inv;
    if new_inv == Decimal::ZERO {
        state.avg_entry_price = Decimal::ZERO;
    } else if (inv > Decimal::ZERO) != (new_inv > Decimal::ZERO) {
        // Overshot through flat and flipped — the remainder opens at `price`.
        state.avg_entry_price = price;
    }
    // else: partially reduced, avg cost of the remaining position is unchanged.
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> MarketMakingConfig {
        MarketMakingConfig {
            half_spread_bps: Decimal::from(10), // 10 bps
            levels: 2,
            level_spacing_bps: Decimal::from(5),
            order_size_base: Decimal::from(1),
            max_inventory_base: Decimal::from(5),
            inventory_skew_bps: Decimal::ZERO,
            refresh_bps: Decimal::from(20),
            stop_lower: None,
            stop_upper: None,
            price_scale: None,
            quantity_scale: None,
        }
    }

    #[test]
    fn desired_quotes_are_symmetric_when_flat_and_no_skew() {
        let q = desired_quotes(&cfg(), Decimal::from(100), Decimal::ZERO);
        // 2 levels × 2 sides = 4 quotes.
        assert_eq!(q.len(), 4);
        let bids: Vec<_> = q.iter().filter(|x| x.side == MmSide::Buy).collect();
        let asks: Vec<_> = q.iter().filter(|x| x.side == MmSide::Sell).collect();
        assert_eq!(bids.len(), 2);
        assert_eq!(asks.len(), 2);
        // Innermost bid at 100 - 10bps = 99.9, ask at 100.1.
        let inner_bid = bids.iter().find(|b| b.level == 0).unwrap();
        let inner_ask = asks.iter().find(|a| a.level == 0).unwrap();
        assert_eq!(inner_bid.price, Decimal::new(999, 1));
        assert_eq!(inner_ask.price, Decimal::new(1001, 1));
        // Outer layer is a further 5 bps out: bid 100 - 15bps = 99.85.
        let outer_bid = bids.iter().find(|b| b.level == 1).unwrap();
        assert_eq!(outer_bid.price, Decimal::new(9985, 2));
    }

    #[test]
    fn long_cap_suppresses_bids() {
        let q = desired_quotes(&cfg(), Decimal::from(100), Decimal::from(5));
        assert!(q.iter().all(|x| x.side == MmSide::Sell));
    }

    #[test]
    fn short_cap_suppresses_asks() {
        let q = desired_quotes(&cfg(), Decimal::from(100), Decimal::from(-5));
        assert!(q.iter().all(|x| x.side == MmSide::Buy));
    }

    #[test]
    fn skew_shifts_mid_against_inventory() {
        let mut c = cfg();
        c.inventory_skew_bps = Decimal::from(20); // 20 bps at full inventory
        // Half long (2.5 / 5) → shift down 10 bps → mid 99.9.
        let m = skewed_mid(&c, Decimal::from(100), Decimal::new(25, 1));
        assert_eq!(m, Decimal::new(999, 1));
        // Full short → shift up 20 bps → 100.2.
        let m2 = skewed_mid(&c, Decimal::from(100), Decimal::from(-5));
        assert_eq!(m2, Decimal::new(1002, 1));
    }

    #[test]
    fn needs_requote_true_when_uninitialized() {
        let s = MarketMakingState::default();
        assert!(needs_requote(&s, &cfg(), Decimal::from(100)));
    }

    #[test]
    fn needs_requote_on_drift_only() {
        let mut s = MarketMakingState::default();
        let acts = requote(&mut s, &cfg(), Decimal::from(100));
        assert!(!acts.is_empty());
        assert!(s.initialized);
        // Mark one order Open so `live` is true.
        s.quotes[0].status = MmOrderStatus::Open;
        // 10 bps drift < 20 bps refresh → no requote.
        assert!(!needs_requote(&s, &cfg(), Decimal::new(1001, 1)));
        // 30 bps drift > refresh → requote.
        assert!(needs_requote(&s, &cfg(), Decimal::new(1003, 1)));
    }

    #[test]
    fn needs_requote_when_no_live_orders() {
        let mut s = MarketMakingState::default();
        requote(&mut s, &cfg(), Decimal::from(100));
        for q in s.quotes.iter_mut() {
            q.status = MmOrderStatus::Filled;
        }
        assert!(needs_requote(&s, &cfg(), Decimal::from(100)));
    }

    #[test]
    fn requote_cancels_live_then_places_fresh() {
        let mut s = MarketMakingState::default();
        let first = requote(&mut s, &cfg(), Decimal::from(100));
        assert_eq!(first.iter().filter(|a| matches!(a, MmAction::PlaceLimit { .. })).count(), 4);
        // Give them broker ids and mark Open.
        for (i, q) in s.quotes.iter_mut().enumerate() {
            q.broker_order_id = Some(format!("id-{i}"));
            q.status = MmOrderStatus::Open;
        }
        let second = requote(&mut s, &cfg(), Decimal::from(101));
        let cancels = second
            .iter()
            .filter(|a| matches!(a, MmAction::Cancel { .. }))
            .count();
        let places = second
            .iter()
            .filter(|a| matches!(a, MmAction::PlaceLimit { .. }))
            .count();
        assert_eq!(cancels, 4);
        assert_eq!(places, 4);
        // Tracked vec now holds only the fresh pending ladder.
        assert_eq!(s.quotes.len(), 4);
        assert!(s.quotes.iter().all(|q| q.status == MmOrderStatus::Pending));
    }

    #[test]
    fn apply_fill_builds_and_realizes_long() {
        let mut s = MarketMakingState::default();
        // Buy 1 @ 100 → long 1, avg 100.
        apply_fill(&mut s, MmSide::Buy, Decimal::from(1), Decimal::from(100));
        assert_eq!(s.inventory_base, Decimal::from(1));
        assert_eq!(s.avg_entry_price, Decimal::from(100));
        // Buy 1 @ 102 → long 2, avg 101.
        apply_fill(&mut s, MmSide::Buy, Decimal::from(1), Decimal::from(102));
        assert_eq!(s.inventory_base, Decimal::from(2));
        assert_eq!(s.avg_entry_price, Decimal::from(101));
        // Sell 1 @ 105 → realize (105 - 101) * 1 = 4; long 1 remaining.
        apply_fill(&mut s, MmSide::Sell, Decimal::from(1), Decimal::from(105));
        assert_eq!(s.inventory_base, Decimal::from(1));
        assert_eq!(s.realized_quote_pnl, Decimal::from(4));
        assert_eq!(s.avg_entry_price, Decimal::from(101));
    }

    #[test]
    fn apply_fill_flip_through_flat() {
        let mut s = MarketMakingState::default();
        apply_fill(&mut s, MmSide::Buy, Decimal::from(1), Decimal::from(100)); // long 1 @100
        // Sell 3 @ 110 → close 1 (realize (110-100)*1 = 10), flip to short 2 @110.
        apply_fill(&mut s, MmSide::Sell, Decimal::from(3), Decimal::from(110));
        assert_eq!(s.inventory_base, Decimal::from(-2));
        assert_eq!(s.realized_quote_pnl, Decimal::from(10));
        assert_eq!(s.avg_entry_price, Decimal::from(110));
    }

    // ── End-to-end simulation ───────────────────────────────────────────────
    //
    // Drives the *same* decision sequence the engine runner uses
    // (`process_market_making_for_bot`) against the pure functions, with a toy
    // broker fill model, so we can watch the maker actually quote, fill, manage
    // inventory, realize PnL, and stop out over a price path — no Cassandra /
    // Valkey / broker needed.

    /// Toy fill model: a resting BUY at price `b` fills when the bar price trades
    /// down to it (`price <= b`); a resting SELL at `a` fills when the bar trades
    /// up to it (`price >= a`). Mirrors a marketable-at-touch assumption.
    fn step(state: &mut MarketMakingState, cfg: &MarketMakingConfig, price: Decimal) {
        // 1. Stops (runner: check_stops → cancel all + halt).
        if let Some(MmAction::CancelAll) = check_stops(state, cfg, price) {
            for q in state.quotes.iter_mut() {
                if matches!(q.status, MmOrderStatus::Open | MmOrderStatus::Pending) {
                    q.status = MmOrderStatus::Canceled;
                }
            }
            state.halted = true;
            return;
        }

        // 2. Poll fills (runner: poll_and_record_mm_fills → apply_fill).
        let open: Vec<usize> = state
            .quotes
            .iter()
            .enumerate()
            .filter(|(_, q)| q.status == MmOrderStatus::Open)
            .map(|(i, _)| i)
            .collect();
        for idx in open {
            let (side, qprice, qty) =
                (state.quotes[idx].side, state.quotes[idx].price, state.quotes[idx].quantity);
            let crossed = match side {
                MmSide::Buy => price <= qprice,
                MmSide::Sell => price >= qprice,
            };
            if crossed {
                state.quotes[idx].status = MmOrderStatus::Filled;
                apply_fill(state, side, qty, qprice);
            }
        }

        // 3. Re-quote on drift / empty book (runner: needs_requote → requote →
        //    apply_mm_actions marks placed orders Open with a broker id).
        if needs_requote(state, cfg, price) {
            let actions = requote(state, cfg, price);
            for a in &actions {
                if let MmAction::PlaceLimit { side, level, .. } = a {
                    if let Some(q) = state.quotes.iter_mut().find(|q| {
                        q.side == *side && q.level == *level && q.status == MmOrderStatus::Pending
                    }) {
                        q.broker_order_id = Some(format!("sim-{side:?}-{level}"));
                        q.status = MmOrderStatus::Open;
                    }
                }
            }
        }
    }

    fn sim_cfg() -> MarketMakingConfig {
        MarketMakingConfig {
            half_spread_bps: Decimal::from(20), // 20 bps each side
            levels: 1,
            level_spacing_bps: Decimal::ZERO,
            order_size_base: Decimal::from(1),
            max_inventory_base: Decimal::from(3),
            inventory_skew_bps: Decimal::from(10),
            refresh_bps: Decimal::from(50), // don't re-center on small wiggles
            stop_lower: None,
            stop_upper: None,
            price_scale: None,
            quantity_scale: None,
        }
    }

    #[test]
    fn sim_captures_the_spread_on_a_round_trip() {
        // The core maker economics: buy the dip on the resting bid, sell the pop
        // on the resting ask that stayed anchored, and bank the spread. Half-
        // spread is 20 bps each side, so a 1-unit round trip on a 100 mid nets
        // (100.2 − 99.8) × 1 = 0.4 realized, ending flat.
        let cfg = sim_cfg();
        let mut s = MarketMakingState::default();
        // Establish the ladder at mid 100 → bid 99.8, ask 100.2.
        step(&mut s, &cfg, Decimal::from(100));
        assert!(s.initialized);
        assert_eq!(
            s.quotes.iter().filter(|q| q.status == MmOrderStatus::Open).count(),
            2
        );

        // Dip to the bid: it fills, we're long 1 @ 99.8. The ask stays anchored
        // (drift 20 bps < 50 bps refresh), which is exactly what lets the round
        // trip complete on the bounce.
        step(&mut s, &cfg, Decimal::new(998, 1)); // 99.8
        assert_eq!(s.inventory_base, Decimal::from(1));
        assert_eq!(s.avg_entry_price, Decimal::new(998, 1));

        // Pop to the ask: it fills, we sell 1 @ 100.2 and realize the spread.
        step(&mut s, &cfg, Decimal::new(1002, 1)); // 100.2
        assert_eq!(s.inventory_base, Decimal::ZERO, "round trip should end flat");
        assert_eq!(
            s.realized_quote_pnl,
            Decimal::new(4, 1), // 0.4
            "should bank the full 40 bps round-trip spread"
        );
    }

    #[test]
    fn sim_trending_market_runs_the_maker_over_honestly() {
        // Honest negative case: in a steady uptrend the maker's asks get lifted
        // as price climbs, leaving it repeatedly short into strength — a maker
        // loses in a trend. We don't assert a profit here (that would misrepresent
        // the strategy); we assert it stays within its inventory cap and keeps
        // functioning rather than blowing up.
        let cfg = sim_cfg();
        let mut s = MarketMakingState::default();
        let mut px = Decimal::from(100);
        let up = Decimal::new(1003, 3); // +0.3%/bar
        for _ in 0..40 {
            step(&mut s, &cfg, px);
            px *= up;
            assert!(
                s.inventory_base.abs() <= cfg.max_inventory_base,
                "inventory {} must stay within cap {}",
                s.inventory_base,
                cfg.max_inventory_base
            );
        }
    }

    #[test]
    fn sim_bounds_inventory_when_price_only_falls() {
        // A one-way grind DOWN: every bar prints a new low, so only bids ever fill
        // and inventory accumulates. The cap must stop it at max_inventory_base
        // (bids are suppressed once long enough), never running away.
        let cfg = sim_cfg();
        let mut s = MarketMakingState::default();
        let mut px = Decimal::from(100);
        let dn = Decimal::new(997, 3); // −0.3% per bar
        for _ in 0..40 {
            step(&mut s, &cfg, px);
            px *= dn;
        }
        assert!(
            s.inventory_base <= cfg.max_inventory_base,
            "inventory {} exceeded cap {}",
            s.inventory_base,
            cfg.max_inventory_base
        );
        assert!(s.inventory_base > Decimal::ZERO, "should have accumulated some long");
    }

    #[test]
    fn sim_stops_out_and_halts_on_breach() {
        let mut cfg = sim_cfg();
        cfg.stop_lower = Some(Decimal::from(95));
        let mut s = MarketMakingState::default();
        step(&mut s, &cfg, Decimal::from(100));
        assert!(!s.halted);
        // Gap straight through the stop.
        step(&mut s, &cfg, Decimal::from(94));
        assert!(s.halted, "breaching stop_lower must halt");
        assert!(
            s.quotes.iter().all(|q| q.status != MmOrderStatus::Open),
            "all resting quotes must be canceled on halt"
        );
    }

    #[test]
    fn stops_trigger_cancel_all() {
        let mut c = cfg();
        c.stop_lower = Some(Decimal::from(90));
        c.stop_upper = Some(Decimal::from(110));
        let s = MarketMakingState::default();
        assert_eq!(check_stops(&s, &c, Decimal::from(100)), None);
        assert_eq!(check_stops(&s, &c, Decimal::from(89)), Some(MmAction::CancelAll));
        assert_eq!(check_stops(&s, &c, Decimal::from(111)), Some(MmAction::CancelAll));
    }
}
