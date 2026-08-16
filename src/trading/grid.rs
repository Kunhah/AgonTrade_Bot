// Spot grid trading.
//
// The pure logic in this module is deterministic and side-effect-free — it answers
// "given a config and a state, what orders should be placed/canceled next?" so it can be
// unit-tested without a broker. The async runner (`process_grid_for_bot`) lives in
// `engine.rs` and translates these decisions into broker calls.
//
// Strategy: single-sided bootstrap.
//   - On init: place a BUY limit order at every grid level at or below the current price.
//   - When a buy fills at level i: place a SELL limit at level i+1 with the same base quantity.
//   - When a sell fills at level i: place a BUY limit at level i-1 with quote/price quantity.
//   - If price breaches `stop_lower` or `stop_upper`: cancel all and halt.
//
// This model is capital-safe (sells are only ever placed against base actually held) and
// avoids the prepurchase-base problem common to two-sided bootstraps.

use rust_decimal::{prelude::FromPrimitive, prelude::ToPrimitive, Decimal};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum GridSpacing {
    #[default]
    Arithmetic,
    Geometric,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GridConfig {
    pub lower_price: Decimal,
    pub upper_price: Decimal,
    /// Number of grid lines (>= 2). The spacing between adjacent lines is one grid step.
    pub grid_count: u32,
    /// Total quote currency the bot may allocate across all buy orders.
    pub total_quote: Decimal,
    #[serde(default)]
    pub spacing: GridSpacing,
    /// Halt and cancel all if last price falls strictly below this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_lower: Option<Decimal>,
    /// Halt and cancel all if last price rises strictly above this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_upper: Option<Decimal>,
    /// Decimal places of the venue's price tick (e.g. Binance BTC/USDT = 2).
    /// When set, level prices are snapped to this scale before placing orders
    /// so they satisfy the venue's PRICE_FILTER. If unset, the engine leaves
    /// prices as-computed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_scale: Option<u32>,
    /// Decimal places of the venue's quantity step (LOT_SIZE filter, e.g.
    /// Binance BTC/USDT = 5). When set, order quantities are rounded down to
    /// this scale so `qty % stepSize == 0` and `rust_decimal`'s default
    /// scale=28 never trips Binance's -1100/-1013 filters. If unset, qty is
    /// passed through unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_scale: Option<u32>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GridSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GridOrderStatus {
    Pending,
    Open,
    Filled,
    Canceled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GridOrder {
    pub level_index: usize,
    pub price: Decimal,
    pub side: GridSide,
    pub quantity: Decimal,
    pub broker_order_id: Option<String>,
    pub status: GridOrderStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GridState {
    pub initialized: bool,
    pub halted: bool,
    pub levels: Vec<Decimal>,
    pub orders: Vec<GridOrder>,
    pub realized_quote_pnl: Decimal,
}

/// Decision the runner should act on. Pure types — no broker calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GridAction {
    PlaceLimit {
        level_index: usize,
        side: GridSide,
        price: Decimal,
        quantity: Decimal,
    },
    CancelAll,
}

pub fn compute_levels(cfg: &GridConfig) -> Vec<Decimal> {
    if cfg.grid_count < 2 || cfg.upper_price <= cfg.lower_price {
        return Vec::new();
    }
    let n = cfg.grid_count;
    match cfg.spacing {
        GridSpacing::Arithmetic => {
            let step = (cfg.upper_price - cfg.lower_price) / Decimal::from(n - 1);
            (0..n)
                .map(|i| cfg.lower_price + step * Decimal::from(i))
                .collect()
        }
        GridSpacing::Geometric => {
            let lower = cfg.lower_price.to_f64().unwrap_or(0.0);
            let upper = cfg.upper_price.to_f64().unwrap_or(0.0);
            if lower <= 0.0 || upper <= lower {
                return Vec::new();
            }
            let exponent = 1.0 / ((n - 1) as f64);
            let ratio = (upper / lower).powf(exponent);
            (0..n)
                .map(|i| {
                    let v = lower * ratio.powi(i as i32);
                    Decimal::from_f64(v).unwrap_or(cfg.lower_price)
                })
                .collect()
        }
    }
}

/// Per-buy-order quote allocation. Buys are spread evenly across levels below current price.
fn per_buy_quote(cfg: &GridConfig, levels_len: usize) -> Decimal {
    let denom = if levels_len == 0 { 1 } else { levels_len };
    cfg.total_quote / Decimal::from(denom as u32)
}

/// Compute the actions needed to bootstrap a fresh grid given the current price.
/// Mutates `state.levels` and `state.orders` (status `Pending`) so the caller can persist
/// before placing orders.
pub fn bootstrap(state: &mut GridState, cfg: &GridConfig, current_price: Decimal) -> Vec<GridAction> {
    let levels = compute_levels(cfg);
    if levels.is_empty() {
        return Vec::new();
    }
    state.levels = levels.clone();
    state.initialized = true;
    state.orders.clear();

    // BUY at every level at-or-below current price (>=2 buys means we have ladder support).
    let buy_indices: Vec<usize> = levels
        .iter()
        .enumerate()
        .filter(|(_, p)| **p <= current_price)
        .map(|(i, _)| i)
        .collect();
    if buy_indices.is_empty() {
        return Vec::new();
    }
    let per_quote = per_buy_quote(cfg, buy_indices.len());

    let mut actions = Vec::with_capacity(buy_indices.len());
    for i in buy_indices {
        let price = levels[i];
        if price <= Decimal::ZERO {
            continue;
        }
        let quantity = per_quote / price;
        state.orders.push(GridOrder {
            level_index: i,
            price,
            side: GridSide::Buy,
            quantity,
            broker_order_id: None,
            status: GridOrderStatus::Pending,
        });
        actions.push(GridAction::PlaceLimit {
            level_index: i,
            side: GridSide::Buy,
            price,
            quantity,
        });
    }
    actions
}

/// Called when the runner observes that a tracked order has filled. Returns the follow-up
/// action (a same-quantity SELL one level up for a filled buy, or a quote-equivalent BUY one
/// level down for a filled sell). Mutates state to add the new pending order.
pub fn on_fill(state: &mut GridState, filled_index_in_state: usize) -> Option<GridAction> {
    let order = state.orders.get(filled_index_in_state)?.clone();
    if order.status != GridOrderStatus::Filled {
        return None;
    }
    let levels = &state.levels;

    match order.side {
        GridSide::Buy => {
            let next = order.level_index.checked_add(1)?;
            if next >= levels.len() {
                return None;
            }
            let price = levels[next];
            let new_order = GridOrder {
                level_index: next,
                price,
                side: GridSide::Sell,
                quantity: order.quantity,
                broker_order_id: None,
                status: GridOrderStatus::Pending,
            };
            state.orders.push(new_order);
            Some(GridAction::PlaceLimit {
                level_index: next,
                side: GridSide::Sell,
                price,
                quantity: order.quantity,
            })
        }
        GridSide::Sell => {
            // Realize PnL: sold `quantity` at order.price; the matching buy was at level-1.
            let prev = order.level_index.checked_sub(1)?;
            let buy_price = levels.get(prev).copied()?;
            let profit = (order.price - buy_price) * order.quantity;
            state.realized_quote_pnl += profit;

            // Replace the consumed buy at the lower level — same quote allocation rebought.
            let qty = order.quantity;
            let new_order = GridOrder {
                level_index: prev,
                price: buy_price,
                side: GridSide::Buy,
                quantity: qty,
                broker_order_id: None,
                status: GridOrderStatus::Pending,
            };
            state.orders.push(new_order);
            Some(GridAction::PlaceLimit {
                level_index: prev,
                side: GridSide::Buy,
                price: buy_price,
                quantity: qty,
            })
        }
    }
}

/// Returns `Some(CancelAll)` if the price has breached a configured stop bound.
pub fn check_stops(state: &GridState, cfg: &GridConfig, current_price: Decimal) -> Option<GridAction> {
    if state.halted {
        return None;
    }
    if let Some(lo) = cfg.stop_lower {
        if current_price < lo {
            return Some(GridAction::CancelAll);
        }
    }
    if let Some(hi) = cfg.stop_upper {
        if current_price > hi {
            return Some(GridAction::CancelAll);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(lower: i64, upper: i64, n: u32, total: i64) -> GridConfig {
        GridConfig {
            lower_price: Decimal::from(lower),
            upper_price: Decimal::from(upper),
            grid_count: n,
            total_quote: Decimal::from(total),
            spacing: GridSpacing::Arithmetic,
            stop_lower: None,
            stop_upper: None,
            price_scale: None,
            quantity_scale: None,
        }
    }

    #[test]
    fn arithmetic_levels_are_evenly_spaced() {
        let levels = compute_levels(&cfg(100, 200, 5, 1000));
        assert_eq!(levels.len(), 5);
        assert_eq!(levels[0], Decimal::from(100));
        assert_eq!(levels[1], Decimal::from(125));
        assert_eq!(levels[2], Decimal::from(150));
        assert_eq!(levels[3], Decimal::from(175));
        assert_eq!(levels[4], Decimal::from(200));
    }

    #[test]
    fn geometric_levels_grow_by_constant_ratio() {
        let mut c = cfg(100, 1000, 4, 1000);
        c.spacing = GridSpacing::Geometric;
        let levels = compute_levels(&c);
        assert_eq!(levels.len(), 4);
        // ratio = (1000/100)^(1/3) ≈ 2.1544
        let r = (levels[1].to_f64().unwrap()) / (levels[0].to_f64().unwrap());
        let r2 = (levels[2].to_f64().unwrap()) / (levels[1].to_f64().unwrap());
        assert!((r - r2).abs() < 0.01);
    }

    #[test]
    fn invalid_config_yields_no_levels() {
        assert!(compute_levels(&cfg(200, 100, 5, 1000)).is_empty());
        assert!(compute_levels(&cfg(100, 200, 1, 1000)).is_empty());
    }

    #[test]
    fn bootstrap_places_buys_at_or_below_current_price_only() {
        let mut state = GridState::default();
        let actions = bootstrap(&mut state, &cfg(100, 200, 5, 1000), Decimal::from(160));
        // levels: 100, 125, 150, 175, 200 — at-or-below 160 → 100, 125, 150
        assert_eq!(actions.len(), 3);
        for action in &actions {
            match action {
                GridAction::PlaceLimit { side, price, .. } => {
                    assert_eq!(*side, GridSide::Buy);
                    assert!(*price <= Decimal::from(160));
                }
                _ => panic!("unexpected action"),
            }
        }
        assert_eq!(state.orders.len(), 3);
        assert!(state.initialized);
    }

    #[test]
    fn bootstrap_quote_allocation_is_uniform_across_buys() {
        let mut state = GridState::default();
        let actions = bootstrap(&mut state, &cfg(100, 200, 5, 1500), Decimal::from(160));
        // 3 buys at 100, 125, 150 → 500 quote each → quantities 5, 4, 10/3
        let qty_at = |price: Decimal| -> Decimal {
            actions.iter().find_map(|a| match a {
                GridAction::PlaceLimit { price: p, quantity, .. } if *p == price => Some(*quantity),
                _ => None,
            }).unwrap()
        };
        assert_eq!(qty_at(Decimal::from(100)), Decimal::from(5));
        assert_eq!(qty_at(Decimal::from(125)), Decimal::from(4));
    }

    #[test]
    fn buy_fill_places_sell_one_level_higher() {
        let mut state = GridState::default();
        bootstrap(&mut state, &cfg(100, 200, 5, 1000), Decimal::from(160));
        // Mark first buy as filled
        state.orders[0].status = GridOrderStatus::Filled;
        let action = on_fill(&mut state, 0).unwrap();
        match action {
            GridAction::PlaceLimit { side, price, level_index, .. } => {
                assert_eq!(side, GridSide::Sell);
                assert_eq!(price, Decimal::from(125));
                assert_eq!(level_index, 1);
            }
            _ => panic!("expected PlaceLimit"),
        }
    }

    #[test]
    fn sell_fill_replaces_buy_one_level_lower_and_realizes_pnl() {
        let mut state = GridState::default();
        bootstrap(&mut state, &cfg(100, 200, 5, 1000), Decimal::from(160));
        // Simulate buy at 100 filled, sell at 125 placed and then filled
        state.orders[0].status = GridOrderStatus::Filled;
        on_fill(&mut state, 0).unwrap();
        let sell_idx = state.orders.len() - 1;
        state.orders[sell_idx].status = GridOrderStatus::Filled;
        let action = on_fill(&mut state, sell_idx).unwrap();
        match action {
            GridAction::PlaceLimit { side, price, level_index, .. } => {
                assert_eq!(side, GridSide::Buy);
                assert_eq!(price, Decimal::from(100));
                assert_eq!(level_index, 0);
            }
            _ => panic!("expected PlaceLimit"),
        }
        // Realized PnL: sold ~3.333 units at 125 bought at 100 → ~83.33
        assert!(state.realized_quote_pnl > Decimal::from(80));
    }

    #[test]
    fn buy_fill_at_top_level_yields_no_followup() {
        let mut state = GridState::default();
        bootstrap(&mut state, &cfg(100, 200, 5, 1000), Decimal::from(250));
        // bootstrap placed buys at all 5 levels; mark the top-level buy as filled
        let top_idx = state.orders.iter().position(|o| o.level_index == 4).unwrap();
        state.orders[top_idx].status = GridOrderStatus::Filled;
        assert!(on_fill(&mut state, top_idx).is_none());
    }

    #[test]
    fn stops_trigger_cancel_all() {
        let mut c = cfg(100, 200, 5, 1000);
        c.stop_lower = Some(Decimal::from(90));
        c.stop_upper = Some(Decimal::from(220));
        let state = GridState::default();
        assert_eq!(check_stops(&state, &c, Decimal::from(150)), None);
        assert_eq!(check_stops(&state, &c, Decimal::from(89)), Some(GridAction::CancelAll));
        assert_eq!(check_stops(&state, &c, Decimal::from(221)), Some(GridAction::CancelAll));
    }
}
