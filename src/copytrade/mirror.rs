//! Mirror engine: diff a lead trader's position snapshots and turn the changes
//! into scaled, capped follower orders.
//!
//! v1 scope (intentionally conservative — see README/limitations):
//!   - OPEN:  leader opens a symbol  -> follower opens `target_notional` there.
//!   - CLOSE: leader fully closes    -> follower closes its position there.
//!   - FLIP:  leader reverses side   -> follower closes then opens the other way.
//! Same-direction size *adjustments* are NOT mirrored in v1 (they're surfaced as
//! `SkippedAdjustment` so the caller can log them) to avoid mis-sizing without
//! tracking follower-side fills.

use rust_decimal::Decimal;
use std::collections::BTreeMap;

use crate::brokers::traits::OrderSide;

use super::source::{LeaderPosition, PositionSide};

/// How a follower's per-position size is derived from the leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyMode {
    /// `allocation` is the fixed USD notional opened per copied position.
    FixedNotional,
    /// `allocation` is a multiplier on the leader's position notional
    /// (e.g. 0.01 == open 1% of the leader's size).
    Proportional,
}

impl CopyMode {
    pub fn parse(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "proportional" | "prop" => CopyMode::Proportional,
            _ => CopyMode::FixedNotional,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            CopyMode::FixedNotional => "fixed_notional",
            CopyMode::Proportional => "proportional",
        }
    }
}

/// Subscription knobs the mirror engine needs to size and gate orders.
#[derive(Debug, Clone)]
pub struct MirrorSettings {
    pub copy_mode: CopyMode,
    /// Meaning depends on `copy_mode` (USD notional, or a multiplier).
    pub allocation: Decimal,
    pub max_notional_per_trade: Decimal,
    pub leverage_cap: Option<u32>,
    pub include_symbols: Vec<String>,
    pub exclude_symbols: Vec<String>,
}

impl MirrorSettings {
    fn symbol_allowed(&self, symbol: &str) -> bool {
        let up = symbol.to_ascii_uppercase();
        if !self.include_symbols.is_empty()
            && !self.include_symbols.iter().any(|s| s.to_ascii_uppercase() == up)
        {
            return false;
        }
        if self.exclude_symbols.iter().any(|s| s.to_ascii_uppercase() == up) {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorKind {
    Open,
    Close,
}

/// A concrete instruction for the executor: which symbol, which side to send,
/// and the target USD notional. The executor resolves notional→quantity using
/// the follower broker's live mark price.
#[derive(Debug, Clone)]
pub struct MirrorPlan {
    pub symbol: String,
    pub kind: MirrorKind,
    pub side: OrderSide,
    pub target_notional_usd: Decimal,
    pub leverage: Option<u32>,
}

/// A same-direction size change we deliberately did not mirror in v1.
#[derive(Debug, Clone)]
pub struct SkippedAdjustment {
    pub symbol: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default)]
pub struct MirrorDiff {
    pub plans: Vec<MirrorPlan>,
    pub skipped: Vec<SkippedAdjustment>,
}

fn signed_size(p: &LeaderPosition) -> Decimal {
    match p.side {
        PositionSide::Long => p.size,
        PositionSide::Short => -p.size,
    }
}

fn index_by_symbol(snapshot: &[LeaderPosition]) -> BTreeMap<String, &LeaderPosition> {
    snapshot.iter().map(|p| (p.symbol.clone(), p)).collect()
}

/// Cap a follower notional at the per-trade ceiling (0/negative cap == no cap).
fn cap_notional(raw: Decimal, settings: &MirrorSettings) -> Decimal {
    if settings.max_notional_per_trade > Decimal::ZERO && raw > settings.max_notional_per_trade {
        settings.max_notional_per_trade
    } else {
        raw
    }
}

/// Target follower notional for opening a copy of `pos`.
fn open_notional(pos: &LeaderPosition, settings: &MirrorSettings) -> Decimal {
    let raw = match settings.copy_mode {
        CopyMode::FixedNotional => settings.allocation,
        CopyMode::Proportional => settings.allocation * (pos.size * pos.mark_price),
    };
    cap_notional(raw, settings)
}

fn open_side(pos: &LeaderPosition) -> OrderSide {
    match pos.side {
        PositionSide::Long => OrderSide::Buy,
        PositionSide::Short => OrderSide::Sell,
    }
}

fn close_side(pos: &LeaderPosition) -> OrderSide {
    match pos.side {
        PositionSide::Long => OrderSide::Sell,
        PositionSide::Short => OrderSide::Buy,
    }
}

fn capped_leverage(pos: &LeaderPosition, settings: &MirrorSettings) -> Option<u32> {
    match (pos.leverage, settings.leverage_cap) {
        (Some(l), Some(cap)) => Some(l.min(cap)),
        (Some(l), None) => Some(l),
        (None, cap) => cap,
    }
}

/// Diff `prev` -> `next` leader snapshots into follower order plans.
pub fn diff(prev: &[LeaderPosition], next: &[LeaderPosition], settings: &MirrorSettings) -> MirrorDiff {
    let prev_idx = index_by_symbol(prev);
    let next_idx = index_by_symbol(next);
    let mut out = MirrorDiff::default();

    // All symbols touched in either snapshot.
    let mut symbols: Vec<String> = prev_idx.keys().chain(next_idx.keys()).cloned().collect();
    symbols.sort();
    symbols.dedup();

    for symbol in symbols {
        if !settings.symbol_allowed(&symbol) {
            continue;
        }
        let prev_pos = prev_idx.get(&symbol).copied();
        let next_pos = next_idx.get(&symbol).copied();

        match (prev_pos, next_pos) {
            // Newly opened by the leader.
            (None, Some(np)) => {
                out.plans.push(MirrorPlan {
                    symbol: symbol.clone(),
                    kind: MirrorKind::Open,
                    side: open_side(np),
                    target_notional_usd: open_notional(np, settings),
                    leverage: capped_leverage(np, settings),
                });
            }
            // Fully closed by the leader.
            (Some(pp), None) => {
                out.plans.push(MirrorPlan {
                    symbol: symbol.clone(),
                    kind: MirrorKind::Close,
                    side: close_side(pp),
                    target_notional_usd: Decimal::ZERO, // executor closes whatever is open
                    leverage: None,
                });
            }
            (Some(pp), Some(np)) => {
                let prev_signed = signed_size(pp);
                let next_signed = signed_size(np);
                let flipped = (prev_signed.is_sign_positive() != next_signed.is_sign_positive())
                    && !next_signed.is_zero()
                    && !prev_signed.is_zero();
                if flipped {
                    // Close the old direction, open the new one.
                    out.plans.push(MirrorPlan {
                        symbol: symbol.clone(),
                        kind: MirrorKind::Close,
                        side: close_side(pp),
                        target_notional_usd: Decimal::ZERO,
                        leverage: None,
                    });
                    out.plans.push(MirrorPlan {
                        symbol: symbol.clone(),
                        kind: MirrorKind::Open,
                        side: open_side(np),
                        target_notional_usd: open_notional(np, settings),
                        leverage: capped_leverage(np, settings),
                    });
                } else if prev_signed != next_signed {
                    // Same direction, different size — not mirrored in v1.
                    out.skipped.push(SkippedAdjustment {
                        symbol: symbol.clone(),
                        reason: format!(
                            "size adjustment {prev_signed} -> {next_signed} not mirrored in v1"
                        ),
                    });
                }
            }
            (None, None) => {}
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(symbol: &str, side: PositionSide, size: i64, mark: i64) -> LeaderPosition {
        LeaderPosition {
            symbol: symbol.to_string(),
            side,
            size: Decimal::from(size),
            entry_price: Decimal::from(mark),
            mark_price: Decimal::from(mark),
            leverage: Some(5),
        }
    }

    fn settings() -> MirrorSettings {
        MirrorSettings {
            copy_mode: CopyMode::FixedNotional,
            allocation: Decimal::from(100),
            max_notional_per_trade: Decimal::from(500),
            leverage_cap: Some(3),
            include_symbols: vec![],
            exclude_symbols: vec![],
        }
    }

    #[test]
    fn opens_new_position() {
        let next = vec![pos("BTC-USDT-SWAP", PositionSide::Long, 2, 60000)];
        let d = diff(&[], &next, &settings());
        assert_eq!(d.plans.len(), 1);
        assert_eq!(d.plans[0].kind, MirrorKind::Open);
        assert!(matches!(d.plans[0].side, OrderSide::Buy));
        assert_eq!(d.plans[0].target_notional_usd, Decimal::from(100));
        assert_eq!(d.plans[0].leverage, Some(3)); // capped
    }

    #[test]
    fn closes_removed_position() {
        let prev = vec![pos("ETH-USDT-SWAP", PositionSide::Short, 10, 3000)];
        let d = diff(&prev, &[], &settings());
        assert_eq!(d.plans.len(), 1);
        assert_eq!(d.plans[0].kind, MirrorKind::Close);
        assert!(matches!(d.plans[0].side, OrderSide::Buy)); // close short -> buy
    }

    #[test]
    fn flip_closes_then_opens() {
        let prev = vec![pos("BTC-USDT-SWAP", PositionSide::Long, 2, 60000)];
        let next = vec![pos("BTC-USDT-SWAP", PositionSide::Short, 3, 60000)];
        let d = diff(&prev, &next, &settings());
        assert_eq!(d.plans.len(), 2);
        assert_eq!(d.plans[0].kind, MirrorKind::Close);
        assert_eq!(d.plans[1].kind, MirrorKind::Open);
    }

    #[test]
    fn proportional_caps_notional() {
        let s = MirrorSettings { copy_mode: CopyMode::Proportional, allocation: Decimal::new(1, 2), ..settings() };
        // leader notional = 100 * 60000 = 6,000,000; *0.01 = 60,000 -> capped to 500
        let next = vec![pos("BTC-USDT-SWAP", PositionSide::Long, 100, 60000)];
        let d = diff(&[], &next, &s);
        assert_eq!(d.plans[0].target_notional_usd, Decimal::from(500));
    }

    #[test]
    fn excluded_symbol_skipped() {
        let s = MirrorSettings { exclude_symbols: vec!["BTC-USDT-SWAP".into()], ..settings() };
        let next = vec![pos("BTC-USDT-SWAP", PositionSide::Long, 2, 60000)];
        let d = diff(&[], &next, &s);
        assert!(d.plans.is_empty());
    }
}
