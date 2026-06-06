//! Cross-bot aggregate exposure check.
//!
//! Each bot in this codebase runs independently — its own `RiskService::check_pre_trade`
//! call only knows about *that bot*'s notional. With three bots long correlated alts
//! on the same broker account, every individual `max_notional_per_order` check passes
//! while total account exposure quietly exceeds anything the user intended.
//!
//! This module asks the broker directly for *all* open positions on the credentialed
//! account and enforces two cross-cutting caps:
//!
//!   * **`max_aggregate_notional`** — the sum of `|size| × mark_price` across every
//!     symbol on the broker, plus the order about to be placed.
//!   * **`max_symbol_notional`** — the same sum scoped to a single symbol, so that
//!     a single asset cannot silently consume the entire aggregate budget.
//!
//! Why poll the broker instead of trusting a local position log?
//!   1. Manual trades, partial fills, and bot crashes can desync a local view; the
//!      broker is the only source of truth.
//!   2. Spot balances aren't "positions" in our local schema but absolutely are in a
//!      real-world risk sense — the broker's view treats them uniformly enough for
//!      this purpose.
//!
//! Cost: one `get_positions` call per order. Most venues cache this and rate-limit
//! generously; for venues that don't, this is the price of correct exposure tracking.

use std::sync::Arc;

use anyhow::Result;
use rust_decimal::Decimal;

use crate::brokers::traits::{Broker, OrderSide};
use crate::risk::correlation::{effective_exposure, CorrelationMatrix};
use crate::risk::RiskDecision;
use rust_decimal::prelude::ToPrimitive;

/// Result of an aggregate exposure check. Carries both numbers and a decision so
/// callers can log breach context (current, projected, cap) without re-querying.
#[derive(Debug, Clone)]
pub struct AggregateExposureCheck {
    pub current_aggregate: Decimal,
    pub current_symbol: Decimal,
    pub projected_aggregate: Decimal,
    pub projected_symbol: Decimal,
    pub decision: RiskDecision,
}

/// Polls `broker.get_positions()`, sums absolute notional per symbol, and compares
/// `current + additional_notional` against the configured caps.
///
/// Notional is computed with `mark_price` when the broker reports one; for spot
/// venues that leave `mark_price == 0`, the fallback is `entry_price * |size|`.
///
/// `None` for either cap means "no enforcement at this layer" (legacy behavior).
/// If neither cap is set this function returns `Allow` without making the broker
/// call, so the only cost on accounts that don't opt in is one cheap `Option` check.
pub async fn check_aggregate_exposure(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    additional_notional: Decimal,
    max_aggregate_notional: Option<Decimal>,
    max_symbol_notional: Option<Decimal>,
) -> Result<AggregateExposureCheck> {
    if max_aggregate_notional.is_none() && max_symbol_notional.is_none() {
        return Ok(AggregateExposureCheck {
            current_aggregate: Decimal::ZERO,
            current_symbol: Decimal::ZERO,
            projected_aggregate: additional_notional,
            projected_symbol: additional_notional,
            decision: RiskDecision::Allow,
        });
    }

    let positions = broker
        .get_positions()
        .await
        .map_err(|e| anyhow::anyhow!("aggregate exposure: get_positions failed: {}", e))?;

    let mut current_aggregate = Decimal::ZERO;
    let mut current_symbol = Decimal::ZERO;
    let normalized_symbol = symbol.trim().to_ascii_uppercase();

    for pos in &positions {
        let mark = if pos.mark_price > Decimal::ZERO {
            pos.mark_price
        } else {
            pos.entry_price
        };
        let abs_size = if pos.size < Decimal::ZERO {
            -pos.size
        } else {
            pos.size
        };
        let notional = mark * abs_size;
        current_aggregate += notional;
        if pos.symbol.trim().to_ascii_uppercase() == normalized_symbol {
            current_symbol += notional;
        }
    }

    let projected_aggregate = current_aggregate + additional_notional;
    let projected_symbol = current_symbol + additional_notional;

    if let Some(cap) = max_aggregate_notional {
        if projected_aggregate > cap {
            return Ok(AggregateExposureCheck {
                current_aggregate,
                current_symbol,
                projected_aggregate,
                projected_symbol,
                decision: RiskDecision::Deny {
                    reason: format!(
                        "Aggregate broker notional {} would exceed cap {} (current {} + this order {})",
                        projected_aggregate, cap, current_aggregate, additional_notional
                    ),
                },
            });
        }
    }
    if let Some(cap) = max_symbol_notional {
        if projected_symbol > cap {
            return Ok(AggregateExposureCheck {
                current_aggregate,
                current_symbol,
                projected_aggregate,
                projected_symbol,
                decision: RiskDecision::Deny {
                    reason: format!(
                        "Symbol {} notional {} would exceed cap {} (current {} + this order {})",
                        symbol, projected_symbol, cap, current_symbol, additional_notional
                    ),
                },
            });
        }
    }

    Ok(AggregateExposureCheck {
        current_aggregate,
        current_symbol,
        projected_aggregate,
        projected_symbol,
        decision: RiskDecision::Allow,
    })
}

/// Correlation-adjusted exposure cap (Item 5D). Polls all open positions, adds
/// the order about to be placed, and compares the variance-based *effective*
/// exposure `sqrt(wᵀΣw)` (signed notionals × correlation matrix) against `cap`.
///
/// This catches concentration the per-symbol caps miss: two correlated longs
/// count almost as one big position, while a correlated hedge nets down. The
/// matrix comes from the `symbol_correlations` table (missing pairs default to
/// ρ = 1.0, the conservative choice). Returns `Allow` when `cap` is `None`
/// without polling the broker.
pub async fn check_correlation_adjusted_exposure(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    additional_notional: Decimal,
    side: OrderSide,
    corr: &CorrelationMatrix,
    cap: Option<Decimal>,
) -> Result<RiskDecision> {
    let Some(cap) = cap else {
        return Ok(RiskDecision::Allow);
    };

    let positions = broker
        .get_positions()
        .await
        .map_err(|e| anyhow::anyhow!("correlation exposure: get_positions failed: {}", e))?;

    // Signed notional per symbol: long +, short −.
    let mut signed: Vec<(String, f64)> = Vec::with_capacity(positions.len() + 1);
    for pos in &positions {
        let mark = if pos.mark_price > Decimal::ZERO { pos.mark_price } else { pos.entry_price };
        let notional = (mark * pos.size).to_f64().unwrap_or(0.0); // keeps sign of size
        if notional != 0.0 {
            signed.push((pos.symbol.trim().to_ascii_uppercase(), notional));
        }
    }
    // The order in flight (buy adds long exposure, sell adds short / closes long).
    let add = additional_notional.to_f64().unwrap_or(0.0).abs();
    let signed_add = if matches!(side, OrderSide::Sell) { -add } else { add };
    signed.push((symbol.trim().to_ascii_uppercase(), signed_add));

    let effective = effective_exposure(&signed, corr);
    let cap_f = cap.to_f64().unwrap_or(f64::INFINITY);
    if effective > cap_f {
        return Ok(RiskDecision::Deny {
            reason: format!(
                "Correlation-adjusted exposure {:.2} would exceed cap {} (raw per-symbol caps passed; \
                 correlated positions concentrate risk)",
                effective, cap
            ),
        });
    }
    Ok(RiskDecision::Allow)
}
