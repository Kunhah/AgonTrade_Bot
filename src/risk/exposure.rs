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

    // Signed notional per symbol: long +, short −. `Position.size` is a
    // non-negative MAGNITUDE (brokers return `positionAmt.abs()`), so the sign
    // MUST come from `pos.side`, not the size. The old code multiplied
    // `mark * size` and called it "signed" — every short counted as long
    // notional, so a hedged book never netted down and could be spuriously
    // blocked (or, worse, a genuinely concentrated short book looked flat).
    let mut signed: Vec<(String, f64)> = Vec::with_capacity(positions.len() + 1);
    for pos in &positions {
        let mark = if pos.mark_price > Decimal::ZERO { pos.mark_price } else { pos.entry_price };
        let magnitude = (mark * pos.size).to_f64().unwrap_or(0.0).abs();
        let notional = if matches!(pos.side, OrderSide::Sell) { -magnitude } else { magnitude };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::traits::{
        AccountBalance, Broker, BrokerType, Kline, MarketData, OrderRequest, OrderResponse,
        Position, WebSocketSignal,
    };
    use async_trait::async_trait;
    use tokio::sync::broadcast;

    type BrokerErr = Box<dyn std::error::Error + Send + Sync>;

    struct PositionsBroker {
        positions: Vec<Position>,
    }

    fn pos(symbol: &str, size: i64, mark: i64) -> Position {
        Position {
            symbol: symbol.to_string(),
            side: OrderSide::Buy,
            size: Decimal::new(size, 0),
            entry_price: Decimal::new(mark, 0),
            mark_price: Decimal::new(mark, 0),
            unrealized_pnl: Decimal::ZERO,
            leverage: None,
        }
    }

    #[async_trait]
    impl Broker for PositionsBroker {
        fn get_type(&self) -> BrokerType {
            BrokerType::BinanceFutures
        }
        async fn get_symbols(&self) -> Result<Vec<String>, BrokerErr> {
            Err("unused".into())
        }
        async fn get_market_data(&self, _symbol: &str) -> Result<MarketData, BrokerErr> {
            Err("unused".into())
        }
        async fn place_order(&self, _order: OrderRequest) -> Result<OrderResponse, BrokerErr> {
            Err("unused".into())
        }
        async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
        async fn get_order(&self, _symbol: &str, _order_id: &str) -> Result<OrderResponse, BrokerErr> {
            Err("unused".into())
        }
        async fn get_balances(&self) -> Result<Vec<AccountBalance>, BrokerErr> {
            Err("unused".into())
        }
        async fn get_positions(&self) -> Result<Vec<Position>, BrokerErr> {
            Ok(self.positions.clone())
        }
        async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
        async fn get_klines(
            &self,
            _symbol: &str,
            _interval: &str,
            _limit: Option<u32>,
        ) -> Result<Vec<Kline>, BrokerErr> {
            Err("unused".into())
        }
        async fn start_kline_websocket(
            &self,
            _symbol: &str,
            _timeframe: &str,
            _bot_id: uuid::Uuid,
            _signal_sender: broadcast::Sender<WebSocketSignal>,
        ) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
        async fn stop_kline_websocket(&self, _bot_id: uuid::Uuid) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
    }

    fn broker_with(positions: Vec<Position>) -> Arc<dyn Broker> {
        Arc::new(PositionsBroker { positions })
    }

    #[tokio::test]
    async fn no_caps_allows_without_breaching() {
        // Even with large existing exposure, no caps configured → Allow.
        let broker = broker_with(vec![pos("ETHUSDT", 100, 10_000)]);
        let out = check_aggregate_exposure(&broker, "ETHUSDT", Decimal::new(1_000_000, 0), None, None)
            .await
            .unwrap();
        assert!(matches!(out.decision, RiskDecision::Allow));
    }

    #[tokio::test]
    async fn within_aggregate_cap_allows() {
        // Existing 30k + new 10k = 40k < 50k cap.
        let broker = broker_with(vec![pos("ETHUSDT", 3, 10_000)]);
        let out = check_aggregate_exposure(
            &broker,
            "BTCUSDT",
            Decimal::new(10_000, 0),
            Some(Decimal::new(50_000, 0)),
            None,
        )
        .await
        .unwrap();
        assert_eq!(out.current_aggregate, Decimal::new(30_000, 0));
        assert_eq!(out.projected_aggregate, Decimal::new(40_000, 0));
        assert!(matches!(out.decision, RiskDecision::Allow));
    }

    #[tokio::test]
    async fn over_aggregate_cap_denies() {
        // Existing 30k + new 30k = 60k > 50k cap → Deny.
        let broker = broker_with(vec![pos("ETHUSDT", 3, 10_000)]);
        let out = check_aggregate_exposure(
            &broker,
            "BTCUSDT",
            Decimal::new(30_000, 0),
            Some(Decimal::new(50_000, 0)),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(out.decision, RiskDecision::Deny { .. }));
    }

    #[tokio::test]
    async fn over_symbol_cap_denies_even_when_aggregate_ok() {
        // Single-symbol cap catches concentration the aggregate cap would miss.
        let broker = broker_with(vec![pos("BTCUSDT", 2, 10_000)]);
        let out = check_aggregate_exposure(
            &broker,
            "BTCUSDT",
            Decimal::new(15_000, 0),
            Some(Decimal::new(1_000_000, 0)),
            Some(Decimal::new(30_000, 0)),
        )
        .await
        .unwrap();
        // current symbol 20k + 15k = 35k > 30k symbol cap.
        assert!(matches!(out.decision, RiskDecision::Deny { .. }));
    }

    fn short_pos(symbol: &str, size: i64, mark: i64) -> Position {
        Position {
            symbol: symbol.to_string(),
            side: OrderSide::Sell,
            size: Decimal::new(size, 0), // magnitude — abs(), like the real brokers
            entry_price: Decimal::new(mark, 0),
            mark_price: Decimal::new(mark, 0),
            unrealized_pnl: Decimal::ZERO,
            leverage: None,
        }
    }

    #[tokio::test]
    async fn short_hedge_nets_down_against_a_long() {
        // A 100k long in BTC and a 100k short in the SAME symbol are a flat
        // book — signed exposure ~0. Under the old "keeps sign of size" bug the
        // short's abs() size counted as +100k long, so the book looked like
        // 200k gross and a tiny new order tripped the cap. With the sign taken
        // from `side`, the hedge nets down and a small add stays under cap.
        let broker = broker_with(vec![
            pos("BTCUSDT", 10, 10_000),        // +100k long
            short_pos("BTCUSDT", 10, 10_000),  // -100k short
        ]);
        let corr = CorrelationMatrix::default();
        let out = check_correlation_adjusted_exposure(
            &broker,
            "ETHUSDT",
            Decimal::new(5_000, 0),
            OrderSide::Buy,
            &corr,
            Some(Decimal::new(50_000, 0)),
        )
        .await
        .unwrap();
        assert!(
            matches!(out, RiskDecision::Allow),
            "a hedged (flat) book must not trip the correlation cap"
        );
    }
}
