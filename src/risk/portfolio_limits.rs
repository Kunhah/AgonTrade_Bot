//! Portfolio-level percentage limits ("Risk Management Layer" §1).
//!
//! Where [`crate::risk::exposure`] caps *absolute* dollar notional, this module
//! caps exposure as a *fraction of the account's own equity*, which is what the
//! risk layer really wants to bound: "keep ≥20% in cash", "no single name over
//! 15%", "never more than 1.25× leverage", "at most 5 open positions".
//!
//! It polls the broker once for balances + positions and derives:
//!   * **cash**            — summed free+locked balance across recognised
//!                           stablecoins (the deployable / collateral base)
//!   * **exposure**        — Σ |size| × mark across open positions
//!   * **portfolio value** — cash + exposure (the equity denominator for the
//!                           percentage caps; this is the video's "portfolio")
//!   * **open count**      — number of distinct symbols with non-zero size
//!
//! Spot caveat: on venues that don't surface spot holdings via `get_positions`,
//! the exposure/count caps simply won't bind on spot — they're a no-op rather
//! than wrong. Perp/margin accounts get full coverage.

use std::sync::Arc;

use anyhow::Result;
use rust_decimal::Decimal;

use crate::brokers::traits::Broker;
use crate::risk::RiskDecision;

/// Recognised stablecoins treated as "cash" for the equity base.
const STABLES: &[&str] = &["USDT", "USDC", "BUSD", "USD", "DAI", "TUSD", "FDUSD", "USDP"];

/// The percentage caps this module enforces. All `None` = no enforcement (and
/// the broker poll is skipped entirely).
#[derive(Debug, Clone, Default)]
pub struct PortfolioLimits {
    /// Max total exposure as a fraction of portfolio value (e.g. `0.80`).
    pub max_total_exposure_pct: Option<Decimal>,
    /// Max single-symbol exposure as a fraction of portfolio value (`0.15`).
    pub max_single_position_pct: Option<Decimal>,
    /// Max number of concurrently open positions (distinct symbols).
    pub max_concurrent_positions: Option<i32>,
    /// Max portfolio leverage as a decimal multiple (`exposure / cash`).
    pub max_portfolio_leverage: Option<Decimal>,
}

impl PortfolioLimits {
    pub fn is_empty(&self) -> bool {
        self.max_total_exposure_pct.is_none()
            && self.max_single_position_pct.is_none()
            && self.max_concurrent_positions.is_none()
            && self.max_portfolio_leverage.is_none()
    }
}

/// Snapshot of the account derived from one balances + positions poll, plus the
/// decision. Carried out so callers can log the context on a breach.
#[derive(Debug, Clone)]
pub struct PortfolioSnapshot {
    pub cash: Decimal,
    pub exposure: Decimal,
    pub portfolio_value: Decimal,
    pub symbol_exposure: Decimal,
    pub open_positions: i32,
    /// True when the target symbol is not currently an open position, so this
    /// order would *add* to the concurrent-position count.
    pub opens_new_symbol: bool,
    pub decision: RiskDecision,
}

fn is_stable(asset: &str) -> bool {
    let a = asset.trim().to_ascii_uppercase();
    STABLES.iter().any(|s| *s == a)
}

/// Poll the account and enforce the percentage caps against
/// `current + additional_notional`. `additional_notional` is the dollar size of
/// the order about to be placed. Returns `Allow` (without polling) when no cap
/// is configured.
pub async fn check_portfolio_limits(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    additional_notional: Decimal,
    limits: &PortfolioLimits,
) -> Result<PortfolioSnapshot> {
    if limits.is_empty() {
        return Ok(PortfolioSnapshot {
            cash: Decimal::ZERO,
            exposure: Decimal::ZERO,
            portfolio_value: Decimal::ZERO,
            symbol_exposure: Decimal::ZERO,
            open_positions: 0,
            opens_new_symbol: true,
            decision: RiskDecision::Allow,
        });
    }

    let balances = broker
        .get_balances()
        .await
        .map_err(|e| anyhow::anyhow!("portfolio limits: get_balances failed: {}", e))?;
    let positions = broker
        .get_positions()
        .await
        .map_err(|e| anyhow::anyhow!("portfolio limits: get_positions failed: {}", e))?;

    let cash: Decimal = balances
        .iter()
        .filter(|b| is_stable(&b.asset))
        .map(|b| b.free + b.locked)
        .sum();

    let normalized_symbol = symbol.trim().to_ascii_uppercase();
    let mut exposure = Decimal::ZERO;
    let mut symbol_exposure = Decimal::ZERO;
    let mut open_positions = 0i32;
    let mut symbol_already_open = false;

    for pos in &positions {
        let mark = if pos.mark_price > Decimal::ZERO { pos.mark_price } else { pos.entry_price };
        let abs_size = if pos.size < Decimal::ZERO { -pos.size } else { pos.size };
        let notional = mark * abs_size;
        if notional <= Decimal::ZERO {
            continue;
        }
        exposure += notional;
        open_positions += 1;
        if pos.symbol.trim().to_ascii_uppercase() == normalized_symbol {
            symbol_exposure += notional;
            symbol_already_open = true;
        }
    }

    let portfolio_value = cash + exposure;
    let projected_exposure = exposure + additional_notional;
    let projected_symbol = symbol_exposure + additional_notional;
    let opens_new_symbol = !symbol_already_open;

    let deny = |reason: String| PortfolioSnapshot {
        cash,
        exposure,
        portfolio_value,
        symbol_exposure,
        open_positions,
        opens_new_symbol,
        decision: RiskDecision::Deny { reason },
    };

    // Single-position cap: this symbol's projected exposure vs % of portfolio.
    if let Some(pct) = limits.max_single_position_pct {
        if portfolio_value > Decimal::ZERO && projected_symbol > pct * portfolio_value {
            return Ok(deny(format!(
                "Single-position cap: {} would be {:.1}% of the ${:.2} portfolio (limit {:.1}%)",
                normalized_symbol,
                ratio_pct(projected_symbol, portfolio_value),
                portfolio_value,
                pct * Decimal::from(100),
            )));
        }
    }

    // Total-exposure cap: total projected exposure vs % of portfolio (the
    // "keep ≥ (1-pct) in cash" rule).
    if let Some(pct) = limits.max_total_exposure_pct {
        if portfolio_value > Decimal::ZERO && projected_exposure > pct * portfolio_value {
            return Ok(deny(format!(
                "Total-exposure cap: projected exposure would be {:.1}% of the ${:.2} portfolio (limit {:.1}%)",
                ratio_pct(projected_exposure, portfolio_value),
                portfolio_value,
                pct * Decimal::from(100),
            )));
        }
    }

    // Concurrent-positions cap: only a *new* symbol adds to the count.
    if let Some(max_open) = limits.max_concurrent_positions {
        if opens_new_symbol && open_positions >= max_open {
            return Ok(deny(format!(
                "Concurrent-positions cap: already holding {} positions (limit {}); {} is a new symbol",
                open_positions, max_open, normalized_symbol
            )));
        }
    }

    // Portfolio-leverage cap: projected exposure vs available cash (margin).
    if let Some(max_lev) = limits.max_portfolio_leverage {
        if cash > Decimal::ZERO {
            let lev = projected_exposure / cash;
            if lev > max_lev {
                return Ok(deny(format!(
                    "Portfolio-leverage cap: projected {:.2}× exceeds limit {:.2}× (exposure ${:.2} / cash ${:.2})",
                    lev, max_lev, projected_exposure, cash
                )));
            }
        }
    }

    Ok(PortfolioSnapshot {
        cash,
        exposure,
        portfolio_value,
        symbol_exposure,
        open_positions,
        opens_new_symbol,
        decision: RiskDecision::Allow,
    })
}

/// Poll balances + positions and return the account's mark-to-market equity
/// (cash + open-position value) — the reference the drawdown breakers track.
/// Used by the risk-monitor worker to feed equity even when no order is flowing.
pub async fn poll_portfolio_equity(broker: &Arc<dyn Broker>) -> Result<Decimal> {
    let balances = broker
        .get_balances()
        .await
        .map_err(|e| anyhow::anyhow!("portfolio equity: get_balances failed: {}", e))?;
    let positions = broker
        .get_positions()
        .await
        .map_err(|e| anyhow::anyhow!("portfolio equity: get_positions failed: {}", e))?;
    let cash: Decimal = balances
        .iter()
        .filter(|b| is_stable(&b.asset))
        .map(|b| b.free + b.locked)
        .sum();
    let exposure: Decimal = positions
        .iter()
        .map(|p| {
            let mark = if p.mark_price > Decimal::ZERO { p.mark_price } else { p.entry_price };
            let abs = if p.size < Decimal::ZERO { -p.size } else { p.size };
            mark * abs
        })
        .sum();
    Ok(cash + exposure)
}

fn ratio_pct(numer: Decimal, denom: Decimal) -> Decimal {
    if denom <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        (numer / denom) * Decimal::from(100)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::traits::{AccountBalance, OrderSide, Position};

    fn dec(v: &str) -> Decimal {
        v.parse().unwrap()
    }

    fn bal(asset: &str, free: &str) -> AccountBalance {
        AccountBalance { asset: asset.into(), free: dec(free), locked: Decimal::ZERO }
    }

    fn pos(symbol: &str, size: &str, mark: &str) -> Position {
        Position {
            symbol: symbol.into(),
            side: OrderSide::Buy,
            size: dec(size),
            entry_price: dec(mark),
            mark_price: dec(mark),
            unrealized_pnl: Decimal::ZERO,
            leverage: None,
        }
    }

    // The percentage-cap math is factored so it can be unit-tested without a
    // live broker: this mirrors the loop in `check_portfolio_limits`.
    fn snapshot(balances: &[AccountBalance], positions: &[Position], symbol: &str) -> (Decimal, Decimal, Decimal, i32) {
        let cash: Decimal = balances.iter().filter(|b| is_stable(&b.asset)).map(|b| b.free + b.locked).sum();
        let ns = symbol.to_ascii_uppercase();
        let mut exposure = Decimal::ZERO;
        let mut sym = Decimal::ZERO;
        let mut count = 0;
        for p in positions {
            let notional = p.mark_price * p.size.abs();
            if notional <= Decimal::ZERO { continue; }
            exposure += notional;
            count += 1;
            if p.symbol.to_ascii_uppercase() == ns { sym += notional; }
        }
        (cash, exposure, sym, count)
    }

    #[test]
    fn is_empty_skips_when_no_caps() {
        assert!(PortfolioLimits::default().is_empty());
    }

    #[test]
    fn cash_sums_only_stables() {
        let balances = [bal("USDT", "1000"), bal("BTC", "2"), bal("USDC", "500")];
        let (cash, ..) = snapshot(&balances, &[], "BTCUSDT");
        assert_eq!(cash, dec("1500"));
    }

    #[test]
    fn exposure_and_count_from_positions() {
        let positions = [pos("BTCUSDT", "1", "20000"), pos("ETHUSDT", "10", "1000")];
        let (_c, exposure, sym, count) = snapshot(&[bal("USDT", "5000")], &positions, "BTCUSDT");
        assert_eq!(exposure, dec("30000"));
        assert_eq!(sym, dec("20000"));
        assert_eq!(count, 2);
    }

    #[test]
    fn single_position_cap_math() {
        // portfolio value = 10000 cash + 5000 exposure = 15000; 15% = 2250.
        let (cash, exposure, sym, _) = snapshot(&[bal("USDT", "10000")], &[pos("ETHUSDT", "5", "1000")], "BTCUSDT");
        let pv = cash + exposure;
        let projected_sym = sym + dec("3000"); // buying $3000 BTC
        assert!(projected_sym > dec("0.15") * pv, "3000 > 2250 should breach 15% cap");
    }
}
