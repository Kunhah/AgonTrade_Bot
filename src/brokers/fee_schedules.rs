//! Per-broker fee, slippage, gas, and funding schedules.
//!
//! Single source of truth used by:
//! - Backtest engines (MA, strategy)
//! - Monte Carlo
//! - Live PnL cost basis (`api/trading.rs`)
//! - Performance fee + reporting paths
//!
//! Schedules are intentionally conservative ("retail taker"). Live execution
//! still records the broker's *actual* commission and gas from the fill, and
//! that wins over the schedule. Schedules only fill in for forecasts and as
//! defaults when explicit values are not supplied.

use std::env;

use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;

use crate::brokers::traits::{BrokerType, ContractType};

/// Effective per-trade execution cost for a (broker, contract_type) pair.
#[derive(Debug, Clone, Copy)]
pub struct FeeSchedule {
    /// Maker fee in basis points (100 bps = 1%).
    pub maker_fee_bps: f64,
    /// Taker fee in basis points. Backtests/MC default to taker as the
    /// conservative assumption.
    pub taker_fee_bps: f64,
    /// Default slippage assumed in bps when caller does not override.
    pub default_slippage_bps: f64,
    /// On-chain only: flat estimated gas cost per swap, denominated in the
    /// quote asset (USD-equivalent stablecoin). 0 for CEX brokers.
    pub gas_cost_quote: f64,
    /// Funding rate in bps applied per 24h that a perp position is open.
    /// 0 for spot or non-perp paths. Default ≈ market average (~10 bps/day
    /// across BTC/ETH perps over time).
    pub funding_bps_per_day: f64,
}

impl FeeSchedule {
    pub const fn cex_taker(taker_fee_bps: f64, slippage_bps: f64) -> Self {
        Self {
            maker_fee_bps: taker_fee_bps,
            taker_fee_bps,
            default_slippage_bps: slippage_bps,
            gas_cost_quote: 0.0,
            funding_bps_per_day: 0.0,
        }
    }

    pub const fn cex(maker: f64, taker: f64, slippage: f64) -> Self {
        Self {
            maker_fee_bps: maker,
            taker_fee_bps: taker,
            default_slippage_bps: slippage,
            gas_cost_quote: 0.0,
            funding_bps_per_day: 0.0,
        }
    }

    pub const fn perp(maker: f64, taker: f64, slippage: f64, funding_bps_per_day: f64) -> Self {
        Self {
            maker_fee_bps: maker,
            taker_fee_bps: taker,
            default_slippage_bps: slippage,
            gas_cost_quote: 0.0,
            funding_bps_per_day,
        }
    }

    pub const fn dex(swap_bps: f64, slippage: f64, gas_quote: f64) -> Self {
        Self {
            maker_fee_bps: swap_bps,
            taker_fee_bps: swap_bps,
            default_slippage_bps: slippage,
            gas_cost_quote: gas_quote,
            funding_bps_per_day: 0.0,
        }
    }

    pub const fn dex_perp(
        swap_bps: f64,
        slippage: f64,
        gas_quote: f64,
        funding_bps_per_day: f64,
    ) -> Self {
        Self {
            maker_fee_bps: swap_bps,
            taker_fee_bps: swap_bps,
            default_slippage_bps: slippage,
            gas_cost_quote: gas_quote,
            funding_bps_per_day,
        }
    }
}

/// Funding a long perp position pays per day, in bps, on order-book venues.
///
/// Realized history in `past_data/*/funding` (Binance USDT-M, 18 perps,
/// 2022–2026) averages 1.5 bps/day at the median, with the highest symbol at
/// 2.4. 3 bps/day is 2× the median — conservative without the ~7× overstatement
/// of the 11–12 bps/day used before, which made every perp backtest look far
/// worse than the venues' actual cost. `scripts/venue_cost_check.py` recomputes
/// the history.
pub const PERP_FUNDING_BPS_PER_DAY: f64 = 3.0;

/// Resolve the published baseline fee schedule for a (broker, contract_type).
///
/// Numbers reflect the publicly advertised retail tier as of late 2025 / early
/// 2026, sourced from each venue's published fee page:
///
///   - BinanceSpot:    10/10 bps spot taker (no BNB discount assumed). Slippage
///                     ~5 bps on majors; 8 bps default keeps a margin for alts.
///   - Coinbase:       Advanced Trade retail tier: 60 bps maker / 80 bps taker
///                     under $10k 30-day volume. Retail web app is even worse
///                     (~120 bps) but we assume Advanced.
///   - Kraken:         16 bps maker / 26 bps taker at the entry tier ($0–$50k
///                     30-day volume).
///   - KuCoin:         10 bps maker / 10 bps taker at Lv0 spot (KCS discount
///                     not assumed).
///   - CoinEx:         20 bps flat both sides at retail.
///   - CoinW:          20 bps flat at retail.
///   - MEXC:           0 bps maker / 5 bps taker on most spot pairs.
///   - OKX:            8 bps maker / 10 bps taker on spot Lv1.
///
/// Slippage defaults are tuned by venue liquidity: 5–8 bps on top-tier majors
/// venues (Binance, OKX, Bybit), 10–15 bps on mid-tier (Kraken, KuCoin,
/// Coinbase), 15–25 bps on lower-liquidity venues (CoinEx, CoinW, MEXC where
/// many tickers have wide spreads).
///
/// Perp funding for order-book venues is `PERP_FUNDING_BPS_PER_DAY` (see its
/// note for the data behind it). GMX V2 stays higher because it charges a
/// borrow fee on top of funding.
pub fn baseline_schedule(broker: BrokerType, contract: ContractType) -> FeeSchedule {
    match broker {
        // ---- Centralised spot venues ----
        // Binance: 10 bps maker/taker on spot (no BNB discount).
        BrokerType::BinanceSpot => FeeSchedule::cex(10.0, 10.0, 5.0),
        // Coinbase Advanced Trade retail tier: 60/80 bps under $10k vol.
        BrokerType::Coinbase => FeeSchedule::cex(60.0, 80.0, 15.0),
        // Kraken Pro Starter tier: 16/26 bps.
        BrokerType::Kraken => FeeSchedule::cex(16.0, 26.0, 10.0),
        // KuCoin Lv0 spot: 10/10 bps. Slippage wider than Binance — alts.
        BrokerType::KuCoin => FeeSchedule::cex(10.0, 10.0, 12.0),
        // CoinEx retail: 20/20 bps. Mid-tier liquidity.
        BrokerType::CoinEx => FeeSchedule::cex(20.0, 20.0, 18.0),
        // CoinW retail: 20/20 bps. Lower liquidity than CoinEx.
        BrokerType::CoinW => FeeSchedule::cex(20.0, 20.0, 25.0),
        // MEXC: 0/5 bps, but spreads are wider — set slippage accordingly.
        BrokerType::MEXC => FeeSchedule::cex(0.0, 5.0, 20.0),
        // OKX Lv1 spot: 8/10 bps.
        BrokerType::OKX => FeeSchedule::cex(8.0, 10.0, 6.0),

        // ---- Centralised derivatives ----
        BrokerType::BinanceFutures => match contract {
            // Spot side of a futures account inherits spot schedule.
            ContractType::Spot => FeeSchedule::cex(10.0, 10.0, 5.0),
            // USDT-M perp retail: 2/5 bps.
            _ => FeeSchedule::perp(2.0, 5.0, 6.0, PERP_FUNDING_BPS_PER_DAY),
        },
        // Kraken Pro Futures: 2/5 bps.
        BrokerType::KrakenFutures => FeeSchedule::perp(2.0, 5.0, 10.0, PERP_FUNDING_BPS_PER_DAY),
        BrokerType::Bybit => match contract {
            ContractType::Spot => FeeSchedule::cex(10.0, 10.0, 7.0),
            // Bybit perp retail: 2/5.5 bps.
            _ => FeeSchedule::perp(2.0, 5.5, 6.0, PERP_FUNDING_BPS_PER_DAY),
        },
        BrokerType::Bitget => match contract {
            ContractType::Spot => FeeSchedule::cex(10.0, 10.0, 8.0),
            // Bitget USDT-M perp retail: 2/6 bps.
            _ => FeeSchedule::perp(2.0, 6.0, 7.0, PERP_FUNDING_BPS_PER_DAY),
        },
        // BloFin lists no spot market, so every contract type is a USDT-M perp.
        // Retail tier: 2/6 bps. Liquidity is thinner than Binance/Bybit outside
        // the majors, so slippage is set a notch wider at 9 bps.
        BrokerType::BloFin => FeeSchedule::perp(2.0, 6.0, 9.0, PERP_FUNDING_BPS_PER_DAY),

        // ---- DEX / on-chain ----
        // PancakeSwap V3 on BNB Chain: 0.01%, 0.05%, 0.25%, 1% pool tiers — most
        // BTCB/ETH/stable volume in 0.05% (5 bps) pools; we assume the heavier
        // 25 bps swap fee for less-liquid alt pairs. Gas ≈ $0.10.
        BrokerType::PancakeSwap => FeeSchedule::dex(25.0, 60.0, 0.10),
        // SushiSwap V2 on Ethereum: flat 30 bps fee, but mainnet gas ~$3–$5 per
        // swap; bump to $3.50 baseline.
        BrokerType::SushiSwap => FeeSchedule::dex(30.0, 60.0, 3.50),
        // Generic on-chain (mainnet assumption).
        BrokerType::OnChain => FeeSchedule::dex(30.0, 60.0, 3.50),
        // GMX V2 on Arbitrum: open/close 5 bps each + price impact + funding.
        // Slippage on perps is dominated by price-impact + borrow → 25 bps is a
        // reasonable retail-position assumption. 11 bps/day covers funding PLUS
        // GMX's separate borrow fee, which order-book perps don't charge.
        BrokerType::GmxV2 => match contract {
            ContractType::Spot => FeeSchedule::dex(5.0, 25.0, 0.10),
            _ => FeeSchedule::dex_perp(7.0, 25.0, 0.10, 11.0),
        },
        // Hyperliquid base tier: 1.5 bps maker / 4.5 bps taker, no gas per
        // trade. Majors' books are CEX-deep; 8 bps slippage covers the alts.
        // Spot-mode orders ride the 1x perp, so funding applies either way.
        // Backtests charge taker; live maker-first orders usually pay less.
        BrokerType::Hyperliquid => FeeSchedule::perp(1.5, 4.5, 8.0, PERP_FUNDING_BPS_PER_DAY),
        // Pacifica tier 1: 1.5 bps maker / 4 bps taker, no gas per trade
        // (docs.pacifica.fi/trading-on-pacifica/trading-fees, read 2026-12-08).
        // Books are thinner than Hyperliquid's outside BTC, ETH and SOL, so
        // slippage is set higher. Spot-mode orders ride the 1x perp, so
        // funding applies either way.
        BrokerType::Pacifica => FeeSchedule::perp(1.5, 4.0, 12.0, PERP_FUNDING_BPS_PER_DAY),
    }
}

/// Per-chain default gas cost in quote asset (USD-equivalent stablecoin),
/// keyed by EVM chain id. Used by on-chain brokers when a finer estimate is
/// available than the broker-level baseline.
///
/// All values can be overridden at runtime via `GAS_COST_QUOTE_CHAIN_<id>`
/// env vars (e.g. `GAS_COST_QUOTE_CHAIN_1=3.20`). Returns None for chains we
/// don't have a default for, in which case callers fall back to the broker
/// schedule's `gas_cost_quote`.
pub fn gas_cost_for_chain(chain_id: u64) -> Option<f64> {
    let env_key = format!("GAS_COST_QUOTE_CHAIN_{}", chain_id);
    if let Ok(raw) = env::var(&env_key) {
        if let Ok(value) = raw.parse::<f64>() {
            if value.is_finite() && value >= 0.0 {
                return Some(value);
            }
        }
    }
    match chain_id {
        1 => Some(3.50),       // Ethereum mainnet — swaps typically $3–$5
        10 => Some(0.08),      // Optimism — ~$0.05–$0.10
        56 => Some(0.15),      // BNB Smart Chain — ~$0.10–$0.20 post-EIP-1559
        137 => Some(0.03),     // Polygon PoS — fractions of a cent typical
        324 => Some(0.08),     // zkSync Era
        8453 => Some(0.06),    // Base — ~$0.05 post-Dencun
        42161 => Some(0.15),   // Arbitrum One — ~$0.10–$0.20
        43114 => Some(0.08),   // Avalanche C-Chain
        59144 => Some(0.12),   // Linea
        81457 => Some(0.06),   // Blast
        534352 => Some(0.12),  // Scroll
        7777777 => Some(0.06), // Zora
        _ => None,
    }
}

/// Resolved per-trade execution costs ready to drop into a backtest /MC loop.
#[derive(Debug, Clone, Copy)]
pub struct ExecutionCosts {
    /// Multiplicative cost rate per trade (fee + slippage), 0.0..=0.99.
    /// Applied once on each leg (buy and sell separately).
    pub rate: f64,
    /// Absolute cost in quote asset deducted on every trade leg (gas).
    /// Always 0 for CEX brokers.
    pub gas_cost_quote: f64,
    /// Funding bps charged per day of holding (perps only).
    pub funding_bps_per_day: f64,
}

impl ExecutionCosts {
    /// Backwards-compatible builder for callers that only know combined
    /// (fee, slippage) bps and don't have a broker context. Gas + funding 0.
    pub fn from_bps(broker_fee_bps: f64, slippage_bps: f64) -> Self {
        Self {
            rate: combined_rate(broker_fee_bps, slippage_bps),
            gas_cost_quote: 0.0,
            funding_bps_per_day: 0.0,
        }
    }

    /// Resolve from a broker schedule, allowing per-call overrides for the
    /// cases where the user explicitly passes fee_bps/slippage_bps/gas/funding.
    pub fn resolve(
        schedule: FeeSchedule,
        fee_bps_override: Option<f64>,
        slippage_bps_override: Option<f64>,
        gas_quote_override: Option<f64>,
        funding_override_bps_per_day: Option<f64>,
    ) -> Self {
        let fee = fee_bps_override
            .map(|v| v.max(0.0))
            .unwrap_or(schedule.taker_fee_bps);
        let slip = slippage_bps_override
            .map(|v| v.max(0.0))
            .unwrap_or(schedule.default_slippage_bps);
        let gas = gas_quote_override
            .map(|v| v.max(0.0))
            .unwrap_or(schedule.gas_cost_quote);
        let funding = funding_override_bps_per_day
            .map(|v| v.max(0.0))
            .unwrap_or(schedule.funding_bps_per_day);
        Self {
            rate: combined_rate(fee, slip),
            gas_cost_quote: gas,
            funding_bps_per_day: funding,
        }
    }

    /// Apply costs to a trade leg of `notional` quote: subtract proportional
    /// fee+slippage, then subtract the absolute gas cost. Saturates at 0.
    pub fn apply_to_notional(self, notional: f64) -> f64 {
        let after_rate = notional * (1.0 - self.rate);
        (after_rate - self.gas_cost_quote).max(0.0)
    }

    /// Funding decay multiplier for `days_elapsed` of holding. 1.0 if zero.
    pub fn funding_decay(self, days_elapsed: f64) -> f64 {
        if self.funding_bps_per_day <= 0.0 || days_elapsed <= 0.0 {
            return 1.0;
        }
        let daily = (self.funding_bps_per_day / 10_000.0).clamp(0.0, 0.99);
        (1.0 - daily).powf(days_elapsed)
    }
}

/// Combined per-trade rate (broker fee + slippage), bounded to a sane range.
pub fn combined_rate(broker_fee_bps: f64, slippage_bps: f64) -> f64 {
    ((broker_fee_bps.max(0.0) + slippage_bps.max(0.0)) / 10_000.0).min(0.99)
}

/// Parse the canonical broker string ("binance_spot", "gmx_v2", etc.) into a
/// `BrokerType`. Centralised so backtest, MC, live trading, and re-run scripts
/// agree.
pub fn parse_broker_type(broker: &str) -> Option<BrokerType> {
    match broker.trim().to_ascii_lowercase().as_str() {
        "binance_spot" => Some(BrokerType::BinanceSpot),
        "binance_futures" => Some(BrokerType::BinanceFutures),
        "coinbase" => Some(BrokerType::Coinbase),
        "kraken" => Some(BrokerType::Kraken),
        "kraken_futures" => Some(BrokerType::KrakenFutures),
        "kucoin" => Some(BrokerType::KuCoin),
        "coinex" => Some(BrokerType::CoinEx),
        "coinw" => Some(BrokerType::CoinW),
        "mexc" => Some(BrokerType::MEXC),
        "okx" => Some(BrokerType::OKX),
        "bybit" => Some(BrokerType::Bybit),
        "bitget" => Some(BrokerType::Bitget),
        "blofin" => Some(BrokerType::BloFin),
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        "onchain" => Some(BrokerType::OnChain),
        "gmx" | "gmx_v2" | "gmxv2" => Some(BrokerType::GmxV2),
        "hyperliquid" | "hl" => Some(BrokerType::Hyperliquid),
        "pacifica" | "solana_perps" => Some(BrokerType::Pacifica),
        _ => None,
    }
}

/// Default chain id used by an on-chain broker when no `chain` hint is set on
/// the bot row. Used to resolve a per-chain gas estimate.
pub fn default_chain_id(broker: BrokerType) -> Option<u64> {
    match broker {
        BrokerType::PancakeSwap => Some(56),    // BNB Chain
        BrokerType::SushiSwap => Some(1),       // Ethereum mainnet
        BrokerType::OnChain => Some(1),         // assume mainnet
        BrokerType::GmxV2 => Some(42161),       // Arbitrum One
        _ => None,
    }
}

/// Parse a chain hint stored on the bot row. Accepts numeric ids ("1",
/// "42161") and well-known names ("ethereum", "arbitrum", "bsc", etc.).
pub fn parse_chain_id(raw: &str) -> Option<u64> {
    let t = raw.trim().to_ascii_lowercase();
    if t.is_empty() {
        return None;
    }
    if let Ok(n) = t.parse::<u64>() {
        return Some(n);
    }
    Some(match t.as_str() {
        "ethereum" | "eth" | "mainnet" => 1,
        "optimism" | "op" => 10,
        "bsc" | "bnb" | "binance_smart_chain" => 56,
        "polygon" | "matic" => 137,
        "zksync" => 324,
        "base" => 8453,
        "arbitrum" | "arb" | "arbitrum_one" => 42161,
        "avalanche" | "avax" => 43114,
        "linea" => 59144,
        "blast" => 81457,
        "scroll" => 534352,
        "zora" => 7777777,
        _ => return None,
    })
}

/// Parse a contract type hint stored on a bot row / parameters blob.
/// Defaults to spot when the hint is missing/unrecognised.
pub fn parse_contract_type(raw: Option<&str>) -> ContractType {
    let Some(raw) = raw else {
        return ContractType::Spot;
    };
    match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "perp" | "perpetual" | "linear" | "linear_perp" | "linear_perpetual" => {
            ContractType::LinearPerpetual
        }
        "futures" | "linear_futures" | "dated_futures" => ContractType::LinearFutures,
        _ => ContractType::Spot,
    }
}

/// Resolve the effective gas cost (in quote) for a (broker, optional chain
/// hint) pair. Picks the per-chain table when the chain is on-chain; falls
/// back to the broker schedule's baseline.
pub fn resolve_gas_cost_quote(broker: BrokerType, chain_hint: Option<&str>) -> f64 {
    let chain_id = chain_hint
        .and_then(parse_chain_id)
        .or_else(|| default_chain_id(broker));
    if let Some(id) = chain_id {
        if let Some(per_chain) = gas_cost_for_chain(id) {
            return per_chain;
        }
    }
    baseline_schedule(broker, ContractType::Spot).gas_cost_quote
}

/// Convert a `Decimal` fee/slippage from the env-var path back into bps as a
/// f64 — used by the live trading path which already speaks Decimal.
pub fn schedule_as_decimals(schedule: FeeSchedule) -> (Decimal, Decimal) {
    let fee = Decimal::from_f64(schedule.taker_fee_bps / 10_000.0).unwrap_or(Decimal::ZERO);
    let slip = Decimal::from_f64(schedule.default_slippage_bps / 10_000.0).unwrap_or(Decimal::ZERO);
    (fee, slip)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binance_spot_baseline_is_taker_10_bps() {
        let s = baseline_schedule(BrokerType::BinanceSpot, ContractType::Spot);
        assert_eq!(s.taker_fee_bps, 10.0);
        assert_eq!(s.gas_cost_quote, 0.0);
        assert_eq!(s.funding_bps_per_day, 0.0);
    }

    #[test]
    fn binance_futures_perp_charges_funding() {
        let s = baseline_schedule(BrokerType::BinanceFutures, ContractType::LinearPerpetual);
        assert!(s.funding_bps_per_day > 0.0);
        assert_eq!(s.taker_fee_bps, 5.0);
    }

    #[test]
    fn pancakeswap_includes_gas() {
        let s = baseline_schedule(BrokerType::PancakeSwap, ContractType::Spot);
        assert!(s.gas_cost_quote > 0.0);
        assert_eq!(s.taker_fee_bps, 25.0);
    }

    #[test]
    fn cex_brokers_have_zero_gas() {
        for b in [
            BrokerType::BinanceSpot,
            BrokerType::Coinbase,
            BrokerType::Kraken,
            BrokerType::KuCoin,
            BrokerType::CoinEx,
            BrokerType::MEXC,
            BrokerType::OKX,
            BrokerType::Bybit,
        ] {
            let s = baseline_schedule(b, ContractType::Spot);
            assert_eq!(s.gas_cost_quote, 0.0, "broker {:?} should have zero gas", b);
        }
    }

    #[test]
    fn execution_costs_apply_rate_then_gas() {
        let costs = ExecutionCosts {
            rate: 0.0025, // 25 bps
            gas_cost_quote: 1.0,
            funding_bps_per_day: 0.0,
        };
        // 10000 - 25 (fee+slippage) - 1 gas = 9974
        let after = costs.apply_to_notional(10_000.0);
        assert!((after - 9974.0).abs() < 1e-8);
    }

    /// Every broker the factory advertises must parse from its slug — the
    /// live order path resolves bots through `parse_broker_type`.
    #[test]
    fn every_supported_broker_slug_parses() {
        for slug in [
            "binance_spot", "binance_futures", "coinbase", "kraken", "kucoin", "coinex",
            "coinw", "mexc", "okx", "bybit", "bitget", "blofin", "pancakeswap",
            "sushiswap", "onchain", "gmx_v2", "hyperliquid", "pacifica",
        ] {
            assert!(parse_broker_type(slug).is_some(), "{slug} did not parse");
            assert!(parse_broker_type(&slug.to_uppercase()).is_some(), "{slug} is case-sensitive");
        }
    }

    #[test]
    fn perp_funding_is_the_data_driven_default() {
        for broker in [BrokerType::BinanceFutures, BrokerType::Bybit, BrokerType::Bitget, BrokerType::BloFin, BrokerType::Hyperliquid, BrokerType::Pacifica] {
            let s = baseline_schedule(broker, ContractType::LinearPerpetual);
            assert_eq!(s.funding_bps_per_day, PERP_FUNDING_BPS_PER_DAY, "{broker:?}");
        }
    }

    #[test]
    fn funding_decay_compounds_over_days() {
        let costs = ExecutionCosts {
            rate: 0.0,
            gas_cost_quote: 0.0,
            funding_bps_per_day: 10.0, // 0.10% per day
        };
        // 10 days at 10 bps/day ≈ 0.999^10 ≈ 0.99004
        let factor = costs.funding_decay(10.0);
        assert!((factor - 0.99004).abs() < 1e-3);
        assert_eq!(costs.funding_decay(0.0), 1.0);
    }

    #[test]
    fn combined_rate_caps_at_99_pct() {
        assert!((combined_rate(50_000.0, 60_000.0) - 0.99).abs() < 1e-9);
    }

    #[test]
    fn gas_cost_per_chain_known_chains() {
        assert!(gas_cost_for_chain(1).unwrap() > 0.0);
        assert!(gas_cost_for_chain(42161).unwrap() > 0.0);
        assert_eq!(gas_cost_for_chain(999_999_999), None);
    }
}
