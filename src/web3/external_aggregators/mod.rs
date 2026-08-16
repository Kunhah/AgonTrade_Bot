//! External-aggregator integrations (1inch, 0x).
//!
//! Each aggregator is queried in parallel alongside our own direct-DEX +
//! bridge-token candidates inside `SwapAggregator::get_route_options`. The
//! final route picker (`select_best_route`) treats aggregator candidates the
//! same as native ones and ranks them by expected output, gas, and price
//! impact.
//!
//! On the contract side, every aggregator route ships as a
//! `PayTypes.DEX::Aggregator` step whose `data` payload is
//! `abi.encode(router, minAmountOut, calldata)` — the
//! `SwapTokens.Aggregator` helper added in PR2-A approves the router and
//! forwards the call, then verifies output via a balance-delta check.

pub mod oneinch;
pub mod zerox;

use anyhow::Result;
use async_trait::async_trait;
use ethers::abi::{Token, encode};
use ethers::types::{Address, Bytes, U256};

use crate::web3::types::{DEX, SwapStep};

pub use oneinch::OneInchClient;
pub use zerox::ZeroXClient;

/// One vendor's quote for a single (chain, token_in, token_out, amount_in)
/// trade. The `swap_step` is ready to drop into a `SwapRoute` and submit to
/// our smart contract.
#[derive(Debug, Clone)]
pub struct ExternalQuote {
    pub vendor: &'static str,
    pub swap_step: SwapStep,
    pub expected_output: U256,
    pub gas_estimate: U256,
}

/// Chain-aware quote request shape passed to every external aggregator.
#[derive(Debug, Clone)]
pub struct ExternalQuoteRequest {
    pub chain_id: u64,
    pub token_in: Address,
    pub token_out: Address,
    pub amount_in: U256,
    pub slippage_bps: u16,
    /// Address that will eventually call our Swap contract (the bot owner)
    /// for whose account the aggregator should price this trade. 1inch needs
    /// this for some quotes; 0x is fine without it on quote endpoints.
    pub from_address: Address,
}

#[async_trait]
pub trait ExternalAggregator: Send + Sync {
    fn vendor(&self) -> &'static str;

    /// Whether this vendor knows how to quote on `chain_id`. Returning false
    /// is cheaper than firing the HTTP call and getting a 400 back.
    fn supports_chain(&self, chain_id: u64) -> bool;

    /// Get an executable quote. `Ok(Some(_))` is a valid route; `Ok(None)`
    /// means the vendor explicitly returned no route (e.g. 0x's
    /// `swap.v1.unsupported`); `Err(_)` is a transport / parse failure that
    /// should be logged and tolerated since other vendors may still answer.
    async fn quote(&self, req: &ExternalQuoteRequest) -> Result<Option<ExternalQuote>>;
}

/// Encode `(router, minAmountOut, calldata)` into the `SwapStep.data` shape
/// the on-chain `SwapTokens.Aggregator` helper expects. Centralised so 1inch
/// and 0x stay byte-identical.
pub fn encode_aggregator_step_data(router: Address, min_out: U256, calldata: Bytes) -> Vec<u8> {
    encode(&[
        Token::Address(router),
        Token::Uint(min_out),
        Token::Bytes(calldata.to_vec()),
    ])
}

/// Convenience constructor used by both clients to build the final
/// `SwapStep`. `tokenIn` / `tokenOut` are echoed back unchanged because the
/// on-chain helper only uses them for approval and balance-delta lookups.
pub fn build_aggregator_step(
    token_in: Address,
    token_out: Address,
    router: Address,
    min_out: U256,
    calldata: Bytes,
) -> SwapStep {
    SwapStep {
        token_in,
        token_out,
        dex: DEX::Aggregator,
        data: encode_aggregator_step_data(router, min_out, calldata),
    }
}

/// Apply `slippage_bps` to `expected_output` to produce a min-out value.
/// Saturates at zero so a runaway slippage value can't underflow.
pub fn apply_slippage(expected_output: U256, slippage_bps: u16) -> U256 {
    let slip = U256::from(slippage_bps.min(10_000));
    let keep = U256::from(10_000u64) - slip;
    expected_output.saturating_mul(keep) / U256::from(10_000u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ethers::abi::{ParamType, decode};

    #[test]
    fn encode_aggregator_step_data_round_trips() {
        let router: Address = "0xabcdefABCDEFabcdefABCDEFabcdefABCDEF1234".parse().unwrap();
        let min_out = U256::from(123_456_789u64);
        let calldata = Bytes::from(vec![0xde, 0xad, 0xbe, 0xef]);
        let encoded = encode_aggregator_step_data(router, min_out, calldata.clone());

        let decoded = decode(
            &[ParamType::Address, ParamType::Uint(256), ParamType::Bytes],
            &encoded,
        )
        .unwrap();
        match (&decoded[0], &decoded[1], &decoded[2]) {
            (Token::Address(a), Token::Uint(b), Token::Bytes(c)) => {
                assert_eq!(*a, router);
                assert_eq!(*b, min_out);
                assert_eq!(c.as_slice(), calldata.as_ref());
            }
            _ => panic!("unexpected decoded shape"),
        }
    }

    #[test]
    fn apply_slippage_50_bps_keeps_99_5_pct() {
        let out = U256::from(1_000_000u64);
        let after = apply_slippage(out, 50); // 0.5% slippage
        assert_eq!(after, U256::from(995_000u64));
    }

    #[test]
    fn apply_slippage_caps_at_full() {
        // Anything >= 10_000 bps means "all of it can be lost"; min-out
        // collapses to 0 instead of panicking.
        assert_eq!(apply_slippage(U256::from(1_000u64), 10_000), U256::zero());
        assert_eq!(apply_slippage(U256::from(1_000u64), 12_345), U256::zero());
    }
}
